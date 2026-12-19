//! A contiguous run of pieces maps to one HTTP Range per ordinary file.
//! Wire offsets include v1 zero padding and v2 alignment. The latter
//! contributes no bytes to a requested piece.
use crate::{
    bep::{
        bep_0003::{bencode::Bencoded, piece_map::PieceMap},
        bep_0017::HttpSeed,
        bep_0052::metainfo::TorrentVersion,
    },
    torrent::Metainfo,
};
use anyhow::{Context, Result, ensure};
use reqwest::{Client, StatusCode, header};
use std::ops::Range;
use url::Url;

/// A preceding file may have transferred successfully before the next
/// range failed. Discard the whole run, retaining its network byte count.
pub(super) struct Interrupted(pub u64);

pub(super) struct Files {
    hash: [u8; 20],
    name: String,
    multi: bool,
    length: u64,
    v1_size: Option<i64>,
    spans: Vec<File>,
}

struct File {
    path: String,
    bytes: Range<u64>,
    padding: bool,
}

/// A run of missing whole pieces. Boundary bytes may belong to another
/// file, but all bytes must be present for the ordinary torrent verifier.
pub(super) struct Run {
    pub first: u32,
    pub piece_length: usize,
    bytes: Range<u64>,
    complete: u32,
}

impl Files {
    pub fn new(meta: &Metainfo, positions: &[(i64, usize)]) -> Result<Self> {
        let multi = if meta.version() == TorrentVersion::V2Only {
            meta.file_metas.len() != 1 || meta.file_metas[0].path != meta.name
        } else {
            Bencoded::new(&meta.info_dict_bytes)
                .dictionary_value(b"files")?
                .is_some()
        };
        let spans = meta
            .file_metas
            .iter()
            .zip(positions)
            .filter(|(file, _)| file.size > 0)
            .map(|(file, &(offset, _))| File {
                path: file.path.clone(),
                bytes: offset as u64..(offset + file.size) as u64,
                padding: file.is_padding(),
            })
            .collect();
        Ok(Self {
            hash: meta.info_hash,
            name: meta.name.clone(),
            multi,
            length: meta.piece_length as u64,
            v1_size: meta.version().has_v1().then(|| meta.total_size()),
            spans,
        })
    }

    pub fn request(&self, map: PieceMap, gap: Range<u64>, script: bool) -> Run {
        let (first, end) = map.intersecting(&gap).into_inner();
        // Prefer a single contiguous HTTP request over one per piece.
        // Script endpoints address one piece at a time under BEP 17.
        let batch = if script {
            1
        } else {
            (4 * 1024 * 1024 / self.length).clamp(1, 256) as u32
        };
        let last = end.min(first.saturating_add(batch - 1));
        let bytes = u64::from(first) * self.length
            ..u64::from(last) * self.length + u64::from(map.piece_size(last));
        let complete = self.v1_size.map_or_else(
            || map.piece_size(first),
            |size| map.piece_size_in(first, size),
        );
        Run {
            first,
            piece_length: self.length as usize,
            bytes,
            complete,
        }
    }

    fn spans(&self, run: &Run) -> impl Iterator<Item = (&File, Range<u64>)> {
        let start = run.bytes.start;
        let end = run.bytes.end;
        let first = self.spans.partition_point(|f| f.bytes.end <= start);
        self.spans[first..]
            .iter()
            .take_while(move |f| f.bytes.start < end)
            .map(move |f| (f, f.bytes.start.max(start)..f.bytes.end.min(end)))
    }

    fn target(&self, base: &Url, file: &File) -> Result<Url> {
        let mut url = base.clone();
        if self.multi || url.path().ends_with('/') {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid mirror root"))?;
            path.pop_if_empty().push(&self.name);
            if self.multi {
                path.extend(file.path.split(['/', '\\']));
            }
        }
        Ok(url)
    }

    pub async fn fetch(
        &self,
        client: &Client,
        base: &Url,
        run: &Run,
    ) -> Result<(Vec<u8>, u64), Interrupted> {
        let mut data = Vec::new();
        let mut transferred = 0;
        for (file, part) in self.spans(run) {
            if part.start - run.bytes.start != data.len() as u64 {
                return Err(Interrupted(transferred));
            }
            let size = part.end - part.start;
            if file.padding {
                data.resize(data.len() + size as usize, 0);
                continue;
            }
            let url = self
                .target(base, file)
                .map_err(|_| Interrupted(transferred))?;
            file.fetch(client, url, part, &mut data)
                .await
                .map_err(|_| Interrupted(transferred))?;
            transferred += size;
        }
        if data.len() as u64 != run.bytes.end - run.bytes.start {
            return Err(Interrupted(transferred));
        }
        Ok((data, transferred))
    }

    pub async fn script(
        &self,
        client: &Client,
        seed: &HttpSeed,
        run: &Run,
    ) -> Result<(Vec<u8>, u64)> {
        let mut spans: Vec<Range<u32>> = Vec::new();
        for (file, part) in self.spans(run) {
            if file.padding {
                continue;
            }
            let start = u32::try_from(part.start - run.bytes.start)?;
            let end = u32::try_from(part.end - run.bytes.start)?;
            if let Some(prior) = spans.last_mut()
                && prior.end == start
            {
                prior.end = end;
            } else {
                spans.push(start..end);
            }
        }
        if spans.len() == 1 && spans[0] == (0..run.complete) {
            let data = seed
                .fetch(client, self.hash, run.first, run.complete)
                .await?;
            return Ok((data, u64::from(run.complete)));
        }
        // The last v1 piece may include synthetic padding beyond this
        // file. Ask the script only for the actual payload, as in BEP 47.
        let body = seed
            .fetch_ranges(client, self.hash, run.first, &spans)
            .await?;
        let mut data = vec![0; (run.bytes.end - run.bytes.start) as usize];
        let mut consumed = 0;
        for span in spans {
            let size = (span.end - span.start) as usize;
            data[span.start as usize..span.end as usize].copy_from_slice(
                body.get(consumed..consumed + size)
                    .context("short HTTP seed reply")?,
            );
            consumed += size;
        }
        ensure!(consumed == body.len(), "unexpected HTTP seed suffix");
        Ok((data, consumed as u64))
    }

    #[cfg(test)]
    pub(super) fn first_target(&self, url: &Url) -> Result<Url> {
        self.target(url, self.spans.first().context("missing first file")?)
    }
}

impl File {
    async fn fetch(
        &self,
        client: &Client,
        url: Url,
        part: Range<u64>,
        data: &mut Vec<u8>,
    ) -> Result<()> {
        let start = part.start - self.bytes.start;
        let last = part.end - self.bytes.start - 1;
        let size = self.bytes.end - self.bytes.start;
        let expected = part.end - part.start;
        let mut response = client
            .get(url)
            .header(header::ACCEPT_ENCODING, "identity")
            .header(header::RANGE, format!("bytes={start}-{last}"))
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let headers = response.headers();
        ensure!(
            headers
                .get_all(header::CONTENT_ENCODING)
                .iter()
                .all(|v| v.as_bytes().eq_ignore_ascii_case(b"identity")),
            "encoded webseed response"
        );
        let mut ranges = headers.get_all(header::CONTENT_RANGE).iter();
        match response.status() {
            StatusCode::PARTIAL_CONTENT => {
                let field = ranges.next().context("missing webseed range")?.to_str()?;
                let (unit, span) = field.split_once(' ').context("invalid webseed range")?;
                ensure!(
                    unit.eq_ignore_ascii_case("bytes")
                        && (span == format!("{start}-{last}/{size}")
                            || span == format!("{start}-{last}/*")),
                    "incorrect webseed range"
                );
            }
            StatusCode::OK if expected == size => {}
            _ => anyhow::bail!("webseed declined range"),
        }
        ensure!(ranges.next().is_none(), "unexpected webseed range");
        ensure!(
            response.content_length().is_none_or(|n| n == expected),
            "webseed response length mismatch"
        );
        let target = data.len() + expected as usize;
        while let Some(bytes) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(
                bytes.len() <= target - data.len(),
                "oversized webseed response"
            );
            data.extend_from_slice(&bytes);
        }
        ensure!(data.len() == target, "short webseed response");
        Ok(())
    }
}
