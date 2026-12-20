//! Resolve local candidates before issuing any network block request.
//! A hint limits the search. Only a successful check against the receiving
//! torrent's complete piece grants credit for the selected file range.
use super::{DownloadSource, MultiSourceDownload, Outputs};
use crate::db::own::{
    DownloadSourceRow,
    hints::{HintTarget, LocalTorrent},
};
use crate::storage::output::OutputFile;
use anyhow::{Context, Result};
use std::path::Path;

impl MultiSourceDownload {
    pub(super) async fn recover_local(
        &self,
        rows: &[DownloadSourceRow],
        outputs: &mut Outputs,
    ) -> Result<()> {
        for (position, source) in self.sources.iter().enumerate() {
            if source.size == 0 || outputs.file_ids[position].is_some() {
                continue;
            }
            let topics = self.db.hinted_torrents(&source.info_hash).await?;
            if topics.is_empty() {
                continue;
            }
            let row = rows
                .iter()
                .find(|r| r.info_hash == source.info_hash)
                .context("missing selected file")?;
            let target = self
                .db
                .hint_target(&source.info_hash, row.file_index)
                .await?;
            let out = &mut outputs.files[position];
            for hash in topics {
                if self.cancel.is_cancelled() {
                    return Ok(());
                }
                if let Some(donor) = self.db.hinted_source(hash).await? {
                    let attempt = Reuse {
                        source,
                        target: &target,
                        donor: &donor,
                    };
                    if let Some(result) = self
                        .cancel
                        .run_until_cancelled(attempt.recover(&self.target_path, out))
                        .await
                    {
                        result?;
                    }
                    if out.bytes_verified == source.size as u64 {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

struct Reuse<'a> {
    source: &'a DownloadSource,
    target: &'a HintTarget,
    donor: &'a LocalTorrent,
}

impl Reuse<'_> {
    /// Try a temporary hard link first. A stale, incomplete or cross-device
    /// copy can still contribute individually authenticated pieces below.
    async fn recover(&self, path: &Path, out: &mut OutputFile) -> Result<()> {
        for file in self.donor.locations() {
            if let Some(mut linked) = file.linked(path, self.source.size).await
                && self.verifies(&mut linked).await?
            {
                out.discard().await;
                *out = linked;
                return Ok(());
            }
        }
        for index in self.source.map.pieces() {
            let (slice, begin) = self.source.map.file_slice(index);
            if out.covers(slice.clone()) {
                continue;
            }
            if let Some(data) = self.equal_piece(index).await? {
                self.source.write_piece(index, &data, out).await?;
                continue;
            }
            let length = self.source.map.piece_size(index);
            if begin != 0 || slice.end - slice.start != u64::from(length) {
                continue;
            }
            'seek: for copy in self.donor.locations().filter(|f| self.target.suggests(f)) {
                for tail in [false, true] {
                    if let Some(data) = copy
                        .trial(slice.start, length, tail, self.source.size as u64)
                        .await
                        && self.source.authenticate(index, &data)?
                    {
                        self.source.write_piece(index, &data, out).await?;
                        break 'seek;
                    }
                }
            }
        }
        Ok(())
    }

    async fn verifies(&self, file: &mut OutputFile) -> Result<bool> {
        for index in self.source.map.pieces() {
            let (slice, begin) = self.source.map.file_slice(index);
            let Ok(data) = file.read(slice).await else {
                return Ok(false);
            };
            if data.len() == self.source.map.piece_size(index) as usize {
                if !self.source.authenticate(index, &data)? {
                    return Ok(false);
                }
            } else {
                // Only a complete digest-matched boundary establishes that
                // this exact fragment belongs at the requested byte offset.
                let Some(piece) = self.equal_piece(index).await? else {
                    return Ok(false);
                };
                if piece.get(begin..begin + data.len()) != Some(data.as_slice()) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    async fn equal_piece(&self, index: u32) -> Result<Option<Vec<u8>>> {
        let sha1 = self.source.proof.v1_hash(index);
        let relative = index - *self.source.map.pieces().start();
        let v2 = self.target.merkle_hash(relative);
        for location in self.donor.matching(sha1, v2) {
            if let Some(bytes) = self
                .donor
                .read(location, self.source.map.piece_size(index))
                .await
                && self.source.authenticate(index, &bytes)?
            {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }
}
