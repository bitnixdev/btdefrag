//! Recover one checked layout per torrent for the duration of a resume pass.
//! A row's output and discovery route still belong to that row alone.
use super::*;
use crate::db::own::TorrentRow;
use crate::swarm::multi_source::SourceLayout;

enum StoredLayout {
    Authenticated(SourceLayout<Metainfo>),
    Legacy {
        hash: [u8; 20],
        torrent: TorrentRow,
        payload_size: u64,
        ranges: Vec<Option<(i64, i64)>>,
        hashes: Arc<[[u8; 20]]>,
    },
}

impl StoredLayout {
    async fn restore(db: &OwnDb, hash: [u8; 20]) -> Result<Self> {
        let torrent = db
            .get_torrent_info(&hash)
            .await?
            .context("unknown torrent")?;
        let files = db.download_layout(&hash).await?;
        let version = torrent.meta_version;
        if let Some(info) = torrent.info_dict.as_deref()
            && (!version.has_v2()
                || Bencoded::new(info)
                    .dictionary_value(b"meta version")?
                    .is_some())
        {
            let layers = if version.has_v2() {
                db.get_all_piece_layers(&hash).await?
            } else {
                Vec::new()
            };
            let meta = Metainfo::restore(info, layers, torrent.tracker_url_tiers)?
                .with_web_seeds(db.web_seeds(&hash).await?);
            ensure!(
                meta.info_hash == hash
                    && meta.version() == version
                    && meta.total_size() == torrent.total_size
                    && meta.piece_length == torrent.piece_length
                    && meta.v2().map(|v| v.identity_bytes()) == torrent.info_hash_v2.as_deref(),
                "persisted torrent identity mismatch"
            );
            ensure!(
                meta.file_metas
                    .iter()
                    .map(|f| (f.file_index, f.size, f.is_padding()))
                    .eq(files),
                "persisted torrent layout mismatch"
            );
            if let crate::torrent::Verification::Merkle(tree) = &meta.verification {
                db.load_merkle_proofs(&hash, tree).await?;
            }
            return Ok(Self::Authenticated(SourceLayout::index(meta)?));
        }
        // Some older catalogs lack raw v1 info. Legacy hybrids may contain a
        // v1-only dictionary. A pure v2 layout must never trust placeholders.
        ensure!(
            version == TorrentVersion::V1Only
                || (version == TorrentVersion::Hybrid && torrent.info_dict.is_some()),
            "missing v2 tree"
        );
        let mut ranges = Vec::with_capacity(files.len());
        let mut offset = 0i64;
        let mut payload_size = 0u64;
        for (index, size, padding) in files {
            ensure!(
                index == i32::try_from(ranges.len())? && size >= 0,
                "invalid legacy layout"
            );
            if !padding {
                payload_size += size as u64;
            }
            ranges.push((!padding && size > 0).then_some((offset, size)));
            offset = offset.checked_add(size).context("invalid legacy layout")?;
        }
        ensure!(offset == torrent.total_size, "inconsistent torrent layout");
        let hashes = db
            .wire_hashes(&hash, version, torrent.info_dict.as_deref())
            .await?
            .for_download(torrent.piece_length, offset)?;
        Ok(Self::Legacy {
            hash,
            torrent,
            payload_size,
            ranges,
            hashes: hashes.into(),
        })
    }

    fn select(&self, index: i32) -> Result<DownloadSource> {
        match self {
            Self::Authenticated(layout) => layout.select(index),
            Self::Legacy {
                hash,
                torrent,
                payload_size,
                ranges,
                hashes,
            } => {
                let (offset, size) = ranges
                    .get(usize::try_from(index)?)
                    .copied()
                    .flatten()
                    .context("empty, missing or padding target")?;
                DownloadSource::legacy(*hash, torrent, *payload_size, offset, size, hashes.clone())
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Resumption(HashMap<[u8; 20], Result<StoredLayout>>);

impl Resumption {
    pub(super) async fn source(
        &mut self,
        db: &OwnDb,
        hash: [u8; 20],
        index: i32,
    ) -> Result<DownloadSource> {
        let entry = match self.0.entry(hash) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(StoredLayout::restore(db, hash).await)
            }
        };
        entry
            .as_ref()
            .map_err(|err| anyhow::anyhow!("{err:#}"))?
            .select(index)
    }
}
