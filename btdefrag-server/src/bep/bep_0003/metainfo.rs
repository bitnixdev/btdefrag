//! V1 metainfo shared by registration and download source selection.
use anyhow::{Context, Result, ensure};
use lava_torrent::torrent::v1::Torrent;

use crate::bep::{
    bep_0009::info_dict::InfoDictionary,
    bep_0012::{AnnounceList, TrackerTiers},
    bep_0047::FileAttributes,
};

pub struct V1Metainfo {
    torrent: Torrent,
    raw_info: InfoDictionary,
}

pub struct FileEntry {
    pub file_index: i32,
    pub path: String,
    pub size: i64,
    pub is_padding: bool,
}

impl V1Metainfo {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        Ok(Self {
            raw_info: InfoDictionary::from_metainfo(bytes)
                .context("failed to extract info dict from torrent")?,
            torrent: Torrent::read_from_bytes(bytes)?,
        })
    }

    pub fn matches(&self, expected: &[u8; 20]) -> bool {
        self.raw_info.matches(expected)
    }

    pub fn info_hash(&self) -> Result<[u8; 20]> {
        self.torrent
            .info_hash_bytes()
            .try_into()
            .map_err(|_| anyhow::anyhow!("info_hash not 20 bytes"))
    }

    pub fn files(&self) -> Vec<FileEntry> {
        match &self.torrent.files {
            Some(files) => files
                .iter()
                .enumerate()
                .map(|(i, f)| FileEntry {
                    file_index: i as i32,
                    path: f.path.to_string_lossy().into_owned(),
                    size: f.length,
                    is_padding: FileAttributes::from_lava_file(f).is_padding(),
                })
                .collect(),
            None => vec![FileEntry {
                file_index: 0,
                path: self.torrent.name.clone(),
                size: self.torrent.length,
                is_padding: false,
            }],
        }
    }

    pub fn announce_list(&self) -> AnnounceList {
        AnnounceList::from_torrent(
            self.torrent.announce.as_deref(),
            self.torrent.announce_list.as_deref(),
        )
    }

    pub fn into_metadata(self) -> Result<V1Metadata> {
        let torrent = self.torrent;
        Ok(V1Metadata {
            name: torrent.name,
            piece_length: torrent.piece_length,
            tracker_tiers: TrackerTiers::new(
                torrent.announce,
                torrent.announce_list.unwrap_or_default(),
            ),
            info_dict: self.raw_info.into_bytes(),
            hashes: torrent
                .pieces
                .into_iter()
                .map(|p| {
                    p.try_into()
                        .map_err(|_| anyhow::anyhow!("invalid piece hash"))
                })
                .collect::<Result<_>>()?,
        })
    }
}

pub struct V1Metadata {
    pub name: String,
    pub piece_length: i64,
    pub tracker_tiers: TrackerTiers,
    pub info_dict: Vec<u8>,
    pub hashes: Vec<[u8; 20]>,
}

pub struct PieceHashes(Vec<[u8; 20]>);

impl PieceHashes {
    /// Hybrid torrents persist v2 availability separately from the original v1 hashes.
    pub fn from_info(info: Vec<u8>, expected: &[u8; 20]) -> Result<Self> {
        use serde_bencode::value::Value;
        let info = InfoDictionary::from_bytes(info);
        ensure!(info.matches(expected), "hybrid info hash mismatch");
        let Value::Dict(dict) = serde_bencode::from_bytes(&info.into_bytes())? else {
            anyhow::bail!("invalid info dictionary")
        };
        let Some(Value::Bytes(bytes)) = dict.get(&b"pieces"[..]) else {
            anyhow::bail!("missing hybrid v1 hashes")
        };
        let (hashes, tail) = bytes.as_chunks::<20>();
        ensure!(tail.is_empty(), "invalid hybrid v1 hashes");
        Ok(Self(hashes.to_vec()))
    }

    pub fn new(hashes: Vec<[u8; 20]>) -> Self {
        Self(hashes)
    }

    pub fn into_hashes(self) -> Vec<[u8; 20]> {
        self.0
    }

    pub fn for_download(self, length: i64, total: i64) -> Result<Vec<[u8; 20]>> {
        let count = self.0.len();
        ensure!(
            length > 0
                && length <= i64::from(u32::MAX)
                && total > 0
                && count <= i32::MAX as usize
                && (total - 1) / length + 1 == count as i64,
            "invalid torrent piece layout"
        );
        Ok(self.0)
    }
}
