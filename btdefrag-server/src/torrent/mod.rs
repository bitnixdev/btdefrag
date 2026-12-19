//! Select the protocol identity and file layout used by the application.
pub mod metadata;

use crate::bep::{
    bep_0003::metainfo::{FileEntry, V1Metainfo},
    bep_0052::metainfo::{TorrentVersion, V2TorrentInfo},
};
use anyhow::{Context, Result};

pub enum Verification {
    V1(Vec<[u8; 20]>),
    V2(Box<V2TorrentInfo>),
    Hybrid {
        hashes: Vec<[u8; 20]>,
        v2: Box<V2TorrentInfo>,
    },
}

pub struct Metainfo {
    pub info_hash: [u8; 20],
    pub name: String,
    pub piece_length: i64,
    pub file_metas: Vec<FileEntry>,
    pub tracker_url_tiers: Vec<Vec<String>>,
    pub info_dict_bytes: Vec<u8>,
    pub verification: Verification,
}

impl Metainfo {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let version = TorrentVersion::detect(bytes).context("failed to detect torrent version")?;
        if version == TorrentVersion::V1Only {
            return Self::v1(bytes, None);
        }
        let v2 = Box::new(V2TorrentInfo::parse(bytes).context("failed to parse v2 torrent")?);
        v2.validate_piece_layers()
            .context("v2 piece layer validation failed")?;
        // Hybrid swarms retain the v1 wire identity and file ordering.
        if version == TorrentVersion::Hybrid {
            return Self::v1(bytes, Some(v2));
        }
        Ok(Self {
            info_hash: v2.info_hash_v2_truncated,
            name: v2.name.clone(),
            piece_length: v2.piece_length as i64,
            file_metas: v2
                .files
                .iter()
                .enumerate()
                .map(|(i, f)| FileEntry {
                    file_index: i as i32,
                    path: f.path.join(std::path::MAIN_SEPARATOR_STR),
                    size: f.length as i64,
                    is_padding: f.attributes.is_padding(),
                })
                .collect(),
            tracker_url_tiers: v2.tracker_tiers.clone().into_tiers(),
            info_dict_bytes: v2.info_dict_bytes.clone(),
            verification: Verification::V2(v2),
        })
    }

    fn v1(bytes: &[u8], v2: Option<Box<V2TorrentInfo>>) -> Result<Self> {
        let v1 = V1Metainfo::parse(bytes)?;
        let info_hash = v1.info_hash()?;
        let file_metas = v1.files();
        let meta = v1.into_metadata()?;
        Ok(Self {
            info_hash,
            file_metas,
            name: meta.name,
            piece_length: meta.piece_length,
            tracker_url_tiers: meta.tracker_tiers.into_tiers(),
            info_dict_bytes: meta.info_dict,
            verification: match v2 {
                Some(v2) => Verification::Hybrid {
                    hashes: meta.hashes,
                    v2,
                },
                None => Verification::V1(meta.hashes),
            },
        })
    }

    /// Map v2 roots onto persisted file indices. Hybrid file lists also contain
    /// explicit padding entries, which have no corresponding v2 file tree leaf.
    pub fn rooted_files(&self) -> impl Iterator<Item = (i32, [u8; 32], Option<&[u8]>)> {
        self.v2().into_iter().flat_map(move |v2| {
            let files = self
                .file_metas
                .iter()
                .filter(move |f| v2.version != TorrentVersion::Hybrid || !f.is_padding);
            files.zip(&v2.files).filter_map(move |(file, entry)| {
                let root = entry.pieces_root?;
                Some((
                    file.file_index,
                    root,
                    v2.piece_layers
                        .hashes(&root)
                        .map(|layer| layer.as_flattened()),
                ))
            })
        })
    }

    pub fn piece_count(&self) -> u32 {
        match &self.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => hashes.len() as u32,
            Verification::V2(v2) => v2.piece_count(),
        }
    }

    pub fn total_size(&self) -> i64 {
        self.file_metas.iter().map(|f| f.size).sum()
    }
    pub fn version(&self) -> TorrentVersion {
        match &self.verification {
            Verification::V1(_) => TorrentVersion::V1Only,
            Verification::V2(_) => TorrentVersion::V2Only,
            Verification::Hybrid { .. } => TorrentVersion::Hybrid,
        }
    }
    pub fn v2(&self) -> Option<&V2TorrentInfo> {
        match &self.verification {
            Verification::V1(_) => None,
            Verification::V2(info) | Verification::Hybrid { v2: info, .. } => Some(info),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    use sha1::{Digest, Sha1};
    use sha2::Sha256;

    #[test]
    fn registration_selects_the_wire_identity_and_preserves_the_info_dictionary() {
        let data = b"swarm";
        for version in [
            TorrentVersion::V1Only,
            TorrentVersion::V2Only,
            TorrentVersion::Hybrid,
        ] {
            let mut info = std::collections::HashMap::from([
                (b"name".to_vec(), Bytes(b"sample".to_vec())),
                (b"piece length".to_vec(), Int(16384)),
            ]);
            if version.has_v1() {
                info.insert(b"length".to_vec(), Int(data.len() as i64));
                info.insert(b"pieces".to_vec(), Bytes(Sha1::digest(data).to_vec()));
            }
            if version.has_v2() {
                let file = Dict(
                    [
                        (b"length".to_vec(), Int(data.len() as i64)),
                        (
                            b"pieces root".to_vec(),
                            Bytes(Sha256::digest(data).to_vec()),
                        ),
                    ]
                    .into(),
                );
                info.insert(
                    b"file tree".to_vec(),
                    Dict([(b"sample".to_vec(), Dict([(vec![], file)].into()))].into()),
                );
                info.insert(b"meta version".to_vec(), Int(2));
            }
            let raw = serde_bencode::to_bytes(&Dict(info)).unwrap();
            let bytes = [b"d8:announce12:https://seed4:info".as_slice(), &raw, b"e"].concat();
            let meta = Metainfo::parse(&bytes).unwrap();
            let expected: [u8; 20] = if version.has_v1() {
                Sha1::digest(&raw).into()
            } else {
                Sha256::digest(&raw)[..20].try_into().unwrap()
            };
            assert_eq!(meta.version(), version);
            assert_eq!(meta.info_hash, expected);
            assert_eq!(meta.info_dict_bytes, raw);
            assert_eq!(meta.piece_count(), 1);
            assert_eq!(meta.total_size(), 5);
            assert_eq!(meta.tracker_url_tiers, [vec!["https://seed"]]);
            if version.has_v2() {
                assert_eq!(
                    meta.v2().unwrap().info_hash_v2.as_slice(),
                    Sha256::digest(&raw).as_slice()
                );
            }
        }
    }
}
