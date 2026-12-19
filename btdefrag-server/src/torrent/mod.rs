//! Select the protocol identity and file layout used by the application.
pub mod metadata;
mod output;
pub(crate) use output::TorrentOutput;

use crate::bep::{
    bep_0003::metainfo::{FileEntry, V1Hashes, V1Metainfo},
    bep_0009::MetadataIdentity,
    bep_0052::metainfo::{TorrentVersion, V2TorrentInfo},
};
use anyhow::{Context, Result};

pub enum Verification {
    Merkle(crate::bep::bep_0030::MerkleTorrent),
    V1(Vec<[u8; 20]>),
    V2(Box<V2TorrentInfo>),
    Hybrid {
        hashes: Vec<[u8; 20]>,
        v2: Box<V2TorrentInfo>,
    },
}

/// Keep the registered identity, its raw info and the validated layout together.
pub struct Metainfo {
    pub(crate) local_hints: crate::bep::bep_0038::FileHints,
    pub(crate) web_seeds: crate::bep::bep_0019::WebSeeds,
    pub(crate) info_hash: [u8; 20],
    pub(crate) name: String,
    pub(crate) piece_length: i64,
    pub(crate) file_metas: Vec<FileEntry>,
    pub(crate) tracker_url_tiers: Vec<Vec<String>>,
    pub(crate) info_dict_bytes: Vec<u8>,
    pub(crate) verification: Verification,
}

impl Metainfo {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let meta = Self::envelope(bytes)?;
        Ok(Self {
            local_hints: meta.local_hints.including(bytes),
            web_seeds: crate::bep::bep_0019::WebSeeds::from_metainfo(bytes),
            ..meta
        })
    }

    pub(crate) fn with_web_seeds(self, web_seeds: crate::bep::bep_0019::WebSeeds) -> Self {
        Self { web_seeds, ..self }
    }

    fn envelope(bytes: &[u8]) -> Result<Self> {
        let version = TorrentVersion::detect(bytes).context("failed to detect torrent version")?;
        if matches!(version, TorrentVersion::V1Only | TorrentVersion::Merkle) {
            return Self::v1(bytes, None);
        }
        let v2 = Box::new(V2TorrentInfo::parse(bytes).context("failed to parse v2 torrent")?);
        // Hybrid swarms retain the v1 wire identity and file ordering.
        if version == TorrentVersion::Hybrid {
            return Self::v1(bytes, Some(v2));
        }
        v2.try_into()
    }

    /// Preserve the identity-defining bytes exactly. The outer dictionary
    /// contains only the additional hashes needed for BEP 52 verification.
    pub fn restore(
        info: &[u8],
        layers: Vec<(Vec<u8>, Vec<u8>)>,
        tracker_url_tiers: Vec<Vec<String>>,
    ) -> Result<Self> {
        use serde_bencode::value::Value;
        let dict = Value::Dict(
            layers
                .into_iter()
                .map(|(key, bytes)| (key, Value::Bytes(bytes)))
                .collect(),
        );
        let layer_bytes = serde_bencode::to_bytes(&dict)?;
        let bytes = [
            b"d4:info".as_slice(),
            info,
            b"12:piece layers",
            &layer_bytes,
            b"e",
        ]
        .concat();
        let meta = Self::parse(&bytes)?;
        Ok(Self {
            tracker_url_tiers,
            ..meta
        })
    }

    fn v1(bytes: &[u8], v2: Option<Box<V2TorrentInfo>>) -> Result<Self> {
        let v1 = V1Metainfo::parse(bytes)?;
        let info_hash = v1.info_hash();
        let (file_metas, meta) = v1.into_parts();
        let verification = match (meta.hashes, v2) {
            (V1Hashes::Pieces(hashes), Some(v2)) => {
                v2.validate_hybrid(&file_metas, info_hash, &hashes)?;
                Verification::Hybrid { hashes, v2 }
            }
            (V1Hashes::Pieces(hashes), None) => Verification::V1(hashes),
            (V1Hashes::Merkle(tree), None) => Verification::Merkle(tree),
            (V1Hashes::Merkle(_), Some(_)) => anyhow::bail!("invalid hybrid Merkle torrent"),
        };
        Ok(Self {
            info_hash,
            file_metas,
            name: meta.name,
            piece_length: meta.piece_length,
            tracker_url_tiers: meta.tracker_tiers.into_tiers(),
            local_hints: crate::bep::bep_0038::FileHints::default().including(&meta.info_dict),
            info_dict_bytes: meta.info_dict,
            web_seeds: Default::default(),
            verification,
        })
    }

    /// A hybrid can be selected by either of its authenticated topics.
    pub fn identity(&self) -> MetadataIdentity {
        match &self.verification {
            Verification::V1(_) | Verification::Merkle(_) => MetadataIdentity::V1(self.info_hash),
            Verification::V2(info) | Verification::Hybrid { v2: info, .. } => info.identity(),
        }
    }

    /// Map v2 roots onto persisted file indices. Hybrid file lists also contain
    /// explicit padding entries, which have no corresponding v2 file tree leaf.
    pub fn rooted_files(&self) -> impl Iterator<Item = (i32, [u8; 32], Option<&[u8]>)> {
        self.v2()
            .into_iter()
            .flat_map(move |v2| v2.rooted_files(&self.file_metas))
    }

    pub fn piece_count(&self) -> u32 {
        match &self.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => hashes.len() as u32,
            Verification::V2(v2) => v2.piece_count(),
            Verification::Merkle(tree) => tree.piece_count(),
        }
    }

    pub fn total_size(&self) -> i64 {
        self.file_metas.iter().map(|f| f.size).sum()
    }
    pub fn version(&self) -> TorrentVersion {
        match &self.verification {
            Verification::V1(_) => TorrentVersion::V1Only,
            Verification::Merkle(_) => TorrentVersion::Merkle,
            Verification::V2(_) => TorrentVersion::V2Only,
            Verification::Hybrid { .. } => TorrentVersion::Hybrid,
        }
    }
    pub fn v2(&self) -> Option<&V2TorrentInfo> {
        match &self.verification {
            Verification::V1(_) | Verification::Merkle(_) => None,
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
    fn unsorted_tracker_envelope_preserves_hash_and_rejects_double_announce() -> Result<()> {
        let digest = Sha1::digest(b"actual data");
        let info = [
            b"d6:lengthi11e4:name4:data12:piece lengthi16384e6:pieces20:".as_slice(),
            &digest,
            b"e",
        ]
        .concat();
        let tracker = b"8:announce23:http://tracker/announce";
        let bytes = [b"d4:info".as_slice(), &info, tracker, b"e"].concat();
        let meta = Metainfo::parse(&bytes)?;
        assert_eq!(meta.info_dict_bytes, info);
        assert_eq!(meta.info_hash[..], Sha1::digest(&info)[..]);
        assert_eq!(meta.tracker_url_tiers, [["http://tracker/announce"]]);
        assert!(
            Metainfo::parse(&[b"d4:info".as_slice(), &info, tracker, tracker, b"e"].concat())
                .is_err()
        );
        Ok(())
    }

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
            let tail = if version.has_v2() {
                b"12:piece layersdee".as_slice()
            } else {
                b"e"
            };
            let bytes = [b"d8:announce12:https://seed4:info".as_slice(), &raw, tail].concat();
            let meta = Metainfo::parse(&bytes).unwrap();
            let expected: [u8; 20] = if version.has_v1() {
                Sha1::digest(&raw).into()
            } else {
                Sha256::digest(&raw)[..20].try_into().unwrap()
            };
            assert_eq!(meta.version(), version);
            assert_eq!(meta.info_hash, expected);
            assert_eq!(meta.identity().wire_hash(), expected);
            assert!(meta.identity().verify(&raw));
            let alternate = (version == TorrentVersion::Hybrid)
                .then(|| Sha256::digest(&raw)[..20].try_into().unwrap());
            assert_eq!(meta.identity().alternate(), alternate);
            if version == TorrentVersion::Hybrid {
                let partial = Box::new(V2TorrentInfo::parse(&bytes).unwrap());
                assert!(Metainfo::try_from(partial).is_err());
            }
            assert_eq!(meta.info_dict_bytes, raw);
            assert_eq!(meta.piece_count(), 1);
            assert_eq!(meta.total_size(), 5);
            assert_eq!(meta.tracker_url_tiers, [vec!["https://seed"]]);
            if version.has_v2() {
                assert_eq!(
                    meta.v2().unwrap().identity_bytes(),
                    Sha256::digest(&raw).as_slice()
                );
            }
        }
    }
}
