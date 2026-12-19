//! Authenticate the disk snapshot being sent. A catalog's "have" bit
//! records an earlier verification, not a guarantee about subsequent reads.
use crate::{
    bep::{
        bep_0003::{bencode::Bencoded, metainfo::PieceHashes, piece::PieceHash},
        bep_0052::{merkle::MerkleVerification, metainfo::TorrentVersion},
    },
    db::own::OwnDb,
    torrent::{Metainfo, Verification},
};
use anyhow::{Context, Result, bail, ensure};
use std::{collections::BTreeMap, sync::Arc};

/// Bound each complete piece before allocating or reading it.
pub(crate) const MAX_PIECE: u32 = 64 * 1024 * 1024;

type Topic = [u8; 20];

/// No file data is cached here. All readers share the same immutable proofs.
pub(crate) struct PieceChecks {
    v1: Option<(Topic, Vec<[u8; 20]>)>,
    v2: Option<(Topic, BTreeMap<u32, CheckedFile>)>,
}

struct CheckedFile {
    proof: MerkleVerification,
    last_size: u32,
}

impl CheckedFile {
    fn size(&self, index: u32, full: u32) -> Option<u32> {
        if index >= self.proof.num_pieces() {
            return None;
        }
        let length = if index + 1 == self.proof.num_pieces() {
            self.last_size
        } else {
            full
        };
        (length <= full).then_some(length)
    }
}

impl PieceChecks {
    pub(crate) async fn for_seed(
        db: &OwnDb,
        topic: Topic,
        version: TorrentVersion,
        info: Option<&[u8]>,
    ) -> Result<Option<Arc<Self>>> {
        let checks = match version {
            // BEP 30 uses its own authenticated sparse proof cache.
            TorrentVersion::Merkle => return Ok(None),
            TorrentVersion::V1Only => {
                // A legacy hybrid may only support v1. Recover its original
                // v1 table from the authenticated dictionary, since old rows
                // sometimes contain placeholder hashes.
                let hashes = if let Some(bytes) = info {
                    let raw = Bencoded::new(bytes);
                    raw.validate_canonical()?;
                    ensure!(
                        raw.dictionary_value(b"root hash")?.is_none(),
                        "BEP 30 requires Merkle proofs"
                    );
                    PieceHashes::from_info(bytes.to_vec(), &topic)?
                } else {
                    db.wire_hashes(&topic, version, None).await?
                };
                Self::legacy(hashes.into_hashes(), topic)
            }
            TorrentVersion::V2Only | TorrentVersion::Hybrid => {
                let info = info.context("missing v2 seed dictionary")?;
                let layers = db.get_all_piece_layers(&topic).await?;
                Self::from_info(info, layers, topic)?
            }
        };
        Ok(Some(Arc::new(checks)))
    }

    pub(crate) fn legacy(hashes: Vec<[u8; 20]>, topic: Topic) -> Self {
        Self {
            v1: Some((topic, hashes)),
            v2: None,
        }
    }

    pub(crate) fn from_info(
        info: &[u8],
        layers: Vec<(Vec<u8>, Vec<u8>)>,
        topic: Topic,
    ) -> Result<Self> {
        let meta = Metainfo::restore(info, layers, Vec::new())?;
        ensure!(meta.info_hash == topic, "seed topic differs from metainfo");
        let v2 = if let Some(v2) = meta.v2() {
            let topic = v2.identity_bytes()[..20].try_into()?;
            let mut files = BTreeMap::new();
            let mut first = 0u32;
            for (position, file) in meta
                .file_metas
                .iter()
                .filter(|f| !f.is_padding())
                .enumerate()
            {
                if file.size == 0 {
                    continue;
                }
                let proof = v2.verification_for(position, file.size)?;
                let last_size = u32::try_from((file.size - 1) % meta.piece_length + 1)?;
                let count = proof.num_pieces();
                files.insert(first, CheckedFile { proof, last_size });
                first = first
                    .checked_add(count)
                    .context("invalid seed piece count")?;
            }
            ensure!(
                first == meta.piece_count(),
                "seed layout differs from v2 tree"
            );
            Some((topic, files))
        } else {
            None
        };
        let v1 = match meta.verification {
            Verification::V1(hashes) | Verification::Hybrid { hashes, .. } => Some((topic, hashes)),
            Verification::V2(_) => None,
            Verification::Merkle(_) => bail!("BEP 30 requires Merkle proofs"),
        };
        Ok(Self { v1, v2 })
    }

    fn file(&self, index: u32) -> Option<(&CheckedFile, u32)> {
        let (_, files) = self.v2.as_ref()?;
        let (&first, file) = files.range(..=index).next_back()?;
        Some((file, index - first))
    }

    /// The v1 wire piece includes explicit zero padding. A BEP 52 topic
    /// ends at the last file byte, including when the same seed offers v1.
    pub(crate) fn size(&self, topic: Topic, index: u32, full: u32) -> Option<u32> {
        if !(1..=MAX_PIECE).contains(&full) {
            return None;
        }
        if self
            .v1
            .as_ref()
            .is_some_and(|(hash, table)| *hash == topic && (index as usize) < table.len())
        {
            return Some(full);
        }
        if self.v2.as_ref()?.0 != topic {
            return None;
        }
        let (file, relative) = self.file(index)?;
        file.size(relative, full)
    }

    pub(crate) fn verify(&self, index: u32, bytes: &[u8]) -> bool {
        if bytes.is_empty() || bytes.len() > MAX_PIECE as usize {
            return false;
        }
        let digest = self
            .v1
            .as_ref()
            .and_then(|(_, table)| table.get(index as usize))
            .copied();
        match (self.file(index), digest) {
            (Some((file, relative)), Some(hash)) => {
                file.proof.verify_hybrid_piece(relative, bytes, hash)
            }
            (Some((file, relative)), None) if self.v1.is_none() => {
                file.proof.verify_piece(relative, bytes)
            }
            (None, Some(hash)) if self.v2.is_none() => PieceHash::from(hash).matches(bytes),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0052::merkle::{BLOCK_SIZE, merkle_root};
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    use sha2::{Digest, Sha256};

    #[test]
    fn restored_layers_check_full_and_short_pieces_at_their_own_indices() -> Result<()> {
        let mut data = vec![17; BLOCK_SIZE];
        data.extend_from_slice(b"tail");
        let root = merkle_root(&data);
        let layer = data
            .chunks(BLOCK_SIZE)
            .map(merkle_root)
            .collect::<Vec<_>>()
            .concat();
        let leaf = Dict(
            [
                (b"length".to_vec(), Int(data.len() as i64)),
                (b"pieces root".to_vec(), Bytes(root.to_vec())),
            ]
            .into(),
        );
        let tree = Dict([(b"item".to_vec(), Dict([(vec![], leaf)].into()))].into());
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"name".to_vec(), Bytes(b"item".to_vec())),
                (b"meta version".to_vec(), Int(2)),
                (b"piece length".to_vec(), Int(BLOCK_SIZE as i64)),
                (b"file tree".to_vec(), tree),
            ]
            .into(),
        ))?;
        let topic: Topic = Sha256::digest(&info)[..20].try_into()?;
        let checks = PieceChecks::from_info(&info, vec![(root.to_vec(), layer)], topic)?;
        assert!(PieceChecks::from_info(&info, vec![], topic).is_err());
        for (index, bytes) in data.chunks(BLOCK_SIZE).enumerate() {
            let index = index as u32;
            assert_eq!(
                checks.size(topic, index, BLOCK_SIZE as u32),
                Some(bytes.len() as u32)
            );
            assert!(checks.verify(index, bytes));
            assert!(!checks.verify(1 - index, bytes));
            let mut changed = bytes.to_vec();
            changed[0] ^= 1;
            assert!(!checks.verify(index, &changed));
            assert!(!checks.verify(index, &bytes[1..]));
        }
        assert!(checks.size(topic, 2, 4).is_none());
        assert!(checks.size(topic, 0, MAX_PIECE + 1).is_none());
        assert!(checks.size([0; 20], 0, BLOCK_SIZE as u32).is_none());
        Ok(())
    }
}
