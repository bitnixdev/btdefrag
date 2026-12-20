//! An initial seeder must authenticate the entire tree before offering
//! any piece. A partial seed can reuse only previously authenticated paths.
use super::SeedCatalog;
use crate::storage::layout::TorrentLayout;
use anyhow::Result;
use sha1::{Digest, Sha1};

impl SeedCatalog {
    pub(super) async fn compute_merkle_pieces(
        &self,
        layout: &TorrentLayout,
        info: Option<&[u8]>,
        length: i64,
    ) -> Result<(Vec<u32>, Option<Vec<[u8; 20]>>)> {
        let tree = self.db.merkle_tree(layout, info, length).await?;
        let mut leaves = Vec::with_capacity(layout.total_pieces as usize);
        let mut have = Vec::new();
        for index in 0..layout.total_pieces {
            if let Ok(bytes) = layout.read_piece(index).await {
                let digest: [u8; 20] = Sha1::digest(bytes).into();
                if tree.authenticates(index, &digest) {
                    have.push(index);
                }
                leaves.push(digest);
            }
        }
        let complete = if leaves.len() == layout.total_pieces as usize && have.len() != leaves.len()
        {
            let (valid, leaves) =
                tokio::task::spawn_blocking(move || (tree.install(&leaves), leaves)).await?;
            if valid {
                have = (0..layout.total_pieces).collect();
                Some(leaves)
            } else {
                None
            }
        } else {
            None
        };
        Ok((have, complete))
    }

    pub(super) async fn verify_merkle(
        &self,
        layout: &TorrentLayout,
        info: Option<&[u8]>,
        length: i64,
    ) -> Result<u32> {
        let (have, complete) = self.compute_merkle_pieces(layout, info, length).await?;
        self.db
            .record_merkle(&layout.info_hash, complete.as_deref(), &have)
            .await?;
        Ok(have.len() as u32)
    }
}

pub(super) trait PieceEvidence: Send {
    fn matches(&self, index: u32, bytes: &[u8]) -> bool;
}

pub(super) struct PieceHashes<T>(T);

impl<T> PieceHashes<T> {
    pub(super) fn new(hashes: T) -> Self {
        Self(hashes)
    }
}

impl<T> PieceEvidence for PieceHashes<T>
where
    T: AsRef<[[u8; 20]]> + Send,
{
    fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        self.0
            .as_ref()
            .get(index as usize)
            .is_some_and(|hash| super::PieceHash::from(*hash).matches(bytes))
    }
}

pub(super) struct V2Pieces<'a>(&'a crate::bep::bep_0052::merkle::MerkleVerification);

impl<'a> V2Pieces<'a> {
    pub(super) fn new(file: &'a crate::bep::bep_0052::merkle::MerkleVerification) -> Self {
        Self(file)
    }
}

impl PieceEvidence for V2Pieces<'_> {
    fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        self.0.verify_piece(index, bytes)
    }
}

pub(super) struct HybridPieces<'a> {
    file: &'a crate::bep::bep_0052::merkle::MerkleVerification,
    hashes: &'a [[u8; 20]],
    offset: u32,
}

impl<'a> HybridPieces<'a> {
    pub(super) fn new(
        file: &'a crate::bep::bep_0052::merkle::MerkleVerification,
        hashes: &'a [[u8; 20]],
        offset: u32,
    ) -> Self {
        Self {
            file,
            hashes,
            offset,
        }
    }
}

impl PieceEvidence for HybridPieces<'_> {
    fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        self.file
            .verify_hybrid_piece(index, bytes, self.hashes[(self.offset + index) as usize])
    }
}

pub(super) struct MerklePieces(crate::bep::bep_0030::MerkleTorrent);

impl MerklePieces {
    fn new(tree: crate::bep::bep_0030::MerkleTorrent) -> Self {
        Self(tree)
    }
}

impl PieceEvidence for MerklePieces {
    fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        self.0.verifies(index, bytes, bytes.len() as u32)
    }
}

/// Reports verification progress without changing the evidence decision.
pub(super) struct Reported<E> {
    origin: E,
    tx: super::mpsc::Sender<super::AddTorrentProgress>,
    every: u32,
}

impl<E> Reported<E> {
    pub(super) fn new(
        origin: E,
        tx: super::mpsc::Sender<super::AddTorrentProgress>,
        every: u32,
    ) -> Self {
        Self { origin, tx, every }
    }

    pub(super) async fn report(&self, index: u32, have: u32, total: u32, info_hash: &[u8]) {
        if (index + 1) % self.every == 0 || index + 1 == total {
            let _ = self
                .tx
                .send(super::AddTorrentProgress {
                    phase: "verifying".into(),
                    pieces_done: index + 1,
                    pieces_have: have,
                    pieces_total: total,
                    info_hash: hex::encode(info_hash),
                    name: String::new(),
                    ..Default::default()
                })
                .await;
        }
    }
}

impl<E: PieceEvidence> PieceEvidence for Reported<E> {
    fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        self.origin.matches(index, bytes)
    }
}

impl SeedCatalog {
    pub(super) async fn fill_evidence(
        &self,
        layout: &TorrentLayout,
        torrent: &crate::db::own::TorrentRow,
    ) -> Result<Box<dyn PieceEvidence>> {
        let info = torrent.info_dict.as_deref();
        if torrent.meta_version == super::TorrentVersion::Merkle {
            let tree = self
                .db
                .merkle_tree(layout, info, torrent.piece_length)
                .await?;
            return Ok(Box::new(MerklePieces::new(tree)));
        }
        let hashes = self
            .db
            .wire_hashes(&layout.info_hash, torrent.meta_version, info)
            .await?;
        Ok(Box::new(PieceHashes::new(hashes.into_hashes())))
    }
}

#[cfg(test)]
mod tests;
