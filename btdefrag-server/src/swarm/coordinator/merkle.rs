//! An initial seeder must authenticate the entire tree before offering
//! any piece. A partial seed can reuse only previously authenticated paths.
use super::SeedingCoordinator;
use crate::storage::layout::TorrentLayout;
use anyhow::Result;
use sha1::{Digest, Sha1};

impl SeedingCoordinator {
    pub(super) async fn verify_merkle(
        &self,
        layout: &TorrentLayout,
        info: Option<&[u8]>,
        length: i64,
    ) -> Result<u32> {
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
        self.db
            .record_merkle(&layout.info_hash, complete.as_deref(), &have)
            .await?;
        Ok(have.len() as u32)
    }
}

pub(super) enum FillEvidence {
    Pieces(Vec<[u8; 20]>),
    Merkle(crate::bep::bep_0030::MerkleTorrent),
}

impl FillEvidence {
    pub(super) fn matches(&self, index: u32, bytes: &[u8]) -> bool {
        match self {
            Self::Pieces(hashes) => hashes
                .get(index as usize)
                .is_some_and(|hash| super::PieceHash::from(*hash).matches(bytes)),
            Self::Merkle(tree) => tree.verifies(index, bytes, bytes.len() as u32),
        }
    }
}

impl SeedingCoordinator {
    pub(super) async fn fill_evidence(
        &self,
        layout: &TorrentLayout,
        torrent: &crate::db::own::TorrentRow,
    ) -> Result<FillEvidence> {
        let info = torrent.info_dict.as_deref();
        if torrent.meta_version == super::TorrentVersion::Merkle {
            return self
                .db
                .merkle_tree(layout, info, torrent.piece_length)
                .await
                .map(FillEvidence::Merkle);
        }
        let hashes = self
            .db
            .wire_hashes(&layout.info_hash, torrent.meta_version, info)
            .await?;
        Ok(FillEvidence::Pieces(hashes.into_hashes()))
    }
}

#[cfg(test)]
mod tests;
