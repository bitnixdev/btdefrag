//! A completed seed stores the authenticated leaves of its SHA-1 tree.
//! Selected files can instead retain just their sparse authentication paths.
//! Reconstruct against the original info dictionary before trusting either.
use super::{Metainfo, OwnDb, Verification};
use crate::bep::bep_0030::MerkleTorrent;
use crate::storage::layout::TorrentLayout;
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use std::ops::RangeInclusive;

impl OwnDb {
    pub(crate) async fn save_merkle_proofs(
        &self,
        hash: &[u8; 20],
        tree: &MerkleTorrent,
        pieces: RangeInclusive<u32>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for piece in pieces {
            let proof = tree.proof(piece)?;
            sqlx::query(
                "INSERT INTO torrent_merkle_proofs(info_hash,piece_index,proof) VALUES (?1,?2,?3)
                ON CONFLICT(info_hash,piece_index) DO UPDATE SET proof=excluded.proof",
            )
            .bind(hash.as_slice())
            .bind(piece)
            .bind(proof)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn load_merkle_proofs(
        &self,
        hash: &[u8; 20],
        tree: &MerkleTorrent,
    ) -> Result<()> {
        let rows = self.get_piece_hashes(hash).await?;
        if rows.len() == tree.piece_count() as usize
            && rows
                .iter()
                .enumerate()
                .all(|(i, (index, _))| *index == i as i32)
            && rows.iter().any(|(_, digest)| digest != &[0; 20])
        {
            let candidate = tree.clone();
            let valid = tokio::task::spawn_blocking(move || {
                candidate.install(&rows.into_iter().map(|(_, hash)| hash).collect::<Vec<_>>())
            })
            .await?;
            if valid {
                return Ok(());
            }
        }
        let mut proofs = sqlx::query_as::<_, (u32, Vec<u8>)>(
            "SELECT piece_index,proof FROM torrent_merkle_proofs WHERE info_hash=?1",
        )
        .bind(hash.as_slice())
        .fetch(&self.pool);
        while let Some((piece, bytes)) = proofs.try_next().await? {
            // A malformed local cache entry must not prevent recovery from
            // disk or a second peer with a valid path.
            if let Err(e) = tree.learn(piece, &bytes) {
                log::warn!("invalid Merkle path for piece {piece}: {e}");
            }
        }
        Ok(())
    }

    pub(crate) async fn merkle_tree(
        &self,
        layout: &TorrentLayout,
        info: Option<&[u8]>,
        length: i64,
    ) -> Result<MerkleTorrent> {
        let meta = Metainfo::restore(info.context("missing Merkle info")?, Vec::new(), Vec::new())?;
        ensure!(
            meta.info_hash == layout.info_hash
                && meta.piece_length == length
                && meta.piece_count() == layout.total_pieces
                && meta
                    .file_metas
                    .iter()
                    .map(|f| (f.file_index, f.size, f.is_padding()))
                    .eq(layout
                        .files
                        .iter()
                        .map(|f| (f.file_index, f.size, f.is_padding))),
            "inconsistent stored Merkle layout"
        );
        let Verification::Merkle(tree) = meta.verification else {
            anyhow::bail!("missing Merkle root")
        };
        self.load_merkle_proofs(&layout.info_hash, &tree).await?;
        Ok(tree)
    }

    /// Replace the availability snapshot atomically. Partial content never
    /// replaces the trusted full tree, even when a file has changed in place.
    pub(crate) async fn record_merkle(
        &self,
        hash: &[u8; 20],
        leaves: Option<&[[u8; 20]]>,
        have: &[u32],
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if let Some(leaves) = leaves {
            sqlx::query("DELETE FROM torrent_pieces WHERE info_hash=?1")
                .bind(hash.as_slice())
                .execute(&mut *tx)
                .await?;
            Self::insert_piece_batches(&mut tx, hash, leaves).await?;
            sqlx::query("DELETE FROM torrent_merkle_proofs WHERE info_hash=?1")
                .bind(hash.as_slice())
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("UPDATE torrent_pieces SET have=(piece_index IN (SELECT value FROM json_each(?2))) WHERE info_hash=?1")
            .bind(hash.as_slice()).bind(sqlx::types::Json(have)).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use sha1::{Digest, Sha1};

    #[tokio::test]
    async fn bep_0030_rechecks_cached_proofs_and_rolls_back_incomplete_paths() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let topic = [3; 20];
        let pair = |a: &[u8], b: &[u8]| Sha1::digest([a, b].concat());
        let [a, b, c] = b"abc".map(|value| Sha1::digest([value]));
        let root = pair(&pair(&a, &b), &pair(&c, &[0; 20]));
        let tree = || MerkleTorrent::from_layout(&root, 1, 3);
        let seed = tree()?;
        assert!(seed.install(&[a.into(), b.into(), c.into()]));
        db.upsert_torrent(
            &topic,
            "asset",
            1,
            3,
            &[],
            &[1; 20],
            6881,
            None,
            None,
            TorrentVersion::Merkle,
        )
        .await?;
        // A full table of untrusted leaf digests cannot override the root.
        db.insert_torrent_pieces(&topic, &[[0x71; 20]; 3]).await?;
        let sparse = tree()?;
        db.load_merkle_proofs(&topic, &sparse).await?;
        assert!(!sparse.knows(0));
        sparse.learn(0, &seed.proof(0)?)?;
        assert!(db.save_merkle_proofs(&topic, &sparse, 0..=2).await.is_err());
        let restored = tree()?;
        db.load_merkle_proofs(&topic, &restored).await?;
        assert!(!restored.knows(0));
        db.save_merkle_proofs(&topic, &seed, 0..=2).await?;
        sqlx::query("UPDATE torrent_merkle_proofs SET proof=X'00' WHERE piece_index=2")
            .execute(&db.pool)
            .await?;
        db.load_merkle_proofs(&topic, &restored).await?;
        assert!(restored.verifies(0, b"a", 1));
        assert!(!restored.knows(2));
        db.delete_torrent(&topic).await?;
        let removed = tree()?;
        db.load_merkle_proofs(&topic, &removed).await?;
        assert!(!removed.knows(0));
        Ok(())
    }
}
