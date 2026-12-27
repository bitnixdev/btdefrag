//! Read-only reconstruction shared by background scan preparation and the
//! catalog. No live swarms, command channels or publication authority.
use super::*;

pub(super) struct Stored<'a> {
    db: &'a OwnDb,
}

impl<'a> Stored<'a> {
    pub(super) fn new(db: &'a OwnDb) -> Self {
        Self { db }
    }

    /// Authenticate stored hybrid metadata against `info_hash`, `info_hash_v2`,
    /// `piece_length`, file layout, and `pieces_root` columns.
    ///
    /// Returns `Ok(None)` for legacy hybrid rows that have no v2 roots/digest
    /// (which behave as v1-only) and `Ok(Some((layout, meta)))` when full hybrid
    /// metadata is cryptographically consistent. Rejects tampered or mismatched
    /// metadata with `CatalogError::Conflict`.
    pub(super) async fn validate_restored_hybrid(
        &self,
        hash: [u8; 20],
        info: Option<&[u8]>,
        full_hash: Option<&[u8]>,
        length: i64,
    ) -> Result<Option<(TorrentLayout, Metainfo)>> {
        let bytes = info.ok_or_else(|| CatalogError::conflict("missing hybrid info dictionary"))?;
        if let Some(expected_v2) = full_hash {
            use sha2::Digest as _;
            let computed = sha2::Sha256::digest(bytes);
            if computed.as_slice() != expected_v2 {
                return Err(CatalogError::conflict("inconsistent restored hybrid digest").into());
            }
        }
        let records = self.db.get_torrent_files_with_pieces_root(&hash).await?;
        if full_hash.is_none() || !records.iter().any(|(_, _, root)| root.is_some()) {
            return Ok(None);
        }
        let meta = Metainfo::restore(
            bytes,
            self.db.get_all_piece_layers(&hash).await?,
            Vec::new(),
        )?;
        let Verification::Hybrid { v2, .. } = &meta.verification else {
            return Err(CatalogError::conflict("expected hybrid metainfo").into());
        };
        let layout = self
            .db
            .get_torrent_layout(&hash, TorrentVersion::Hybrid, length)
            .await?;
        if !(meta.info_hash == hash
            && Some(v2.identity_bytes()) == full_hash
            && meta.piece_length == length
            && meta.file_metas.len() == layout.files.len()
            && meta
                .file_metas
                .iter()
                .zip(layout.files.iter())
                .all(|(a, b)| {
                    a.file_index == b.file_index
                        && a.size == b.size
                        && a.is_padding() == b.is_padding
                })
            && meta.rooted_files().all(|(i, root, _)| {
                records.get(i as usize).and_then(|(_, _, r)| r.as_deref()) == Some(root.as_slice())
            }))
        {
            return Err(CatalogError::conflict("inconsistent restored hybrid metadata").into());
        }
        Ok(Some((layout, meta)))
    }

    pub(super) async fn candidate_proof_for_stored(
        &self,
        info_hash: &[u8; 20],
        meta_version: TorrentVersion,
        piece_length: i64,
        total_size: i64,
        info_dict: Option<&[u8]>,
    ) -> Result<Arc<CandidateProof>> {
        let mut proof = match meta_version {
            TorrentVersion::Merkle => {
                let tree = if let Some(info) = info_dict {
                    let meta = Metainfo::restore(info, Vec::new(), Vec::new())?;
                    if let Verification::Merkle(tree) = meta.verification {
                        self.db.load_merkle_proofs(info_hash, &tree).await?;
                        Some(tree)
                    } else {
                        None
                    }
                } else {
                    None
                };
                CandidateProof::merkle(piece_length, total_size, tree)
            }
            TorrentVersion::V2Only => CandidateProof::v2(piece_length, total_size),
            TorrentVersion::V1Only | TorrentVersion::Hybrid => {
                let hashes = self
                    .db
                    .wire_hashes(info_hash, meta_version, info_dict)
                    .await?
                    .into_hashes();
                CandidateProof::v1(piece_length, total_size, hashes)
            }
        };
        if let Some(info) = info_dict {
            let layers_raw = if meta_version.has_v2() {
                self.db.get_all_piece_layers(info_hash).await?
            } else {
                Vec::new()
            };
            if let Ok(meta) = Metainfo::restore(info, layers_raw, Vec::new()) {
                for fm in &meta.file_metas {
                    if fm.is_padding() || fm.is_symlink() {
                        proof = proof.with_synthetic(fm.file_index);
                    } else if let Ok(sha1) = fm.require_sha1_hint() {
                        proof = proof.with_sha1_hint(fm.file_index, sha1);
                    }
                }
            }
        }
        if meta_version.has_v2() {
            let files = self
                .db
                .get_torrent_files_with_pieces_root(info_hash)
                .await?;
            let layers: HashMap<Vec<u8>, Vec<u8>> = self
                .db
                .get_all_piece_layers(info_hash)
                .await?
                .into_iter()
                .collect();
            for (file_index, size, root_bytes) in files {
                let Some(root_bytes) = root_bytes else {
                    continue;
                };
                let Ok(root): Result<[u8; 32], _> = root_bytes.as_slice().try_into() else {
                    continue;
                };
                let layer = layers.get(&root_bytes).map(Vec::as_slice);
                proof = proof.with_v2_file(file_index, size, root, layer);
            }
        }
        Ok(Arc::new(proof))
    }
}
