//! Content-verified file resolution: never bind a same-size candidate whose
//! bytes contradict the torrent's piece hashes or BEP 52 Merkle roots.
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::Result;
use sha1::{Digest, Sha1};

use crate::bep::bep_0003::piece::PieceHash;
use crate::bep::bep_0030::MerkleTorrent;
use crate::bep::bep_0052::merkle::MerkleVerification;
use crate::storage::verification::MAX_PIECE;

/// Outcome of cryptographically checking a disk candidate against a torrent entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MatchOutcome {
    /// Candidate bytes match all applicable torrent piece hashes, v2 roots/layers, or SHA-1 hints.
    Verified,
    /// Candidate bytes contradict the torrent metadata (or file cannot be read).
    Mismatch,
    /// No wholly-contained piece or per-file digest is available for this entry.
    Unverifiable,
}

/// Cryptographic evidence carried by a torrent for selecting among same-size candidates.
pub(crate) struct CandidateProof {
    piece_length: i64,
    total_size: i64,
    v1_hashes: Vec<[u8; 20]>,
    v2_files: BTreeMap<i32, V2FileProof>,
    merkle_tree: Option<MerkleTorrent>,
    sha1_hints: BTreeMap<i32, [u8; 20]>,
    synthetic_files: BTreeSet<i32>,
}

pub(crate) struct V2FileProof {
    verification: MerkleVerification,
}

impl CandidateProof {
    pub(crate) fn v1(piece_length: i64, total_size: i64, v1_hashes: Vec<[u8; 20]>) -> Self {
        Self {
            piece_length,
            total_size,
            v1_hashes,
            v2_files: BTreeMap::new(),
            merkle_tree: None,
            sha1_hints: BTreeMap::new(),
            synthetic_files: BTreeSet::new(),
        }
    }

    pub(crate) fn v2(piece_length: i64, total_size: i64) -> Self {
        Self {
            piece_length,
            total_size,
            v1_hashes: Vec::new(),
            v2_files: BTreeMap::new(),
            merkle_tree: None,
            sha1_hints: BTreeMap::new(),
            synthetic_files: BTreeSet::new(),
        }
    }

    pub(crate) fn merkle(
        piece_length: i64,
        total_size: i64,
        merkle_tree: Option<MerkleTorrent>,
    ) -> Self {
        Self {
            piece_length,
            total_size,
            v1_hashes: Vec::new(),
            v2_files: BTreeMap::new(),
            merkle_tree,
            sha1_hints: BTreeMap::new(),
            synthetic_files: BTreeSet::new(),
        }
    }

    pub(crate) fn with_v2_file(
        mut self,
        file_index: i32,
        file_size: i64,
        root: [u8; 32],
        layer: Option<&[u8]>,
    ) -> Self {
        if file_size <= 0 || self.piece_length <= 0 {
            return self;
        }
        if let Some(verification) =
            MerkleVerification::from_layer(root, self.piece_length as u64, file_size as u64, layer)
        {
            self.v2_files
                .insert(file_index, V2FileProof { verification });
        }
        self
    }

    pub(crate) fn with_sha1_hint(mut self, file_index: i32, digest: [u8; 20]) -> Self {
        self.sha1_hints.insert(file_index, digest);
        self
    }

    pub(crate) fn with_synthetic(mut self, file_index: i32) -> Self {
        self.synthetic_files.insert(file_index);
        self
    }

    pub(crate) fn is_synthetic(&self, file_index: i32) -> bool {
        self.synthetic_files.contains(&file_index)
    }

    /// Return all piece indices wholly contained in `[file_offset, file_offset + file_size)`,
    /// along with each piece's `(piece_index, file_read_offset, piece_byte_len)`.
    pub(crate) fn contained_pieces(
        &self,
        file_offset: i64,
        file_size: i64,
    ) -> Vec<(u32, u64, usize)> {
        if self.piece_length <= 0 || file_size <= 0 || self.total_size <= 0 {
            return Vec::new();
        }
        let Some(file_end) = file_offset.checked_add(file_size) else {
            return Vec::new();
        };
        let first_piece = if file_offset % self.piece_length == 0 {
            file_offset / self.piece_length
        } else {
            (file_offset / self.piece_length) + 1
        };
        let mut pieces = Vec::new();
        let mut piece = first_piece;
        while let Some(piece_start) = piece.checked_mul(self.piece_length) {
            if piece_start >= file_end || piece_start >= self.total_size {
                break;
            }
            let Some(piece_end) = piece_start
                .checked_add(self.piece_length)
                .map(|e| e.min(self.total_size))
            else {
                break;
            };
            if piece_end > file_end || piece_end <= piece_start {
                break;
            }
            let Ok(len) = usize::try_from(piece_end - piece_start) else {
                break;
            };
            if len == 0 || len > MAX_PIECE as usize {
                break;
            }
            let Ok(read_offset) = u64::try_from(piece_start - file_offset) else {
                break;
            };
            let Ok(index) = u32::try_from(piece) else {
                break;
            };
            pieces.push((index, read_offset, len));
            piece += 1;
        }
        pieces
    }

    /// Synchronously verify a single disk candidate against all applicable torrent proofs.
    /// For hybrid torrents, both BEP 52 v2 and v1 piece hashes must agree.
    pub(crate) fn verify_path_sync(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        disk_path: &Path,
    ) -> MatchOutcome {
        if self.is_synthetic(file_index) {
            return MatchOutcome::Mismatch;
        }
        let Ok(meta) = std::fs::symlink_metadata(disk_path) else {
            return MatchOutcome::Mismatch;
        };
        if !meta.is_file() || meta.len() as i64 != file_size {
            return MatchOutcome::Mismatch;
        }
        if file_size == 0 {
            return MatchOutcome::Verified;
        }

        let mut verified_any = false;

        // 1. BEP 52 v2 / hybrid per-file proof: verify every piece of the file.
        // For hybrids (v1_hashes present), check both the v2 Merkle digest and
        // the v1 SHA-1 digest including explicit BEP 47 padding via verify_hybrid_piece.
        if let Some(v2) = self.v2_files.get(&file_index) {
            let piece_len = self.piece_length as u64;
            let count = v2.verification.num_pieces();
            let is_hybrid = !self.v1_hashes.is_empty();
            if is_hybrid && file_offset % self.piece_length != 0 {
                return MatchOutcome::Mismatch;
            }
            let v1_start_piece = if is_hybrid {
                (file_offset / self.piece_length) as u32
            } else {
                0
            };
            let Ok(mut file) = std::fs::File::open(disk_path) else {
                return MatchOutcome::Mismatch;
            };
            for local_idx in 0..count {
                let remaining = (file_size as u64).saturating_sub(u64::from(local_idx) * piece_len);
                let len = remaining.min(piece_len) as usize;
                if len == 0 || len > MAX_PIECE as usize {
                    return MatchOutcome::Mismatch;
                }
                let mut buf = vec![0u8; len];
                if file.read_exact(&mut buf).is_err() {
                    return MatchOutcome::Mismatch;
                }
                if is_hybrid {
                    let v1_idx = v1_start_piece + local_idx;
                    let Some(&v1_hash) = self.v1_hashes.get(v1_idx as usize) else {
                        return MatchOutcome::Mismatch;
                    };
                    let piece_end = i64::from(v1_idx + 1) * self.piece_length;
                    if (buf.len() as u64) < piece_len && piece_end <= self.total_size {
                        buf.resize(piece_len as usize, 0);
                    }
                    if !v2
                        .verification
                        .verify_hybrid_piece(local_idx, &buf, v1_hash)
                    {
                        return MatchOutcome::Mismatch;
                    }
                } else if !v2.verification.verify_piece(local_idx, &buf) {
                    return MatchOutcome::Mismatch;
                }
            }
            verified_any = true;
        }

        // 2. Pure V1: verify every wholly-contained piece.
        if self.v2_files.get(&file_index).is_none() && !self.v1_hashes.is_empty() {
            let contained = self.contained_pieces(file_offset, file_size);
            if !contained.is_empty() {
                let Ok(mut file) = std::fs::File::open(disk_path) else {
                    return MatchOutcome::Mismatch;
                };
                for (piece_idx, read_offset, len) in contained {
                    let Some(&expected_hash) = self.v1_hashes.get(piece_idx as usize) else {
                        return MatchOutcome::Mismatch;
                    };
                    if file.seek(SeekFrom::Start(read_offset)).is_err() {
                        return MatchOutcome::Mismatch;
                    }
                    let mut buf = vec![0u8; len];
                    if file.read_exact(&mut buf).is_err() {
                        return MatchOutcome::Mismatch;
                    }
                    if !PieceHash::from(expected_hash).matches(&buf) {
                        return MatchOutcome::Mismatch;
                    }
                }
                verified_any = true;
            }
        }

        // 3. BEP 30 Merkle: for a single-file torrent, authenticate the full
        // candidate against the trusted Merkle root; otherwise require every
        // wholly-contained piece to have an authenticated leaf that matches.
        if let Some(ref tree) = self.merkle_tree {
            if file_offset == 0 && file_size == self.total_size {
                let piece_len = self.piece_length as usize;
                if piece_len == 0 || piece_len > MAX_PIECE as usize {
                    return MatchOutcome::Mismatch;
                }
                let Ok(mut file) = std::fs::File::open(disk_path) else {
                    return MatchOutcome::Mismatch;
                };
                let mut leaves = Vec::with_capacity(tree.piece_count() as usize);
                let mut remaining = file_size as usize;
                while remaining > 0 {
                    let len = remaining.min(piece_len);
                    let mut buf = vec![0u8; len];
                    if file.read_exact(&mut buf).is_err() {
                        return MatchOutcome::Mismatch;
                    }
                    leaves.push(Sha1::digest(&buf).into());
                    remaining -= len;
                }
                if !tree.clone().install(&leaves) {
                    return MatchOutcome::Mismatch;
                }
                verified_any = true;
            } else {
                let contained = self.contained_pieces(file_offset, file_size);
                if !contained.is_empty()
                    && contained
                        .iter()
                        .all(|(idx, _, _)| tree.authenticated_leaf(*idx).is_some())
                {
                    let Ok(mut file) = std::fs::File::open(disk_path) else {
                        return MatchOutcome::Mismatch;
                    };
                    for (piece_idx, read_offset, len) in contained {
                        let Some(expected_hash) = tree.authenticated_leaf(piece_idx) else {
                            return MatchOutcome::Mismatch;
                        };
                        if file.seek(SeekFrom::Start(read_offset)).is_err() {
                            return MatchOutcome::Mismatch;
                        }
                        let mut buf = vec![0u8; len];
                        if file.read_exact(&mut buf).is_err() {
                            return MatchOutcome::Mismatch;
                        }
                        if !PieceHash::from(expected_hash).matches(&buf) {
                            return MatchOutcome::Mismatch;
                        }
                    }
                    verified_any = true;
                }
            }
        }

        // 3. BEP 47 per-file SHA-1 attribute hint (if present).
        if let Some(&expected_sha1) = self.sha1_hints.get(&file_index) {
            match file_sha1(disk_path) {
                Ok(actual) if actual == expected_sha1 => verified_any = true,
                _ => return MatchOutcome::Mismatch,
            }
        }

        if verified_any {
            MatchOutcome::Verified
        } else {
            MatchOutcome::Unverifiable
        }
    }

    /// Select the first candidate in `candidates` that cryptographically verifies.
    /// Rejects any candidate that fails verification (`Mismatch`). When
    /// `allow_unverifiable` is true (e.g. small multi-file v1 entries sharing a
    /// boundary piece that will be verified by the full-torrent verification pass),
    /// falls back to the first `Unverifiable` candidate.
    pub(crate) async fn select_candidate<'a>(
        self: &std::sync::Arc<Self>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        candidates: &[&'a (i64, String)],
        allow_unverifiable: bool,
    ) -> Result<Option<&'a (i64, String)>> {
        if candidates.is_empty() || self.is_synthetic(file_index) {
            return Ok(None);
        }
        let paths: Vec<PathBuf> = candidates.iter().map(|(_, p)| PathBuf::from(p)).collect();
        let proof = std::sync::Arc::clone(self);
        let chosen = tokio::task::spawn_blocking(move || {
            let mut first_unverifiable = None;
            for (idx, path) in paths.iter().enumerate() {
                match proof.verify_path_sync(file_index, file_offset, file_size, path) {
                    MatchOutcome::Verified => return Some(idx),
                    MatchOutcome::Mismatch => continue,
                    MatchOutcome::Unverifiable => {
                        if allow_unverifiable && first_unverifiable.is_none() {
                            first_unverifiable = Some(idx);
                        }
                    }
                }
            }
            first_unverifiable
        })
        .await?;
        Ok(chosen.map(|idx| candidates[idx]))
    }
}

fn file_sha1(path: &Path) -> std::io::Result<[u8; 20]> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha1::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0052::merkle::merkle_root;
    use rand::rngs::StdRng;
    use rand::{RngCore, SeedableRng};
    use std::sync::Arc;

    fn sha1_pieces(stream: &[u8], piece_len: usize) -> Vec<[u8; 20]> {
        stream
            .chunks(piece_len)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect()
    }

    #[tokio::test]
    async fn property_v1_resolution_never_binds_same_size_or_equal_prefix_decoy() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rng = StdRng::seed_from_u64(0x5EED_C0DE_0001);

        let cases: &[(usize, usize, usize)] = &[
            // (piece_len, prefix_len, file_len)
            (16_384, 0, 16_384),     // exact single piece
            (16_384, 0, 5_123),      // single-file smaller than piece_len
            (16_384, 16_384, 7_777), // final short piece aligned to piece boundary
            (16_384, 3_333, 40_000), // unaligned multi-piece file
            (32_768, 0, 65_536),     // two-piece file (tests equal-prefix decoy!)
            (32_768, 1_024, 98_304), // larger piece size, unaligned
        ];

        for (case_idx, &(piece_len, prefix_len, file_len)) in cases.iter().enumerate() {
            let mut prefix = vec![0u8; prefix_len];
            let mut real_bytes = vec![0u8; file_len];
            rng.fill_bytes(&mut prefix);
            rng.fill_bytes(&mut real_bytes);

            let mut stream = Vec::with_capacity(prefix_len + file_len);
            stream.extend_from_slice(&prefix);
            stream.extend_from_slice(&real_bytes);

            let hashes = sha1_pieces(&stream, piece_len);
            let proof = Arc::new(CandidateProof::v1(
                piece_len as i64,
                stream.len() as i64,
                hashes,
            ));

            // Create decoys: one mutating the first contained piece, and one mutating
            // the LAST contained piece (equal-prefix decoy!).
            let contained = proof.contained_pieces(prefix_len as i64, file_len as i64);
            assert!(!contained.is_empty());
            let mut candidates: Vec<(i64, String)> = Vec::new();
            for (decoy_i, &(_, read_off, _)) in [contained[0], *contained.last().unwrap()]
                .iter()
                .enumerate()
            {
                let mut decoy_bytes = real_bytes.clone();
                decoy_bytes[read_off as usize] ^= (decoy_i + 1) as u8;
                let decoy_path = dir.path().join(format!("c{case_idx}_decoy_{decoy_i}.bin"));
                std::fs::write(&decoy_path, &decoy_bytes)?;
                candidates.push((
                    decoy_i as i64 + 1,
                    decoy_path.to_string_lossy().into_owned(),
                ));
            }

            // Invariant: decoys alone must be rejected completely.
            let decoy_refs: Vec<&(i64, String)> = candidates.iter().collect();
            let rejected = proof
                .select_candidate(0, prefix_len as i64, file_len as i64, &decoy_refs, false)
                .await?;
            assert!(
                rejected.is_none(),
                "case {case_idx}: bound decoy when no real file existed"
            );

            // Add the real file at the end and verify it is selected.
            let real_path = dir.path().join(format!("c{case_idx}_real.bin"));
            std::fs::write(&real_path, &real_bytes)?;
            candidates.push((99, real_path.to_string_lossy().into_owned()));
            let all_refs: Vec<&(i64, String)> = candidates.iter().collect();

            let selected = proof
                .select_candidate(0, prefix_len as i64, file_len as i64, &all_refs, false)
                .await?;
            assert_eq!(
                selected.map(|(id, _)| *id),
                Some(99),
                "case {case_idx}: failed to select true file past decoys"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn v2_proof_distinguishes_sub_piece_and_multi_piece_equal_prefix_decoys() -> Result<()> {
        let dir = tempfile::tempdir()?;
        // 1) Sub-piece file
        let real = b"tiny-sub-piece-file-content";
        let decoy = b"tiny-sub-piece-file-xxxxxxx";
        let decoy_path = dir.path().join("decoy.txt");
        let real_path = dir.path().join("real.txt");
        std::fs::write(&decoy_path, decoy)?;
        std::fs::write(&real_path, real)?;

        let root = merkle_root(real);
        let proof = Arc::new(CandidateProof::v2(16_384, real.len() as i64).with_v2_file(
            0,
            real.len() as i64,
            root,
            None,
        ));
        let candidates = vec![
            (1, decoy_path.to_string_lossy().into_owned()),
            (2, real_path.to_string_lossy().into_owned()),
        ];
        let refs: Vec<&(i64, String)> = candidates.iter().collect();
        assert_eq!(
            proof
                .select_candidate(0, 0, real.len() as i64, &refs, false)
                .await?
                .map(|(id, _)| *id),
            Some(2)
        );

        // 2) Multi-piece v2 file with equal-prefix decoy (piece 0 identical, piece 1 differs).
        let mut multi_real = vec![0xAAu8; 16_384];
        multi_real.extend_from_slice(&[0xBBu8; 16_384]);
        let mut multi_decoy = multi_real.clone();
        multi_decoy[20_000] ^= 0xFF;

        let m_decoy = dir.path().join("multi_decoy.bin");
        let m_real = dir.path().join("multi_real.bin");
        std::fs::write(&m_decoy, &multi_decoy)?;
        std::fs::write(&m_real, &multi_real)?;

        let multi_root = merkle_root(&multi_real);
        let layer = [
            merkle_root(&multi_real[..16_384]),
            merkle_root(&multi_real[16_384..]),
        ]
        .concat();
        let multi_proof = Arc::new(
            CandidateProof::v2(16_384, multi_real.len() as i64).with_v2_file(
                0,
                multi_real.len() as i64,
                multi_root,
                Some(&layer),
            ),
        );
        let m_candidates = vec![
            (10, m_decoy.to_string_lossy().into_owned()),
            (20, m_real.to_string_lossy().into_owned()),
        ];
        let m_refs: Vec<&(i64, String)> = m_candidates.iter().collect();
        assert_eq!(
            multi_proof
                .select_candidate(0, 0, multi_real.len() as i64, &m_refs, false)
                .await?
                .map(|(id, _)| *id),
            Some(20)
        );
        Ok(())
    }

    #[tokio::test]
    async fn hybrid_rejects_inconsistent_v1_v2_and_unverifiable_never_binds() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let data = vec![0x42u8; 16_384];
        let path = dir.path().join("hybrid.bin");
        std::fs::write(&path, &data)?;

        // Valid v2 root, WRONG v1 hash -> hybrid must reject (including short padded hybrid!).
        let short_data = b"short";
        let short_path = dir.path().join("short_hybrid.bin");
        std::fs::write(&short_path, short_data)?;
        let mut padded_piece = short_data.to_vec();
        padded_piece.resize(16_384, 0);
        let good_v1: [u8; 20] = Sha1::digest(&padded_piece).into();
        let bad_v1 = [0x99u8; 20];
        let short_v2_root = merkle_root(short_data);

        let bad_hybrid = Arc::new(
            CandidateProof::v1(16_384, 32_768, vec![bad_v1, [0u8; 20]]).with_v2_file(
                0,
                short_data.len() as i64,
                short_v2_root,
                None,
            ),
        );
        let short_cands = vec![(1, short_path.to_string_lossy().into_owned())];
        let short_refs: Vec<&(i64, String)> = short_cands.iter().collect();
        assert!(
            bad_hybrid
                .select_candidate(0, 0, short_data.len() as i64, &short_refs, false)
                .await?
                .is_none(),
            "padded hybrid with wrong v1 hash must be rejected"
        );

        let good_hybrid = Arc::new(
            CandidateProof::v1(16_384, 32_768, vec![good_v1, [0u8; 20]]).with_v2_file(
                0,
                short_data.len() as i64,
                short_v2_root,
                None,
            ),
        );
        assert_eq!(
            good_hybrid
                .select_candidate(0, 0, short_data.len() as i64, &short_refs, false)
                .await?
                .map(|(id, _)| *id),
            Some(1),
            "padded hybrid with matching v1 and v2 hashes must verify"
        );

        let wrong_v1 = [0x99u8; 20];
        let v2_root = merkle_root(&data);
        let hybrid = Arc::new(
            CandidateProof::v1(16_384, data.len() as i64, vec![wrong_v1]).with_v2_file(
                0,
                data.len() as i64,
                v2_root,
                None,
            ),
        );
        let candidates = vec![(1, path.to_string_lossy().into_owned())];
        let refs: Vec<&(i64, String)> = candidates.iter().collect();
        assert!(
            hybrid
                .select_candidate(0, 0, data.len() as i64, &refs, false)
                .await?
                .is_none()
        );

        // Unverifiable small file sharing piece 0 with another file must NOT bind blindly.
        let tiny = dir.path().join("tiny.nfo");
        std::fs::write(&tiny, b"hello")?;
        let unv_proof = Arc::new(CandidateProof::v1(16_384, 32_768, vec![[0u8; 20]; 2]));
        let tiny_cands = vec![(1, tiny.to_string_lossy().into_owned())];
        let tiny_refs: Vec<&(i64, String)> = tiny_cands.iter().collect();
        assert!(
            unv_proof
                .select_candidate(0, 0, 5, &tiny_refs, false)
                .await?
                .is_none()
        );

        // Synthetic (symlink/padding) entry must never bind even for 0-byte files.
        let empty = dir.path().join("empty.bin");
        std::fs::write(&empty, b"")?;
        let synth_proof = Arc::new(CandidateProof::v1(16_384, 0, vec![]).with_synthetic(0));
        let empty_cands = vec![(1, empty.to_string_lossy().into_owned())];
        let empty_refs: Vec<&(i64, String)> = empty_cands.iter().collect();
        assert!(
            synth_proof
                .select_candidate(0, 0, 0, &empty_refs, false)
                .await?
                .is_none()
        );
        Ok(())
    }
}
