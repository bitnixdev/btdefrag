//! Content-verified file resolution: matches complete and incomplete ("swiss
//! cheese", truncated, or boundary-modified) files by cryptographic piece hashes
//! (v1 SHA-1, BEP 52 v2 Merkle layers, hybrid v1+v2, BEP 30 Merkle) without
//! relying on filenames or requiring exact sizes. Never binds zero-verified decoys
//! or sparse all-zero holes.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use sha1::{Digest, Sha1};

use crate::bep::bep_0003::piece::PieceHash;
use crate::bep::bep_0030::MerkleTorrent;
use crate::bep::bep_0052::merkle::{MerkleTree, MerkleVerification, zero_piece_merkle_hash};
use crate::storage::verification::MAX_PIECE;

/// Outcome of cryptographically checking a disk candidate against a torrent entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MatchOutcome {
    /// Every byte of the torrent entry is cryptographically authenticated at exact size.
    Complete { verified: u32, total: u32 },
    /// Every wholly-contained interior piece matched at exact size, but unchecked
    /// boundary bytes shared with neighboring files remain (pure v1 / BEP 30).
    InteriorVerified { verified: u32, total: u32 },
    /// At least one non-zero cryptographic piece matched, while some pieces are
    /// missing, zero-holes, or differ (swiss cheese / truncated / modified boundary).
    Partial { verified: u32, total: u32 },
    /// Zero pieces matched (or non-regular/synthetic file, or sparse zero hole only).
    Mismatch,
    /// No wholly-contained piece or per-file digest is available for this entry.
    Unverifiable,
}

impl MatchOutcome {
    pub(crate) fn is_complete(self) -> bool {
        matches!(self, Self::Complete { .. })
    }

    /// Ordering rank: `Complete` > `InteriorVerified` > `Partial(most verified)`.
    pub(crate) fn rank(self) -> Option<(u8, u32)> {
        match self {
            Self::Complete { verified, .. } => Some((3, verified)),
            Self::InteriorVerified { verified, .. } => Some((2, verified)),
            Self::Partial { verified, .. } => Some((1, verified)),
            Self::Mismatch | Self::Unverifiable => None,
        }
    }

    pub(crate) fn verified_pieces(self) -> u32 {
        match self {
            Self::Complete { verified, .. }
            | Self::InteriorVerified { verified, .. }
            | Self::Partial { verified, .. } => verified,
            Self::Mismatch | Self::Unverifiable => 0,
        }
    }
}

/// Upper bound on candidate disk size for non-exact-size partial matching:
/// allows all truncated files (`< file_size`) and slightly larger files with
/// modified/appended tails without hashing huge unrelated files against tiny entries.
pub(crate) fn max_partial_candidate_size(file_size: i64, piece_length: i64) -> i64 {
    let margin = (file_size / 10).max(piece_length.saturating_mul(2));
    file_size.saturating_add(margin)
}

fn is_all_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|&b| b == 0)
}

fn zero_sha1(len: usize) -> [u8; 20] {
    const ZEROS: [u8; 64 * 1024] = [0u8; 64 * 1024];
    let mut hasher = Sha1::new();
    let mut remaining = len;
    while remaining > 0 {
        let chunk = remaining.min(ZEROS.len());
        hasher.update(&ZEROS[..chunk]);
        remaining -= chunk;
    }
    hasher.finalize().into()
}

fn zero_merkle_slice(len: usize, piece_length: u64, file_size: u64) -> [u8; 32] {
    if len as u64 == piece_length && file_size > piece_length {
        return zero_piece_merkle_hash(piece_length);
    }
    let zeros = vec![0u8; len];
    MerkleTree::from_data(&zeros, piece_length, file_size).root()
}

/// Bounded accounting shared by exact lookup, the index, and hit verification.
/// An inaccessible alias must not prevent checking a healthy alternative.
#[derive(Default)]
pub(crate) struct CandidateReads {
    checks: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    index_hash_bytes: std::sync::atomic::AtomicU64,
    retryable: std::sync::atomic::AtomicUsize,
    permanent: std::sync::atomic::AtomicUsize,
}

impl CandidateReads {
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn index_hash_bytes(&self) -> u64 {
        self.index_hash_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn opened(&self, path: &Path) -> std::io::Result<impl Read + Seek + '_> {
        use rustix::fs::{Mode, OFlags, open};

        struct Measured<'a>(std::fs::File, &'a CandidateReads);
        impl Read for Measured<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                let n = self.0.read(buf)?;
                self.1
                    .bytes
                    .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
                Ok(n)
            }
        }
        impl Seek for Measured<'_> {
            fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
                self.0.seek(pos)
            }
        }
        // A once-regular candidate may now be a FIFO (or a link to one).
        // Reject replacements on the opened descriptor. Checking the name
        // before a blocking open would still race a rename.
        let flags =
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::NOCTTY;
        let file = std::fs::File::from(open(path, flags, Mode::empty())?);
        if !file.metadata()?.is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "candidate is not a regular file",
            ));
        }
        Ok(Measured(file, self))
    }

    /// Count completed probes and proof checks, including unsuccessful reads.
    /// Multiple checks may be needed for the same disk path.
    pub(crate) fn checks(&self) -> u64 {
        self.checks.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn checked<T>(&self, path: &Path, result: std::io::Result<T>) -> Option<T> {
        self.checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.record(path, &error);
                None
            }
        }
    }

    pub(crate) fn record(&self, path: &Path, error: &std::io::Error) {
        self.record_at(path.display(), error);
    }

    pub(crate) fn record_at(&self, location: impl std::fmt::Display, error: &std::io::Error) {
        let retryable = super::transient_read(error.kind())
            || error.kind() == std::io::ErrorKind::UnexpectedEof;
        let count = if retryable {
            &self.retryable
        } else {
            &self.permanent
        };
        if count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
            log::warn!("verification read failed (retryable={retryable}) {location}: {error}");
        }
    }

    pub(crate) fn incomplete(&self) -> bool {
        self.needs_retry() || self.permanent.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    pub(crate) fn needs_retry(&self) -> bool {
        self.retryable.load(std::sync::atomic::Ordering::Relaxed) > 0
    }
}

/// Cryptographic evidence carried by a torrent for selecting among disk candidates.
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
    root: [u8; 32],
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
                .insert(file_index, V2FileProof { root, verification });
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

    // BEP 30 can learn more authenticated leaves during the search.
    pub(crate) fn fixed_coverage(&self) -> bool {
        self.merkle_tree.is_none()
    }

    // Complete may mean only a whole-file hint. Only a full, nonempty
    // vector of checked wire pieces can replace a subsequent layout read.
    pub(crate) fn whole_v1(
        &self,
        offset: i64,
        size: i64,
        outcome: MatchOutcome,
    ) -> Option<&[[u8; 20]]> {
        let MatchOutcome::Complete { verified, total } = outcome else {
            return None;
        };
        let end = offset.checked_add(size)?;
        let length = self.piece_length;
        if offset < 0
            || size <= 0
            || end > self.total_size
            || length <= 0
            || offset % length != 0
            || (end != self.total_size && end % length != 0)
            || !self.v2_files.is_empty()
            || self.merkle_tree.is_some()
            || verified != total
            || i64::from(total) != 1 + (size - 1) / length
            || self.v1_hashes.len() as i64 != 1 + (self.total_size - 1) / length
        {
            return None;
        }
        let start = usize::try_from(offset / length).ok()?;
        self.v1_hashes
            .get(start..start.checked_add(total as usize)?)
    }

    pub(crate) fn piece_length(&self) -> i64 {
        self.piece_length
    }

    pub(crate) fn v2_root(&self, file_index: i32) -> Option<[u8; 32]> {
        self.v2_files.get(&file_index).map(|v| v.root)
    }

    pub(crate) fn v2_piece_hashes(&self, file_index: i32) -> Option<&[[u8; 32]]> {
        self.v2_files
            .get(&file_index)
            .and_then(|v| v.verification.piece_hashes())
    }

    pub(crate) fn v1_or_merkle_piece_hash(&self, piece_index: u32) -> Option<[u8; 20]> {
        self.v1_hashes
            .get(piece_index as usize)
            .copied()
            .or_else(|| {
                self.merkle_tree
                    .as_ref()
                    .and_then(|tree| tree.authenticated_leaf(piece_index))
            })
    }

    pub(crate) fn has_v1_or_merkle(&self) -> bool {
        !self.v1_hashes.is_empty() || self.merkle_tree.is_some()
    }

    /// True if a pure v1 or BEP 30 entry shares its first or last piece with a
    /// neighboring file in the torrent stream (so full boundary verification
    /// depends on neighboring files in the layout).
    pub(crate) fn has_shared_boundary(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
    ) -> bool {
        if self.v2_files.contains_key(&file_index)
            || !self.has_v1_or_merkle()
            || file_size <= 0
            || self.piece_length <= 0
        {
            return false;
        }
        let head_shared = file_offset % self.piece_length != 0;
        let file_end = file_offset.saturating_add(file_size);
        let tail_shared = file_end < self.total_size && file_end % self.piece_length != 0;
        head_shared || tail_shared
    }

    /// Deterministic fingerprint of this target's currently authenticated proof
    /// coverage (v2 root/layer, v1 hashes, and BEP 30 authenticated leaves) so
    /// caches invalidate when new BEP 30 Merkle proofs are learned without
    /// thrashing on unrelated `have_pieces` updates.
    pub(crate) fn authenticated_coverage_fingerprint(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
    ) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.piece_length.hash(&mut hasher);
        self.total_size.hash(&mut hasher);
        self.v1_hashes.len().hash(&mut hasher);
        if let Some(v2) = self.v2_files.get(&file_index) {
            true.hash(&mut hasher);
            v2.root.hash(&mut hasher);
            v2.verification
                .piece_hashes()
                .map(|p| p.len())
                .hash(&mut hasher);
        } else {
            false.hash(&mut hasher);
        }
        if let Some(ref tree) = self.merkle_tree {
            true.hash(&mut hasher);
            for (piece_idx, _, _) in self.contained_pieces(file_offset, file_size) {
                if let Some(leaf) = tree.authenticated_leaf(piece_idx) {
                    piece_idx.hash(&mut hasher);
                    leaf.hash(&mut hasher);
                }
            }
        } else {
            false.hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Minimum candidate disk size that can cryptographically verify at least one
    /// piece of the torrent entry. Returns `None` if no piece can be verified.
    pub(crate) fn min_verifiable_size(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
    ) -> Option<i64> {
        if self.is_synthetic(file_index) || file_size <= 0 || self.piece_length <= 0 {
            return None;
        }
        if self.v2_files.contains_key(&file_index) {
            return Some(file_size.min(self.piece_length));
        }
        if !self.v1_hashes.is_empty() {
            let contained = self.contained_pieces(file_offset, file_size);
            if let Some(&(_, read_offset, len)) = contained.first() {
                return i64::try_from(read_offset.saturating_add(len as u64)).ok();
            }
        }
        if let Some(ref tree) = self.merkle_tree {
            let contained = self.contained_pieces(file_offset, file_size);
            if let Some(min_end) = contained
                .into_iter()
                .filter(|(idx, _, _)| tree.authenticated_leaf(*idx).is_some())
                .map(|(_, read_offset, len)| read_offset.saturating_add(len as u64))
                .min()
            {
                return i64::try_from(min_end).ok();
            }
        }
        None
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
    ///
    /// Supports both complete files and incomplete ("swiss cheese", truncated, or
    /// boundary-modified) files. For hybrid torrents, every verified piece must
    /// satisfy BOTH the BEP 52 v2 Merkle hash and the v1 SHA-1 hash.
    ///
    /// Pure v1 / BEP 30 entries with unchecked boundary bytes shared with neighboring
    /// files return `InteriorVerified` rather than `Complete` unless a full-file digest
    /// also authenticates the boundary bytes.
    ///
    /// To prevent false matches on sparse all-zero holes, a `Partial` match requires
    /// at least one verified NON-ZERO piece.
    pub(crate) fn try_verify_path_sync(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        disk_path: &Path,
    ) -> std::io::Result<MatchOutcome> {
        self.verify_reporting(
            file_index,
            file_offset,
            file_size,
            disk_path,
            &CandidateReads::default(),
        )
    }

    pub(crate) fn verify_reporting(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        disk_path: &Path,
        reads: &CandidateReads,
    ) -> std::io::Result<MatchOutcome> {
        if self.is_synthetic(file_index) {
            return Ok(MatchOutcome::Mismatch);
        }
        let meta = std::fs::symlink_metadata(disk_path)?;
        if !meta.is_file() {
            return Ok(MatchOutcome::Mismatch);
        }
        let Ok(disk_size) = i64::try_from(meta.len()) else {
            return Ok(MatchOutcome::Mismatch);
        };
        self.verify_extent(
            file_index,
            file_offset,
            file_size,
            disk_path,
            disk_size,
            reads,
        )
    }

    // A short file is a valid candidate. A short read *within* its observed
    // extent is a failed check, never evidence for a lower-ranked partial.
    fn verify_extent(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        disk_path: &Path,
        disk_size: i64,
        reads: &CandidateReads,
    ) -> std::io::Result<MatchOutcome> {
        if file_size == 0 {
            return Ok(if disk_size == 0 {
                MatchOutcome::Complete {
                    verified: 0,
                    total: 0,
                }
            } else {
                MatchOutcome::Mismatch
            });
        }
        if disk_size == 0 {
            return Ok(MatchOutcome::Mismatch);
        }

        let exact_size = disk_size == file_size;
        // (verified, verified_nonzero, total, covers_entire_file)
        let mut piece_result: Option<(u32, u32, u32, bool)> = None;

        // 1. BEP 52 v2 / hybrid per-file proof: verify every piece within disk_size.
        // For hybrids (v1_hashes present), check both the v2 Merkle digest and
        // the v1 SHA-1 digest including explicit BEP 47 padding via verify_hybrid_piece.
        if let Some(v2) = self.v2_files.get(&file_index) {
            let piece_len = self.piece_length as u64;
            let count = v2.verification.num_pieces();
            let is_hybrid = !self.v1_hashes.is_empty();
            if is_hybrid && file_offset % self.piece_length != 0 {
                return Ok(MatchOutcome::Mismatch);
            }
            let v1_start_piece = if is_hybrid {
                (file_offset / self.piece_length) as u32
            } else {
                0
            };
            let mut file = reads.opened(disk_path)?;
            let mut verified = 0u32;
            let mut verified_nonzero = 0u32;
            for local_idx in 0..count {
                let piece_start = u64::from(local_idx) * piece_len;
                let remaining = (file_size as u64).saturating_sub(piece_start);
                let len = remaining.min(piece_len) as usize;
                if len == 0 || len > MAX_PIECE as usize {
                    return Ok(MatchOutcome::Mismatch);
                }
                if piece_start.saturating_add(len as u64) > disk_size as u64 {
                    break;
                }
                let mut buf = vec![0u8; len];
                file.read_exact(&mut buf)?;
                let zero = is_all_zero(&buf);
                let ok = if is_hybrid {
                    let v1_idx = v1_start_piece + local_idx;
                    match self.v1_hashes.get(v1_idx as usize) {
                        Some(&v1_hash) => {
                            let piece_end = i64::from(v1_idx + 1) * self.piece_length;
                            if (buf.len() as u64) < piece_len && piece_end <= self.total_size {
                                buf.resize(piece_len as usize, 0);
                            }
                            v2.verification
                                .verify_hybrid_piece(local_idx, &buf, v1_hash)
                        }
                        None => false,
                    }
                } else {
                    v2.verification.verify_piece(local_idx, &buf)
                };
                if ok {
                    verified += 1;
                    if !zero {
                        verified_nonzero += 1;
                    }
                }
            }
            // V2/hybrid per-file proofs cover 100% of the file's bytes.
            piece_result = Some((verified, verified_nonzero, count, true));
        }

        // 2. Pure V1: verify every wholly-contained piece within disk_size.
        if piece_result.is_none() && !self.v1_hashes.is_empty() {
            let contained = self.contained_pieces(file_offset, file_size);
            if !contained.is_empty() {
                let mut file = reads.opened(disk_path)?;
                let total = contained.len() as u32;
                let covered_bytes: u64 = contained.iter().map(|&(_, _, len)| len as u64).sum();
                let covers_entire_file = covered_bytes == file_size as u64;
                let mut verified = 0u32;
                let mut verified_nonzero = 0u32;
                for (piece_idx, read_offset, len) in contained {
                    if read_offset.saturating_add(len as u64) > disk_size as u64 {
                        continue;
                    }
                    let Some(&expected_hash) = self.v1_hashes.get(piece_idx as usize) else {
                        continue;
                    };
                    file.seek(SeekFrom::Start(read_offset))?;
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    let zero = is_all_zero(&buf);
                    if PieceHash::from(expected_hash).matches(&buf) {
                        verified += 1;
                        if !zero {
                            verified_nonzero += 1;
                        }
                    }
                }
                piece_result = Some((verified, verified_nonzero, total, covers_entire_file));
            }
        }

        // 3. BEP 30 Merkle: for a single-file torrent, authenticate the full
        // candidate against the trusted Merkle root (or fall back to authenticated
        // leaves if partial); otherwise verify authenticated wholly-contained leaves
        // while always counting ALL expected pieces in `total`.
        if piece_result.is_none()
            && let Some(ref tree) = self.merkle_tree
        {
            if file_offset == 0 && file_size == self.total_size && exact_size {
                let piece_len = self.piece_length as usize;
                if piece_len == 0 || piece_len > MAX_PIECE as usize {
                    return Ok(MatchOutcome::Mismatch);
                }
                let mut file = reads.opened(disk_path)?;
                let mut leaves = Vec::with_capacity(tree.piece_count() as usize);
                let mut remaining = file_size as usize;
                let mut any_nonzero = false;
                while remaining > 0 {
                    let len = remaining.min(piece_len);
                    let mut buf = vec![0u8; len];
                    file.read_exact(&mut buf)?;
                    if !is_all_zero(&buf) {
                        any_nonzero = true;
                    }
                    leaves.push(Sha1::digest(&buf).into());
                    remaining -= len;
                }
                if tree.clone().install(&leaves) {
                    let total = tree.piece_count();
                    piece_result = Some((total, if any_nonzero { total } else { 0 }, total, true));
                }
            }
            if piece_result.is_none() {
                let contained = self.contained_pieces(file_offset, file_size);
                let total_expected = if file_offset == 0 && file_size == self.total_size {
                    tree.piece_count()
                } else {
                    contained.len() as u32
                };
                let covered_bytes: u64 = contained.iter().map(|&(_, _, len)| len as u64).sum();
                let covers_entire_file = covered_bytes == file_size as u64;
                let auth_contained: Vec<_> = contained
                    .into_iter()
                    .filter(|(idx, _, _)| tree.authenticated_leaf(*idx).is_some())
                    .collect();
                if !auth_contained.is_empty() {
                    let mut file = reads.opened(disk_path)?;
                    let mut verified = 0u32;
                    let mut verified_nonzero = 0u32;
                    for (piece_idx, read_offset, len) in auth_contained {
                        if read_offset.saturating_add(len as u64) > disk_size as u64 {
                            continue;
                        }
                        let Some(expected_hash) = tree.authenticated_leaf(piece_idx) else {
                            continue;
                        };
                        file.seek(SeekFrom::Start(read_offset))?;
                        let mut buf = vec![0u8; len];
                        file.read_exact(&mut buf)?;
                        let zero = is_all_zero(&buf);
                        if PieceHash::from(expected_hash).matches(&buf) {
                            verified += 1;
                            if !zero {
                                verified_nonzero += 1;
                            }
                        }
                    }
                    piece_result = Some((
                        verified,
                        verified_nonzero,
                        total_expected,
                        covers_entire_file,
                    ));
                } else if file_offset == 0 && file_size == self.total_size {
                    return Ok(MatchOutcome::Mismatch);
                }
            }
        }

        // 4. BEP 47 per-file SHA-1 attribute hint (if present).
        if let Some(&expected_sha1) = self.sha1_hints.get(&file_index) {
            let hint_matches = exact_size
                && file_sha1(reads.opened(disk_path)?, disk_size as u64)? == expected_sha1;
            match piece_result {
                Some((verified, verified_nonzero, total, _)) => {
                    if verified == total && total > 0 && hint_matches {
                        return Ok(MatchOutcome::Complete { verified, total });
                    }
                    if verified_nonzero > 0 {
                        return Ok(MatchOutcome::Partial { verified, total });
                    }
                    return Ok(MatchOutcome::Mismatch);
                }
                None => {
                    return Ok(if hint_matches {
                        MatchOutcome::Complete {
                            verified: 1,
                            total: 1,
                        }
                    } else {
                        MatchOutcome::Mismatch
                    });
                }
            }
        }

        Ok(match piece_result {
            Some((verified, verified_nonzero, total, covers_entire_file)) => {
                if total == 0 {
                    return Ok(MatchOutcome::Unverifiable);
                }
                if verified == total && exact_size {
                    if covers_entire_file {
                        MatchOutcome::Complete { verified, total }
                    } else if verified_nonzero > 0 {
                        MatchOutcome::InteriorVerified { verified, total }
                    } else {
                        MatchOutcome::Mismatch
                    }
                } else if verified_nonzero > 0 {
                    MatchOutcome::Partial { verified, total }
                } else {
                    MatchOutcome::Mismatch
                }
            }
            None => {
                if exact_size {
                    MatchOutcome::Unverifiable
                } else {
                    MatchOutcome::Mismatch
                }
            }
        })
    }

    /// Select the best candidate in `candidates` that cryptographically verifies.
    /// Always prefers `Complete` > `InteriorVerified` > `Partial(most verified)`.
    #[cfg(test)]
    pub(crate) async fn select_candidate<'a>(
        self: &Arc<Self>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        candidates: &[&'a (i64, String)],
        allow_unverifiable: bool,
    ) -> Result<Option<&'a (i64, String)>> {
        Ok(self
            .select_candidate_with_outcome(
                file_index,
                file_offset,
                file_size,
                candidates,
                allow_unverifiable,
            )
            .await?
            .map(|(candidate, _)| candidate))
    }

    #[cfg(test)]
    fn verify_path_sync(
        &self,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        path: &Path,
    ) -> MatchOutcome {
        self.try_verify_path_sync(file_index, file_offset, file_size, path)
            .expect("read test candidate")
    }

    #[cfg(test)]
    pub(crate) async fn select_candidate_with_outcome<'a>(
        self: &Arc<Self>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        candidates: &[&'a (i64, String)],
        allow_unverifiable: bool,
    ) -> Result<Option<(&'a (i64, String), MatchOutcome)>> {
        let selected = self
            .select_reporting(
                file_index,
                file_offset,
                file_size,
                candidates.iter().map(|(_, p)| PathBuf::from(p)).collect(),
                &crate::storage::capacity::IngestCapacity::configured(Some(1)),
                Arc::default(),
            )
            .await?;
        Ok(selected
            .filter(|(_, outcome)| allow_unverifiable || *outcome != MatchOutcome::Unverifiable)
            .map(|(idx, outcome)| (candidates[idx], outcome)))
    }

    /// Probe in preference order. Give queued hashes and other searches
    /// a turn between files, not just between 64-location metadata pages.
    /// The caller decides if the best unverifiable path has a valid hint.
    pub(crate) async fn select_reporting(
        self: &Arc<Self>,
        file_index: i32,
        file_offset: i64,
        file_size: i64,
        paths: Vec<PathBuf>,
        capacity: &crate::storage::capacity::IngestCapacity,
        failures: Arc<CandidateReads>,
    ) -> Result<Option<(usize, MatchOutcome)>> {
        if self.is_synthetic(file_index) {
            return Ok(None);
        }
        let mut best: Option<(usize, MatchOutcome)> = None;
        for (idx, path) in paths.into_iter().enumerate() {
            let proof = Arc::clone(self);
            let failures = Arc::clone(&failures);
            let Some(outcome) = capacity
                .probe(move || {
                    failures.checked(
                        &path,
                        proof.try_verify_path_sync(file_index, file_offset, file_size, &path),
                    )
                })
                .await?
            else {
                continue;
            };
            if outcome.is_complete() {
                return Ok(Some((idx, outcome)));
            }
            // Unverifiable ranks below every positive proof. Never
            // replace equal ranks: the first path has higher priority.
            if outcome != MatchOutcome::Mismatch
                && best.is_none_or(|(_, previous)| outcome.rank() > previous.rank())
            {
                best = Some((idx, outcome));
            }
        }
        Ok(best)
    }
}

/// Target torrent file descriptor indexed by `PieceIndex`.
pub(crate) struct IndexedTarget {
    pub(crate) target_id: usize,
    pub(crate) file_index: i32,
    pub(crate) file_offset: i64,
    pub(crate) file_size: i64,
    pub(crate) proof: Arc<CandidateProof>,
}

struct V2PieceBucket {
    /// Expected non-zero full-piece Merkle hash -> `(target_id, local_piece_idx, max_candidate_size)`.
    hashes: HashMap<[u8; 32], Vec<(usize, u32, i64)>>,
    max_candidate_size: i64,
    max_read_end: u64,
}

struct V2ShortBucket {
    /// Expected non-zero short-piece Merkle hash -> `(target_id, max_candidate_size)`.
    hashes: HashMap<[u8; 32], Vec<(usize, i64)>>,
    max_candidate_size: i64,
}

struct V2ShortOffsetGroup {
    /// Keyed by `(byte_len, piece_length, is_single_piece)` at the same start offset.
    entries: BTreeMap<(usize, u64, bool), V2ShortBucket>,
    max_candidate_size: i64,
}

struct V1OffsetBucket {
    /// Expected non-zero full-piece SHA-1 hash -> `(target_id, expected_read_offset, max_candidate_size)`.
    hashes: HashMap<[u8; 20], Vec<(usize, u64, i64)>>,
    max_candidate_size: i64,
    max_read_end: u64,
}

struct V1LengthBucket {
    offsets: BTreeMap<u64, V1OffsetBucket>,
    max_candidate_size: i64,
    max_read_end: u64,
}

struct V1ShortBucket {
    /// Expected non-zero short-piece SHA-1 hash -> `(target_id, max_candidate_size)`.
    hashes: HashMap<[u8; 20], Vec<(usize, i64)>>,
    max_candidate_size: i64,
}

struct V1ShortOffsetGroup {
    /// Keyed by `byte_len` at the same start offset.
    entries: BTreeMap<usize, V1ShortBucket>,
    max_candidate_size: i64,
}

/// Inverted cryptographic piece-hash index across torrent files.
///
/// Reads each candidate disk file at most once per distinct `piece_length`
/// (using a two-piece sliding window across all v1 offset alignments) and at
/// most once per distinct short-piece start offset (reading the largest eligible
/// prefix once and slicing shorter lengths from memory), skipping sparse zero
/// holes, and locates all matching v1, v2, hybrid, and BEP 30 Merkle torrent
/// files regardless of filename or exact disk size.
///
/// `exact_sizes` is reserved strictly for non-empty targets that lack usable
/// indexed hashes (e.g., all-zero single-file v1 torrents with full cryptographic
/// coverage, or unauthenticated BEP 30 single-file Merkle roots). Zero-byte
/// targets are never auto-matched by size.
pub(crate) struct PieceIndex {
    v2_roots: HashMap<[u8; 32], Vec<usize>>,
    exact_sizes: HashMap<i64, Vec<usize>>,
    v2_buckets: BTreeMap<u64, V2PieceBucket>,
    /// Keyed by `piece_offset`, grouping overlapping short lengths into one read.
    v2_short_buckets: BTreeMap<u64, V2ShortOffsetGroup>,
    /// Keyed by `piece_length`, grouping all v1/BEP 30 offset alignments for single-pass scanning.
    v1_buckets: BTreeMap<u64, V1LengthBucket>,
    /// Keyed by `read_offset`, grouping overlapping short lengths into one read.
    v1_short_buckets: BTreeMap<u64, V1ShortOffsetGroup>,
}

/// Logical input to piece digests vs bytes read, including sparse zeros.
#[derive(Default, Debug)]
struct CandidateCost {
    read: u64,
    hashed: u64,
    full_piece_lengths: usize,
    alignments: usize,
}

impl CandidateCost {
    // A single read can feed thousands of overlapping piece alignments.
    // Publish the work during a probe, even if the OS serves it from cache.
    fn hash_input(&mut self, reads: &CandidateReads, len: usize) {
        self.hashed += len as u64;
        reads
            .index_hash_bytes
            .fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);
    }
}

impl PieceIndex {
    pub(crate) fn build(targets: &[IndexedTarget]) -> Self {
        let mut v2_roots: HashMap<[u8; 32], Vec<usize>> = HashMap::new();
        let mut exact_sizes: HashMap<i64, Vec<usize>> = HashMap::new();
        let mut v2_buckets: BTreeMap<u64, V2PieceBucket> = BTreeMap::new();
        let mut v2_short_buckets: BTreeMap<u64, V2ShortOffsetGroup> = BTreeMap::new();
        let mut v1_buckets: BTreeMap<u64, V1LengthBucket> = BTreeMap::new();
        let mut v1_short_buckets: BTreeMap<u64, V1ShortOffsetGroup> = BTreeMap::new();
        let mut v1_zero_hashes: HashMap<usize, [u8; 20]> = HashMap::new();

        for target in targets {
            if target.proof.is_synthetic(target.file_index) || target.file_size <= 0 {
                continue;
            }

            let piece_len = target.proof.piece_length();
            if piece_len <= 0 || piece_len > i64::from(MAX_PIECE) {
                continue;
            }
            let piece_len_u64 = piece_len as u64;
            let file_size_u64 = target.file_size as u64;
            let max_cand = max_partial_candidate_size(target.file_size, piece_len);
            let mut indexed_any_hash = false;

            if let Some(root) = target.proof.v2_root(target.file_index) {
                v2_roots.entry(root).or_default().push(target.target_id);
                indexed_any_hash = true;
            }

            // Index v2 / hybrid piece hashes (both full pieces and short final/single pieces).
            if let Some(piece_hashes) = target.proof.v2_piece_hashes(target.file_index) {
                let full_pieces = file_size_u64 / piece_len_u64;
                if full_pieces > 0 {
                    let zero_hash = zero_piece_merkle_hash(piece_len_u64);
                    let bucket = v2_buckets
                        .entry(piece_len_u64)
                        .or_insert_with(|| V2PieceBucket {
                            hashes: HashMap::new(),
                            max_candidate_size: 0,
                            max_read_end: 0,
                        });
                    let mut inserted = false;
                    for (idx, &hash) in piece_hashes.iter().enumerate().take(full_pieces as usize) {
                        if hash == zero_hash {
                            continue;
                        }
                        bucket.hashes.entry(hash).or_default().push((
                            target.target_id,
                            idx as u32,
                            max_cand,
                        ));
                        inserted = true;
                        indexed_any_hash = true;
                    }
                    if inserted {
                        bucket.max_candidate_size = bucket.max_candidate_size.max(max_cand);
                        bucket.max_read_end = bucket.max_read_end.max(full_pieces * piece_len_u64);
                    }
                }

                // Short final piece (or single-piece file shorter than piece_length).
                let tail_len = (file_size_u64 % piece_len_u64) as usize;
                if tail_len > 0
                    && let Some(&tail_hash) = piece_hashes.get(full_pieces as usize)
                {
                    let is_single = full_pieces == 0;
                    let zero_hash = zero_merkle_slice(tail_len, piece_len_u64, file_size_u64);
                    if tail_hash != zero_hash {
                        let start_offset = full_pieces * piece_len_u64;
                        let group = v2_short_buckets.entry(start_offset).or_insert_with(|| {
                            V2ShortOffsetGroup {
                                entries: BTreeMap::new(),
                                max_candidate_size: 0,
                            }
                        });
                        let bucket = group
                            .entries
                            .entry((tail_len, piece_len_u64, is_single))
                            .or_insert_with(|| V2ShortBucket {
                                hashes: HashMap::new(),
                                max_candidate_size: 0,
                            });
                        bucket
                            .hashes
                            .entry(tail_hash)
                            .or_default()
                            .push((target.target_id, max_cand));
                        bucket.max_candidate_size = bucket.max_candidate_size.max(max_cand);
                        group.max_candidate_size = group.max_candidate_size.max(max_cand);
                        indexed_any_hash = true;
                    }
                }
            } else if target.proof.has_v1_or_merkle() {
                // Index contained pieces for pure v1 AND authenticated BEP 30 Merkle leaves.
                let contained = target
                    .proof
                    .contained_pieces(target.file_offset, target.file_size);
                for (piece_idx, read_offset, len) in contained {
                    let Some(hash) = target.proof.v1_or_merkle_piece_hash(piece_idx) else {
                        continue;
                    };
                    let zero_hash = *v1_zero_hashes.entry(len).or_insert_with(|| zero_sha1(len));
                    if hash == zero_hash {
                        continue;
                    }
                    if len as u64 == piece_len_u64 {
                        let offset_mod = read_offset % piece_len_u64;
                        let len_bucket =
                            v1_buckets
                                .entry(piece_len_u64)
                                .or_insert_with(|| V1LengthBucket {
                                    offsets: BTreeMap::new(),
                                    max_candidate_size: 0,
                                    max_read_end: 0,
                                });
                        let off_bucket =
                            len_bucket.offsets.entry(offset_mod).or_insert_with(|| {
                                V1OffsetBucket {
                                    hashes: HashMap::new(),
                                    max_candidate_size: 0,
                                    max_read_end: 0,
                                }
                            });
                        off_bucket.hashes.entry(hash).or_default().push((
                            target.target_id,
                            read_offset,
                            max_cand,
                        ));
                        let read_end = read_offset.saturating_add(piece_len_u64);
                        off_bucket.max_candidate_size = off_bucket.max_candidate_size.max(max_cand);
                        off_bucket.max_read_end = off_bucket.max_read_end.max(read_end);
                        len_bucket.max_candidate_size = len_bucket.max_candidate_size.max(max_cand);
                        len_bucket.max_read_end = len_bucket.max_read_end.max(read_end);
                    } else {
                        let group = v1_short_buckets.entry(read_offset).or_insert_with(|| {
                            V1ShortOffsetGroup {
                                entries: BTreeMap::new(),
                                max_candidate_size: 0,
                            }
                        });
                        let bucket = group.entries.entry(len).or_insert_with(|| V1ShortBucket {
                            hashes: HashMap::new(),
                            max_candidate_size: 0,
                        });
                        bucket
                            .hashes
                            .entry(hash)
                            .or_default()
                            .push((target.target_id, max_cand));
                        bucket.max_candidate_size = bucket.max_candidate_size.max(max_cand);
                        group.max_candidate_size = group.max_candidate_size.max(max_cand);
                    }
                    indexed_any_hash = true;
                }
            }

            // Only fall back to exact-size lookup when the target has no usable indexed
            // piece hashes or v2 root (e.g., all-zero single-file v1 torrent, tiny v1
            // entry with a per-file sha1 hint, or unauthenticated BEP 30 root-only).
            if !indexed_any_hash {
                exact_sizes
                    .entry(target.file_size)
                    .or_default()
                    .push(target.target_id);
            }
        }

        Self {
            v2_roots,
            exact_sizes,
            v2_buckets,
            v2_short_buckets,
            v1_buckets,
            v1_short_buckets,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.v2_roots.is_empty()
            && self.exact_sizes.is_empty()
            && self.v2_buckets.is_empty()
            && self.v2_short_buckets.is_empty()
            && self.v1_buckets.is_empty()
            && self.v1_short_buckets.is_empty()
    }

    /// Find all `target_id`s that may match the candidate file at `disk_path`.
    /// Callers confirm and rank each hit with `CandidateProof::verify_path_sync`.
    #[cfg(test)]
    pub(crate) fn match_candidate_sync(
        &self,
        disk_path: &Path,
        disk_size: i64,
        v2_root: Option<&[u8]>,
    ) -> Vec<usize> {
        self.try_match_candidate_sync(disk_path, disk_size, v2_root)
            .expect("index test candidate")
    }

    /// Like `match_candidate_sync`, returning `Err` on any open, seek, or read
    /// I/O error so callers report transient disk failures and never cache an
    /// incomplete scan as a deterministic miss.
    pub(crate) fn try_match_candidate_sync(
        &self,
        disk_path: &Path,
        disk_size: i64,
        v2_root: Option<&[u8]>,
    ) -> std::io::Result<Vec<usize>> {
        self.match_reporting(disk_path, disk_size, v2_root, &CandidateReads::default())
    }

    pub(crate) fn match_reporting(
        &self,
        disk_path: &Path,
        disk_size: i64,
        v2_root: Option<&[u8]>,
        reads: &CandidateReads,
    ) -> std::io::Result<Vec<usize>> {
        let start = std::time::Instant::now();
        let mut cost = CandidateCost::default();
        let result = self.measure_candidate(disk_path, disk_size, v2_root, &mut cost, reads);
        log::debug!(
            "ingest candidate size={disk_size} {cost:?} hits={:?} elapsed_us={}",
            result.as_ref().ok().map(Vec::len),
            start.elapsed().as_micros()
        );
        result
    }

    fn measure_candidate(
        &self,
        disk_path: &Path,
        disk_size: i64,
        v2_root: Option<&[u8]>,
        cost: &mut CandidateCost,
        reads: &CandidateReads,
    ) -> std::io::Result<Vec<usize>> {
        let mut hits = BTreeSet::new();

        if let Some(root) = v2_root
            && let Ok(arr) = <[u8; 32]>::try_from(root)
            && let Some(ids) = self.v2_roots.get(&arr)
        {
            hits.extend(ids.iter().copied());
        }

        if let Some(ids) = self.exact_sizes.get(&disk_size) {
            hits.extend(ids.iter().copied());
        }

        if disk_size <= 0 {
            return Ok(hits.into_iter().collect());
        }
        let disk_size_u64 = disk_size as u64;

        let needs_disk_scan = self
            .v2_buckets
            .iter()
            .any(|(&plen, b)| disk_size_u64 >= plen && disk_size <= b.max_candidate_size)
            || self.v2_short_buckets.iter().any(|(&off, g)| {
                disk_size <= g.max_candidate_size
                    && g.entries.iter().any(|(&(len, _, _), b)| {
                        disk_size_u64 >= off.saturating_add(len as u64)
                            && disk_size <= b.max_candidate_size
                    })
            })
            || self.v1_buckets.iter().any(|(&plen, lb)| {
                disk_size <= lb.max_candidate_size
                    && lb.offsets.iter().any(|(&off_mod, ob)| {
                        disk_size_u64 >= off_mod.saturating_add(plen)
                            && disk_size <= ob.max_candidate_size
                    })
            })
            || self.v1_short_buckets.iter().any(|(&off, g)| {
                disk_size <= g.max_candidate_size
                    && g.entries.iter().any(|(&len, b)| {
                        disk_size_u64 >= off.saturating_add(len as u64)
                            && disk_size <= b.max_candidate_size
                    })
            });

        if !needs_disk_scan {
            return Ok(hits.into_iter().collect());
        }

        let mut file = reads.opened(disk_path)?;

        // V2 / Hybrid full-piece scan (always offset 0 aligned).
        for (&piece_len, bucket) in &self.v2_buckets {
            if disk_size_u64 < piece_len || disk_size > bucket.max_candidate_size {
                continue;
            }
            file.seek(SeekFrom::Start(0))?;
            let scan_limit = disk_size_u64.min(bucket.max_read_end);
            cost.full_piece_lengths += 1;
            cost.alignments += 1;
            let full_chunks = scan_limit / piece_len;
            let mut buf = vec![0u8; piece_len as usize];
            for chunk_idx in 0..full_chunks {
                file.read_exact(&mut buf)?;
                cost.read += buf.len() as u64;
                if is_all_zero(&buf) {
                    continue;
                }
                cost.hash_input(reads, buf.len());
                let hash = MerkleTree::from_data(&buf, piece_len, piece_len * 2).root();
                if let Some(entries) = bucket.hashes.get(&hash) {
                    for &(target_id, expected_idx, max_cand) in entries {
                        if u64::from(expected_idx) == chunk_idx && disk_size <= max_cand {
                            hits.insert(target_id);
                        }
                    }
                }
            }
        }

        // V2 / Hybrid short final or single-piece scan: ONE read per start offset,
        // reusing the buffer across all eligible lengths at that offset.
        for (&offset, group) in &self.v2_short_buckets {
            if disk_size > group.max_candidate_size {
                continue;
            }
            let eligible: Vec<((usize, u64, bool), &V2ShortBucket)> = group
                .entries
                .iter()
                .filter(|&(&(len, _, _), b)| {
                    disk_size_u64 >= offset.saturating_add(len as u64)
                        && disk_size <= b.max_candidate_size
                })
                .map(|(&k, b)| (k, b))
                .collect();
            let Some(max_len) = eligible.iter().map(|((len, _, _), _)| *len).max() else {
                continue;
            };
            file.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; max_len];
            file.read_exact(&mut buf)?;
            cost.read += buf.len() as u64;
            if is_all_zero(&buf) {
                continue;
            }
            for ((len, piece_len, is_single), bucket) in eligible {
                let slice = &buf[..len];
                if is_all_zero(slice) {
                    continue;
                }
                let logical_file_size = if is_single {
                    len as u64
                } else {
                    piece_len.saturating_add(1)
                };
                cost.hash_input(reads, slice.len());
                let hash = MerkleTree::from_data(slice, piece_len, logical_file_size).root();
                if let Some(entries) = bucket.hashes.get(&hash) {
                    for &(target_id, max_cand) in entries {
                        if disk_size <= max_cand {
                            hits.insert(target_id);
                        }
                    }
                }
            }
        }

        // Pure V1 & BEP 30 Merkle full-piece scan: at most ONE sequential read per
        // distinct `piece_length`, using a two-piece sliding window across all active
        // offset alignments.
        for (&piece_len, len_bucket) in &self.v1_buckets {
            if disk_size > len_bucket.max_candidate_size {
                continue;
            }
            let active: Vec<(u64, &V1OffsetBucket)> = len_bucket
                .offsets
                .iter()
                .filter(|&(&off_mod, ob)| {
                    disk_size_u64 >= off_mod.saturating_add(piece_len)
                        && disk_size <= ob.max_candidate_size
                })
                .map(|(&off_mod, ob)| (off_mod, ob))
                .collect();
            if active.is_empty() {
                continue;
            }

            cost.full_piece_lengths += 1;
            cost.alignments += active.len();
            let plen = piece_len as usize;
            if active.len() == 1 && active[0].0 == 0 {
                // Fast path: single aligned offset 0 bucket.
                let ob = active[0].1;
                file.seek(SeekFrom::Start(0))?;
                let scan_limit = disk_size_u64.min(ob.max_read_end);
                let mut offset = 0u64;
                let mut buf = vec![0u8; plen];
                while offset.saturating_add(piece_len) <= scan_limit {
                    file.read_exact(&mut buf)?;
                    cost.read += buf.len() as u64;
                    if !is_all_zero(&buf) {
                        cost.hash_input(reads, buf.len());
                        let digest: [u8; 20] = Sha1::digest(&buf).into();
                        if let Some(entries) = ob.hashes.get(&digest) {
                            for &(target_id, expected_offset, max_cand) in entries {
                                if expected_offset == offset && disk_size <= max_cand {
                                    hits.insert(target_id);
                                }
                            }
                        }
                    }
                    offset = offset.saturating_add(piece_len);
                }
                continue;
            }

            // General single-pass two-piece sliding window covering all active offsets.
            let active_max_end = active
                .iter()
                .map(|(_, ob)| ob.max_read_end)
                .max()
                .unwrap_or(0);
            let scan_limit = disk_size_u64.min(active_max_end);
            file.seek(SeekFrom::Start(0))?;
            let mut win = vec![0u8; plen.saturating_mul(2)];
            let mut base_offset = 0u64;
            let mut valid_len = 0usize;

            while base_offset < scan_limit {
                let target_valid =
                    (scan_limit.saturating_sub(base_offset)).min((plen * 2) as u64) as usize;
                while valid_len < target_valid {
                    let n = file.read(&mut win[valid_len..target_valid])?;
                    if n == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "candidate file truncated during piece-index scan",
                        ));
                    }
                    cost.read += n as u64;
                    valid_len += n;
                }
                if valid_len < plen {
                    break;
                }
                if !is_all_zero(&win[..valid_len]) {
                    for &(offset_mod, ob) in &active {
                        let off = base_offset.saturating_add(offset_mod);
                        let rel = offset_mod as usize;
                        if off.saturating_add(piece_len) <= ob.max_read_end.min(scan_limit)
                            && rel + plen <= valid_len
                        {
                            let slice = &win[rel..rel + plen];
                            if !is_all_zero(slice) {
                                cost.hash_input(reads, slice.len());
                                let digest: [u8; 20] = Sha1::digest(slice).into();
                                if let Some(entries) = ob.hashes.get(&digest) {
                                    for &(target_id, expected_offset, max_cand) in entries {
                                        if expected_offset == off && disk_size <= max_cand {
                                            hits.insert(target_id);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                if valid_len <= plen || base_offset.saturating_add(piece_len) >= scan_limit {
                    break;
                }
                win.copy_within(plen..valid_len, 0);
                valid_len -= plen;
                base_offset = base_offset.saturating_add(piece_len);
            }
        }

        // Pure V1 & BEP 30 Merkle short final or single-piece scan: ONE read per
        // start offset, slicing all eligible prefix lengths from the same buffer.
        for (&offset, group) in &self.v1_short_buckets {
            if disk_size > group.max_candidate_size {
                continue;
            }
            let eligible: Vec<(usize, &V1ShortBucket)> = group
                .entries
                .iter()
                .filter(|&(&len, b)| {
                    disk_size_u64 >= offset.saturating_add(len as u64)
                        && disk_size <= b.max_candidate_size
                })
                .map(|(&len, b)| (len, b))
                .collect();
            let Some(max_len) = eligible.iter().map(|(len, _)| *len).max() else {
                continue;
            };
            file.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; max_len];
            file.read_exact(&mut buf)?;
            cost.read += buf.len() as u64;
            if is_all_zero(&buf) {
                continue;
            }
            for (len, bucket) in eligible {
                let slice = &buf[..len];
                if is_all_zero(slice) {
                    continue;
                }
                cost.hash_input(reads, slice.len());
                let digest: [u8; 20] = Sha1::digest(slice).into();
                if let Some(entries) = bucket.hashes.get(&digest) {
                    for &(target_id, max_cand) in entries {
                        if disk_size <= max_cand {
                            hits.insert(target_id);
                        }
                    }
                }
            }
        }

        Ok(hits.into_iter().collect())
    }
}

fn file_sha1(mut file: impl Read, expected: u64) -> std::io::Result<[u8; 20]> {
    let mut bytes = 0;
    let mut hasher = Sha1::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        bytes += n as u64;
        hasher.update(&buf[..n]);
    }
    if bytes != expected {
        return Err(std::io::ErrorKind::ResourceBusy.into());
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

    #[tokio::test]
    async fn replaced_candidates_cannot_block_on_a_fifo_or_follow_a_link() -> Result<()> {
        use rustix::fs::{Mode, OFlags, open};
        let root = tempfile::tempdir()?;
        let path = root.path().join("candidate");
        std::fs::write(&path, b"managed")?;
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&path, &link)?;
        let reads = CandidateReads::default();
        assert!(reads.opened(&path).is_ok());
        assert!(reads.opened(&link).is_err());
        std::fs::remove_file(&path)?;
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()?
                .success()
        );
        let fifo = path.clone();
        let mut probe = tokio::task::spawn_blocking(move || reads.opened(&fifo).is_err());
        match tokio::time::timeout(std::time::Duration::from_secs(3), &mut probe).await {
            Ok(rejected) => assert!(rejected?),
            Err(_) => {
                // Release a regressed blocking reader before the runtime exits.
                let _writer = open(&path, OFlags::RDWR | OFlags::NONBLOCK, Mode::empty())?;
                probe.await?;
                panic!("candidate waited for an unrelated pipe writer");
            }
        }
        Ok(())
    }

    #[test]
    fn short_read_is_not_a_truncated_match_or_a_digest_miss() -> Result<()> {
        use std::io::ErrorKind;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("short");
        let data = vec![0x42; 32768];
        let hashes = sha1_pieces(&data, 16384);
        let root: [u8; 20] = Sha1::digest(hashes.concat()).into();
        let tree = MerkleTorrent::from_layout(&root, 16384, 32768)?;
        assert!(tree.install(&hashes));
        let layer = data
            .chunks(16384)
            .map(merkle_root)
            .collect::<Vec<_>>()
            .concat();
        let proofs = [
            CandidateProof::v1(16384, 32768, hashes.clone()),
            CandidateProof::v2(16384, 32768).with_v2_file(
                0,
                32768,
                merkle_root(&data),
                Some(&layer),
            ),
            CandidateProof::v1(16384, 32768, hashes).with_v2_file(
                0,
                32768,
                merkle_root(&data),
                Some(&layer),
            ),
            CandidateProof::merkle(16384, 32768, Some(tree)),
        ];
        std::fs::write(&path, &data[..16384])?;
        for proof in proofs {
            assert_eq!(
                proof.try_verify_path_sync(0, 0, 32768, &path)?,
                MatchOutcome::Partial {
                    verified: 1,
                    total: 2
                }
            );
            // Same physical bytes after a stat of the original full file.
            assert_eq!(
                proof
                    .verify_extent(0, 0, 32768, &path, 32768, &CandidateReads::default())
                    .unwrap_err()
                    .kind(),
                ErrorKind::UnexpectedEof
            );
        }
        let hint =
            CandidateProof::v1(16384, 32768, vec![]).with_sha1_hint(0, Sha1::digest(&data).into());
        assert_eq!(
            hint.verify_extent(0, 0, 32768, &path, 32768, &CandidateReads::default())
                .unwrap_err()
                .kind(),
            ErrorKind::ResourceBusy
        );
        assert_eq!(
            hint.try_verify_path_sync(0, 0, 32768, &dir.path().join("gone"))
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
        let failures = CandidateReads::default();
        assert!(
            failures
                .checked::<()>(&path, Err(ErrorKind::PermissionDenied.into()))
                .is_none()
        );
        assert!(!failures.needs_retry());
        assert!(
            failures
                .checked::<()>(&path, Err(ErrorKind::UnexpectedEof.into()))
                .is_none()
        );
        assert!(failures.needs_retry());
        Ok(())
    }

    fn sha1_pieces(stream: &[u8], piece_len: usize) -> Vec<[u8; 20]> {
        stream
            .chunks(piece_len)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect()
    }

    #[tokio::test]
    async fn property_v1_resolution_rejects_zero_match_decoys_and_prefers_complete_over_partial()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut rng = StdRng::seed_from_u64(0x5EED_C0DE_0001);

        let cases: &[(usize, usize, usize, bool)] = &[
            // (piece_len, prefix_len, file_len, fully_covered)
            (16_384, 0, 16_384, true),      // exact single piece
            (16_384, 0, 5_123, true),       // single-file smaller than piece_len
            (16_384, 16_384, 7_777, true),  // final short piece aligned to piece boundary
            (16_384, 3_333, 40_000, false), // unaligned multi-piece file (unchecked head boundary)
            (32_768, 0, 65_536, true),      // two-piece file (tests partial vs complete!)
            (32_768, 1_024, 98_304, false), // larger piece size, unaligned
        ];

        for (case_idx, &(piece_len, prefix_len, file_len, fully_covered)) in
            cases.iter().enumerate()
        {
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

            let contained = proof.contained_pieces(prefix_len as i64, file_len as i64);
            assert!(!contained.is_empty());

            // Full mismatch decoy: mutate EVERY contained piece -> 0 verified pieces -> Mismatch!
            let mut full_decoy = real_bytes.clone();
            for &(_, read_off, _) in &contained {
                full_decoy[read_off as usize] ^= 0xFF;
            }
            let decoy_path = dir.path().join(format!("c{case_idx}_decoy.bin"));
            std::fs::write(&decoy_path, &full_decoy)?;

            let decoy_only = vec![(1, decoy_path.to_string_lossy().into_owned())];
            let decoy_refs: Vec<&(i64, String)> = decoy_only.iter().collect();
            let rejected = proof
                .select_candidate(0, prefix_len as i64, file_len as i64, &decoy_refs, false)
                .await?;
            assert!(
                rejected.is_none(),
                "case {case_idx}: bound zero-verified decoy"
            );

            // For multi-piece files, test partial (swiss-cheese) candidate AND verify full match beats Partial.
            let mut candidates = decoy_only;
            if contained.len() >= 2 {
                let mut partial_bytes = real_bytes.clone();
                let (_, last_off, last_len) = *contained.last().unwrap();
                partial_bytes[last_off as usize..last_off as usize + last_len].fill(0);
                let partial_path = dir.path().join(format!("c{case_idx}_partial.bin"));
                std::fs::write(&partial_path, &partial_bytes)?;
                candidates.push((2, partial_path.to_string_lossy().into_owned()));

                let refs: Vec<&(i64, String)> = candidates.iter().collect();
                let (selected, outcome) = proof
                    .select_candidate_with_outcome(
                        0,
                        prefix_len as i64,
                        file_len as i64,
                        &refs,
                        false,
                    )
                    .await?
                    .expect("partial swiss-cheese candidate should match");
                assert_eq!(selected.0, 2);
                assert_eq!(
                    outcome,
                    MatchOutcome::Partial {
                        verified: (contained.len() - 1) as u32,
                        total: contained.len() as u32,
                    }
                );
            }

            // Add the real complete file at the end -> Complete/InteriorVerified MUST win over decoy & partial!
            let real_path = dir.path().join(format!("c{case_idx}_real.bin"));
            std::fs::write(&real_path, &real_bytes)?;
            candidates.push((99, real_path.to_string_lossy().into_owned()));
            let all_refs: Vec<&(i64, String)> = candidates.iter().collect();

            let (selected, outcome) = proof
                .select_candidate_with_outcome(
                    0,
                    prefix_len as i64,
                    file_len as i64,
                    &all_refs,
                    false,
                )
                .await?
                .expect("complete file should match");
            assert_eq!(
                selected.0, 99,
                "case {case_idx}: complete file must outrank decoy/partial"
            );
            if fully_covered {
                assert!(outcome.is_complete(), "case {case_idx}: expected Complete");
            } else {
                assert!(
                    matches!(outcome, MatchOutcome::InteriorVerified { .. }),
                    "case {case_idx}: unaligned boundary must return InteriorVerified, got {outcome:?}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn v2_proof_supports_swiss_cheese_truncated_and_prefers_complete() -> Result<()> {
        let dir = tempfile::tempdir()?;
        // 1) Sub-piece file: single-piece mismatch rejected, real accepted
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

        // 2) Multi-piece v2 file (3 pieces): swiss cheese, truncated, and complete
        let mut multi_real = vec![0xAAu8; 16_384];
        multi_real.extend_from_slice(&[0xBBu8; 16_384]);
        multi_real.extend_from_slice(&[0xCCu8; 16_384]);

        let mut swiss_1 = vec![0u8; 3 * 16_384];
        swiss_1[16_384..32_768].copy_from_slice(&[0xBBu8; 16_384]);
        let mut swiss_2 = multi_real.clone();
        swiss_2[0..16_384].fill(0);
        let truncated_1 = multi_real[..16_384].to_vec();

        let p_swiss_1 = dir.path().join("swiss1.bin");
        let p_swiss_2 = dir.path().join("swiss2.bin");
        let p_trunc = dir.path().join("trunc.bin");
        let p_real = dir.path().join("multi_real.bin");
        std::fs::write(&p_swiss_1, &swiss_1)?;
        std::fs::write(&p_swiss_2, &swiss_2)?;
        std::fs::write(&p_trunc, &truncated_1)?;
        std::fs::write(&p_real, &multi_real)?;

        let multi_root = merkle_root(&multi_real);
        let layer = [
            merkle_root(&multi_real[..16_384]),
            merkle_root(&multi_real[16_384..32_768]),
            merkle_root(&multi_real[32_768..]),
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

        assert_eq!(
            multi_proof.verify_path_sync(0, 0, multi_real.len() as i64, &p_trunc),
            MatchOutcome::Partial {
                verified: 1,
                total: 3,
            }
        );

        let partial_cands = vec![
            (10, p_swiss_1.to_string_lossy().into_owned()),
            (11, p_swiss_2.to_string_lossy().into_owned()),
        ];
        let p_refs: Vec<&(i64, String)> = partial_cands.iter().collect();
        let (best_partial, outcome) = multi_proof
            .select_candidate_with_outcome(0, 0, multi_real.len() as i64, &p_refs, false)
            .await?
            .unwrap();
        assert_eq!(best_partial.0, 11);
        assert_eq!(
            outcome,
            MatchOutcome::Partial {
                verified: 2,
                total: 3,
            }
        );

        let all_cands = vec![
            (10, p_swiss_1.to_string_lossy().into_owned()),
            (11, p_swiss_2.to_string_lossy().into_owned()),
            (20, p_real.to_string_lossy().into_owned()),
        ];
        let all_refs: Vec<&(i64, String)> = all_cands.iter().collect();
        let (best, outcome) = multi_proof
            .select_candidate_with_outcome(0, 0, multi_real.len() as i64, &all_refs, false)
            .await?
            .unwrap();
        assert_eq!(best.0, 20);
        assert_eq!(
            outcome,
            MatchOutcome::Complete {
                verified: 3,
                total: 3,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn zero_sparse_file_never_falsely_matches_torrent_with_zero_piece() -> Result<()> {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;
        let mut real = vec![0u8; PIECE_LEN];
        real.extend_from_slice(&[0x5Au8; PIECE_LEN]);
        let sparse_zeros = vec![0u8; 2 * PIECE_LEN];
        let sparse_path = dir.path().join("sparse.bin");
        std::fs::write(&sparse_path, &sparse_zeros)?;

        let v1_hashes = sha1_pieces(&real, PIECE_LEN);
        let v1_proof = CandidateProof::v1(PIECE_LEN as i64, real.len() as i64, v1_hashes);
        assert_eq!(
            v1_proof.verify_path_sync(0, 0, real.len() as i64, &sparse_path),
            MatchOutcome::Mismatch,
            "all-zero sparse file must never falsely match v1 torrent via zero piece"
        );

        let root = merkle_root(&real);
        let layer = [
            merkle_root(&real[..PIECE_LEN]),
            merkle_root(&real[PIECE_LEN..]),
        ]
        .concat();
        let v2_proof = CandidateProof::v2(PIECE_LEN as i64, real.len() as i64).with_v2_file(
            0,
            real.len() as i64,
            root,
            Some(&layer),
        );
        assert_eq!(
            v2_proof.verify_path_sync(0, 0, real.len() as i64, &sparse_path),
            MatchOutcome::Mismatch,
            "all-zero sparse file must never falsely match v2 torrent via zero piece"
        );
        Ok(())
    }

    #[test]
    fn piece_index_matches_renamed_truncated_short_and_tail_modified_v1_v2_and_avoids_same_size_false_hits()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;
        let mut v1_real = vec![0x11u8; PIECE_LEN];
        v1_real.extend_from_slice(&[0x22u8; PIECE_LEN]);
        v1_real.extend_from_slice(&[0x33u8; PIECE_LEN]);

        let mut v2_real = vec![0x44u8; PIECE_LEN];
        v2_real.extend_from_slice(&[0x55u8; PIECE_LEN]);
        v2_real.extend_from_slice(&[0x66u8; PIECE_LEN]);

        // Short single-piece v1 and v2 files (10 KiB < 16 KiB piece length).
        let short_v1 = vec![0x71u8; 10_240];
        let short_v2 = vec![0x82u8; 10_240];

        // Multi-piece v2 file with short final piece (16 KiB + 5 KiB).
        let mut multi_short_v2 = vec![0x91u8; PIECE_LEN];
        multi_short_v2.extend_from_slice(&[0x92u8; 5_000]);

        let v1_proof = Arc::new(CandidateProof::v1(
            PIECE_LEN as i64,
            v1_real.len() as i64,
            sha1_pieces(&v1_real, PIECE_LEN),
        ));
        let v2_root = merkle_root(&v2_real);
        let v2_layer = [
            merkle_root(&v2_real[..PIECE_LEN]),
            merkle_root(&v2_real[PIECE_LEN..2 * PIECE_LEN]),
            merkle_root(&v2_real[2 * PIECE_LEN..]),
        ]
        .concat();
        let v2_proof = Arc::new(
            CandidateProof::v2(PIECE_LEN as i64, v2_real.len() as i64).with_v2_file(
                0,
                v2_real.len() as i64,
                v2_root,
                Some(&v2_layer),
            ),
        );
        let short_v1_proof = Arc::new(CandidateProof::v1(
            PIECE_LEN as i64,
            short_v1.len() as i64,
            sha1_pieces(&short_v1, PIECE_LEN),
        ));
        let short_v2_proof = Arc::new(
            CandidateProof::v2(PIECE_LEN as i64, short_v2.len() as i64).with_v2_file(
                0,
                short_v2.len() as i64,
                merkle_root(&short_v2),
                None,
            ),
        );
        let multi_short_v2_layer = [
            merkle_root(&multi_short_v2[..PIECE_LEN]),
            MerkleTree::from_data(
                &multi_short_v2[PIECE_LEN..],
                PIECE_LEN as u64,
                multi_short_v2.len() as u64,
            )
            .root(),
        ]
        .concat();
        let multi_short_v2_proof = Arc::new(
            CandidateProof::v2(PIECE_LEN as i64, multi_short_v2.len() as i64).with_v2_file(
                0,
                multi_short_v2.len() as i64,
                merkle_root(&multi_short_v2),
                Some(&multi_short_v2_layer),
            ),
        );

        let targets = vec![
            IndexedTarget {
                target_id: 0,
                file_index: 0,
                file_offset: 0,
                file_size: v1_real.len() as i64,
                proof: Arc::clone(&v1_proof),
            },
            IndexedTarget {
                target_id: 1,
                file_index: 0,
                file_offset: 0,
                file_size: v2_real.len() as i64,
                proof: Arc::clone(&v2_proof),
            },
            IndexedTarget {
                target_id: 2,
                file_index: 0,
                file_offset: 0,
                file_size: short_v1.len() as i64,
                proof: Arc::clone(&short_v1_proof),
            },
            IndexedTarget {
                target_id: 3,
                file_index: 0,
                file_offset: 0,
                file_size: short_v2.len() as i64,
                proof: Arc::clone(&short_v2_proof),
            },
            IndexedTarget {
                target_id: 4,
                file_index: 0,
                file_offset: 0,
                file_size: multi_short_v2.len() as i64,
                proof: Arc::clone(&multi_short_v2_proof),
            },
        ];
        let index = PieceIndex::build(&targets);

        // 1. Renamed truncated v1 file with modified piece 0 and intact piece 1.
        let mut v1_partial = vec![0x99u8; PIECE_LEN];
        v1_partial.extend_from_slice(&[0x22u8; PIECE_LEN]);
        let p1 = dir.path().join("totally_different_name.dat");
        std::fs::write(&p1, &v1_partial)?;
        assert_eq!(
            index.match_candidate_sync(&p1, v1_partial.len() as i64, None),
            vec![0]
        );

        // 2. Renamed v2 swiss-cheese file with extra trailing bytes.
        let mut v2_partial = vec![0u8; PIECE_LEN];
        v2_partial.extend_from_slice(&[0x55u8; PIECE_LEN]);
        v2_partial.extend_from_slice(&[0u8; PIECE_LEN]);
        v2_partial.extend_from_slice(&[0xEEu8; 100]);
        let p2 = dir.path().join("renamed_v2_partial.part");
        std::fs::write(&p2, &v2_partial)?;
        assert_eq!(
            index.match_candidate_sync(&p2, v2_partial.len() as i64, None),
            vec![1]
        );

        // 3. Single-piece 10 KiB v1 & v2 files with 1 extra trailing byte match via short buckets!
        let mut short_v1_plus_one = short_v1.clone();
        short_v1_plus_one.push(0xAA);
        let ps1 = dir.path().join("short_v1_extra.bin");
        std::fs::write(&ps1, &short_v1_plus_one)?;
        assert_eq!(
            index.match_candidate_sync(&ps1, short_v1_plus_one.len() as i64, None),
            vec![2]
        );

        let mut short_v2_plus_one = short_v2.clone();
        short_v2_plus_one.push(0xBB);
        let ps2 = dir.path().join("short_v2_extra.bin");
        std::fs::write(&ps2, &short_v2_plus_one)?;
        assert_eq!(
            index.match_candidate_sync(&ps2, short_v2_plus_one.len() as i64, None),
            vec![3]
        );

        // 4. Oversized multi-piece v2 file where ONLY the short final piece survives!
        let mut tail_only = vec![0u8; PIECE_LEN];
        tail_only.extend_from_slice(&[0x92u8; 5_000]);
        tail_only.extend_from_slice(&[0xCCu8; 50]);
        let pt = dir.path().join("tail_only_v2.bin");
        std::fs::write(&pt, &tail_only)?;
        assert_eq!(
            index.match_candidate_sync(&pt, tail_only.len() as i64, None),
            vec![4]
        );

        // 5. Same-size unrelated file produces ZERO hits (no quadratic exact_sizes fallback!).
        let unrelated_same_size = dir.path().join("unrelated_same_size.bin");
        std::fs::write(&unrelated_same_size, vec![0x77u8; 3 * PIECE_LEN])?;
        assert!(
            index
                .match_candidate_sync(&unrelated_same_size, (3 * PIECE_LEN) as i64, None)
                .is_empty(),
            "unrelated equal-size file must produce zero PieceIndex hits when targets have piece hashes"
        );
        Ok(())
    }

    #[test]
    fn bep30_sparse_merkle_matches_truncated_and_never_overstates_completeness() -> Result<()> {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;
        let mut real = vec![0x31u8; PIECE_LEN];
        real.extend_from_slice(&[0x32u8; PIECE_LEN]);
        real.extend_from_slice(&[0x33u8; PIECE_LEN]);
        let leaves = sha1_pieces(&real, PIECE_LEN);

        // Compute BEP 30 Merkle root for 3 leaves (padded to 4 with [0; 20]).
        let parent = |l: &[u8; 20], r: &[u8; 20]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(l);
            h.update(r);
            h.finalize().into()
        };
        let left = parent(&leaves[0], &leaves[1]);
        let right = parent(&leaves[2], &[0u8; 20]);
        let root = parent(&left, &right);

        // Build full tree to extract proof for leaf 0 (which authenticates leaves 0 & 1, leaving leaf 2 unknown).
        let full_tree = MerkleTorrent::from_layout(&root, PIECE_LEN as i64, real.len() as i64)?;
        assert!(full_tree.install(&leaves));
        let proof_0 = full_tree.proof(0)?;

        // Sparse tree learns proof_0 only (leaf 2 remains unknown).
        let sparse_tree = MerkleTorrent::from_layout(&root, PIECE_LEN as i64, real.len() as i64)?;
        sparse_tree.learn(0, &proof_0)?;
        assert!(sparse_tree.authenticated_leaf(0).is_some());
        assert!(sparse_tree.authenticated_leaf(2).is_none());

        let proof = Arc::new(CandidateProof::merkle(
            PIECE_LEN as i64,
            real.len() as i64,
            Some(sparse_tree),
        ));

        // 1. min_verifiable_size discovers authenticated leaf 0 for truncated matching.
        assert_eq!(
            proof.min_verifiable_size(0, 0, real.len() as i64),
            Some(PIECE_LEN as i64)
        );

        // 2. Truncated candidate (only piece 0 on disk) hits PieceIndex and verifies as Partial(1/3).
        let trunc_path = dir.path().join("merkle_trunc.bin");
        std::fs::write(&trunc_path, &real[..PIECE_LEN])?;
        let index = PieceIndex::build(&[IndexedTarget {
            target_id: 0,
            file_index: 0,
            file_offset: 0,
            file_size: real.len() as i64,
            proof: Arc::clone(&proof),
        }]);
        assert_eq!(
            index.match_candidate_sync(&trunc_path, PIECE_LEN as i64, None),
            vec![0]
        );
        assert_eq!(
            proof.verify_path_sync(0, 0, real.len() as i64, &trunc_path),
            MatchOutcome::Partial {
                verified: 1,
                total: 3,
            }
        );

        // 3. Exact-size damaged file (leaves 0 & 1 match, leaf 2 damaged) MUST be Partial(2/3), NOT Complete!
        let mut damaged = vec![0x31u8; PIECE_LEN];
        damaged.extend_from_slice(&[0x32u8; PIECE_LEN]);
        damaged.extend_from_slice(&[0xFFu8; PIECE_LEN]);
        let damaged_path = dir.path().join("merkle_damaged.bin");
        std::fs::write(&damaged_path, &damaged)?;
        assert_eq!(
            proof.verify_path_sync(0, 0, real.len() as i64, &damaged_path),
            MatchOutcome::Partial {
                verified: 2,
                total: 3,
            },
            "sparse proof coverage must never report Complete on a damaged file"
        );

        // 4. Complete real file installs all 3 leaves and returns Complete(3/3).
        let complete_path = dir.path().join("merkle_complete.bin");
        std::fs::write(&complete_path, &real)?;
        assert_eq!(
            proof.verify_path_sync(0, 0, real.len() as i64, &complete_path),
            MatchOutcome::Complete {
                verified: 3,
                total: 3,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn hybrid_rejects_inconsistent_v1_v2_and_unverifiable_never_binds() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let data = vec![0x42u8; 16_384];
        let path = dir.path().join("hybrid.bin");
        std::fs::write(&path, &data)?;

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

        let tiny = dir.path().join("tiny.nfo");
        std::fs::write(&tiny, b"hello")?;
        let unv_proof = Arc::new(CandidateProof::v1(16_384, 32_768, vec![[0u8; 20]; 2]));
        let tiny_cands = vec![(1, tiny.to_string_lossy().into_owned())];
        assert!(
            unv_proof
                .select_candidate(0, 0, 5, &tiny_cands.iter().collect::<Vec<_>>(), false)
                .await?
                .is_none()
        );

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

    #[test]
    fn zero_only_interior_with_unchecked_boundary_and_empty_targets_do_not_auto_match() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;

        // 20 KiB first file (all-zero 16 KiB interior + nonzero 4 KiB tail) + 12 KiB second file.
        let mut f0_real = vec![0u8; PIECE_LEN];
        f0_real.extend_from_slice(&[0x7Au8; 4_096]);
        let f1_real = vec![0x8Bu8; 12_288];
        let mut combined = f0_real.clone();
        combined.extend_from_slice(&f1_real);
        let proof = Arc::new(CandidateProof::v1(
            PIECE_LEN as i64,
            combined.len() as i64,
            sha1_pieces(&combined, PIECE_LEN),
        ));

        // An unrelated 20 KiB sparse all-zero file must NOT qualify as InteriorVerified.
        let sparse_20k = dir.path().join("sparse_20k.bin");
        std::fs::write(&sparse_20k, vec![0u8; 20_480])?;
        assert_eq!(
            proof.verify_path_sync(0, 0, 20_480, &sparse_20k),
            MatchOutcome::Mismatch,
            "zero-only interior with unchecked shared boundary must not match"
        );

        // Genuinely complete all-zero single-file v1 and v2 files (100% covered) still match Complete.
        let all_zero_32k = vec![0u8; 2 * PIECE_LEN];
        let z_path = dir.path().join("genuine_zeros.bin");
        std::fs::write(&z_path, &all_zero_32k)?;

        let v1_zero_proof = Arc::new(CandidateProof::v1(
            PIECE_LEN as i64,
            all_zero_32k.len() as i64,
            sha1_pieces(&all_zero_32k, PIECE_LEN),
        ));
        assert_eq!(
            v1_zero_proof.verify_path_sync(0, 0, all_zero_32k.len() as i64, &z_path),
            MatchOutcome::Complete {
                verified: 2,
                total: 2,
            }
        );

        let v2_zero_root = merkle_root(&all_zero_32k);
        let v2_zero_layer = [
            merkle_root(&all_zero_32k[..PIECE_LEN]),
            merkle_root(&all_zero_32k[PIECE_LEN..]),
        ]
        .concat();
        let v2_zero_proof = Arc::new(
            CandidateProof::v2(PIECE_LEN as i64, all_zero_32k.len() as i64).with_v2_file(
                0,
                all_zero_32k.len() as i64,
                v2_zero_root,
                Some(&v2_zero_layer),
            ),
        );
        assert_eq!(
            v2_zero_proof.verify_path_sync(0, 0, all_zero_32k.len() as i64, &z_path),
            MatchOutcome::Complete {
                verified: 2,
                total: 2,
            }
        );

        // PieceIndex finds the genuine all-zero v2 file via v2_roots (without exact_sizes),
        // and NEVER indexes 0-byte targets.
        let empty_path = dir.path().join("empty.bin");
        std::fs::write(&empty_path, b"")?;
        let zero_target_proof = Arc::new(CandidateProof::v1(PIECE_LEN as i64, 0, vec![]));
        let idx = PieceIndex::build(&[
            IndexedTarget {
                target_id: 0,
                file_index: 0,
                file_offset: 0,
                file_size: 0,
                proof: zero_target_proof,
            },
            IndexedTarget {
                target_id: 1,
                file_index: 0,
                file_offset: 0,
                file_size: all_zero_32k.len() as i64,
                proof: v2_zero_proof,
            },
        ]);
        assert!(
            idx.match_candidate_sync(&empty_path, 0, None).is_empty(),
            "0-byte targets must never auto-match in PieceIndex"
        );
        assert_eq!(
            idx.match_candidate_sync(&z_path, all_zero_32k.len() as i64, Some(&v2_zero_root)),
            vec![1]
        );
        Ok(())
    }

    #[test]
    fn piece_index_v1_sliding_window_matches_multiple_unaligned_offsets() -> Result<()> {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;
        let mut rng = StdRng::seed_from_u64(0xBEEF_511D);

        // Build three v1 targets with the same piece_length (16 KiB) but three distinct
        // unaligned offsets: prefix 0, prefix 3333 (offset_mod = 13051), prefix 11111 (offset_mod = 5273).
        let prefixes = [0usize, 3_333usize, 11_111usize];
        let mut targets = Vec::new();
        let mut files = Vec::new();

        for (tid, &prefix_len) in prefixes.iter().enumerate() {
            let mut prefix = vec![0u8; prefix_len];
            let mut body = vec![0u8; 40_000];
            rng.fill_bytes(&mut prefix);
            rng.fill_bytes(&mut body);
            let mut stream = Vec::with_capacity(prefix_len + body.len());
            stream.extend_from_slice(&prefix);
            stream.extend_from_slice(&body);
            let proof = Arc::new(CandidateProof::v1(
                PIECE_LEN as i64,
                stream.len() as i64,
                sha1_pieces(&stream, PIECE_LEN),
            ));
            targets.push(IndexedTarget {
                target_id: tid,
                file_index: 0,
                file_offset: prefix_len as i64,
                file_size: body.len() as i64,
                proof,
            });
            let path = dir.path().join(format!("unaligned_{tid}.bin"));
            std::fs::write(&path, &body)?;
            files.push((tid, path, body.len() as i64));
        }

        let index = PieceIndex::build(&targets);
        assert_eq!(
            index.v1_buckets.len(),
            1,
            "all offsets for one piece_length must share a single V1LengthBucket"
        );
        assert_eq!(index.v1_buckets[&(PIECE_LEN as u64)].offsets.len(), 3);

        for (expected_tid, path, size) in files {
            let mut cost = CandidateCost::default();
            let reads = CandidateReads::default();
            let hits = index.measure_candidate(&path, size, None, &mut cost, &reads)?;
            assert_eq!(reads.bytes(), cost.read);
            assert_eq!(reads.index_hash_bytes(), cost.hashed);
            assert_eq!(cost.full_piece_lengths, 1);
            assert_eq!(cost.alignments, 3);
            assert!(cost.hashed > cost.read, "{cost:?}");
            assert_eq!(
                hits,
                vec![expected_tid],
                "sliding window must match unaligned target {expected_tid}"
            );
        }
        Ok(())
    }

    #[test]
    fn short_piece_buckets_group_by_offset_and_report_truncated_read_errors() -> Result<()> {
        let dir = tempfile::tempdir()?;
        const PIECE_LEN: usize = 16_384;

        let lengths = [500usize, 1_500, 4_000, 10_000];
        let mut targets = Vec::new();
        let mut v1_paths = Vec::new();
        let mut v2_paths = Vec::new();

        for (i, &len) in lengths.iter().enumerate() {
            let v1_bytes = vec![0x20 + i as u8; len];
            let v2_bytes = vec![0x60 + i as u8; len];
            let v1_proof = Arc::new(CandidateProof::v1(
                PIECE_LEN as i64,
                len as i64,
                sha1_pieces(&v1_bytes, PIECE_LEN),
            ));
            let v2_proof = Arc::new(
                CandidateProof::v2(PIECE_LEN as i64, len as i64).with_v2_file(
                    0,
                    len as i64,
                    merkle_root(&v2_bytes),
                    None,
                ),
            );
            targets.push(IndexedTarget {
                target_id: i * 2,
                file_index: 0,
                file_offset: 0,
                file_size: len as i64,
                proof: v1_proof,
            });
            targets.push(IndexedTarget {
                target_id: i * 2 + 1,
                file_index: 0,
                file_offset: 0,
                file_size: len as i64,
                proof: v2_proof,
            });
            let mut v1_plus = v1_bytes;
            v1_plus.push(0xEE);
            let p1 = dir.path().join(format!("short_v1_{i}.bin"));
            std::fs::write(&p1, &v1_plus)?;
            v1_paths.push((i * 2, p1, v1_plus.len() as i64));

            let mut v2_plus = v2_bytes;
            v2_plus.push(0xDD);
            let p2 = dir.path().join(format!("short_v2_{i}.bin"));
            std::fs::write(&p2, &v2_plus)?;
            v2_paths.push((i * 2 + 1, p2, v2_plus.len() as i64));
        }

        let index = PieceIndex::build(&targets);
        assert_eq!(index.v1_short_buckets.len(), 1);
        assert_eq!(index.v1_short_buckets[&0].entries.len(), lengths.len());
        assert_eq!(index.v2_short_buckets.len(), 1);
        assert_eq!(index.v2_short_buckets[&0].entries.len(), lengths.len());

        for (tid, path, size) in v1_paths.into_iter().chain(v2_paths) {
            assert_eq!(
                index.try_match_candidate_sync(&path, size, None)?,
                vec![tid]
            );
        }

        // Truncated file (claimed disk_size > actual bytes on disk) must return Err,
        // never Ok(empty) that could poison a miss cache!
        let short_disk = dir.path().join("truncated_io.bin");
        std::fs::write(&short_disk, b"too short")?;
        let err = index
            .try_match_candidate_sync(&short_disk, 10_000, None)
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        Ok(())
    }
}
