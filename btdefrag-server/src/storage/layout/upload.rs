//! Authenticate a seed's actual reads. A verified piece yields immutable
//! 16 KiB block digests, shared across peers. No file data survives a read.
use super::TorrentLayout;
use crate::{
    bep::{bep_0003::piece::BLOCK_SIZE, bep_0030::MerkleTorrent},
    storage::verification::{MAX_PIECE, PieceChecks},
};
use anyhow::{Context, Result, bail, ensure};
use openssl::sha::sha256;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::{OnceCell, Semaphore};

type Topic = [u8; 20];
type Hash = [u8; 32];
const KEPT: usize = 16;
// Limit simultaneous whole-piece reads across swarms. Hashing and file
// reads run together on the blocking pool and retain their own permit.
static READS: Semaphore = Semaphore::const_new((MAX_PIECE / BLOCK_SIZE) as usize);

enum Evidence {
    Standard(Arc<PieceChecks>),
    Merkle(MerkleTorrent),
}

impl Evidence {
    fn size(&self, topic: Topic, index: u32, full: u32) -> Option<u32> {
        match self {
            Self::Standard(checks) => checks.size(topic, index, full),
            Self::Merkle(tree) => tree.knows(index).then_some(full),
        }
    }

    fn accepts(&self, index: u32, bytes: &[u8]) -> bool {
        match self {
            Self::Standard(checks) => checks.verify(index, bytes),
            Self::Merkle(tree) => tree.verifies(index, bytes, bytes.len() as u32),
        }
    }
}

struct Piece {
    index: u32,
    full: u32,
    hashes: OnceCell<Vec<Hash>>,
}

/// At most 16 recent pieces per swarm. Even at 64 MiB per piece the
/// retained digests occupy only 2 MiB. Eviction makes the next read cold.
pub(crate) struct SeedPieces {
    primary: Topic,
    evidence: Evidence,
    recent: Witnesses,
}

impl SeedPieces {
    fn new(primary: Topic, evidence: Evidence) -> Self {
        Self {
            primary,
            evidence,
            recent: Witnesses::default(),
        }
    }

    pub(crate) fn authenticated(
        primary: Topic,
        checks: Option<Arc<PieceChecks>>,
        merkle: Option<MerkleTorrent>,
    ) -> Result<Arc<Self>> {
        let evidence = match (checks, merkle) {
            (Some(checks), None) => Evidence::Standard(checks),
            (None, Some(tree)) => Evidence::Merkle(tree),
            _ => bail!("seed needs one source of authenticated piece hashes"),
        };
        Ok(Arc::new(Self::new(primary, evidence)))
    }

    pub(crate) fn on(self: &Arc<Self>, topic: Topic) -> Upload {
        Upload {
            topic,
            pieces: self.clone(),
        }
    }
}
#[derive(Default)]
pub(crate) struct Witnesses(Mutex<VecDeque<Arc<Piece>>>);
impl Witnesses {
    fn piece(&self, index: u32, full: u32) -> Arc<Piece> {
        let mut recent = self.0.lock().expect("piece cache poisoned");
        let piece = recent
            .iter()
            .position(|p| p.index == index && p.full == full)
            .and_then(|pos| recent.remove(pos))
            .unwrap_or_else(|| {
                Arc::new(Piece {
                    index,
                    full,
                    hashes: OnceCell::new(),
                })
            });
        recent.push_front(piece.clone());
        recent.truncate(KEPT);
        piece
    }
}

pub(crate) struct Upload {
    pieces: Arc<SeedPieces>,
    topic: Topic,
}

impl Upload {
    pub(crate) async fn read(
        &self,
        layout: &Arc<TorrentLayout>,
        index: u32,
        begin: u32,
        length: u32,
    ) -> Result<Vec<u8>> {
        let full = layout.piece_size(index)?;
        ensure!(
            layout.info_hash == self.pieces.primary && (1..=MAX_PIECE).contains(&full),
            "inconsistent seed layout"
        );
        let size = self
            .pieces
            .evidence
            .size(self.topic, index, full)
            .context("unknown piece for this wire identity")?;
        ensure!(
            (1..=BLOCK_SIZE).contains(&length)
                && begin.checked_add(length).is_some_and(|end| end <= size),
            "invalid request for this wire identity"
        );
        let pieces = self.pieces.clone();
        let source = layout.clone();
        self.pieces
            .recent
            .read(
                index,
                full,
                begin,
                length,
                move |start, len| source.read_range_sync(source.block_range(index, start, len)?),
                move |bytes| pieces.evidence.accepts(index, bytes),
            )
            .await
    }
}

impl Witnesses {
    /// Cache only digests. Recheck the actual bytes on every request, including
    /// unaligned reads and reads from an open staging descriptor.
    pub(crate) async fn read(
        &self,
        index: u32,
        full: u32,
        begin: u32,
        length: u32,
        read: impl Fn(u32, u32) -> Result<Vec<u8>> + Send + Sync + 'static,
        authentic: impl FnOnce(&[u8]) -> bool + Send + 'static,
    ) -> Result<Vec<u8>> {
        ensure!(
            (1..=MAX_PIECE).contains(&full)
                && (1..=BLOCK_SIZE).contains(&length)
                && begin.checked_add(length).is_some_and(|end| end <= full),
            "invalid upload range"
        );
        let read = Arc::new(read);
        let piece = self.piece(index, full);
        let mut first = None;
        let hashes = piece
            .hashes
            .get_or_try_init(|| async {
                let permit = READS.acquire_many(full.div_ceil(BLOCK_SIZE)).await?;
                let read = read.clone();
                let (hashes, block) = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let bytes = read(0, full)?;
                    ensure!(
                        bytes.len() == full as usize && authentic(&bytes),
                        "seed piece changed"
                    );
                    let hashes = bytes.chunks(BLOCK_SIZE as usize).map(sha256).collect();
                    Ok::<_, anyhow::Error>((
                        hashes,
                        bytes[begin as usize..(begin + length) as usize].to_vec(),
                    ))
                })
                .await??;
                first = Some(block);
                Ok::<_, anyhow::Error>(hashes)
            })
            .await?;
        if let Some(bytes) = first {
            return Ok(bytes);
        }

        // Even an unaligned request spans at most two authentication blocks.
        let start = begin / BLOCK_SIZE * BLOCK_SIZE;
        let end = (begin + length).next_multiple_of(BLOCK_SIZE).min(full);
        let bytes = tokio::task::spawn_blocking(move || read(start, end - start)).await??;
        ensure!(bytes.len() == (end - start) as usize, "short upload read");
        for (offset, block) in bytes.chunks(BLOCK_SIZE as usize).enumerate() {
            let digest: Hash = sha256(block);
            ensure!(
                hashes.get((start / BLOCK_SIZE) as usize + offset) == Some(&digest),
                "seed block changed"
            );
        }
        let offset = (begin - start) as usize;
        Ok(bytes[offset..offset + length as usize].to_vec())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bep::bep_0052::metainfo::TorrentVersion, storage::layout::TorrentFile};
    use sha1::{Digest, Sha1};

    fn fixture(
        data: &[u8],
        piece: u32,
    ) -> Result<(tempfile::NamedTempFile, Arc<TorrentLayout>, Upload)> {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), data)?;
        let topic = [7; 20];
        let layout = Arc::new(TorrentLayout::from_resolved(
            topic,
            piece.into(),
            TorrentVersion::V1Only,
            vec![TorrentFile {
                path: "file".into(),
                size: data.len() as i64,
                disk_path: file.path().to_string_lossy().into_owned(),
                file_index: 0,
                is_padding: false,
            }],
        ));
        let hashes = data
            .chunks(piece as usize)
            .map(|bytes| Sha1::digest(bytes).into())
            .collect();
        let checks = PieceChecks::legacy(hashes, topic);
        let pieces = SeedPieces::authenticated(topic, Some(Arc::new(checks)), None)?;
        Ok((file, layout, pieces.on(topic)))
    }

    #[tokio::test]
    async fn peer_upload_checks_unaligned_ranges_after_same_length_edits() -> Result<()> {
        let length = 2 * BLOCK_SIZE + 5;
        let bytes = (0..length).map(|i| (i % 241) as u8).collect::<Vec<_>>();
        let (file, layout, reader) = fixture(&bytes, length)?;
        let mut edited = bytes.clone();
        edited[BLOCK_SIZE as usize] ^= 1;
        std::fs::write(file.path(), &edited)?;
        assert!(reader.read(&layout, 0, 0, 1).await.is_err());
        std::fs::write(file.path(), &bytes)?;
        for (first, amount) in [
            (0, 1),
            (BLOCK_SIZE - 1, 2),
            (BLOCK_SIZE, BLOCK_SIZE),
            (BLOCK_SIZE + 3, BLOCK_SIZE),
            (length - 1, 1),
        ] {
            assert_eq!(
                reader.read(&layout, 0, first, amount).await?,
                bytes[first as usize..(first + amount) as usize]
            );
        }
        let other = reader.pieces.on(layout.info_hash);
        std::fs::write(file.path(), &edited)?;
        assert!(other.read(&layout, 0, BLOCK_SIZE - 1, 2).await.is_err());
        assert!(other.read(&layout, 0, BLOCK_SIZE, 1).await.is_err());
        std::fs::write(file.path(), &bytes)?;
        assert_eq!(
            other.read(&layout, 0, BLOCK_SIZE, 1).await?,
            &bytes[BLOCK_SIZE as usize..BLOCK_SIZE as usize + 1]
        );
        for (start, len) in [(0, 0), (0, BLOCK_SIZE + 1), (length, 1), (u32::MAX, 2)] {
            assert!(reader.read(&layout, 0, start, len).await.is_err());
        }
        assert!(
            reader
                .pieces
                .on([9; 20])
                .read(&layout, 0, 0, 1)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn peer_uploads_bound_recent_piece_witnesses_and_reauthenticate_evicted_bytes()
    -> Result<()> {
        let bytes = vec![4; KEPT + 1];
        let (file, layout, reader) = fixture(&bytes, 1)?;
        for i in 0..bytes.len() as u32 {
            assert_eq!(reader.read(&layout, i, 0, 1).await?, [4]);
        }
        assert_eq!(reader.pieces.recent.0.lock().unwrap().len(), KEPT);
        std::fs::write(file.path(), vec![7; bytes.len()])?;
        assert!(reader.read(&layout, 0, 0, 1).await.is_err());
        Ok(())
    }
}
