use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{ErrorKind, SeekFrom},
    ops::Range,
    path::Path,
};
use tempfile::{NamedTempFile, TempPath};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

/// One version of the target file. Ranges are disjoint, non-adjacent
/// half-open file offsets. Only successfully written bytes count as verified.
pub struct PieceWriter {
    file: File,
    temporary: Option<TempPath>,
    digest: Option<[u8; 32]>,
    size: u64,
    ranges: BTreeMap<u64, u64>,
    pub bytes_verified: u64,
}

impl PieceWriter {
    #[cfg(test)]
    pub async fn open(path: &Path, size: u64) -> Result<Self> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .await?;
        Self::allocate(file, size, None).await
    }

    /// Stage a version on the destination filesystem. Cancellation drops the
    /// temporary name without touching the requested output path.
    pub async fn temporary(target: &Path, size: u64) -> Result<Self> {
        let parent = target
            .parent()
            .context("missing target directory")?
            .to_owned();
        tokio::fs::create_dir_all(&parent).await?;
        let (file, path) = tokio::task::spawn_blocking(move || NamedTempFile::new_in(parent))
            .await??
            .into_parts();
        Self::allocate(File::from_std(file), size, Some(path)).await
    }

    async fn allocate(file: File, size: u64, temporary: Option<TempPath>) -> Result<Self> {
        file.set_len(size).await?;
        Ok(Self {
            file,
            temporary,
            digest: None,
            size,
            ranges: BTreeMap::new(),
            bytes_verified: 0,
        })
    }

    /// Reopen an output published before a restart only if it still matches
    /// its registered content. Restored versions are read-only donors.
    pub async fn restore(path: &Path, size: u64, digest: [u8; 32]) -> Result<Option<Self>> {
        let mut file = match File::open(path).await {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        ensure!(
            Self::hash_file(&mut file, size).await? == digest,
            "published version changed at {}",
            path.display()
        );
        Ok(Some(Self {
            file,
            temporary: None,
            digest: Some(digest),
            size,
            ranges: BTreeMap::from([(0, size)]),
            bytes_verified: size,
        }))
    }

    pub fn covers(&self, range: Range<u64>) -> bool {
        !range.is_empty()
            && self
                .ranges
                .range(..=range.start)
                .next_back()
                .is_some_and(|(_, &end)| end >= range.end)
    }

    pub async fn read(&mut self, range: Range<u64>) -> Result<Vec<u8>> {
        ensure!(self.covers(range.clone()), "unverified target range");
        let mut bytes = vec![0; usize::try_from(range.end - range.start)?];
        self.file.seek(SeekFrom::Start(range.start)).await?;
        self.file.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    pub async fn digest(&mut self) -> Result<[u8; 32]> {
        ensure!(self.bytes_verified == self.size, "incomplete target file");
        // Complete ranges are immutable. Reuse the digest at publication.
        if let Some(hash) = self.digest {
            return Ok(hash);
        }
        self.file.flush().await?;
        self.file.rewind().await?;
        let hash = Self::hash_file(&mut self.file, self.size).await?;
        self.digest = Some(hash);
        Ok(hash)
    }

    async fn hash_file(file: &mut File, size: u64) -> Result<[u8; 32]> {
        ensure!(
            file.metadata().await?.len() == size,
            "unexpected file length"
        );
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 256 * 1024];
        loop {
            let n = file.read(&mut buffer).await?;
            if n == 0 {
                return Ok(hash.finalize().into());
            }
            hash.update(&buffer[..n]);
        }
    }

    /// Publish a complete temporary version without replacing another file.
    /// A restart may encounter the same version already published.
    pub async fn publish(&mut self, path: &Path, sha256: &[u8]) -> Result<()> {
        ensure!(self.digest().await? == sha256, "incorrect version digest");
        let temp = self.temporary.take().context("no temporary version")?;
        let destination = path.to_owned();
        let result =
            tokio::task::spawn_blocking(move || temp.persist_noclobber(destination)).await?;
        if let Err(err) = result {
            self.temporary = Some(err.path);
            if err.error.kind() != ErrorKind::AlreadyExists {
                return Err(err.error.into());
            }
            ensure!(
                tokio::fs::symlink_metadata(path).await?.is_file(),
                "expected a regular file at {}",
                path.display()
            );
            let mut existing = File::open(path).await?;
            ensure!(
                Self::hash_file(&mut existing, self.size).await? == sha256,
                "different content already exists at {}",
                path.display()
            );
            self.temporary = None;
        }
        Ok(())
    }

    pub async fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        ensure!(
            !data.is_empty() && offset < self.size && data.len() as u64 <= self.size - offset,
            "invalid target range"
        );
        let end = offset + data.len() as u64;
        let start = self
            .ranges
            .range(..=offset)
            .next_back()
            .filter(|&(_, &right)| right >= offset)
            .map_or(offset, |(&left, _)| left);
        let mut merged_end = end;
        let mut added = data.len() as u64;
        // Compare before writing. Two valid torrent pieces may disagree
        // about the contents of the same target file.
        for (&left, &right) in self.ranges.range(start..=end) {
            let overlap = left.max(offset);
            let len = right.min(end) - overlap;
            merged_end = merged_end.max(right);
            if len > 0 {
                let mut previous = vec![0; len as usize];
                self.file.seek(SeekFrom::Start(overlap)).await?;
                self.file.read_exact(&mut previous).await?;
                let index = (overlap - offset) as usize;
                ensure!(
                    previous == data[index..index + previous.len()],
                    "sources disagree at file range {overlap}..{}",
                    overlap + len
                );
                added -= len;
            }
        }
        if added == 0 {
            return Ok(());
        }
        self.file.seek(SeekFrom::Start(offset)).await?;
        self.file.write_all(data).await?;
        self.file.flush().await?;
        while let Some((&key, _)) = self.ranges.range(start..=end).next() {
            self.ranges.remove(&key);
        }
        self.ranges.insert(start, merged_end);
        self.bytes_verified += added;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_share_written_ranges_and_remove_abandoned_versions() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let target = dir.path().join("release.iso");
        let mut writer = PieceWriter::temporary(&target, 12).await?;
        writer.write(0, b"head").await?;
        writer.write(8, b"tail").await?;
        assert!(writer.read(3..9).await.is_err());
        assert!(writer.digest().await.is_err());
        writer.write(4, b"body").await?;
        assert_eq!(writer.read(2..10).await?, b"adbodyta");
        assert!(!writer.covers(0..13));
        drop(writer);
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn publishing_reuses_identical_files_and_preserves_conflicts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let target = dir.path().join("release.iso");
        let version = dir.path().join("release.alt.iso");
        std::fs::write(&target, b"original")?;
        for _ in 0..2 {
            let mut writer = PieceWriter::temporary(&target, 8).await?;
            writer.write(0, b"revision").await?;
            let hash = writer.digest().await?;
            assert_eq!(hash, <[u8; 32]>::from(Sha256::digest(b"revision")));
            assert!(writer.publish(&target, &hash).await.is_err());
            writer.publish(&version, &hash).await?;
            let mut restored = PieceWriter::restore(&version, 8, hash).await?.unwrap();
            assert_eq!(restored.read(1..5).await?, b"evis");
            assert!(PieceWriter::restore(&target, 8, hash).await.is_err());
            assert_eq!(std::fs::read(&target)?, b"original");
            assert_eq!(std::fs::read(&version)?, b"revision");
            assert_eq!(std::fs::read_dir(dir.path())?.count(), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_swarms_count_each_byte_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("target");
        let expected = b"0123456789abcdef";
        let mut writer = PieceWriter::open(&path, 16).await.unwrap();
        let mut seen = [false; 16];
        for range in [8..12, 0..4, 8..12, 2..6, 12..16, 1..3, 5..10] {
            writer
                .write(range.start as u64, &expected[range.clone()])
                .await
                .unwrap();
            seen[range].fill(true);
            assert_eq!(
                writer.bytes_verified,
                seen.iter().filter(|&&b| b).count() as u64
            );
        }
        assert!(writer.write(7, b"7X9").await.is_err());
        assert!(writer.write(15, b"ff").await.is_err());
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[tokio::test]
    async fn sparse_write_above_four_gib_preserves_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large");
        let offset = 1u64 << 32;
        let mut writer = PieceWriter::open(&path, offset + 4).await.unwrap();
        writer.write(0, b"head").await.unwrap();
        writer.write(offset, b"tail").await.unwrap();
        let mut buf = [0; 4];
        for (pos, expected) in [(0, b"head"), (offset, b"tail")] {
            writer.file.seek(SeekFrom::Start(pos)).await.unwrap();
            writer.file.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, expected);
        }
    }
}
