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

enum VersionDigest {
    Unknown,
    Linked([u8; 32]),
    Verified([u8; 32]),
}

/// One version of the target file. Ranges are disjoint, non-adjacent
/// half-open file offsets. Only successfully written bytes count as verified.
pub struct OutputFile {
    file: File,
    temporary: Option<TempPath>,
    digest: VersionDigest,
    size: u64,
    ranges: BTreeMap<u64, u64>,
    pub bytes_verified: u64,
}

impl OutputFile {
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
            digest: VersionDigest::Unknown,
            size,
            ranges: BTreeMap::new(),
            bytes_verified: 0,
        })
    }

    /// Stage a hard link under a random, no-clobber name. Keep it read-only
    /// until the receiving torrent verifies every piece. Reject symlinks
    /// even if the original registration changed during link creation.
    pub(crate) async fn linked(
        target: &Path,
        source: &Path,
        size: u64,
        digest: [u8; 32],
    ) -> Result<Self> {
        let parent = target
            .parent()
            .context("missing output directory")?
            .to_owned();
        let source = source.to_owned();
        let staged = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new().make_in(parent, |new| std::fs::hard_link(&source, new))
        })
        .await??
        .into_temp_path();
        ensure!(
            tokio::fs::symlink_metadata(&staged).await?.is_file(),
            "invalid local copy"
        );
        let copy = Self::restore(&staged, size, digest)
            .await?
            .context("missing local copy")?;
        Ok(Self {
            temporary: Some(staged),
            digest: VersionDigest::Linked(digest),
            ..copy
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
            digest: VersionDigest::Verified(digest),
            size,
            ranges: BTreeMap::from([(0, size)]),
            bytes_verified: size,
        }))
    }

    /// Prefer the start of the largest contiguous hole for HTTP ranges.
    /// The range map contains only bytes verified against this version.
    pub(crate) fn largest_gap(&self) -> Option<Range<u64>> {
        let mut offset = 0;
        let mut largest = 0..0;
        for (&start, &end) in &self.ranges {
            if start - offset > largest.end - largest.start {
                largest = offset..start;
            }
            offset = end;
        }
        if self.size - offset > largest.end - largest.start {
            largest = offset..self.size;
        }
        (!largest.is_empty()).then_some(largest)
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
        if let VersionDigest::Verified(hash) = self.digest {
            return Ok(hash);
        }
        self.file.flush().await?;
        self.file.rewind().await?;
        let hash = Self::hash_file(&mut self.file, self.size).await?;
        // A temporary hard link shares its inode with a mutable source.
        // Check for changes since its piece-by-piece authentication.
        if let VersionDigest::Linked(expected) = self.digest {
            ensure!(hash == expected, "local copy changed before publication");
        }
        self.digest = VersionDigest::Verified(hash);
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
        let mut output = OutputFile::temporary(&target, 12).await?;
        output.write(0, b"head").await?;
        output.write(8, b"tail").await?;
        assert!(output.read(3..9).await.is_err());
        assert!(output.digest().await.is_err());
        output.write(4, b"body").await?;
        assert_eq!(output.read(2..10).await?, b"adbodyta");
        assert!(!output.covers(0..13));
        drop(output);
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
            let mut output = OutputFile::temporary(&target, 8).await?;
            output.write(0, b"revision").await?;
            let hash = output.digest().await?;
            assert_eq!(hash, <[u8; 32]>::from(Sha256::digest(b"revision")));
            assert!(output.publish(&target, &hash).await.is_err());
            output.publish(&version, &hash).await?;
            let mut restored = OutputFile::restore(&version, 8, hash).await?.unwrap();
            assert_eq!(restored.read(1..5).await?, b"evis");
            assert!(OutputFile::restore(&target, 8, hash).await.is_err());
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
        let mut output = OutputFile::open(&path, 16).await.unwrap();
        let mut seen = [false; 16];
        for range in [8..12, 0..4, 8..12, 2..6, 12..16, 1..3, 5..10] {
            output
                .write(range.start as u64, &expected[range.clone()])
                .await
                .unwrap();
            seen[range].fill(true);
            assert_eq!(
                output.bytes_verified,
                seen.iter().filter(|&&b| b).count() as u64
            );
        }
        assert!(output.write(7, b"7X9").await.is_err());
        assert!(output.write(15, b"ff").await.is_err());
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }

    #[tokio::test]
    async fn sparse_write_above_four_gib_preserves_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large");
        let offset = 1u64 << 32;
        let mut output = OutputFile::open(&path, offset + 4).await.unwrap();
        output.write(0, b"head").await.unwrap();
        output.write(offset, b"tail").await.unwrap();
        let mut buf = [0; 4];
        for (pos, expected) in [(0, b"head"), (offset, b"tail")] {
            output.file.seek(SeekFrom::Start(pos)).await.unwrap();
            output.file.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, expected);
        }
    }
}
