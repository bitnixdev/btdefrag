//! Local .torrent files are immutable publications. Even a byte-identical
//! existing file belongs to its creator and must cause a conflict.
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub(crate) struct TorrentOutput(PathBuf);

impl TorrentOutput {
    pub(crate) fn new(destination: impl Into<PathBuf>) -> Self {
        Self(destination.into())
    }

    /// Keep the original envelope, including signatures and unknown keys.
    pub(crate) fn publish(self, encoded: &[u8]) -> io::Result<()> {
        let directory = self
            .0
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut staged = NamedTempFile::new_in(directory)?;
        staged.write_all(encoded)?;
        staged.flush()?;
        staged.persist_noclobber(self.0)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::TorrentOutput;
    use std::{
        fs,
        io::{self, ErrorKind},
        sync::Barrier,
        thread,
    };

    const EDITIONS: [&[u8]; 2] = [
        b"d4:infod6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:\xff123456789012345678\0ee",
        b"d4:infod6:lengthi1e4:name1:b12:piece lengthi16384e6:pieces20:\0abcdefghijabcdefgh\xffee",
    ];

    #[test]
    fn only_one_edition_wins_and_even_its_retry_conflicts() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let path = &root.path().join("édition.torrent");
        let start = &Barrier::new(2);
        let results = thread::scope(|scope| {
            let writers = EDITIONS.map(|bytes| {
                scope.spawn(move || {
                    let output = TorrentOutput::new(path);
                    start.wait();
                    output.publish(bytes)
                })
            });
            writers.map(|writer| writer.join().unwrap())
        });
        let winner = results.iter().position(Result::is_ok).unwrap();
        assert_eq!(
            results[1 - winner].as_ref().unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        let retry = TorrentOutput::new(path).publish(EDITIONS[winner]);
        assert_eq!(retry.unwrap_err().kind(), ErrorKind::AlreadyExists);
        assert_eq!(fs::read(path)?, EDITIONS[winner]);
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn destination_links_conflict_even_when_dangling() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("existing");
        let link = root.path().join("feed.torrent");
        std::os::unix::fs::symlink(&target, &link)?;
        for exists in [false, true] {
            if exists {
                fs::write(&target, EDITIONS[0])?;
            }
            let result = TorrentOutput::new(&link).publish(EDITIONS[1]);
            assert_eq!(result.unwrap_err().kind(), ErrorKind::AlreadyExists);
            assert_eq!(fs::read_link(&link)?, target);
            if exists {
                assert_eq!(fs::read(&target)?, EDITIONS[0]);
            } else {
                assert!(!target.try_exists()?);
            }
        }
        Ok(())
    }
}
