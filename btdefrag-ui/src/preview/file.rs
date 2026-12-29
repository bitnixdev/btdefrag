use crate::domain::{FileViewData, InfoHashHex, PieceRatio, TorrentRefItem, TorrentStatus};
pub(super) use crate::style::PathSize;
use std::collections::HashSet;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileState {
    Paused,
    Unmatched,
    Partial,
    Seeding,
    Verifying,
    Idle,
}

impl FileState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Paused => "Paused",
            Self::Unmatched => "Unmatched",
            Self::Partial => "Partial",
            Self::Seeding => "Seeding",
            Self::Verifying => "Verifying",
            Self::Idle => "Idle",
        }
    }
}

pub(super) trait SeedFile {
    fn digest(&self) -> &str;
    fn in_torrent(&self, hash: &InfoHashHex) -> bool;
    fn name_in(&self, hash: &InfoHashHex) -> &str;
    fn full(&self) -> usize;
    fn coverage(&self, id: &InfoHashHex) -> Option<PieceRatio>;
    fn needs_pieces(&self, id: &InfoHashHex) -> bool;
    fn swarms(&self) -> impl Iterator<Item = &TorrentRefItem>;
    fn views(&self) -> (usize, usize);
    fn status(&self) -> FileState;
    fn path_issue(&self) -> Option<PathSize>;
}

impl SeedFile for FileViewData {
    fn name_in(&self, hash: &InfoHashHex) -> &str {
        self.file
            .torrents
            .iter()
            .find(|r| &r.info_hash == hash)
            .and_then(|r| r.path_in_torrent.rsplit(['/', '\\']).next())
            .expect("file belongs to this torrent")
    }

    fn in_torrent(&self, hash: &InfoHashHex) -> bool {
        self.file.torrents.iter().any(|r| r.info_hash == *hash)
    }

    fn digest(&self) -> &str {
        self.file
            .sha256
            .as_ref()
            .expect("all demo files have SHA-256 identities")
            .full()
    }

    fn full(&self) -> usize {
        self.locations
            .iter()
            .filter(|l| PathSize::at(l, self.size) == PathSize::Full)
            .count()
    }

    fn coverage(&self, id: &InfoHashHex) -> Option<PieceRatio> {
        // A digest may occupy several slots, each with its own boundary
        // pieces. A slot without a ratio must not inherit its sibling's 100%.
        self.file
            .torrents
            .iter()
            .filter(|r| &r.info_hash == id)
            .map(|r| r.pieces)
            .min_by(|a, b| {
                (a.is_complete(), a.is_partial())
                    .cmp(&(b.is_complete(), b.is_partial()))
                    .then_with(|| a.fraction().total_cmp(&b.fraction()))
            })
            .filter(|p| p.is_partial() || p.is_complete())
    }

    fn swarms(&self) -> impl Iterator<Item = &TorrentRefItem> {
        let mut seen = HashSet::new();
        self.file
            .torrents
            .iter()
            .filter(move |r| seen.insert(&r.info_hash))
    }

    fn needs_pieces(&self, id: &InfoHashHex) -> bool {
        self.size > 0
            && self
                .file
                .torrents
                .iter()
                .any(|r| &r.info_hash == id && !r.pieces.is_complete())
    }

    fn views(&self) -> (usize, usize) {
        self.swarms().fold((0, 0), |(active, total), r| {
            (
                active + usize::from(r.status == TorrentStatus::Seeding),
                total + 1,
            )
        })
    }

    fn path_issue(&self) -> Option<PathSize> {
        self.locations
            .iter()
            .map(|l| PathSize::at(l, self.size))
            .filter(|state| {
                matches!(
                    state,
                    PathSize::Missing | PathSize::Unavailable | PathSize::Oversized
                )
            })
            .min()
    }

    fn status(&self) -> FileState {
        if self.file.paused {
            FileState::Paused
        } else if self.file.torrents.is_empty() {
            FileState::Unmatched
        } else if self.file.is_partial() {
            FileState::Partial
        } else if self.views().0 > 0 {
            FileState::Seeding
        } else if self
            .file
            .torrents
            .iter()
            .any(|r| r.status == TorrentStatus::Verifying)
        {
            FileState::Verifying
        } else {
            FileState::Idle
        }
    }
}
