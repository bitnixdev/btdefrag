//! Bounded, separately pageable parts of one library selection.
use serde::{Deserialize, Serialize};

use crate::{FileTorrentRef, LocationSnapshot};

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowseView {
    #[default]
    Torrents,
    Files,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileFilter {
    #[default]
    Any,
    Shared,
    Paused,
    Copies,
    Unmatched,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberFilter {
    #[default]
    Matched,
    All,
    Shared,
    Unbound,
    Linked,
    Downloading,
    Available,
    /// Nonempty entries touched by a verified piece of the selected torrent.
    HasPieces,
    Gaps,
}

/// Opaque page tokens belong to their own list and filter set. An explicit
/// torrent/file can also be reached via a source link outside the result page.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema), schemars(inline))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BrowseQuery {
    /// Absolute server directory ending in `/`.
    #[serde(skip_serializing_if = "is_default")]
    pub folder: String,
    /// Search names, paths or a SHA-256 prefix such as sha256:3a2f.
    #[serde(skip_serializing_if = "is_default")]
    pub q: String,
    /// Restrict torrent names.
    #[serde(skip_serializing_if = "is_default")]
    pub name: String,
    /// Filter torrents by discovered, registered, verifying, seeding or stopped.
    #[serde(skip_serializing_if = "is_default")]
    pub state: String,
    /// Filter by managed file condition.
    #[serde(skip_serializing_if = "is_default")]
    pub has: FileFilter,
    /// Choose the result list. Defaults to torrents.
    #[serde(skip_serializing_if = "is_default")]
    pub view: BrowseView,
    /// Select a torrent by its 40-digit hexadecimal wire info hash.
    #[serde(skip_serializing_if = "is_default")]
    pub torrent: String,
    /// Show the active torrent's summary in place of the file inspector.
    #[serde(skip_serializing_if = "is_default")]
    pub info: bool,
    /// Limit only the active torrent's entries, leaving library results intact.
    #[serde(skip_serializing_if = "is_default")]
    pub within: String,
    /// Select a file by its 64-digit hexadecimal SHA-256.
    #[serde(skip_serializing_if = "is_default")]
    pub file: String,
    /// Select entries in the active torrent. Defaults to matched.
    #[serde(skip_serializing_if = "is_default")]
    pub subset: MemberFilter,
    /// Show one level of the original torrent paths. Use an empty prefix for
    /// the root, a relative directory ending in /, or omit for a flat list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Cursor from folders.
    #[serde(skip_serializing_if = "is_default")]
    pub dirs: String,
    /// Cursor from torrents or files for the current view.
    #[serde(skip_serializing_if = "is_default")]
    pub results: String,
    /// Cursor from members.
    #[serde(skip_serializing_if = "is_default")]
    pub members: String,
    /// Cursor from inspector.sources.
    #[serde(skip_serializing_if = "is_default")]
    pub sources: String,
    /// Cursor from inspector.paths.
    #[serde(skip_serializing_if = "is_default")]
    pub paths: String,
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    value == &T::default()
}

impl BrowseQuery {
    pub fn hash_prefix(&self) -> Option<&str> {
        super::hash_prefix(&self.q).filter(|s| s.len() <= 64)
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseWindow<T> {
    pub rows: Vec<T>,
    pub previous: Option<String>,
    pub next: Option<String>,
}

impl<T> Default for BrowseWindow<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            previous: None,
            next: None,
        }
    }
}

/// Independent result windows and details for the active selection.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BrowsePage {
    pub scan: Option<crate::ScanStatusSummary>,
    pub unfinished_scans: crate::ScanRunPage,
    /// Shared directory at which to open the tree. This never scopes results.
    #[serde(default)]
    pub root: Option<String>,
    pub folders: BrowseWindow<BrowseFolder>,
    pub torrents: BrowseWindow<BrowseTorrent>,
    pub files: BrowseWindow<BrowseFile>,
    pub active: Option<BrowseTorrent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<BrowseDetails>,
    /// Counts of original entries for the torrent inspector, independent of the visible window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<BrowseAvailability>,
    /// Stored piece availability across the entire active torrent. A piece
    /// may overlap more than one entry, so the row counts cannot be summed.
    #[serde(default)]
    pub pieces: Option<BrowsePieces>,
    /// Immediate directories precede the files in the same members window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<BrowseTree>,
    pub members: BrowseWindow<BrowseMember>,
    pub inspector: Option<BrowseInspector>,
    /// Whole-library totals. Filtered lists can be paged without recounting them.
    pub states: Vec<(String, i64)>,
    pub total_files: i64,
    pub shared: i64,
    pub copies: i64,
    pub paused: i64,
    pub unmatched: i64,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm: Option<crate::SwarmSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<crate::TorrentHistory>,
    pub piece_length: i64,
    pub staged_pieces: u64,
    /// Sanitized hosts supplied by the torrent or magnet.
    pub trackers: Vec<String>,
    /// Global list size, independent of this swarm's access policy and tracker overlap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configured_public_trackers: Option<usize>,
    pub status_detail: Option<String>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseAvailability {
    pub linked: i64,
    pub downloading: i64,
    pub available: i64,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowsePieces {
    /// Published in the library. Only these count for seed controls and file filters.
    pub have: u64,
    /// Verified pieces held by live downloads, excluding any in `have`.
    #[serde(default, skip_serializing_if = "is_default")]
    pub staged: u64,
    pub total: u64,
}

impl BrowsePieces {
    pub fn verified(self) -> u64 {
        self.have.saturating_add(self.staged).min(self.total)
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseFolder {
    pub path: String,
    /// Only exact counts are shown. Large branches are not recursively counted.
    pub torrents: Option<i64>,
    pub files: Option<i64>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseTree {
    /// The open directory, including after following a source link.
    pub prefix: String,
    pub folders: Vec<TorrentFolder>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentFolder {
    /// Relative path including the trailing slash.
    pub prefix: String,
    pub files: i64,
    pub size: i64,
    /// Only regular, unlinked entries without a pending or active download.
    pub available: i64,
    pub available_size: i64,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseTorrent {
    pub info_hash: String,
    pub name: String,
    pub state: String,
    pub meta_version: String,
    pub files: i64,
    pub size: i64,
    pub uploaded: i64,
    pub peer_count: i64,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseFile {
    pub id: i64,
    pub sha256: String,
    pub size: i64,
    pub paused: bool,
    pub locations: i64,
    pub sources: i64,
    /// One matching location, independent of the torrent's original path.
    pub path: Option<String>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowseEntryKind {
    #[default]
    File,
    Symlink,
    /// The original metadata for a legacy empty entry could not be verified.
    Unknown,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseMember {
    pub index: i32,
    #[serde(default, skip_serializing_if = "is_default")]
    pub kind: BrowseEntryKind,
    pub path: String,
    pub size: i64,
    pub disk_path: Option<String>,
    pub file: Option<BrowseFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download: Option<BrowseDownload>,
    pub have_pieces: u64,
    pub total_pieces: u64,
    pub also_in: Vec<SourceLink>,
}

impl BrowseMember {
    /// A zero-byte entry can have a real binding, but the empty digest
    /// identifies neither its path nor another copy of this entry.
    pub fn content_file(&self) -> Option<&BrowseFile> {
        self.file.as_ref().filter(|_| self.size > 0)
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowseDownload {
    pub id: i64,
    pub state: String,
    pub target_path: String,
    #[serde(default)]
    pub target_size: i64,
    #[serde(default)]
    pub peers_connected: u32,
    pub bytes_downloaded: i64,
    pub bytes_verified: i64,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceLink {
    pub info_hash: String,
    pub name: String,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BrowseInspector {
    pub file: BrowseFile,
    pub sources: BrowseWindow<FileTorrentRef>,
    pub paths: BrowseWindow<LocationSnapshot>,
}
