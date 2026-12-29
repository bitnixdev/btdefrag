//! Filter by the location that actually matched. A second path, a repeated
//! member or a linked torrent must never duplicate a result in the same list.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use btdefrag_web_types::{LibraryQuery, LocationSnapshot, LocationState};
use rune::TextEdit;

use super::{
    editions::{Archive, Batch, Edition},
    file::SeedFile,
    model::{SourceCoverage, amount, bytes},
};
use crate::domain::{ByteSize, FileHash, FileViewData, InfoHashHex, TorrentRefItem, TorrentStatus};

pub(super) const PAGE: usize = 64;

pub(super) fn number(n: usize) -> String {
    if n < 1000 {
        n.to_string()
    } else {
        format!("{},{:03}", number(n / 1000), n % 1000)
    }
}

pub(super) fn directory(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

pub(super) const STATES: [TorrentStatus; 4] = [
    TorrentStatus::Seeding,
    TorrentStatus::Stopped,
    TorrentStatus::Verifying,
    TorrentStatus::Registered,
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Condition {
    Shared,
    Missing,
    Incomplete,
    Pieces,
    Paused,
}
pub(super) const CONDITIONS: [Condition; 5] = [
    Condition::Shared,
    Condition::Missing,
    Condition::Incomplete,
    Condition::Pieces,
    Condition::Paused,
];

impl Condition {
    pub fn title(self) -> &'static str {
        match self {
            Self::Shared => "Shared files",
            Self::Missing => "Missing path",
            Self::Incomplete => "No full copy",
            Self::Pieces => "Missing pieces",
            Self::Paused => "Paused files",
        }
    }
    pub fn slug(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Missing => "missing",
            Self::Incomplete => "incomplete",
            Self::Pieces => "pieces",
            Self::Paused => "paused",
        }
    }
    fn matches(
        self,
        f: &FileViewData,
        loc: &LocationSnapshot,
        source: Option<&InfoHashHex>,
    ) -> bool {
        match self {
            Self::Shared => f.views().1 > 1,
            Self::Incomplete => f.full() == 0,
            Self::Missing => loc.state == LocationState::Missing,
            Self::Pieces => source.is_some_and(|id| f.needs_pieces(id)),
            Self::Paused => f.file.paused,
        }
    }
}

fn in_folder(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

#[derive(Default)]
pub(super) struct Filters {
    pub folder: String,
    pub state: Option<TorrentStatus>,
    pub condition: Option<Condition>,
    pub name: TextEdit,
}

impl Filters {
    pub fn files_scoped(&self) -> bool {
        !self.folder.is_empty() || self.condition.is_some()
    }
    pub fn active(&self) -> bool {
        self.files_scoped() || self.state.is_some() || !self.name.text.trim().is_empty()
    }
    pub fn location<'f>(&self, f: &'f FileViewData) -> Option<&'f LocationSnapshot> {
        f.locations.iter().find(|l| {
            in_folder(&l.path, &self.folder)
                && (self.condition != Some(Condition::Missing) || l.state == LocationState::Missing)
        })
    }

    pub fn contains(&self, f: &FileViewData, id: &InfoHashHex) -> bool {
        self.location(f)
            .is_some_and(|loc| self.condition.is_none_or(|c| c.matches(f, loc, Some(id))))
    }

    pub fn disk_name<'f>(&self, f: &'f FileViewData) -> Option<&'f str> {
        self.location(f).and_then(|l| l.path.rsplit('/').next())
    }
}

// Within each generated batch only the version token changes in names
// and paths. Group non-contiguous matches (e.g. "42" in v0042 and v1420)
// without allocating a full set of rows per version or per file.
enum Issues {
    Range(Range<usize>),
    Selected(Vec<usize>),
}
impl Issues {
    fn len(&self) -> usize {
        match self {
            Self::Range(r) => r.len(),
            Self::Selected(v) => v.len(),
        }
    }
    fn at(&self, i: usize) -> usize {
        match self {
            Self::Range(r) => r.start + i,
            Self::Selected(v) => v[i],
        }
    }
    fn rank(&self, i: usize) -> Option<usize> {
        match self {
            Self::Range(r) => r.contains(&i).then(|| i - r.start),
            Self::Selected(v) => v.binary_search(&i).ok(),
        }
    }
}

// An issue appears as "vNNNN" at the end of a title and "vNNNN-" in
// paths. Identify the portion of a substring that can overlap the digits.
fn version_fragment(text: &str) -> Option<&str> {
    let start = text
        .rfind('v')
        .filter(|&i| text.as_bytes().get(i + 1).is_some_and(u8::is_ascii_digit));
    let offset = start.map_or(0, |i| i + 1);
    let digits = text[offset..]
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    if digits == 0 || digits > 4 {
        return None;
    }
    let mut end = offset + digits;
    if text.as_bytes().get(end) == Some(&b'-') {
        end += 1;
    }
    Some(&text[start.unwrap_or(0)..end])
}

struct Search<'a> {
    filters: &'a Filters,
    name: String,
    text: String,
    hash: Option<String>,
    groups: Vec<usize>,
}

impl<'a> Search<'a> {
    fn new(filters: &'a Filters, text: &str) -> Self {
        let query = LibraryQuery {
            q: text.trim().to_ascii_lowercase(),
            ..Default::default()
        };
        let hash = query.hash_prefix().map(str::to_owned);
        let name = filters.name.text.trim().to_ascii_lowercase();
        let local = version_fragment(&name);
        let global = if hash.is_none() {
            version_fragment(&query.q)
        } else {
            None
        };
        let groups = if local.is_none() && global.is_none() {
            Vec::new()
        } else {
            (0..=super::editions::ISSUES)
                .map(|issue| {
                    let token = format!("v{issue:04}-");
                    let one = local.is_some_and(|needle| token.contains(needle));
                    let two = global.is_some_and(|needle| token.contains(needle));
                    usize::from(one) + 2 * usize::from(two)
                })
                .collect()
        };
        Self {
            filters,
            name,
            text: query.q,
            hash,
            groups,
        }
    }

    fn ranges(&self, b: &Batch) -> Vec<Issues> {
        let Some(first) = b.start else {
            return vec![Issues::Range(0..1)];
        };
        let mut cuts = BTreeSet::from([0, b.copies]);
        if let Some(hash) = &self.hash {
            if hash.len() >= 8 {
                return [true, false]
                    .into_iter()
                    .filter_map(|content| {
                        b.offset(Edition::lookup(hash, content))
                            .map(|i| Issues::Range(i..i + 1))
                    })
                    .collect();
            }
            // The two releases on the boundaries of a short hash prefix
            // can contain a mix of matching and non-matching file identities.
            for end in [format!("{hash:0<8}"), format!("{hash:f<8}")] {
                if let Some(i) = b.offset(Edition::lookup(&end, true)) {
                    cuts.extend([i, i + 1]);
                }
            }
        }
        let mut out = Vec::new();
        for pair in cuts.into_iter().collect::<Vec<_>>().windows(2) {
            let span = pair[0]..pair[1];
            if self.groups.is_empty() || span.len() == 1 {
                out.push(Issues::Range(span));
                continue;
            }
            let mut buckets: [Vec<usize>; 4] = Default::default();
            for i in span {
                buckets[self.groups[first.issue() + i]].push(i);
            }
            out.extend(
                buckets
                    .into_iter()
                    .filter(|v| !v.is_empty())
                    .map(Issues::Selected),
            );
        }
        out
    }

    // A content or original-torrent match applies to every location. A
    // disk-path match must be satisfied by the same location as the folder
    // and missing-path predicates.
    fn content(&self, f: &FileViewData, t: Option<&TorrentRefItem>) -> bool {
        if self.text.is_empty() {
            return true;
        }
        if let Some(prefix) = &self.hash {
            return f.digest().starts_with(prefix)
                || (!self.text.starts_with("sha256:")
                    && t.is_some_and(|r| r.info_hash.full().starts_with(prefix)));
        }
        t.is_some_and(|r| {
            r.name.to_ascii_lowercase().contains(&self.text)
                || f.file.torrents.iter().any(|m| {
                    m.info_hash == r.info_hash
                        && m.path_in_torrent.to_ascii_lowercase().contains(&self.text)
                })
        })
    }

    fn path(&self, loc: &LocationSnapshot) -> bool {
        self.hash.is_none() && loc.path.to_ascii_lowercase().contains(&self.text)
    }
}

pub(super) struct TorrentChoice {
    pub item: TorrentRefItem,
    pub summary: String,
    pub total: usize,
    pub matched: usize,
    pub via: FileHash,
}

pub(super) struct FileChoice {
    pub digest: FileHash,
    pub name: String,
    pub folder: String,
    pub alias: bool,
    pub size: String,
    pub views: usize,
    pub via: Option<InfoHashHex>,
}

struct TorrentHit {
    member: TorrentRefItem,
    summary: String,
    total: usize,
    matched: usize,
    slot: usize,
}
struct FileHit {
    slot: usize,
    location: usize,
    member: Option<TorrentRefItem>,
}
struct Run {
    batch: usize,
    range: Issues,
    torrents: Vec<TorrentHit>,
    files: Vec<FileHit>,
}

#[derive(Default)]
pub(super) struct Results {
    pub directories: BTreeMap<String, usize>,
    pub states: [usize; STATES.len()],
    pub conditions: [usize; CONDITIONS.len()],
    pub torrent_count: usize,
    pub file_count: usize,
    runs: Vec<Run>,
}

impl Results {
    pub fn search(archive: &Archive, filters: &Filters, text: &str) -> Self {
        let q = Search::new(filters, text);
        let mut out = Self::default();
        for (i, b) in archive.0.iter().enumerate() {
            for range in q.ranges(b) {
                let actual;
                let files = if range.at(0) == 0 {
                    &b.files
                } else {
                    actual = b.data(range.at(0));
                    &actual
                };
                out.append(&q, files, i, range);
            }
        }
        out
    }

    fn append(&mut self, q: &Search, files: &[FileViewData], batch: usize, range: Issues) {
        let mut run = Run {
            batch,
            range,
            torrents: Vec::new(),
            files: Vec::new(),
        };
        let n = run.range.len();
        let filters = q.filters;
        let mut unique = BTreeSet::new();
        let mut links = vec![None; files.len()];
        for r in files.iter().flat_map(|f| &f.file.torrents) {
            if !unique.insert(r.info_hash.full())
                || (!q.name.is_empty() && !r.name.to_ascii_lowercase().contains(&q.name))
            {
                continue;
            }
            let members: Vec<_> = files
                .iter()
                .filter(|f| f.in_torrent(&r.info_hash))
                .collect();
            let mut folders = BTreeSet::new();
            let mut conditions = [false; CONDITIONS.len()];
            let mut status_match = false;
            let mut matched = 0;
            let mut first = None;
            let state_ok = filters.state.is_none_or(|s| s == r.status);
            for (slot, f) in files.iter().enumerate() {
                if !f.in_torrent(&r.info_hash) {
                    continue;
                }
                let any_path = q.content(f, Some(r));
                let mut hit = None;
                for (i, loc) in f.locations.iter().enumerate() {
                    if !any_path && !q.path(loc) {
                        continue;
                    }
                    let folder_ok = in_folder(&loc.path, &filters.folder);
                    let condition_ok = filters
                        .condition
                        .is_none_or(|c| c.matches(f, loc, Some(&r.info_hash)));
                    if state_ok && condition_ok {
                        let mut dir = directory(&loc.path);
                        loop {
                            folders.insert(dir);
                            if dir.is_empty() {
                                break;
                            }
                            dir = directory(dir);
                        }
                    }
                    if state_ok && folder_ok {
                        for (idx, c) in CONDITIONS.iter().enumerate() {
                            conditions[idx] |= c.matches(f, loc, Some(&r.info_hash));
                        }
                    }
                    if folder_ok && condition_ok {
                        hit.get_or_insert(i);
                    }
                }
                if let Some(location) = hit {
                    status_match = true;
                    if state_ok {
                        matched += 1;
                        first.get_or_insert(slot);
                        links[slot].get_or_insert_with(|| (location, r.clone()));
                    }
                }
            }
            for path in folders {
                *self.directories.entry(path.to_owned()).or_default() += n;
            }
            if status_match && let Some(idx) = STATES.iter().position(|s| *s == r.status) {
                self.states[idx] += n;
            }
            for (i, yes) in conditions.into_iter().enumerate() {
                if yes {
                    self.conditions[i] += n;
                }
            }
            if let Some(slot) = first {
                let coverage = SourceCoverage::of(&members, &r.info_hash);
                let summary = if coverage.verified == coverage.nonempty {
                    amount(&members)
                } else {
                    format!(
                        "{}/{} verified · {}",
                        coverage.verified,
                        coverage.nonempty,
                        ByteSize::new(bytes(&members))
                    )
                };
                run.torrents.push(TorrentHit {
                    member: r.clone(),
                    summary,
                    total: members.len(),
                    matched,
                    slot,
                });
            }
        }
        for (slot, member) in links.into_iter().enumerate() {
            let f = &files[slot];
            if let Some((location, r)) = member {
                run.files.push(FileHit {
                    slot,
                    location,
                    member: Some(r),
                });
            } else if f.file.torrents.is_empty()
                && filters.state.is_none()
                && q.name.is_empty()
                && let Some(location) = f.locations.iter().position(|l| {
                    in_folder(&l.path, &filters.folder)
                        && filters.condition.is_none_or(|c| c.matches(f, l, None))
                        && (q.content(f, None) || q.path(l))
                })
            {
                run.files.push(FileHit {
                    slot,
                    location,
                    member: None,
                });
            }
        }
        self.torrent_count += n * run.torrents.len();
        self.file_count += n * run.files.len();
        if !run.files.is_empty() {
            self.runs.push(run);
        }
    }

    // Skip entire runs, then resolve at most one page of identities. Page
    // navigation costs the same at the start and end of the collection.
    fn page<T>(
        &self,
        page: usize,
        width: impl Fn(&Run) -> usize,
        pick: impl Fn(&Run, usize, usize) -> T,
    ) -> Vec<T> {
        let mut skip = page.saturating_mul(PAGE);
        let mut out = Vec::new();
        for run in &self.runs {
            let count = width(run);
            let len = count * run.range.len();
            if skip >= len {
                skip -= len;
                continue;
            }
            for i in skip..len {
                out.push(pick(run, run.range.at(i / count), i % count));
                if out.len() == PAGE {
                    return out;
                }
            }
            skip = 0;
        }
        out
    }

    pub fn torrents(&self, archive: &Archive, page: usize) -> Vec<TorrentChoice> {
        self.page(
            page,
            |r| r.torrents.len(),
            |r, offset, i| {
                let hit = &r.torrents[i];
                let b = &archive.0[r.batch];
                TorrentChoice {
                    item: b.summary(offset, &hit.member),
                    summary: hit.summary.clone(),
                    total: hit.total,
                    matched: hit.matched,
                    via: b.file_at(offset, hit.slot).file.sha256.unwrap(),
                }
            },
        )
    }

    pub fn files(&self, archive: &Archive, page: usize) -> Vec<FileChoice> {
        self.page(
            page,
            |r| r.files.len(),
            |r, offset, i| {
                let b = &archive.0[r.batch];
                let hit = &r.files[i];
                let f = b.file_at(offset, hit.slot);
                let via = hit.member.as_ref().map(|m| b.summary(offset, m).info_hash);
                FileChoice {
                    digest: f.file.sha256.clone().unwrap(),
                    folder: directory(&f.locations[hit.location].path).to_owned(),
                    alias: hit.location != 0,
                    name: f.locations[hit.location]
                        .path
                        .rsplit('/')
                        .next()
                        .unwrap()
                        .to_owned(),
                    size: f.file.size.to_string(),
                    views: f.views().1,
                    via,
                }
            },
        )
    }

    pub fn position(&self, archive: &Archive, id: &InfoHashHex) -> Option<usize> {
        let edition = Edition::lookup(id.full(), false);
        let mut before = 0;
        for run in &self.runs {
            let b = &archive.0[run.batch];
            if let Some(offset) = b.offset(edition)
                && let Some(rank) = run.range.rank(offset)
            {
                let idx = run
                    .torrents
                    .iter()
                    .position(|h| b.summary(offset, &h.member).info_hash == *id)?;
                return Some(before + rank * run.torrents.len() + idx);
            }
            before += run.range.len() * run.torrents.len();
        }
        None
    }
}
