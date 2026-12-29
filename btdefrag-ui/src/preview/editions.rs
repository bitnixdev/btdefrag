//! A compact, addressable collection of release pairs for exercising Browse.
//! One edition has 60 distinct files. Each of two torrents uses 32, including
//! the same four release documents. Adjacent issues in a band have the same
//! layout and status. The pages project only the requested issue numbers.
use super::{file::SeedFile, sample};
use crate::domain::{FileViewData, InfoHashHex, TorrentRefItem};
use btdefrag_web_types::{
    FileDetailSnapshot, FileTorrentRef, LocationSnapshot, LocationState, ManagedFileSummary,
};

struct Series {
    directory: &'static str,
    title: &'static str,
    variants: [&'static str; 2],
    extension: &'static str,
    mib: i64,
}

const SERIES: &[Series] = &[
    Series {
        directory: "/atlas/linux/debian",
        title: "Debian",
        variants: ["amd64", "arm64"],
        extension: "iso",
        mib: 648,
    },
    Series {
        directory: "/atlas/linux/fedora",
        title: "Fedora",
        variants: ["Workstation", "Server"],
        extension: "iso",
        mib: 884,
    },
    Series {
        directory: "/atlas/archive/wikipedia",
        title: "Wikipedia",
        variants: ["English", "French"],
        extension: "zim",
        mib: 374,
    },
    Series {
        directory: "/vault/maps/tiles",
        title: "Map tiles",
        variants: ["North", "South"],
        extension: "mbtiles",
        mib: 265,
    },
    Series {
        directory: "/vault/books/gutenberg",
        title: "Open books",
        variants: ["Text", "Illustrated"],
        extension: "epub",
        mib: 9,
    },
    Series {
        directory: "/mirror/film/shorts",
        title: "Open films",
        variants: ["HD", "UHD"],
        extension: "mkv",
        mib: 1216,
    },
    Series {
        directory: "/mirror/audio/sessions",
        title: "Field sessions",
        variants: ["Stereo", "Surround"],
        extension: "flac",
        mib: 85,
    },
    Series {
        directory: "/cache/bsd/releases",
        title: "BSD",
        variants: ["FreeBSD", "OpenBSD"],
        extension: "img",
        mib: 457,
    },
];
pub(super) const ISSUES: usize = 6249;
const FILES: usize = 60;
const MIB: i64 = 1 << 20;
// Opaque fixture addresses. The first eight hex digits index a release in
// the sample. Real file and torrent identities always come from the daemon.
const TORRENT: usize = 0xd000_0000;
const CONTENT: usize = 0xa000_0000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Edition(usize);

impl Edition {
    fn series(self) -> &'static Series {
        &SERIES[self.0 / ISSUES]
    }
    pub fn issue(self) -> usize {
        self.0 % ISSUES + 1
    }
    pub fn token(self) -> String {
        format!("v{:04}", self.issue())
    }

    fn address(self, slot: usize, content: bool) -> String {
        let (index, end) = if content {
            (CONTENT + self.0 * FILES + slot, 64)
        } else {
            (TORRENT + self.0 * 2 + slot, 40)
        };
        let code = format!("{index:08x}");
        format!("{code}{}", &sample::identity(&code)[8..end])
    }
    pub fn lookup(prefix: &str, content: bool) -> Option<Self> {
        let index = usize::from_str_radix(prefix.get(..8)?, 16).ok()?;
        let ordinal = if content {
            index.checked_sub(CONTENT)? / FILES
        } else {
            index.checked_sub(TORRENT)? / 2
        };
        (ordinal < SERIES.len() * ISSUES).then_some(Self(ordinal))
    }
    pub fn torrent(self, side: usize) -> InfoHashHex {
        InfoHashHex::new(self.address(side, false))
    }
    pub fn digest(self, slot: usize) -> String {
        self.address(slot, true)
    }

    fn file(self, slot: usize) -> FileViewData {
        let series = self.series();
        let number = self.issue();
        let version = self.token();
        let status = match number {
            1..=249 => "registered",
            250..=659 => "verifying",
            660..=1249 => "stopped",
            _ => "seeding",
        };
        let shared = slot < 4;
        let part = if shared { slot } else { (slot - 4) % 28 };
        let variant = usize::from(slot >= 32);
        let folder = if shared {
            "release"
        } else {
            series.variants[variant]
        };
        let slug = series.directory.rsplit('/').next().unwrap();
        let (name, mib) = if shared {
            let doc = ["index.txt", "readme.md", "sources.json", "checksums.txt"][slot];
            (format!("{slug}-{version}-{doc}"), 1)
        } else {
            (
                format!(
                    "{slug}-{}-{version}-{:02}.{}",
                    folder.to_ascii_lowercase(),
                    part + 1,
                    series.extension
                ),
                series.mib + part as i64 * 3,
            )
        };
        let size = mib * MIB;
        let len = size as u64;
        let partial = (1250..2120).contains(&number) && !shared && part < 3;
        let mut locations = vec![LocationSnapshot {
            path: format!("{}/{folder}/{name}", series.directory),
            state: LocationState::Present(if partial { len / 2 } else { len }),
        }];
        if shared {
            locations.push(LocationSnapshot {
                path: format!("/usb/manifests/{slug}/{name}"),
                state: if number < 2120 && part == 0 {
                    LocationState::Missing
                } else {
                    LocationState::Present(len)
                },
            });
        }
        let torrents = (0..2)
            .filter(|&side| shared || side == variant)
            .map(|side| {
                let pieces = mib as u64;
                FileTorrentRef {
                    info_hash: self.torrent(side).full().into(),
                    name: format!("{} {} · {version}", series.title, series.variants[side]),
                    state: status.into(),
                    meta_version: if side == 0 { "v2" } else { "v1" }.into(),
                    file_index: if shared { slot as i32 } else { 4 + part as i32 },
                    path_in_torrent: format!("{folder}/{name}"),
                    torrent_file_size: size,
                    have_pieces: if status == "registered" {
                        0
                    } else if partial {
                        pieces / 2
                    } else {
                        pieces
                    },
                    total_pieces: pieces,
                    peer_count: if status == "seeding" {
                        ((number + side * 13) % 53) as i64
                    } else {
                        0
                    },
                    uploaded: (number * 11 + side * 31) as i64 * MIB,
                }
            })
            .collect();
        FileDetailSnapshot {
            file: ManagedFileSummary {
                sha256: self.digest(slot),
                id: (1000 + self.0 * FILES + slot) as i64,
                size,
                paused: (1250..2120).contains(&number) && !shared && part == 8,
                paths: locations.iter().map(|l| l.path.clone()).collect(),
                torrents,
            },
            locations,
        }
        .into()
    }
}

// Only one representative of a run is indexed. Editing a location splits off
// precisely its release, preserving both neighbouring ranges and all aliases.
pub(super) struct Batch {
    pub start: Option<Edition>,
    pub copies: usize,
    pub files: Vec<FileViewData>,
}

impl Batch {
    fn new(start: Edition, copies: usize) -> Self {
        Self {
            start: Some(start),
            copies,
            files: (0..FILES).map(|slot| start.file(slot)).collect(),
        }
    }

    pub fn all() -> Vec<Self> {
        let mut batches = vec![Self {
            start: None,
            copies: 1,
            files: sample::library(),
        }];
        for i in 0..SERIES.len() {
            for [first, end] in [
                [2120, 6250],
                [1250, 2120],
                [660, 1250],
                [250, 660],
                [1, 250],
            ] {
                batches.push(Self::new(Edition(i * ISSUES + first - 1), end - first));
            }
        }
        batches
    }

    pub fn offset(&self, key: Option<Edition>) -> Option<usize> {
        match (self.start, key) {
            (None, None) => Some(0),
            (Some(a), Some(b)) => b.0.checked_sub(a.0).filter(|&i| i < self.copies),
            _ => None,
        }
    }

    pub fn issue(&self, offset: usize) -> Option<Edition> {
        self.start.map(|e| Edition(e.0 + offset))
    }

    pub fn file_at(&self, offset: usize, slot: usize) -> FileViewData {
        if offset == 0 {
            self.files[slot].clone()
        } else {
            self.issue(offset).unwrap().file(slot)
        }
    }

    pub fn data(&self, offset: usize) -> Vec<FileViewData> {
        if offset == 0 {
            return self.files.clone();
        }
        let edition = self.issue(offset).unwrap();
        (0..FILES).map(|slot| edition.file(slot)).collect()
    }

    pub fn summary(&self, offset: usize, item: &TorrentRefItem) -> TorrentRefItem {
        let Some(destination) = self.issue(offset) else {
            return item.clone();
        };
        // The query representative can be in the middle of the batch, e.g.
        // when searching by release number, filename or a hash prefix.
        let source = Edition::lookup(item.info_hash.full(), false).expect("generated release");
        if source == destination {
            return item.clone();
        }
        let side = usize::from(item.info_hash != source.torrent(0));
        self.file_at(offset, 0).file.torrents.swap_remove(side)
    }

    fn split(&self, at: usize) -> Vec<Self> {
        let mut split = Vec::new();
        if at > 0 {
            split.push(Self::new(self.start.unwrap(), at));
        }
        split.push(Self::new(self.issue(at).unwrap(), 1));
        if at + 1 < self.copies {
            split.push(Self::new(self.issue(at + 1).unwrap(), self.copies - at - 1));
        }
        split
    }
}

pub(super) struct Archive(pub Vec<Batch>);
impl Archive {
    pub fn new() -> Self {
        Self(Batch::all())
    }

    pub fn contains(&self, id: &InfoHashHex) -> bool {
        if let Some(ed) = Edition::lookup(id.full(), false)
            && (ed.torrent(0) == *id || ed.torrent(1) == *id)
        {
            return true;
        }
        self.0[0].files.iter().any(|f| f.in_torrent(id))
    }

    // Every multi-issue batch uses the same path pattern with a single
    // version token. Edited and curated records always live in singleton batches.
    pub fn occupied(&self, path: &str) -> bool {
        self.0.iter().any(|batch| {
            let token = batch.start.filter(|_| batch.copies > 1).map(Edition::token);
            batch
                .files
                .iter()
                .flat_map(|file| &file.locations)
                .any(|loc| {
                    let Some(token) = &token else {
                        return loc.path == path;
                    };
                    let Some((before, after)) = loc.path.split_once(token) else {
                        return false;
                    };
                    let Some(version) = path
                        .strip_prefix(before)
                        .and_then(|v| v.strip_suffix(after))
                        .and_then(|v| v.strip_prefix('v'))
                    else {
                        return false;
                    };
                    let start = batch.start.unwrap().issue();
                    version.len() == 4
                        && version.bytes().all(|c| c.is_ascii_digit())
                        && version
                            .parse::<usize>()
                            .is_ok_and(|i| (start..start + batch.copies).contains(&i))
                })
        })
    }

    pub fn window(&self, base: &InfoHashHex, other: Option<&InfoHashHex>) -> Vec<FileViewData> {
        let mut files = self.0[0].files.clone();
        let first = Edition::lookup(base.full(), false);
        let second = other
            .and_then(|id| Edition::lookup(id.full(), false))
            .filter(|e| Some(*e) != first);
        for edition in first.into_iter().chain(second) {
            if let Some((batch, offset)) = self
                .0
                .iter()
                .find_map(|b| Some((b, b.offset(Some(edition))?)))
            {
                files.extend(batch.data(offset));
            }
        }
        files
    }

    pub fn save(&mut self, file: &FileViewData) {
        let edition = Edition::lookup(file.digest(), true)
            .filter(|_| !self.0[0].files.iter().any(|f| f.digest() == file.digest()));
        let (i, offset) = self
            .0
            .iter()
            .enumerate()
            .find_map(|(i, b)| Some((i, b.offset(edition)?)))
            .expect("known sample file");
        let mut target = i;
        if self.0[i].copies > 1 {
            let split = self.0[i].split(offset);
            self.0.splice(i..=i, split);
            target += usize::from(offset > 0);
        }
        let row = self.0[target]
            .files
            .iter_mut()
            .find(|f| f.digest() == file.digest())
            .expect("release contains file");
        *row = file.clone();
    }
}
