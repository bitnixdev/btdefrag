//! Synthetic data. The preview never opens a database, network connection or file.
use std::hash::{DefaultHasher, Hash, Hasher};

use btdefrag_web_types::{
    FileDetailSnapshot, FileTorrentRef, LocationSnapshot, LocationState, ManagedFileSummary,
};

use crate::domain::FileViewData;

pub(super) const ROOTS: [&str; 5] = ["atlas", "vault", "mirror", "cache", "usb"];

const MIB: i64 = 1024 * 1024;

// Collections share files. Each collection has one peer count and upload counter.
const SWARMS: &[(&str, &str, &str, i64, i64)] = &[
    ("Linux ISO archive", "hybrid", "seeding", 38, 182_430),
    ("Debian 13 • amd64", "v2", "seeding", 17, 48_920),
    ("Community mirror • Q4", "v1", "seeding", 9, 12_240),
    ("Ubuntu LTS", "v1", "seeding", 64, 376_100),
    ("Fedora Workstation", "v2", "seeding", 12, 9_328),
    ("BSD releases", "v1", "stopped", 0, 7_010),
    ("OpenStreetMap • Europe", "v2", "seeding", 26, 143_360),
    ("Geodata snapshots", "hybrid", "seeding", 7, 19_008),
    ("Blender open movies", "v2", "seeding", 42, 87_912),
    ("Creative Commons • 4K", "hybrid", "seeding", 15, 50_774),
    ("Field recordings", "v1", "seeding", 3, 612),
    ("Public domain masters", "v2", "verifying", 0, 1_524),
    ("Wikimedia offline", "v1", "seeding", 21, 29_100),
    ("Open books", "v2", "registered", 0, 0),
    ("Rescue media", "v1", "seeding", 4, 1_392),
    ("Arch Linux • monthly", "v1", "seeding", 31, 80_726),
];

// F = full length, P = short, E = empty, M = missing, U = unavailable, X = oversized.
// Each string is a row in ROOTS order. A dash means no tracked path.
type Spec = (&'static str, i64, &'static str, &'static [usize], u64);
const FILES: &[Spec] = &[
    (
        "linux/debian-13.2.0-amd64-netinst.iso",
        754,
        "FFF--",
        &[0, 1, 2],
        100,
    ),
    (
        "linux/ubuntu-24.04.3-desktop-amd64.iso",
        6_078,
        "F-FP-",
        &[0, 3, 2],
        100,
    ),
    (
        "linux/archlinux-2026.12.01-x86_64.iso",
        1_329,
        "FF-M-",
        &[0, 15],
        100,
    ),
    (
        "maps/planet-europe.osm.pbf",
        32_884,
        "FPM-F",
        &[6, 7, 2],
        78,
    ),
    ("maps/france-latest.osm.pbf", 4_994, "-FF--", &[6, 7], 100),
    ("film/sintel-4k-2160p.mkv", 6_192, "F--F-", &[8, 9], 100),
    (
        "linux/fedora-workstation-live-43.iso",
        2_598,
        "---P-",
        &[0, 4],
        62,
    ),
    (
        "archive/wikipedia_en_all_maxi.zim",
        103_219,
        "FF--U",
        &[12],
        100,
    ),
    (
        "audio/alpine-fir-forest-96k.flac",
        682,
        "F---F",
        &[10, 11],
        100,
    ),
    (
        "film/tears-of-steel-4k.mov",
        12_096,
        "-FMF-",
        &[8, 9, 2],
        95,
    ),
    (
        "linux/debian-13.2.0-amd64-DVD-1.iso",
        3_771,
        "FF---",
        &[0, 1],
        100,
    ),
    (
        "recovery/systemrescue-12.03-amd64.iso",
        1_214,
        "F-F-F",
        &[14, 0],
        100,
    ),
    ("maps/germany-latest.osm.pbf", 5_383, "-M-U-", &[6, 7], 0),
    ("film/big-buck-bunny-1080p.mp4", 692, "F--F-", &[8, 2], 100),
    (
        "bsd/freebsd-14.3-release-amd64.iso",
        1_281,
        "F----",
        &[5],
        100,
    ),
    (
        "linux/ubuntu-24.04.3-live-server.iso",
        3_112,
        "-FFF-",
        &[0, 3],
        100,
    ),
    (
        "audio/pacific-coast-ambience.wav",
        2_136,
        "F--X-",
        &[10],
        100,
    ),
    ("books/catalog-2026-12.csv", 108, "F----", &[], 100),
    ("maps/norway-latest.osm.pbf", 1_089, "FF-P-", &[6, 7], 87),
    (
        "film/elephants-dream-master.mkv",
        4_930,
        "FF--U",
        &[8, 9],
        100,
    ),
    (
        "linux/archlinux-bootstrap-x86_64.tar.zst",
        179,
        "--F--",
        &[0],
        100,
    ),
    ("linux/linux-6.18.2.tar.xz", 148, "FF---", &[2], 100),
    (
        "audio/ice-caves-binaural.flac",
        837,
        "F-F-F",
        &[10, 11],
        100,
    ),
    ("archive/wiktionary_fr_all.zim", 2_416, "-F-E-", &[12], 100),
    ("film/spring-4k-2160p.mkv", 8_165, "-P-P-", &[8, 9], 36),
    (
        "books/gutenberg-epub-collection.tar",
        18_642,
        "-FF--",
        &[13],
        100,
    ),
    ("maps/spain-latest.osm.pbf", 1_742, "F--F-", &[6], 100),
    (
        "linux/debian-13.2.0-arm64-netinst.iso",
        692,
        "FF-F-",
        &[0, 2],
        100,
    ),
    ("recovery/gparted-live-amd64.iso", 581, "F--MF", &[14], 100),
    ("bsd/openbsd-7.8-amd64.iso", 765, "FF---", &[5], 100),
    (
        "archive/wikipedia_de_all_maxi.zim",
        46_752,
        "-F-P-",
        &[12, 2],
        92,
    ),
    ("audio/harbour-at-dawn-192k.flac", 952, "FF---", &[10], 100),
    ("maps/iceland-latest.osm.pbf", 94, "F-FF-", &[6, 7], 100),
    ("film/charge-4k-master.mkv", 9_441, "F--F-", &[8, 9], 100),
    (
        "linux/kubuntu-24.04.3-desktop.iso",
        4_281,
        "---P-",
        &[0, 3],
        51,
    ),
    ("books/library-index.sqlite", 1_620, "-F--F", &[], 100),
    ("audio/rain-on-glass.wav", 273, "F-M--", &[10, 11], 100),
    ("maps/italy-latest.osm.pbf", 2_614, "F---F", &[6, 7], 100),
    (
        "recovery/clonezilla-live-amd64.iso",
        471,
        "F-F--",
        &[14, 0],
        100,
    ),
    ("film/caminandes-3-1080p.mp4", 265, "FF-F-", &[8], 100),
    ("archive/wikivoyage_en_all.zim", 1_117, "FU---", &[12], 100),
    ("audio/midnight-train.flac", 748, "F----", &[11], 43),
    ("linux/fedora-server-dvd-43.iso", 3_054, "--FF-", &[0], 100),
    ("film/sprite-fright-4k.mkv", 5_810, "-FF--", &[8, 9, 2], 100),
    ("maps/sweden-latest.osm.pbf", 998, "F-FP-", &[6, 7], 100),
    ("books/illustrated-atlas.pdf", 344, "F---F", &[13], 100),
    ("archive/empty-index.txt", 0, "-F---", &[13], 100),
    ("linux/README.txt", 1, "FF---", &[0, 0, 2], 100),
];

// Opaque fixture identifiers only. No content verification takes place in this demo.
pub(super) fn identity(name: &str) -> String {
    (0..4)
        .map(|part| {
            let mut hash = DefaultHasher::new();
            (name, part).hash(&mut hash);
            format!("{:016x}", hash.finish())
        })
        .collect()
}

pub(super) fn library() -> Vec<FileViewData> {
    let mut indices = [0; SWARMS.len()];
    FILES
        .iter()
        .enumerate()
        .map(|(i, &(name, mib, copies, links, percent))| {
            let size = mib * MIB;
            let mut locations: Vec<_> = ROOTS
                .iter()
                .zip(copies.chars())
                .filter_map(|(root, code)| {
                    let len = size as u64;
                    let state = match code {
                        '-' => return None,
                        'F' => LocationState::Present(len),
                        'P' => {
                            // A copy's observed length and the swarm's piece coverage are independent.
                            let length = if copies.contains('F') {
                                19 + (i * 17) as u64 % 74
                            } else {
                                percent
                            };
                            LocationState::Present((len * length).div_ceil(100))
                        }
                        'E' => LocationState::Present(0),
                        'M' => LocationState::Missing,
                        'U' => LocationState::Unavailable,
                        'X' => LocationState::Present(len + 48 * MIB as u64),
                        _ => unreachable!("unknown fixture path state"),
                    };
                    Some(LocationSnapshot {
                        path: format!("/{root}/{name}"),
                        state,
                    })
                })
                .collect();
            if name == "linux/README.txt" {
                locations.push(LocationSnapshot {
                    path: "/atlas/notes/rename.txt".into(),
                    state: LocationState::Present(size as u64),
                });
            }
            let torrents = links
                .iter()
                .enumerate()
                .map(|(slot, &id)| {
                    let (title, version, state, peers, uploaded) = SWARMS[id];
                    let file_index = indices[id];
                    indices[id] += 1;
                    let total = (mib as u64).div_ceil(1 << (id % 4));
                    let have = if slot == 0 || percent == 0 || !copies.contains('F') {
                        total * percent / 100
                    } else {
                        total
                    };
                    FileTorrentRef {
                        name: title.into(),
                        info_hash: identity(title)[..40].to_owned(),
                        file_index,
                        path_in_torrent: if links[..slot].contains(&id) {
                            format!("docs/{name}")
                        } else if id == 3 && name == "linux/ubuntu-24.04.3-desktop-amd64.iso" {
                            "release/desktop-amd64.iso".into()
                        } else {
                            name.into()
                        },
                        torrent_file_size: size,
                        state: state.into(),
                        meta_version: version.into(),
                        peer_count: peers,
                        uploaded: uploaded * MIB,
                        have_pieces: have,
                        total_pieces: total,
                    }
                })
                .collect();
            FileDetailSnapshot {
                file: ManagedFileSummary {
                    sha256: identity(name),
                    id: (i + 1) as i64,
                    paused: matches!(i, 4 | 13 | 21 | 30 | 37),
                    paths: locations.iter().map(|loc| loc.path.clone()).collect(),
                    torrents,
                    size,
                },
                locations,
            }
            .into()
        })
        .collect()
}
