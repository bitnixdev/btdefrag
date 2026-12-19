use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use bluth::Element;

use crate::web::AppState;

use super::dashboard::format_bytes;

// --- Page structure ---

#[derive(Element)]
#[element("main")]
#[attr(class = "max-w-6xl mx-auto px-6 py-8")]
struct TorrentDetailPage {
    #[element]
    back: BackLink,
    #[element]
    header: TorrentHeader,
    #[element]
    info: TorrentInfoGrid,
    #[element]
    trackers: TrackersCard,
    #[element]
    files_section: FilesSection,
    #[element]
    downloading_section: DownloadingFilesSection,
    #[element]
    inactive_section: InactiveFilesSection,
}

#[derive(Element)]
#[element("a")]
#[attr(class = "text-sm text-gray-400 hover:text-gray-200 mb-4 inline-block")]
struct BackLink {
    #[attr]
    href: &'static str,
    #[element]
    text: &'static str,
}

// --- Header ---

#[derive(Element)]
#[element("header")]
#[attr(class = "mb-6")]
struct TorrentHeader {
    #[element]
    name: TorrentName,
    #[element]
    hash: TorrentHash,
}

#[derive(Element)]
#[element("h1")]
#[attr(class = "text-2xl font-bold text-white")]
struct TorrentName {
    #[element]
    text: String,
}

#[derive(Element)]
#[element("p")]
#[attr(class = "mt-1 text-sm text-gray-500 font-mono")]
struct TorrentHash {
    #[element]
    text: String,
}

// --- Info grid (no Trackers here) ---

#[derive(Element)]
#[element("div")]
#[attr(class = "grid grid-cols-2 md:grid-cols-4 gap-4 mb-4")]
struct TorrentInfoGrid {
    #[element]
    cards: Vec<InfoCard>,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4")]
struct InfoCard {
    #[element]
    label: InfoLabel,
    #[element]
    value: InfoValue,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-xs text-gray-500 mb-1")]
struct InfoLabel {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-white font-medium")]
struct InfoValue {
    #[element]
    content: String,
}

// --- Full-width Trackers card ---

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4 mb-8")]
struct TrackersCard {
    #[element]
    label: InfoLabel,
    #[element]
    urls: Vec<TrackerUrlDiv>,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-sm text-gray-300 font-mono")]
struct TrackerUrlDiv {
    #[element]
    text: String,
}

// --- Files section (card-based, not table) ---

#[derive(Element)]
#[element("section")]
struct FilesSection {
    #[element]
    heading: SectionHeading,
    #[element]
    cards: Vec<FileCard>,
}

#[derive(Element)]
#[element("h2")]
#[attr(class = "text-lg font-semibold text-white mb-4")]
struct SectionHeading {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4 mb-3")]
struct FileCard {
    #[element]
    header: FileCardHeader,
    #[element]
    details: FileCardDetails,
    #[element]
    disk_paths: FileCardDiskPaths,
    #[element]
    actions: FileCardActions,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "flex gap-2 mt-3")]
struct FileCardActions {
    #[element]
    detach: FileDetachButton,
    #[element]
    unregister: FileUnregisterButton,
}

#[derive(Element)]
#[element("button")]
#[attr(class = "px-2 py-1 text-xs rounded bg-yellow-900/50 text-yellow-300 hover:bg-yellow-800/50")]
struct FileDetachButton {
    #[attr("data-on:click")]
    action: String,
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("button")]
#[attr(class = "px-2 py-1 text-xs rounded bg-red-900/50 text-red-300 hover:bg-red-800/50")]
struct FileUnregisterButton {
    #[attr("data-on:click")]
    action: String,
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "flex items-baseline justify-between mb-2")]
struct FileCardHeader {
    #[element]
    path: FileCardPath,
    #[element]
    index: FileCardIndex,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-white font-medium")]
struct FileCardPath {
    #[element]
    text: String,
}

#[derive(Element)]
#[element("span")]
#[attr(class = "text-xs text-gray-500 ml-2 shrink-0")]
struct FileCardIndex {
    #[element]
    text: String,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "flex gap-6 text-sm text-gray-400 mb-2")]
struct FileCardDetails {
    #[element]
    items: Vec<DetailItem>,
}

#[derive(Element)]
#[element("span")]
struct DetailItem {
    #[element]
    content: String,
}

#[derive(Element)]
#[element("span")]
#[attr(class = "text-gray-500")]
struct DetailLabel {
    #[element]
    text: &'static str,
}

// --- Disk paths ---

#[derive(Element)]
#[element("div")]
#[attr(class = "mt-2")]
struct FileCardDiskPaths {
    #[element]
    label: DiskPathLabel,
    #[element]
    paths: Vec<DiskPathDiv>,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-xs text-gray-500 mb-1")]
struct DiskPathLabel {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-sm text-gray-300 font-mono break-all")]
struct DiskPathDiv {
    #[element]
    text: String,
}

// --- Downloading files section ---

#[derive(Element)]
#[element("section")]
#[attr(class = "mt-8")]
struct DownloadingFilesSection {
    #[element]
    heading: SectionHeading,
    #[element]
    content: Vec<DownloadingFileCard>,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4 mb-3")]
struct DownloadingFileCard {
    #[element]
    header: FileCardHeader,
    #[element]
    details: FileCardDetails,
    #[element]
    progress: DownloadProgress,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "mt-2")]
struct DownloadProgress {
    #[element]
    bar: ProgressBar,
    #[element]
    label: ProgressLabel,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "w-full bg-gray-800 rounded-full h-2")]
struct ProgressBar {
    #[element]
    fill: ProgressFill,
}

#[derive(Element)]
#[element("div")]
struct ProgressFill {
    #[attr]
    class: String,
    #[attr]
    style: String,
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-xs text-gray-400 mt-1")]
struct ProgressLabel {
    #[element]
    text: String,
}

// --- Inactive files section ---

#[derive(Element)]
#[element("section")]
#[attr(class = "mt-8")]
struct InactiveFilesSection {
    #[element]
    heading: SectionHeading,
    #[element]
    content: Vec<InactiveFileCard>,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4 mb-3")]
struct InactiveFileCard {
    #[element]
    header: FileCardHeader,
    #[element]
    details: FileCardDetails,
    #[element]
    actions: InactiveFileActions,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "mt-2")]
struct InactiveFileActions {
    #[element]
    button: DownloadButton,
}

#[derive(Element)]
#[element("button")]
#[attr(class = "px-3 py-1.5 text-sm rounded bg-blue-900/50 text-blue-300 hover:bg-blue-800/50")]
struct DownloadButton {
    #[attr("data-on:click")]
    action: String,
    #[element]
    text: &'static str,
}

// --- Empty label ---

#[derive(Element)]
#[element("span")]
#[attr(class = "text-gray-500 italic")]
struct EmptyLabel {
    #[element]
    text: &'static str,
}

// --- State badge ---

#[derive(Element)]
#[element("span")]
struct StateBadge {
    #[attr]
    class: String,
    #[element]
    text: &'static str,
}

fn state_badge(state: &str) -> String {
    let (class, text) = match state {
        "seeding" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-green-900/50 text-green-400",
            "seeding",
        ),
        "registered" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-gray-800 text-gray-400",
            "registered",
        ),
        "verifying" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-yellow-900/50 text-yellow-400",
            "verifying",
        ),
        "stopped" => (
            "px-2 py-0.5 rounded text-xs font-medium bg-red-900/50 text-red-400",
            "stopped",
        ),
        _ => (
            "px-2 py-0.5 rounded text-xs font-medium bg-gray-800 text-gray-400",
            "unknown",
        ),
    };
    StateBadge {
        class: class.to_string(),
        text,
    }
    .to_string()
}

// --- Page handler ---

pub async fn torrent_detail(State(state): State<AppState>, Path(hash): Path<String>) -> Response {
    let info_hash_bytes = match hex::decode(&hash) {
        Ok(b) if b.len() == 20 => b,
        _ => return (StatusCode::BAD_REQUEST, "invalid info_hash").into_response(),
    };

    let db = &state.db;

    let torrent = match db.get_torrent_info(&info_hash_bytes).await {
        Ok(Some(t)) => t,
        Ok(None) => return (StatusCode::NOT_FOUND, "torrent not found").into_response(),
        Err(_) => return (StatusCode::INTERNAL_SERVER_ERROR, "database error").into_response(),
    };

    let (have, total) = db
        .count_have_pieces(&info_hash_bytes)
        .await
        .unwrap_or((0, 0));
    let contributing = db
        .get_torrent_contributing_files(&info_hash_bytes)
        .await
        .unwrap_or_default();

    // Get file sizes to compute offsets for piece range calculation
    let file_sizes = db
        .get_torrent_file_sizes(&info_hash_bytes)
        .await
        .unwrap_or_default();
    let piece_length = torrent.piece_length;
    let has_v2 = torrent.meta_version.has_v2();
    let mut file_offsets: Vec<(i32, i64)> = Vec::new();
    let mut offset = 0i64;
    for (idx, size) in &file_sizes {
        file_offsets.push((*idx, offset));
        offset += size;
        // V2: pad each non-empty file to piece-aligned boundary
        if has_v2 && *size > 0 && piece_length > 0 {
            offset = ((offset + piece_length - 1) / piece_length) * piece_length;
        }
    }

    let flat_tracker_urls: Vec<String> = torrent
        .tracker_url_tiers
        .iter()
        .flatten()
        .cloned()
        .collect();
    let tracker_urls: Vec<TrackerUrlDiv> = if flat_tracker_urls.is_empty() {
        vec![TrackerUrlDiv {
            text: EmptyLabel { text: "none" }.to_string(),
        }]
    } else {
        flat_tracker_urls
            .iter()
            .map(|u| TrackerUrlDiv { text: u.clone() })
            .collect()
    };

    let mut file_cards: Vec<FileCard> = Vec::new();
    for cf in &contributing {
        // Find offset for this file
        let file_offset = file_offsets
            .iter()
            .find(|(idx, _)| *idx == cf.file_index)
            .map(|(_, o)| *o)
            .unwrap_or(0);

        let first_piece = (file_offset / piece_length) as u32;
        let last_piece = if cf.size > 0 {
            ((file_offset + cf.size - 1) / piece_length) as u32
        } else {
            first_piece
        };

        let (file_have, file_total) = db
            .count_have_pieces_range(&info_hash_bytes, first_piece, last_piece)
            .await
            .unwrap_or((0, 0));

        let detail_label =
            |label: &'static str| -> String { DetailLabel { text: label }.to_string() };

        let details = FileCardDetails {
            items: vec![
                DetailItem {
                    content: format!("{} {}", detail_label("Size"), format_bytes(cf.size)),
                },
                DetailItem {
                    content: format!("{} {}/{}", detail_label("Pieces"), file_have, file_total),
                },
                DetailItem {
                    content: format!(
                        "{} {}",
                        detail_label("Piece Size"),
                        format_bytes(piece_length)
                    ),
                },
            ],
        };

        let disk_paths: Vec<DiskPathDiv> = if cf.disk_paths.is_empty() {
            vec![DiskPathDiv {
                text: EmptyLabel {
                    text: "no disk path",
                }
                .to_string(),
            }]
        } else {
            cf.disk_paths
                .iter()
                .map(|p| DiskPathDiv { text: p.clone() })
                .collect()
        };

        file_cards.push(FileCard {
            header: FileCardHeader {
                path: FileCardPath {
                    text: cf.path_in_torrent.clone(),
                },
                index: FileCardIndex {
                    text: format!("#{}", cf.file_index),
                },
            },
            details,
            disk_paths: FileCardDiskPaths {
                label: DiskPathLabel { text: "Disk path" },
                paths: disk_paths,
            },
            actions: FileCardActions {
                detach: FileDetachButton {
                    action: format!(
                        "@post('/api/torrents/{}/files/{}/detach')",
                        hash, cf.file_id
                    ),
                    text: "Detach",
                },
                unregister: FileUnregisterButton {
                    action: format!("@delete('/api/files/{}')", cf.file_id),
                    text: "Unregister",
                },
            },
        });
    }

    let page = TorrentDetailPage {
        back: BackLink {
            href: "/",
            text: "\u{2190} Dashboard",
        },
        header: TorrentHeader {
            name: TorrentName {
                text: torrent.name.clone(),
            },
            hash: TorrentHash { text: hash.clone() },
        },
        info: TorrentInfoGrid {
            cards: vec![
                InfoCard {
                    label: InfoLabel { text: "State" },
                    value: InfoValue {
                        content: state_badge(torrent.state.as_str()),
                    },
                },
                InfoCard {
                    label: InfoLabel { text: "Pieces" },
                    value: InfoValue {
                        content: format!("{}/{}", have, total),
                    },
                },
                InfoCard {
                    label: InfoLabel { text: "Uploaded" },
                    value: InfoValue {
                        content: format_bytes(torrent.uploaded),
                    },
                },
                InfoCard {
                    label: InfoLabel { text: "Peers" },
                    value: InfoValue {
                        content: torrent.peer_count.to_string(),
                    },
                },
                InfoCard {
                    label: InfoLabel { text: "Piece Size" },
                    value: InfoValue {
                        content: format_bytes(piece_length),
                    },
                },
                InfoCard {
                    label: InfoLabel { text: "Total Size" },
                    value: InfoValue {
                        content: format_bytes(torrent.total_size),
                    },
                },
                InfoCard {
                    label: InfoLabel {
                        text: "Tracked Files",
                    },
                    value: InfoValue {
                        content: contributing.len().to_string(),
                    },
                },
            ],
        },
        trackers: TrackersCard {
            label: InfoLabel { text: "Trackers" },
            urls: tracker_urls,
        },
        files_section: FilesSection {
            heading: SectionHeading {
                text: "Tracked Files",
            },
            cards: file_cards,
        },
        downloading_section: {
            let downloading_files = db
                .get_torrent_downloading_files(&info_hash_bytes)
                .await
                .unwrap_or_default();

            let detail_label =
                |label: &'static str| -> String { DetailLabel { text: label }.to_string() };

            let downloading_cards: Vec<DownloadingFileCard> = downloading_files
                .iter()
                .map(|f| {
                    let pct = if f.total_size > 0 {
                        (f.bytes_verified as f64 / f.total_size as f64 * 100.0).min(100.0)
                    } else {
                        0.0
                    };

                    DownloadingFileCard {
                        header: FileCardHeader {
                            path: FileCardPath {
                                text: f.path_in_torrent.clone(),
                            },
                            index: FileCardIndex {
                                text: format!("#{}", f.file_index),
                            },
                        },
                        details: FileCardDetails {
                            items: vec![
                                DetailItem {
                                    content: format!(
                                        "{} {}",
                                        detail_label("Size"),
                                        format_bytes(f.size)
                                    ),
                                },
                                DetailItem {
                                    content: format!(
                                        "{} {}",
                                        detail_label("Downloaded"),
                                        format_bytes(f.bytes_downloaded)
                                    ),
                                },
                                DetailItem {
                                    content: format!(
                                        "{} {}",
                                        detail_label("Verified"),
                                        format_bytes(f.bytes_verified)
                                    ),
                                },
                                DetailItem {
                                    content: format!(
                                        "{} {}",
                                        detail_label("Peers"),
                                        torrent.peer_count
                                    ),
                                },
                            ],
                        },
                        progress: DownloadProgress {
                            bar: ProgressBar {
                                fill: ProgressFill {
                                    class: "bg-blue-500 h-2 rounded-full".to_string(),
                                    style: format!("width: {:.1}%", pct),
                                    text: "",
                                },
                            },
                            label: ProgressLabel {
                                text: format!(
                                    "{:.1}% — {} / {}",
                                    pct,
                                    format_bytes(f.bytes_verified),
                                    format_bytes(f.total_size)
                                ),
                            },
                        },
                    }
                })
                .collect();

            DownloadingFilesSection {
                heading: SectionHeading {
                    text: "Downloading",
                },
                content: downloading_cards,
            }
        },
        inactive_section: {
            let inactive_files = db
                .get_torrent_inactive_files(&info_hash_bytes)
                .await
                .unwrap_or_default();

            let detail_label =
                |label: &'static str| -> String { DetailLabel { text: label }.to_string() };

            let inactive_cards: Vec<InactiveFileCard> = inactive_files
                .iter()
                .map(|f| InactiveFileCard {
                    header: FileCardHeader {
                        path: FileCardPath {
                            text: f.path_in_torrent.clone(),
                        },
                        index: FileCardIndex {
                            text: format!("#{}", f.file_index),
                        },
                    },
                    details: FileCardDetails {
                        items: vec![DetailItem {
                            content: format!("{} {}", detail_label("Size"), format_bytes(f.size)),
                        }],
                    },
                    actions: InactiveFileActions {
                        button: DownloadButton {
                            action: format!(
                                "@post('/api/torrents/{}/files/{}/download')",
                                hash, f.file_index
                            ),
                            text: "Download",
                        },
                    },
                })
                .collect();

            if inactive_cards.is_empty() {
                InactiveFilesSection {
                    heading: SectionHeading {
                        text: "Available Files",
                    },
                    content: vec![],
                }
            } else {
                InactiveFilesSection {
                    heading: SectionHeading {
                        text: "Available Files",
                    },
                    content: inactive_cards,
                }
            }
        },
    };

    crate::web::layout::page(page)
}
