use axum::extract::State;
use axum::response::Response;
use bluth::Element;

use crate::web::AppState;

// --- Top-level dashboard ---

#[derive(Element)]
#[element("main")]
#[attr(class = "max-w-6xl mx-auto px-6 py-8")]
struct Dashboard {
    #[element]
    header: DashboardHeader,
    #[element]
    stats: StatsRow,
    #[element]
    torrents: TorrentsSection,
    #[element]
    files: FilesSection,
}

// --- Header ---

#[derive(Element)]
#[element("header")]
#[attr(class = "mb-8")]
struct DashboardHeader {
    #[element]
    title: DashboardTitle,
    #[element]
    subtitle: DashboardSubtitle,
}

#[derive(Element)]
#[element("h1")]
#[attr(class = "text-3xl font-bold text-white")]
struct DashboardTitle {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("p")]
#[attr(class = "mt-1 text-sm text-gray-500")]
struct DashboardSubtitle {
    #[element]
    text: &'static str,
}

// --- Stats row ---

#[derive(Element)]
#[element("div")]
#[attr(id = "stats")]
#[attr(class = "grid grid-cols-3 gap-4 mb-8")]
#[attr("data-on-load" = "@get('/api/stats')")]
struct StatsRow {
    #[element]
    files: StatCard,
    #[element]
    torrents: StatCard,
    #[element]
    seeding: StatCard,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg p-4")]
struct StatCard {
    #[element]
    value: StatValue,
    #[element]
    label: StatLabel,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-2xl font-bold text-white")]
struct StatValue {
    #[element]
    text: String,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "text-sm text-gray-400")]
struct StatLabel {
    #[element]
    text: &'static str,
}

// --- Torrents section ---

#[derive(Element)]
#[element("section")]
#[attr(class = "mb-8")]
struct TorrentsSection {
    #[element]
    heading: SectionHeading,
    #[element]
    table: TorrentsTable,
}

#[derive(Element)]
#[element("h2")]
#[attr(class = "text-xl font-semibold text-white mb-4")]
struct SectionHeading {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg overflow-hidden")]
#[attr("data-on-load" = "@get('/api/torrents')")]
struct TorrentsTable {
    #[element]
    table: TorrentsTableInner,
}

#[derive(Element)]
#[element("table")]
#[attr(class = "w-full text-sm")]
struct TorrentsTableInner {
    #[element]
    head: TorrentsTableHead,
    #[element]
    body: TorrentsTableBody,
}

#[derive(Element)]
#[element("thead")]
struct TorrentsTableHead {
    #[element]
    row: TorrentsHeaderRow,
}

#[derive(Element)]
#[element("tr")]
#[attr(class = "border-b border-gray-800 text-gray-400 text-left")]
struct TorrentsHeaderRow {
    #[element]
    cells: Vec<ThCell>,
}

#[derive(Element)]
#[element("th")]
#[attr(class = "px-4 py-3 font-medium")]
struct ThCell {
    #[element]
    text: &'static str,
}

#[derive(Element)]
#[element("tbody")]
#[attr(id = "torrents-body")]
struct TorrentsTableBody {
    #[element]
    rows: Vec<TorrentRowEl>,
}

#[derive(Element)]
#[element("tr")]
#[attr(class = "border-b border-gray-800/50 hover:bg-gray-800/30")]
struct TorrentRowEl {
    #[element]
    cells: Vec<TdCell>,
}

#[derive(Element)]
#[element("td")]
#[attr(class = "px-4 py-3")]
struct TdCell {
    #[element]
    content: String,
}

// --- Files section ---

#[derive(Element)]
#[element("section")]
#[attr(class = "mb-8")]
struct FilesSection {
    #[element]
    heading: SectionHeading,
    #[element]
    table: FilesTable,
}

#[derive(Element)]
#[element("div")]
#[attr(class = "bg-gray-900 rounded-lg overflow-hidden")]
#[attr("data-on-load" = "@get('/api/files')")]
struct FilesTable {
    #[element]
    table: FilesTableInner,
}

#[derive(Element)]
#[element("table")]
#[attr(class = "w-full text-sm")]
struct FilesTableInner {
    #[element]
    head: FilesTableHead,
    #[element]
    body: FilesTableBody,
}

#[derive(Element)]
#[element("thead")]
struct FilesTableHead {
    #[element]
    row: FilesHeaderRow,
}

#[derive(Element)]
#[element("tr")]
#[attr(class = "border-b border-gray-800 text-gray-400 text-left")]
struct FilesHeaderRow {
    #[element]
    cells: Vec<ThCell>,
}

#[derive(Element)]
#[element("tbody")]
#[attr(id = "files-body")]
struct FilesTableBody {
    #[element]
    rows: Vec<FileRowEl>,
}

#[derive(Element)]
#[element("tr")]
#[attr(class = "border-b border-gray-800/50 hover:bg-gray-800/30")]
struct FileRowEl {
    #[element]
    cells: Vec<TdCell>,
}

// --- State badge helper ---

pub(crate) fn state_badge(state: &str) -> String {
    let (bg, text) = match state {
        "seeding" => ("bg-green-900/50 text-green-400", "seeding"),
        "registered" => ("bg-gray-800 text-gray-400", "registered"),
        "verifying" => ("bg-yellow-900/50 text-yellow-400", "verifying"),
        "stopped" => ("bg-red-900/50 text-red-400", "stopped"),
        _ => ("bg-gray-800 text-gray-400", state),
    };
    format!(
        "<span class=\"px-2 py-0.5 rounded text-xs font-medium {}\">{}</span>",
        bg, text
    )
}

pub(crate) fn format_bytes(bytes: i64) -> String {
    const KIB: i64 = 1024;
    const MIB: i64 = 1024 * KIB;
    const GIB: i64 = 1024 * MIB;
    const TIB: i64 = 1024 * GIB;

    if bytes >= TIB {
        format!("{:.1} TiB", bytes as f64 / TIB as f64)
    } else if bytes >= GIB {
        format!("{:.1} GiB", bytes as f64 / GIB as f64)
    } else if bytes >= MIB {
        format!("{:.1} MiB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.1} KiB", bytes as f64 / KIB as f64)
    } else {
        format!("{} B", bytes)
    }
}

// --- Page handler ---

pub async fn dashboard(State(state): State<AppState>) -> Response {
    let db = &state.db;

    let file_count = db.count_managed_files().await.unwrap_or(0);
    let torrent_count = db.count_tracked_torrents().await.unwrap_or(0);
    let seeding_count = db.get_seeding_torrents().await.map(|t| t.len()).unwrap_or(0);

    let page = Dashboard {
        header: DashboardHeader {
            title: DashboardTitle { text: "btdefrag" },
            subtitle: DashboardSubtitle {
                text: "BitTorrent deduplication daemon",
            },
        },
        stats: StatsRow {
            files: StatCard {
                value: StatValue {
                    text: file_count.to_string(),
                },
                label: StatLabel { text: "managed files" },
            },
            torrents: StatCard {
                value: StatValue {
                    text: torrent_count.to_string(),
                },
                label: StatLabel {
                    text: "tracked torrents",
                },
            },
            seeding: StatCard {
                value: StatValue {
                    text: seeding_count.to_string(),
                },
                label: StatLabel { text: "seeding" },
            },
        },
        torrents: TorrentsSection {
            heading: SectionHeading { text: "Torrents" },
            table: TorrentsTable {
                table: TorrentsTableInner {
                    head: TorrentsTableHead {
                        row: TorrentsHeaderRow {
                            cells: vec![
                                ThCell { text: "Name" },
                                ThCell { text: "State" },
                                ThCell { text: "Pieces" },
                                ThCell { text: "Uploaded" },
                                ThCell { text: "Peers" },
                            ],
                        },
                    },
                    body: TorrentsTableBody { rows: vec![] },
                },
            },
        },
        files: FilesSection {
            heading: SectionHeading {
                text: "Managed Files",
            },
            table: FilesTable {
                table: FilesTableInner {
                    head: FilesTableHead {
                        row: FilesHeaderRow {
                            cells: vec![
                                ThCell { text: "ID" },
                                ThCell { text: "Size" },
                                ThCell { text: "Paths" },
                                ThCell { text: "Torrents" },
                            ],
                        },
                    },
                    body: FilesTableBody { rows: vec![] },
                },
            },
        },
    };

    crate::web::layout::page(page)
}
