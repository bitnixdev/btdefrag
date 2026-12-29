use super::*;
use crate::domain::{
    ActionKind, ContributingFileItem, DownloadingFileItem, FileHash, FileIndex, InactiveFileItem,
    TorrentDetailViewData, TorrentStatus,
};
use rune::GrowthSpec;
use std::sync::Arc;

#[derive(Default)]
pub struct TorrentDetailView;

impl TorrentDetailView {
    pub fn new() -> Self {
        Self
    }
}

impl View for TorrentDetailView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        match state.torrent() {
            LoadState::Idle | LoadState::Loading => {
                loading(kit, "Loading torrent…").key("torrent-loading")
            }
            LoadState::Unavailable(msg) => {
                error("Daemon unavailable", msg).key("torrent-unavailable")
            }
            LoadState::NotFound(msg) => error("Torrent not found", msg).key("torrent-not-found"),
            LoadState::Error(msg) => error("Failed to load torrent", msg).key("torrent-error"),
            LoadState::Ready(data) => detail(kit, state, data, width(cx)),
        }
    }
}

fn detail(kit: &Kit, state: &UiState, data: &Arc<TorrentDetailViewData>, width: f32) -> El {
    let p = Palette::browse();
    let mut main = col().w_full().child(header(state, data, width));
    if data.is_resolving_magnet() {
        let title = if data.status == TorrentStatus::AwaitingRegistration {
            "Metadata verified"
        } else {
            "Fetching magnet metadata"
        };
        main = main.child(
            notice(
                title,
                data.status_detail
                    .as_deref()
                    .unwrap_or("Searching DHT & trackers for metadata peers…"),
                p.accent,
            )
            .key("magnet-resolving-callout")
            .role("status"),
        );
    } else if data.status == TorrentStatus::Failed {
        main = main.child(
            notice(
                "Magnet resolution failed",
                data.status_detail
                    .as_deref()
                    .unwrap_or("Magnet metadata resolution failed"),
                p.bad,
            )
            .key("magnet-failed-callout")
            .role("alert"),
        );
    } else {
        main = main.child(band(format!(
            "Tracked Files ({})",
            data.tracked_files.len()
        )));
        if data.tracked_files.is_empty() {
            main = main.child(empty("No tracked files"));
        } else {
            main = main.child(file_rows(
                data,
                "tracked-file",
                116.,
                |t| &t.tracked_files,
                |f| f.file_index,
                tracked,
            ));
        }
        if !data.downloading_files.is_empty() {
            let kit = kit.clone();
            main = main
                .child(band(format!(
                    "Downloading ({})",
                    data.downloading_files.len()
                )))
                .child(file_rows(
                    data,
                    "downloading-file",
                    110.,
                    |t| &t.downloading_files,
                    |f| f.file_index,
                    move |state, _, f| downloading(&kit, state, f),
                ));
        }
        if !data.inactive_files.is_empty() {
            main = main
                .child(band(format!(
                    "Available Files ({})",
                    data.inactive_files.len()
                )))
                .child(file_rows(
                    data,
                    "inactive-file",
                    74.,
                    |t| &t.inactive_files,
                    |f| f.file_index,
                    available,
                ));
        }
    }
    columns(
        width,
        main.key("torrent-detail-view"),
        inspector(data, width),
    )
}

// The row key and its actions refer to the same snapshot and original file index.
// Rune measures wrapped names and multiple paths as they enter the viewport.
fn file_rows<T: 'static>(
    data: &Arc<TorrentDetailViewData>,
    section: &'static str,
    height: f32,
    files: fn(&TorrentDetailViewData) -> &[T],
    index: fn(&T) -> FileIndex,
    render: impl Fn(&UiState, &TorrentDetailViewData, &T) -> El + 'static,
) -> El {
    let keys = Arc::clone(data);
    let rows = Arc::clone(data);
    col()
        .w_full()
        .key(section)
        .growth(GrowthSpec::default())
        .virtual_rows(
            files(data).len(),
            height,
            move |_: &UiState, i| format!("{section}-{}", index(&files(&keys)[i])).into(),
            move |state, i| render(state, &rows, &files(&rows)[i]),
        )
}

fn jump(title: &str, key: &'static str, target: &'static str, focus: &'static str) -> El {
    button(title, Palette::browse())
        .key(key)
        .on_press(move |_: &mut UiState, tx: &mut Tx| {
            tx.scroll_key_to(target, 0.);
            tx.focus(focus, tx.focus_visible());
        })
}

fn header(state: &UiState, data: &TorrentDetailViewData, width: f32) -> El {
    let p = Palette::browse();
    let hash = &data.info_hash;
    let mut summary = line();
    if data.status == TorrentStatus::Registered && data.has_active_downloads() {
        summary = summary.child(download_status(DownloadStatus::Downloading));
    } else {
        summary = summary.child(status(data.status.label(), p.swarm(data.status)));
    }
    if data.meta_version.is_known() {
        summary = summary.child(label(data.meta_version.label(), STRONG, p.dim));
    }
    summary = summary
        .child(fact("Total Size", data.total_size))
        .child(fact("Peers", data.peer_count))
        .child(fact("Uploaded", data.uploaded));
    let title = label(
        &data.name,
        if width < 450. { TITLE } else { HEADING },
        p.ink,
    )
    .w_full()
    .wrap_anywhere();
    let mut block = item().key("torrent-header").py(14.).gap(10.);
    let transfer = if data.can_cancel_magnet() {
        Some(actions::cancel_magnet(
            state,
            hash,
            data.status == TorrentStatus::Failed,
        ))
    } else if data.can_stop() {
        Some(
            actions::mutation(
                state,
                ActionKind::StopTorrent(hash.clone()),
                "Stop seeding",
                "Stopping…",
                p.warn,
                true,
            )
            .key(format!("stop-torrent-{}", hash.full())),
        )
    } else if data.can_start() {
        Some(
            actions::mutation(
                state,
                ActionKind::StartTorrent(hash.clone()),
                "Start seeding",
                "Starting…",
                p.good,
                true,
            )
            .key(format!("start-torrent-{}", hash.full())),
        )
    } else {
        None
    };
    if width < 540. {
        block = block.child(title).child(summary);
        summary = line().gap(6.);
        if let Some(control) = transfer {
            summary = summary.child(control);
        }
    } else if let Some(control) = transfer {
        block = block.child(
            row()
                .w_full()
                .gap(12.)
                .items_center()
                .child(flex().child(title))
                .child(control),
        );
    } else {
        block = block.child(title);
    }
    if !data.can_cancel_magnet() {
        let route = state.verified_files_route(hash);
        summary = summary.child(
            button("Has pieces", p)
                .key("torrent-has-pieces")
                .help("Browse files with at least one verified piece in this torrent")
                .href(route.canonical_path())
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.navigate(route.clone(), true, tx);
                }),
        );
    }
    if width < TWO_PANES {
        summary = summary.child(jump(
            "Info & trackers",
            "torrent-info-jump",
            "torrent-info",
            "torrent-back-to-files",
        ));
    }
    block.child(summary)
}

fn inspector(data: &TorrentDetailViewData, width: f32) -> El {
    let p = Palette::browse();
    let mut heading = band("Torrent details").key("torrent-info");
    if width < TWO_PANES {
        heading = heading.child(el().grow(1.)).child(jump(
            "Back to top",
            "torrent-back-to-files",
            "torrent-header",
            "torrent-info-jump",
        ));
    }
    let mut panel = col()
        .w_full()
        .child(heading)
        .child(
            item().child(label("INFO HASH", SMALL, p.dim)).child(
                label(data.info_hash.full(), NUM, p.ink)
                    .w_full()
                    .wrap_anywhere()
                    .selectable(true),
            ),
        )
        .child(
            item()
                .child(
                    line()
                        .child(fact("State", data.status.label()))
                        .child(fact("Piece Size", data.piece_length)),
                )
                .child(line().child(fact("Pieces", data.pieces)).child(piece_meter(
                    data.pieces,
                    84.,
                    p,
                ))),
        )
        .child(band(format!("Trackers ({})", data.trackers.len())));
    if data.trackers.is_empty() {
        panel = panel.child(empty("No trackers"));
    }
    panel.children(
        data.trackers
            .iter()
            .map(|url| item().py(8.).child(settings::endpoint(url))),
    )
}

fn file_header(path: &str, hash: Option<&FileHash>, index: FileIndex) -> El {
    let p = Palette::browse();
    row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(icon(&FILE, 16.).color(p.dim))
        .child(flex().child(files::file_link(path, hash)))
        .child(label(format!("#{index}"), NUM, p.dim))
}

fn tracked(state: &UiState, torrent: &TorrentDetailViewData, file: &ContributingFileItem) -> El {
    let p = Palette::browse();
    let mut stats = line();
    if file.paused {
        stats = stats.child(status("Paused", p.idle));
    } else if file.pieces.is_partial() {
        stats = stats.child(status("Partial", p.warn));
    } else if file.pieces.is_complete() {
        stats = stats.child(status("Complete", p.good));
    }
    let mut entry = item()
        .child(file_header(
            &file.path_in_torrent,
            file.sha256.as_ref(),
            file.file_index,
        ))
        .child(
            stats
                .child(fact("Size", file.size))
                .child(fact("Pieces", file.pieces))
                .child(piece_meter(file.pieces, 64., p)),
        );
    if file.disk_paths.is_empty() {
        entry = entry.child(label("No disk path", BODY, p.dim));
    }
    for path in &file.disk_paths {
        entry = entry.child(
            row()
                .w_full()
                .gap(8.)
                .child(icon(&DRIVE, 15.).color(p.dim))
                .child(
                    flex().child(
                        label(path, NUM, p.dim)
                            .w_full()
                            .wrap_anywhere()
                            .selectable(true),
                    ),
                ),
        );
    }
    entry.child(actions::file_actions(
        state,
        file.file_id,
        file.paused,
        Some(&torrent.info_hash),
    ))
}

fn downloading(kit: &Kit, state: &UiState, file: &DownloadingFileItem) -> El {
    let p = Palette::browse();
    let summary = file.progress.summary();
    item()
        .child(file_header(&file.path_in_torrent, None, file.file_index))
        .child(
            line()
                .child(download_status(file.status))
                .child(fact("Size", file.size))
                .child(fact("Downloaded", file.bytes_downloaded))
                .child(fact("Verified", file.bytes_verified))
                .child(fact("Peers", file.peers_connected)),
        )
        .child(
            progress(
                kit,
                file.progress.fraction(),
                &summary,
                format!("Download progress for {}", file.path_in_torrent),
            )
            .key(format!("download-progress-{}", file.file_index)),
        )
        .child(
            line()
                .justify_between()
                .child(label(summary, NUM, p.dim).wrap())
                .child(actions::cancel_download(
                    state,
                    file.download_id,
                    file.status.is_active(),
                    "torrent-download",
                )),
        )
}

fn available(state: &UiState, torrent: &TorrentDetailViewData, file: &InactiveFileItem) -> El {
    let download = ActionKind::DownloadFile {
        hash: torrent.info_hash.clone(),
        file_index: file.file_index,
    };
    item()
        .child(file_header(&file.path_in_torrent, None, file.file_index))
        .child(
            line()
                .justify_between()
                .child(fact("Size", file.size))
                .child(
                    actions::mutation(
                        state,
                        download,
                        "Download",
                        "Starting…",
                        Palette::browse().accent,
                        true,
                    )
                    .key(format!("download-file-{}", file.file_index)),
                ),
        )
}
