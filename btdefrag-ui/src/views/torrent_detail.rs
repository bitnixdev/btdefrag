use super::*;
use crate::domain::{
    ActionKind, ContributingFileItem, DownloadingFileItem, FileHash, FileIndex, InactiveFileItem,
    TorrentDetailViewData, TorrentStatus,
};
use crate::state::Matches;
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

pub(super) fn input(state: &UiState, kit: &Kit) -> El {
    let edit = &state.manifest().query;
    let mut input = search_field(edit, kit)
        .label("Filter torrent files")
        .placeholder("Filter files by path or SHA-256")
        .on_edit(UiState::manifest_edit)
        .on_change(UiState::filter_manifest);
    if !edit.text.is_empty() {
        input = input
            .clear_button()
            .clear_button_label("Clear torrent filter")
            .on_action(|s: &mut UiState, tx: &mut Tx| {
                *s.manifest_edit() = Default::default();
                s.filter_manifest(tx);
            });
    }
    input.build(kit).key("torrent-filter")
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
        let matches = state.manifest();
        let tracked_count = matches.tracked.len(data.tracked_files.len());
        let downloading_count = matches.downloading.len(data.downloading_files.len());
        let available_count = matches.available.len(data.inactive_files.len());
        let filtering = !matches.query.text.trim().is_empty();
        if tracked_count > 0 || !filtering {
            main = main.child(list_heading("Tracked files", tracked_count));
            if tracked_count == 0 {
                main = main.child(empty("No tracked files"));
            } else {
                main = main.child(file_rows(
                    data,
                    &matches.tracked,
                    "tracked-file",
                    100.,
                    |t| &t.tracked_files,
                    |f| f.file_index,
                    tracked,
                ));
            }
        }
        if downloading_count > 0 {
            let kit = kit.clone();
            main = main
                .child(list_heading("Downloading", downloading_count))
                .child(file_rows(
                    data,
                    &matches.downloading,
                    "downloading-file",
                    96.,
                    |t| &t.downloading_files,
                    |f| f.file_index,
                    move |state, _, f| downloading(&kit, state, f),
                ));
        }
        if available_count > 0 {
            main = main
                .child(list_heading("Available files", available_count))
                .child(file_rows(
                    data,
                    &matches.available,
                    "inactive-file",
                    48.,
                    |t| &t.inactive_files,
                    |f| f.file_index,
                    move |s, t, f| available(s, t, f, width < 500.),
                ));
        }
        if filtering && tracked_count + downloading_count + available_count == 0 {
            main = main.child(
                empty("No matching files")
                    .key("no-matching-files")
                    .role("status"),
            );
        }
    }
    columns(
        width,
        main.key("torrent-detail-view"),
        inspector(kit, data, width),
    )
}

// The row key and its actions refer to the same snapshot and original file index.
// Rune measures wrapped names and multiple paths as they enter the viewport.
fn file_rows<T: 'static>(
    data: &Arc<TorrentDetailViewData>,
    matches: &Matches,
    section: &'static str,
    height: f32,
    files: fn(&TorrentDetailViewData) -> &[T],
    index: fn(&T) -> FileIndex,
    render: impl Fn(&UiState, &TorrentDetailViewData, &T) -> El + 'static,
) -> El {
    let keys = Arc::clone(data);
    let rows = Arc::clone(data);
    let len = matches.len(files(data).len());
    let key_positions = matches.clone();
    let row_positions = matches.clone();
    col()
        .w_full()
        .key(section)
        .growth(GrowthSpec::default())
        .virtual_rows(
            len,
            height,
            move |_: &UiState, i| {
                format!(
                    "{section}-{}",
                    index(&files(&keys)[key_positions.position(i)])
                )
                .into()
            },
            move |state, i| render(state, &rows, &files(&rows)[row_positions.position(i)]),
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
    let mut summary = line().gap(if width < 440. { 7. } else { 10. });
    if data.status == TorrentStatus::Registered && data.has_active_downloads() {
        summary = summary.child(download_status(DownloadStatus::Downloading));
    } else {
        summary = summary.child(status(data.status.label(), p.swarm(data.status)));
    }
    if data.meta_version.is_known() {
        summary = summary.child(label(data.meta_version.label(), STRONG, p.dim));
    }
    summary = summary
        .child(label(data.total_size.to_string(), BODY, p.ink))
        .child(label(count(data.peer_count, "peer"), BODY, p.ink))
        .child(label(format!("{} uploaded", data.uploaded), BODY, p.ink));
    let title = label(
        &data.name,
        if width < 450. { TITLE } else { HEADING },
        p.ink,
    )
    .w_full()
    .wrap_anywhere();
    let mut block = item()
        .key("torrent-header")
        .px(if width < 435. { 10. } else { 16. })
        .py(13.)
        .gap(9.);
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
        let mut filter = button_with_ink("Has pieces", p.good, p);
        if width >= 350. {
            filter = filter.child(icon(&NEXT, 14.).color(p.good));
        }
        summary = summary.child(
            filter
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

fn inspector(kit: &Kit, data: &TorrentDetailViewData, width: f32) -> El {
    let p = Palette::browse();
    let mut heading = row()
        .w_full()
        .px(14.)
        .h(36.)
        .items_center()
        .gap(8.)
        .fill(p.chrome)
        .key("torrent-info")
        .child(label("TORRENT DETAILS", SMALL, p.dim).role("heading"));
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
            item()
                .fill(p.chrome)
                .pt(0.)
                .child(line().child(label("Info hash", STRONG, p.ink)).child(
                    actions::copy(kit, "info hash", data.info_hash.full(), p).key("copy-info-hash"),
                ))
                .child(
                    label(data.info_hash.full(), NUM, p.dim)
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
                        .child(fact("Piece size", data.piece_length)),
                )
                .child(line().child(fact("Pieces", data.pieces)).child(piece_meter(
                    data.pieces,
                    84.,
                    p,
                ))),
        )
        .child(list_heading("Trackers", data.trackers.len()));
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
    let mut stats = row().items_center().gap(8.).flex_wrap();
    if file.paused {
        stats = stats.child(status("Paused", p.idle));
    } else if file.pieces.is_complete() {
        stats = stats.child(status("Complete", p.good));
    } else if file.pieces.has_any() {
        stats = stats.child(status("Partial", p.warn));
    } else if file.pieces.is_partial() {
        stats = stats.child(status("No pieces", p.dim));
    }
    let mut entry =
        item()
            .py(8.)
            .gap(6.)
            .child(
                file_header(&file.path_in_torrent, file.sha256.as_ref(), file.file_index)
                    .child(label(file.size.to_string(), NUM, p.dim)),
            )
            .child(
                line()
                    .justify_between()
                    .child(stats.child(piece_meter(file.pieces, 64., p)).child(label(
                        format!("{} pieces", file.pieces),
                        NUM,
                        p.dim,
                    )))
                    .child(actions::file_actions(
                        state,
                        file.file_id,
                        file.paused,
                        Some(&torrent.info_hash),
                    )),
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
    entry
}

fn downloading(kit: &Kit, state: &UiState, file: &DownloadingFileItem) -> El {
    let p = Palette::browse();
    let summary = file.progress.summary();
    item()
        .py(8.)
        .child(
            file_header(&file.path_in_torrent, None, file.file_index).child(label(
                file.size.to_string(),
                NUM,
                p.dim,
            )),
        )
        .child(
            line()
                .justify_between()
                .child(
                    row()
                        .items_center()
                        .flex_wrap()
                        .gap(9.)
                        .child(download_status(file.status))
                        .child(label(&summary, NUM, p.dim).wrap())
                        .child(label(count(file.peers_connected, "peer"), CAPTION, p.dim)),
                )
                .child(actions::cancel_download(
                    state,
                    file.download_id,
                    file.status.is_active(),
                    "torrent-download",
                )),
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
                .child(fact("Downloaded", file.bytes_downloaded))
                .child(fact("Verified", file.bytes_verified)),
        )
}

fn available(
    state: &UiState,
    torrent: &TorrentDetailViewData,
    file: &InactiveFileItem,
    compact: bool,
) -> El {
    let p = Palette::browse();
    let download = ActionKind::DownloadFile {
        hash: torrent.info_hash.clone(),
        file_index: file.file_index,
    };
    let title = file_header(&file.path_in_torrent, None, file.file_index);
    let size = label(file.size.to_string(), NUM, p.dim);
    let start = actions::mutation(state, download, "Download", "Starting…", p.accent, true)
        .key(format!("download-file-{}", file.file_index));
    let entry = item().py(8.);
    if compact {
        entry
            .child(title)
            .child(line().pl(24.).justify_between().child(size).child(start))
    } else {
        entry.child(title.child(size).child(start))
    }
}
