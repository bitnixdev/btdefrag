use rune::{Cx, El, GridTrack, col, el, row, text};
use rune_kit_core::{
    Badge, BadgeVariant, Button, ButtonSkin, ButtonVariant, CalloutVariant, ControlSize, Kit,
    Progress,
};

use crate::domain::{
    ActionKind, ContributingFileItem, DownloadingFileItem, InactiveFileItem, TorrentDetailViewData,
    TorrentStatus,
};
use crate::state::{LoadState, UiState};
use crate::views::{
    ACCENT_BLUE, BG_BLUE_PILL, BG_DANGER_BTN, BG_SUBTLE, BG_WARN_BTN, DETAIL_TITLE_STYLE,
    PROGRESS_BLUE, SECTION_STYLE, TEXT_BODY, TEXT_DANGER, TEXT_FAINT, TEXT_MUTED, TEXT_PRIMARY,
    TEXT_WARN, View, cancel_download_button, cancel_magnet_button, card_box, completeness_badge,
    detail_pair, download_badge, loading_card, pause_resume_button, section_heading, state_badge,
    status_callout, torrent_transfer_button, version_badge,
};

/// Torrent detail page showing metadata, transfer controls, trackers, tracked/downloading/available files.
pub struct TorrentDetailView;

impl TorrentDetailView {
    pub fn new() -> Self {
        Self
    }
}

impl Default for TorrentDetailView {
    fn default() -> Self {
        Self::new()
    }
}

impl View for TorrentDetailView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let narrow = cx.window_size().0 < 720.0;
        let back = super::files::tabs(kit, state);

        let body = match state.torrent() {
            LoadState::Idle | LoadState::Loading => {
                loading_card(kit, "Loading torrent\u{2026}", "torrent-loading")
            }
            LoadState::Unavailable(msg) => status_callout(
                kit,
                CalloutVariant::Warning,
                "Daemon unavailable",
                msg,
                "torrent-unavailable",
            ),
            LoadState::NotFound(msg) => status_callout(
                kit,
                CalloutVariant::Warning,
                "Torrent not found",
                msg,
                "torrent-not-found",
            ),
            LoadState::Error(msg) => status_callout(
                kit,
                CalloutVariant::Danger,
                "Failed to load torrent",
                msg,
                "torrent-error",
            ),
            LoadState::Ready(data) => {
                let mut content = col()
                    .key("torrent-ready")
                    .w_full()
                    .gap(24.0)
                    .child(header(kit, state, data))
                    .child(info_grid(kit, data, narrow));
                if data.is_resolving_magnet() {
                    let detail = data
                        .status_detail
                        .as_deref()
                        .unwrap_or("Searching DHT & trackers for metadata peers\u{2026}");
                    content = content
                        .child(status_callout(
                            kit,
                            CalloutVariant::Info,
                            if data.status == TorrentStatus::AwaitingRegistration {
                                "Metadata verified"
                            } else {
                                "Fetching magnet metadata"
                            },
                            detail,
                            "magnet-resolving-callout",
                        ))
                        .child(trackers_card(kit, data));
                } else if data.status == TorrentStatus::Failed {
                    let detail = data
                        .status_detail
                        .as_deref()
                        .unwrap_or("Magnet metadata resolution failed");
                    content = content
                        .child(status_callout(
                            kit,
                            CalloutVariant::Danger,
                            "Magnet resolution failed",
                            detail,
                            "magnet-failed-callout",
                        ))
                        .child(trackers_card(kit, data));
                } else {
                    content = content
                        .child(trackers_card(kit, data))
                        .child(tracked_files_section(kit, state, data))
                        .child(downloading_files_section(kit, state, data))
                        .child(inactive_files_section(kit, state, data));
                }
                content
            }
        };

        col()
            .key("torrent-detail-view")
            .w_full()
            .gap(18.0)
            .child(back)
            .child(body)
    }
}

fn header(kit: &Kit, state: &UiState, data: &TorrentDetailViewData) -> El {
    let mut title_row = row().w_full().gap(8.0).items_center().flex_wrap().child(
        text(data.name.clone())
            .font(DETAIL_TITLE_STYLE)
            .color(TEXT_PRIMARY)
            .wrap(),
    );
    if let Some(vbadge) = version_badge(kit, data.meta_version) {
        title_row = title_row.child(vbadge);
    }

    let title_col = col()
        .grow(1.0)
        .shrink()
        .min_w(0.0)
        .gap(4.0)
        .child(title_row)
        .child(
            text(data.info_hash.full().to_owned())
                .font(kit.ty.text_small.mono())
                .color(TEXT_FAINT)
                .wrap()
                .w_full(),
        );

    let mut header_row = row()
        .key("torrent-header")
        .w_full()
        .gap(12.0)
        .items_center()
        .child(title_col);

    if data.can_cancel_magnet() {
        header_row = header_row.child(cancel_magnet_button(
            kit,
            state,
            &data.info_hash,
            data.status == TorrentStatus::Failed,
            ControlSize::Regular,
        ));
    } else if let Some(btn) = torrent_transfer_button(
        kit,
        state,
        &data.info_hash,
        data.can_stop(),
        data.can_start(),
        ControlSize::Regular,
    ) {
        header_row = header_row.child(btn);
    }
    header_row
}

fn info_grid(kit: &Kit, data: &TorrentDetailViewData, narrow: bool) -> El {
    let cards = [
        info_card(
            kit,
            "State",
            state_badge(kit, data.status, data.has_active_downloads()),
        ),
        info_card(kit, "Pieces", info_value(kit, data.pieces.to_string())),
        info_card(kit, "Uploaded", info_value(kit, data.uploaded.to_string())),
        info_card(kit, "Peers", info_value(kit, data.peer_count.to_string())),
        info_card(
            kit,
            "Piece Size",
            info_value(kit, data.piece_length.to_string()),
        ),
        info_card(
            kit,
            "Total Size",
            info_value(kit, data.total_size.to_string()),
        ),
        info_card(
            kit,
            "Tracked Files",
            info_value(kit, data.tracked_files.len().to_string()),
        ),
    ];

    let cols = if narrow { 2 } else { 4 };
    let tracks: Vec<GridTrack> = (0..cols).map(|_| GridTrack::new(0.0, 1.0)).collect();
    let mut grid = el()
        .key("torrent-info-grid")
        .w_full()
        .gap(12.0)
        .grid_columns(&tracks);
    for (idx, card) in cards.into_iter().enumerate() {
        let col_idx = idx % cols;
        let row_idx = idx / cols;
        grid = grid.child(card.grid_place(col_idx, 1, row_idx, 1));
    }
    grid
}

fn info_card(kit: &Kit, label: &'static str, content: El) -> El {
    card_box(14.0)
        .gap(6.0)
        .child(text(label).font(kit.ty.text_small).color(TEXT_FAINT))
        .child(content)
}

fn info_value(kit: &Kit, value: String) -> El {
    text(value).font(kit.ty.body_medium).color(TEXT_PRIMARY)
}

fn trackers_card(kit: &Kit, data: &TorrentDetailViewData) -> El {
    let urls = if data.trackers.is_empty() {
        col().child(text("none").font(kit.ty.text_small).color(TEXT_FAINT))
    } else {
        col()
            .w_full()
            .min_w(0.0)
            .gap(4.0)
            .children(data.trackers.iter().map(|url| {
                text(url.clone())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY)
                    .wrap()
                    .w_full()
            }))
    };

    card_box(16.0)
        .key("trackers-card")
        .gap(8.0)
        .child(text("Trackers").font(kit.ty.text_small).color(TEXT_FAINT))
        .child(urls)
}

fn tracked_files_section(kit: &Kit, state: &UiState, data: &TorrentDetailViewData) -> El {
    let heading = section_heading("Tracked Files", SECTION_STYLE);
    let mut section = col()
        .key("tracked-files-section")
        .w_full()
        .gap(12.0)
        .child(heading);
    if data.tracked_files.is_empty() {
        section = section.child(
            card_box(18.0)
                .items_center()
                .child(text("No tracked files").font(kit.ty.body).color(TEXT_FAINT)),
        );
    } else {
        section = section.children(
            data.tracked_files
                .iter()
                .map(|cf| tracked_file_card(kit, state, data, cf)),
        );
    }
    section
}

fn tracked_file_card(
    kit: &Kit,
    state: &UiState,
    torrent: &TorrentDetailViewData,
    cf: &ContributingFileItem,
) -> El {
    let disk_paths = if cf.disk_paths.is_empty() {
        col().child(
            text("no disk path")
                .font(kit.ty.text_small)
                .color(TEXT_FAINT),
        )
    } else {
        col()
            .w_full()
            .min_w(0.0)
            .gap(2.0)
            .children(cf.disk_paths.iter().map(|p| {
                text(p.clone())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY)
                    .wrap()
                    .w_full()
            }))
    };

    let pause_btn = pause_resume_button(kit, state, cf.file_id, cf.paused, "torrent-file");

    let detach_action = ActionKind::DetachTorrentFile {
        hash: torrent.info_hash.clone(),
        file_id: cf.file_id,
    };
    let detach_pending = state.is_action_pending(&detach_action.key());
    let detach_skin = ButtonSkin::for_variant(kit, ButtonVariant::Warning)
        .fill(BG_WARN_BTN)
        .ink(TEXT_WARN)
        .icon(TEXT_WARN);

    let unregister_action = ActionKind::UnregisterFile(cf.file_id);
    let unregister_pending = state.is_action_pending(&unregister_action.key());
    let unregister_skin = ButtonSkin::for_variant(kit, ButtonVariant::Danger)
        .fill(BG_DANGER_BTN)
        .ink(TEXT_DANGER)
        .icon(TEXT_DANGER);

    let hash_for_detach = torrent.info_hash.clone();
    let file_id = cf.file_id;
    let detach_btn = Button::new(if detach_pending {
        "Detaching\u{2026}"
    } else {
        "Detach"
    })
    .control_size(ControlSize::Small)
    .skin(detach_skin)
    .disabled(detach_pending)
    .on_press(move |s: &mut UiState| {
        s.trigger_action(ActionKind::DetachTorrentFile {
            hash: hash_for_detach.clone(),
            file_id,
        });
    })
    .build(kit)
    .key(format!("detach-torrent-file-{file_id}"));

    let unregister_btn = Button::new(if unregister_pending {
        "Unregistering\u{2026}"
    } else {
        "Unregister"
    })
    .control_size(ControlSize::Small)
    .skin(unregister_skin)
    .disabled(unregister_pending)
    .on_press(move |s: &mut UiState| {
        s.trigger_action(ActionKind::UnregisterFile(file_id));
    })
    .build(kit)
    .key(format!("unregister-torrent-file-{file_id}"));

    let header_badge = if cf.paused {
        Some(
            Badge::new("Paused")
                .variant(BadgeVariant::Warning)
                .non_live()
                .build(kit),
        )
    } else {
        completeness_badge(kit, cf.pieces, false)
    };

    card_box(16.0)
        .key(format!("tracked-file-{}", cf.file_id))
        .gap(10.0)
        .child(file_header(
            kit,
            &cf.path_in_torrent,
            cf.sha256.as_ref(),
            cf.file_index,
            header_badge,
        ))
        .child(
            row()
                .w_full()
                .flex_wrap()
                .gap(16.0)
                .child(detail_pair(kit, "Size", cf.size.to_string()))
                .child(detail_pair(kit, "Pieces", cf.pieces.to_string()))
                .child(detail_pair(
                    kit,
                    "Piece Size",
                    torrent.piece_length.to_string(),
                )),
        )
        .child(
            col()
                .w_full()
                .gap(4.0)
                .child(text("Disk path").font(kit.ty.text_small).color(TEXT_FAINT))
                .child(disk_paths),
        )
        .child(
            row()
                .gap(8.0)
                .flex_wrap()
                .child(pause_btn)
                .child(detach_btn)
                .child(unregister_btn),
        )
}

fn downloading_files_section(kit: &Kit, state: &UiState, data: &TorrentDetailViewData) -> El {
    let heading = section_heading("Downloading", SECTION_STYLE);
    let mut section = col()
        .key("downloading-files-section")
        .w_full()
        .gap(12.0)
        .child(heading);
    if !data.downloading_files.is_empty() {
        section = section.children(
            data.downloading_files
                .iter()
                .map(|df| downloading_file_card(kit, state, df)),
        );
    }
    section
}

fn downloading_file_card(kit: &Kit, state: &UiState, df: &DownloadingFileItem) -> El {
    let summary = df.progress.summary();
    let bar = Progress::new(Some(df.progress.fraction()))
        .height(8.0)
        .color(PROGRESS_BLUE)
        .track_color(BG_SUBTLE)
        .value_text(summary.clone())
        .build(kit)
        .label(format!("Download progress for {}", df.path_in_torrent))
        .key(format!("download-progress-{}", df.file_index));

    let cancel_btn = cancel_download_button(
        kit,
        state,
        df.download_id,
        df.status.is_active(),
        "torrent-download",
    );

    card_box(16.0)
        .key(format!("downloading-file-{}", df.file_index))
        .gap(10.0)
        .child(file_header(
            kit,
            &df.path_in_torrent,
            None,
            df.file_index,
            Some(download_badge(kit, df.status)),
        ))
        .child(
            row()
                .w_full()
                .flex_wrap()
                .gap(16.0)
                .child(detail_pair(kit, "Size", df.size.to_string()))
                .child(detail_pair(
                    kit,
                    "Downloaded",
                    df.bytes_downloaded.to_string(),
                ))
                .child(detail_pair(kit, "Verified", df.bytes_verified.to_string()))
                .child(detail_pair(kit, "Peers", df.peers_connected.to_string())),
        )
        .child(
            col()
                .w_full()
                .gap(6.0)
                .child(bar)
                .child(text(summary).font(kit.ty.text_small).color(TEXT_MUTED)),
        )
        .child(row().child(cancel_btn))
}

fn inactive_files_section(kit: &Kit, state: &UiState, data: &TorrentDetailViewData) -> El {
    let heading = section_heading("Available Files", SECTION_STYLE);
    let mut section = col()
        .key("inactive-files-section")
        .w_full()
        .gap(12.0)
        .child(heading);
    if !data.inactive_files.is_empty() {
        section = section.children(
            data.inactive_files
                .iter()
                .map(|f| inactive_file_card(kit, state, data, f)),
        );
    }
    section
}

fn inactive_file_card(
    kit: &Kit,
    state: &UiState,
    torrent: &TorrentDetailViewData,
    f: &InactiveFileItem,
) -> El {
    let action = ActionKind::DownloadFile {
        hash: torrent.info_hash.clone(),
        file_index: f.file_index,
    };
    let pending = state.is_action_pending(&action.key());
    let skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_BLUE_PILL)
        .ink(ACCENT_BLUE)
        .icon(ACCENT_BLUE);

    let hash = torrent.info_hash.clone();
    let file_index = f.file_index;
    let download_btn = Button::new(if pending {
        "Starting\u{2026}"
    } else {
        "Download"
    })
    .control_size(ControlSize::Regular)
    .skin(skin)
    .disabled(pending)
    .on_press(move |s: &mut UiState| {
        s.trigger_action(ActionKind::DownloadFile {
            hash: hash.clone(),
            file_index,
        });
    })
    .build(kit)
    .key(format!("download-file-{file_index}"));

    card_box(16.0)
        .key(format!("inactive-file-{}", f.file_index))
        .gap(10.0)
        .child(file_header(
            kit,
            &f.path_in_torrent,
            None,
            f.file_index,
            None,
        ))
        .child(detail_pair(kit, "Size", f.size.to_string()))
        .child(row().child(download_btn))
}

fn file_header(
    kit: &Kit,
    path: &str,
    hash: Option<&crate::domain::FileHash>,
    index: crate::domain::FileIndex,
    badge: Option<El>,
) -> El {
    let mut header = row().w_full().gap(8.0).items_center().child(
        super::files::file_link(kit, path.to_owned(), hash)
            .grow(1.0)
            .shrink()
            .min_w(0.0),
    );
    if let Some(badge_el) = badge {
        header = header.child(badge_el);
    }
    header.child(
        text(format!("#{index}"))
            .font(kit.ty.text_small.mono())
            .color(TEXT_FAINT),
    )
}
