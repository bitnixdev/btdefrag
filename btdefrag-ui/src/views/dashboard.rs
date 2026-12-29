use rune::{Cx, El, Tx, col, el, row, text};
use rune_kit_core::{
    Badge, BadgeVariant, Button, ButtonSkin, ButtonVariant, CalloutVariant, ControlSize, Divider,
    Kit, Link, LinkUnderline, Progress, TextInput,
};

use crate::domain::{
    ActionKey, ActionKind, ByteSize, DashboardViewData, DownloadItem, ManagedFileItem,
    ScanStatusItem, TorrentRefItem, TorrentStatus, TorrentSummaryItem, TransferFilter,
};
use crate::state::{AddComposer, LoadState, UiState};
use crate::views::{
    ACCENT_BLUE, BG_BLUE_PILL, BG_CARD, BG_DANGER_BTN, BG_DROPZONE, BG_DROPZONE_HOVER, BG_SUBTLE,
    BG_SUCCESS_BTN, BG_WARN_BTN, BORDER_BLUE_ACCENT, BORDER_ROW, BORDER_SUBTLE, PROGRESS_BLUE,
    SECTION_STYLE, STAT_VALUE_STYLE, TEXT_BODY, TEXT_DANGER, TEXT_FAINT, TEXT_MUTED, TEXT_PRIMARY,
    TEXT_SUCCESS, TEXT_WARN, TITLE_STYLE, View, cancel_download_button, cancel_magnet_button,
    card_box, completeness_badge, detail_pair, download_badge, empty_card, file_status_badge,
    loading_card, pause_resume_button, section_heading, state_badge, status_callout,
    torrent_transfer_button, version_badge,
};

/// Dashboard page displaying daemon summary stats, transfer controls, downloads, torrents, and managed files.
pub struct DashboardView;

impl DashboardView {
    pub fn new() -> Self {
        Self
    }
}

impl Default for DashboardView {
    fn default() -> Self {
        Self::new()
    }
}

impl View for DashboardView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let narrow = cx.window_size().0 < 760.0;
        let settings_btn = Button::new("Settings")
            .control_size(ControlSize::Small)
            .skin(
                ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                    .fill(BG_SUBTLE)
                    .ink(TEXT_BODY)
                    .icon(TEXT_BODY),
            )
            .on_press(|s: &mut UiState, tx: &mut Tx| {
                s.open_settings(tx);
            })
            .build(kit)
            .key("open-settings");

        if let Some(query) = state.route().library_query() {
            let nav = row()
                .w_full()
                .items_center()
                .justify_between()
                .gap(12.0)
                .child(
                    text("btdefrag")
                        .font(kit.ty.body_medium)
                        .color(TEXT_PRIMARY),
                )
                .child(super::files::tabs(kit, state))
                .child(settings_btn);
            let mut page = col()
                .key("dashboard-view")
                .w_full()
                .gap(10.0)
                .child(nav)
                .child(toolbar(kit, state, None, narrow));
            if let Some(composer) = composer_section(kit, state) {
                page = page.child(composer);
            }
            if let Some(scan) = state
                .library()
                .ready()
                .and_then(|p| p.scan.as_ref())
                .filter(|s| s.active || s.error.is_some())
            {
                page = page.child(scan_status_card(kit, state, &scan.clone().into()));
            }
            if let Some(library) = state.library().ready()
                && (!library.unfinished_scans.runs.is_empty() || state.later_scans())
            {
                page = page.child(unfinished_scans(
                    kit,
                    state,
                    library.scan.as_ref().is_some_and(|s| s.active),
                    &library.unfinished_scans,
                ));
            }
            return page.child(super::files::library(kit, state, query, narrow));
        }
        let header = row()
            .key("dashboard-header")
            .w_full()
            .gap(12.0)
            .items_center()
            .justify_between()
            .flex_wrap()
            .child(
                col()
                    .gap(4.0)
                    .child(text("btdefrag").font(TITLE_STYLE).color(TEXT_PRIMARY))
                    .child(
                        text("BitTorrent deduplication daemon")
                            .font(kit.ty.body)
                            .color(TEXT_FAINT),
                    ),
            )
            .child(settings_btn);

        let ready_data = state.dashboard().ready().map(|d| d.as_ref());
        let mut content = col()
            .key("dashboard-view")
            .w_full()
            .gap(20.0)
            .child(header)
            .child(super::files::tabs(kit, state))
            .child(toolbar(kit, state, ready_data, narrow));

        if let Some(composer_card) = composer_section(kit, state) {
            content = content.child(composer_card);
        }

        let body = match state.dashboard() {
            LoadState::Idle | LoadState::Loading => col()
                .w_full()
                .gap(24.0)
                .child(stats_placeholder(kit, narrow))
                .child(loading_card(
                    kit,
                    "Loading dashboard\u{2026}",
                    "dashboard-loading",
                )),
            LoadState::Unavailable(msg) => col().w_full().gap(16.0).child(status_callout(
                kit,
                CalloutVariant::Warning,
                "Daemon unavailable",
                msg,
                "dashboard-unavailable",
            )),
            LoadState::NotFound(msg) => col().w_full().gap(16.0).child(status_callout(
                kit,
                CalloutVariant::Warning,
                "Not found",
                msg,
                "dashboard-not-found",
            )),
            LoadState::Error(msg) => col().w_full().gap(16.0).child(status_callout(
                kit,
                CalloutVariant::Danger,
                "Failed to load dashboard",
                msg,
                "dashboard-error",
            )),
            LoadState::Ready(data) => {
                let mut sections = col()
                    .key("dashboard-ready")
                    .w_full()
                    .gap(28.0)
                    .child(stats_row(kit, data, narrow));
                if let Some(ref scan) = data.scan {
                    sections = sections.child(scan_status_card(kit, state, scan));
                }

                if !data.unfinished_scans.runs.is_empty() || state.later_scans() {
                    sections = sections.child(unfinished_scans(
                        kit,
                        state,
                        data.has_active_scan(),
                        &data.unfinished_scans,
                    ));
                }
                if !data.downloads.is_empty() || state.filter() == TransferFilter::Downloading {
                    sections = sections.child(downloads_section(kit, state, data, narrow));
                }
                sections
                    .child(torrents_section(kit, state, data, narrow))
                    .child(files_section(kit, state, data, narrow))
            }
        };

        content.child(body)
    }
}

fn toolbar(kit: &Kit, state: &UiState, data: Option<&DashboardViewData>, narrow: bool) -> El {
    let add_magnet_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_BLUE_PILL)
        .ink(ACCENT_BLUE)
        .icon(ACCENT_BLUE);
    let add_upload_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_SUBTLE)
        .ink(TEXT_PRIMARY)
        .icon(TEXT_PRIMARY);
    let scan_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
        .fill(BG_SUBTLE)
        .ink(TEXT_SUCCESS)
        .icon(TEXT_SUCCESS);

    let add_buttons = row()
        .key("composer-triggers")
        .gap(8.0)
        .flex_wrap()
        .child(
            Button::new("+ Add Magnet")
                .control_size(ControlSize::Small)
                .skin(add_magnet_skin)
                .on_press(|s: &mut UiState| {
                    s.open_magnet_composer();
                })
                .build(kit)
                .key("open-magnet-composer"),
        )
        .child(
            Button::new("+ Upload .torrent")
                .control_size(ControlSize::Small)
                .skin(add_upload_skin)
                .on_press(|s: &mut UiState| {
                    s.open_upload_composer();
                })
                .build(kit)
                .key("open-upload-composer"),
        )
        .child(
            Button::new("Scan Directory")
                .control_size(ControlSize::Small)
                .skin(scan_skin)
                .on_press(|s: &mut UiState| {
                    s.open_scan_composer();
                })
                .build(kit)
                .key("open-scan-composer"),
        );

    if state.route().library_query().is_some() {
        let search = row()
            .gap(6.0)
            .items_center()
            .child(
                col().grow(1.0).min_w(0.0).shrink().child(
                    TextInput::new(state.library_edit())
                        .width(None)
                        .label("Search files")
                        .placeholder("Name, prefix*, /path or SHA-256")
                        .on_edit(|s: &mut UiState| s.library_edit_mut())
                        .on_submit(|s: &mut UiState, tx: &mut Tx| s.search_library(tx))
                        .build(kit)
                        .key("library-query"),
                ),
            )
            .child(
                Button::new("Search")
                    .control_size(ControlSize::Small)
                    .on_press(|s: &mut UiState, tx: &mut Tx| s.search_library(tx))
                    .build(kit)
                    .key("library-search"),
            );
        return if narrow {
            col()
                .w_full()
                .gap(8.0)
                .child(add_buttons)
                .child(search.w_full())
        } else {
            row()
                .w_full()
                .items_center()
                .gap(14.0)
                .child(add_buttons)
                .child(search.grow(1.0).min_w(0.0).shrink())
        };
    }
    let active_filter = state.filter();
    let chips = row()
        .key("filter-chips")
        .gap(6.0)
        .flex_wrap()
        .items_center()
        .children(TransferFilter::ALL.into_iter().map(|filter| {
            let selected = filter == active_filter;
            let count = data.map(|d| d.filter_count(filter)).unwrap_or_default();
            let label = format!("{} ({count})", filter.label());
            let skin = if selected {
                ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                    .fill(BG_BLUE_PILL)
                    .ink(ACCENT_BLUE)
                    .icon(ACCENT_BLUE)
            } else {
                ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                    .fill(BG_CARD)
                    .ink(TEXT_MUTED)
                    .icon(TEXT_MUTED)
            };
            Button::new(label)
                .control_size(ControlSize::Small)
                .skin(skin)
                .on_press(move |s: &mut UiState| {
                    s.set_filter(filter);
                })
                .build(kit)
                .key(filter.key())
        }));

    let search = TextInput::new(state.search_edit())
        .label("Filter torrents and files")
        .placeholder("Filter torrents & files…")
        .width(if narrow { None } else { Some(240.0) })
        .on_edit(|s: &mut UiState| s.search_edit_mut())
        .build(kit)
        .key("search-filter");

    let top_row = if narrow {
        col().w_full().gap(10.0).child(add_buttons).child(search)
    } else {
        row()
            .w_full()
            .gap(12.0)
            .items_center()
            .justify_between()
            .child(add_buttons)
            .child(search)
    };

    card_box(12.0)
        .key("dashboard-toolbar")
        .gap(10.0)
        .child(top_row)
        .child(chips)
}

fn composer_section(kit: &Kit, state: &UiState) -> Option<El> {
    match state.composer() {
        AddComposer::Closed => None,
        AddComposer::Magnet { uri, output_dir } => {
            let pending = state.is_action_pending(&ActionKey::new("add-magnet"));
            let can_submit = !uri.text.trim().is_empty() && !pending;
            let submit_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                .fill(BG_SUCCESS_BTN)
                .ink(TEXT_SUCCESS)
                .icon(TEXT_SUCCESS);

            let uri_input = TextInput::new(uri)
                .label("Magnet URI")
                .placeholder("magnet:?xt=urn:btih:...")
                .width(None)
                .on_edit_opt(|s: &mut UiState| s.magnet_uri_edit_mut())
                .on_submit(|s: &mut UiState, _tx: &mut Tx| {
                    s.submit_magnet();
                })
                .build(kit)
                .key("magnet-uri-input");

            let out_input = TextInput::new(output_dir)
                .label("Data directory")
                .placeholder("Data directory (optional, match existing files)")
                .width(None)
                .on_edit_opt(|s: &mut UiState| s.magnet_output_dir_edit_mut())
                .on_submit(|s: &mut UiState, _tx: &mut Tx| {
                    s.submit_magnet();
                })
                .build(kit)
                .key("magnet-output-dir-input");

            let submit_btn = Button::new(if pending {
                "Adding\u{2026}"
            } else {
                "Add Magnet"
            })
            .control_size(ControlSize::Small)
            .skin(submit_skin)
            .disabled(!can_submit)
            .on_press(|s: &mut UiState| {
                s.submit_magnet();
            })
            .build(kit)
            .key("submit-magnet");

            let cancel_btn = Button::new("Cancel")
                .control_size(ControlSize::Small)
                .variant(ButtonVariant::Ghost)
                .on_press(|s: &mut UiState| {
                    s.close_composer();
                })
                .build(kit)
                .key("cancel-composer");

            Some(
                card_box(16.0)
                    .key("magnet-composer")
                    .gap(12.0)
                    .child(
                        text("Add Magnet Link")
                            .font(SECTION_STYLE)
                            .color(TEXT_PRIMARY),
                    )
                    .child(uri_input)
                    .child(out_input)
                    .child(row().gap(8.0).child(submit_btn).child(cancel_btn)),
            )
        }
        AddComposer::Upload {
            data_dir,
            file_name,
            file_bytes,
            drag_hover,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("upload-torrent"));
            let has_file = file_name.is_some() && file_bytes.is_some();
            let can_submit = has_file && !pending;
            let submit_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                .fill(BG_SUCCESS_BTN)
                .ink(TEXT_SUCCESS)
                .icon(TEXT_SUCCESS);

            let selection_label = match (file_name, file_bytes) {
                (Some(name), Some(bytes)) => {
                    format!("{name} ({})", ByteSize::new(bytes.len() as i64))
                }
                (Some(name), None) => name.clone(),
                _ => "No file selected".to_owned(),
            };

            let choose_btn = Button::new("Choose .torrent file\u{2026}")
                .control_size(ControlSize::Small)
                .variant(ButtonVariant::Neutral)
                .on_press(|s: &mut UiState| {
                    s.open_file_picker();
                })
                .build(kit)
                .key("choose-torrent-file");

            let dropzone = col()
                .key("upload-dropzone")
                .w_full()
                .padding(18.0)
                .gap(8.0)
                .items_center()
                .radius(8.0)
                .fill(if *drag_hover {
                    BG_DROPZONE_HOVER
                } else {
                    BG_DROPZONE
                })
                .border(
                    1.0,
                    if *drag_hover {
                        BORDER_BLUE_ACCENT
                    } else {
                        BORDER_SUBTLE
                    },
                )
                .accepts_extensions(&["torrent"])
                .on_drop_hover(|s: &mut UiState, over, _tx| {
                    s.set_upload_drag_hover(over);
                })
                .on_drop_file_handles(|s: &mut UiState, files, _tx| {
                    s.on_torrent_files_dropped(files);
                })
                .on_drop_rejected_file_handles(|s: &mut UiState, files, _tx| {
                    s.on_torrent_files_rejected(files);
                })
                .child(
                    text(if *drag_hover {
                        "Release to attach .torrent file"
                    } else {
                        "Drop a .torrent file here or browse"
                    })
                    .font(kit.ty.body_medium)
                    .color(if *drag_hover { ACCENT_BLUE } else { TEXT_BODY }),
                )
                .child(
                    text(selection_label)
                        .font(kit.ty.text_small.mono())
                        .color(if has_file { TEXT_SUCCESS } else { TEXT_FAINT }),
                )
                .child(choose_btn);

            let dir_input = TextInput::new(data_dir)
                .label("Data directory")
                .placeholder("Data directory (optional)")
                .width(None)
                .on_edit_opt(|s: &mut UiState| s.upload_data_dir_edit_mut())
                .on_submit(|s: &mut UiState, _tx: &mut Tx| {
                    s.submit_upload();
                })
                .build(kit)
                .key("upload-data-dir-input");

            let submit_btn = Button::new(if pending {
                "Uploading\u{2026}"
            } else {
                "Upload & Inspect"
            })
            .control_size(ControlSize::Small)
            .skin(submit_skin)
            .disabled(!can_submit)
            .on_press(|s: &mut UiState| {
                s.submit_upload();
            })
            .build(kit)
            .key("submit-upload");

            let cancel_btn = Button::new("Cancel")
                .control_size(ControlSize::Small)
                .variant(ButtonVariant::Ghost)
                .on_press(|s: &mut UiState| {
                    s.close_composer();
                })
                .build(kit)
                .key("cancel-composer");

            Some(
                card_box(16.0)
                    .key("upload-composer")
                    .gap(12.0)
                    .child(
                        text("Upload .torrent")
                            .font(SECTION_STYLE)
                            .color(TEXT_PRIMARY),
                    )
                    .child(dropzone)
                    .child(dir_input)
                    .child(row().gap(8.0).child(submit_btn).child(cancel_btn)),
            )
        }
        AddComposer::Scan {
            path,
            include_dotfiles,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("scan-directory"));
            let can_submit = !path.text.trim().is_empty() && !pending;
            let submit_skin = ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                .fill(BG_SUCCESS_BTN)
                .ink(TEXT_SUCCESS)
                .icon(TEXT_SUCCESS);
            let dotfiles_skin = if *include_dotfiles {
                ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                    .fill(BG_BLUE_PILL)
                    .ink(ACCENT_BLUE)
                    .icon(ACCENT_BLUE)
            } else {
                ButtonSkin::for_variant(kit, ButtonVariant::Neutral)
                    .fill(BG_SUBTLE)
                    .ink(TEXT_MUTED)
                    .icon(TEXT_MUTED)
            };

            let path_input = TextInput::new(path)
                .label("Directory path")
                .placeholder("/path/to/directory")
                .width(None)
                .on_edit_opt(|s: &mut UiState| s.scan_path_edit_mut())
                .on_submit(|s: &mut UiState, _tx: &mut Tx| {
                    s.submit_scan();
                })
                .build(kit)
                .key("scan-path-input");

            let dotfiles_btn = Button::new(if *include_dotfiles {
                "Include dotfiles: On"
            } else {
                "Include dotfiles: Off"
            })
            .control_size(ControlSize::Small)
            .skin(dotfiles_skin)
            .on_press(|s: &mut UiState| {
                s.toggle_scan_dotfiles();
            })
            .build(kit)
            .key("scan-include-dotfiles");

            let submit_btn = Button::new(if pending {
                "Starting\u{2026}"
            } else {
                "Start Scan"
            })
            .control_size(ControlSize::Small)
            .skin(submit_skin)
            .disabled(!can_submit)
            .on_press(|s: &mut UiState| {
                s.submit_scan();
            })
            .build(kit)
            .key("submit-scan");

            let cancel_btn = Button::new("Cancel")
                .control_size(ControlSize::Small)
                .variant(ButtonVariant::Ghost)
                .on_press(|s: &mut UiState| {
                    s.close_composer();
                })
                .build(kit)
                .key("cancel-composer");

            Some(
                card_box(16.0)
                    .key("scan-composer")
                    .gap(12.0)
                    .child(
                        text("Scan Directory")
                            .font(SECTION_STYLE)
                            .color(TEXT_PRIMARY),
                    )
                    .child(
                        text("Indexes complete and incomplete (partial/swiss-cheese) files and matches verified pieces against v1 and v2 torrents.")
                            .font(kit.ty.text_small)
                            .color(TEXT_MUTED)
                            .wrap()
                            .w_full(),
                    )
                    .child(path_input)
                    .child(
                        row()
                            .gap(8.0)
                            .flex_wrap()
                            .child(submit_btn)
                            .child(dotfiles_btn)
                            .child(cancel_btn),
                    ),
            )
        }
    }
}

fn cancel_scan(kit: &Kit, state: &UiState, id: i64, lease: i64, disabled: bool) -> El {
    let action = ActionKind::CancelScan { id, lease };
    let pending = state.is_action_pending(&action.key());
    let confirm = state.confirming_scan(id, lease);
    let label = if pending {
        "Cancelling…"
    } else if confirm {
        "Discard checkpoint"
    } else {
        "Cancel scan"
    };
    let button = Button::new(label)
        .control_size(ControlSize::Small)
        .skin(ButtonSkin::for_variant(kit, ButtonVariant::Danger))
        .disabled(disabled || pending)
        .on_press(move |s: &mut UiState| {
            if confirm {
                s.trigger_action(action.clone());
            } else {
                s.confirm_scan_cancel(Some((id, lease)));
            }
        })
        .build(kit)
        .key(format!("cancel-scan-{id}"));
    if !confirm {
        return button;
    }
    let keep = Button::new("Keep scan")
        .control_size(ControlSize::Small)
        .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
        .on_press(|s: &mut UiState| s.confirm_scan_cancel(None))
        .build(kit)
        .key(format!("keep-scan-{id}"));
    col()
        .gap(6.)
        .child(
            text("You won’t be able to resume this scan. Registered files stay in your library.")
                .font(kit.ty.text_small)
                .color(TEXT_WARN)
                .wrap()
                .w_full(),
        )
        .child(row().gap(8.).flex_wrap().child(keep).child(button))
}

fn unfinished_scans(
    kit: &Kit,
    state: &UiState,
    active: bool,
    page: &btdefrag_web_types::ScanRunPage,
) -> El {
    use btdefrag_web_types::ScanRootIssue;
    let mut list = card_box(14.).key("unfinished-scans").gap(10.).child(
        text("Unfinished scans")
            .font(SECTION_STYLE)
            .color(TEXT_PRIMARY),
    );
    for run in &page.runs {
        let issue = match run.recovery_issue {
            Some(ScanRootIssue::Unavailable) => {
                Some("Root unavailable at last check. Check the mount.")
            }
            Some(ScanRootIssue::Changed) => {
                Some("Root changed. Restore the original mount before retrying.")
            }
            Some(ScanRootIssue::Incomplete) => {
                Some("Original root could not be verified. Check the path before rescanning.")
            }
            None => None,
        };
        let mut stages = Vec::new();
        if run.discovery_pending {
            stages.push("discovery");
        }
        if run.registration_pending {
            stages.push("registration");
        }
        if run.verification_pending {
            stages.push("verification");
        }
        let detail = if stages.is_empty() {
            "Scan checkpoint saved".to_owned()
        } else {
            format!("Pending: {}", stages.join(", "))
        };
        let mut label = format!("Scan {}", run.id);
        if run.paused {
            label.push_str(" · Paused");
        }
        if run.root_count > 1 {
            label.push_str(&format!(" · {} roots", run.root_count));
        }
        if run.include_dotfiles {
            label.push_str(" · includes hidden files");
        }
        let mut item = col()
            .gap(4.)
            .w_full()
            .child(
                row()
                    .w_full()
                    .flex_wrap()
                    .justify_between()
                    .gap(6.)
                    .child(text(label).font(kit.ty.text_small).color(TEXT_BODY))
                    .child(text(detail).font(kit.ty.text_small).color(TEXT_MUTED)),
            )
            .child(
                text(run.first_root.clone())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY)
                    .w_full()
                    .truncate(),
            );
        if let Some(message) = issue {
            item = item.child(text(message).font(kit.ty.text_small).color(TEXT_WARN));
        }
        if run.recovery_issue != Some(ScanRootIssue::Incomplete) {
            let action = ActionKind::ResumeScan {
                id: run.id,
                lease: run.lease,
            };
            let busy = active
                || state.is_action_pending(&action.key())
                || state.is_action_pending(
                    &ActionKind::CancelScan {
                        id: run.id,
                        lease: run.lease,
                    }
                    .key(),
                );
            let button = Button::new("Resume scan")
                .control_size(ControlSize::Small)
                .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
                .disabled(busy)
                .on_press(move |s: &mut UiState| {
                    s.trigger_action(action.clone());
                })
                .build(kit)
                .key(format!("resume-scan-{}", run.id));
            let mut controls = row().gap(8.).flex_wrap().child(button);
            if run.exhausted_reads {
                item = item.child(
                    text("Some files reached the read retry limit. Resume skips those files.")
                        .font(kit.ty.text_small)
                        .color(TEXT_WARN),
                );
                let retry = ActionKind::RetryScanReads {
                    id: run.id,
                    lease: run.lease,
                };
                controls = controls.child(
                    Button::new("Resume and retry reads")
                        .control_size(ControlSize::Small)
                        .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
                        .disabled(busy)
                        .on_press(move |s: &mut UiState| {
                            s.trigger_action(retry.clone());
                        })
                        .build(kit)
                        .key(format!("retry-scan-{}", run.id)),
                );
            }
            item = item.child(controls);
        }
        let resuming = state.is_action_pending(
            &ActionKind::ResumeScan {
                id: run.id,
                lease: run.lease,
            }
            .key(),
        );
        list = list.child(item.child(cancel_scan(
            kit,
            state,
            run.id,
            run.lease,
            active || resuming,
        )));
    }
    if page.runs.is_empty() {
        list = list.child(
            text("No more unfinished scans.")
                .font(kit.ty.text_small)
                .color(TEXT_MUTED),
        );
    }
    if state.later_scans() || page.next.is_some() {
        let mut controls = row().gap(8.).flex_wrap();
        if state.later_scans() {
            controls = controls.child(
                Button::new("First scans")
                    .control_size(ControlSize::Small)
                    .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
                    .on_press(|s: &mut UiState| s.show_scans(None))
                    .build(kit)
                    .key("first-scans"),
            );
        }
        if let Some(after) = page.next {
            controls = controls.child(
                Button::new("Next scans")
                    .control_size(ControlSize::Small)
                    .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
                    .on_press(move |s: &mut UiState| s.show_scans(Some(after)))
                    .build(kit)
                    .key("next-scans"),
            );
        }
        list = list.child(controls);
    }
    list
}

fn scan_status_card(kit: &Kit, state: &UiState, scan: &ScanStatusItem) -> El {
    let badge_variant = if scan.error.is_some() {
        BadgeVariant::Danger
    } else if scan.active {
        BadgeVariant::Accent
    } else if matches!(scan.phase.as_str(), "paused" | "cancelled") || !scan.errors.is_empty() {
        BadgeVariant::Warning
    } else {
        BadgeVariant::Success
    };
    let mut card = card_box(14.0).key("scan-status-card").gap(8.0).child(
        row()
            .w_full()
            .gap(8.0)
            .items_center()
            .justify_between()
            .flex_wrap()
            .child(
                row()
                    .gap(8.0)
                    .items_center()
                    .child(
                        Badge::new(scan.phase_label())
                            .variant(badge_variant)
                            .non_live()
                            .build(kit),
                    )
                    .child(
                        text(scan.path.clone())
                            .font(kit.ty.text_small.mono())
                            .color(TEXT_BODY)
                            .truncate(),
                    ),
            )
            .child(text(scan.summary_line()).font(kit.ty.text_small).color(
                if scan.error.is_some() {
                    TEXT_DANGER
                } else {
                    TEXT_MUTED
                },
            )),
    );
    if scan.active
        && let Some(frac) = scan.progress_fraction()
    {
        card = card.child(
            Progress::new(Some(frac))
                .height(6.0)
                .color(PROGRESS_BLUE)
                .track_color(BG_SUBTLE)
                .value_text(scan.summary_line())
                .build(kit)
                .label(format!("Scan progress for {}", scan.path))
                .key("scan-progress-bar"),
        );
    }
    for (stage, detail) in scan.stages() {
        card = card.child(
            row()
                .w_full()
                .flex_wrap()
                .justify_between()
                .gap(6.0)
                .child(text(stage).font(kit.ty.text_small).color(TEXT_BODY))
                .child(text(detail).font(kit.ty.text_small).color(TEXT_MUTED)),
        );
    }
    if let Some(line) = scan.activity_line() {
        card = card.child(text(line).font(kit.ty.text_small).color(TEXT_MUTED));
    }
    if scan.active
        && scan.phase == "registering"
        && let Some(p) = &scan.pipeline
        && !p.registration_complete
        && let (Some(id), Some(lease)) = (p.run_id, p.lease)
    {
        let action = ActionKind::PauseScan { id, lease };
        let pending = state.is_action_pending(&action.key());
        let pause = Button::new(if pending { "Pausing…" } else { "Pause scan" })
            .control_size(ControlSize::Small)
            .skin(ButtonSkin::for_variant(kit, ButtonVariant::Neutral))
            .disabled(
                pending || state.is_action_pending(&ActionKind::CancelScan { id, lease }.key()),
            )
            .on_press(move |s: &mut UiState| {
                s.trigger_action(action.clone());
            })
            .build(kit)
            .key(format!("pause-scan-{id}"));
        card = card.child(
            row()
                .gap(8.)
                .flex_wrap()
                .child(pause)
                .child(cancel_scan(kit, state, id, lease, pending)),
        );
    }
    if let Some(line) = scan.throughput() {
        card = card.child(text(line).font(kit.ty.text_small));
    }
    if scan.active && !scan.current_path.is_empty() {
        card = card.child(
            text(scan.current_path.clone())
                .font(kit.ty.text_small.mono())
                .color(TEXT_FAINT)
                .truncate()
                .w_full(),
        );
    }
    if let Some(line) = scan.failure_line() {
        card = card.child(
            text(line)
                .font(kit.ty.text_small)
                .color(TEXT_WARN)
                .wrap()
                .w_full(),
        );
    }
    if !scan.errors.is_empty() {
        card = card.child(
            col()
                .w_full()
                .gap(2.0)
                .children(scan.errors.iter().take(5).map(|err| {
                    text(err.clone())
                        .font(kit.ty.text_small.mono())
                        .color(TEXT_WARN)
                        .wrap()
                        .w_full()
                })),
        );
    }
    card
}

fn stats_placeholder(kit: &Kit, narrow: bool) -> El {
    let cards = [
        "scanned files",
        "tracked torrents",
        "seeding",
        "active downloads",
    ]
    .into_iter()
    .map(|label| stat_card(kit, "\u{2014}".to_owned(), label, None));
    let container = if narrow {
        col().w_full().gap(12.0)
    } else {
        row().w_full().gap(16.0)
    };
    container.key("stats-row").children(cards)
}

fn stats_row(kit: &Kit, data: &DashboardViewData, narrow: bool) -> El {
    let container = if narrow {
        col().w_full().gap(12.0)
    } else {
        row().w_full().gap(16.0)
    };
    container.key("stats-row").children(
        data.stats
            .cards()
            .into_iter()
            .map(|(value, label, note)| stat_card(kit, value, label, note)),
    )
}

fn stat_card(kit: &Kit, value: String, label: &'static str, note: Option<String>) -> El {
    let mut card = card_box(16.0)
        .grow(1.0)
        .shrink()
        .gap(4.0)
        .child(text(value).font(STAT_VALUE_STYLE).color(TEXT_PRIMARY))
        .child(text(label).font(kit.ty.text_small).color(TEXT_MUTED));
    if let Some(note_text) = note {
        card = card.child(text(note_text).font(kit.ty.text_small).color(TEXT_WARN));
    }
    card
}

fn downloads_section(kit: &Kit, state: &UiState, data: &DashboardViewData, narrow: bool) -> El {
    let filter = state.filter();
    let query = state.search_query();
    let visible: Vec<&DownloadItem> = data
        .downloads
        .iter()
        .filter(|d| filter.matches_download(d) && d.matches_query(query))
        .collect();

    let heading = section_heading(format!("Downloads ({})", visible.len()), SECTION_STYLE);
    let content = if visible.is_empty() {
        empty_card(
            kit,
            if data.downloads.is_empty() {
                "No downloads"
            } else {
                "No downloads match current filter"
            },
            "downloads-empty",
        )
    } else if narrow {
        col()
            .key("downloads-list")
            .w_full()
            .gap(12.0)
            .children(visible.into_iter().map(|d| download_card(kit, state, d)))
    } else {
        col()
            .key("downloads-list")
            .w_full()
            .gap(10.0)
            .children(visible.into_iter().map(|d| download_card(kit, state, d)))
    };

    col()
        .key("downloads-section")
        .w_full()
        .gap(12.0)
        .child(heading)
        .child(content)
}

fn download_card(kit: &Kit, state: &UiState, d: &DownloadItem) -> El {
    let summary = d.progress_summary();
    let bar = Progress::new(Some(d.progress_fraction()))
        .height(8.0)
        .color(PROGRESS_BLUE)
        .track_color(BG_SUBTLE)
        .value_text(summary.clone())
        .build(kit)
        .label(format!("Download progress for {}", d.display_name()))
        .key(format!("download-bar-{}", d.download_id));

    let cancel_btn = cancel_download_button(
        kit,
        state,
        d.download_id,
        d.status.is_active() || d.status == crate::domain::DownloadStatus::Failed,
        "download",
    );

    card_box(14.0)
        .key(format!("download-row-{}", d.download_id))
        .gap(8.0)
        .child(
            row()
                .w_full()
                .gap(8.0)
                .items_center()
                .child(
                    super::files::file_link(kit, d.display_name().to_owned(), d.sha256.as_ref())
                        .key(format!("download-file-{}", d.download_id))
                        .grow(1.0)
                        .shrink()
                        .min_w(0.0),
                )
                .child(download_badge(kit, d.status))
                .child(cancel_btn),
        )
        .child(bar)
        .child(
            row()
                .w_full()
                .gap(16.0)
                .flex_wrap()
                .child(text(summary).font(kit.ty.text_small).color(TEXT_MUTED))
                .child(detail_pair(kit, "Sources", d.source_count.to_string()))
                .child(detail_pair(kit, "Peers", d.peers_connected.to_string())),
        )
}

fn torrents_section(kit: &Kit, state: &UiState, data: &DashboardViewData, narrow: bool) -> El {
    let filter = state.filter();
    let query = state.search_query();
    let visible: Vec<&TorrentSummaryItem> = data
        .torrents
        .iter()
        .filter(|t| filter.matches_torrent(t) && t.matches_query(query))
        .collect();

    let heading = section_heading("Torrents", SECTION_STYLE);
    let content = if visible.is_empty() {
        empty_card(
            kit,
            if data.torrents.is_empty() {
                "No torrents tracked"
            } else {
                "No torrents match current filter"
            },
            "torrents-empty",
        )
    } else if narrow {
        col().key("torrents-list").w_full().gap(12.0).children(
            visible
                .into_iter()
                .map(|t| torrent_compact_card(kit, state, t)),
        )
    } else {
        let len = visible.len();
        col()
            .key("torrents-table")
            .w_full()
            .radius(8.0)
            .fill(BG_CARD)
            .border(1.0, BORDER_SUBTLE)
            .child(torrent_table_header(kit))
            .child(Divider::horizontal().build(kit))
            .children(
                visible
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| torrent_table_row(kit, state, t, i + 1 < len)),
            )
    };

    col()
        .key("torrents-section")
        .w_full()
        .gap(12.0)
        .child(heading)
        .child(content)
}

fn torrent_table_header(kit: &Kit) -> El {
    let th = |label: &'static str, weight: f32| {
        el().grow(weight)
            .shrink()
            .min_w(0.0)
            .child(text(label).font(kit.ty.text_small_medium).color(TEXT_MUTED))
    };
    row()
        .key("torrents-head")
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(th("Name", 2.5))
        .child(th("State", 1.0))
        .child(th("Progress", 1.4))
        .child(th("Pieces", 0.9))
        .child(th("Uploaded", 0.9))
        .child(th("Peers", 0.6))
        .child(th("Files", 1.4))
        .child(th("Actions", 0.9))
}

fn torrent_table_row(kit: &Kit, state: &UiState, t: &TorrentSummaryItem, show_border: bool) -> El {
    let (files_text, files_empty) = t.files_summary();
    let hash = t.info_hash.clone();
    let name_link = Link::new(t.name.clone())
        .color(ACCENT_BLUE)
        .truncate()
        .href(t.info_hash.detail_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_torrent(hash.clone(), tx);
        })
        .build(kit)
        .key(format!("torrent-link-{}", t.info_hash.full()));

    let (fraction, pct_text) = t.progress();
    let progress_cell = col()
        .w_full()
        .gap(3.0)
        .child(
            Progress::new(Some(fraction))
                .height(6.0)
                .color(PROGRESS_BLUE)
                .track_color(BG_SUBTLE)
                .value_text(pct_text.clone())
                .build(kit)
                .label(format!("Progress for {}", t.name)),
        )
        .child(text(pct_text).font(kit.ty.text_small).color(TEXT_MUTED));

    let action_cell = if t.can_cancel_magnet() {
        cancel_magnet_button(
            kit,
            state,
            &t.info_hash,
            t.status == TorrentStatus::Failed,
            ControlSize::Small,
        )
    } else {
        match torrent_transfer_button(
            kit,
            state,
            &t.info_hash,
            t.can_stop(),
            t.can_start(),
            ControlSize::Small,
        ) {
            Some(btn) => btn,
            None => text("\u{2014}").font(kit.ty.text_small).color(TEXT_FAINT),
        }
    };

    let mut name_cell = row()
        .w_full()
        .gap(6.0)
        .items_center()
        .child(el().grow(1.0).shrink().min_w(0.0).child(name_link));
    if let Some(vbadge) = version_badge(kit, t.meta_version) {
        name_cell = name_cell.child(vbadge);
    }

    let mut r = row()
        .key(format!("torrent-row-{}", t.info_hash.full()))
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(el().grow(2.5).shrink().min_w(0.0).child(name_cell))
        .child(el().grow(1.0).shrink().min_w(0.0).child(state_badge(
            kit,
            t.status,
            t.has_active_downloads(),
        )))
        .child(el().grow(1.4).shrink().min_w(0.0).child(progress_cell))
        .child(
            el().grow(0.9).shrink().min_w(0.0).child(
                text(t.pieces.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.9).shrink().min_w(0.0).child(
                text(t.uploaded.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.6).shrink().min_w(0.0).child(
                text(t.peer_count.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(1.4).shrink().min_w(0.0).child(
                text(files_text)
                    .font(kit.ty.text_small)
                    .color(if files_empty { TEXT_FAINT } else { TEXT_BODY })
                    .truncate(),
            ),
        )
        .child(el().grow(0.9).shrink().min_w(0.0).child(action_cell));
    if show_border {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], BORDER_ROW);
    }
    r
}

fn torrent_compact_card(kit: &Kit, state: &UiState, t: &TorrentSummaryItem) -> El {
    let (files_text, files_empty) = t.files_summary();
    let hash = t.info_hash.clone();
    let name_link = Link::new(t.name.clone())
        .color(ACCENT_BLUE)
        .wrap()
        .href(t.info_hash.detail_path())
        .on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.open_torrent(hash.clone(), tx);
        })
        .build(kit)
        .key(format!("torrent-link-{}", t.info_hash.full()));

    let mut card_header = row()
        .w_full()
        .gap(8.0)
        .items_center()
        .child(el().grow(1.0).shrink().min_w(0.0).child(name_link));
    if let Some(vbadge) = version_badge(kit, t.meta_version) {
        card_header = card_header.child(vbadge);
    }
    card_header = card_header.child(state_badge(kit, t.status, t.has_active_downloads()));

    let (fraction, pct_text) = t.progress();
    let mut card = card_box(14.0)
        .key(format!("torrent-row-{}", t.info_hash.full()))
        .gap(8.0)
        .child(card_header)
        .child(
            Progress::new(Some(fraction))
                .height(6.0)
                .color(PROGRESS_BLUE)
                .track_color(BG_SUBTLE)
                .value_text(pct_text.clone())
                .build(kit)
                .label(format!("Progress for {}", t.name)),
        )
        .child(
            row()
                .w_full()
                .gap(12.0)
                .flex_wrap()
                .child(
                    text(format!("{pct_text} · Pieces {}", t.pieces))
                        .font(kit.ty.text_small)
                        .color(TEXT_MUTED),
                )
                .child(
                    text(format!("Uploaded {}", t.uploaded))
                        .font(kit.ty.text_small)
                        .color(TEXT_MUTED),
                )
                .child(
                    text(format!("Peers {}", t.peer_count))
                        .font(kit.ty.text_small)
                        .color(TEXT_MUTED),
                )
                .child(
                    text(files_text)
                        .font(kit.ty.text_small)
                        .color(if files_empty { TEXT_FAINT } else { TEXT_BODY }),
                ),
        );
    if t.can_cancel_magnet() {
        card = card.child(row().child(cancel_magnet_button(
            kit,
            state,
            &t.info_hash,
            t.status == TorrentStatus::Failed,
            ControlSize::Small,
        )));
    } else if let Some(btn) = torrent_transfer_button(
        kit,
        state,
        &t.info_hash,
        t.can_stop(),
        t.can_start(),
        ControlSize::Small,
    ) {
        card = card.child(row().child(btn));
    }
    card
}

fn files_section(kit: &Kit, state: &UiState, data: &DashboardViewData, narrow: bool) -> El {
    if data.files.is_empty() && data.stats.matched_files() > 0 {
        return Link::new(format!(
            "Browse files · {} matched",
            data.stats.matched_files()
        ))
        .href("/files")
        .on_press(|s: &mut UiState, tx: &mut Tx| {
            s.navigate(crate::domain::Route::Files, true, tx);
        })
        .build(kit);
    }
    let filter = state.filter();
    let query = state.search_query();
    let visible: Vec<&ManagedFileItem> = data
        .files
        .iter()
        .filter(|f| filter.matches_file(f) && f.matches_query(query))
        .collect();

    let heading = section_heading(format!("Matched Files ({})", visible.len()), SECTION_STYLE);
    let content = if visible.is_empty() {
        empty_card(
            kit,
            if data.files.is_empty() {
                "No files matched to a v1 or v2 torrent yet"
            } else {
                "No matched files match current filter"
            },
            "files-empty",
        )
    } else if narrow {
        col().key("files-list").w_full().gap(12.0).children(
            visible
                .into_iter()
                .map(|f| file_compact_card(kit, state, f)),
        )
    } else {
        let len = visible.len();
        col()
            .key("files-table")
            .w_full()
            .radius(8.0)
            .fill(BG_CARD)
            .border(1.0, BORDER_SUBTLE)
            .child(files_table_header(kit))
            .child(Divider::horizontal().build(kit))
            .children(
                visible
                    .into_iter()
                    .enumerate()
                    .map(|(i, f)| file_table_row(kit, state, f, i + 1 < len)),
            )
    };

    col()
        .key("files-section")
        .w_full()
        .gap(12.0)
        .child(heading)
        .child(content)
}

fn files_table_header(kit: &Kit) -> El {
    let th = |label: &'static str, weight: f32| {
        el().grow(weight)
            .shrink()
            .min_w(0.0)
            .child(text(label).font(kit.ty.text_small_medium).color(TEXT_MUTED))
    };
    row()
        .key("files-head")
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(th("ID", 0.45))
        .child(th("Size", 0.75))
        .child(th("Status", 0.85))
        .child(th("Disk Paths", 2.1))
        .child(th("Matched Torrents", 2.1))
        .child(th("Actions", 2.0))
}

fn file_row_status_badge(kit: &Kit, f: &ManagedFileItem) -> El {
    if f.paused {
        file_status_badge(kit, true)
    } else if f.is_partial() {
        Badge::new("Partial swarm")
            .variant(BadgeVariant::Warning)
            .non_live()
            .build(kit)
    } else {
        file_status_badge(kit, false)
    }
}

fn file_table_row(kit: &Kit, state: &UiState, f: &ManagedFileItem, show_border: bool) -> El {
    let paths_el = col()
        .w_full()
        .gap(4.0)
        .child(super::files::file_link(
            kit,
            f.display_name(),
            f.sha256.as_ref(),
        ))
        .child(file_paths_list(kit, &f.paths));
    let torrents_el = torrent_pills(kit, f.id, f.paused, &f.torrents);
    let actions_el = file_action_buttons(kit, state, f);

    let mut r = row()
        .key(format!("file-row-{}", f.id))
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(
            el().grow(0.45).shrink().min_w(0.0).child(
                text(f.id.to_string())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.75).shrink().min_w(0.0).child(
                text(f.size.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.85)
                .shrink()
                .min_w(0.0)
                .child(file_row_status_badge(kit, f)),
        )
        .child(el().grow(2.1).shrink().min_w(0.0).child(paths_el))
        .child(el().grow(2.1).shrink().min_w(0.0).child(torrents_el))
        .child(el().grow(2.0).shrink().min_w(0.0).child(actions_el));
    if show_border {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], BORDER_ROW);
    }
    r
}

fn file_compact_card(kit: &Kit, state: &UiState, f: &ManagedFileItem) -> El {
    card_box(14.0)
        .key(format!("file-row-{}", f.id))
        .gap(8.0)
        .child(
            row()
                .w_full()
                .gap(8.0)
                .items_center()
                .child(
                    text(format!("#{}", f.id))
                        .font(kit.ty.text_small_medium.mono())
                        .color(TEXT_PRIMARY),
                )
                .child(
                    text(f.size.to_string())
                        .font(kit.ty.text_small)
                        .color(TEXT_MUTED),
                )
                .child(file_row_status_badge(kit, f)),
        )
        .child(super::files::file_link(
            kit,
            f.display_name(),
            f.sha256.as_ref(),
        ))
        .child(file_paths_list(kit, &f.paths))
        .child(torrent_pills(kit, f.id, f.paused, &f.torrents))
        .child(file_action_buttons(kit, state, f))
}

fn file_paths_list(kit: &Kit, paths: &[String]) -> El {
    if paths.is_empty() {
        return text("none").font(kit.ty.text_small).color(TEXT_FAINT);
    }
    col()
        .w_full()
        .min_w(0.0)
        .gap(2.0)
        .children(paths.iter().map(|p| {
            text(p.clone())
                .font(kit.ty.text_small.mono())
                .color(TEXT_BODY)
                .truncate()
                .w_full()
        }))
}

fn torrent_pills(
    kit: &Kit,
    file_id: crate::domain::FileId,
    paused: bool,
    torrents: &[TorrentRefItem],
) -> El {
    if torrents.is_empty() {
        return text("none").font(kit.ty.text_small).color(TEXT_FAINT);
    }
    col()
        .w_full()
        .min_w(0.0)
        .gap(6.0)
        .children(torrents.iter().map(|tr| {
            let hash = tr.info_hash.clone();
            let link = Link::new(tr.name.clone())
                .font(kit.ty.text_small)
                .color(ACCENT_BLUE)
                .underline(LinkUnderline::None)
                .truncate()
                .href(tr.info_hash.detail_path())
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.open_torrent(hash.clone(), tx);
                })
                .build(kit)
                .label(tr.accessible_label());
            let mut pill_row = row()
                .key(format!(
                    "file-{file_id}-torrent-{}-{}",
                    tr.info_hash.full(),
                    tr.file_index
                ))
                .w_full()
                .gap(6.0)
                .items_center()
                .flex_wrap()
                .child(
                    el().px(8.0)
                        .py(2.0)
                        .radius(4.0)
                        .fill(BG_BLUE_PILL)
                        .child(link),
                );
            if let Some(vbadge) = version_badge(kit, tr.meta_version) {
                pill_row = pill_row.child(vbadge);
            }
            if let Some(cbadge) = completeness_badge(kit, tr.pieces, paused) {
                pill_row = pill_row.child(cbadge);
            }
            pill_row
        }))
}

pub(super) fn file_action_buttons(kit: &Kit, state: &UiState, f: &ManagedFileItem) -> El {
    let pause_btn = pause_resume_button(kit, state, f.id, f.paused, "file");

    let detach_action = ActionKind::DetachFile(f.id);
    let detach_pending = state.is_action_pending(&detach_action.key());
    let detach_skin = ButtonSkin::for_variant(kit, ButtonVariant::Warning)
        .fill(BG_WARN_BTN)
        .ink(TEXT_WARN)
        .icon(TEXT_WARN);

    let unregister_action = ActionKind::UnregisterFile(f.id);
    let unregister_pending = state.is_action_pending(&unregister_action.key());
    let unregister_skin = ButtonSkin::for_variant(kit, ButtonVariant::Danger)
        .fill(BG_DANGER_BTN)
        .ink(TEXT_DANGER)
        .icon(TEXT_DANGER);

    let file_id = f.id;
    let detach_btn = Button::new(if detach_pending {
        "Detaching\u{2026}"
    } else {
        "Detach"
    })
    .control_size(ControlSize::Small)
    .skin(detach_skin)
    .disabled(detach_pending)
    .on_press(move |s: &mut UiState| {
        s.trigger_action(ActionKind::DetachFile(file_id));
    })
    .build(kit)
    .key(format!("detach-file-{file_id}"));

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
    .key(format!("unregister-file-{file_id}"));

    row()
        .gap(6.0)
        .flex_wrap()
        .child(pause_btn)
        .child(detach_btn)
        .child(unregister_btn)
}
