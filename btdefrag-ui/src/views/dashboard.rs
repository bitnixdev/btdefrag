use rune::{Cx, El, Tx, col, el, row, text};
use rune_kit_core::{
    Button, ButtonSkin, ButtonVariant, CalloutVariant, ControlSize, Divider, Kit, Link,
    LinkUnderline,
};

use crate::domain::{
    ActionKind, DashboardViewData, ManagedFileItem, TorrentRefItem, TorrentSummaryItem,
};
use crate::state::{LoadState, UiState};
use crate::views::{
    ACCENT_BLUE, BG_BLUE_PILL, BG_CARD, BG_DANGER_BTN, BG_WARN_BTN, BORDER_ROW, BORDER_SUBTLE,
    SECTION_STYLE, STAT_VALUE_STYLE, TEXT_BODY, TEXT_DANGER, TEXT_FAINT, TEXT_MUTED, TEXT_PRIMARY,
    TEXT_WARN, TITLE_STYLE, View, card_box, empty_card, loading_card, section_heading, state_badge,
    status_callout,
};

/// Dashboard page displaying daemon summary stats, tracked torrents, and managed files.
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
        let header = col()
            .key("dashboard-header")
            .w_full()
            .gap(4.0)
            .child(text("btdefrag").font(TITLE_STYLE).color(TEXT_PRIMARY))
            .child(
                text("BitTorrent deduplication daemon")
                    .font(kit.ty.body)
                    .color(TEXT_FAINT),
            );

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
            LoadState::Ready(data) => col()
                .key("dashboard-ready")
                .w_full()
                .gap(28.0)
                .child(stats_row(kit, data, narrow))
                .child(torrents_section(kit, data, narrow))
                .child(files_section(kit, state, data, narrow)),
        };

        col()
            .key("dashboard-view")
            .w_full()
            .gap(24.0)
            .child(header)
            .child(body)
    }
}

fn stats_placeholder(kit: &Kit, narrow: bool) -> El {
    let cards = ["managed files", "tracked torrents", "seeding"]
        .into_iter()
        .map(|label| stat_card(kit, "\u{2014}".to_owned(), label));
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
            .map(|(value, label)| stat_card(kit, value, label)),
    )
}

fn stat_card(kit: &Kit, value: String, label: &'static str) -> El {
    card_box(16.0)
        .grow(1.0)
        .shrink()
        .gap(4.0)
        .child(text(value).font(STAT_VALUE_STYLE).color(TEXT_PRIMARY))
        .child(text(label).font(kit.ty.text_small).color(TEXT_MUTED))
}

fn torrents_section(kit: &Kit, data: &DashboardViewData, narrow: bool) -> El {
    let heading = section_heading("Torrents", SECTION_STYLE);
    let content = if data.torrents.is_empty() {
        empty_card(kit, "No torrents tracked", "torrents-empty")
    } else if narrow {
        col()
            .key("torrents-list")
            .w_full()
            .gap(12.0)
            .children(data.torrents.iter().map(|t| torrent_compact_card(kit, t)))
    } else {
        col()
            .key("torrents-table")
            .w_full()
            .radius(8.0)
            .fill(BG_CARD)
            .border(1.0, BORDER_SUBTLE)
            .child(torrent_table_header(kit))
            .child(Divider::horizontal().build(kit))
            .children(
                data.torrents
                    .iter()
                    .enumerate()
                    .map(|(i, t)| torrent_table_row(kit, t, i + 1 < data.torrents.len())),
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
        .child(th("Name", 3.0))
        .child(th("State", 1.1))
        .child(th("Pieces", 1.0))
        .child(th("Uploaded", 1.0))
        .child(th("Peers", 0.7))
        .child(th("Files", 1.6))
}

fn torrent_table_row(kit: &Kit, t: &TorrentSummaryItem, show_border: bool) -> El {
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

    let mut r = row()
        .key(format!("torrent-row-{}", t.info_hash.full()))
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(el().grow(3.0).shrink().min_w(0.0).child(name_link))
        .child(
            el().grow(1.1)
                .shrink()
                .min_w(0.0)
                .child(state_badge(kit, t.status)),
        )
        .child(
            el().grow(1.0).shrink().min_w(0.0).child(
                text(t.pieces.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(1.0).shrink().min_w(0.0).child(
                text(t.uploaded.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.7).shrink().min_w(0.0).child(
                text(t.peer_count.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(1.6).shrink().min_w(0.0).child(
                text(files_text)
                    .font(kit.ty.text_small)
                    .color(if files_empty { TEXT_FAINT } else { TEXT_BODY })
                    .truncate(),
            ),
        );
    if show_border {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], BORDER_ROW);
    }
    r
}

fn torrent_compact_card(kit: &Kit, t: &TorrentSummaryItem) -> El {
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

    card_box(14.0)
        .key(format!("torrent-row-{}", t.info_hash.full()))
        .gap(8.0)
        .child(
            row()
                .w_full()
                .gap(8.0)
                .items_center()
                .child(el().grow(1.0).shrink().min_w(0.0).child(name_link))
                .child(state_badge(kit, t.status)),
        )
        .child(
            row()
                .w_full()
                .gap(12.0)
                .flex_wrap()
                .child(
                    text(format!("Pieces {}", t.pieces))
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
        )
}

fn files_section(kit: &Kit, state: &UiState, data: &DashboardViewData, narrow: bool) -> El {
    let heading = section_heading("Managed Files", SECTION_STYLE);
    let content = if data.files.is_empty() {
        empty_card(kit, "No managed files", "files-empty")
    } else if narrow {
        col()
            .key("files-list")
            .w_full()
            .gap(12.0)
            .children(data.files.iter().map(|f| file_compact_card(kit, state, f)))
    } else {
        col()
            .key("files-table")
            .w_full()
            .radius(8.0)
            .fill(BG_CARD)
            .border(1.0, BORDER_SUBTLE)
            .child(files_table_header(kit))
            .child(Divider::horizontal().build(kit))
            .children(
                data.files
                    .iter()
                    .enumerate()
                    .map(|(i, f)| file_table_row(kit, state, f, i + 1 < data.files.len())),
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
        .child(th("ID", 0.5))
        .child(th("Size", 0.9))
        .child(th("Paths", 2.8))
        .child(th("Torrents", 1.8))
        .child(th("Actions", 1.8))
}

fn file_table_row(kit: &Kit, state: &UiState, f: &ManagedFileItem, show_border: bool) -> El {
    let paths_el = file_paths_list(kit, &f.paths);
    let torrents_el = torrent_pills(kit, f.id, &f.torrents);
    let actions_el = file_action_buttons(kit, state, f);

    let mut r = row()
        .key(format!("file-row-{}", f.id))
        .w_full()
        .px(16.0)
        .py(12.0)
        .gap(12.0)
        .items_center()
        .child(
            el().grow(0.5).shrink().min_w(0.0).child(
                text(f.id.to_string())
                    .font(kit.ty.text_small.mono())
                    .color(TEXT_BODY),
            ),
        )
        .child(
            el().grow(0.9).shrink().min_w(0.0).child(
                text(f.size.to_string())
                    .font(kit.ty.text_small)
                    .color(TEXT_BODY),
            ),
        )
        .child(el().grow(2.8).shrink().min_w(0.0).child(paths_el))
        .child(el().grow(1.8).shrink().min_w(0.0).child(torrents_el))
        .child(el().grow(1.8).shrink().min_w(0.0).child(actions_el));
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
                ),
        )
        .child(file_paths_list(kit, &f.paths))
        .child(torrent_pills(kit, f.id, &f.torrents))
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

fn torrent_pills(kit: &Kit, file_id: crate::domain::FileId, torrents: &[TorrentRefItem]) -> El {
    if torrents.is_empty() {
        return text("none").font(kit.ty.text_small).color(TEXT_FAINT);
    }
    row()
        .w_full()
        .min_w(0.0)
        .flex_wrap()
        .gap(6.0)
        .children(torrents.iter().map(|tr| {
            let hash = tr.info_hash.clone();
            let link = Link::new(tr.info_hash.short().to_owned())
                .font(kit.ty.text_small.mono())
                .color(ACCENT_BLUE)
                .underline(LinkUnderline::None)
                .href(tr.info_hash.detail_path())
                .on_press(move |s: &mut UiState, tx: &mut Tx| {
                    s.open_torrent(hash.clone(), tx);
                })
                .build(kit)
                .label(tr.accessible_label());
            el().key(format!("file-{file_id}-torrent-{}", tr.info_hash.full()))
                .px(8.0)
                .py(2.0)
                .radius(4.0)
                .fill(BG_BLUE_PILL)
                .child(link)
        }))
}

fn file_action_buttons(kit: &Kit, state: &UiState, f: &ManagedFileItem) -> El {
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
        .child(detach_btn)
        .child(unregister_btn)
}
