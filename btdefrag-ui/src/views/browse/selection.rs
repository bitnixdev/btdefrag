//! Select original torrent indices independently of the open inspector.
use super::*;
use crate::domain::{DownloadId, DownloadStatus};
use crate::views::actions;
use btdefrag_web_types::{BrowseDownload, BrowseEntryKind, BrowseMember, BrowseTorrent};
use rune::Color;
use rune_kit_core::Checkbox;

fn download_size(d: &BrowseDownload, m: &BrowseMember) -> i64 {
    if d.target_size > 0 {
        d.target_size
    } else {
        m.size
    }
}

fn restriction(kind: BrowseEntryKind) -> Option<(&'static str, &'static str)> {
    match kind {
        BrowseEntryKind::File => None,
        BrowseEntryKind::Symlink => Some(("Symbolic link", "Downloads skip symbolic links.")),
        BrowseEntryKind::Unknown => Some((
            "Type unknown",
            "Register the torrent again to restore this entry’s file type.",
        )),
    }
}

pub(super) struct Choices<'a> {
    state: &'a UiState,
    hash: &'a str,
    kit: &'a Kit,
    busy: bool,
}

impl<'a> Choices<'a> {
    pub(super) fn new(state: &'a UiState, torrent: &'a BrowseTorrent, kit: &'a Kit) -> Self {
        let hash = &torrent.info_hash;
        Self {
            state,
            hash,
            kit,
            busy: state.selection_busy(hash),
        }
    }

    fn checkbox(&self, checked: bool, mixed: bool, title: String, index: Option<i32>) -> El {
        let hash = self.hash.to_owned();
        Checkbox::new(checked)
            .indeterminate(mixed)
            .label(title)
            .hide_label()
            .aria_disabled(self.busy)
            .on_toggle(move |s: &mut UiState| s.toggle_selection(&hash, index))
            .build(self.kit)
            .size(38., 34.)
            .justify_center()
    }

    fn download(&self, title: &str, index: Option<i32>, enabled: bool) -> El {
        let hash = self.hash.to_owned();
        let pending = self
            .state
            .is_action_pending(&InfoHashHex::new(&hash).download_key());
        actions::submit(
            if pending { "Starting…" } else { title },
            enabled && !self.busy,
            move |s: &mut UiState| s.download_files(&hash, index),
        )
    }

    pub(super) fn toolbar(&self, rows: &[BrowseMember], p: Palette, w: f32) -> Option<El> {
        let selection = self.state.selection();
        let n = selection.len();
        let eligible = rows.iter().filter(|m| selection.eligible(m));
        let available = eligible.clone().count();
        if n == 0 && available == 0 {
            return None;
        }
        let checked = eligible.filter(|m| selection.checked(m.index)).count();
        let mut bar = row()
            .key("download-toolbar")
            .w_full()
            .h(41.)
            .pr(12.)
            .items_center()
            .border_sides([0., 0., 1., 0.], p.line)
            .fill(if n > 0 { p.selected } else { p.base });
        if available > 0 {
            let all = checked == available;
            let title = if all { "Deselect page" } else { "Select page" };
            let hash = self.hash.to_owned();
            let checkbox = Checkbox::new(all)
                .indeterminate(checked > 0 && !all)
                .label(format!("{title} for download"))
                .aria_disabled(self.busy)
                .on_toggle(move |s: &mut UiState| s.toggle_selection(&hash, None));
            let control = if w >= 415. || n == 0 {
                checkbox
                    .content(label(title, STRONG, p.accent))
                    .gap(11.)
                    .build(self.kit)
                    .pl(11.)
            } else {
                checkbox
                    .hide_label()
                    .build(self.kit)
                    .w(38.)
                    .justify_center()
            };
            bar = bar.child(control.key("select-page").h(38.));
        } else {
            bar = bar.pl(12.);
        }
        let mut summary = if n == 0 {
            format!("{} available", number(available))
        } else {
            format!("{} selected", number(n))
        };
        if n > 0 && w >= 540. {
            summary.push_str(&format!(" · {}", ByteSize::new(selection.size())));
        }
        let status = if n > 0 {
            let hash = self.hash.to_owned();
            action(row().min_w(0.).h(29.).items_center().gap(2.), p)
                .label(format!("Review {} selected", number(n)))
                .key("review-selection")
                .disabled(self.busy)
                .child(clipped(summary, STRONG, p.accent))
                .child(icon(&NEXT, 14.).color(p.accent))
                .on_press(move |s: &mut UiState| s.review_selection(&hash))
        } else {
            clipped(summary, CAPTION, p.dim)
                .role("status")
                .key("selection-count")
        };
        bar = bar
            .child(
                status
                    .ml(if w >= 415. || n == 0 { 12. } else { 0. })
                    .shrink(),
            )
            .child(el().grow(1.));
        if n > 0 {
            let hash = self.hash.to_owned();
            bar = bar.child(
                actions::control("Clear", p.accent, !self.busy, move |s: &mut UiState| {
                    s.clear_selection(&hash)
                })
                .key("clear-selection")
                .label("Clear selection")
                .mr(6.),
            );
        }
        Some(
            bar.child(
                self.download("Download", None, n > 0)
                    .key("download-selected")
                    .label(format!(
                        "Download {} selected {}",
                        number(n),
                        if n == 1 { "file" } else { "files" }
                    ))
                    .help("Download checked files across pages of this torrent")
                    .help_above(),
            ),
        )
    }

    pub(super) fn entry(
        &self,
        m: &BrowseMember,
        mut item: El,
        subset: MemberFilter,
        p: Palette,
        w: f32,
        ink: Color,
    ) -> El {
        let index = m.index;
        let hash = self.hash.to_owned();
        let selection = self.state.selection();
        let checked = selection.checked(index);
        let mut body = row().w_full().h(56.).items_center();
        if selection.eligible(m) {
            body = body.child(
                self.checkbox(checked, false, format!("Select {}", m.path), Some(index))
                    .key(format!("select-{index}"))
                    .h(55.),
            );
            if checked {
                item = item.fill(p.selected);
            }
        } else {
            body = body.child(
                row()
                    .size(38., 56.)
                    .items_center()
                    .justify_center()
                    .child(icon(&FILE, 16.).color(p.accent)),
            );
        }
        let width = if w >= 510. { 65. } else { 0. };
        let progress = match &m.download {
            Some(d) => download_meter(d.bytes_verified, download_size(d, m), width, p),
            None => coverage(m.have_pieces, m.total_pieces, p, width),
        };
        let title = row()
            .w_full()
            .h(31.)
            .items_center()
            .gap(9.)
            .child(clipped(&m.path, NAME, ink).truncate_middle().grow(1.))
            .child(label(ByteSize::new(m.size).to_string(), NUM, p.dim))
            .child(progress);
        let mut line = row().w_full().h(21.).items_center().gap(7.);
        if let Some(d) = &m.download {
            line = line
                .child(label(
                    DownloadStatus::parse(&d.state).label(),
                    STRONG,
                    p.accent,
                ))
                .child(clipped(
                    format!("{} verified", ByteSize::new(d.bytes_verified)),
                    CAPTION,
                    p.dim,
                ));
        } else if let Some((title, _)) = restriction(m.kind) {
            line = line.child(label(title, STRONG, p.dim));
        } else if m.file.is_some() {
            line = line.child(label("Empty file", CAPTION, p.dim));
        } else if selection.eligible(m) {
            line = line.child(label("Unbound", STRONG, p.warn)).child(clipped(
                "No file linked",
                CAPTION,
                p.dim,
            ));
        } else {
            line = line.child(label("Starting…", STRONG, p.accent));
        }
        if contents::filters_by_piece(subset) {
            line = line.child(el().grow(1.).key("pieces-spacer")).child(
                label(
                    format!("{} pieces", PieceRatio::new(m.have_pieces, m.total_pieces)),
                    NUM,
                    p.dim,
                )
                .key("piece-count"),
            );
        }
        let content = action(flex().h_full().pr(13.), p)
            .key(format!("member-{index}"))
            .label(format!("Inspect {}", m.path))
            .child(title)
            .child(line)
            .on_press(move |s: &mut UiState| s.inspect_entry(&hash, index));
        item.child(body.child(content))
    }

    pub(super) fn review(&self, p: Palette) -> El {
        let selection = self.state.selection();
        let indices = std::sync::Arc::new(selection.indices());
        let keys = indices.clone();
        let hash = self.hash.to_owned();
        let busy = self.busy;
        let rows = col()
            .w_full()
            .growth(rune::GrowthSpec::default())
            .virtual_rows(
                indices.len(),
                54.,
                move |_: &UiState, i| format!("chosen-{}", keys[i]).into(),
                move |s: &UiState, i| {
                    let index = indices[i];
                    let Some((path, size)) = s.selection().file(index) else {
                        return el();
                    };
                    let hash = hash.clone();
                    row()
                        .w_full()
                        .items_center()
                        .px(12.)
                        .py(8.)
                        .gap(6.)
                        .border_sides([0., 0., 1., 0.], p.line)
                        .child(
                            col()
                                .grow(1.)
                                .shrink()
                                .min_w(0.)
                                .gap(4.)
                                .child(label(path, BODY, p.ink).w_full().wrap_anywhere())
                                .child(label(
                                    format!("#{}  ·  {}", index, ByteSize::new(size)),
                                    NUM,
                                    p.dim,
                                )),
                        )
                        .child(
                            actions::control("Remove", p.accent, !busy, move |s: &mut UiState| {
                                s.remove_choice(&hash, index)
                            })
                            .key(format!("remove-choice-{index}"))
                            .label(format!("Remove {path} from selection")),
                        )
                },
            );
        flex()
            .key("selection-review")
            .w_full()
            .child(
                col()
                    .w_full()
                    .px(14.)
                    .py(12.)
                    .gap(10.)
                    .fill(p.chrome)
                    .child(
                        row()
                            .w_full()
                            .items_center()
                            .gap(6.)
                            .child(label("Selected files", TITLE, p.ink))
                            .child(el().grow(1.))
                            .child(label(
                                ByteSize::new(selection.size()).to_string(),
                                NUM,
                                p.dim,
                            )),
                    )
                    .child(
                        self.download(
                            &format!("Download {}", count(selection.len() as i64, "file")),
                            None,
                            true,
                        )
                        .key("download-reviewed"),
                    ),
            )
            .child(separator(p))
            .child(
                flex()
                    .w_full()
                    .key("review-rows")
                    .scroll(Default::default())
                    .child(rows),
            )
    }

    pub(super) fn inspector(&self, m: &BrowseMember, p: Palette) -> El {
        let panel = flex()
            .w_full()
            .key(format!("entry-{}", m.index))
            .scroll(Default::default())
            .child(
                col()
                    .w_full()
                    .fill(p.chrome)
                    .px(14.)
                    .py(13.)
                    .gap(8.)
                    .child(
                        row()
                            .w_full()
                            .items_center()
                            .gap(8.)
                            .child(label("FILE", SMALL, p.dim))
                            .child(if let Some(d) = &m.download {
                                label(DownloadStatus::parse(&d.state).label(), STRONG, p.accent)
                            } else if let Some((title, _)) = restriction(m.kind) {
                                label(title, STRONG, p.dim)
                            } else if m.file.is_some() {
                                label("Linked", STRONG, p.accent)
                            } else {
                                label("Unbound", STRONG, p.warn)
                            })
                            .child(el().grow(1.))
                            .child(label(format!("#{}", m.index), NUM, p.dim)),
                    )
                    .child(
                        label(filename(&m.path), TITLE, p.ink)
                            .w_full()
                            .wrap_anywhere()
                            .selectable(true),
                    )
                    .child(
                        row()
                            .w_full()
                            .items_center()
                            .gap(8.)
                            .child(label(ByteSize::new(m.size).to_string(), NUM, p.ink))
                            .child(label(
                                format!(
                                    "{} pieces",
                                    PieceRatio::new(m.have_pieces, m.total_pieces)
                                ),
                                CAPTION,
                                p.dim,
                            )),
                    ),
            )
            .child(separator(p));
        let mut body = col()
            .w_full()
            .px(14.)
            .py(14.)
            .gap(9.)
            .child(
                row()
                    .w_full()
                    .items_center()
                    .gap(6.)
                    .child(label("TORRENT PATH", SMALL, p.dim))
                    .child(actions::copy(self.kit, "path", &m.path, p).key("copy-entry-path")),
            )
            .child(
                label(&m.path, BODY, p.ink)
                    .w_full()
                    .wrap_anywhere()
                    .selectable(true),
            );
        if let Some(d) = &m.download {
            let size = download_size(d, m);
            let verified = crate::domain::ProgressRatio::new(d.bytes_verified, size);
            body = body
                .child(label("DESTINATION", SMALL, p.dim).mt(6.))
                .child(
                    label(&d.target_path, BODY, p.ink)
                        .w_full()
                        .wrap_anywhere()
                        .selectable(true),
                )
                .child(
                    label(
                        format!(
                            "{} received · {} of {} verified · {}",
                            ByteSize::new(d.bytes_downloaded),
                            ByteSize::new(d.bytes_verified),
                            ByteSize::new(size),
                            count(i64::from(d.peers_connected), "peer")
                        ),
                        CAPTION,
                        p.dim,
                    )
                    .w_full()
                    .wrap(),
                )
                .child(crate::views::progress(
                    self.kit,
                    verified.fraction(),
                    &verified.summary(),
                    format!("Verified download for {}", m.path),
                    p.accent,
                ))
                .child(actions::cancel_download(
                    self.state,
                    DownloadId::new(d.id),
                    !self.busy,
                    "entry",
                ));
        } else if let Some((_, reason)) = restriction(m.kind) {
            body = body.child(label(reason, BODY, p.dim).w_full().wrap());
        } else if m.file.is_some() {
            body = body.child(label("Empty file", BODY, p.dim));
        } else if self.state.selection().eligible(m) {
            body = body
                .child(
                    self.download("Download file", Some(m.index), true)
                        .key("download-entry"),
                )
                .child(
                    label(
                        "Check files in the list to download several together.",
                        CAPTION,
                        p.dim,
                    )
                    .w_full()
                    .wrap(),
                );
        } else {
            body = body.child(label("Starting…", STRONG, p.accent));
        }
        panel.child(body)
    }
}
