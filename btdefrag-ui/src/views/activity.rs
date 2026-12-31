use super::*;
use crate::domain::{
    ActivityViewData, DownloadItem, InfoHashHex, TorrentStatus, TorrentSummaryItem,
};
use crate::state::DownloadFilter;
use btdefrag_web_types::{UploadActivity, UploadPhase};

mod composer;

/// Downloads and pending magnets share a filter. Scans always stay visible.
#[derive(Default)]
pub struct ActivityView;

impl ActivityView {
    pub fn new() -> Self {
        Self
    }
}

impl View for ActivityView {
    fn element(&self, state: &UiState, cx: &mut Cx<UiState>, kit: &Kit) -> El {
        let p = Palette::browse();
        let w = width(cx);
        let mut main = col().key("activity-view").w_full();
        if w < 560. {
            main = main.child(
                row()
                    .w_full()
                    .px(10.)
                    .py(8.)
                    .child(navigation::tools(state.composer(), p)),
            );
        }
        if let Some(form) = composer::form(kit, state) {
            main = main.child(form);
        }
        let body = match state.activity() {
            LoadState::Idle | LoadState::Loading => loading(kit, "Loading activity…").py(24.),
            LoadState::Unavailable(msg) => retry_notice("Daemon unavailable", msg, p.warn),
            LoadState::NotFound(msg) => retry_notice("Not found", msg, p.warn),
            LoadState::Error(msg) => retry_notice("Failed to load activity", msg, p.bad),
            LoadState::Ready(data) => {
                let mut aside = col()
                    .w_full()
                    .child(
                        band("Directory scans")
                            .key("activity-scans")
                            .focusable(true),
                    )
                    .child(scans::status(kit, state, data.scan.as_ref()));
                if !data.unfinished_scans.runs.is_empty() || state.later_scans() {
                    aside = aside.child(scans::unfinished(
                        state,
                        data.has_active_scan(),
                        &data.unfinished_scans,
                    ));
                }
                if !data.uploads.is_empty() {
                    main = main.child(uploads(&data.uploads));
                }
                main = main
                    .child(downloads(kit, state, data, w))
                    .child(magnets(state, data));
                return columns(w, main, aside);
            }
        };
        scroll().child(main.child(body))
    }
}

fn uploads(jobs: &[UploadActivity]) -> El {
    let p = Palette::browse();
    let mut list = col().w_full().max_h(330.).scroll(Default::default());
    for job in jobs {
        let (phase, ink) = match job.phase {
            UploadPhase::Queued => ("Queued for matching", p.dim),
            UploadPhase::Matching => ("Matching local files…", p.accent),
            UploadPhase::Waiting => ("Waiting to register…", p.dim),
            UploadPhase::Confirming => ("Confirming matches…", p.accent),
            UploadPhase::Verifying => ("Verifying pieces…", p.accent),
            UploadPhase::Complete => ("Added to library", p.good),
            UploadPhase::Failed(_) => ("Upload failed", p.bad),
        };
        let title = if job.phase == UploadPhase::Complete
            && let Some(hash) = InfoHashHex::parse(&job.info_hash)
        {
            files::link(&job.name, hash.browse()).key(format!("upload-link-{}", job.info_hash))
        } else {
            clipped(&job.name, NAME, p.ink)
                .truncate_middle()
                .max_w_full()
        };
        let mut details = line().child(status(phase, ink));
        if job.checks > 0 {
            details = details.child(label(count(job.checks, "check"), CAPTION, p.dim));
        }
        if let UploadPhase::Failed(message) = &job.phase {
            details = details.child(label(message, BODY, p.dim).max_w_full().wrap_anywhere());
        }
        list = list.child(
            item()
                .key(format!("upload-row-{}", job.info_hash))
                .py(8.)
                .child(
                    row()
                        .w_full()
                        .items_center()
                        .gap(8.)
                        .child(icon(&FILE, 16.).color(p.dim))
                        .child(flex().gap(5.).child(title).child(details)),
                ),
        );
    }
    col()
        .key("uploads-section")
        .w_full()
        .child(list_heading("Uploads", jobs.len()))
        .child(list)
}

fn download_filters(state: &UiState, w: f32) -> El {
    let p = Palette::browse();
    let mut tabs = row().items_center().gap(3.);
    for (filter, title) in [
        (DownloadFilter::All, "All"),
        (DownloadFilter::Active, "Active"),
        (DownloadFilter::Failed, "Failed"),
        (DownloadFilter::Complete, "Complete"),
    ] {
        let selected = filter == state.download_filter();
        let ink = if selected { p.accent } else { p.dim };
        tabs = tabs.child(
            filter_tab(title, selected, ink, w, p)
                .key(format!("downloads-{}", title.to_ascii_lowercase()))
                .on_press(move |s: &mut UiState, tx: &mut Tx| s.filter_downloads(filter, tx)),
        );
    }
    tabs
}

fn downloads(kit: &Kit, state: &UiState, data: &Arc<ActivityViewData>, w: f32) -> El {
    let p = Palette::browse();
    let filter = state.download_filter();
    let query = state.search_query().trim();
    let matches = if query.is_empty() && filter == DownloadFilter::All {
        Matches::default()
    } else {
        Matches::in_rows(&data.downloads, |d| {
            filter.includes(d.status) && d.matches_query(query)
        })
    };
    let visible = matches.len(data.downloads.len());
    let mut header = list_heading("Downloads", visible).child(el().grow(1.));
    let has_scans = data.scan.is_some() || !data.unfinished_scans.runs.is_empty();
    let show_filters = !data.downloads.is_empty() || filter != DownloadFilter::All;
    let inline = w >= 520. || (w >= 410. && !has_scans);
    if show_filters && inline {
        header = header.child(download_filters(state, w));
    }
    if w < TWO_PANES && has_scans {
        header = header.child(button("View scans", p).key("jump-to-scans").on_press(
            |_: &mut UiState, tx: &mut Tx| {
                tx.scroll_key_to("activity-scans", 0.);
                tx.focus("activity-scans", tx.focus_visible());
            },
        ));
    }
    let mut list = col().key("downloads-section").w_full().child(header);
    if show_filters && !inline {
        list = list.child(
            download_filters(state, w)
                .w_full()
                .px(9.)
                .py(4.)
                .fill(p.stripe)
                .border_sides([0., 0., 1., 0.], p.line),
        );
    }
    if visible == 0 {
        return list.child(
            empty(if data.downloads.is_empty() {
                "No downloads"
            } else {
                "No downloads match current filter"
            })
            .key("downloads-empty"),
        );
    }
    let kit = kit.clone();
    list.child(
        snapshot_rows(
            data,
            &matches,
            if w < 560. { 105. } else { 86. },
            |d| &d.downloads,
            |_, d| format!("download-{}", d.download_id),
            move |s, _, _, d| download(&kit, s, d),
        )
        .key("download-rows"),
    )
}

fn download(kit: &Kit, state: &UiState, d: &DownloadItem) -> El {
    let p = Palette::browse();
    let summary = d.progress_summary();
    let name = files::file_link(d.display_name(), d.sha256.as_ref())
        .key(format!("download-file-{}", d.download_id))
        .help(&d.target_path);
    let mut target = flex().gap(3.).child(name);
    if let Some(dir) = d.directory() {
        target = target.child(
            label(dir, CAPTION, p.dim)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        );
    }
    let mut header = row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(icon(&FILE, 16.).color(p.dim))
        .child(target)
        .child(
            actions::copy(kit, "destination", &d.target_path, p)
                .key(format!("copy-destination-{}", d.download_id)),
        );
    if d.status.is_active() || d.status == DownloadStatus::Failed {
        header = header.child(actions::cancel_download(
            state,
            d.download_id,
            true,
            "download",
        ));
    }
    let stats = row()
        .items_center()
        .gap(6.)
        .child(icon(&RELATED, 14.).color(p.dim))
        .child(label(count(d.source_count, "source"), CAPTION, p.dim))
        .child(icon(&PEOPLE, 15.).color(p.dim).ml(4.))
        .child(label(count(d.peers_connected, "peer"), CAPTION, p.dim));
    item()
        .key(format!("download-row-{}", d.download_id))
        .py(9.)
        .child(header)
        .child(
            line()
                .justify_between()
                .child(
                    row()
                        .items_center()
                        .gap(9.)
                        .flex_wrap()
                        .max_w_full()
                        .child(download_status(d.status))
                        .child(label(&summary, NUM, p.dim).wrap()),
                )
                .child(stats),
        )
        .child(
            progress(
                kit,
                d.progress_fraction(),
                &summary,
                format!("Download progress for {}", d.target_path),
                download_ink(d.status),
            )
            .key(format!("download-bar-{}", d.download_id)),
        )
}

fn magnets(state: &UiState, data: &Arc<ActivityViewData>) -> El {
    let query = state.search_query().trim();
    let matches = if query.is_empty() {
        Matches::default()
    } else {
        Matches::in_rows(&data.pending, |m| m.matches_query(query))
    };
    let visible = matches.len(data.pending.len());
    let list = col()
        .key("pending-magnets")
        .w_full()
        .child(list_heading("Magnets", visible));
    if visible == 0 {
        return list.child(
            empty(if data.pending.is_empty() {
                "No pending magnets"
            } else {
                "No matching magnets"
            })
            .key("magnets-empty"),
        );
    }
    list.child(
        snapshot_rows(
            data,
            &matches,
            68.,
            |d| &d.pending,
            |_, m| format!("magnet-{}", m.info_hash.full()),
            |s, _, _, m| magnet(s, m),
        )
        .key("magnet-rows"),
    )
}

fn magnet(state: &UiState, magnet: &TorrentSummaryItem) -> El {
    let p = Palette::browse();
    let hash = &magnet.info_hash;
    let link =
        files::link(&magnet.name, hash.browse()).key(format!("torrent-link-{}", hash.full()));
    let mut details = line().child(status(magnet.status.label(), p.swarm(magnet.status)));
    if let Some(detail) = &magnet.status_detail {
        details = details.child(label(detail, BODY, p.dim).max_w_full().wrap_anywhere());
    }
    item()
        .key(format!("torrent-row-{}", hash.full()))
        .py(9.)
        .child(
            row()
                .w_full()
                .items_center()
                .gap(8.)
                .child(icon(&RELATED, 16.).color(p.dim))
                .child(flex().gap(5.).child(link).child(details))
                .child(actions::cancel_magnet(
                    state,
                    hash,
                    magnet.status == TorrentStatus::Failed,
                )),
        )
}
