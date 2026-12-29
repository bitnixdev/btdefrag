use super::*;
use crate::domain::{ActivityViewData, DownloadItem, TorrentStatus};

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
            main = main.child(row().w_full().px(10.).py(8.).child(navigation::tools(p)));
        }
        if let Some(form) = composer::form(kit, state) {
            main = main.child(form);
        }
        let body = match state.activity() {
            LoadState::Idle | LoadState::Loading => loading(kit, "Loading activity…").py(24.),
            LoadState::Unavailable(msg) => notice("Daemon unavailable", msg, p.warn).role("alert"),
            LoadState::NotFound(msg) => notice("Not found", msg, p.warn).role("alert"),
            LoadState::Error(msg) => notice("Failed to load activity", msg, p.bad).role("alert"),
            LoadState::Ready(data) => {
                let mut aside = col()
                    .w_full()
                    .child(band("Directory scans"))
                    .child(scans::status(kit, state, data.scan.as_ref()));
                if !data.unfinished_scans.runs.is_empty() || state.later_scans() {
                    aside = aside.child(scans::unfinished(
                        state,
                        data.has_active_scan(),
                        &data.unfinished_scans,
                    ));
                }
                main = main
                    .child(downloads(kit, state, data))
                    .child(magnets(state, data));
                return columns(w, main, aside);
            }
        };
        scroll().child(main.child(body))
    }
}

fn downloads(kit: &Kit, state: &UiState, data: &ActivityViewData) -> El {
    let visible: Vec<_> = data
        .downloads
        .iter()
        .filter(|d| d.matches_query(state.search_query()))
        .collect();
    let mut list = col()
        .key("downloads-section")
        .w_full()
        .child(band(format!("Downloads ({})", visible.len())));
    if visible.is_empty() {
        list = list.child(
            empty(if data.downloads.is_empty() {
                "No downloads"
            } else {
                "No downloads match current filter"
            })
            .key("downloads-empty"),
        );
    }
    list.children(visible.into_iter().map(|d| download(kit, state, d)))
}

fn download(kit: &Kit, state: &UiState, d: &DownloadItem) -> El {
    let p = Palette::browse();
    let summary = d.progress_summary();
    let name = files::file_link(d.display_name(), d.sha256.as_ref())
        .key(format!("download-file-{}", d.download_id))
        .help(&d.target_path);
    item()
        .key(format!("download-row-{}", d.download_id))
        .child(
            row()
                .w_full()
                .items_center()
                .gap(8.)
                .child(icon(&FILE, 16.).color(p.dim))
                .child(flex().child(name))
                .child(actions::cancel_download(
                    state,
                    d.download_id,
                    d.status.is_active() || d.status == DownloadStatus::Failed,
                    "download",
                )),
        )
        .child(
            line()
                .child(download_status(d.status))
                .child(label(&summary, NUM, p.dim).wrap())
                .child(fact("Sources", d.source_count))
                .child(fact("Peers", d.peers_connected)),
        )
        .child(
            progress(
                kit,
                d.progress_fraction(),
                &summary,
                format!("Download progress for {}", d.display_name()),
            )
            .key(format!("download-bar-{}", d.download_id)),
        )
}

fn magnets(state: &UiState, data: &ActivityViewData) -> El {
    let p = Palette::browse();
    let visible: Vec<_> = data
        .pending
        .iter()
        .filter(|t| t.matches_query(state.search_query()))
        .collect();
    let mut list = col()
        .key("pending-magnets")
        .w_full()
        .child(band(format!("Magnets ({})", visible.len())));
    if visible.is_empty() {
        return list.child(
            empty(if data.pending.is_empty() {
                "No pending magnets"
            } else {
                "No matching magnets"
            })
            .key("magnets-empty"),
        );
    }
    for magnet in visible {
        let hash = &magnet.info_hash;
        let link = files::link(&magnet.name, Route::TorrentDetail(hash.clone()))
            .key(format!("torrent-link-{}", hash.full()));
        let mut entry = item().key(format!("torrent-row-{}", hash.full())).child(
            row()
                .w_full()
                .items_center()
                .gap(8.)
                .child(icon(&RELATED, 16.).color(p.dim))
                .child(flex().child(link))
                .child(actions::cancel_magnet(
                    state,
                    hash,
                    magnet.status == TorrentStatus::Failed,
                )),
        );
        let mut details = line().child(status(magnet.status.label(), p.swarm(magnet.status)));
        if let Some(detail) = &magnet.status_detail {
            details = details.child(label(detail, BODY, p.dim).wrap_anywhere());
        }
        entry = entry.child(details);
        list = list.child(entry);
    }
    list
}
