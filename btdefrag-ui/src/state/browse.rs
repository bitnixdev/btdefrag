//! A route owns the filters, selections and opaque page keys. Only short-lived
//! interaction state (draft text, small-screen panes and timers) stays here.
use super::{Route, TextEdit, Tx, UiState};
use btdefrag_web_types::{BrowsePage, BrowseQuery, BrowseView, FileFilter, MemberFilter};
use rune_kit_core::DrawerState;
use std::time::Duration;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Pane {
    #[default]
    Results,
    Folders,
    Contents,
    Inspector,
    Scans,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Window {
    Folders,
    Results,
    Members,
    Sources,
    Paths,
}

#[derive(Clone)]
pub(crate) enum BrowseAction {
    Reset,
    Folder(String),
    Location(String),
    View(BrowseView),
    State(String),
    Condition(FileFilter),
    Search(String, String),
    Within(String),
    Prefix(String),
    Torrent(String),
    Info(bool),
    File(String),
    Source { torrent: String, file: String },
    Subset(MemberFilter),
    Page(Window, String),
}

impl BrowseAction {
    // Changing a parent invalidates all page keys and selections below it.
    // Lateral jumps keep the result rail, including the current page.
    pub(crate) fn apply(self, mut q: BrowseQuery, page: Option<&BrowsePage>) -> BrowseQuery {
        use BrowseAction::*;
        let active = || page.and_then(|p| p.active.as_ref()).map(|t| &t.info_hash);
        let selected = || {
            page.and_then(|p| p.inspector.as_ref())
                .map(|i| &i.file.sha256)
        };
        let clear_file = |q: &mut BrowseQuery| {
            q.file.clear();
            q.paths.clear();
            q.sources.clear();
        };
        let clear_torrent = |q: &mut BrowseQuery| {
            q.torrent.clear();
            q.prefix = None;
            q.within.clear();
            q.info = false;
            q.subset = MemberFilter::Matched;
            q.members.clear();
            clear_file(q);
        };
        if matches!(
            self,
            File(_)
                | Info(_)
                | Within(_)
                | Prefix(_)
                | Subset(_)
                | Page(Window::Members | Window::Sources | Window::Paths, _)
        ) && let Some(hash) = active()
        {
            q.torrent.clone_from(hash);
        }
        match self {
            Reset => return BrowseQuery::default(),
            Page(Window::Folders, key) => {
                q.dirs = key;
                return q;
            }
            Page(Window::Results, key) => {
                q.results = key;
                clear_torrent(&mut q);
                return q;
            }
            Torrent(hash) => {
                clear_torrent(&mut q);
                q.torrent = hash;
                return q;
            }
            Source { torrent, file } => {
                if q.view == BrowseView::Files {
                    q.view = BrowseView::Torrents;
                    if q.has == FileFilter::Unmatched {
                        q.has = FileFilter::Any;
                    }
                    q.results.clear();
                }
                if selected() != Some(&file) {
                    clear_file(&mut q);
                }
                q.torrent = torrent;
                q.prefix = None;
                q.within.clear();
                q.info = false;
                q.file = file;
                q.members.clear();
                q.subset = MemberFilter::All;
                return q;
            }
            Info(show) => {
                q.info = show;
                return q;
            }
            Within(term) => {
                clear_file(&mut q);
                q.members.clear();
                q.prefix = None;
                q.within = term;
                return q;
            }
            Prefix(prefix) => {
                clear_file(&mut q);
                q.members.clear();
                q.prefix = (!prefix.is_empty()).then_some(prefix);
                return q;
            }
            Subset(subset) => {
                q.info = false;
                clear_file(&mut q);
                q.members.clear();
                q.prefix = None;
                q.subset = subset;
                return q;
            }
            Page(Window::Members, key) => {
                clear_file(&mut q);
                // A source link may have revealed a nested file on the server.
                if let Some(tree) = page.and_then(|page| page.tree.as_ref()) {
                    q.prefix = (!tree.prefix.is_empty()).then(|| tree.prefix.clone());
                }
                q.members = key;
                return q;
            }
            File(sha) => {
                q.info = false;
                clear_file(&mut q);
                q.file = sha;
                return q;
            }
            Page(window @ (Window::Sources | Window::Paths), key) => {
                if let Some(sha) = selected() {
                    q.file.clone_from(sha);
                }
                if window == Window::Sources {
                    q.sources = key;
                } else {
                    q.paths = key;
                }
                return q;
            }
            Location(folder) => {
                // A physical copy can live outside all current filters. Keep
                // the selected digest while showing its new neighbourhood.
                return BrowseQuery {
                    folder,
                    view: q.view,
                    torrent: active().cloned().unwrap_or_default(),
                    file: selected().cloned().unwrap_or_default(),
                    ..Default::default()
                };
            }
            Folder(folder) => {
                q.folder = folder;
                q.dirs.clear();
                if q.q.starts_with('/') {
                    q.q.clear();
                }
            }
            View(view) => {
                q.view = view;
                if view == BrowseView::Torrents && q.has == FileFilter::Unmatched {
                    q.has = FileFilter::Any;
                }
            }
            State(state) => {
                q.state = state;
                if q.has == FileFilter::Unmatched {
                    q.has = FileFilter::Any;
                }
            }
            Condition(filter) => {
                q.has = filter;
                if filter == FileFilter::Unmatched {
                    q.view = BrowseView::Files;
                    q.state.clear();
                    q.name.clear();
                }
            }
            Search(query, name) => {
                q.q = query;
                q.name = name;
                if !q.name.is_empty() && q.has == FileFilter::Unmatched {
                    q.has = FileFilter::Any;
                }
                if q.q.starts_with('/') || q.hash_prefix().is_some() {
                    q.folder.clear();
                    q.dirs.clear();
                }
                if q.q.starts_with('/') && q.q.ends_with('/') {
                    if q.q != "/" {
                        q.folder.clone_from(&q.q);
                    }
                    q.q.clear();
                }
            }
        }
        q.results.clear();
        clear_torrent(&mut q);
        q
    }
}

/// The previous page stays mounted during navigation. Hide only the windows
/// whose contents no longer belong to the new folder or manifest.
#[derive(Default)]
pub(crate) struct BrowseUpdate {
    pub folders: bool,
    pub members: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SearchScope {
    Library,
    Members,
}

#[derive(Default)]
pub(super) struct BrowseControls {
    last: BrowseQuery,
    pane: Pane,
    inspector: DrawerState,
    updating: Option<BrowseUpdate>,
    query: TextEdit,
    name: TextEdit,
    within: TextEdit,
    debounce: Option<(f64, SearchScope)>,
    typing: Option<SearchScope>,
    replacing_search: Option<SearchScope>,
    reveal_member: bool,
    reveal_result: bool,
}

impl BrowseControls {
    fn show(&mut self, pane: Pane) {
        self.pane = pane;
        if pane == Pane::Inspector {
            drop(self.inspector.open());
        } else {
            drop(self.inspector.close());
        }
    }

    pub(super) fn transition(
        &mut self,
        old: &Route,
        new: &Route,
        current: Option<&BrowsePage>,
        tx: &mut Tx,
    ) {
        self.debounce = None;
        self.typing = None;
        self.replacing_search = None;
        let Some(next) = new.library_query() else {
            return;
        };
        let prev = old.library_query();
        let reset_list = prev.is_none_or(|q| {
            q.view != next.view
                || q.folder != next.folder
                || q.results != next.results
                || q.q != next.q
                || q.name != next.name
                || q.has != next.has
                || q.state != next.state
        });
        // Opening an inspector pins the implicit first result. Browser Back
        // can unpin that same result without remounting or scrolling its files.
        let changed_torrent = prev.is_none_or(|q| {
            q.torrent != next.torrent
                && !current.is_some_and(|page| {
                    let target = if next.torrent.is_empty() {
                        page.torrents.rows.first().map(|t| &t.info_hash)
                    } else {
                        Some(&next.torrent)
                    };
                    page.active.as_ref().is_some_and(|t| {
                        target.is_some_and(|hash| hash.eq_ignore_ascii_case(&t.info_hash))
                    })
                })
        });
        let reset_members = reset_list
            || changed_torrent
            || prev.is_none_or(|q| {
                q.subset != next.subset
                    || q.members != next.members
                    || q.within != next.within
                    || q.prefix != next.prefix
            });
        if reset_list {
            tx.scroll_to_instant("browse-results", 0., 0.);
        }
        let reset_folders = prev.is_none_or(|q| q.dirs != next.dirs || q.folder != next.folder);
        // Rapid edits can advance the route more than once before a reply.
        let updating = self.updating.get_or_insert_default();
        updating.folders |= reset_folders;
        updating.members |= reset_members;
        if reset_folders {
            tx.scroll_to_instant("browse-folders", 0., 0.);
        }
        if reset_members {
            tx.scroll_to_instant("browse-members", 0., 0.);
        }
        self.reveal_member = reset_members && !next.file.is_empty();
        self.reveal_result = reset_list || (changed_torrent && next.subset == MemberFilter::All);
        self.show(Self::destination(next));
    }

    fn destination(q: &BrowseQuery) -> Pane {
        if (q.info && q.view == BrowseView::Torrents)
            || !q.file.is_empty() && (q.view == BrowseView::Files || q.subset != MemberFilter::All)
        {
            Pane::Inspector
        } else if !q.torrent.is_empty() && q.view == BrowseView::Torrents {
            Pane::Contents
        } else {
            Pane::Results
        }
    }

    pub(super) fn load(&mut self, q: &BrowseQuery, initial: bool) {
        if initial {
            self.show(Self::destination(q));
            self.reveal_result = true;
            self.reveal_member = !q.file.is_empty();
        }
        self.updating.get_or_insert_default();
        self.last.clone_from(q);
        for (edit, value) in [
            (&mut self.query, &q.q),
            (&mut self.name, &q.name),
            (&mut self.within, &q.within),
        ] {
            if edit.text != *value {
                *edit = TextEdit::default();
                edit.text.clone_from(value);
            }
        }
    }

    pub(super) fn loaded(&mut self, page: &BrowsePage, tx: &mut Tx) {
        self.updating = None;
        if std::mem::take(&mut self.reveal_result) {
            let (position, height) = match self.last.view {
                BrowseView::Torrents => (
                    page.torrents
                        .rows
                        .iter()
                        .position(|t| t.info_hash.eq_ignore_ascii_case(&self.last.torrent)),
                    48.,
                ),
                BrowseView::Files => (
                    page.files
                        .rows
                        .iter()
                        .position(|f| f.sha256.eq_ignore_ascii_case(&self.last.file)),
                    59.,
                ),
            };
            if let Some(i) = position {
                tx.scroll_to_instant("browse-results", 0., i.saturating_sub(2) as f32 * height);
            }
        }
        if self.reveal_member {
            self.reveal_member = false;
            if let Some(m) = page.members.rows.iter().find(|m| {
                m.file
                    .as_ref()
                    .is_some_and(|f| f.sha256.eq_ignore_ascii_case(&self.last.file))
            }) {
                tx.scroll_center_unless_visible_in_instant(
                    "browse-members",
                    format!("slot-{}", m.index),
                );
            }
        }
    }
}

impl UiState {
    pub(crate) fn managing_file(&self, id: super::FileId) -> bool {
        self.view.controls.manage_file == Some(id)
    }

    pub(crate) fn toggle_file_options(&mut self, id: super::FileId, tx: &mut Tx) {
        if self.browse_update().is_none() {
            self.view.controls.manage_file = (!self.managing_file(id)).then_some(id);
            if let Some(i) = self
                .library()
                .ready()
                .and_then(|page| page.inspector.as_ref())
            {
                tx.scroll_to_instant(format!("inspector-{}", i.file.sha256), 0., 0.);
            }
        }
    }

    pub(crate) fn browse_route(&self) -> Route {
        Route::browse(self.view.controls.browse.last.clone())
    }

    pub(crate) fn pane(&self) -> Pane {
        self.view.controls.browse.pane
    }
    pub(crate) fn show_pane(&mut self, pane: Pane) {
        self.view.controls.browse.show(pane);
    }

    pub(crate) fn inspector_drawer(&self) -> &DrawerState {
        &self.view.controls.browse.inspector
    }

    pub(crate) fn inspector_drawer_mut(&mut self) -> &mut DrawerState {
        &mut self.view.controls.browse.inspector
    }

    pub(crate) fn dismiss_inspector(&mut self, tx: &mut Tx) {
        let Some(q) = self.route.library_query() else {
            return;
        };
        if q.view == BrowseView::Files {
            self.show_pane(Pane::Results);
        } else if q.info {
            let missing = self
                .library()
                .ready()
                .and_then(|p| p.active.as_ref())
                .is_none_or(|t| crate::domain::TorrentStatus::parse(&t.state).is_pending_magnet());
            self.browse(
                if missing {
                    BrowseAction::Reset
                } else {
                    BrowseAction::Info(false)
                },
                tx,
            );
        } else {
            self.show_pane(Pane::Contents);
        }
    }

    pub(crate) fn browse_update(&self) -> Option<&BrowseUpdate> {
        self.view.controls.browse.updating.as_ref()
    }

    pub(crate) fn browse(&mut self, action: BrowseAction, tx: &mut Tx) {
        use BrowseAction::*;
        let Some(query) = self.route.library_query() else {
            return;
        };
        // A late click on a stale page key must never paginate a new scope.
        if self.browse_update().is_some()
            && matches!(
                action,
                Page(..)
                    | File(_)
                    | Info(true)
                    | Torrent(_)
                    | Source { .. }
                    | Location(_)
                    | Subset(_)
                    | Prefix(_)
            )
        {
            return;
        }
        self.view.controls.selection.reset_inspector();
        let pane = match &action {
            File(_) | Info(true) | Page(Window::Paths | Window::Sources, _) => Pane::Inspector,
            Torrent(_)
            | Info(false)
            | Within(_)
            | Prefix(_)
            | Subset(_)
            | Source { .. }
            | Page(Window::Members, _) => Pane::Contents,
            Page(Window::Folders, _) => self.pane(),
            Folder(_) if self.pane() == Pane::Folders => Pane::Folders,
            _ => Pane::Results,
        };
        let q = action.apply(query.clone(), self.library().ready().map(AsRef::as_ref));
        if !self.navigate(Route::browse(q), true, tx) && self.browse_update().is_none() {
            let controls = &mut self.view.controls.browse;
            if matches!(self.view.library, super::LoadState::Ready(_)) {
                controls.query.text.clone_from(&controls.last.q);
                controls.name.text.clone_from(&controls.last.name);
                controls.within.text.clone_from(&controls.last.within);
                controls.typing = None;
                controls.debounce = None;
            } else {
                self.navigate(self.route.clone(), false, tx);
            }
        }
        self.show_pane(pane);
    }

    pub fn library_edit(&self) -> &TextEdit {
        &self.view.controls.browse.query
    }
    pub fn library_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.browse.query
    }
    pub(crate) fn name_edit(&self) -> &TextEdit {
        &self.view.controls.browse.name
    }
    pub(crate) fn name_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.browse.name
    }

    pub(crate) fn within_edit(&self) -> &TextEdit {
        &self.view.controls.browse.within
    }
    pub(crate) fn within_edit_mut(&mut self) -> &mut TextEdit {
        &mut self.view.controls.browse.within
    }

    pub(crate) fn edited_within(&mut self, tx: &mut Tx) {
        self.view.controls.browse.typing = Some(SearchScope::Members);
        tx.request_poll();
    }

    pub(crate) fn edited_search(&mut self, tx: &mut Tx) {
        self.view.controls.browse.typing = Some(SearchScope::Library);
        tx.request_poll();
    }

    pub(super) fn poll_search(&mut self, now: f64, tx: &mut Tx) -> bool {
        if self.route.library_query().is_none() {
            return false;
        }
        let b = &mut self.view.controls.browse;
        if let Some(scope) = b.typing.take() {
            // An explicit Enter still runs short, unindexed substring searches.
            let term = b.query.text.trim();
            b.debounce =
                (scope == SearchScope::Members || term.is_empty() || term.chars().count() >= 3)
                    .then_some((now + 0.32, scope));
        }
        let Some((due, scope)) = b.debounce else {
            return false;
        };
        if due > now {
            tx.wake_after(Duration::from_secs_f64(due - now));
            return false;
        }
        self.submit_search(scope, true, tx)
    }

    pub fn search_library(&mut self, tx: &mut Tx) {
        self.submit_search(SearchScope::Library, false, tx);
    }

    pub(crate) fn search_within(&mut self, tx: &mut Tx) {
        self.submit_search(SearchScope::Members, false, tx);
    }

    fn submit_search(&mut self, scope: SearchScope, typing: bool, tx: &mut Tx) -> bool {
        let Some(q) = self.route.library_query() else {
            return false;
        };
        let b = &mut self.view.controls.browse;
        b.typing = None;
        b.debounce = None;
        let action = match scope {
            SearchScope::Members if b.within.text.trim() != q.within => {
                BrowseAction::Within(b.within.text.trim().to_owned())
            }
            SearchScope::Library if b.query.text != q.q || b.name.text != q.name => {
                let term = &b.query.text;
                if typing
                    && (term.starts_with('/') && term.ends_with('/') || invalid_digest_prefix(term))
                {
                    return false;
                }
                BrowseAction::Search(term.clone(), b.name.text.clone())
            }
            _ => {
                // Enter commits even an already debounced query. The next
                // edit starts a new history entry, preserving this one for Back.
                if !typing {
                    b.replacing_search = None;
                }
                return false;
            }
        };
        let replace = b.replacing_search == Some(scope);
        let next =
            Route::browse(action.apply(q.clone(), self.library().ready().map(AsRef::as_ref)));
        if replace {
            let _ = tx.replace_url(&next.canonical_path());
        }
        let changed = self.navigate(next, !replace, tx);
        self.view.controls.browse.replacing_search = typing.then_some(scope);
        changed
    }
}

fn invalid_digest_prefix(term: &str) -> bool {
    term.strip_prefix("sha256:")
        .is_some_and(|s| s.is_empty() || s.len() > 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
}
