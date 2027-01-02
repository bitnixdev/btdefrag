//! Transient download choices belong to one torrent, independent of which
//! members are visible and which file is open in the inspector.
use super::{ActionKind, InfoHashHex, Pane, UiState};
use btdefrag_web_types::{
    BrowseEntryKind, BrowseMember, BrowsePage, DownloadFilesRequest, TorrentFolder,
};
use std::collections::BTreeMap;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Choice {
    Folder(String),
    File(i32),
}

impl Choice {
    pub(crate) fn key(&self) -> String {
        match self {
            Self::Folder(prefix) => format!("folder-{prefix}"),
            Self::File(index) => index.to_string(),
        }
    }
}

pub(crate) struct Pick {
    pub path: String,
    pub files: i64,
    pub size: i64,
    pub included: bool,
}

impl Pick {
    fn file(m: &BrowseMember) -> Self {
        Self {
            path: m.path.clone(),
            files: 1,
            size: m.size,
            included: true,
        }
    }

    fn folder(f: &TorrentFolder) -> Self {
        Self {
            path: f.prefix.clone(),
            files: f.available,
            size: f.available_size,
            included: true,
        }
    }

    fn signed(&self, n: i64) -> i64 {
        if self.included { n } else { -n }
    }
}

/// Keep only changes to the inherited choice. A whole directory costs one
/// rule even if no descendant has ever been sent to the browser.
#[derive(Default)]
struct Picks(BTreeMap<Choice, Pick>);

impl Picks {
    fn inherited(&self, path: &str) -> bool {
        if self.0.is_empty() {
            return false;
        }
        path.rmatch_indices('/')
            .find_map(|(i, _)| self.0.get(&Choice::Folder(path[..=i].to_owned())))
            .is_some_and(|pick| pick.included)
    }

    fn checked(&self, m: &BrowseMember) -> bool {
        self.0
            .get(&Choice::File(m.index))
            .map_or_else(|| self.inherited(&m.path), |pick| pick.included)
    }

    fn selected_in(&self, f: &TorrentFolder) -> i64 {
        let inherited = if self.inherited(&f.prefix) {
            f.available
        } else {
            0
        };
        self.0
            .values()
            .filter(|p| p.path != f.prefix && p.path.starts_with(&f.prefix))
            .fold(inherited, |n, p| n.saturating_add(p.signed(p.files)))
            .clamp(0, f.available)
    }

    fn remove(&mut self, choice: &Choice) {
        match choice {
            Choice::Folder(prefix) => self.0.retain(|_, p| !p.path.starts_with(prefix)),
            Choice::File(_) => {
                self.0.remove(choice);
            }
        }
    }

    fn choose(&mut self, choice: Choice, mut pick: Pick, included: bool) {
        self.remove(&choice);
        if self.inherited(&pick.path) != included {
            pick.included = included;
            self.0.insert(choice, pick);
        }
    }

    // A new transfer can change a checked ancestor while the ancestor is
    // off screen. All nested rules use the same available-file totals.
    fn adjust_folders(&mut self, path: &str, files: i64, size: i64) {
        for (choice, pick) in &mut self.0 {
            if let Choice::Folder(prefix) = choice
                && path.starts_with(prefix)
            {
                pick.files = (pick.files + files).max(0);
                pick.size = pick.size.saturating_add(size).max(0);
            }
        }
    }

    fn request(&self) -> DownloadFilesRequest {
        let mut request = DownloadFilesRequest::default();
        for (choice, pick) in &self.0 {
            match (choice, pick.included) {
                (Choice::File(i), true) => request.file_indices.push(*i),
                (Choice::File(i), false) => request.excluded_indices.push(*i),
                (Choice::Folder(prefix), true) => request.prefixes.push(prefix.clone()),
                (Choice::Folder(prefix), false) => request.excluded_prefixes.push(prefix.clone()),
            }
        }
        request
    }
}

#[derive(Default)]
enum Inspection {
    #[default]
    Default,
    Entry(i32),
    Review,
}

#[derive(Default)]
pub(crate) struct Selection {
    torrent: Option<InfoHashHex>,
    picks: Picks,
    submitting: Option<(u64, Option<(i32, Pick)>)>,
    started: Picks,
    inspection: Inspection,
}

impl Selection {
    fn reconcile(&mut self, page: &BrowsePage, previous: Option<&BrowsePage>, full_folders: bool) {
        let torrent = page.active.as_ref().map(|t| InfoHashHex::new(&t.info_hash));
        if torrent != self.torrent {
            *self = Self {
                torrent,
                ..Default::default()
            };
        }
        if full_folders && let Some(tree) = &page.tree {
            for f in &tree.folders {
                let key = Choice::Folder(f.prefix.clone());
                if let Some(pick) = self.picks.0.get(&key) {
                    self.picks.adjust_folders(
                        &f.prefix,
                        f.available - pick.files,
                        f.available_size - pick.size,
                    );
                }
                if f.available == 0 {
                    self.picks.remove(&key);
                }
            }
        }
        if matches!(self.inspection, Inspection::Entry(_)) && self.entry(page).is_none() {
            self.reset_inspector();
        }
        // Never infer anything about members on other pages from this window.
        if !self.picks.0.is_empty() {
            for member in &page.members.rows {
                // A data_changed snapshot can beat the action response.
                // Account for this one file exactly once in finish().
                if matches!(&self.submitting, Some((_, Some((i, _)))) if *i == member.index) {
                    continue;
                }
                let key = Choice::File(member.index);
                let available = Self::available(member);
                let was_available = previous
                    .and_then(|p| p.members.rows.iter().find(|m| m.index == member.index))
                    .map(|m| self.eligible(m))
                    .unwrap_or_else(|| available || self.picks.0.contains_key(&key));
                if was_available != available {
                    let change = if available { 1 } else { -1 };
                    self.picks
                        .adjust_folders(&member.path, change, change * member.size);
                }
                if !available {
                    self.picks.0.remove(&key);
                }
            }
        }
        self.started.0.clear();
    }

    pub(super) fn finish(&mut self, id: u64, ok: bool, unavailable: &[i32]) -> bool {
        let Some((_, single)) = self.submitting.take_if(|(pending, _)| *pending == id) else {
            return false;
        };
        // Remember confirmed starts and conflicts until the next snapshot.
        // Both make an individual slot unavailable immediately.
        match single {
            Some((index, pick)) if ok || unavailable.contains(&index) => {
                let key = Choice::File(index);
                self.picks.0.remove(&key);
                self.picks.adjust_folders(&pick.path, -1, -pick.size);
                self.started.0.insert(key, pick);
            }
            None if ok => self.started = std::mem::take(&mut self.picks),
            _ => {
                for index in unavailable {
                    self.picks.0.remove(&Choice::File(*index));
                }
            }
        }
        true
    }

    pub(super) fn reset_inspector(&mut self) {
        self.inspection = Inspection::Default;
    }

    pub(crate) fn reviewing(&self) -> bool {
        matches!(self.inspection, Inspection::Review)
    }

    #[cfg(test)]
    pub(crate) fn indices(&self) -> Vec<i32> {
        self.picks.request().file_indices
    }

    pub(crate) fn choices(&self) -> Vec<Choice> {
        self.picks.0.keys().cloned().collect()
    }

    pub(crate) fn pick(&self, choice: &Choice) -> Option<&Pick> {
        self.picks.0.get(choice)
    }

    pub(crate) fn entry<'a>(&self, page: &'a BrowsePage) -> Option<&'a BrowseMember> {
        let Inspection::Entry(index) = self.inspection else {
            return None;
        };
        page.members
            .rows
            .iter()
            .find(|m| m.index == index && (m.content_file().is_none() || m.download.is_some()))
    }

    fn available(m: &BrowseMember) -> bool {
        m.kind == BrowseEntryKind::File && m.file.is_none() && m.download.is_none()
    }

    pub(crate) fn eligible(&self, m: &BrowseMember) -> bool {
        Self::available(m) && !self.started.checked(m)
    }

    pub(crate) fn checked(&self, m: &BrowseMember) -> bool {
        self.picks.checked(m)
    }

    pub(crate) fn folder_eligible(&self, f: &TorrentFolder) -> bool {
        f.available > 0 && self.started.selected_in(f) == 0
    }

    pub(crate) fn selected_in(&self, f: &TorrentFolder) -> i64 {
        self.picks.selected_in(f)
    }

    pub(crate) fn page_counts(&self, page: &BrowsePage) -> (i64, i64) {
        let mut available = 0;
        let mut checked = 0;
        if let Some(tree) = &page.tree {
            for f in tree.folders.iter().filter(|f| self.folder_eligible(f)) {
                available += f.available;
                checked += self.selected_in(f);
            }
        }
        for m in page.members.rows.iter().filter(|m| self.eligible(m)) {
            available += 1;
            checked += i64::from(self.checked(m));
        }
        (available, checked)
    }

    pub(crate) fn len(&self) -> usize {
        self.picks
            .0
            .values()
            .map(|p| p.signed(p.files))
            .sum::<i64>()
            .max(0) as usize
    }

    pub(crate) fn size(&self) -> i64 {
        self.picks
            .0
            .values()
            .map(|p| p.signed(p.size))
            .fold(0, i64::saturating_add)
            .max(0)
    }
}

impl UiState {
    pub(crate) fn selection(&self) -> &Selection {
        &self.view.controls.selection
    }

    pub(crate) fn selection_busy(&self, hash: &str) -> bool {
        self.browse_update().is_some()
            || self.is_action_pending(&InfoHashHex::new(hash).download_key())
            || self
                .selection()
                .torrent
                .as_ref()
                .is_none_or(|current| !current.full().eq_ignore_ascii_case(hash))
    }

    pub(crate) fn inspect_entry(&mut self, hash: &str, index: i32) {
        if self.browse_update().is_some()
            || !self.library().ready().is_some_and(|page| {
                page.active.as_ref().is_some_and(|t| t.info_hash == hash)
                    && page.members.rows.iter().any(|m| {
                        m.index == index && (m.content_file().is_none() || m.download.is_some())
                    })
            })
        {
            return;
        }
        self.view.controls.selection.inspection = Inspection::Entry(index);
        self.show_pane(Pane::Inspector);
    }

    pub(crate) fn review_selection(&mut self, hash: &str) {
        if !self.selection_busy(hash) && self.selection().len() > 0 {
            self.view.controls.selection.inspection = Inspection::Review;
            self.show_pane(Pane::Inspector);
        }
    }

    pub(super) fn reconcile_selection(&mut self, page: &BrowsePage) {
        let selection = &mut self.view.controls.selection;
        let inspecting = !matches!(selection.inspection, Inspection::Default);
        // A linked-only view cannot tell us that a hidden, checked folder
        // has run out of available files.
        let full_folders = self.route.library_query().is_some_and(|q| {
            use btdefrag_web_types::{FileFilter, MemberFilter};
            q.within.is_empty()
                && match q.subset {
                    MemberFilter::All | MemberFilter::Available | MemberFilter::Unbound => true,
                    MemberFilter::Matched => {
                        q.q.is_empty() && q.folder.is_empty() && q.has == FileFilter::Any
                    }
                    _ => false,
                }
        });
        selection.reconcile(
            page,
            self.view.library.ready().map(AsRef::as_ref),
            full_folders,
        );
        // A cancelled or completed transfer can fall out of the current
        // filter. Never leave an empty drawer covering the remaining files.
        if inspecting && matches!(selection.inspection, Inspection::Default) {
            self.return_to_files();
        } else {
            self.close_empty_review();
        }
    }

    pub(super) fn close_empty_review(&mut self) {
        if self.selection().len() > 0 {
            return;
        }
        self.view.controls.selection.picks.0.clear();
        if self.selection().reviewing() {
            self.view.controls.selection.reset_inspector();
            self.return_to_files();
        }
    }

    fn return_to_files(&mut self) {
        if self.pane() == Pane::Inspector {
            self.show_pane(Pane::Contents);
        }
    }

    pub(crate) fn remove_choice(&mut self, hash: &str, choice: &Choice) {
        if !self.selection_busy(hash) {
            self.view.controls.selection.picks.remove(choice);
            self.close_empty_review();
        }
    }

    pub(crate) fn clear_selection(&mut self, hash: &str) {
        if !self.selection_busy(hash) {
            self.view.controls.selection.picks.0.clear();
            self.close_empty_review();
        }
    }

    /// Check visible files and whole closed folders. The checkbox never
    /// navigates, even when its folder has no loaded children.
    pub(crate) fn toggle_selection(&mut self, hash: &str, only: Option<&Choice>) {
        if self.selection_busy(hash) {
            return;
        }
        let Some(page) = self.view.library.ready() else {
            return;
        };
        let selection = &mut self.view.controls.selection;
        let (available, checked) = selection.page_counts(page);
        if let Some(tree) = &page.tree {
            for f in &tree.folders {
                let choice = Choice::Folder(f.prefix.clone());
                if only.is_none_or(|key| *key == choice) && selection.folder_eligible(f) {
                    let include = if only.is_some() {
                        selection.selected_in(f) < f.available
                    } else {
                        checked < available
                    };
                    selection.picks.choose(choice, Pick::folder(f), include);
                }
            }
        }
        for m in &page.members.rows {
            let choice = Choice::File(m.index);
            if only.is_none_or(|key| *key == choice) && selection.eligible(m) {
                let include = if only.is_some() {
                    !selection.checked(m)
                } else {
                    checked < available
                };
                selection.picks.choose(choice, Pick::file(m), include);
            }
        }
        self.close_empty_review();
    }

    pub(crate) fn download_files(&mut self, hash: &str, only: Option<i32>) {
        if self.selection_busy(hash) {
            return;
        }
        let selection = &mut self.view.controls.selection;
        let (request, single) = if let Some(index) = only {
            let Some(m) = self.view.library.ready().and_then(|page| {
                page.members
                    .rows
                    .iter()
                    .find(|m| m.index == index && selection.eligible(m))
            }) else {
                return;
            };
            (
                DownloadFilesRequest {
                    file_indices: vec![index],
                    ..Default::default()
                },
                Some((index, Pick::file(m))),
            )
        } else if selection.len() > 0 {
            (selection.picks.request(), None)
        } else {
            return;
        };
        let hash = InfoHashHex::new(hash);
        if let Some(id) = self.view.actions.begin(hash.download_key()) {
            selection.submitting = Some((id, single));
            self.transport.dispatch_action(
                ActionKind::DownloadFiles {
                    hash,
                    selection: request,
                },
                id,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_folder_toggles_match_a_flat_set_of_original_indices() {
        // Exhaust every sequence of four choices, including rechecking
        // a file under an unchecked subfolder and replacing partial picks.
        // Each file has a distinct power-of-two size so totals also identify
        // exactly which duplicate slots were chosen.
        let nodes = [
            ("A/", 0b0111_u8),
            ("A/live/", 0b0110),
            ("A/song", 1),
            ("A/live/song", 2),
            ("A/live/song", 4),
            ("AB/song", 8),
        ];
        for mut sequence in 0..nodes.len().pow(4) {
            let mut s = Selection::default();
            let mut selected = 0_u8;
            for _ in 0..4 {
                let (path, mask) = nodes[sequence % nodes.len()];
                sequence /= nodes.len();
                let files = i64::from(mask.count_ones());
                let included = selected & mask != mask;
                let choice = if path.ends_with('/') {
                    let folder = TorrentFolder {
                        prefix: path.into(),
                        files,
                        size: mask.into(),
                        available: files,
                        available_size: mask.into(),
                    };
                    assert_eq!(
                        s.selected_in(&folder),
                        i64::from((selected & mask).count_ones())
                    );
                    Choice::Folder(path.into())
                } else {
                    Choice::File(mask.trailing_zeros() as i32)
                };
                s.picks.choose(
                    choice,
                    Pick {
                        path: path.into(),
                        files,
                        size: mask.into(),
                        included,
                    },
                    included,
                );
                if included {
                    selected |= mask;
                } else {
                    selected &= !mask;
                }
                assert_eq!(s.len(), selected.count_ones() as usize);
                assert_eq!(s.size(), i64::from(selected));
            }
        }
    }
}
