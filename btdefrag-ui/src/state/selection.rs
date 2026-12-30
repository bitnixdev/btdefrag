//! Transient download choices belong to one torrent, independent of which
//! members are visible and which file is open in the inspector.
use super::{ActionKind, InfoHashHex, Pane, UiState};
use btdefrag_web_types::{BrowseEntryKind, BrowseMember, BrowsePage};
use std::collections::{BTreeMap, BTreeSet};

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
    files: BTreeMap<i32, (String, i64)>,
    submitting: Option<(u64, Vec<i32>)>,
    started: BTreeSet<i32>,
    inspection: Inspection,
}

impl Selection {
    fn reconcile(&mut self, page: &BrowsePage) {
        let torrent = page.active.as_ref().map(|t| InfoHashHex::new(&t.info_hash));
        if torrent != self.torrent {
            *self = Self {
                torrent,
                ..Default::default()
            };
        }
        self.started.clear();
        if matches!(self.inspection, Inspection::Entry(_)) && self.entry(page).is_none() {
            self.reset_inspector();
        }
        // Never infer anything about members on other pages from this window.
        for member in &page.members.rows {
            if !self.eligible(member) {
                self.files.remove(&member.index);
            }
        }
    }

    pub(super) fn finish(&mut self, id: u64, ok: bool, unavailable: &[i32]) -> bool {
        if self
            .submitting
            .as_ref()
            .is_none_or(|(pending, _)| *pending != id)
        {
            return false;
        }
        if let Some((_, indices)) = self.submitting.take() {
            // Only the submitted indices belong to this reply. They may now be
            // on a different page, so a visible-window refresh is insufficient.
            let stale: BTreeSet<_> = unavailable.iter().copied().collect();
            for index in indices {
                if ok || stale.contains(&index) {
                    self.files.remove(&index);
                }
                if ok {
                    self.started.insert(index);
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

    pub(crate) fn indices(&self) -> Vec<i32> {
        self.files.keys().copied().collect()
    }

    pub(crate) fn file(&self, index: i32) -> Option<(&str, i64)> {
        self.files
            .get(&index)
            .map(|(name, size)| (name.as_str(), *size))
    }

    pub(crate) fn entry<'a>(&self, page: &'a BrowsePage) -> Option<&'a BrowseMember> {
        let Inspection::Entry(index) = self.inspection else {
            return None;
        };
        page.members
            .rows
            .iter()
            .find(|m| m.index == index && (m.file.is_none() || m.download.is_some()))
    }

    pub(crate) fn eligible(&self, m: &BrowseMember) -> bool {
        m.kind == BrowseEntryKind::File
            && m.file.is_none()
            && m.download.is_none()
            && !self.started.contains(&m.index)
    }

    pub(crate) fn checked(&self, index: i32) -> bool {
        self.files.contains_key(&index)
    }

    pub(crate) fn len(&self) -> usize {
        self.files.len()
    }

    pub(crate) fn size(&self) -> i64 {
        self.files
            .values()
            .map(|(_, size)| *size)
            .fold(0, i64::saturating_add)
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
                    && page
                        .members
                        .rows
                        .iter()
                        .any(|m| m.index == index && (m.file.is_none() || m.download.is_some()))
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
        selection.reconcile(page);
        // A cancelled or completed transfer can fall out of the current
        // filter. Never leave an empty drawer covering the remaining files.
        if inspecting && matches!(selection.inspection, Inspection::Default) {
            self.return_to_files();
        } else {
            self.close_empty_review();
        }
    }

    pub(super) fn close_empty_review(&mut self) {
        if self.selection().reviewing() && self.selection().len() == 0 {
            self.view.controls.selection.reset_inspector();
            self.return_to_files();
        }
    }

    fn return_to_files(&mut self) {
        if self.pane() == Pane::Inspector {
            self.show_pane(Pane::Contents);
        }
    }

    pub(crate) fn remove_choice(&mut self, hash: &str, index: i32) {
        if !self.selection_busy(hash) {
            self.view.controls.selection.files.remove(&index);
            self.close_empty_review();
        }
    }

    pub(crate) fn clear_selection(&mut self, hash: &str) {
        if !self.selection_busy(hash) {
            self.view.controls.selection.files.clear();
            self.close_empty_review();
        }
    }

    /// The page checkbox adds all eligible rows, or removes just this page
    /// when all of them are already checked.
    pub(crate) fn toggle_selection(&mut self, hash: &str, only: Option<i32>) {
        if self.selection_busy(hash) {
            return;
        }
        let Some(page) = self.view.library.ready() else {
            return;
        };
        let selection = &mut self.view.controls.selection;
        let eligible = page
            .members
            .rows
            .iter()
            .filter(|m| only.is_none_or(|index| m.index == index) && selection.eligible(m))
            .map(|m| (m.index, (m.path.clone(), m.size)))
            .collect::<Vec<_>>();
        if eligible.iter().all(|&(i, _)| selection.checked(i)) {
            for (index, _) in eligible {
                selection.files.remove(&index);
            }
        } else {
            selection.files.extend(eligible);
        }
        self.close_empty_review();
    }

    pub(crate) fn download_files(&mut self, hash: &str, only: Option<i32>) {
        if self.selection_busy(hash) {
            return;
        }
        let selection = &mut self.view.controls.selection;
        let file_indices = if let Some(index) = only {
            if !self.view.library.ready().is_some_and(|page| {
                page.members
                    .rows
                    .iter()
                    .any(|m| m.index == index && selection.eligible(m))
            }) {
                return;
            }
            vec![index]
        } else {
            selection.indices()
        };
        if file_indices.is_empty() {
            return;
        }
        let hash = InfoHashHex::new(hash);
        if let Some(id) = self.view.actions.begin(hash.download_key()) {
            selection.submitting = Some((id, file_indices.clone()));
            self.transport
                .dispatch_action(ActionKind::DownloadFiles { hash, file_indices }, id);
        }
    }
}
