//! Match each snapshot once per edit or refresh. Keep original positions for
//! virtual rows and their actions, without copying the source records.
use super::*;

/// The unfiltered path needs no allocation, even for very long lists.
#[derive(Clone, Default)]
pub(crate) struct Matches(Option<Arc<[usize]>>);

impl Matches {
    pub(crate) fn in_rows<T>(rows: &[T], keep: impl Fn(&T) -> bool) -> Self {
        Self(Some(
            rows.iter()
                .enumerate()
                .filter_map(|(i, row)| keep(row).then_some(i))
                .collect(),
        ))
    }

    pub(crate) fn len(&self, total: usize) -> usize {
        self.0.as_ref().map_or(total, |indices| indices.len())
    }

    pub(crate) fn position(&self, index: usize) -> usize {
        self.0.as_ref().map_or(index, |indices| indices[index])
    }
}

#[derive(Default)]
pub(crate) struct Trackers {
    pub(crate) query: TextEdit,
    pub(crate) sources: Matches,
    pub(crate) active: Matches,
}

impl Trackers {
    pub(super) fn refresh(&mut self, data: &TrackerListSettingsViewData) {
        let query = self.query.text.trim().to_lowercase();
        if query.is_empty() {
            self.sources = Matches::default();
            self.active = Matches::default();
            return;
        }
        let includes = |url: &str| url.to_lowercase().contains(&query);
        self.sources = Matches::in_rows(&data.sources, |s| includes(&s.url));
        self.active = Matches::in_rows(&data.trackers, |url| includes(url));
    }
}

impl UiState {
    pub(crate) fn trackers(&self) -> &Trackers {
        &self.view.controls.trackers
    }

    pub(crate) fn tracker_filter_edit(&mut self) -> &mut TextEdit {
        &mut self.view.controls.trackers.query
    }

    pub(crate) fn filter_trackers(&mut self, tx: &mut Tx) {
        if let Some(data) = self.view.tracker_settings.ready() {
            self.view.controls.trackers.refresh(data);
        }
        tx.scroll_to_instant("page-scroll", 0., 0.);
        tx.scroll_to_instant("page-aside", 0., 0.);
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum DownloadFilter {
    #[default]
    All,
    Active,
    Failed,
    Complete,
}

impl DownloadFilter {
    pub(crate) fn includes(self, status: crate::domain::DownloadStatus) -> bool {
        use crate::domain::DownloadStatus;
        match self {
            Self::All => true,
            Self::Active => status.is_active(),
            Self::Failed => status == DownloadStatus::Failed,
            Self::Complete => status == DownloadStatus::Complete,
        }
    }
}

impl UiState {
    pub(crate) fn download_filter(&self) -> DownloadFilter {
        self.view.controls.download_filter
    }

    pub(crate) fn filter_downloads(&mut self, filter: DownloadFilter, tx: &mut Tx) {
        self.view.controls.download_filter = filter;
        tx.scroll_to_instant("page-scroll", 0., 0.);
    }
}
