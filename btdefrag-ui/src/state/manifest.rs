//! Match a torrent's original entries once per edit or fresh snapshot. Virtual
//! rows share the positions, leaving the original file indices and actions intact.
use super::*;

/// The unfiltered path needs no allocation, even for very large torrents.
#[derive(Clone, Default)]
pub(crate) struct Matches(Option<Arc<[usize]>>);

impl Matches {
    fn in_rows<T>(rows: &[T], keep: impl Fn(&T) -> bool) -> Self {
        Self(Some(
            rows.iter()
                .enumerate()
                .filter_map(|(i, file)| keep(file).then_some(i))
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
pub(crate) struct Manifest {
    pub(crate) query: TextEdit,
    pub(crate) tracked: Matches,
    pub(crate) downloading: Matches,
    pub(crate) available: Matches,
}

impl Manifest {
    pub(super) fn refresh(&mut self, data: &TorrentDetailViewData) {
        let query = self.query.text.trim().to_lowercase();
        if query.is_empty() {
            self.tracked = Matches::default();
            self.downloading = Matches::default();
            self.available = Matches::default();
            return;
        }
        let includes = |path: &str| path.to_lowercase().contains(&query);
        self.tracked = Matches::in_rows(&data.tracked_files, |f| {
            includes(&f.path_in_torrent)
                || f.disk_paths.iter().any(|path| includes(path))
                || f.sha256
                    .as_ref()
                    .is_some_and(|hash| hash.full().contains(&query))
        });
        self.downloading =
            Matches::in_rows(&data.downloading_files, |f| includes(&f.path_in_torrent));
        self.available = Matches::in_rows(&data.inactive_files, |f| includes(&f.path_in_torrent));
    }
}

impl UiState {
    pub(crate) fn manifest(&self) -> &Manifest {
        &self.view.controls.manifest
    }

    pub(crate) fn manifest_edit(&mut self) -> &mut TextEdit {
        &mut self.view.controls.manifest.query
    }

    pub(crate) fn filter_manifest(&mut self, tx: &mut Tx) {
        if let Some(data) = self.view.torrent.ready() {
            self.view.controls.manifest.refresh(data);
        }
        tx.scroll_to_instant("page-scroll", 0., 0.);
    }
}
