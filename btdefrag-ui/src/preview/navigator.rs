//! Navigation state outlives an individual torrent or file selection. Only
//! changing a predicate reruns the sample query. Paging just decodes a slice.
use std::collections::BTreeSet;

use rune::TextEdit;

use super::{
    catalog::{CONDITIONS, FileChoice, Filters, PAGE, Results, STATES, TorrentChoice, directory},
    editions::Archive,
};
use crate::domain::InfoHashHex;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Panel {
    Filters,
    Torrents,
    Files,
}

pub(super) struct Navigator {
    pub archive: Archive,
    pub filters: Filters,
    pub results: Results,
    pub folders: BTreeSet<String>,
    pub expanded: BTreeSet<String>,
    pub visible: Vec<String>,
    pub torrents: Vec<TorrentChoice>,
    pub files: Vec<FileChoice>,
    pub page: usize,
    pub file_page: usize,
    pub panel: Panel,
}

impl Navigator {
    pub fn new() -> Self {
        let mut nav = Self {
            archive: Archive::new(),
            filters: Default::default(),
            results: Default::default(),
            folders: Default::default(),
            visible: Vec::new(),
            expanded: BTreeSet::from(["/atlas".to_owned(), "/atlas/linux".to_owned()]),
            torrents: Vec::new(),
            files: Vec::new(),
            page: 0,
            file_page: 0,
            panel: Panel::Torrents,
        };
        nav.index_folders();
        nav
    }

    pub fn index_folders(&mut self) {
        self.folders.clear();
        for file in self.archive.0.iter().flat_map(|b| &b.files) {
            for location in &file.locations {
                let mut dir = directory(&location.path);
                while !dir.is_empty() && self.folders.insert(dir.to_owned()) {
                    dir = directory(dir);
                }
            }
        }
    }

    pub fn expand_scope(&mut self) {
        let mut dir = self.filters.folder.as_str();
        while !dir.is_empty() {
            self.expanded.insert(dir.to_owned());
            dir = directory(dir);
        }
        self.visible_folders();
    }

    pub fn toggle(&mut self, path: &str) {
        if !self.expanded.remove(path) {
            self.expanded.insert(path.to_owned());
        }
        self.visible_folders();
    }

    pub fn has_children(&self, path: &str) -> bool {
        let prefix = format!("{path}/");
        self.folders
            .range(prefix.clone()..)
            .next()
            .is_some_and(|p| p.starts_with(&prefix))
    }

    fn visible_folders(&mut self) {
        self.visible.clear();
        for path in &self.folders {
            let mut parent = directory(path);
            while !parent.is_empty() && self.expanded.contains(parent) {
                parent = directory(parent);
            }
            if parent.is_empty() {
                self.visible.push(path.clone());
            }
        }
    }

    pub fn refresh(&mut self, text: &str, reset: bool) {
        self.results = Results::search(&self.archive, &self.filters, text);
        self.page_to(Panel::Torrents, if reset { 0 } else { self.page });
        self.page_to(Panel::Files, if reset { 0 } else { self.file_page });
    }

    pub fn page_to(&mut self, which: Panel, page: usize) {
        match which {
            Panel::Filters => {}
            Panel::Torrents => {
                self.page = page.min(self.results.torrent_count.saturating_sub(1) / PAGE);
                self.torrents = self.results.torrents(&self.archive, self.page);
            }
            Panel::Files => {
                self.file_page = page.min(self.results.file_count.saturating_sub(1) / PAGE);
                self.files = self.results.files(&self.archive, self.file_page);
            }
        }
    }

    pub fn locate(&mut self, id: &InfoHashHex) {
        if let Some(rank) = self.results.position(&self.archive, id)
            && self.page != rank / PAGE
        {
            self.page_to(Panel::Torrents, rank / PAGE);
        }
    }

    pub fn restore(&mut self, param: impl Fn(&str) -> Option<String>) {
        self.filters = Filters {
            folder: param("folder")
                .filter(|p| self.folders.contains(p))
                .unwrap_or_default(),
            state: param("state").and_then(|v| STATES.into_iter().find(|s| s.label() == v)),
            condition: param("has").and_then(|v| CONDITIONS.into_iter().find(|c| c.slug() == v)),
            name: TextEdit::new(param("name").unwrap_or_default()),
        };
        self.expand_scope();
        self.page = param("page")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(1)
            .saturating_sub(1);
        self.file_page = 0;
        self.refresh("", false);
    }

    pub fn url(&self, mut url: String) -> String {
        let mut params = url::form_urlencoded::Serializer::new(String::new());
        let f = &self.filters;
        if !f.folder.is_empty() {
            params.append_pair("folder", &f.folder);
        }
        if let Some(state) = f.state {
            params.append_pair("state", state.label());
        }
        if let Some(c) = f.condition {
            params.append_pair("has", c.slug());
        }
        if !f.name.text.is_empty() {
            params.append_pair("name", &f.name.text);
        }
        if self.page > 0 {
            params.append_pair("page", &(self.page + 1).to_string());
        }
        let query = params.finish();
        if !query.is_empty() {
            url.push('&');
            url.push_str(&query);
        }
        url
    }
}
