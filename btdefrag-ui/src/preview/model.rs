use std::{cmp::Reverse, collections::HashSet};

use rune::{TextEdit, Tx};

use super::{
    Design,
    file::SeedFile,
    navigator::{Navigator, Panel},
};
use crate::domain::{ByteSize, FileHash, FileViewData, InfoHashHex, TorrentRefItem};

// Keep the same two torrent identities and content address across the three
// projections. Names, paths and the positions of the rows are never identities.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Focus {
    pub design: Design,
    pub base: InfoHashHex,
    pub other: Option<InfoHashHex>,
    pub file: Option<FileHash>,
}

impl Focus {
    pub fn url(&self) -> String {
        let mut path = format!(
            "/?preview={}&torrent={}",
            self.design.slug(),
            self.base.full()
        );
        if let Some(other) = &self.other {
            path.push_str(&format!("&with={}", other.full()));
        }
        if let Some(file) = &self.file {
            path.push_str(&format!("&file={}", file.full()));
        }
        path
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Matched,
    All,
    Shared,
    HasPieces,
    Gaps,
    Attention,
}

impl Scope {
    fn slug(self) -> &'static str {
        match self {
            Self::Matched => "matched",
            Self::All => "all",
            Self::Shared => "shared",
            Self::HasPieces => "has_pieces",
            Self::Gaps => "gaps",
            Self::Attention => "attention",
        }
    }

    // A sample digest can occupy several slots. Show the name and meter of
    // the matching slot, even if another slot has no pieces at all.
    pub fn piece_entry<'a>(
        self,
        file: &'a FileViewData,
        base: &InfoHashHex,
    ) -> Option<&'a TorrentRefItem> {
        if file.size == 0 {
            return None;
        }
        let matches: fn(&TorrentRefItem) -> bool = match self {
            Self::HasPieces => |r| r.pieces.has_any(),
            Self::Gaps => TorrentRefItem::is_partial,
            _ => return None,
        };
        file.file
            .torrents
            .iter()
            .find(|r| &r.info_hash == base && matches(r))
    }

    pub fn matches(self, f: &FileViewData, s: &Preview) -> bool {
        match self {
            Self::Matched => s.nav.filters.contains(f, &s.focus.base),
            Self::All => true,
            Self::Shared => f.views().1 > 1,
            Self::HasPieces | Self::Gaps => self.piece_entry(f, &s.focus.base).is_some(),
            Self::Attention => {
                f.path_issue().is_some()
                    || f.full() == 0
                    || f.file.paused
                    || f.needs_pieces(&s.focus.base)
            }
        }
    }
}

pub(super) struct SourceCoverage {
    pub verified: usize,
    pub nonempty: usize,
    pub empty: usize,
    pub paused: usize,
}

impl SourceCoverage {
    pub fn of(files: &[&FileViewData], id: &InfoHashHex) -> Self {
        let empty = files.iter().filter(|f| f.size == 0).count();
        Self {
            verified: files
                .iter()
                .filter(|f| f.size > 0 && f.coverage(id).is_some_and(|p| p.is_complete()))
                .count(),
            nonempty: files.len() - empty,
            empty,
            paused: files.iter().filter(|f| f.file.paused).count(),
        }
    }

    pub fn label(&self) -> String {
        let mut parts = Vec::new();
        if self.nonempty > 0 {
            parts.push(format!(
                "{}/{} verified",
                self.verified,
                count(self.nonempty, "file")
            ));
        }
        if self.empty > 0 {
            parts.push(format!("{} empty", self.empty));
        }
        if self.paused > 0 {
            parts.push(format!("{} paused", self.paused));
        }
        parts.join(" · ")
    }
}

pub(super) struct Link<'a> {
    pub torrent: &'a TorrentRefItem,
    pub files: Vec<&'a FileViewData>,
}

pub(super) fn bytes(files: &[&FileViewData]) -> i64 {
    files.iter().map(|f| f.size).sum()
}

pub(super) fn amount(files: &[&FileViewData]) -> String {
    format!(
        "{} · {}",
        count(files.len(), "file"),
        ByteSize::new(bytes(files))
    )
}

pub(super) fn count(n: usize, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

pub(super) struct Preview {
    pub movement: Option<super::relocate::Draft>,
    pub undo: Option<super::relocate::Moved>,
    pub nav: Navigator,
    pub files: Vec<FileViewData>,
    pub focus: Focus,
    pub query: TextEdit,
    pub scope: Scope,
    pub choosing: bool,
    pub picking_other: bool,
    pub inspecting: bool,
    pub folded: HashSet<InfoHashHex>,
    pub copied: Option<bool>,
}

impl Preview {
    pub fn new(url: &str) -> Self {
        let nav = Navigator::new();
        let files = &nav.archive.0[0].files;
        let base = files
            .iter()
            .flat_map(|f| &f.file.torrents)
            .next()
            .expect("library has torrents")
            .info_hash
            .clone();
        let focus = Focus {
            design: Design::Browse,
            base,
            other: None,
            file: None,
        };
        let mut s = Self {
            movement: None,
            undo: None,
            nav,
            files: Vec::new(),
            focus,
            query: Default::default(),
            scope: Scope::All,
            choosing: false,
            picking_other: false,
            inspecting: false,
            folded: Default::default(),
            copied: None,
        };
        s.restore(url);
        s
    }

    pub fn catalog(&self) -> impl Iterator<Item = &TorrentRefItem> {
        let mut seen = HashSet::new();
        self.files
            .iter()
            .flat_map(|f| &f.file.torrents)
            .filter(move |r| seen.insert(&r.info_hash))
    }

    pub fn base(&self) -> &TorrentRefItem {
        self.catalog()
            .find(|r| r.info_hash == self.focus.base)
            .expect("validated torrent")
    }

    pub fn other(&self) -> Option<&TorrentRefItem> {
        self.catalog()
            .find(|r| Some(&r.info_hash) == self.focus.other.as_ref())
    }

    pub fn selected(&self) -> Option<&FileViewData> {
        let sha = self.focus.file.as_ref()?;
        self.files.iter().find(|f| f.digest() == sha.full())
    }

    pub fn members(&self, id: &InfoHashHex) -> Vec<&FileViewData> {
        self.files.iter().filter(|f| f.in_torrent(id)).collect()
    }

    // Count each content address once, even when multiple file
    // indices or storage locations represent it in either torrent.
    pub fn links(&self, base: &InfoHashHex) -> Vec<Link<'_>> {
        let members = self.members(base);
        let mut links: Vec<_> = self
            .catalog()
            .filter(|r| &r.info_hash != base)
            .map(|r| {
                let files = members
                    .iter()
                    .copied()
                    .filter(|f| f.in_torrent(&r.info_hash))
                    .collect();
                Link { torrent: r, files }
            })
            .collect();
        links.sort_by_key(|link| Reverse((link.files.len(), bytes(&link.files))));
        links
    }

    pub fn url(&self) -> String {
        let mut url = self.nav.url(self.focus.url());
        if self.focus.design == Design::Browse
            && self.scope != Scope::Matched
            && (self.scope != Scope::All || self.nav.filters.files_scoped())
        {
            url.push_str("&subset=");
            url.push_str(self.scope.slug());
        }
        url
    }

    pub fn search(&mut self, tx: &mut Tx) {
        self.nav.panel = if self.query.text.trim().is_empty() {
            Panel::Torrents
        } else {
            Panel::Files
        };
        self.refine(tx);
    }

    pub fn close_search(&mut self, tx: &mut Tx) {
        self.choosing = false;
        if !self.query.text.is_empty() {
            self.query = TextEdit::default();
            self.search(tx);
        } else {
            self.reconcile(tx);
        }
    }

    pub fn page(&mut self, panel: Panel, page: usize, tx: &mut Tx) {
        self.nav.page_to(panel, page);
        tx.scroll_to_y(
            if panel == Panel::Files {
                "file-viewport"
            } else {
                "torrent-viewport"
            },
            0.,
        );
        if self.query.text.is_empty() {
            let _ = tx.replace_url(&self.url());
        }
    }

    pub fn refine(&mut self, tx: &mut Tx) {
        self.nav.refresh(&self.query.text, true);
        tx.scroll_to_y("torrent-viewport", 0.);
        tx.scroll_to_y("file-viewport", 0.);
        if self.query.text.trim().is_empty() {
            self.reconcile(tx);
        }
    }

    // The selected file may have several paths. Prefer it when it still
    // matches, then another match in this torrent, then the first result.
    fn reconcile(&mut self, tx: &mut Tx) {
        self.nav.locate(&self.focus.base);
        if let Some(choice) = self
            .nav
            .torrents
            .iter()
            .find(|t| t.item.info_hash == self.focus.base)
            .or_else(|| self.nav.torrents.first())
        {
            let choosing = self.choosing;
            let current = choice.item.info_hash == self.focus.base;
            let file = self
                .selected()
                .filter(|f| {
                    current
                        && f.in_torrent(&self.focus.base)
                        && self.nav.filters.contains(f, &self.focus.base)
                })
                .and_then(|f| f.file.sha256.clone())
                .or_else(|| Some(choice.via.clone()));
            let next = Focus {
                design: self.focus.design,
                base: choice.item.info_hash.clone(),
                other: self
                    .focus
                    .other
                    .clone()
                    .filter(|_| current || self.focus.design == Design::Compare),
                file,
            };
            self.apply(next);
            self.choosing = choosing;
            self.reveal(tx);
        } else {
            self.focus.file = None;
            self.inspecting = false;
        }
        let _ = tx.replace_url(&self.url());
    }

    pub fn folder(&mut self, path: String, tx: &mut Tx) {
        self.nav.filters.folder = path;
        self.nav.expand_scope();
        self.refine(tx);
    }

    pub fn restore(&mut self, raw: &str) {
        self.movement = None;
        let url = url::Url::parse(raw)
            .or_else(|_| url::Url::parse("http://localhost/")?.join(raw))
            .ok();
        let param = |name: &str| {
            url.as_ref()?
                .query_pairs()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.into_owned())
        };
        self.nav.restore(param);
        let torrent =
            |key: &str| InfoHashHex::parse(&param(key)?).filter(|id| self.nav.archive.contains(id));
        let design = match param("preview").as_deref() {
            Some("related" | "web") => Design::Related,
            Some("compare") => Design::Compare,
            _ => Design::Browse,
        };
        let choice = self.nav.torrents.first();
        let base = torrent("torrent")
            .or_else(|| choice.map(|c| c.item.info_hash.clone()))
            .unwrap_or_else(|| {
                self.nav.archive.0[0].files[0].file.torrents[0]
                    .info_hash
                    .clone()
            });
        let other = torrent("with");
        let file = param("file").as_deref().and_then(FileHash::parse);
        if param("page").is_none() {
            self.nav.locate(&base);
        }
        self.query = Default::default();
        self.apply(Focus {
            design,
            base,
            other,
            file,
        });
        if design == Design::Browse
            && let Some(value) = param("subset")
            && let Some(scope) = [
                Scope::All,
                Scope::Shared,
                Scope::HasPieces,
                Scope::Gaps,
                Scope::Attention,
            ]
            .into_iter()
            .find(|scope| scope.slug() == value)
        {
            self.select_scope(scope);
        }
    }

    fn apply(&mut self, mut next: Focus) {
        self.files = self.nav.archive.window(&next.base, next.other.as_ref());
        let mut links = self.links(&next.base);
        if next.design != Design::Compare {
            links.retain(|l| !l.files.is_empty());
        }
        let requested = self
            .files
            .iter()
            .find(|f| next.file.is_some() && f.file.sha256 == next.file);
        let matches = |l: &&Link<'_>| requested.is_some_and(|f| f.in_torrent(&l.torrent.info_hash));
        let specified = links
            .iter()
            .find(|l| Some(&l.torrent.info_hash) == next.other.as_ref());
        let link = if next.design == Design::Related
            && requested.is_some_and(|f| f.in_torrent(&next.base))
        {
            // An exclusive file belongs to the "Only here" group.
            specified
                .filter(matches)
                .or_else(|| links.iter().find(matches))
        } else {
            specified
                .or_else(|| links.iter().find(matches))
                .or_else(|| links.first())
        };
        next.other = link.map(|l| l.torrent.info_hash.clone());
        let eligible = |f: &&FileViewData| match next.design {
            Design::Browse => f.in_torrent(&next.base) || f.file.torrents.is_empty(),
            Design::Related => f.in_torrent(&next.base),
            Design::Compare => {
                f.in_torrent(&next.base) || next.other.as_ref().is_some_and(|id| f.in_torrent(id))
            }
        };
        let wanted = requested.filter(eligible);
        let first = link
            .and_then(|l| l.files.iter().max_by_key(|f| f.size).copied())
            .or_else(|| self.files.iter().find(|f| f.in_torrent(&next.base)));
        let scoped = self.nav.filters.files_scoped() && next.design == Design::Browse;
        let matched = self.files.iter().find(|f| {
            scoped && f.in_torrent(&next.base) && self.nav.filters.contains(f, &next.base)
        });
        next.file = wanted
            .or(matched)
            .or(first)
            .and_then(|f| f.file.sha256.clone());
        self.folded.clear();
        self.focus = next;
        self.scope = if scoped
            && self
                .selected()
                .is_some_and(|f| self.nav.filters.contains(f, &self.focus.base))
        {
            Scope::Matched
        } else {
            Scope::All
        };
        self.choosing = false;
        self.picking_other = false;
        self.inspecting = self.selected().is_some_and(|f| f.file.torrents.is_empty());
        self.copied = None;
    }

    pub fn navigate(&mut self, next: Focus, tx: &mut Tx) {
        self.transition(self.url(), next, tx);
    }

    pub fn transition(&mut self, old: String, next: Focus, tx: &mut Tx) {
        if !self.query.text.is_empty() {
            self.query = Default::default();
            self.nav.refresh("", true);
        }
        self.nav.locate(&next.base);
        self.apply(next);
        if old != self.url() {
            let _ = tx.push_url(&self.url());
        }
        self.reveal(tx);
    }

    pub fn reveal(&self, tx: &mut Tx) {
        tx.scroll_into_view(format!("torrent-{}", self.focus.base.full()));
        if !self.nav.filters.folder.is_empty() {
            tx.scroll_into_view(format!("folder-{}", self.nav.filters.folder));
        }
        let Some(sha) = &self.focus.file else {
            return;
        };
        let key = match self.focus.design {
            Design::Related => {
                let group = self.focus.other.as_ref().unwrap_or(&self.focus.base);
                format!("item-{}-{}", group.full(), sha.full())
            }
            _ => format!("file-{}", sha.full()),
        };
        tx.scroll_into_view(key);
    }

    pub fn switch(&mut self, design: Design, tx: &mut Tx) {
        let mut next = self.focus.clone();
        next.design = design;
        if let Some(f) = self.selected() {
            if !f.in_torrent(&next.base)
                && let Some(r) = self
                    .other()
                    .filter(|r| f.in_torrent(&r.info_hash))
                    .or_else(|| f.swarms().next())
            {
                next.other = Some(next.base);
                next.base = r.info_hash.clone();
            }
            if f.views().1 > 1 && next.other.as_ref().is_none_or(|id| !f.in_torrent(id)) {
                next.other = None;
            }
        }
        self.navigate(next, tx);
    }

    pub fn open(&mut self, base: InfoHashHex, via: Option<FileHash>, tx: &mut Tx) {
        let other = via.as_ref().and_then(|_| {
            let f = self.files.iter().find(|f| f.file.sha256 == via)?;
            [Some(&self.focus.base), self.focus.other.as_ref()]
                .into_iter()
                .flatten()
                .find(|id| **id != base && f.in_torrent(id))
                .cloned()
        });
        self.navigate(
            Focus {
                design: self.focus.design,
                base,
                other,
                file: via,
            },
            tx,
        );
    }

    pub fn compare(&mut self, id: InfoHashHex, tx: &mut Tx) {
        let mut next = self.focus.clone();
        next.design = Design::Compare;
        if !self.selected().is_some_and(|f| f.in_torrent(&id)) {
            next.file = None;
        }
        next.other = Some(id);
        self.navigate(next, tx);
    }

    pub fn inspect(&mut self, file: FileHash, tx: &mut Tx) {
        self.focus.file = Some(file);
        self.copied = None;
        self.inspecting = true;
        let _ = tx.replace_url(&self.url());
    }

    fn select_scope(&mut self, scope: Scope) {
        self.scope = scope;
        if !self
            .selected()
            .is_some_and(|f| f.in_torrent(&self.focus.base) && scope.matches(f, self))
        {
            self.focus.file = self
                .members(&self.focus.base)
                .into_iter()
                .find(|f| scope.matches(f, self))
                .and_then(|f| f.file.sha256.clone());
            self.copied = None;
            self.inspecting = false;
        }
    }

    pub fn filter(&mut self, scope: Scope, tx: &mut Tx) {
        self.select_scope(scope);
        let _ = tx.replace_url(&self.url());
        tx.scroll_to_y("contents", 0.0);
    }

    pub fn pause(&mut self, tx: &mut Tx) {
        if let Some(file) = self
            .files
            .iter_mut()
            .find(|f| f.file.sha256 == self.focus.file)
        {
            file.file.paused = !file.file.paused;
            self.nav.archive.save(file);
            self.nav.refresh("", false);
        }
        if self.nav.filters.condition.is_some() {
            self.reconcile(tx);
        } else if self.scope == Scope::Attention
            && self
                .selected()
                .is_some_and(|f| !self.scope.matches(f, self))
        {
            self.filter(self.scope, tx);
        }
    }
}
