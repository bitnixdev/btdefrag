use std::{cmp::Reverse, collections::HashSet};

use btdefrag_web_types::LibraryQuery;
use rune::{TextEdit, Tx};

use super::{Design, file::SeedFile, sample};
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
    All,
    Shared,
    Attention,
}

impl Scope {
    pub fn matches(self, f: &FileViewData) -> bool {
        match self {
            Self::All => true,
            Self::Shared => f.views().1 > 1,
            Self::Attention => {
                f.path_issue().is_some() || f.full() == 0 || f.file.is_partial() || f.file.paused
            }
        }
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
        let files = sample::library();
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
            files,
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

    pub fn find_files(&self) -> Vec<&FileViewData> {
        let query = LibraryQuery {
            q: self.query.text.trim().to_owned(),
            ..Default::default()
        };
        self.files
            .iter()
            .filter(|f| match query.hash_prefix() {
                Some(prefix) => f
                    .digest()
                    .get(..prefix.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(prefix)),
                None => query.q.is_empty() || f.file.matches_query(&query.q),
            })
            .collect()
    }

    pub fn restore(&mut self, raw: &str) {
        let url = url::Url::parse(raw)
            .or_else(|_| url::Url::parse("http://localhost/")?.join(raw))
            .ok();
        let param = |name: &str| {
            url.as_ref()?
                .query_pairs()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.into_owned())
        };
        let torrent = |key: &str| {
            InfoHashHex::parse(&param(key)?).filter(|id| self.catalog().any(|r| r.info_hash == *id))
        };
        let design = match param("preview").as_deref() {
            Some("related" | "web") => Design::Related,
            Some("compare") => Design::Compare,
            _ => Design::Browse,
        };
        let base = torrent("torrent").unwrap_or_else(|| {
            self.catalog()
                .next()
                .expect("library has torrents")
                .info_hash
                .clone()
        });
        let other = torrent("with");
        let file = param("file").as_deref().and_then(FileHash::parse);
        self.apply(Focus {
            design,
            base,
            other,
            file,
        });
    }

    fn apply(&mut self, mut next: Focus) {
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
        next.file = wanted.or(first).and_then(|f| f.file.sha256.clone());
        self.folded.clear();
        self.focus = next;
        self.query = TextEdit::default();
        self.scope = Scope::All;
        self.choosing = false;
        self.picking_other = false;
        self.inspecting = self.selected().is_some_and(|f| f.file.torrents.is_empty());
        self.copied = None;
    }

    pub fn navigate(&mut self, next: Focus, tx: &mut Tx) {
        let old = self.focus.clone();
        self.apply(next);
        if old != self.focus {
            let _ = tx.push_url(&self.focus.url());
            self.reveal(tx);
        }
    }

    pub fn reveal(&self, tx: &mut Tx) {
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
        let _ = tx.replace_url(&self.focus.url());
    }

    pub fn filter(&mut self, scope: Scope, tx: &mut Tx) {
        self.scope = scope;
        if !self
            .selected()
            .is_some_and(|f| f.in_torrent(&self.focus.base) && scope.matches(f))
        {
            self.focus.file = self
                .members(&self.focus.base)
                .into_iter()
                .find(|f| scope.matches(f))
                .and_then(|f| f.file.sha256.clone());
            self.copied = None;
            self.inspecting = false;
            let _ = tx.replace_url(&self.focus.url());
        }
        tx.scroll_to_y("contents", 0.0);
    }

    pub fn pause(&mut self, tx: &mut Tx) {
        if let Some(file) = self
            .files
            .iter_mut()
            .find(|f| f.file.sha256 == self.focus.file)
        {
            file.file.paused = !file.file.paused;
        }
        if self.scope == Scope::Attention && self.selected().is_some_and(|f| !self.scope.matches(f))
        {
            self.filter(self.scope, tx);
        }
    }
}
