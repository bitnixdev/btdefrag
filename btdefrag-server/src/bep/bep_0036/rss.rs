//! A torrent link is either HTTP(S) metainfo or an exact-topic magnet.
//! Resolve enclosures before considering older conventions. Do not mix
//! the enclosure's byte length with the size of the content it describes.
use crate::bep::{bep_0009::Magnet, bep_0053::FileSelection};
use anyhow::{Context, Result, ensure};
use roxmltree::{Document, Node, ParsingOptions};
use sha2::{Digest, Sha256};
use url::Url;

const MEDIA: &str = "http://search.yahoo.com/mrss/";
const EZRSS: &str = "http://xmlns.ezrss.it/0.1/";
const ATOM: &str = "http://www.w3.org/2005/Atom";
const MIME: &str = "application/x-bittorrent";
const LINK_LIMIT: usize = 16_384;
pub(super) const DEFAULT_TTL: u32 = 1800;
pub(super) const XML_LIMIT: usize = 2 * 1024 * 1024;

pub(super) struct Feed {
    pub(super) seconds: u32,
    pub(super) entries: Vec<Entry>,
}

impl TryFrom<&[u8]> for Feed {
    type Error = anyhow::Error;
    fn try_from(xml: &[u8]) -> Result<Self> {
        ensure!(xml.len() <= XML_LIMIT, "RSS document too large");
        let options = ParsingOptions {
            allow_dtd: false,
            nodes_limit: 32_768,
            ..Default::default()
        };
        let doc = Document::parse_with_options(std::str::from_utf8(xml)?, options)?;
        let root = doc.root_element();
        let (channel, tag) = if root.has_tag_name("rss") && root.tag_name().namespace().is_none() {
            let mut channels = root
                .children()
                .filter(|n| n.has_tag_name("channel") && n.tag_name().namespace().is_none());
            let channel = channels.next().context("missing RSS channel")?;
            ensure!(channels.next().is_none(), "ambiguous RSS channel");
            (channel, "item")
        } else {
            ensure!(
                root.has_tag_name((ATOM, "feed")),
                "expected an RSS or Atom feed"
            );
            (root, "entry")
        };
        let seconds = channel
            .children()
            .find(|n| n.has_tag_name("ttl") && n.tag_name().namespace().is_none())
            .and_then(|n| n.text()?.trim().parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_TTL);
        let mut entries = Vec::new();
        for item in channel.children().filter(|n| {
            n.has_tag_name(tag) && n.tag_name().namespace() == channel.tag_name().namespace()
        }) {
            if let Some(entry) = Article(item).entry() {
                ensure!(entries.len() < 512, "too many torrent feed entries");
                entries.push(entry);
            }
        }
        Ok(Self { seconds, entries })
    }
}

pub(super) struct Entry {
    pub(super) id: [u8; 32],
    pub(super) title: String,
    pub(super) description: String,
    pub(super) link: Link,
    pub(super) torrent_bytes: Option<u64>,
    pub(super) content_bytes: Option<u64>,
}

/// The optional legacy vocabulary may be unqualified, under a torrent
/// wrapper, or qualified by XML namespace, irrespective of its prefix.
struct Article<'a, 'xml>(Node<'a, 'xml>);
impl<'a, 'xml> Article<'a, 'xml> {
    fn tags(&self, name: &'static str) -> impl Iterator<Item = Node<'a, 'xml>> {
        self.0.children().filter(move |n| {
            n.has_tag_name(name) && n.tag_name().namespace() == self.0.tag_name().namespace()
        })
    }

    fn simple(&self, name: &'static str) -> Option<&'a str> {
        self.tags(name)
            .find_map(|n| n.text().map(str::trim).filter(|s| !s.is_empty()))
    }

    fn extra(&self, name: &str) -> Option<&'a str> {
        for node in self.0.children().filter(Node::is_element) {
            let ns = node.tag_name().namespace();
            if ns == Some(EZRSS) && node.has_tag_name(name) {
                return node.text().map(str::trim);
            }
            if matches!(ns, None | Some(EZRSS)) && node.has_tag_name("torrent") {
                if let Some(value) = node.attribute(name) {
                    return Some(value.trim());
                }
                if let Some(value) = node
                    .children()
                    .find(|n| {
                        n.has_tag_name(name)
                            && matches!(n.tag_name().namespace(), None | Some(EZRSS))
                    })
                    .and_then(|n| n.text())
                {
                    return Some(value.trim());
                }
            }
        }
        None
    }

    fn media(&self, name: &'static str) -> impl Iterator<Item = Node<'a, 'xml>> {
        self.0
            .children()
            .filter(move |n| n.has_tag_name((MEDIA, name)))
    }

    fn torrent_media(&self) -> impl Iterator<Item = Node<'a, 'xml>> {
        self.media("content").filter(|n| {
            n.attribute("type")
                .is_none_or(|v| v.trim().eq_ignore_ascii_case(MIME))
        })
    }

    fn content_bytes(&self, selected: &Link) -> Option<u64> {
        self.extra("contentlength")
            .and_then(|s| s.parse().ok())
            .or_else(|| {
                self.torrent_media().find_map(|media| {
                    let target = Url::parse(media.attribute("url")?.trim()).ok()?;
                    if target != selected.0 {
                        return None;
                    }
                    media
                        .attribute("fileSize")
                        .or_else(|| media.attribute("filesize"))?
                        .trim()
                        .parse()
                        .ok()
                })
            })
    }

    fn enclosure(&self) -> Option<(Link, Option<u64>)> {
        let atom = self.0.has_tag_name((ATOM, "entry"));
        let (tag, source) = if atom {
            ("link", "href")
        } else {
            ("enclosure", "url")
        };
        self.tags(tag).find_map(|element| {
            if atom && element.attribute("rel") != Some("enclosure") {
                return None;
            }
            if !element.attribute("type")?.trim().eq_ignore_ascii_case(MIME) {
                return None;
            }
            Some((
                Link::parse(element.attribute(source)?)?,
                element.attribute("length").and_then(|s| s.parse().ok()),
            ))
        })
    }

    fn hash_link(&self) -> Option<Link> {
        let hash = self
            .extra("infohash")
            .or_else(|| {
                self.media("hash")
                    .find(|n| {
                        n.attribute("algo")
                            .is_some_and(|a| a.eq_ignore_ascii_case("sha1"))
                    })
                    .and_then(|n| n.text())
                    .map(str::trim)
            })
            .or_else(|| self.simple("guid"))?;
        let namespace = match hash.len() {
            40 => "btih:",
            64 => "btmh:1220",
            _ => return None,
        };
        Link::parse(&format!("magnet:?xt=urn:{namespace}{hash}"))
    }

    fn with_trackers(&self, mut uri: Link) -> Option<Link> {
        if uri.0.scheme() != "magnet" {
            return Some(uri);
        }
        for tracker in self
            .0
            .children()
            .filter(|n| {
                n.has_tag_name("torrent") && matches!(n.tag_name().namespace(), None | Some(EZRSS))
            })
            .flat_map(|n| n.descendants())
            .filter(|n| {
                n.has_tag_name("tracker") && matches!(n.tag_name().namespace(), None | Some(EZRSS))
            })
            .filter_map(|n| n.text())
            .take(64)
        {
            if let Ok(url) = Url::parse(tracker.trim())
                && matches!(url.scheme(), "udp" | "http" | "https")
                && url.has_host()
                && tracker.len() <= 2048
                && uri.0.as_str().len() + 4 + url.as_str().len() * 3 <= LINK_LIMIT
            {
                uri.0.query_pairs_mut().append_pair("tr", url.as_str());
            }
        }
        Link::parse(uri.0.as_str())
    }

    fn fallback(&self) -> Option<Link> {
        self.extra("magneturi")
            .and_then(Link::parse)
            .or_else(|| {
                self.torrent_media()
                    .find_map(|n| Link::parse(n.attribute("url")?))
            })
            .or_else(|| self.simple("link").and_then(Link::parse))
            .or_else(|| self.simple("guid").and_then(Link::parse))
            .or_else(|| self.hash_link())
    }

    fn entry(&self) -> Option<Entry> {
        let (link, torrent_bytes) = self
            .enclosure()
            .or_else(|| self.fallback().map(|url| (url, None)))?;
        // Match the advertised resource before adding supplemental trackers.
        let content_bytes = self.content_bytes(&link);
        let link = self.with_trackers(link)?;
        let guid = self.simple("guid").or_else(|| self.simple("id"));
        let id = link.delivery_id(guid)?;
        Some(Entry {
            id,
            title: self
                .simple("title")
                .or_else(|| self.extra("filename"))
                .unwrap_or_default()
                .to_owned(),
            description: self
                .simple("description")
                .or_else(|| self.simple("summary"))
                .unwrap_or_default()
                .to_owned(),
            link,
            torrent_bytes,
            content_bytes,
        })
    }
}

pub(super) struct Link(pub(super) Url);
impl Link {
    /// Two entries may share an info-hash GUID while requesting different
    /// subsets. Scope preview IDs and acknowledgements to the requested files.
    fn delivery_id(&self, guid: Option<&str>) -> Option<[u8; 32]> {
        if self.0.as_str().len() > LINK_LIMIT {
            return None;
        }
        let mut digest = Sha256::new();
        digest.update(guid.unwrap_or(self.0.as_str()));
        if self.0.scheme() == "magnet" {
            let magnet = Magnet::try_from(self.0.as_str()).ok()?;
            FileSelection::try_from(&magnet).ok()?;
            for selection in magnet.parameters("so") {
                // Neither XML text nor a valid BEP 53 range can contain NUL.
                digest.update([0]);
                digest.update(selection);
            }
        }
        Some(digest.finalize().into())
    }

    fn parse(text: &str) -> Option<Self> {
        let url = Url::parse(text.trim()).ok()?;
        match url.scheme() {
            "http" | "https"
                if url.has_host() && url.username().is_empty() && url.password().is_none() =>
            {
                Some(Self(url))
            }
            "magnet" => {
                // Defer rejection of oversized or selection-bearing links
                // until after precedence. A fallback could request every file.
                if url.as_str().len() <= LINK_LIMIT
                    && !url.query_pairs().any(|(key, _)| key == "so")
                {
                    Magnet::try_from(url.as_str()).ok()?;
                }
                Some(Self(url))
            }
            _ => None,
        }
    }
}
