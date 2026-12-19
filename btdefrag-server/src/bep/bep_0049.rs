//! BEP 49. Signed or mutable discovery identifies a publication. Membership
//! and links come from the exact authenticated info dictionary. An item's
//! SHA-1 is a reuse hint. Only verified pieces can supply its bytes.
mod publish;
mod response;
pub use publish::CreateFeed;

use super::{
    bep_0003::bencode::Bencoded, bep_0009::Magnet, bep_0036::FeedContacts, bep_0046::UpdateSource,
    bep_0053::FileSelection,
};
use crate::torrent::Metainfo;
use anyhow::{Context, Result, bail, ensure};
use std::collections::{BTreeMap, HashSet};

/// The same checked link is followed by the resolver and shown to users.
/// Bounds are checked later against the referenced edition's own files.
struct Topic(Magnet);

impl TryFrom<&str> for Topic {
    type Error = anyhow::Error;

    fn try_from(uri: &str) -> Result<Self> {
        let magnet = Magnet::try_from(uri)?;
        FileSelection::try_from(&magnet)?;
        Ok(Self(magnet))
    }
}

/// Only HEADs can name an update authority or previous revision.
/// Both HEADs and archives can point to an older archive.
enum Position {
    Head {
        previous: Option<Topic>,
        publisher: Option<UpdateSource>,
    },
    Archive,
}

struct Item {
    name: String,
    length: u64,
    hint: [u8; 20],
}

/// The original index identifies each item, even for duplicate filenames.
pub(crate) struct Edition {
    position: Position,
    older: Option<Topic>,
    items: BTreeMap<i32, Item>,
    file_count: usize,
    identity: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) enum Hop {
    Previous,
    Archive,
}

impl TryFrom<&Metainfo> for Edition {
    type Error = anyhow::Error;

    fn try_from(torrent: &Metainfo) -> Result<Self> {
        let info = Bencoded::new(&torrent.info_dict_bytes);
        let marker = info
            .dictionary_value(b"bep49")?
            .context("not a distributed feed")?;
        ensure!(
            info.dictionary_value(b"files")?.is_some()
                || (!torrent.version().has_v1() && info.dictionary_value(b"file tree")?.is_some()),
            "BEP 49 requires a multi-file layout"
        );
        let links = Bencoded::new(marker);
        let archive = match links.dictionary_value(b"archive")? {
            None | Some(b"i0e") => false,
            Some(b"i1e") => true,
            _ => bail!("invalid BEP 49 archive flag"),
        };
        let text = |key: &[u8]| -> Result<Option<&str>> {
            links
                .dictionary_value(key)?
                .map(|bytes| Ok(std::str::from_utf8(Bencoded::new(bytes).byte_string()?)?))
                .transpose()
        };
        let previous = text(b"prev")?.map(Topic::try_from).transpose()?;
        let older = text(b"archive next")?.map(Topic::try_from).transpose()?;
        let source = text(b"bep46 source")?;
        let position = if archive {
            ensure!(
                previous.is_none() && source.is_none(),
                "BEP 49 archives cannot contain prev or bep46 source"
            );
            Position::Archive
        } else {
            Position::Head {
                previous,
                publisher: source.map(UpdateSource::try_from).transpose()?,
            }
        };

        let mut items = BTreeMap::new();
        for file in &torrent.file_metas {
            if file.is_padding()
                || file.is_symlink()
                || file.path.contains(std::path::MAIN_SEPARATOR)
            {
                continue;
            }
            items.insert(
                file.file_index,
                Item {
                    name: file.path.clone(),
                    length: u64::try_from(file.size)?,
                    hint: file.require_sha1_hint()?,
                },
            );
        }
        let digest = torrent
            .v2()
            .map_or(torrent.info_hash.as_slice(), |v| v.identity_bytes());
        Ok(Self {
            position,
            older,
            items,
            file_count: torrent.file_metas.len(),
            identity: digest.to_vec(),
        })
    }
}

impl Edition {
    pub(crate) fn follow(&self, hop: Hop, contacts: FeedContacts) -> Result<Magnet> {
        let link = match hop {
            Hop::Archive => self.older.as_ref().context("feed has no older archive"),
            Hop::Previous => match &self.position {
                Position::Head { previous, .. } => {
                    previous.as_ref().context("feed has no previous revision")
                }
                Position::Archive => bail!("archive has no previous revision"),
            },
        }?;
        Ok(link.0.in_feed(|tracker| contacts.permits_tracker(tracker)))
    }

    pub(crate) fn reached(&self, hop: Hop) -> Result<()> {
        ensure!(
            matches!(
                (&self.position, hop),
                (Position::Archive, Hop::Archive) | (Position::Head { .. }, Hop::Previous)
            ),
            "feed link resolved to the wrong kind of edition"
        );
        Ok(())
    }

    /// Validate every supplied index before scheduling any download. A new
    /// selection may narrow a BEP 53 link but can never widen one.
    pub(crate) fn select(mut self, selection: &FileSelection, indices: &[i32]) -> Result<Self> {
        let allowed = selection
            .pending(self.file_count, &HashSet::new())?
            .collect::<HashSet<_>>();
        let mut requested = indices.iter().copied().collect::<HashSet<_>>();
        let all = requested.is_empty();
        self.items
            .retain(|index, _| allowed.contains(index) && (all || requested.remove(index)));
        ensure!(requested.is_empty(), "item is outside the selected feed");
        Ok(self)
    }

    /// An empty catalog schedules nothing. An unrestricted BEP 53 selection
    /// would instead request every regular file, including feed metadata.
    pub(crate) fn downloads(&self) -> Result<Option<FileSelection>> {
        if self.items.is_empty() {
            return Ok(None);
        }
        FileSelection::only(self.items.keys().copied()).map(Some)
    }
}

#[cfg(test)]
pub(crate) mod tests;
