//! Only the RPC boundary needs printable digests and wire messages.
use super::{Edition, Item, Position, Topic, UpdateSource};
use crate::bep::bep_0009::MetadataIdentity;
use btdefrag_proto::btdefrag::{DistributedFeedItem, DistributedFeedResponse};

/// Preserve exact topics and the validated BEP 53 constraints. Never emit
/// display names, tracker credentials, peer hints or other parameters.
impl std::fmt::Display for Topic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.identity() {
            MetadataIdentity::V1(hash) => write!(f, "magnet:?xt=urn:btih:{}", hex::encode(hash)),
            MetadataIdentity::V2(hash) => {
                write!(f, "magnet:?xt=urn:btmh:1220{}", hex::encode(hash))
            }
            MetadataIdentity::Hybrid { v1, v2 } => write!(
                f,
                "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}",
                hex::encode(v1),
                hex::encode(v2)
            ),
        }?;
        for selection in self.0.parameters("so") {
            write!(f, "&so={selection}")?;
        }
        Ok(())
    }
}

impl Item {
    fn report(self, index: i32) -> DistributedFeedItem {
        DistributedFeedItem {
            file_index: index,
            name: self.name,
            length: self.length,
            sha1_hint: hex::encode(self.hint),
        }
    }
}

impl Edition {
    pub(crate) fn report(
        self,
        lookup: Option<&UpdateSource>,
        download_ids: Vec<i64>,
    ) -> DistributedFeedResponse {
        let (archive, previous, update_source) = match self.position {
            Position::Archive => (true, None, None),
            Position::Head {
                previous,
                publisher,
            } => (
                false,
                previous.as_ref().map(ToString::to_string),
                lookup.or(publisher.as_ref()).map(UpdateSource::as_magnet),
            ),
        };
        DistributedFeedResponse {
            info_hash: hex::encode(self.identity),
            items: self
                .items
                .into_iter()
                .map(|(index, item)| item.report(index))
                .collect(),
            archive_next: self.older.as_ref().map(ToString::to_string),
            archive,
            previous,
            update_source,
            download_ids,
        }
    }
}
