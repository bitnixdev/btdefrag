//! Only the RPC boundary needs printable digests and wire messages.
use super::{Edition, Head, Item, Topic, UpdateSource};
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

impl Head {
    /// The authenticated lookup identifies the publisher, even when this
    /// same HEAD was also published under another key.
    fn print_links(&self, lookup: Option<&UpdateSource>) -> (Option<String>, Option<String>) {
        (
            self.previous.as_ref().map(ToString::to_string),
            lookup
                .or(self.publisher.as_deref())
                .map(UpdateSource::as_magnet),
        )
    }
}

impl Edition {
    pub(crate) fn report(
        self,
        lookup: Option<&UpdateSource>,
        download_ids: Vec<i64>,
    ) -> DistributedFeedResponse {
        let (previous, update_source) = self
            .head
            .as_ref()
            .map(|head| head.print_links(lookup))
            .unwrap_or_default();
        DistributedFeedResponse {
            info_hash: hex::encode(self.identity),
            items: self
                .items
                .into_iter()
                .map(|(index, item)| item.report(index))
                .collect(),
            archive_next: self.older.as_ref().map(ToString::to_string),
            archive: self.head.is_none(),
            previous,
            update_source,
            download_ids,
        }
    }
}
