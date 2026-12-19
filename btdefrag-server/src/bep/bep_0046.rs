//! BEP 46 mutable torrent links. A BEP 44 public key and optional salt
//! identify a publisher. Only the signed `ih` field identifies the torrent.

use crate::{
    bep::{
        bep_0003::bencode::Bencoded,
        bep_0009::Magnet,
        bep_0044::{MutableItem, MutableTarget},
        bep_0053::FileSelection,
    },
    db::own::OwnDb,
};
use anyhow::{Context, Result, ensure};
use url::Url;

mod live;
mod network;
pub use live::UpdateNetwork;
pub(crate) use live::{Subscription, Updates};

#[derive(Clone)]
pub struct UpdateSource {
    key: [u8; 32],
    salt: Vec<u8>,
    target: [u8; 20],
    uri: Url,
}

impl TryFrom<&str> for UpdateSource {
    type Error = anyhow::Error;

    fn try_from(value: &str) -> Result<Self> {
        let uri = Url::parse(value)?;
        ensure!(
            uri.scheme() == "magnet" && uri.cannot_be_a_base() && uri.path().is_empty(),
            "expected BEP 46 magnet URI"
        );
        let mut publisher = None;
        let mut salt = None;
        for (name, value) in uri.query_pairs() {
            match name.as_ref() {
                "xs" => {
                    let Some((namespace, key)) = value.rsplit_once(':') else {
                        continue;
                    };
                    if namespace.eq_ignore_ascii_case("urn:btpk") {
                        let mut decoded = [0u8; 32];
                        hex::decode_to_slice(key, &mut decoded)
                            .context("invalid btpk public key")?;
                        ensure!(
                            publisher.replace(decoded).is_none_or(|old| old == decoded),
                            "conflicting btpk sources"
                        );
                    }
                }
                "s" => {
                    ensure!(value.len() <= 128, "BEP 46 salt exceeds 64 bytes");
                    let bytes = hex::decode(value.as_ref()).context("invalid BEP 46 salt")?;
                    ensure!(
                        salt.as_ref().is_none_or(|old| old == &bytes),
                        "conflicting BEP 46 salts"
                    );
                    salt = Some(bytes);
                }
                "xt" => anyhow::bail!("BEP 46 uses xs instead of a fixed topic"),
                _ => {}
            }
        }
        let key = publisher.context("missing BEP 46 btpk source")?;
        let salt = salt.unwrap_or_default();
        let target = MutableTarget::salted(key, &salt)?.target();
        let source = Self {
            key,
            salt,
            target,
            uri,
        };
        // Validate transfer hints and the selection before the first lookup.
        FileSelection::try_from(&source.link([0; 20])?)?;
        Ok(source)
    }
}

impl UpdateSource {
    pub(crate) fn recognizes(text: &str) -> bool {
        Url::parse(text).is_ok_and(|uri| {
            uri.scheme() == "magnet"
                && uri.query_pairs().any(|(name, value)| {
                    name == "xs"
                        && value.rsplit_once(':').is_some_and(|(namespace, _)| {
                            namespace.eq_ignore_ascii_case("urn:btpk")
                        })
                })
        })
    }

    pub fn target(&self) -> [u8; 20] {
        self.target
    }

    /// A canonical, shareable source omits tracker credentials, peer hints
    /// and the subscriber's file selection.
    pub fn as_magnet(&self) -> String {
        let mut uri = format!("magnet:?xs=urn:btpk:{}", hex::encode(self.key));
        if !self.salt.is_empty() {
            uri.push_str("&s=");
            uri.push_str(&hex::encode(&self.salt));
        }
        uri
    }

    fn link(&self, hash: [u8; 20]) -> Result<Magnet> {
        let mut uri = self.uri.clone();
        uri.query_pairs_mut()
            .append_pair("xt", &format!("urn:btih:{}", hex::encode(hash)));
        Magnet::try_from(uri.as_str())
    }

    fn authenticate(&self, item: MutableItem) -> Result<Revision> {
        ensure!(
            item.public_key() == self.key && item.salt() == self.salt,
            "BEP 46 item belongs to another source"
        );
        let value = Bencoded::new(item.as_ref());
        value.validate_canonical()?;
        let field = value
            .dictionary_value(b"ih")?
            .context("missing BEP 46 ih")?;
        let hash = Bencoded::new(field)
            .byte_string()?
            .try_into()
            .context("BEP 46 ih must be a 20-byte string")?;
        Ok(Revision {
            item,
            link: self.link(hash)?,
        })
    }

    async fn saved(&self, db: &OwnDb) -> Result<Option<Revision>> {
        db.torrent_update(self.key, &self.salt)
            .await?
            .map(|item| self.authenticate(item))
            .transpose()
    }

    // Concurrent get, push and publish deliveries share the same SQLite
    // compare-and-advance operation. Never downgrade or accept equivocation.
    async fn accept(&self, db: &OwnDb, item: MutableItem) -> Result<Revision> {
        let update = self.authenticate(item)?;
        if db.advance_torrent_update(&update.item).await? {
            return Ok(update);
        }
        let current = self
            .saved(db)
            .await?
            .context("missing stored BEP 46 item")?;
        ensure!(
            current.sequence() > update.sequence() || current.item == update.item,
            "conflicting BEP 46 item at same sequence"
        );
        Ok(current)
    }

    pub async fn latest(&self, dht: &impl UpdateNetwork, db: &OwnDb) -> Result<Option<Revision>> {
        let current = self.saved(db).await?;
        let since = current.as_ref().map(Revision::sequence);
        match dht.newer(self.key, &self.salt, since).await? {
            Some(item) => Ok(Some(self.accept(db, item).await?)),
            None => Ok(current),
        }
    }
}

pub struct Revision {
    item: MutableItem,
    link: Magnet,
}

impl<'a> From<&'a Revision> for crate::db::own::Admission<'a> {
    fn from(revision: &'a Revision) -> Self {
        Self::Current(&revision.item)
    }
}

impl Revision {
    fn sequence(&self) -> i64 {
        self.item.sequence()
    }
    pub fn magnet(&self) -> &Magnet {
        &self.link
    }
    async fn refresh(&self, dht: &impl UpdateNetwork) -> Result<usize> {
        dht.renew(&self.item).await
    }
}

#[cfg(test)]
mod tests;
