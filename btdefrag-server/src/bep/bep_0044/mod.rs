//! BEP 44. Authenticate the original bencoded value. The public API
//! distinguishes a mutable item's identity from a verified revision.
use crate::bep::bep_0003::bencode::Bencoded;
use anyhow::{Result, ensure};
use btdefrag_proto::bep_0044::Signable;
use sha1::{Digest, Sha1};
use std::sync::Arc;

mod content;
mod lookup;
mod store;
mod wire;

pub use content::Content;
pub(crate) use content::Item;
pub(crate) use lookup::{Discovery, Request};
pub(crate) use store::ItemStore;
use wire::{Fields, RawFields};

/// Error codes sent on the wire are stable. Never echo a remote value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rejection {
    Busy = 202,
    Invalid = 203,
    Large = 205,
    Signature = 206,
    Salt = 207,
    Compare = 301,
    Stale = 302,
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Busy => "Item store full",
            Self::Invalid => "Invalid item or token",
            Self::Large => "Item too big",
            Self::Signature => "Invalid signature",
            Self::Salt => "Salt too big",
            Self::Compare => "CAS mismatch",
            Self::Stale => "Sequence number not greater",
        })
    }
}
impl std::error::Error for Rejection {}

/// A complete canonical bencoded value, not just its byte string payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableItem(Arc<[u8]>);

impl TryFrom<&[u8]> for ImmutableItem {
    type Error = anyhow::Error;
    fn try_from(value: &[u8]) -> Result<Self> {
        ensure!(value.len() <= 1000, Rejection::Large);
        Bencoded::new(value).validate_canonical()?;
        Ok(Self(value.into()))
    }
}

impl AsRef<[u8]> for ImmutableItem {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl ImmutableItem {
    pub fn target(&self) -> [u8; 20] {
        Sha1::digest(self.as_ref()).into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutableTarget {
    key: [u8; 32],
    salt: Arc<[u8]>,
}

impl MutableTarget {
    fn new(key: [u8; 32], salt: Arc<[u8]>) -> Self {
        Self { key, salt }
    }

    pub fn salted(key: [u8; 32], salt: &[u8]) -> Result<Self> {
        ensure!(salt.len() <= 64, Rejection::Salt);
        Ok(Self::new(key, Arc::from(salt)))
    }

    pub fn target(&self) -> [u8; 20] {
        Sha1::new()
            .chain_update(self.key)
            .chain_update(self.salt.as_ref())
            .finalize()
            .into()
    }

    /// The reply omits the salt. Only the caller's subscription identifies it.
    pub fn from_reply(&self, body: &[u8]) -> Result<Option<MutableItem>> {
        let fields = RawFields::try_from(body)?;
        if fields.value()?.is_none() {
            ensure!(
                fields.bytes(b"k")?.is_none() && fields.bytes(b"sig")?.is_none(),
                Rejection::Invalid
            );
            fields.number(b"seq")?;
            return Ok(None);
        }
        let item = fields.signed(&self.salt)?;
        ensure!(&item.owner == self, Rejection::Invalid);
        Ok(Some(item))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutableItem {
    owner: MutableTarget,
    seq: i64,
    signature: [u8; 64],
    value: ImmutableItem,
}

impl MutableItem {
    pub fn verify(
        key: [u8; 32],
        salt: &[u8],
        seq: i64,
        signature: [u8; 64],
        value: &[u8],
    ) -> Result<Self> {
        let owner = MutableTarget::salted(key, salt)?;
        let value = ImmutableItem::try_from(value)?;
        Signable::encode(salt, seq, value.as_ref())?
            .verify(&key, &signature)
            .map_err(|_| Rejection::Signature)?;
        Ok(Self {
            owner,
            seq,
            signature,
            value,
        })
    }

    pub fn sign(seed: &[u8; 32], salt: &[u8], seq: i64, value: &[u8]) -> Result<Self> {
        let value = ImmutableItem::try_from(value)?;
        let (key, signature) = Signable::encode(salt, seq, value.as_ref())?.sign(seed)?;
        Ok(Self {
            owner: MutableTarget::salted(key, salt)?,
            seq,
            signature,
            value,
        })
    }

    pub fn target(&self) -> [u8; 20] {
        self.owner.target()
    }
    pub fn public_key(&self) -> [u8; 32] {
        self.owner.key
    }
    pub fn salt(&self) -> &[u8] {
        &self.owner.salt
    }
    pub fn sequence(&self) -> i64 {
        self.seq
    }
    pub fn signature(&self) -> [u8; 64] {
        self.signature
    }

    /// Parse a BEP 44 or BEP 50 put argument dictionary. The overlay
    /// validates its own token, CAS and topic before applying the item.
    pub fn from_put(args: &[u8]) -> Result<Self> {
        let fields = RawFields::try_from(args)?;
        fields.signed(fields.bytes(b"salt")?.unwrap_or_default())
    }

    pub fn put_fields(&self, token: &[u8], cas: Option<i64>) -> Result<Fields> {
        ensure!(cas.is_none_or(|n| n >= 0), Rejection::Invalid);
        let mut body = Item::Mutable(self.clone()).proposal(cas).dictionary()?;
        body.insert(
            b"token".to_vec(),
            serde_bencode::value::Value::Bytes(token.to_vec()),
        );
        Ok(body)
    }

    /// A pub/sub overlay carries the same signature, never the salt.
    pub fn reply_fields(&self, since: Option<i64>) -> Result<Fields> {
        Item::Mutable(self.clone()).reply(since).dictionary()
    }
}
impl AsRef<[u8]> for MutableItem {
    fn as_ref(&self) -> &[u8] {
        self.value.as_ref()
    }
}

#[cfg(test)]
mod replay;
#[cfg(test)]
mod tests;
