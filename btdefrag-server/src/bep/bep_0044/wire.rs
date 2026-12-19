use super::{Bencoded, MutableItem, Rejection};
use anyhow::{Context, Result, ensure};

pub type Fields = std::collections::HashMap<Vec<u8>, serde_bencode::value::Value>;

/// Identity-bearing bytes stay in their original order. Outer KRPC
/// dictionaries may be unordered, but keys must be unique.
pub(super) struct RawFields<'a>(Bencoded<'a>);
impl<'a> RawFields<'a> {
    fn new(fields: Bencoded<'a>) -> Self {
        Self(fields)
    }
}

impl<'a> TryFrom<&'a [u8]> for RawFields<'a> {
    type Error = anyhow::Error;
    fn try_from(bytes: &'a [u8]) -> Result<Self> {
        let fields = Bencoded::new(bytes);
        fields.validate()?;
        Ok(Self::new(fields))
    }
}

impl<'a> RawFields<'a> {
    pub fn value(&self) -> Result<Option<&'a [u8]>> {
        self.0.dictionary_value(b"v")
    }
    pub fn bytes(&self, key: &[u8]) -> Result<Option<&'a [u8]>> {
        self.0
            .dictionary_value(key)?
            .map(|raw| Bencoded::new(raw).byte_string())
            .transpose()
    }
    pub fn number(&self, key: &[u8]) -> Result<Option<i64>> {
        let n = self
            .0
            .dictionary_value(key)?
            .map(|raw| Bencoded::new(raw).integer())
            .transpose()?;
        ensure!(n.is_none_or(|n| n >= 0), Rejection::Invalid);
        Ok(n)
    }
    pub fn signed(&self, salt: &[u8]) -> Result<MutableItem> {
        let key = self.bytes(b"k")?.context(Rejection::Invalid)?.try_into()?;
        let signature = self
            .bytes(b"sig")?
            .context(Rejection::Invalid)?
            .try_into()
            .map_err(|_| Rejection::Signature)?;
        let seq = self.number(b"seq")?.context(Rejection::Invalid)?;
        let value = self.value()?.context(Rejection::Invalid)?;
        MutableItem::verify(key, salt, seq, signature, value)
    }
}
