//! Keep raw bencoded data out of serde_bencode::Value. An item can be an
//! integer wider than i64 or a dictionary whose original order must be
//! checked before its signature. The enclosing KRPC metadata uses the
//! ordinary byte-string and i64 fields.
use super::{Fields, ImmutableItem, MutableItem, MutableTarget, RawFields, Rejection};
use crate::bep::bep_0032::MAX_PAYLOAD;
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;
use std::{collections::BTreeMap, sync::Arc};

/// Untrusted wire data. Only a verified Item can enter a store or leave a lookup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Content {
    fields: Fields,
    value: Option<Arc<[u8]>>,
}

impl Content {
    pub(super) fn dictionary(self) -> Result<Fields> {
        let mut body = self.fields;
        if let Some(v) = self.value {
            body.insert(b"v".to_vec(), serde_bencode::from_bytes(&v)?);
        }
        Ok(body)
    }
    pub(crate) fn parse(body: &[u8]) -> Result<Self> {
        let raw = RawFields::try_from(body)?;
        let mut fields = Fields::new();
        for key in [b"k".as_slice(), b"sig", b"salt"] {
            if let Some(bytes) = raw.bytes(key)? {
                fields.insert(key.to_vec(), Value::Bytes(bytes.to_vec()));
            }
        }
        for key in [b"seq".as_slice(), b"cas"] {
            if let Some(number) = raw.number(key)? {
                fields.insert(key.to_vec(), Value::Int(number));
            }
        }
        Ok(Self {
            fields,
            value: raw.value()?.map(Arc::from),
        })
    }

    pub(crate) fn metadata(&self) -> Fields {
        self.fields.clone()
    }
    pub(super) fn seq(&self) -> Option<i64> {
        match self.fields.get(b"seq".as_slice()) {
            Some(Value::Int(n)) => Some(*n),
            _ => None,
        }
    }

    fn encode_body(&self, fields: &Fields) -> Result<Vec<u8>> {
        // All BEP 44 body keys except v precede v lexicographically.
        let mut body = serde_bencode::to_bytes(&Value::Dict(fields.clone()))?;
        if let Some(raw) = &self.value {
            ensure!(
                fields.keys().all(|k| k.as_slice() < b"v".as_slice()),
                Rejection::Invalid
            );
            body.pop();
            body.extend(b"1:v");
            body.extend_from_slice(raw);
            body.push(b'e');
        }
        Ok(body)
    }

    /// Budget the actual reply, including TID, IP and protocol/version flags.
    /// Shorten only at complete contact boundaries. Never split a value.
    pub(crate) fn encode(&self, mut envelope: Fields, key: &[u8]) -> Result<Vec<u8>> {
        let Some(Value::Dict(mut fields)) = envelope.remove(key) else {
            bail!(Rejection::Invalid)
        };
        let mut attrs = BTreeMap::new();
        for (key, field) in envelope {
            attrs.insert(key, serde_bencode::to_bytes(&field)?);
        }
        loop {
            attrs.insert(key.to_vec(), self.encode_body(&fields)?);
            let mut packet = vec![b'd'];
            for (key, field) in &attrs {
                packet.extend(format!("{}:", key.len()).bytes());
                packet.extend(key);
                packet.extend(field);
            }
            packet.push(b'e');
            if packet.len() <= MAX_PAYLOAD {
                return Ok(packet);
            }
            let longest = [(b"nodes".as_slice(), 26), (b"nodes6".as_slice(), 38)]
                .into_iter()
                .filter_map(|(key, width)| {
                    let Some(Value::Bytes(list)) = fields.get(key) else {
                        return None;
                    };
                    (list.len() >= width).then_some((list.len(), key, width))
                })
                .max();
            if let Some((size, key, width)) = longest
                && let Some(Value::Bytes(list)) = fields.get_mut(key)
            {
                list.truncate(size - width);
            } else if attrs.remove(b"v".as_slice()).is_none() {
                // Empty lists carry no contacts. Drop just enough optional
                // fields for an otherwise valid value with a long TID.
                if self.present()
                    && (fields.remove(b"nodes6".as_slice()).is_some()
                        || fields.remove(b"nodes".as_slice()).is_some())
                {
                    continue;
                }
                bail!(Rejection::Large);
            }
        }
    }

    pub(super) fn authenticate(&self, expected: Option<&MutableTarget>) -> Result<Item> {
        let encoded = self.value.as_deref().context(Rejection::Invalid)?;
        // Immutable data never carries even a partial mutable header.
        if self.fields.is_empty() {
            ensure!(expected.is_none(), Rejection::Invalid);
            return Ok(Item::Immutable(ImmutableItem::try_from(encoded)?));
        }
        let body = self.encode_body(&self.fields)?;
        let signed = match expected {
            Some(key) => {
                ensure!(
                    !self.fields.contains_key(b"salt".as_slice())
                        && !self.fields.contains_key(b"cas".as_slice()),
                    Rejection::Invalid
                );
                key.from_reply(&body)?.context(Rejection::Invalid)?
            }
            None => MutableItem::from_put(&body)?,
        };
        Ok(Item::Mutable(signed))
    }

    pub(super) fn compare(&self) -> Option<i64> {
        match self.fields.get(b"cas".as_slice()) {
            Some(Value::Int(n)) => Some(*n),
            _ => None,
        }
    }
    pub(super) fn present(&self) -> bool {
        self.value.is_some()
    }
    pub(super) fn hint(&self) -> bool {
        self.fields.len() == usize::from(self.seq().is_some())
    }
}

/// Authenticated, immutable snapshot for rendering GET and PUT messages.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Item {
    Immutable(ImmutableItem),
    Mutable(MutableItem),
}

impl Item {
    pub fn target(&self) -> [u8; 20] {
        match self {
            Self::Mutable(m) => m.target(),
            Self::Immutable(i) => i.target(),
        }
    }

    pub fn seq(&self) -> Option<i64> {
        match self {
            Self::Mutable(m) => Some(m.sequence()),
            Self::Immutable(_) => None,
        }
    }

    pub fn reply(&self, since: Option<i64>) -> Content {
        let mut body = Fields::new();
        let value = match self {
            Self::Immutable(item) => Some(item.0.clone()),
            Self::Mutable(item) => {
                body.insert(b"seq".to_vec(), Value::Int(item.seq));
                if since.is_some_and(|s| s >= item.seq) {
                    None
                } else {
                    body.insert(b"k".to_vec(), Value::Bytes(item.owner.key.to_vec()));
                    body.insert(b"sig".to_vec(), Value::Bytes(item.signature.to_vec()));
                    Some(item.value.0.clone())
                }
            }
        };
        Content {
            fields: body,
            value,
        }
    }

    pub fn proposal(&self, cas: Option<i64>) -> Content {
        let mut content = self.reply(None);
        if let Self::Mutable(item) = self {
            if !item.salt().is_empty() {
                content
                    .fields
                    .insert(b"salt".to_vec(), Value::Bytes(item.salt().to_vec()));
            }
            if let Some(expected) = cas {
                content.fields.insert(b"cas".to_vec(), Value::Int(expected));
            }
        }
        content
    }
}
