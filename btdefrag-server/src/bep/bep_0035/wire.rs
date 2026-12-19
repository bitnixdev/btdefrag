//! Wrap unchanged raw bencoded values, including other signatures and
//! extensions which this implementation doesn't know how to deserialize.
use super::Identity;
use crate::bep::bep_0003::bencode::Bencoded;
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;

struct Dictionary<'a>(BTreeMap<&'a [u8], &'a [u8]>);

impl<'a> Dictionary<'a> {
    fn parse(encoded: &'a [u8]) -> Result<Self> {
        let mut fields = BTreeMap::new();
        Bencoded::new(encoded).dictionary_entries(|id, value| {
            ensure!(
                fields.insert(id, value).is_none(),
                "duplicate dictionary key"
            );
            Ok(())
        })?;
        Ok(Self(fields))
    }

    fn with_entry(self, name: &'a [u8], value: &'a [u8]) -> Vec<u8> {
        let mut fields = self.0;
        fields.insert(name, value);
        let mut bytes = vec![b'd'];
        for (key, raw) in fields {
            ByteString(key).append(&mut bytes);
            bytes.extend_from_slice(raw);
        }
        bytes.push(b'e');
        bytes
    }
}

struct ByteString<'a>(&'a [u8]);

impl ByteString<'_> {
    fn append(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(self.0.len().to_string().as_bytes());
        bytes.push(b':');
        bytes.extend_from_slice(self.0);
    }
}

/// A single unambiguous metainfo envelope. Checking the original encoding
/// protects both the BEP 3 identity and the signature's exact byte range.
pub(super) struct Envelope<'a> {
    fields: Dictionary<'a>,
    pub(super) info: &'a [u8],
    signatures: Dictionary<'a>,
}

impl<'a> Envelope<'a> {
    pub(super) fn parse(bytes: &'a [u8]) -> Result<Self> {
        Bencoded::new(bytes).validate_metainfo()?;
        let fields = Dictionary::parse(bytes)?;
        let info = *fields
            .0
            .get(b"info".as_slice())
            .context("missing torrent info")?;
        let signatures = Dictionary::parse(
            fields
                .0
                .get(b"signatures".as_slice())
                .copied()
                .unwrap_or(b"de"),
        )?;
        Ok(Self {
            fields,
            info,
            signatures,
        })
    }

    pub(super) fn endorsement(&self, publisher: &Identity) -> Result<Signature<'a>> {
        let raw = self
            .signatures
            .0
            .get(publisher.as_ref())
            .context("missing publisher signature")?;
        Signature::parse(self.info, raw)
    }

    pub(super) fn endorsements(
        &self,
    ) -> impl Iterator<Item = (&'a [u8], Result<Signature<'a>>)> + '_ {
        self.signatures
            .0
            .iter()
            .map(|(&publisher, &raw)| (publisher, Signature::parse(self.info, raw)))
    }

    pub(super) fn signed_by(
        self,
        publisher: &Identity,
        signature: Signature<'_>,
    ) -> Result<Vec<u8>> {
        let value = signature.encode();
        let records = self.signatures.with_entry(publisher.as_ref(), &value);
        let signed = self.fields.with_entry(b"signatures", &records);
        // The extra nesting of an extension dictionary also counts toward
        // the metainfo depth bound.
        Bencoded::new(&signed).validate_metainfo()?;
        Ok(signed)
    }
}

pub(super) struct Signature<'a> {
    pub(super) torrent_info: &'a [u8],
    pub(super) certificate: Option<&'a [u8]>,
    pub(super) info: Option<&'a [u8]>,
    pub(super) signature: &'a [u8],
}

impl<'a> Signature<'a> {
    fn parse(torrent_info: &'a [u8], bytes: &'a [u8]) -> Result<Self> {
        let fields = Bencoded::new(bytes);
        let byte_string = |key: &[u8]| {
            fields
                .dictionary_value(key)?
                .map(|v| Bencoded::new(v).byte_string())
                .transpose()
        };
        let certificate = byte_string(b"certificate")?;
        let info = fields.dictionary_value(b"info")?;
        if let Some(extra) = info {
            // The parent envelope already rejected duplicate keys. Use
            // the exact signed bytes even if the extra dictionary is unsorted.
            ensure!(extra.starts_with(b"d"), "invalid signature info");
        }
        let signature = byte_string(b"signature")?.context("missing signature")?;
        Ok(Self {
            torrent_info,
            certificate,
            info,
            signature,
        })
    }

    fn encode(self) -> Vec<u8> {
        let mut out = vec![b'd'];
        if let Some(cert) = self.certificate {
            out.extend_from_slice(b"11:certificate");
            ByteString(cert).append(&mut out);
        }
        if let Some(info) = self.info {
            out.extend_from_slice(b"4:info");
            out.extend_from_slice(info);
        }
        out.extend_from_slice(b"9:signature");
        ByteString(self.signature).append(&mut out);
        out.push(b'e');
        out
    }
}
