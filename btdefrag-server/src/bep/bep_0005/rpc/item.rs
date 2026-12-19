//! BEP 44 leaves v opaque until target and signature verification. The
//! generic Value codec can decode ordinary KRPC and get requests, but
//! reduces integers to i64 and loses ordering within dictionaries.
use super::*;
use crate::bep::bep_0044::Content;

pub(super) struct ItemPacket<'a>(Bencoded<'a>);

impl<'a> ItemPacket<'a> {
    pub(super) fn new(packet: &'a [u8]) -> Self {
        Self(Bencoded::new(packet))
    }

    pub(super) fn message(&self) -> Result<Option<(KrpcMessage, Option<SocketAddr>)>> {
        let tid = || -> Result<_> { Ok(TransactionId(self.string(b"t")?.to_vec())) };
        match self.0.dictionary_value(b"y")? {
            Some(b"1:q") if self.0.dictionary_value(b"q")? == Some(b"3:put") => {
                let transaction_id = tid()?;
                let query = self
                    .put()
                    .with_context(|| MalformedQuery(transaction_id.clone()))?;
                Ok(Some((
                    KrpcMessage::Query {
                        transaction_id,
                        query,
                    },
                    None,
                )))
            }
            Some(b"1:r") => {
                let Some(body) = self.0.dictionary_value(b"r")? else {
                    return Ok(None);
                };
                let r = Self::new(body);
                let has_data = r.0.dictionary_value(b"v")?.is_some();
                if !has_data && r.0.dictionary_value(b"seq")?.is_none() {
                    return Ok(None);
                }
                let mut contacts = HashMap::new();
                for key in [b"nodes".as_slice(), b"nodes6"] {
                    if let Some(value) = r.0.dictionary_value(key)? {
                        contacts.insert(
                            key.to_vec(),
                            Value::Bytes(Bencoded::new(value).byte_string()?.to_vec()),
                        );
                    }
                }
                let response = ResponseKind::Item {
                    id: NodeId::from(<[u8; 20]>::try_from(r.string(b"id")?)?),
                    nodes: Referrals::try_from(&contacts)?,
                    token: r.string(b"token").unwrap_or_default().to_vec(),
                    content: Content::parse(body)?,
                };
                let report = self
                    .string(b"ip")
                    .ok()
                    .and_then(|ip| CompactPeerInfo::decode(ip).ok())
                    .map(|peer| peer.addr);
                Ok(Some((
                    KrpcMessage::Response {
                        transaction_id: tid()?,
                        response,
                    },
                    report,
                )))
            }
            _ => Ok(None),
        }
    }

    fn string(&self, key: &[u8]) -> Result<&'a [u8]> {
        Bencoded::new(
            self.0
                .dictionary_value(key)?
                .context("missing BEP 44 field")?,
        )
        .byte_string()
    }

    fn put(&self) -> Result<QueryKind> {
        let body = self
            .0
            .dictionary_value(b"a")?
            .context("missing put arguments")?;
        let a = Self::new(body);
        Ok(QueryKind::ItemPut {
            id: NodeId::from(<[u8; 20]>::try_from(a.string(b"id")?)?),
            token: a.string(b"token")?.to_vec(),
            content: Content::parse(body)?,
        })
    }
}
