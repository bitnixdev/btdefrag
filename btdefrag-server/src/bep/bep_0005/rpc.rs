// BEP 5 KRPC protocol — bencoded UDP messages for DHT communication.
//
// Message types: query (y=q), response (y=r), error (y=e).
// Each message has a transaction ID (t) for request/response matching.

mod item;
use crate::bep::bep_0003::bencode::Bencoded;
use crate::bep::bep_0005::node_id::NodeId;
use crate::bep::bep_0043::DhtMode;
use crate::bep::bep_0044::Content;
use crate::bep::bep_0051::{NodeSample, PackedSamples};
use crate::bep::{
    bep_0007::CompactPeersV6,
    bep_0023::CompactPeersV4,
    bep_0032::{MAX_PAYLOAD, Referrals, Want},
    bep_0033::{Filters, PeerQuery},
};
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;
use std::collections::HashMap;
use std::net::SocketAddr;

/// KRPC error codes per BEP 5.
pub const ERR_GENERIC: i64 = 201;
pub const ERR_SERVER: i64 = 202;
pub const ERR_PROTOCOL: i64 = 203;
pub const ERR_METHOD_UNKNOWN: i64 = 204;

/// Client version string for KRPC "v" key (BEP 20 registered: BD = btdefrag, 01 = version).
pub const CLIENT_VERSION: &[u8; 4] = b"BD01";

/// Transaction ID for matching requests to responses.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TransactionId(pub Vec<u8>);

/// A decoded query envelope with unusable arguments still deserves a protocol error.
#[derive(Debug)]
pub(super) struct MalformedQuery(TransactionId);

impl std::fmt::Display for MalformedQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid KRPC query arguments")
    }
}

impl MalformedQuery {
    pub fn rejection(&self) -> KrpcMessage {
        KrpcMessage::Error {
            transaction_id: self.0.clone(),
            code: ERR_PROTOCOL,
            message: self.to_string(),
        }
    }
}

/// A 20-byte DHT ID followed by a 6- or 18-byte compact endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactNodeInfo {
    pub id: NodeId,
    pub addr: SocketAddr,
}

impl CompactNodeInfo {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = self.id.as_bytes().to_vec();
        buf.extend(CompactPeerInfo { addr: self.addr }.encode());
        buf
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let (id, endpoint) = buf.split_first_chunk::<20>().context("truncated node ID")?;
        Ok(Self {
            id: NodeId::from(*id),
            addr: CompactPeerInfo::decode(endpoint)?.addr,
        })
    }
}

/// KRPC requires exactly one contact per string, even in a hybrid list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactPeerInfo {
    pub addr: SocketAddr,
}

impl CompactPeerInfo {
    pub fn encode(&self) -> Vec<u8> {
        if self.addr.is_ipv6() {
            CompactPeersV6::encode(&[self.addr])
        } else {
            CompactPeersV4::encode(&[self.addr])
        }
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        let addr = match buf.len() {
            6 => CompactPeersV4(buf).decode(),
            18 => CompactPeersV6(buf).decode(),
            _ => bail!("invalid compact peer length"),
        }
        .pop()
        .context("zero DHT contact port")?;
        ensure!(
            addr.ip().to_canonical() == addr.ip(),
            "mapped IPv4 in IPv6 DHT contact"
        );
        Ok(Self { addr })
    }
}

/// Top-level KRPC message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcMessage {
    Query {
        transaction_id: TransactionId,
        query: QueryKind,
    },
    Response {
        transaction_id: TransactionId,
        response: ResponseKind,
    },
    Error {
        transaction_id: TransactionId,
        code: i64,
        message: String,
    },
}

/// Query message types per BEP 5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryKind {
    SampleInfoHashes {
        id: NodeId,
        target: NodeId,
        want: Want,
    },
    Ping {
        id: NodeId,
    },
    FindNode {
        want: Want,
        id: NodeId,
        target: NodeId,
    },
    GetPeers {
        options: PeerQuery,
        want: Want,
        id: NodeId,
        info_hash: [u8; 20],
    },
    AnnouncePeer {
        seed: bool,
        id: NodeId,
        info_hash: [u8; 20],
        port: u16,
        token: Vec<u8>,
        implied_port: bool,
    },
    ItemGet {
        id: NodeId,
        target: NodeId,
        since: Option<i64>,
    },
    ItemPut {
        id: NodeId,
        token: Vec<u8>,
        content: Content,
    },
    /// Unknown query method — parsed enough to send ERR_METHOD_UNKNOWN back.
    Unknown {
        method: String,
    },
}

/// Response message types per BEP 5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseKind {
    Item {
        id: NodeId,
        token: Vec<u8>,
        nodes: Referrals,
        content: Content,
    },
    SampleInfoHashes(NodeSample),
    Ping {
        id: NodeId,
    },
    FindNode {
        id: NodeId,
        nodes: Referrals,
    },
    GetPeers {
        filters: Option<Box<Filters>>,
        id: NodeId,
        token: Vec<u8>,
        nodes: Referrals,
        values: Vec<CompactPeerInfo>,
    },
    AnnouncePeer {
        id: NodeId,
    },
}

impl QueryKind {
    /// Return the querying node's ID, if available.
    pub fn sender_id(&self) -> Option<&NodeId> {
        match self {
            QueryKind::SampleInfoHashes { id, .. } => Some(id),
            QueryKind::Ping { id } => Some(id),
            QueryKind::FindNode { id, .. } => Some(id),
            QueryKind::GetPeers { id, .. } => Some(id),
            QueryKind::AnnouncePeer { id, .. } => Some(id),
            QueryKind::ItemGet { id, .. } | QueryKind::ItemPut { id, .. } => Some(id),
            QueryKind::Unknown { .. } => None,
        }
    }
}

impl ResponseKind {
    /// Return the responding node's ID.
    pub fn sender_id(&self) -> &NodeId {
        match self {
            ResponseKind::SampleInfoHashes(page) => page.as_ref(),
            ResponseKind::Ping { id } => id,
            ResponseKind::FindNode { id, .. } => id,
            ResponseKind::GetPeers { id, .. } => id,
            ResponseKind::Item { id, .. } => id,
            ResponseKind::AnnouncePeer { id } => id,
        }
    }
}

// -- Encoding --

fn bytes_val(b: &[u8]) -> Value {
    Value::Bytes(b.to_vec())
}

fn int_val(n: i64) -> Value {
    Value::Int(n)
}

impl KrpcMessage {
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.encode_for(None)
    }

    pub(super) fn encode_for(&self, destination: Option<SocketAddr>) -> Result<Vec<u8>> {
        self.encode_with_mode(destination, DhtMode::default())
    }

    pub(super) fn encode_with_mode(
        &self,
        destination: Option<SocketAddr>,
        mode: DhtMode,
    ) -> Result<Vec<u8>> {
        let mut dict = match self {
            KrpcMessage::Query {
                transaction_id,
                query,
            } => {
                let mut d = HashMap::new();
                d.insert(b"t".to_vec(), bytes_val(&transaction_id.0));
                d.insert(b"y".to_vec(), bytes_val(b"q"));
                d.insert(b"v".to_vec(), bytes_val(CLIENT_VERSION));
                let (q_name, args) = encode_query(query);
                mode.declare(&mut d);
                d.insert(b"q".to_vec(), bytes_val(q_name));
                d.insert(b"a".to_vec(), Value::Dict(args));
                d
            }
            KrpcMessage::Response {
                transaction_id,
                response,
            } => {
                let mut d = HashMap::new();
                d.insert(b"t".to_vec(), bytes_val(&transaction_id.0));
                d.insert(b"y".to_vec(), bytes_val(b"r"));
                d.insert(b"v".to_vec(), bytes_val(CLIENT_VERSION));
                d.insert(b"r".to_vec(), Value::Dict(encode_response(response)));
                d
            }
            KrpcMessage::Error {
                transaction_id,
                code,
                message,
            } => {
                let mut d = HashMap::new();
                d.insert(b"t".to_vec(), bytes_val(&transaction_id.0));
                d.insert(b"y".to_vec(), bytes_val(b"e"));
                d.insert(b"v".to_vec(), bytes_val(CLIENT_VERSION));
                d.insert(
                    b"e".to_vec(),
                    Value::List(vec![int_val(*code), bytes_val(message.as_bytes())]),
                );
                d
            }
        };
        // BEP 42 reports the requester at the top level on normal and
        // error replies. Include its bytes in BEP 32's packet budget.
        if !matches!(self, Self::Query { .. })
            && let Some(addr) = destination
        {
            dict.insert(
                b"ip".to_vec(),
                Value::Bytes(CompactPeerInfo { addr }.encode()),
            );
        }
        match self {
            Self::Query {
                query: QueryKind::ItemPut { content, .. },
                ..
            } => content.encode(dict, b"a"),
            Self::Response {
                response: ResponseKind::Item { content, .. },
                ..
            } => content.encode(dict, b"r"),
            _ => Self::pack(dict),
        }
    }

    /// Trim whole peers or infohashes first. A dual-stack BEP 33 response may also
    /// need fewer referrals in order to keep both complete filters.
    fn pack(dict: HashMap<Vec<u8>, Value>) -> Result<Vec<u8>> {
        let mut packet = Value::Dict(dict);
        let bytes = serde_bencode::to_bytes(&packet)?;
        if bytes.len() <= MAX_PAYLOAD {
            return Ok(bytes);
        }
        let Value::Dict(envelope) = &mut packet else {
            unreachable!()
        };
        let mut size = bytes.len();
        if let Some(Value::Dict(body)) = envelope.get_mut(b"r".as_slice())
            && let Some(Value::Bytes(samples)) = body.get_mut(b"samples".as_slice())
        {
            PackedSamples::from(samples).fit(bytes.len())?;
            return Ok(serde_bencode::to_bytes(&packet)?);
        }
        if let Some(Value::Dict(body)) = envelope.get_mut(b"r".as_slice())
            && let Some(Value::List(values)) = body.get_mut(b"values".as_slice())
        {
            while size > MAX_PAYLOAD && values.len() > 1 {
                let removed = values.pop().expect("nonempty compact values");
                size -= serde_bencode::to_bytes(&removed)?.len();
            }
            if size <= MAX_PAYLOAD {
                return Ok(serde_bencode::to_bytes(&packet)?);
            }
        }
        if let Some(Value::Dict(body)) = envelope.get_mut(b"r".as_slice())
            && body.contains_key(b"BFsd".as_slice())
        {
            // Keep at least one referral per nonempty requested family.
            for (key, width) in [(b"nodes6".as_slice(), 38), (b"nodes".as_slice(), 26)] {
                if let Some(Value::Bytes(nodes)) = body.get_mut(key) {
                    while size > MAX_PAYLOAD && nodes.len() > width {
                        nodes.truncate(nodes.len() - width);
                        size -= width;
                    }
                }
            }
            if size <= MAX_PAYLOAD {
                return Ok(serde_bencode::to_bytes(&packet)?);
            }
        }
        bail!("KRPC datagram exceeds BEP 32 limit")
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        Self::received(buf).map(|(message, _)| message)
    }

    pub(super) fn received(buf: &[u8]) -> Result<(Self, Option<SocketAddr>)> {
        Self::incoming(buf).map(|(message, report, _)| (message, report))
    }

    pub(super) fn incoming(buf: &[u8]) -> Result<(Self, Option<SocketAddr>, DhtMode)> {
        Bencoded::new(buf).validate()?;
        if let Some((message, report)) = item::ItemPacket::new(buf).message()? {
            let read_only = matches!(&message, KrpcMessage::Query { .. })
                && Bencoded::new(buf).dictionary_value(b"ro")? == Some(b"i1e");
            return Ok((message, report, DhtMode::from(read_only)));
        }
        let value: Value = serde_bencode::from_bytes(buf).context("failed to decode bencode")?;
        let dict = match value {
            Value::Dict(d) => d,
            _ => bail!("KRPC message must be a dictionary"),
        };

        let tid = get_bytes(&dict, b"t").context("missing transaction id")?;
        let transaction_id = TransactionId(tid);

        let y = get_bytes(&dict, b"y").context("missing message type")?;

        let report = match dict.get(b"ip".as_slice()) {
            Some(Value::Bytes(bytes)) if y != b"q" => {
                CompactPeerInfo::decode(bytes).ok().map(|peer| peer.addr)
            }
            _ => None,
        };
        let message = match y.as_slice() {
            b"q" => {
                let query = get_bytes(&dict, b"q")
                    .and_then(|q| decode_query(&q, &get_dict(&dict, b"a")?))
                    .with_context(|| MalformedQuery(transaction_id.clone()))?;
                KrpcMessage::Query {
                    transaction_id,
                    query,
                }
            }
            b"r" => {
                let r = get_dict(&dict, b"r").context("missing response body")?;
                let response = decode_response(&r)?;
                KrpcMessage::Response {
                    transaction_id,
                    response,
                }
            }
            b"e" => {
                let e = get_list(&dict, b"e").context("missing error list")?;
                if e.len() < 2 {
                    bail!("error list too short");
                }
                let code = match &e[0] {
                    Value::Int(n) => *n,
                    _ => bail!("error code must be int"),
                };
                let message = match &e[1] {
                    Value::Bytes(b) => String::from_utf8_lossy(b).to_string(),
                    _ => bail!("error message must be string"),
                };
                KrpcMessage::Error {
                    transaction_id,
                    code,
                    message,
                }
            }
            _ => bail!("unknown message type: {:?}", y),
        };
        let sender = if y == b"q" {
            DhtMode::from(dict.get(b"ro".as_slice()))
        } else {
            DhtMode::default()
        };
        Ok((message, report, sender))
    }
}

// -- Query encoding/decoding --

fn encode_query(query: &QueryKind) -> (&[u8], HashMap<Vec<u8>, Value>) {
    let mut args = HashMap::new();
    let name = match query {
        QueryKind::SampleInfoHashes { id, target, want } => {
            want.insert(&mut args);
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"target".to_vec(), bytes_val(target.as_bytes()));
            b"sample_infohashes".as_slice()
        }
        QueryKind::Ping { id } => {
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            b"ping".as_slice()
        }
        QueryKind::FindNode { id, target, want } => {
            want.insert(&mut args);
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"target".to_vec(), bytes_val(target.as_bytes()));
            b"find_node"
        }
        QueryKind::GetPeers {
            id,
            info_hash,
            options,
            want,
        } => {
            options.insert(&mut args);
            want.insert(&mut args);
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"info_hash".to_vec(), bytes_val(info_hash));
            b"get_peers"
        }
        QueryKind::AnnouncePeer {
            id,
            info_hash,
            port,
            token,
            implied_port,
            seed,
        } => {
            if *seed {
                args.insert(b"seed".to_vec(), int_val(1));
            }
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"info_hash".to_vec(), bytes_val(info_hash));
            args.insert(b"port".to_vec(), int_val(*port as i64));
            args.insert(b"token".to_vec(), bytes_val(token));
            if *implied_port {
                args.insert(b"implied_port".to_vec(), int_val(1));
            }
            b"announce_peer"
        }
        QueryKind::ItemGet { id, target, since } => {
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"target".to_vec(), bytes_val(target.as_bytes()));
            if let Some(seq) = since {
                args.insert(b"seq".to_vec(), int_val(*seq));
            }
            b"get"
        }
        QueryKind::ItemPut { id, token, content } => {
            args = content.metadata();
            args.insert(b"id".to_vec(), bytes_val(id.as_bytes()));
            args.insert(b"token".to_vec(), bytes_val(token));
            b"put"
        }
        QueryKind::Unknown { method } => method.as_bytes(),
    };
    (name, args)
}

fn decode_query(method: &[u8], args: &HashMap<Vec<u8>, Value>) -> Result<QueryKind> {
    match method {
        b"sample_infohashes" => Ok(QueryKind::SampleInfoHashes {
            id: get_node_id(args, b"id")?,
            target: get_node_id(args, b"target")?,
            want: Want::try_from(args.get(b"want".as_slice()))?,
        }),
        b"ping" => {
            let id = get_node_id(args, b"id")?;
            Ok(QueryKind::Ping { id })
        }
        b"find_node" => {
            let id = get_node_id(args, b"id")?;
            let target = get_node_id(args, b"target")?;
            Ok(QueryKind::FindNode {
                id,
                target,
                want: Want::try_from(args.get(b"want".as_slice()))?,
            })
        }
        b"get_peers" => {
            let id = get_node_id(args, b"id")?;
            let info_hash = get_hash(args, b"info_hash")?;
            Ok(QueryKind::GetPeers {
                options: PeerQuery::from(args),
                id,
                info_hash,
                want: Want::try_from(args.get(b"want".as_slice()))?,
            })
        }
        b"announce_peer" => {
            let id = get_node_id(args, b"id")?;
            let info_hash = get_hash(args, b"info_hash")?;
            let token = get_bytes(args, b"token").context("missing token")?;
            let implied_port = match args.get(&b"implied_port"[..]) {
                None | Some(Value::Int(0)) => false,
                Some(Value::Int(1)) => true,
                _ => bail!("implied_port must be 0 or 1"),
            };
            let raw_port = get_int(args, b"port")?;
            let port = match u16::try_from(raw_port) {
                Ok(port @ 1..=u16::MAX) => port,
                _ if implied_port => 0, // The UDP source port overrides the port field.
                _ => bail!("invalid announce_peer port"),
            };
            Ok(QueryKind::AnnouncePeer {
                seed: matches!(args.get(b"seed".as_slice()), Some(Value::Int(1))),
                id,
                info_hash,
                port,
                token,
                implied_port,
            })
        }
        b"get" => {
            let since = match args.get(b"seq".as_slice()) {
                None => None,
                Some(Value::Int(n)) if *n >= 0 => Some(*n),
                _ => bail!("invalid get sequence"),
            };
            Ok(QueryKind::ItemGet {
                id: get_node_id(args, b"id")?,
                target: get_node_id(args, b"target")?,
                since,
            })
        }
        _ => Ok(QueryKind::Unknown {
            method: String::from_utf8_lossy(method).to_string(),
        }),
    }
}

// -- Response encoding/decoding --

fn encode_response(response: &ResponseKind) -> HashMap<Vec<u8>, Value> {
    let mut body = HashMap::new();
    body.insert(b"id".to_vec(), bytes_val(response.sender_id().as_bytes()));
    match response {
        ResponseKind::SampleInfoHashes(page) => page.insert(&mut body),
        ResponseKind::Ping { .. } | ResponseKind::AnnouncePeer { .. } => {}
        ResponseKind::Item {
            nodes,
            content,
            token,
            ..
        } => {
            body.extend(content.metadata());
            body.insert(b"token".to_vec(), bytes_val(token));
            nodes.insert(&mut body);
        }
        ResponseKind::FindNode { nodes, .. } => nodes.insert(&mut body),
        ResponseKind::GetPeers {
            token,
            nodes,
            values,
            filters,
            ..
        } => {
            if let Some(pair) = filters {
                pair.insert(&mut body);
            }
            if !token.is_empty() {
                body.insert(b"token".to_vec(), bytes_val(token));
            }
            nodes.insert(&mut body);
            if !values.is_empty() {
                body.insert(
                    b"values".to_vec(),
                    Value::List(
                        values
                            .iter()
                            .map(|peer| Value::Bytes(peer.encode()))
                            .collect(),
                    ),
                );
            }
        }
    }
    body
}

fn decode_response(r: &HashMap<Vec<u8>, Value>) -> Result<ResponseKind> {
    let id = get_node_id(r, b"id")?;
    let nodes = Referrals::try_from(r)?;
    if r.contains_key(b"samples".as_slice()) {
        return Ok(ResponseKind::SampleInfoHashes(NodeSample::decode(
            id, nodes, r,
        )?));
    }
    let filters = Filters::parse(r)?;
    if filters.is_some()
        || r.contains_key(b"token".as_slice())
        || r.contains_key(b"values".as_slice())
    {
        let token = if r.contains_key(b"token".as_slice()) {
            get_bytes(r, b"token")?
        } else {
            Vec::new()
        };
        let values = match r.get(b"values".as_slice()) {
            None => Vec::new(),
            Some(Value::List(peers)) => peers
                .iter()
                .map(|peer| match peer {
                    Value::Bytes(bytes) => CompactPeerInfo::decode(bytes),
                    _ => bail!("values entry must be bytes"),
                })
                .collect::<Result<_>>()?,
            _ => bail!("values must be a list"),
        };
        ensure!(
            filters.is_some() || nodes.present() || r.contains_key(b"values".as_slice()),
            "get_peers without contacts"
        );
        return Ok(ResponseKind::GetPeers {
            filters,
            id,
            token,
            nodes,
            values,
        });
    }
    if nodes.present() {
        return Ok(ResponseKind::FindNode { id, nodes });
    }
    // A bare id acknowledges ping or announce_peer.
    Ok(ResponseKind::Ping { id })
}

// -- Helper functions for extracting values from bencode dicts --

fn get_bytes(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<Vec<u8>> {
    match dict.get(key) {
        Some(Value::Bytes(b)) => Ok(b.clone()),
        _ => bail!(
            "missing or invalid bytes key: {}",
            String::from_utf8_lossy(key)
        ),
    }
}

fn get_dict(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<HashMap<Vec<u8>, Value>> {
    match dict.get(key) {
        Some(Value::Dict(d)) => Ok(d.clone()),
        _ => bail!(
            "missing or invalid dict key: {}",
            String::from_utf8_lossy(key)
        ),
    }
}

fn get_list(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<Vec<Value>> {
    match dict.get(key) {
        Some(Value::List(l)) => Ok(l.clone()),
        _ => bail!(
            "missing or invalid list key: {}",
            String::from_utf8_lossy(key)
        ),
    }
}

fn get_int(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<i64> {
    match dict.get(key) {
        Some(Value::Int(n)) => Ok(*n),
        _ => bail!(
            "missing or invalid int key: {}",
            String::from_utf8_lossy(key)
        ),
    }
}

fn get_node_id(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<NodeId> {
    let bytes = get_bytes(dict, key)?;
    if bytes.len() != 20 {
        bail!("node id must be 20 bytes, got {}", bytes.len());
    }
    let mut id = [0u8; 20];
    id.copy_from_slice(&bytes);
    Ok(NodeId::from(id))
}

fn get_hash(dict: &HashMap<Vec<u8>, Value>, key: &[u8]) -> Result<[u8; 20]> {
    let bytes = get_bytes(dict, key)?;
    if bytes.len() != 20 {
        bail!("hash must be 20 bytes, got {}", bytes.len());
    }
    let mut h = [0u8; 20];
    h.copy_from_slice(&bytes);
    Ok(h)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    // -- CompactNodeInfo --

    #[test]
    fn compact_contacts_require_exact_wire_width() {
        for size in 0..=38 {
            let bytes = vec![0x77; size];
            assert_eq!(
                CompactPeerInfo::decode(&bytes).is_ok(),
                matches!(size, 6 | 18)
            );
            assert_eq!(
                CompactNodeInfo::decode(&bytes).is_ok(),
                matches!(size, 26 | 38)
            );
        }
    }

    #[test]
    fn invalid_announce_ports_do_not_wrap_into_valid_ports() {
        let mut args = encode_query(&QueryKind::AnnouncePeer {
            seed: false,
            id: NodeId::from([0x55; 20]),
            info_hash: [0xaa; 20],
            port: 6881,
            token: vec![0xff, 0x00],
            implied_port: false,
        })
        .1;
        for port in [i64::MIN, -1, 0, 65536, i64::MAX] {
            args.insert(b"port".to_vec(), Value::Int(port));
            assert!(
                decode_query(b"announce_peer", &args).is_err(),
                "port {port}"
            );
        }
        args.insert(b"implied_port".to_vec(), Value::Int(1));
        args.insert(b"port".to_vec(), Value::Int(0));
        assert!(decode_query(b"announce_peer", &args).is_ok());
    }

    #[test]
    fn compact_node_info_roundtrip() {
        let info = CompactNodeInfo {
            id: NodeId::from([0xAA; 20]),
            addr: SocketAddr::new(Ipv4Addr::new(192, 168, 1, 100).into(), 6881),
        };
        let encoded = info.encode();
        assert_eq!(encoded.len(), 26);
        let decoded = CompactNodeInfo::decode(&encoded).unwrap();
        assert_eq!(decoded, info);
    }

    #[test]
    fn compact_node_info_decode_many() {
        let nodes = vec![
            CompactNodeInfo {
                id: NodeId::from([0x01; 20]),
                addr: SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), 1234),
            },
            CompactNodeInfo {
                id: NodeId::from([0x02; 20]),
                addr: SocketAddr::new(Ipv4Addr::new(10, 0, 0, 2).into(), 5678),
            },
        ];
        let buf: Vec<_> = nodes.iter().flat_map(CompactNodeInfo::encode).collect();
        assert_eq!(buf.len(), 52);
        let decoded: Vec<_> = buf
            .chunks_exact(26)
            .map(|b| CompactNodeInfo::decode(b).unwrap())
            .collect();
        assert_eq!(decoded, nodes);
    }

    #[test]
    fn compact_node_info_decode_too_short() {
        assert!(CompactNodeInfo::decode(&[0; 25]).is_err());
    }

    #[test]
    fn compact_node_info_decode_many_bad_length() {
        assert!(
            Referrals::try_from(&HashMap::from([(
                b"nodes".to_vec(),
                Value::Bytes(vec![0; 27])
            )]))
            .is_err()
        );
    }

    // -- CompactPeerInfo --

    #[test]
    fn compact_peer_info_roundtrip() {
        let info = CompactPeerInfo {
            addr: SocketAddr::new(Ipv4Addr::new(1, 2, 3, 4).into(), 8080),
        };
        let encoded = info.encode();
        assert_eq!(encoded.len(), 6);
        let decoded = CompactPeerInfo::decode(&encoded).unwrap();
        assert_eq!(decoded, info);
    }

    #[test]
    fn compact_peer_info_decode_too_short() {
        assert!(CompactPeerInfo::decode(&[0; 5]).is_err());
    }

    // -- Ping query/response --

    #[test]
    fn ping_query_roundtrip() {
        let id = NodeId::from([0xAB; 20]);
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"aa".to_vec()),
            query: QueryKind::Ping { id },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn ping_response_roundtrip() {
        let id = NodeId::from([0xCD; 20]);
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"aa".to_vec()),
            response: ResponseKind::Ping { id },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    // -- find_node --

    #[test]
    fn find_node_query_roundtrip() {
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"bb".to_vec()),
            query: QueryKind::FindNode {
                want: Want::default(),
                id: NodeId::from([0x01; 20]),
                target: NodeId::from([0x02; 20]),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn find_node_response_roundtrip() {
        let nodes = vec![
            CompactNodeInfo {
                id: NodeId::from([0x10; 20]),
                addr: SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), 6881),
            },
            CompactNodeInfo {
                id: NodeId::from([0x20; 20]),
                addr: SocketAddr::new(Ipv4Addr::new(10, 0, 0, 2).into(), 6882),
            },
        ];
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"cc".to_vec()),
            response: ResponseKind::FindNode {
                id: NodeId::from([0x01; 20]),
                nodes: Referrals::v4(nodes),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    // -- get_peers --

    #[test]
    fn get_peers_query_roundtrip() {
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"dd".to_vec()),
            query: QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id: NodeId::from([0x01; 20]),
                info_hash: [0xFF; 20],
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn get_peers_response_with_values_roundtrip() {
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"ee".to_vec()),
            response: ResponseKind::GetPeers {
                filters: None,
                nodes: Referrals::default(),
                id: NodeId::from([0x01; 20]),
                token: b"tok".to_vec(),
                values: vec![
                    CompactPeerInfo {
                        addr: SocketAddr::new(Ipv4Addr::new(1, 2, 3, 4).into(), 6881),
                    },
                    CompactPeerInfo {
                        addr: SocketAddr::new(Ipv4Addr::new(5, 6, 7, 8).into(), 6882),
                    },
                ],
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn get_peers_response_with_nodes_roundtrip() {
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"ff".to_vec()),
            response: ResponseKind::GetPeers {
                filters: None,
                values: vec![],
                id: NodeId::from([0x01; 20]),
                token: b"tok2".to_vec(),
                nodes: Referrals::v4(vec![CompactNodeInfo {
                    id: NodeId::from([0x30; 20]),
                    addr: SocketAddr::new(Ipv4Addr::new(192, 168, 0, 1).into(), 9999),
                }]),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    // -- announce_peer --

    #[test]
    fn announce_peer_query_roundtrip() {
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"gg".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: NodeId::from([0x01; 20]),
                info_hash: [0xAA; 20],
                port: 6881,
                token: b"mytoken".to_vec(),
                implied_port: false,
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn announce_peer_with_implied_port() {
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"hh".to_vec()),
            query: QueryKind::AnnouncePeer {
                seed: false,
                id: NodeId::from([0x01; 20]),
                info_hash: [0xBB; 20],
                port: 0,
                token: b"tok".to_vec(),
                implied_port: true,
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn announce_peer_response_roundtrip() {
        // announce_peer response is just a ping-style response with id
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"ii".to_vec()),
            response: ResponseKind::AnnouncePeer {
                id: NodeId::from([0x01; 20]),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        // Decoded as Ping since they're indistinguishable on the wire
        match decoded {
            KrpcMessage::Response {
                response: ResponseKind::Ping { id },
                ..
            } => {
                assert_eq!(id, NodeId::from([0x01; 20]));
            }
            _ => panic!("expected ping-like response"),
        }
    }

    // -- Error messages --

    #[test]
    fn error_message_roundtrip() {
        let msg = KrpcMessage::Error {
            transaction_id: TransactionId(b"jj".to_vec()),
            code: ERR_GENERIC,
            message: "A Generic Error".to_string(),
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn error_method_unknown() {
        let msg = KrpcMessage::Error {
            transaction_id: TransactionId(b"kk".to_vec()),
            code: ERR_METHOD_UNKNOWN,
            message: "Method Unknown".to_string(),
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    // -- BEP 5 spec test vectors --

    #[test]
    fn spec_ping_query() {
        // From BEP 5: ping Query = {"t":"aa", "y":"q", "q":"ping", "a":{"id":"abcdefghij0123456789"}}
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"aa".to_vec()),
            query: QueryKind::Ping {
                id: NodeId::from(*b"abcdefghij0123456789"),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn spec_ping_response() {
        // From BEP 5: ping Response = {"t":"aa", "y":"r", "r": {"id":"mnopqrstuvwxyz123456"}}
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"aa".to_vec()),
            response: ResponseKind::Ping {
                id: NodeId::from(*b"mnopqrstuvwxyz123456"),
            },
        };
        let encoded = msg.encode().unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);
    }

    // -- Edge cases --

    #[test]
    fn decode_missing_type_key() {
        let mut d = HashMap::new();
        d.insert(b"t".to_vec(), bytes_val(b"aa"));
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        assert!(KrpcMessage::decode(&encoded).is_err());
    }

    #[test]
    fn decode_missing_transaction_id() {
        let mut d = HashMap::new();
        d.insert(b"y".to_vec(), bytes_val(b"q"));
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        assert!(KrpcMessage::decode(&encoded).is_err());
    }

    #[test]
    fn decode_unknown_query_method() {
        let mut args = HashMap::new();
        args.insert(b"id".to_vec(), bytes_val(&[0; 20]));
        let mut d = HashMap::new();
        d.insert(b"t".to_vec(), bytes_val(b"aa"));
        d.insert(b"y".to_vec(), bytes_val(b"q"));
        d.insert(b"q".to_vec(), bytes_val(b"unknown_method"));
        d.insert(b"a".to_vec(), Value::Dict(args));
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        match decoded {
            KrpcMessage::Query {
                query: QueryKind::Unknown { method },
                ..
            } => {
                assert_eq!(method, "unknown_method");
            }
            other => panic!("expected Unknown query, got {:?}", other),
        }
    }

    #[test]
    fn decode_unknown_message_type() {
        let mut d = HashMap::new();
        d.insert(b"t".to_vec(), bytes_val(b"aa"));
        d.insert(b"y".to_vec(), bytes_val(b"z"));
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        assert!(KrpcMessage::decode(&encoded).is_err());
    }

    #[test]
    fn decode_wrong_node_id_length() {
        let mut args = HashMap::new();
        args.insert(b"id".to_vec(), bytes_val(&[0; 19])); // too short
        let mut d = HashMap::new();
        d.insert(b"t".to_vec(), bytes_val(b"aa"));
        d.insert(b"y".to_vec(), bytes_val(b"q"));
        d.insert(b"q".to_vec(), bytes_val(b"ping"));
        d.insert(b"a".to_vec(), Value::Dict(args));
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        assert!(KrpcMessage::decode(&encoded).is_err());
    }

    #[test]
    fn sender_id_queries() {
        let id = NodeId::from([0x42; 20]);
        assert_eq!(QueryKind::Ping { id }.sender_id(), Some(&id));
        assert_eq!(
            QueryKind::FindNode {
                want: Want::default(),
                id,
                target: NodeId::from([0; 20])
            }
            .sender_id(),
            Some(&id)
        );
        assert_eq!(
            QueryKind::GetPeers {
                options: Default::default(),
                want: Want::default(),
                id,
                info_hash: [0; 20]
            }
            .sender_id(),
            Some(&id)
        );
        assert_eq!(
            QueryKind::Unknown {
                method: "test".into()
            }
            .sender_id(),
            None
        );
    }

    #[test]
    fn sender_id_responses() {
        let id = NodeId::from([0x42; 20]);
        assert_eq!(*ResponseKind::Ping { id }.sender_id(), id);
        assert_eq!(
            *ResponseKind::FindNode {
                id,
                nodes: Referrals::v4(vec![])
            }
            .sender_id(),
            id
        );
    }

    // -- Client version string tests --

    #[test]
    fn encoded_query_includes_version() {
        let msg = KrpcMessage::Query {
            transaction_id: TransactionId(b"vv".to_vec()),
            query: QueryKind::Ping {
                id: NodeId::from([0x01; 20]),
            },
        };
        let data = msg.encode().unwrap();
        // Decode as raw bencode and check for "v" key
        let value: Value = serde_bencode::from_bytes(&data).unwrap();
        match value {
            Value::Dict(d) => {
                let v = d.get(b"v".as_slice()).expect("missing 'v' key");
                assert_eq!(v, &Value::Bytes(b"BD01".to_vec()));
            }
            _ => panic!("expected dict"),
        }
    }

    #[test]
    fn encoded_response_includes_version() {
        let msg = KrpcMessage::Response {
            transaction_id: TransactionId(b"vv".to_vec()),
            response: ResponseKind::Ping {
                id: NodeId::from([0x01; 20]),
            },
        };
        let data = msg.encode().unwrap();
        let value: Value = serde_bencode::from_bytes(&data).unwrap();
        match value {
            Value::Dict(d) => {
                let v = d.get(b"v".as_slice()).expect("missing 'v' key");
                assert_eq!(v, &Value::Bytes(b"BD01".to_vec()));
            }
            _ => panic!("expected dict"),
        }
    }

    #[test]
    fn decode_tolerates_version_key() {
        // Build a message with an extra "v" key from a foreign client
        let mut args = HashMap::new();
        args.insert(b"id".to_vec(), bytes_val(&[0x01; 20]));
        let mut d = HashMap::new();
        d.insert(b"t".to_vec(), bytes_val(b"aa"));
        d.insert(b"y".to_vec(), bytes_val(b"q"));
        d.insert(b"q".to_vec(), bytes_val(b"ping"));
        d.insert(b"a".to_vec(), Value::Dict(args));
        d.insert(b"v".to_vec(), bytes_val(b"UT35")); // µTorrent version
        let encoded = serde_bencode::to_bytes(&Value::Dict(d)).unwrap();
        let decoded = KrpcMessage::decode(&encoded).unwrap();
        match decoded {
            KrpcMessage::Query {
                query: QueryKind::Ping { id },
                ..
            } => {
                assert_eq!(id, NodeId::from([0x01; 20]));
            }
            other => panic!("expected ping query, got {:?}", other),
        }
    }
}
