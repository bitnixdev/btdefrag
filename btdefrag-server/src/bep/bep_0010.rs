//! BEP 10. Local IDs dispatch incoming messages. Each peer chooses a
//! separate set for our replies, and can change that set at any time.
use crate::bep::bep_0003::{bencode::Bencoded, messages::PeerMessage};
use crate::bep::bep_0009::UtMetadataMessage;
use crate::bep::bep_0011::PexMessage;
use crate::bep::bep_0024::{ExternalIpConsensus, PackedIp};
use crate::bep::bep_0055::Holepunch;
use serde_bencode::value::Value;
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

pub trait ExtensionMessage {
    const NAME: &'static str;
    fn encode(&self) -> Vec<u8>;
}

pub const UT_METADATA_ID: u8 = 1;
pub const UT_PEX_ID: u8 = 2;
pub const LT_DONTHAVE_ID: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalExtensionMap(Vec<(u8, &'static str)>);

impl Default for LocalExtensionMap {
    fn default() -> Self {
        Self(Vec::new())
            .with::<UtMetadataMessage>(UT_METADATA_ID)
            .and_then(|map| map.with::<PexMessage>(UT_PEX_ID))
            .and_then(|map| map.with::<crate::bep::bep_0054::DontHave>(LT_DONTHAVE_ID))
            .expect("built-in extension IDs must be nonzero and distinct")
    }
}

impl LocalExtensionMap {
    pub fn tracker_only(mut self) -> Self {
        self.0
            .retain(|&(_, name)| !matches!(name, PexMessage::NAME | Holepunch::NAME));
        self
    }

    pub fn with<M: ExtensionMessage>(mut self, id: u8) -> Result<Self, DecodeError> {
        if id == 0
            || M::NAME.len() <= 2
            || self.0.iter().any(|&(i, name)| i == id || name == M::NAME)
        {
            return Err(DecodeError::InvalidAssignment);
        }
        self.0.push((id, M::NAME));
        Ok(self)
    }

    fn offers<M: ExtensionMessage>(&self) -> bool {
        self.0.iter().any(|&(_, name)| name == M::NAME)
    }

    fn understood_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        // Public PEX may report holepunch capability even without local support.
        let report_holepunch = self.offers::<PexMessage>() && !self.offers::<Holepunch>();
        self.0
            .iter()
            .map(|&(_, name)| name)
            .chain(report_holepunch.then_some(Holepunch::NAME))
    }

    fn name_for(&self, id: u8) -> Option<&'static str> {
        self.0
            .iter()
            .find_map(|&(i, name)| (i == id).then_some(name))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    InvalidDictionary,
    InvalidAssignment,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidDictionary => "invalid extension handshake dictionary",
            Self::InvalidAssignment => "invalid or conflicting extension ID",
        })
    }
}

impl std::error::Error for DecodeError {}

/// Only interpret keys the client understands. Unknown keys, binary
/// extension names and arbitrarily large unknown integers need no allocation.
#[derive(Clone, Copy)]
struct Fields<'a>(Bencoded<'a>);

impl<'a> Fields<'a> {
    fn value(self, key: &[u8]) -> Result<Option<&'a [u8]>, DecodeError> {
        self.0
            .dictionary_value(key)
            .map_err(|_| DecodeError::InvalidDictionary)
    }

    fn integer<T: TryFrom<i64>>(self, key: &[u8]) -> Result<Option<T>, DecodeError> {
        Ok(self
            .value(key)?
            .and_then(|value| Bencoded::new(value).integer().ok())
            .and_then(|n| n.try_into().ok()))
    }

    fn flag(self, key: &[u8]) -> Result<Option<bool>, DecodeError> {
        Ok(match self.integer::<u8>(key)? {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => None,
        })
    }

    fn bytes(self, key: &[u8]) -> Result<Option<&'a [u8]>, DecodeError> {
        Ok(self
            .value(key)?
            .and_then(|v| Bencoded::new(v).byte_string().ok()))
    }

    fn address<const N: usize>(self, key: &[u8]) -> Result<Option<[u8; N]>, DecodeError> {
        Ok(self.bytes(key)?.and_then(|bytes| bytes.try_into().ok()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtensionHandshake {
    extensions: HashMap<&'static str, u8>,
    listen_port: Option<u16>,
    client_version: Option<String>,
    your_ip: Option<IpAddr>,
    ipv6: Option<[u8; 16]>,
    ipv4: Option<[u8; 4]>,
    max_requests: Option<u32>,
    metadata_size: Option<u64>,
    upload_only: Option<bool>,
    encryption: Option<bool>,
}

impl From<crate::bep::bep_0021::SeedStatus> for PeerMessage {
    fn from(status: crate::bep::bep_0021::SeedStatus) -> Self {
        // A missing key in an incremental BEP 10 handshake retains the old
        // value. Explicitly send zero when a partial seed becomes complete.
        let update = ExtensionHandshake {
            upload_only: Some(status.upload_only()),
            ..ExtensionHandshake::default()
        };
        Self::Extended {
            ext_id: 0,
            payload: update.encode(),
        }
    }
}

impl ExtensionHandshake {
    pub fn ours(
        listen_port: Option<u16>,
        local: &LocalExtensionMap,
        metadata_size: Option<u64>,
        upload_only: bool,
    ) -> Self {
        Self {
            extensions: local.0.iter().map(|&(id, name)| (name, id)).collect(),
            listen_port: listen_port.filter(|&port| port != 0),
            client_version: Some(concat!("btdefrag ", env!("CARGO_PKG_VERSION")).into()),
            metadata_size,
            upload_only: upload_only.then_some(true),
            ..Self::default()
        }
    }

    fn observing(self, address: IpAddr) -> Self {
        Self {
            your_ip: Some(address.to_canonical()),
            ..self
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let m = self
            .extensions
            .iter()
            .map(|(name, &id)| (name.as_bytes().to_vec(), Value::Int(i64::from(id))))
            .collect();
        let mut dict = HashMap::from([(b"m".to_vec(), Value::Dict(m))]);
        for (key, value) in [
            ("p", self.listen_port.map(i64::from)),
            ("reqq", self.max_requests.map(i64::from)),
            (
                "metadata_size",
                self.metadata_size.and_then(|n| i64::try_from(n).ok()),
            ),
            ("upload_only", self.upload_only.map(i64::from)),
            ("e", self.encryption.map(i64::from)),
        ] {
            if let Some(value) = value {
                dict.insert(key.as_bytes().to_vec(), Value::Int(value));
            }
        }
        for (key, bytes) in [
            (
                "v",
                self.client_version.as_ref().map(|v| v.as_bytes().to_vec()),
            ),
            (
                "yourip",
                self.your_ip.map(|addr| match addr {
                    IpAddr::V4(ip) => ip.octets().to_vec(),
                    IpAddr::V6(ip) => ip.octets().to_vec(),
                }),
            ),
            ("ipv4", self.ipv4.map(|addr| addr.to_vec())),
            ("ipv6", self.ipv6.map(|addr| addr.to_vec())),
        ] {
            if let Some(value) = bytes {
                dict.insert(key.as_bytes().to_vec(), Value::Bytes(value));
            }
        }
        serde_bencode::to_bytes(&Value::Dict(dict))
            .expect("handshake contains only bencoded values")
    }

    /// Validate the final assignment, never an intermediate dictionary order.
    /// Two extensions may swap IDs in the same handshake.
    fn updated(&self, local: &LocalExtensionMap, payload: &[u8]) -> Result<Self, DecodeError> {
        let fields = Fields(Bencoded::new(payload));
        let mut extensions = self.extensions.clone();
        if let Some(mapping) = fields.value(b"m")? {
            let changes = Fields(Bencoded::new(mapping));
            for name in local.understood_names() {
                let Some(raw) = changes.value(name.as_bytes())? else {
                    continue;
                };
                let id = Bencoded::new(raw)
                    .integer()
                    .ok()
                    .and_then(|n| u8::try_from(n).ok())
                    .ok_or(DecodeError::InvalidAssignment)?;
                if id == 0 {
                    extensions.remove(name);
                } else {
                    extensions.insert(name, id);
                }
            }
            let mut taken = [false; 256];
            for &id in extensions.values() {
                if std::mem::replace(&mut taken[usize::from(id)], true) {
                    return Err(DecodeError::InvalidAssignment);
                }
            }
        }
        let your_ip = fields
            .bytes(b"yourip")?
            .and_then(|bytes| PackedIp(bytes).decode());
        Ok(Self {
            extensions,
            listen_port: fields
                .integer(b"p")?
                .filter(|&p| p != 0)
                .or(self.listen_port),
            client_version: fields
                .bytes(b"v")?
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .map(str::to_owned)
                .or_else(|| self.client_version.clone()),
            // A vote is evidence from this message. Unrelated incremental
            // updates cannot renew an earlier address observation.
            your_ip,
            ipv6: fields.address(b"ipv6")?.or(self.ipv6),
            ipv4: fields.address(b"ipv4")?.or(self.ipv4),
            max_requests: fields.integer(b"reqq")?.or(self.max_requests),
            metadata_size: fields.integer(b"metadata_size")?.or(self.metadata_size),
            upload_only: fields.flag(b"upload_only")?.or(self.upload_only),
            encryption: fields.flag(b"e")?.or(self.encryption),
        })
    }
}

/// Independent incoming and outgoing namespaces for one connection.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PeerExtensionMap {
    anonymous: bool,
    local: LocalExtensionMap,
    remote: ExtensionHandshake,
    address_reported: bool,
}

impl PeerExtensionMap {
    pub fn observe_address(&self, remote: IpAddr, votes: &ExternalIpConsensus) {
        if !self.anonymous
            && self.address_reported
            && let Some(address) = self.remote.your_ip
        {
            votes.record(remote, address);
        }
    }

    pub fn new(local: LocalExtensionMap) -> Self {
        Self {
            local,
            ..Default::default()
        }
    }

    pub(crate) fn anonymous(local: LocalExtensionMap) -> Self {
        Self {
            anonymous: true,
            ..Self::new(local.tracker_only())
        }
    }

    pub fn offer(
        &self,
        observed: IpAddr,
        port: Option<u16>,
        size: Option<u64>,
        upload_only: bool,
    ) -> PeerMessage {
        let ours = ExtensionHandshake::ours(port, &self.local, size, upload_only);
        let handshake = if self.anonymous {
            ExtensionHandshake {
                extensions: ours.extensions,
                metadata_size: ours.metadata_size,
                upload_only: ours.upload_only,
                ..ExtensionHandshake::default()
            }
        } else {
            ours.observing(observed)
        };
        PeerMessage::Extended {
            ext_id: 0,
            payload: handshake.encode(),
        }
    }

    pub fn negotiated(&self, payload: &[u8]) -> Result<Self, DecodeError> {
        let patch = self.remote.updated(&self.local, payload)?;
        Ok(Self {
            anonymous: self.anonymous,
            local: self.local.clone(),
            address_reported: patch.your_ip.is_some(),
            remote: ExtensionHandshake {
                your_ip: patch.your_ip.or(self.remote.your_ip),
                ..patch
            },
        })
    }

    /// Display only. A remote's self-description conveys no capabilities.
    pub(crate) fn client_version(&self) -> Option<&str> {
        self.remote.client_version.as_deref()
    }

    /// A peer's holepunch flag can be reported over PEX even when the
    /// local transport cannot participate in an introduction.
    fn outgoing_id<M: ExtensionMessage>(&self) -> Option<u8> {
        let &id = self.remote.extensions.get(M::NAME)?;
        self.local.offers::<M>().then_some(id)
    }

    pub fn frame<M: ExtensionMessage>(&self, message: &M) -> Option<PeerMessage> {
        Some(PeerMessage::Extended {
            ext_id: self.outgoing_id::<M>()?,
            payload: message.encode(),
        })
    }

    pub fn receiving(&self, id: u8) -> Option<&'static str> {
        self.local.name_for(id)
    }

    pub fn supports<M: ExtensionMessage>(&self) -> bool {
        self.outgoing_id::<M>().is_some()
    }

    pub fn request_window(&self, limit: usize) -> usize {
        self.remote
            .max_requests
            .map_or(limit, |n| limit.min(n as usize))
    }

    pub fn metadata_size(&self) -> Option<u64> {
        self.remote
            .metadata_size
            .filter(|_| self.supports::<UtMetadataMessage>())
    }

    pub fn listening_at(&self, endpoint: SocketAddr) -> Option<SocketAddr> {
        self.remote
            .listen_port
            .map(|port| SocketAddr::new(endpoint.ip(), port))
    }

    pub fn upload_only(&self) -> bool {
        self.remote.upload_only == Some(true)
    }

    pub fn prefers_encryption(&self) -> bool {
        self.remote.encryption == Some(true)
    }

    pub fn advertises_holepunch(&self) -> bool {
        self.remote.extensions.contains_key(Holepunch::NAME)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn outgoing<M: ExtensionMessage>(map: &PeerExtensionMap, message: &M) -> u8 {
        match map.frame(message) {
            Some(PeerMessage::Extended { ext_id, payload }) => {
                assert_eq!(payload, message.encode());
                assert_ne!(ext_id, 0, "handshake ID cannot carry extension data");
                ext_id
            }
            None => 0,
            other => panic!("unexpected frame {other:?}"),
        }
    }

    #[test]
    fn all_byte_ids_are_directional_and_zero_disables() {
        let request = UtMetadataMessage::Request { piece: 37 };
        let mut sender = PeerExtensionMap::default();
        for id in (0..=u8::MAX).rev() {
            let handshake = format!("d1:md11:ut_metadatai{id}eee");
            sender = sender.negotiated(handshake.as_bytes()).unwrap();
            assert_eq!(outgoing(&sender, &request), id);
            assert_eq!(
                sender.receiving(UT_METADATA_ID),
                Some(UtMetadataMessage::NAME)
            );
            assert_eq!(sender.receiving(UT_PEX_ID), Some(PexMessage::NAME));
            assert_eq!(sender.receiving(0), None);
            assert_eq!(sender.receiving(255), None);
        }
    }

    #[test]
    fn new_extensions_can_register_without_aliasing() {
        struct Example;
        impl ExtensionMessage for Example {
            const NAME: &'static str = "LT_metadata";
            fn encode(&self) -> Vec<u8> {
                vec![7]
            }
        }
        let local = LocalExtensionMap::default();
        assert!(local.clone().with::<Example>(0).is_err());
        assert!(local.clone().with::<Example>(UT_PEX_ID).is_err());
        assert!(local.clone().with::<PexMessage>(7).is_err());
        let local = local.with::<Example>(7).unwrap();
        let session = PeerExtensionMap::new(local)
            .negotiated(b"d1:md11:LT_metadatai1e6:ut_pexi2ee1:pi6881e1:v13:\xc2\xb5Torrent 1.2e")
            .unwrap();
        assert_eq!(session.receiving(7), Some(Example::NAME));
        assert_eq!(
            session.remote.client_version.as_deref(),
            Some("µTorrent 1.2")
        );
        assert_eq!(session.remote.listen_port, Some(6881));
        assert_eq!(outgoing(&session, &Example), 1);
        assert!(session.supports::<PexMessage>());
        assert!(!session.supports::<UtMetadataMessage>());
    }

    #[test]
    fn optional_items_survive_additive_handshakes() {
        let addr = "[2001:db8::1]:51000".parse::<SocketAddr>().unwrap();
        let offer = ExtensionHandshake {
            ipv4: Some([127, 0, 0, 1]),
            ipv6: Some([1; 16]),
            encryption: Some(true),
            max_requests: Some(250),
            ..ExtensionHandshake::ours(Some(6881), &LocalExtensionMap::default(), Some(31235), true)
                .observing(addr.ip())
        };
        let remote = PeerExtensionMap::default()
            .negotiated(&offer.encode())
            .unwrap();
        assert_eq!(remote.remote, offer);
        assert_eq!(
            remote.remote.client_version.as_deref(),
            Some(concat!("btdefrag ", env!("CARGO_PKG_VERSION")))
        );
        assert_eq!(remote.remote.your_ip, Some(addr.ip()));
        assert_eq!(
            remote.listening_at(addr),
            Some("[2001:db8::1]:6881".parse().unwrap())
        );
        assert_eq!(remote.request_window(10), 10);
        assert_eq!(remote.request_window(300), 250);
        assert_eq!(remote.metadata_size(), Some(31235));
        assert!(remote.upload_only() && remote.prefers_encryption());
        let unchanged = remote.negotiated(b"de").unwrap();
        assert_eq!(unchanged.remote, remote.remote);
        assert!(!unchanged.address_reported);
        assert!(remote.address_reported);
        let changed = remote
            .negotiated(b"d1:md11:ut_metadatai0e12:ut_holepunchi9ee11:upload_onlyi0ee")
            .unwrap();
        assert!(changed.advertises_holepunch() && changed.prefers_encryption());
        assert!(!changed.upload_only());
        assert_eq!(changed.metadata_size(), None);
        assert_eq!(changed.request_window(300), 250);
        assert_eq!(changed.listening_at(addr), remote.listening_at(addr));
    }

    #[test]
    fn reporting_holepunch_to_pex_does_not_enable_introductions() {
        let local = PeerExtensionMap::default();
        let introduction = Holepunch::Rendezvous("11.22.33.44:5000".parse().unwrap());
        for id in 1..=u8::MAX {
            let patch = format!("d1:md12:ut_holepunchi{id}eee");
            let peer = local.negotiated(patch.as_bytes()).unwrap();
            assert!(peer.advertises_holepunch());
            assert!(!peer.supports::<Holepunch>());
            assert!(peer.frame(&introduction).is_none());
            let reuse = format!("d1:md12:ut_holepunchi0e6:ut_pexi{id}eee");
            let peer = peer.negotiated(reuse.as_bytes()).unwrap();
            assert!(!peer.advertises_holepunch());
            assert!(peer.supports::<PexMessage>());
        }
    }

    #[test]
    fn private_map_never_advertises_or_accepts_pex() {
        let local = PeerExtensionMap::new(LocalExtensionMap::default().tracker_only());
        let PeerMessage::Extended { ext_id: 0, payload } =
            local.offer("127.0.0.1".parse().unwrap(), None, None, false)
        else {
            panic!("expected extended handshake");
        };
        Bencoded::new(&payload).validate_canonical().unwrap();
        for key in [b"metadata_size".as_slice(), b"upload_only", b"p"] {
            assert_eq!(Bencoded::new(&payload).dictionary_value(key).unwrap(), None);
        }
        let offer = PeerExtensionMap::default().negotiated(&payload).unwrap();
        assert_eq!(offer.remote.your_ip, Some("127.0.0.1".parse().unwrap()));
        assert!(offer.supports::<UtMetadataMessage>());
        assert!(!offer.supports::<PexMessage>());
        let forced = local
            .negotiated(b"d1:md6:ut_pexi7e12:ut_holepunchi8eee")
            .unwrap();
        assert_eq!(forced.receiving(UT_PEX_ID), None);
        assert!(!forced.supports::<PexMessage>());
        assert!(!forced.advertises_holepunch());
    }

    #[test]
    fn unknown_names_and_out_of_range_hints_are_ignored() {
        let map = PeerExtensionMap::default();
        for bytes in [
            b"d1:mdee".as_slice(),
            b"d1:md6:UT_PEXi1e1:\xffi3ee5:extrali99999999999999999999999999999eee",
            b"d1:pi65536e4:reqqi4294967296e13:metadata_sizei-1e11:upload_onlyi2ee",
            b"d1:pi-1e4:reqqi-1e1:v1:\xff6:yourip5:abcde4:ipv43:1234:ipv60:e",
        ] {
            assert_eq!(map.negotiated(bytes).unwrap(), map);
        }
    }

    #[test]
    fn invalid_patches_leave_previous_assignment_intact() {
        let session = PeerExtensionMap::default()
            .negotiated(b"d1:md11:ut_metadatai1e6:ut_pexi2eee")
            .unwrap();
        for invalid in [
            b"le".as_slice(),
            b"d1:mlee",
            b"de0:",
            b"d1:mde1:mdee",
            b"d1:md6:ut_pexi-1eee",
            b"d1:md6:ut_pexi256eee",
            b"d1:md6:ut_pex1:1ee",
            b"d1:md6:ut_pexi1eee",
            b"d1:md6:ut_pexi1e11:ut_metadatai1eee",
            b"d1:md6:ut_pexi0e6:ut_pexi1eee",
        ] {
            assert!(session.negotiated(invalid).is_err(), "{invalid:?}");
        }
        let deep = [b"d1:x".as_slice(), &[b'l'; 100], &[b'e'; 101]].concat();
        assert!(session.negotiated(&deep).is_err());
        let swapped = session
            .negotiated(b"d1:md6:ut_pexi1e11:ut_metadatai2eee")
            .unwrap();
        let request = UtMetadataMessage::Request { piece: 0 };
        assert_eq!(outgoing(&session, &request), 1);
        assert_eq!(outgoing(&swapped, &request), 2);
        let disabled = session
            .negotiated(b"d1:md11:ut_metadatai0e6:ut_pexi0eee")
            .unwrap();
        assert_eq!(disabled, PeerExtensionMap::default());
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0010() {
        let request = UtMetadataMessage::Request { piece: 0 };
        let pex = PexMessage::decode(b"d5:added6:\x01\x02\x03\x04\x1a\xe1e").unwrap();
        let mut peers = [PeerExtensionMap::default(), PeerExtensionMap::default()];
        let observe = |peers: &[PeerExtensionMap; 2]| {
            [0, 1].map(|i| {
                (
                    i,
                    json!({
                        "metadata": outgoing(&peers[i], &request),
                        "pex": outgoing(&peers[i], &pex),
                    }),
                )
            })
        };
        let mut run = vec![json!({"state":{"outgoing":observe(&peers)}})];
        // Try all deltas from each distinct valid base assignment, including
        // swaps, removal of both IDs and collisions with an omitted name.
        let mut apply = |i: usize, metadata: u8, pex: u8| {
            let mut wire = String::from("d1:md");
            if metadata != 3 {
                wire.push_str(&format!("11:ut_metadatai{metadata}e"));
            }
            if pex != 3 {
                wire.push_str(&format!("6:ut_pexi{pex}e"));
            }
            wire.push_str("ee");
            let patch = peers[i].negotiated(wire.as_bytes());
            let accepted = patch.is_ok();
            if let Ok(updated) = patch {
                peers[i] = updated;
            }
            run.push(json!({"action":"handshake", "args":[i, metadata, pex],
                "state":{"outgoing":observe(&peers), "accepted":accepted}}));
        };
        for (a, b) in [(0, 0), (0, 1), (0, 2), (1, 0), (2, 0), (1, 2), (2, 1)] {
            for metadata in 0..4 {
                for pex in 0..4 {
                    for i in 0..2 {
                        apply(i, a, b);
                        apply(i, metadata, pex);
                    }
                }
            }
        }
        crate::bep::conformance::trace(10, run);
    }
}

#[cfg(test)]
mod allocations;
