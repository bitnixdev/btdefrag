//! BEP 11. Separate fully handshaken contacts from untrusted third-party
//! suggestions. Only the former can enter another peer's outbound delta.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use anyhow::{Result, ensure};
use serde_bencode::value::Value;
use tokio::time::{Duration, Instant};

use crate::bep::bep_0003::bencode::Bencoded;
use crate::bep::bep_0007::CompactPeersV6;
use crate::bep::bep_0010::{ExtensionMessage, PeerExtensionMap};
use crate::bep::bep_0023::CompactPeersV4;

pub const EXTENSION_NAME: &str = "ut_pex";
const INTERVAL: Duration = Duration::from_secs(60);
const PER_DELTA: usize = 50;
// BEP 11 permits a larger first message. Bound memory even for the first one.
const INITIAL: usize = 1024;
const PER_SOURCE: usize = 8;
type PeerId = [u8; 20];

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PeerFlags(u8);

impl PeerFlags {
    const ENCRYPTION: u8 = 0x01;
    const SEED: u8 = 0x02;
    const UTP: u8 = 0x04;
    const HOLEPUNCH: u8 = 0x08;
    const OUTGOING: u8 = 0x10;

    fn carries(self, flag: u8) -> bool {
        self.0 & flag != 0
    }

    fn with(self, flag: u8, enabled: bool) -> Self {
        Self(if enabled {
            self.0 | flag
        } else {
            self.0 & !flag
        })
    }
}

impl From<u8> for PeerFlags {
    fn from(byte: u8) -> Self {
        Self(byte & (Self::ENCRYPTION | Self::SEED | Self::UTP | Self::HOLEPUNCH | Self::OUTGOING))
    }
}

/// Every contact occurs at most once, in exactly one side of the delta.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PexMessage {
    added: BTreeMap<SocketAddr, PeerFlags>,
    dropped: BTreeSet<SocketAddr>,
}

impl PexMessage {
    pub fn decode(payload: &[u8]) -> Result<Self> {
        ensure!(payload.len() <= 40 * 1024, "oversized PEX message");
        let dict = Bencoded::new(payload);
        let field = |name: &[u8]| -> Result<Option<&[u8]>> {
            dict.dictionary_value(name)?
                .map(|raw| Bencoded::new(raw).byte_string())
                .transpose()
        };
        let mut added = BTreeMap::new();
        let mut dropped = BTreeSet::new();
        for ipv6 in [false, true] {
            let (plus, flags, minus, width) = if ipv6 {
                (&b"added6"[..], &b"added6.f"[..], &b"dropped6"[..], 18)
            } else {
                (&b"added"[..], &b"added.f"[..], &b"dropped"[..], 6)
            };
            let contacts = |name: &[u8]| -> Result<Vec<SocketAddr>> {
                let bytes = field(name)?.unwrap_or_default();
                ensure!(bytes.len() <= INITIAL * width, "excessive PEX contacts");
                let peers = if ipv6 {
                    CompactPeersV6(bytes).decode()
                } else {
                    CompactPeersV4(bytes).decode()
                };
                // The shared tracker codecs skip zero ports or partial records.
                // Losing an entry here would move flags onto a different peer.
                ensure!(peers.len() * width == bytes.len(), "bad PEX compact list");
                Ok(peers)
            };
            let peers = contacts(plus)?;
            let flags = field(flags)?;
            ensure!(
                flags.is_none_or(|f| f.len() == peers.len()),
                "bad PEX flag count"
            );
            for (index, addr) in peers.into_iter().enumerate() {
                let bits = PeerFlags::from(flags.map_or(0, |f| f[index]));
                ensure!(added.insert(addr, bits).is_none(), "duplicate PEX addition");
            }
            for addr in contacts(minus)? {
                ensure!(
                    !added.contains_key(&addr) && dropped.insert(addr),
                    "conflicting PEX removal"
                );
            }
        }
        ensure!(
            !added.is_empty() || !dropped.is_empty(),
            "empty PEX message"
        );
        ensure!(
            added.len() <= INITIAL && dropped.len() <= INITIAL,
            "excessive PEX delta"
        );
        Ok(Self { added, dropped })
    }
}

impl ExtensionMessage for PexMessage {
    const NAME: &'static str = EXTENSION_NAME;

    fn encode(&self) -> Vec<u8> {
        let mut dict = HashMap::new();
        let added: Vec<_> = self.added.keys().copied().collect();
        let dropped: Vec<_> = self.dropped.iter().copied().collect();
        for ipv6 in [false, true] {
            let (plus, flags, minus) = if ipv6 {
                (&b"added6"[..], &b"added6.f"[..], &b"dropped6"[..])
            } else {
                (&b"added"[..], &b"added.f"[..], &b"dropped"[..])
            };
            let compact = if ipv6 {
                CompactPeersV6::encode
            } else {
                CompactPeersV4::encode
            };
            let addresses = compact(&added);
            if !addresses.is_empty() {
                let bytes = self
                    .added
                    .iter()
                    .filter(|(addr, _)| addr.is_ipv6() == ipv6)
                    .map(|(_, bits)| bits.0)
                    .collect();
                dict.insert(plus.to_vec(), Value::Bytes(addresses));
                dict.insert(flags.to_vec(), Value::Bytes(bytes));
            }
            let removed = compact(&dropped);
            if !removed.is_empty() {
                dict.insert(minus.to_vec(), Value::Bytes(removed));
            }
        }
        serde_bencode::to_bytes(&Value::Dict(dict)).expect("PEX contains only byte strings")
    }
}

/// Directions are properties of authenticated connections, never of hearsay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Inbound,
    Outbound,
}

/// A contact offered over public PEX must be usable by another internet peer.
/// In particular, never publish a local endpoint or dial one on a stranger's advice.
struct PeerEndpoint(SocketAddr);

impl PeerEndpoint {
    fn shareable(&self) -> bool {
        self.0.port() != 0 && crate::bep::bep_0024::PublicAddress::try_from(self.0.ip()).is_ok()
    }
}

#[derive(Debug)]
struct Connection {
    socket: SocketAddr,
    secondary: Option<[u8; 20]>,
    listening: Option<SocketAddr>,
    flags: PeerFlags,
    complete: bool,
    enabled: bool,
    received: Option<Instant>,
    offered: BTreeMap<IpAddr, (SocketAddr, PeerFlags)>,
}

impl Connection {
    fn negotiated(&mut self, extensions: &PeerExtensionMap) {
        self.enabled = extensions.supports::<PexMessage>();
        if !self.enabled {
            self.offered.clear();
        }
        if !self.flags.carries(PeerFlags::OUTGOING) {
            self.listening = extensions.listening_at(self.socket);
        }
        self.flags = self
            .flags
            .with(PeerFlags::ENCRYPTION, extensions.prefers_encryption())
            .with(PeerFlags::SEED, extensions.upload_only())
            .with(PeerFlags::HOLEPUNCH, extensions.advertises_holepunch());
    }

    // A peer behind NAT may announce a different TCP listener in BEP 10.
    // For uTP introductions use the UDP endpoint we actually observed.
    fn contact(&self) -> Option<SocketAddr> {
        if self.flags.carries(PeerFlags::UTP) && self.flags.carries(PeerFlags::HOLEPUNCH) {
            Some(self.socket)
        } else {
            self.listening
        }
    }

    fn advertisement(&self) -> Option<(SocketAddr, PeerFlags)> {
        let addr = self.contact()?;
        PeerEndpoint(addr).shareable().then_some((
            addr,
            self.flags.with(
                PeerFlags::SEED,
                self.complete || self.flags.carries(PeerFlags::SEED),
            ),
        ))
    }

    fn receive(&mut self, message: PexMessage, now: Instant) {
        if !self.enabled {
            return;
        }
        if self.received.is_some()
            && (message.added.len() > PER_DELTA || message.dropped.len() > PER_DELTA)
        {
            return;
        }
        // Each sender may withdraw only its own exact referral. Other peers,
        // the tracker and the DHT may still have a reason to dial that address.
        for addr in message.dropped {
            if self
                .offered
                .get(&addr.ip())
                .is_some_and(|(offered, _)| *offered == addr)
            {
                self.offered.remove(&addr.ip());
            }
        }
        // Only the sender controls the one-minute interval. Allow delivery
        // jitter on additions. Never lose a withdrawal to the rate limit.
        if let Some(last) = self.received
            && now.saturating_duration_since(last) < INTERVAL - Duration::from_secs(2)
        {
            return;
        }
        self.received = Some(now);
        for (addr, flags) in message.added {
            if self.offered.len() == PER_SOURCE {
                break;
            }
            if PeerEndpoint(addr).shareable() && self.socket.ip().to_canonical() != addr.ip() {
                self.offered.entry(addr.ip()).or_insert((addr, flags));
            }
        }
    }
}

/// Owned by the swarm actor. The maps of handshaken connections and untrusted
/// referrals have separate lifetimes and never feed into one another.
#[derive(Default)]
pub struct PexState(BTreeMap<PeerId, Connection>);

impl PexState {
    pub fn connected(&mut self, peer_id: PeerId, addr: SocketAddr, direction: Direction) {
        self.connected_via(peer_id, addr, direction, None);
    }

    pub fn connected_via(
        &mut self,
        peer_id: PeerId,
        addr: SocketAddr,
        direction: Direction,
        secondary: Option<[u8; 20]>,
    ) {
        let outgoing = direction == Direction::Outbound;
        let socket = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        self.0.insert(
            peer_id,
            Connection {
                socket,
                secondary,
                listening: outgoing.then_some(socket),
                flags: PeerFlags::default().with(PeerFlags::OUTGOING, outgoing),
                complete: false,
                enabled: false,
                received: None,
                offered: BTreeMap::new(),
            },
        );
    }

    /// Only a consenting connection which currently advertises this
    /// precise contact with the holepunch bit may serve as its relay.
    pub(crate) fn relay_for(&self, peer: SocketAddr) -> Option<PeerId> {
        self.0.iter().find_map(|(&id, source)| {
            let &(address, flags) = source.offered.get(&peer.ip())?;
            (peer == address
                && flags.carries(PeerFlags::HOLEPUNCH)
                && source.flags.carries(PeerFlags::HOLEPUNCH))
            .then_some(id)
        })
    }

    pub(crate) fn listeners(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.0.values().filter_map(|peer| peer.listening)
    }

    pub(crate) fn has_referrals(&self) -> bool {
        self.0.values().any(|peer| !peer.offered.is_empty())
    }

    pub(crate) fn connected_to(&self, address: SocketAddr) -> Option<PeerId> {
        self.0.iter().find_map(|(&id, peer)| {
            (peer.socket == address || peer.listening == Some(address)).then_some(id)
        })
    }

    pub(crate) fn punch_peer(&self, id: PeerId) -> Option<crate::bep::bep_0055::Participant> {
        let peer = self.0.get(&id)?;
        peer.flags
            .carries(PeerFlags::HOLEPUNCH)
            .then_some(crate::bep::bep_0055::Participant::new(
                peer.contact(),
                peer.secondary,
            ))
    }

    pub(crate) fn opposite_utp(&self, id: PeerId, addr: SocketAddr, incoming: Direction) -> bool {
        self.0.get(&id).is_some_and(|peer| {
            peer.socket == addr
                && peer.flags.carries(PeerFlags::UTP)
                && peer.flags.carries(PeerFlags::OUTGOING) != (incoming == Direction::Outbound)
        })
    }

    pub(crate) fn observed_utp(&mut self, peer_id: PeerId) {
        if let Some(peer) = self.0.get_mut(&peer_id) {
            peer.flags = peer.flags.with(PeerFlags::UTP, true);
        }
    }

    pub fn disconnected(&mut self, peer_id: PeerId) {
        self.0.remove(&peer_id);
    }

    pub fn negotiated(&mut self, peer_id: PeerId, extensions: &PeerExtensionMap) {
        if let Some(peer) = self.0.get_mut(&peer_id) {
            peer.negotiated(extensions);
        }
    }

    pub fn availability(&mut self, peer_id: PeerId, complete: bool) {
        if let Some(peer) = self.0.get_mut(&peer_id) {
            peer.complete = complete;
        }
    }

    pub fn received(&mut self, peer_id: PeerId, message: PexMessage, now: Instant) {
        if let Some(peer) = self.0.get_mut(&peer_id) {
            peer.receive(message, now);
        }
    }

    /// Round-robin across bounded sources, eliminating aliases and IPs for
    /// which another discovery mechanism already supplied a destination.
    pub fn candidates<'a>(
        &self,
        known: impl Iterator<Item = &'a SocketAddr>,
        limit: usize,
    ) -> Vec<(SocketAddr, Option<[u8; 20]>)> {
        if limit == 0 {
            return Vec::new();
        }
        let mut providers = HashSet::new();
        let mut sources: Vec<_> = self
            .0
            .values()
            .filter(|p| !p.offered.is_empty() && providers.insert(p.socket.ip()))
            .map(|p| (p.offered.values().map(|(addr, _)| addr), p.secondary))
            .collect();
        if sources.is_empty() {
            return Vec::new();
        }
        let mut seen: HashSet<_> = known
            .map(|addr| addr.ip().to_canonical())
            .chain(self.0.values().map(|p| p.socket.ip()))
            .collect();
        let mut selected = Vec::new();
        for _ in 0..PER_SOURCE {
            for (source, secondary) in &mut sources {
                if let Some(&addr) = source.find(|addr| seen.insert(addr.ip())) {
                    selected.push((addr, *secondary));
                    if selected.len() == limit {
                        return selected;
                    }
                }
            }
        }
        selected
    }

    pub fn broadcast(&self, mut dispatch: impl FnMut(PeerId, Arc<PexContacts>)) {
        let contacts = Arc::new(PexContacts(
            self.0
                .iter()
                .filter_map(|(id, peer)| Some((*id, peer.advertisement()?)))
                .collect(),
        ));
        for (&id, peer) in &self.0 {
            if peer.enabled {
                dispatch(id, contacts.clone());
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct PexContacts(BTreeMap<PeerId, (SocketAddr, PeerFlags)>);

/// Owned by the peer writer. A failed enqueue, disabled extension, or slow
/// socket never advances this recipient's snapshot or rate-limit clock.
#[derive(Debug, Default)]
pub struct PexSession {
    seen: BTreeSet<SocketAddr>,
    last: Option<Instant>,
}

impl PexSession {
    fn ready(&self, now: Instant) -> bool {
        self.last
            .is_none_or(|last| now.saturating_duration_since(last) >= INTERVAL)
    }

    pub fn diff(
        &self,
        recipient: PeerId,
        contacts: &PexContacts,
        now: Instant,
    ) -> Option<PexMessage> {
        if !self.ready(now) {
            return None;
        }
        let mut seen_ip = HashSet::new();
        if let Some((addr, _)) = contacts.0.get(&recipient) {
            seen_ip.insert(addr.ip());
        }
        let live: BTreeMap<_, _> = contacts
            .0
            .values()
            .copied()
            .filter(|(addr, _)| seen_ip.insert(addr.ip()))
            .collect();
        let cap = if self.last.is_none() {
            INITIAL
        } else {
            PER_DELTA
        };
        let dropped: BTreeSet<_> = self
            .seen
            .iter()
            .filter(|addr| !live.contains_key(addr))
            .take(cap)
            .copied()
            .collect();
        // Bound retained state even in a long-lived, growing swarm.
        let available = INITIAL - (self.seen.len() - dropped.len());
        let added: BTreeMap<_, _> = live
            .into_iter()
            .filter(|(addr, _)| !self.seen.contains(addr))
            .take(cap.min(available))
            .collect();
        (!added.is_empty() || !dropped.is_empty()).then_some(PexMessage { added, dropped })
    }

    pub fn sent(&mut self, message: PexMessage, now: Instant) {
        for addr in message.dropped {
            self.seen.remove(&addr);
        }
        self.seen.extend(message.added.into_keys());
        self.last = Some(now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::net::{Ipv4Addr, Ipv6Addr};

    // Addresses here are values only. None of these tests opens a socket.
    fn address(id: u16) -> SocketAddr {
        if id.is_multiple_of(2) {
            (Ipv4Addr::new(11, 22, (id >> 8) as u8, id as u8), 6881).into()
        } else {
            (Ipv6Addr::new(0x2606, 0x4700, 0, 0, 0, 0, 0, id), 6881).into()
        }
    }

    fn offer() -> PeerExtensionMap {
        PeerExtensionMap::default()
            .negotiated(b"d1:md6:ut_pexi3eee")
            .unwrap()
    }

    fn additions(addresses: impl IntoIterator<Item = SocketAddr>) -> PexMessage {
        PexMessage {
            added: addresses
                .into_iter()
                .map(|addr| (addr, PeerFlags::default()))
                .collect(),
            dropped: BTreeSet::new(),
        }
    }

    #[test]
    fn wire_fields_keep_flags_aligned_across_families_and_ignore_unknown_bits() {
        // A non-canonical dictionary order is common on the wire. The two
        // IPv4 peers are deliberately reversed. IPv6 omits its flag vector.
        let payload = [
            b"d6:added6" as &[u8],
            b"18:",
            &CompactPeersV6::encode(&[address(1)]),
            b"5:added12:",
            &CompactPeersV4::encode(&[address(4), address(2)]),
            b"7:added.f2:\xfd\x0210:irrelevanti1ee",
        ]
        .concat();
        let decoded = PexMessage::decode(&payload).unwrap();
        assert_eq!(decoded.added[&address(1)], PeerFlags(0));
        assert_eq!(decoded.added[&address(4)], PeerFlags(0x1d));
        assert_eq!(decoded.added[&address(2)], PeerFlags(0x02));
        for flag in 0..=u8::MAX {
            let mut message = decoded.clone();
            message.added.insert(address(3), PeerFlags::from(flag));
            message.dropped.extend([address(6), address(7)]);
            let bytes = message.encode();
            Bencoded::new(&bytes).validate_canonical().unwrap();
            let roundtrip = PexMessage::decode(&bytes).unwrap();
            assert_eq!(roundtrip, message);
            assert_eq!(roundtrip.added[&address(3)].0, flag & 0x1f);
        }
    }

    #[test]
    fn invalid_contact_and_flag_lists_cannot_shift_or_hide_entries() {
        for malformed in [
            b"de" as &[u8],
            b"le",
            b"d5:added0:e",
            b"d5:addedi1ee",
            b"d5:added6:abcdef7:added.f0:e",
            b"d5:added6:abcdef7:added.f2:ffe",
            b"d5:added12:abcd\0\0abcdef7:added.f2:ffe",
            b"d5:added12:abcdefabcdefe",
            b"d5:added6:abcdef7:dropped6:abcdefe",
            b"d5:added6:abcdef5:added6:abcdege",
            b"d5:added6:abcdefe0:",
            b"d6:added66:abcdefe",
            b"d7:dropped12:abcdefabcdefe",
            b"d7:dropped7:abcdefge",
            b"d7:dropped6:abcdef8:added6.f1:xe",
        ] {
            assert!(PexMessage::decode(malformed).is_err(), "{malformed:?}");
        }
        let oversize = additions((1..=(INITIAL as u16 + 1)).map(address)).encode();
        assert!(PexMessage::decode(&oversize).is_err());
    }

    #[test]
    fn snapshots_exclude_self_ephemeral_ports_and_nonpublic_contacts() {
        let mut swarm = PexState::default();
        let recipient = [10; 20];
        swarm.connected(recipient, address(10), Direction::Outbound);
        swarm.negotiated(recipient, &offer());
        let mut incoming = address(11);
        incoming.set_port(53210);
        swarm.connected([11; 20], incoming, Direction::Inbound);
        swarm.connected([12; 20], address(12), Direction::Outbound);
        swarm.connected([13; 20], "[::1]:6881".parse().unwrap(), Direction::Outbound);
        let mut session = PexSession::default();
        let t = Instant::now();
        swarm.broadcast(|id, contacts| {
            assert_eq!(id, recipient);
            let initial = session.diff(id, &contacts, t).unwrap();
            assert_eq!(
                initial.added,
                BTreeMap::from([(address(12), PeerFlags(0x10))])
            );
            session.sent(initial, t);
        });
        let handshake = PeerExtensionMap::default()
            .negotiated(b"d1:ei1e1:md12:ut_holepunchi4ee1:pi6881e11:upload_onlyi1ee")
            .unwrap();
        swarm.negotiated([11; 20], &handshake);
        swarm.disconnected([12; 20]);
        let mut delivered = 0;
        swarm.broadcast(|id, contacts| {
            assert!(
                session
                    .diff(id, &contacts, t + Duration::from_millis(59999))
                    .is_none()
            );
            let delta = session.diff(id, &contacts, t + INTERVAL).unwrap();
            assert_eq!(
                delta.added,
                BTreeMap::from([(address(11), PeerFlags(0x0b))])
            );
            assert_eq!(delta.dropped, BTreeSet::from([address(12)]));
            delivered += 1;
        });
        assert_eq!(delivered, 1);
        swarm.negotiated(
            recipient,
            &offer().negotiated(b"d1:md6:ut_pexi0eee").unwrap(),
        );
        swarm.broadcast(|_, _| panic!("disabled recipient"));
    }

    #[test]
    fn initial_snapshot_and_separate_mixed_family_limits_converge_without_lost_drops() {
        let recipient = [0; 20];
        let mut session = PexSession::default();
        let t = Instant::now();
        let generation = |start: u8| {
            PexContacts(
                (start..start + 111)
                    .map(|id| ([id; 20], (address(id.into()), PeerFlags(0x10))))
                    .collect(),
            )
        };
        let first = generation(1);
        let second = generation(120);
        let initial = session.diff(recipient, &first, t).unwrap();
        assert_eq!(initial.added.len(), 111);
        session.sent(initial, t);
        for (minute, count) in [(1, 50), (2, 50), (3, 11)] {
            let now = t + INTERVAL * minute;
            let message = session.diff(recipient, &second, now).unwrap();
            assert_eq!((message.added.len(), message.dropped.len()), (count, count));
            assert_eq!(session.diff(recipient, &second, now), Some(message.clone()));
            session.sent(PexMessage::decode(&message.encode()).unwrap(), now);
        }
        assert_eq!(session.seen, (120..231).map(address).collect());
        assert!(session.diff(recipient, &second, t + INTERVAL * 4).is_none());
    }

    #[test]
    fn referrals_are_bounded_distinct_and_revocable_only_by_their_source() {
        let mut swarm = PexState::default();
        let t = Instant::now();
        let a = [1; 20];
        let b = [2; 20];
        for id in [a, b] {
            swarm.connected(id, address(id[0].into()), Direction::Outbound);
            swarm.negotiated(id, &offer());
        }
        let mut duplicate = address(20);
        duplicate.set_port(8001);
        let local = [
            "127.0.0.1:8080",
            "0.0.0.0:443",
            "10.0.0.1:6881",
            "100.64.1.1:6881",
            "192.168.0.1:6881",
            "169.254.169.254:80",
            "224.0.0.9:6881",
            "[::1]:80",
            "[::ffff:10.0.0.1]:21",
            "[fc00::1]:80",
            "[fe80::1]:443",
            "[ff02::1]:6881",
            "[64:ff9b::a00:1]:443",
        ];
        swarm.received(
            a,
            additions(local.map(|s| s.parse().unwrap()).into_iter().chain([
                address(1),
                address(20),
                duplicate,
                address(21),
            ])),
            t,
        );
        swarm.received(b, additions((30..131).map(address)), t);
        let peers = swarm.candidates([address(21)].iter(), 100);
        assert_eq!(peers.len(), PER_SOURCE + 1);
        assert_eq!(peers[0], (address(20), None));
        assert!(
            peers[1..]
                .iter()
                .all(|(a, _)| (30..131).map(address).any(|b| b == *a))
        );
        let withdraw = || PexMessage {
            added: BTreeMap::new(),
            dropped: [address(20), address(21)].into(),
        };
        swarm.received(b, withdraw(), t + INTERVAL);
        assert!(
            swarm
                .candidates(std::iter::empty(), 100)
                .contains(&(address(20), None))
        );
        swarm.received(a, withdraw(), t + Duration::from_secs(2));
        swarm.received(a, additions([address(22)]), t + Duration::from_secs(3));
        assert_eq!(swarm.candidates(std::iter::empty(), 100).len(), PER_SOURCE);
        swarm.disconnected(b);
        assert!(swarm.candidates(std::iter::empty(), 100).is_empty());
        swarm.received(a, additions((50..101).map(address)), t + 2 * INTERVAL);
        assert!(swarm.candidates(std::iter::empty(), 100).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn peer_writer_observes_remote_ids_and_real_time_between_writes() -> Result<()> {
        use crate::bep::{
            bep_0003::messages::{PeerCodec, PeerMessage},
            bep_0004::Capabilities,
            bep_0010::UT_PEX_ID,
            bep_0027::Discovery,
        };
        use crate::protocol::peer::{NegotiatedPeer, PeerCommand, PeerEvent};
        use crate::swarm::network::SwarmIdentity;
        use futures::{SinkExt, StreamExt};
        use tokio::{sync::mpsc, time::timeout};
        use tokio_util::codec::Framed;

        let (local, remote) = tokio::io::duplex(8192);
        let (events, mut reports) = mpsc::channel(8);
        let (commands, queue) = mpsc::channel(8);
        let network = SwarmIdentity::new([31; 20], Discovery::Public).on(None);
        let connection = NegotiatedPeer::new(
            local,
            address(4),
            [4; 20],
            Capabilities::from([0, 0, 0, 0, 0, 0x10, 0, 0]).into(),
        )
        .on(&network, Some(6881))
        .leeching(1, events, queue);
        let peer = tokio::spawn(connection.run());
        let mut remote = Framed::new(remote, PeerCodec::default());
        assert!(matches!(
            reports.recv().await,
            Some(PeerEvent::Connected { .. })
        ));
        assert!(matches!(
            remote.next().await,
            Some(Ok(PeerMessage::Extended { ext_id: 0, .. }))
        ));
        remote
            .send(PeerMessage::Extended {
                ext_id: 0,
                payload: b"d1:md6:ut_pexi29eee".to_vec(),
            })
            .await?;
        assert!(matches!(
            reports.recv().await,
            Some(PeerEvent::ExtensionHandshake { .. })
        ));
        let advertised = additions([address(2), address(3)]);
        let contacts = PexContacts(BTreeMap::from([
            ([2; 20], (address(2), PeerFlags(0))),
            ([3; 20], (address(3), PeerFlags(0))),
        ]));
        commands
            .send(PeerCommand::SendPex {
                contacts: Arc::new(contacts),
            })
            .await?;
        assert_eq!(
            remote.next().await.unwrap()?,
            PeerMessage::Extended {
                ext_id: 29,
                payload: advertised.encode()
            }
        );

        let incoming = additions([address(8)]);
        remote
            .send(PeerMessage::Extended {
                ext_id: UT_PEX_ID,
                payload: incoming.encode(),
            })
            .await?;
        assert!(
            matches!(reports.recv().await, Some(PeerEvent::PexReceived {message,..}) if message == incoming)
        );

        // Retries with changed content must still wait an entire minute.
        commands
            .send(PeerCommand::SendPex {
                contacts: Arc::default(),
            })
            .await?;
        assert!(
            timeout(Duration::from_secs(59), remote.next())
                .await
                .is_err()
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        commands
            .send(PeerCommand::SendPex {
                contacts: Arc::default(),
            })
            .await?;
        let PeerMessage::Extended {
            ext_id: 29,
            payload,
        } = remote.next().await.unwrap()?
        else {
            panic!("expected removal over negotiated extension")
        };
        let removed = PexMessage::decode(&payload)?;
        assert_eq!(removed.dropped, advertised.added.into_keys().collect());
        assert!(removed.added.is_empty());
        commands.send(PeerCommand::Shutdown).await?;
        peer.await??;
        Ok(())
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0011() {
        use crate::bep::conformance::trace;
        let recipient = [9; 20];
        let mut swarm = PexState::default();
        swarm.connected(recipient, address(9), Direction::Outbound);
        swarm.negotiated(recipient, &offer());
        let mut writer = PexSession::default();
        let mut now = Instant::now();
        let number = |addr: &SocketAddr| u8::from(addr.is_ipv6());
        let mut run = vec![json!({"state":{"ready": writer.ready(now), "seen":writer.seen}})];
        for (peer, up, elapsed, writable) in [
            (0, true, false, false),
            (1, true, false, true),
            (0, false, false, true),
            (0, true, true, true),
            (1, false, false, true),
            (0, false, false, false),
            (1, true, true, true),
            (1, false, false, true),
            (0, true, true, true),
            (0, false, true, true),
        ] {
            let id = [peer; 20];
            if up {
                swarm.connected(id, address(peer.into()), Direction::Outbound);
            } else {
                swarm.disconnected(id);
            }
            swarm.broadcast(|id, contacts| {
                let live: Vec<_> = contacts.0.iter().filter(|(other,_)| **other != id)
                    .map(|(_, (addr, _))| number(addr)).collect();
                run.push(json!({"action":"connection","args":[peer,up],"state":{"live":live}}));
                if elapsed {
                    now += INTERVAL;
                    run.push(json!({"action":"minute","args":[],"state":{"ready":writer.ready(now)}}));
                }
                let proposal = writer.diff(id, &contacts, now);
                let mut added = Vec::new();
                let mut dropped = Vec::new();
                if let Some(message) = proposal.filter(|_| writable) {
                    let received = PexMessage::decode(&message.encode()).unwrap();
                    added.extend(received.added.keys().map(number));
                    dropped.extend(received.dropped.iter().map(number));
                    writer.sent(message, now);
                }
                run.push(json!({"action":"poll","args":[writable],"state":{
                    "ready":writer.ready(now),"seen":writer.seen.iter().map(number).collect::<Vec<_>>(),
                    "added":added,"dropped":dropped
                }}));
            });
        }
        trace(11, run);
    }
}
