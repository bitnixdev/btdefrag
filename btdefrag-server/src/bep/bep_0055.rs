//! BEP 55. Introductions are always negotiated via BEP 10. The initiator
//! and target both open a fresh uTP connection to the other peer.
use crate::bep::{
    bep_0010::ExtensionMessage,
    bep_0024::{PackedIp, PublicAddress},
};
use std::net::SocketAddr;

pub(crate) const UT_HOLEPUNCH_ID: u8 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum Failure {
    NoSuchPeer = 1,
    NotConnected = 2,
    NoSupport = 3,
    NoSelf = 4,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Holepunch {
    Rendezvous(SocketAddr),
    Connect(SocketAddr),
    Error(SocketAddr, Failure),
}

impl Holepunch {
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let [kind, family, body @ ..] = bytes else {
            return None;
        };
        let width = match family {
            0 => 4,
            1 => 16,
            _ => return None,
        };
        let (ip, rest) = body.split_at_checked(width)?;
        let [hi, lo, code @ ..] = rest else {
            return None;
        };
        let endpoint = SocketAddr::new(PackedIp(ip).decode()?, u16::from_be_bytes([*hi, *lo]));
        // libtorrent omits the zero error field for non-errors.
        match (*kind, code) {
            (0, [] | [0, 0, 0, 0]) => Some(Self::Rendezvous(endpoint)),
            (1, [] | [0, 0, 0, 0]) => Some(Self::Connect(endpoint)),
            (2, [0, 0, 0, n]) => Some(Self::Error(
                endpoint,
                match n {
                    1 => Failure::NoSuchPeer,
                    2 => Failure::NotConnected,
                    3 => Failure::NoSupport,
                    4 => Failure::NoSelf,
                    _ => return None,
                },
            )),
            _ => None,
        }
    }
}

impl ExtensionMessage for Holepunch {
    const NAME: &'static str = "ut_holepunch";

    fn encode(&self) -> Vec<u8> {
        let (kind, address, error) = match *self {
            Self::Rendezvous(addr) => (0, addr, 0),
            Self::Connect(addr) => (1, addr, 0),
            Self::Error(addr, error) => (2, addr, error as u32),
        };
        let mut out = vec![kind, u8::from(address.is_ipv6())];
        match address {
            SocketAddr::V4(peer) => out.extend(peer.ip().octets()),
            SocketAddr::V6(peer) => out.extend(peer.ip().octets()),
        }
        out.extend(address.port().to_be_bytes());
        out.extend(error.to_be_bytes());
        out
    }
}

/// An address supplied by a third party must not reach local services.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Destination(SocketAddr);

impl TryFrom<SocketAddr> for Destination {
    type Error = Failure;
    fn try_from(peer: SocketAddr) -> Result<Self, Failure> {
        if peer.port() == 0 || PublicAddress::try_from(peer.ip()).is_err() {
            return Err(Failure::NoSuchPeer);
        }
        Ok(Self(peer))
    }
}

impl From<Destination> for SocketAddr {
    fn from(addr: Destination) -> Self {
        addr.0
    }
}

use crate::bep::{bep_0011::PexState, bep_0024::ExternalIpConsensus};
use std::collections::VecDeque;
use tokio::time::{Duration, Instant};

type PeerId = [u8; 20];

pub(crate) struct Participant {
    address: Option<SocketAddr>,
    secondary: Option<[u8; 20]>,
}

impl Participant {
    pub(crate) fn new(address: Option<SocketAddr>, secondary: Option<[u8; 20]>) -> Self {
        Self { address, secondary }
    }

    fn introduce(
        &self,
        from: PeerId,
        target: SocketAddr,
        peers: &PexState,
    ) -> Result<Action, Failure> {
        Destination::try_from(target)?;
        let to = peers.connected_to(target).ok_or(Failure::NotConnected)?;
        if to == from {
            return Err(Failure::NoSuchPeer);
        }
        if peers.punch_peer(to).ok_or(Failure::NoSupport)?.address != Some(target) {
            return Err(Failure::NotConnected);
        }
        let caller = self.address.ok_or(Failure::NoSuchPeer)?;
        Destination::try_from(caller)?;
        if target.is_ipv4() != caller.is_ipv4() {
            return Err(Failure::NoSuchPeer);
        }
        Ok(Action::Introduce { to, caller, target })
    }
}

#[derive(Debug)]
pub(crate) enum Action {
    Ignore,
    Reply(Holepunch),
    Introduce {
        to: PeerId,
        caller: SocketAddr,
        target: SocketAddr,
    },
    Open {
        target: Destination,
        secondary: Option<[u8; 20]>,
    },
}

/// Independent quotas prevent introductions and their simultaneous replies
/// from consuming one another's slots. Keep at most eight recent decisions.
#[derive(Default)]
struct Window(VecDeque<(Instant, PeerId, SocketAddr)>);

impl Window {
    fn reserve(&mut self, id: PeerId, target: SocketAddr) -> bool {
        let now = Instant::now();
        self.0
            .retain(|(time, _, _)| now.duration_since(*time) < Duration::from_secs(30));
        if self.0.len() >= 8
            || self.0.iter().any(|(_, _, addr)| *addr == target)
            || self.0.iter().filter(|(_, from, _)| *from == id).count() >= 2
        {
            return false;
        }
        self.0.push_back((now, id, target));
        true
    }
}

pub(crate) struct Introductions {
    local: SocketAddr,
    votes: ExternalIpConsensus,
    requests: Window,
    forwarded: Window,
    attempts: Window,
}

impl Introductions {
    pub(crate) fn new(local: SocketAddr, votes: ExternalIpConsensus) -> Self {
        Self {
            local,
            votes,
            requests: Window::default(),
            forwarded: Window::default(),
            attempts: Window::default(),
        }
    }
    fn own(&self, target: SocketAddr) -> bool {
        target.port() == self.local.port()
            && (target.ip().to_canonical() == self.local.ip().to_canonical()
                || self
                    .votes
                    .confirmed()
                    .any(|a| a == target.ip().to_canonical()))
    }
    pub(crate) fn failed(
        &mut self,
        peers: &PexState,
        target: SocketAddr,
    ) -> Option<(PeerId, Holepunch)> {
        let relay = peers.relay_for(target)?;
        if self.own(target)
            || peers.connected_to(target).is_some()
            || !self.requests.reserve(relay, target)
        {
            return None;
        }
        Some((relay, Holepunch::Rendezvous(target)))
    }

    pub(crate) fn receive(
        &mut self,
        peers: &PexState,
        from: PeerId,
        message: Holepunch,
        willing: bool,
    ) -> Action {
        let Some(sender) = peers.punch_peer(from) else {
            return Action::Ignore;
        };
        match message {
            Holepunch::Rendezvous(target) if self.forwarded.reserve(from, target) => {
                let result = if self.own(target) {
                    Err(Failure::NoSelf)
                } else {
                    sender.introduce(from, target, peers)
                };
                result.unwrap_or_else(|code| Action::Reply(Holepunch::Error(target, code)))
            }
            Holepunch::Connect(addr)
                if willing && !self.own(addr) && peers.connected_to(addr).is_none() =>
            {
                if let Ok(target) = Destination::try_from(addr)
                    && self.attempts.reserve(from, addr)
                {
                    Action::Open {
                        target,
                        secondary: sender.secondary,
                    }
                } else {
                    Action::Ignore
                }
            }
            // A refusal is final for this request. Neither an error nor a
            // declined CONNECT is itself a rendezvous request.
            _ => Action::Ignore,
        }
    }
}

#[cfg(test)]
mod observations;
