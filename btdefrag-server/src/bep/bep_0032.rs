//! IPv6 DHT extensions and cross-family bootstrap (BEP 32).

use super::{
    bep_0005::{
        node::{DhtHandle, DhtNode},
        rpc::CompactNodeInfo,
    },
    bep_0007::AnnounceSources,
    bep_0024::PublicAddress,
    bep_0029::UtpPort,
    bep_0045::ListenerSet,
};
use anyhow::{Result, bail, ensure};
use serde_bencode::value::Value;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// BEP 32 permits larger incoming packets but caps outgoing KRPC.
pub(crate) const MAX_PAYLOAD: usize = 1024;

/// One explicit opt-in per address. Bind only after the peer listener has
/// selected its actual port, so uTP can share it with KRPC.
pub struct DhtBindings(Vec<SocketAddr>);

impl TryFrom<Vec<SocketAddr>> for DhtBindings {
    type Error = anyhow::Error;

    fn try_from(addresses: Vec<SocketAddr>) -> Result<Self> {
        addresses
            .iter()
            .try_fold(ListenerSet::default(), ListenerSet::including)?;
        Ok(Self(addresses))
    }
}

impl DhtBindings {
    /// Prefer a stable global IPv6 address. Teredo is the last choice.
    fn preferred(addresses: impl Iterator<Item = IpAddr>) -> Option<IpAddr> {
        let teredo =
            |ip: &IpAddr| matches!(ip,IpAddr::V6(addr) if addr.segments()[..2]==[0x2001,0]);
        addresses
            .filter(|addr| {
                addr.is_ipv6() && (PublicAddress::try_from(*addr).is_ok() || teredo(addr))
            })
            .min_by_key(teredo)
    }

    pub async fn open(
        self,
        listener: &TcpListener,
        utp: bool,
        cancel: CancellationToken,
    ) -> Result<(Option<UtpPort>, Option<DhtHandle>)> {
        self.open_with_mode(listener, utp, Default::default(), cancel)
            .await
    }

    pub async fn open_with_mode(
        mut self,
        listener: &TcpListener,
        utp: bool,
        mode: crate::bep::bep_0043::DhtMode,
        cancel: CancellationToken,
    ) -> Result<(Option<UtpPort>, Option<DhtHandle>)> {
        let peer = listener.local_addr()?;
        for addr in &mut self.0 {
            // Preserve a requested shared socket. A fixed TCP source also
            // fixes the DHT address used to announce the peer listener.
            if addr.ip().is_unspecified() && !(utp && *addr == peer) {
                if peer.is_ipv6() == addr.is_ipv6() && !peer.ip().is_unspecified() {
                    addr.set_ip(peer.ip());
                } else if addr.ip() == Ipv6Addr::UNSPECIFIED
                    && let Ok(interfaces) = if_addrs::get_if_addrs()
                    && let Some(ip) =
                        Self::preferred(interfaces.iter().map(|interface| interface.ip()))
                {
                    addr.set_ip(ip);
                }
            }
        }
        let (port, sockets) =
            UtpPort::bind_all(utp.then_some(peer), &self.0, cancel.clone()).await?;
        let dht = match DhtNode::start_all_with_mode(sockets, mode, cancel)? {
            Some(node) => Some(node.for_listener(AnnounceSources::for_listener(listener, &[])?)),
            None => None,
        };
        Ok((port, dht))
    }

    /// Best-effort default DHT binding when the user did not pass explicit
    /// `--dht-listen` sockets. Tolerates a missing address family (for example
    /// IPv4-only hosts) while still surfacing uTP bind errors when requested.
    pub async fn open_default_with_mode(
        listener: &TcpListener,
        utp: bool,
        mode: crate::bep::bep_0043::DhtMode,
        cancel: CancellationToken,
    ) -> Result<(Option<UtpPort>, Option<DhtHandle>)> {
        let peer = listener.local_addr()?;
        let candidates: Vec<SocketAddr> = if peer.ip().is_unspecified() {
            vec![
                SocketAddr::from(([0, 0, 0, 0], peer.port())),
                SocketAddr::from((Ipv6Addr::UNSPECIFIED, peer.port())),
            ]
        } else {
            vec![peer]
        };
        if let Ok(result) = Self(candidates.clone())
            .open_with_mode(listener, utp, mode, cancel.clone())
            .await
        {
            return Ok(result);
        }
        // Fallback: try each family individually (e.g. IPv4-only host where IPv6
        // bind fails or port collision on one family).
        for candidate in &candidates {
            if let Ok(result) = Self(vec![*candidate])
                .open_with_mode(listener, utp, mode, cancel.clone())
                .await
            {
                return Ok(result);
            }
        }
        log::warn!("default DHT binding unavailable on {peer}; continuing without DHT");
        Self(Vec::new())
            .open_with_mode(listener, utp, mode, cancel)
            .await
    }
}

/// Absent means the family of the request. An explicit list with only
/// unrecognized flags requests no known family. Keep unknown bytes opaque.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Want(Option<Vec<Vec<u8>>>);

impl TryFrom<Option<&Value>> for Want {
    type Error = anyhow::Error;
    fn try_from(value: Option<&Value>) -> Result<Self> {
        let Some(value) = value else {
            return Ok(Self::default());
        };
        let Value::List(flags) = value else {
            bail!("want must be a list")
        };
        ensure!(!flags.is_empty(), "want cannot be empty");
        let flags = flags
            .iter()
            .map(|flag| match flag {
                Value::Bytes(bytes) => Ok(bytes.clone()),
                _ => bail!("want flag must be bytes"),
            })
            .collect::<Result<_>>()?;
        Ok(Self(Some(flags)))
    }
}

impl Want {
    pub(crate) fn both() -> Self {
        Self(Some(vec![b"n4".to_vec(), b"n6".to_vec()]))
    }

    pub(crate) fn insert(&self, args: &mut HashMap<Vec<u8>, Value>) {
        if let Some(flags) = &self.0 {
            args.insert(
                b"want".to_vec(),
                Value::List(flags.iter().cloned().map(Value::Bytes).collect()),
            );
        }
    }

    pub(crate) fn requests(&self, via: SocketAddr, ipv6: bool) -> bool {
        match &self.0 {
            None => via.is_ipv6() == ipv6,
            Some(flags) => flags
                .iter()
                .any(|flag| flag == if ipv6 { b"n6" } else { b"n4" }),
        }
    }

    pub(crate) fn referrals(
        &self,
        via: SocketAddr,
        closest: impl Fn(bool) -> Vec<CompactNodeInfo>,
    ) -> Referrals {
        Referrals {
            nodes: self.requests(via, false).then(|| closest(false)),
            nodes6: self.requests(via, true).then(|| closest(true)),
        }
    }
}

/// Presence matters even for zero contacts. Each list has one wire width.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Referrals {
    nodes: Option<Vec<CompactNodeInfo>>,
    nodes6: Option<Vec<CompactNodeInfo>>,
}

impl TryFrom<&HashMap<Vec<u8>, Value>> for Referrals {
    type Error = anyhow::Error;
    fn try_from(body: &HashMap<Vec<u8>, Value>) -> Result<Self> {
        let decode = |key: &[u8], width| match body.get(key) {
            None => Ok(None),
            Some(Value::Bytes(bytes)) => {
                ensure!(bytes.len() % width == 0, "misaligned compact DHT nodes");
                Ok(Some(
                    bytes
                        .chunks_exact(width)
                        .map(CompactNodeInfo::decode)
                        .collect::<Result<_>>()?,
                ))
            }
            _ => bail!("packed DHT nodes must be bytes"),
        };
        Ok(Self {
            nodes: decode(b"nodes", 26)?,
            nodes6: decode(b"nodes6", 38)?,
        })
    }
}

impl Referrals {
    pub(crate) fn insert(&self, body: &mut HashMap<Vec<u8>, Value>) {
        for (key, list) in [
            (b"nodes".as_slice(), &self.nodes),
            (b"nodes6", &self.nodes6),
        ] {
            if let Some(list) = list {
                body.insert(
                    key.to_vec(),
                    Value::Bytes(list.iter().flat_map(CompactNodeInfo::encode).collect()),
                );
            }
        }
    }

    pub(crate) fn present(&self) -> bool {
        self.nodes.is_some() || self.nodes6.is_some()
    }

    pub(crate) fn contacts(&self, ipv6: bool) -> &[CompactNodeInfo] {
        let list = if ipv6 { &self.nodes6 } else { &self.nodes };
        list.as_deref().unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn v4(nodes: Vec<CompactNodeInfo>) -> Self {
        Self {
            nodes: Some(nodes),
            nodes6: None,
        }
    }
}

#[cfg(test)]
mod tests;
