//! One pair of sockets per eligible interface and address family.
//! A separate outbound socket pins the source IP even when several
//! interfaces subscribe to the same group on port 6771.
use super::{Hash, PORT, RECEIVE_LIMIT, Service, V4, V6};
use crate::bep::bep_0007::AnnounceSources;
use anyhow::{Context, Result};
use socket2::{Domain, Socket, Type};
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use tokio::net::{TcpListener, UdpSocket};

pub(super) struct Link {
    pub(super) destination: SocketAddr,
    pub(super) inbound: UdpSocket,
    pub(super) outbound: UdpSocket,
}

impl Link {
    pub(super) fn join(listener: &TcpListener) -> Result<(Vec<Self>, HashSet<IpAddr>)> {
        let families = AnnounceSources::for_listener(listener, &[])?;
        let bound = listener.local_addr()?;
        let mut links = Vec::new();
        let mut addresses = HashSet::new();
        let mut used = HashSet::new();
        for interface in if_addrs::get_if_addrs()? {
            let addr = interface.ip();
            addresses.insert(addr);
            let eligible = (&families).into_iter().any(|family| {
                family == addr
                    || (family.is_unspecified()
                        && family.is_ipv4() == addr.is_ipv4()
                        && !interface.is_loopback()
                        && !interface.is_p2p())
            });
            let key = (interface.name.clone(), addr.is_ipv6());
            if !eligible
                || !interface.is_oper_up()
                || matches!(bound,SocketAddr::V6(v) if v.scope_id()!=0 && Some(v.scope_id())!=interface.index)
                || used.contains(&key)
            {
                continue;
            }
            match Self::subscribe(addr, interface.index) {
                Ok(link) => {
                    used.insert(key);
                    links.push(link);
                }
                Err(error) => {
                    log::warn!("cannot join local discovery on {}: {error}", interface.name)
                }
            }
        }
        Ok((links, addresses))
    }

    fn group(ip: IpAddr) -> SocketAddr {
        if ip.is_ipv4() {
            SocketAddr::from((V4, PORT))
        } else {
            SocketAddr::from((V6, PORT))
        }
    }

    fn subscribe(ip: IpAddr, index: Option<u32>) -> Result<Self> {
        let group = Self::group(ip);
        let domain = Domain::for_address(group);
        let inbound = Socket::new(domain, Type::DGRAM, None)?;
        let outbound = Socket::new(domain, Type::DGRAM, None)?;
        inbound.set_reuse_address(true)?;
        #[cfg(any(
            target_vendor = "apple",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        ))]
        inbound.set_reuse_port(true)?;
        if ip.is_ipv6() {
            inbound.set_only_v6(true)?;
        }
        // Unix can bind specifically to the group, excluding unicast.
        #[cfg(not(windows))]
        inbound.bind(&group.into())?;
        #[cfg(windows)]
        {
            let any = if ip.is_ipv4() {
                IpAddr::from([0; 4])
            } else {
                IpAddr::from([0; 16])
            };
            inbound.bind(&SocketAddr::new(any, PORT).into())?;
        }
        let mut local = SocketAddr::new(ip, 0);
        let mut destination = group;
        match ip {
            IpAddr::V4(ip) => {
                #[cfg(target_os = "linux")]
                inbound.set_multicast_all_v4(false)?;
                inbound.join_multicast_v4(&V4, &ip)?;
                outbound.set_multicast_if_v4(&ip)?;
                outbound.set_multicast_ttl_v4(2)?;
            }
            IpAddr::V6(ip) => {
                let index = index
                    .filter(|i| *i != 0)
                    .context("no IPv6 interface index")?;
                if ip.is_unicast_link_local()
                    && let SocketAddr::V6(addr) = &mut local
                {
                    addr.set_scope_id(index);
                }
                if let SocketAddr::V6(addr) = &mut destination {
                    addr.set_scope_id(index);
                }
                #[cfg(target_os = "linux")]
                inbound.set_multicast_all_v6(false)?;
                inbound.join_multicast_v6(&V6, index)?;
                outbound.set_multicast_if_v6(index)?;
                outbound.set_multicast_hops_v6(2)?;
            }
        }
        outbound.bind(&local.into())?;
        inbound.set_nonblocking(true)?;
        outbound.set_nonblocking(true)?;
        Ok(Self {
            destination,
            inbound: UdpSocket::from_std(inbound.into())?,
            outbound: UdpSocket::from_std(outbound.into())?,
        })
    }

    pub(super) async fn send(&self, service: &Service, topics: &[Hash]) -> Result<()> {
        let message = service.message(Self::group(self.destination.ip()), topics);
        self.outbound
            .send_to(message.as_bytes(), self.destination)
            .await?;
        Ok(())
    }

    pub(super) async fn listen(&self, service: &Service) -> Result<()> {
        let mut bytes = [0; RECEIVE_LIMIT + 1];
        loop {
            self.receive(service, &mut bytes).await?;
        }
    }

    pub(super) async fn receive(
        &self,
        service: &Service,
        bytes: &mut [u8; RECEIVE_LIMIT + 1],
    ) -> Result<()> {
        let (size, remote) = self.inbound.recv_from(bytes).await?;
        service.receive(Self::group(self.destination.ip()), remote, &bytes[..size]);
        Ok(())
    }
}
