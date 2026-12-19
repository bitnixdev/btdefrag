//! One UDP receiver per bound socket. A shared reader gets only its
//! protocol's datagrams. Outbound traffic retains the same source port.
use bytes::Bytes;
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{net::UdpSocket, sync::mpsc};

#[derive(Clone)]
pub(crate) struct Endpoint {
    socket: Arc<UdpSocket>,
    local: SocketAddr,
}

impl Endpoint {
    pub(crate) fn new(socket: Arc<UdpSocket>, local: SocketAddr) -> Self {
        Self { socket, local }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }
    pub fn covers(&self, addr: SocketAddr) -> io::Result<bool> {
        if self.local == addr {
            return Ok(true);
        }
        Ok(self.local.port() == addr.port()
            && self.local.ip().is_unspecified()
            && addr.ip().is_unspecified()
            && self.local.is_ipv6()
            && addr.is_ipv4()
            && !socket2::SockRef::from(self.socket.as_ref()).only_v6()?)
    }

    pub async fn send_to(&self, data: &[u8], to: SocketAddr) -> io::Result<usize> {
        let to = match to {
            SocketAddr::V4(v4) if self.local.is_ipv6() => {
                SocketAddr::new(v4.ip().to_ipv6_mapped().into(), v4.port())
            }
            _ => to,
        };
        self.socket.send_to(data, to).await
    }

    pub async fn recv_from(&self, data: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let (size, mut remote) = self.socket.recv_from(data).await?;
        remote.set_ip(remote.ip().to_canonical());
        Ok((size, remote))
    }
}

pub struct Datagrams {
    local: SocketAddr,
    endpoint: Endpoint,
    incoming: Option<mpsc::Receiver<(Bytes, SocketAddr)>>,
}

impl TryFrom<UdpSocket> for Endpoint {
    type Error = io::Error;
    fn try_from(socket: UdpSocket) -> io::Result<Self> {
        let local = socket.local_addr()?;
        Ok(Self::new(Arc::new(socket), local))
    }
}

impl TryFrom<UdpSocket> for Datagrams {
    type Error = io::Error;
    fn try_from(socket: UdpSocket) -> io::Result<Self> {
        let endpoint = Endpoint::try_from(socket)?;
        Ok(Self {
            local: endpoint.local_addr(),
            endpoint,
            incoming: None,
        })
    }
}

impl Datagrams {
    pub(crate) fn shared(
        endpoint: Endpoint,
        local: SocketAddr,
        incoming: mpsc::Receiver<(Bytes, SocketAddr)>,
    ) -> Self {
        Self {
            endpoint,
            local,
            incoming: Some(incoming),
        }
    }

    /// The requested family may differ from the dual-stack uTP socket.
    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// A standalone wildcard v6 socket must leave the IPv4 port available.
    pub(crate) fn bind(local: SocketAddr) -> io::Result<Self> {
        let socket = socket2::Socket::new(
            socket2::Domain::for_address(local),
            socket2::Type::DGRAM,
            None,
        )?;
        if local.is_ipv6() {
            socket.set_only_v6(true)?
        }
        socket.set_nonblocking(true)?;
        socket.bind(&local.into())?;
        Self::try_from(UdpSocket::from_std(socket.into())?)
    }

    pub(crate) async fn send_to(
        &self,
        bytes: &[u8],
        to: impl Into<SocketAddr>,
    ) -> io::Result<usize> {
        self.endpoint.send_to(bytes, to.into()).await
    }

    pub(crate) async fn recv_from(&mut self, output: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        if let Some(packets) = &mut self.incoming {
            let (bytes, source) = packets.recv().await.ok_or(io::ErrorKind::BrokenPipe)?;
            let count = bytes.len().min(output.len());
            output[..count].copy_from_slice(&bytes[..count]);
            Ok((count, source))
        } else {
            self.endpoint.recv_from(output).await
        }
    }
}
