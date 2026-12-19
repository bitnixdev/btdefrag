//! Select the peer transport before revealing the swarm identity.
//! The winner alone performs the BitTorrent handshake.
use crate::bep::bep_0023::{PeerEndpoint, PeerTarget};
use crate::bep::bep_0029::{UtpOutbound, UtpPort, UtpStream};
use anyhow::{Result, bail};
use std::{io, net::SocketAddr, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::either::Either;

pub(super) type PeerStream = Either<TcpStream, UtpStream>;

#[derive(Clone, Default)]
pub(super) enum Transport {
    #[default]
    Tcp,
    PreferUtp(UtpOutbound),
    Anonymous(crate::bep::bep_0037::AnonymousProxy),
}

impl Transport {
    pub fn new(utp: Option<&UtpPort>) -> Self {
        utp.map_or(Self::Tcp, |port| Self::PreferUtp(port.outbound()))
    }
    pub fn anonymous_mode(&self) -> bool {
        matches!(self, Self::Anonymous(_))
    }
    pub fn utp_addr(&self) -> Option<SocketAddr> {
        match self {
            Self::PreferUtp(dialer) => Some(dialer.local_addr()),
            _ => None,
        }
    }
    pub fn supports_utp(&self) -> bool {
        matches!(self, Self::PreferUtp(_))
    }

    pub async fn utp(&self, addr: SocketAddr) -> io::Result<PeerStream> {
        let Self::PreferUtp(dialer) = self else {
            return Err(io::ErrorKind::Unsupported.into());
        };
        dialer.connect(addr).await.map(Either::Right)
    }

    pub async fn open(&self, target: PeerTarget) -> Result<(PeerEndpoint, PeerStream)> {
        match target {
            PeerTarget::Socket(peer) => {
                let stream = self.connect(*peer.as_ref()).await?;
                Ok((peer, stream))
            }
            PeerTarget::Named(name) => {
                let Self::Anonymous(proxy) = self else {
                    bail!("remote peer name requires SOCKS5");
                };
                let (peer, authority) = name.through((*proxy).into());
                let stream = (*proxy).connect(authority).await.map(Either::Left)?;
                Ok((peer, stream))
            }
        }
    }

    pub async fn connect(&self, addr: SocketAddr) -> io::Result<PeerStream> {
        if let Self::Anonymous(proxy) = self {
            let target = addr.to_string().parse().map_err(io::Error::other)?;
            return proxy.connect(target).await.map(Either::Left);
        }
        let tcp = async { TcpStream::connect(addr).await.map(Either::Left) };
        if !self.supports_utp() {
            return tcp.await;
        }
        let utp = self.utp(addr);
        tokio::pin!(utp);
        tokio::select! {
            result=&mut utp=>return match result {Ok(stream)=>Ok(stream),Err(_)=>tcp.await},
            _=tokio::time::sleep(Duration::from_millis(350))=>{}
        }
        tokio::pin!(tcp);
        tokio::select! {
            result=&mut utp=>match result {Ok(stream)=>Ok(stream),Err(_)=>tcp.await},
            result=&mut tcp=>match result {Ok(stream)=>Ok(stream),Err(_)=>utp.await},
        }
    }
}

pub(super) struct ListeningSockets {
    tcp: TcpListener,
    utp: Option<UtpPort>,
}

impl ListeningSockets {
    pub(super) fn new(tcp: TcpListener) -> Self {
        Self { tcp, utp: None }
    }

    pub(super) fn with_utp(self, utp: Option<UtpPort>) -> Self {
        Self { utp, ..self }
    }

    pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp.local_addr()
    }

    pub(super) async fn accept(&mut self) -> io::Result<(PeerStream, SocketAddr)> {
        let tcp = async {
            self.tcp
                .accept()
                .await
                .map(|(stream, addr)| (Either::Left(stream), addr))
        };
        if let Some(port) = self.utp.as_mut() {
            tokio::select! {
                next=tcp=>next,
                udp=port.accept()=>udp.map(|(stream,addr)|(Either::Right(stream),addr)),
            }
        } else {
            tcp.await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{bep_0023::TrackerPeers, bep_0027::Discovery};
    use crate::swarm::{
        inbound::{InboundPeers, SwarmRoutes},
        network::SwarmIdentity,
        outbound::OutboundHandshake,
    };
    use anyhow::Result;
    use serde_bencode::value::Value;
    use std::collections::HashMap;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::mpsc,
        time::timeout,
    };
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn bep_0029_negotiates_registered_swarm_and_tracker_identity_with_tcp_fallback()
    -> Result<()> {
        timeout(Duration::from_secs(5), async {
            for serving_udp in [true, false] {
                let stop = CancellationToken::new();
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let addr = listener.local_addr()?;
                let (service, _) =
                    UtpPort::bind(serving_udp.then_some(addr), None, stop.clone()).await?;
                let routes = SwarmRoutes::default().with_utp(service.as_ref());
                let identity = SwarmIdentity::new([13; 20], Discovery::Public);
                let (queue, mut peers) = mpsc::channel(4);
                routes
                    .register(&routes.network(identity.clone()), &queue, true)
                    .await;
                let accept =
                    InboundPeers::new(listener, [14; 20], routes, stop.clone()).with_utp(service);
                let serving = tokio::spawn(accept.run());
                let (caller, _) =
                    UtpPort::bind(Some("127.0.0.1:0".parse()?), None, stop.clone()).await?;
                let network = SwarmRoutes::default()
                    .with_utp(caller.as_ref())
                    .network(identity);
                let dialer = OutboundHandshake::new([15; 20], network);
                let wait = Duration::from_secs(2);
                let outgoing = dialer.connect(addr, wait).await?;
                let incoming = peers.recv().await.unwrap();
                assert_eq!(outgoing.is_utp(), serving_udp);
                assert_eq!(incoming.is_utp(), serving_udp);
                let (mut a, _, remote, _) = outgoing.admit::<()>(&HashMap::new()).unwrap();
                let (mut b, _, local, _) = incoming.admit::<()>(&HashMap::new()).unwrap();
                assert_eq!(remote, [14; 20]);
                assert_eq!(local, [15; 20]);
                a.write_all(b"verified transport").await?;
                let mut bytes = [0; 18];
                b.read_exact(&mut bytes).await?;
                assert_eq!(&bytes, b"verified transport");
                if serving_udp {
                    let report = Value::Dict(HashMap::from([
                        (
                            b"ip".to_vec(),
                            Value::Bytes(addr.ip().to_string().into_bytes()),
                        ),
                        (b"port".to_vec(), Value::Int(i64::from(addr.port()))),
                        (b"peer id".to_vec(), Value::Bytes(vec![16; 20])),
                    ]));
                    let (_, identities) =
                        TrackerPeers::try_from((Some(Value::List(vec![report])), None))?
                            .resolve()
                            .await;
                    let mismatch = dialer
                        .dial_utp(identities.endpoint(addr), wait)
                        .await
                        .unwrap_err();
                    assert!(mismatch.to_string().contains("tracker peer ID mismatch"));
                }
                stop.cancel();
                serving.await??;
            }
            Ok(())
        })
        .await?
    }
}
