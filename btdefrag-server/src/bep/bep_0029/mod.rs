//! BEP 29. One UDP port demultiplexes by remote endpoint and receive
//! connection ID. Each connection, including simultaneous opens, owns
//! independent sequence spaces, flow control, timeouts and shutdown.
mod session;
mod stream;
pub(crate) use stream::UtpStream;
mod transmit;
mod wire;

use crate::protocol::datagram::{Datagrams, Endpoint};
use bytes::Bytes;
use session::Session;
use std::{collections::HashMap, io, net::SocketAddr, sync::Arc};
use tokio::{
    net::UdpSocket,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use wire::{Kind, Packet};

const CONNECTIONS: usize = 256;
const BUFFER: usize = 64 * 1024;
type Reply = oneshot::Sender<io::Result<UtpStream>>;
type Key = (SocketAddr, u16);

#[derive(Clone)]
pub struct UtpOutbound {
    calls: mpsc::Sender<(SocketAddr, Reply)>,
    local: SocketAddr,
}

impl UtpOutbound {
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }
    pub(crate) async fn connect(&self, mut peer: SocketAddr) -> io::Result<UtpStream> {
        peer.set_ip(peer.ip().to_canonical());
        let (send, reply) = oneshot::channel();
        self.calls
            .send((peer, send))
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        reply.await.map_err(|_| io::ErrorKind::BrokenPipe)?
    }
}

pub struct UtpPort {
    outbound: UtpOutbound,
    incoming: mpsc::Receiver<(UtpStream, SocketAddr)>,
}

impl UtpPort {
    /// Only share explicitly overlapping listeners. Never broaden a DHT
    /// bound to a specific interface to a wildcard uTP listener.
    pub async fn bind(
        utp: Option<SocketAddr>,
        dht: Option<SocketAddr>,
        cancel: CancellationToken,
    ) -> io::Result<(Option<Self>, Option<Datagrams>)> {
        let (listener, mut sockets) = Self::bind_all(utp, dht.as_slice(), cancel).await?;
        Ok((listener, sockets.pop()))
    }

    /// A dual-stack wildcard uTP listener can cover two independent DHTs.
    /// Each family gets only its packets, even if both share the socket.
    pub async fn bind_all(
        utp: Option<SocketAddr>,
        dht: &[SocketAddr],
        cancel: CancellationToken,
    ) -> io::Result<(Option<Self>, Vec<Datagrams>)> {
        let endpoint = match utp {
            Some(addr) => Some(Endpoint::try_from(UdpSocket::bind(addr).await?)?),
            None => None,
        };
        let mut krpc = [None, None];
        let mut sockets = Vec::with_capacity(dht.len());
        for &addr in dht {
            if let Some(port) = &endpoint
                && port.covers(addr)?
            {
                let (tx, rx) = mpsc::channel(128);
                if krpc[usize::from(addr.is_ipv6())].replace(tx).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        "duplicate shared DHT binding",
                    ));
                }
                sockets.push(Datagrams::shared(port.clone(), addr, rx));
            } else {
                sockets.push(Datagrams::bind(addr)?);
            }
        }
        let listener = endpoint.map(|socket| {
            let (dialer, calls) = mpsc::channel(64);
            let (accepted, incoming) = mpsc::channel(64);
            let local = socket.local_addr();
            let dispatcher = UtpSessions {
                socket,
                krpc,
                accepted,
                sessions: HashMap::new(),
                tasks: JoinSet::new(),
                memory: Arc::new(Semaphore::new(8 * 1024 * 1024)),
            };
            tokio::spawn(dispatcher.run(calls, cancel));
            Self {
                outbound: UtpOutbound {
                    calls: dialer,
                    local,
                },
                incoming,
            }
        });
        Ok((listener, sockets))
    }

    pub fn outbound(&self) -> UtpOutbound {
        self.outbound.clone()
    }

    pub(crate) async fn accept(&mut self) -> io::Result<(UtpStream, SocketAddr)> {
        self.incoming
            .recv()
            .await
            .ok_or_else(|| io::ErrorKind::BrokenPipe.into())
    }
}

struct Route {
    socket: Endpoint,
    peer: SocketAddr,
    id: u16,
}

impl Route {
    async fn send(&self, packet: Packet) -> io::Result<()> {
        self.socket
            .send_to(&packet.encode(), self.peer)
            .await
            .map(|_| ())
    }
}

struct Datagram {
    packet: Packet,
    _permit: OwnedSemaphorePermit,
}

struct UtpSessions {
    socket: Endpoint,
    krpc: [Option<mpsc::Sender<(Bytes, SocketAddr)>>; 2],
    accepted: mpsc::Sender<(UtpStream, SocketAddr)>,
    sessions: HashMap<Key, mpsc::Sender<Datagram>>,
    tasks: JoinSet<Key>,
    memory: Arc<Semaphore>,
}

impl UtpSessions {
    async fn run(
        mut self,
        mut calls: mpsc::Receiver<(SocketAddr, Reply)>,
        cancel: CancellationToken,
    ) {
        let mut buffer = vec![0; 65536];
        loop {
            tokio::select! {
                _=cancel.cancelled()=>return,
                result=self.socket.recv_from(&mut buffer)=>match result {
                    Ok((size,peer))=> self.receive(peer,&buffer[..size]),
                    Err(error)=>log::warn!("uTP receive failed: {error}"),
                },
                Some((peer,reply))=calls.recv()=>self.connect(peer,reply),
                Some(result)=self.tasks.join_next()=>match result {
                    Ok(key)=>{self.sessions.remove(&key);},
                    Err(error)=>{
                        log::warn!("uTP task failed: {error}");
                        self.sessions.retain(|_,sender| !sender.is_closed());
                    }
                },
            }
        }
    }

    fn open(&mut self, key: Key, syn: Option<&Packet>) -> Session {
        let (tx, rx) = mpsc::channel(64);
        self.sessions.insert(key, tx);
        Session::new(
            Route {
                socket: self.socket.clone(),
                peer: key.0,
                id: key.1,
            },
            rx,
            syn,
        )
    }

    fn connect(&mut self, peer: SocketAddr, mut reply: Reply) {
        if self.sessions.len() >= CONNECTIONS {
            let _ = reply.send(Err(io::ErrorKind::WouldBlock.into()));
            return;
        }
        let mut id = rand::random::<u16>();
        while self.sessions.contains_key(&(peer, id)) {
            id = id.wrapping_add(1);
        }
        let key = (peer, id);
        let mut session = self.open(key, None);
        self.tasks.spawn(async move {
            let opened = tokio::select! {
                _=reply.closed()=>return key,
                result=session.connect()=>result,
            };
            match opened {
                Ok(()) => {
                    let (stream, device) = UtpStream::channel();
                    if reply.send(Ok(stream)).is_ok() {
                        if let Err(e) = session.transfer(device).await {
                            log::debug!("uTP to {peer} ended: {e}");
                        }
                    }
                }
                Err(error) => {
                    let _ = reply.send(Err(error));
                }
            }
            key
        });
    }

    fn receive(&mut self, peer: SocketAddr, wire: &[u8]) {
        if wire.first() == Some(&b'd') {
            if let Some(krpc) = &self.krpc[usize::from(peer.is_ipv6())] {
                let _ = krpc.try_send((Bytes::copy_from_slice(wire), peer));
            }
            return;
        }
        let Some(packet) = Packet::decode(wire) else {
            return;
        };
        let key = (peer, packet.receive_id());
        if let Some(tx) = self.sessions.get(&key) {
            if let Ok(permit) = self
                .memory
                .clone()
                .try_acquire_many_owned(wire.len() as u32)
            {
                let _ = tx.try_send(Datagram {
                    packet,
                    _permit: permit,
                });
            }
            return;
        }
        if packet.kind != Kind::Syn || self.sessions.len() >= CONNECTIONS {
            return;
        }
        let Ok(slot) = self.accepted.clone().try_reserve_owned() else {
            return;
        };
        let session = self.open(key, Some(&packet));
        self.tasks.spawn(async move {
            if session.accept().await.is_ok() {
                let (stream, device) = UtpStream::channel();
                slot.send((stream, peer));
                if let Err(e) = session.transfer(device).await {
                    log::debug!("uTP from {peer} ended: {e}");
                }
            }
            key
        });
    }
}

#[cfg(test)]
mod tests;
