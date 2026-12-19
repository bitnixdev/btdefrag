//! Raw peer fixtures intentionally do not use the packet codec being tested.
use super::*;
use crate::{
    bep::{bep_0005::node::DhtNode, bep_0027::Discovery, conformance},
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity, outbound::OutboundHandshake},
};
use anyhow::Result;
use serde_json::json;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(8);

fn packet(kind: u8, id: u16, seq: u16, ack: u16, payload: &[u8]) -> Vec<u8> {
    let mut wire = vec![kind, 0];
    wire.extend(id.to_be_bytes());
    wire.extend(0xdead_beefu32.to_be_bytes());
    wire.extend(31u32.to_be_bytes());
    wire.extend(131072u32.to_be_bytes());
    wire.extend(seq.to_be_bytes());
    wire.extend(ack.to_be_bytes());
    wire.extend(payload);
    wire
}

fn pair(bytes: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([bytes[at], bytes[at + 1]])
}

async fn receive(socket: &UdpSocket) -> io::Result<Vec<u8>> {
    let mut wire = vec![0; 4096];
    let size = socket.recv(&mut wire).await?;
    wire.truncate(size);
    Ok(wire)
}

struct Loopback {
    port: UtpPort,
    peer: UdpSocket,
    stop: CancellationToken,
    addr: SocketAddr,
    tcp: TcpListener,
}

impl Loopback {
    async fn on(interface: &str, dht: bool) -> Result<Self> {
        let tcp = TcpListener::bind(interface).await?;
        let addr = tcp.local_addr()?;
        let stop = CancellationToken::new();
        let (port, krpc) = UtpPort::bind(Some(addr), dht.then_some(addr), stop.clone()).await?;
        if let Some(krpc) = krpc {
            let (node, _) = DhtNode::start_with_socket(krpc, stop.clone()).await?;
            assert!(
                matches!(node.port_message(addr.ip()),Some(crate::bep::bep_0003::messages::PeerMessage::Port {port}) if port==addr.port())
            );
            let closed = stop.clone();
            tokio::spawn(async move {
                closed.cancelled().await;
                drop(node);
            });
        }
        let peer = UdpSocket::bind(interface).await?;
        peer.connect(addr).await?;
        Ok(Self {
            port: port.unwrap(),
            peer,
            stop,
            addr,
            tcp,
        })
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.stop.cancel()
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029() -> Result<()> {
    timeout(LIMIT, receive_replays()).await?
}

async fn receive_replays() -> Result<()> {
    for order in [[0, 0, 1, 65535], [65535, 65535, 0, 1], [1, 1, 65535, 0]] {
        let mut fixture = Loopback::on("127.0.0.1:0", false).await?;
        let peer = &fixture.peer;
        let mut trace = vec![json!({"state":{"open":!fixture.port.incoming.is_empty()}})];
        peer.send(&packet(0x41, 65535, 65534, 0, &[])).await?;
        let response = receive(peer).await?;
        let (mut stream, source) = fixture.port.accept().await?;
        let seq = pair(&response, 16);
        let ack = seq.wrapping_sub(1);
        trace.push(json!({"action":"syn","args":[],"state":{
            "open":response[0]==0x21 && source==peer.local_addr()?,
            "ack":pair(&response,18),"return_id":pair(&response,2),
        }}));
        // Correct address but wrong connection ID. Its bytes may not
        // advance this connection or become visible to the caller.
        peer.send(&packet(0x01, 9, 65535, ack, b"X")).await?;
        trace.push(
            json!({"action":"foreign","args":[],"state":{"open":fixture.port.incoming.is_empty()}}),
        );
        let mut delivered = Vec::new();
        let mut eof = false;
        for sequence in order {
            let mut send = match sequence {
                65535 => packet(0x01, 0, sequence, ack, b"A"),
                0 => packet(0x01, 0, sequence, ack, b"B"),
                _ => packet(0x11, 0, sequence, ack, &[]),
            };
            if sequence == 0 {
                // An unknown extension must not appear as application data.
                send[1] = 99;
                send.splice(20..20, [0, 2, 0xef, 0xfd]);
            }
            peer.send(&send).await?;
            let reply = receive(peer).await?;
            assert_eq!(reply[0], 0x21);
            assert_eq!(pair(&reply, 16), seq);
            let mut data = [0; 8];
            while let Ok(result) = timeout(Duration::from_millis(30), stream.read(&mut data)).await
            {
                let n = result?;
                if n == 0 {
                    eof = true;
                    break;
                }
                delivered.extend_from_slice(&data[..n]);
            }
            assert!(b"AB".starts_with(&delivered));
            trace.push(json!({"action":"payload","args":[sequence],"state":{
                "ack":pair(&reply,18),"return_id":pair(&reply,2),
                "sack":reply.get(22).copied().unwrap_or(0),
                "width":reply.get(21).copied().unwrap_or(0),
                "delivered":delivered.len(),"eof":eof,
            }}));
        }
        conformance::trace(29, trace);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029_open() -> Result<()> {
    timeout(LIMIT, opening_replays()).await?
}

async fn opening_replays() -> Result<()> {
    for valid in [true, false] {
        let fixture = Loopback::on("127.0.0.1:0", false).await?;
        let peer = &fixture.peer;
        let routes = SwarmRoutes::default().with_utp(Some(&fixture.port));
        let network = routes.network(SwarmIdentity::new([6; 20], Discovery::TrackerOnly));
        let target = peer.local_addr()?;
        let dial = tokio::spawn(async move {
            OutboundHandshake::new([7; 20], network)
                .dial_utp(target.into(), LIMIT)
                .await
        });
        let mut trace = vec![json!({"state":{"routed":dial.is_finished()}})];
        let syn = receive(peer).await?;
        let id = pair(&syn, 2);
        assert_eq!(&syn[8..12], &[0; 4]);
        let observed = |bytes: &[u8], previous: Option<&[u8]>| {
            json!({
                "kind":bytes[0]>>4,"seq":pair(bytes,16),"offset":pair(bytes,2).wrapping_sub(id),
                "payload":bytes.len()>20, "repeated":previous.is_some_and(|p|p[..4]==bytes[..4] && p[16..]==bytes[16..])
            })
        };
        trace.push(json!({"action":"syn","args":[],"state":observed(&syn,None)}));
        if valid {
            peer.send(&packet(0x21, id, 100, 0, &[])).await?;
            trace.push(json!({"action":"timeout","args":[],"state":observed(&receive(peer).await?,Some(&syn))}));
        }
        peer.send(&packet(0x21, id, 100, 1, &[])).await?;
        let data = receive(peer).await?;
        trace.push(json!({"action":"state","args":[],"state":observed(&data,None)}));
        assert_eq!(data.len(), 88);
        assert_eq!(&data[20..40], b"\x13BitTorrent protocol");
        assert_eq!(&data[48..68], &[6; 20]);
        if valid {
            trace.push(json!({"action":"timeout","args":[],"state":observed(&receive(peer).await?,Some(&data))}));
        }
        let mut handshake = data[20..].to_vec();
        handshake[48..68].fill(8);
        if !valid {
            handshake[28] ^= 1;
        }
        peer.send(&packet(0x01, id, 100, 2, &handshake)).await?;
        let result = dial.await?;
        trace.push(json!({"action":"handshake","args":[valid],"state":{"routed":result.is_ok()}}));
        conformance::trace_model("bep_0029_open", 29, trace);
    }
    Ok(())
}

#[tokio::test]
async fn same_udp_port_dispatches_krpc_and_ignores_invalid_utp() -> Result<()> {
    timeout(LIMIT, async {
        let mut fixture = Loopback::on("127.0.0.1:0", true).await?;
        let peer = &fixture.peer;
        for size in 0..20 {
            peer.send(&packet(0x41, 55, 1, 0, &[])[..size]).await?;
        }
        let mut malformed = packet(0x41, 55, 1, 0, &[]);
        malformed[1] = 1;
        malformed.extend([0, 4, 1]);
        peer.send(&malformed).await?;
        peer.send(&packet(0x42, 55, 1, 0, &[])).await?;
        peer.send(b"d1:ad2:id20:abcdefghijklmnopqrste1:q4:ping1:t2:aa1:y1:qe")
            .await?;
        let reply = receive(peer).await?;
        assert!(reply.windows(6).any(|part| part == b"1:y1:r"));
        assert!(fixture.port.incoming.is_empty());
        peer.send(&packet(0x41, 55, 1, 0, &[])).await?;
        assert_eq!(receive(peer).await?[0], 0x21);
        let (mut stream, source) = fixture.port.accept().await?;
        assert_eq!(source, peer.local_addr()?);
        peer.send(&packet(0x31, 56, 2, 1, &[])).await?;
        assert_eq!(stream.read(&mut [0; 1]).await?, 0);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn simultaneous_opens_and_backpressure_keep_two_streams_distinct() -> Result<()> {
    timeout(LIMIT, async {
        for interface in ["127.0.0.1:0", "[::1]:0"] {
            let mut a = Loopback::on(interface, false).await?;
            let mut b = Loopback::on(interface, false).await?;
            let (mut out_a, mut out_b) = tokio::try_join!(
                a.port.outbound.connect(b.addr),
                b.port.outbound.connect(a.addr)
            )?;
            let (mut in_a, from_b) = a.port.accept().await?;
            let (mut in_b, from_a) = b.port.accept().await?;
            assert_eq!((from_a, from_b), (a.tcp.local_addr()?, b.tcp.local_addr()?));
            let bytes: Vec<u8> = (0..400_123usize)
                .map(|i| (i.wrapping_mul(1009) >> 8) as u8)
                .collect();
            let sent = async {
                out_a.write_all(&bytes).await?;
                out_a.shutdown().await
            };
            let received = async {
                out_b.write_all(b"second connection").await?;
                let mut second = [0; 17];
                in_a.read_exact(&mut second).await?;
                assert_eq!(&second, b"second connection");
                let mut actual = Vec::new();
                in_b.read_to_end(&mut actual).await?;
                assert_eq!(bytes, actual);
                io::Result::Ok(())
            };
            tokio::try_join!(sent, received)?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0029_revoke() -> Result<()> {
    timeout(LIMIT, cancellation()).await?
}

async fn cancellation() -> Result<()> {
    let fixture = Loopback::on("127.0.0.1:0", false).await?;
    let peer = &fixture.peer;
    let routes = SwarmRoutes::default().with_utp(Some(&fixture.port));
    let network = routes.network(SwarmIdentity::new([0x17; 20], Discovery::TrackerOnly));
    let dialer = OutboundHandshake::new([0x28; 20], network);
    let mut dial = Box::pin(dialer.dial_utp(peer.local_addr()?.into(), LIMIT));
    let mut trace = vec![json!({"state":{"routed":!fixture.port.incoming.is_empty()}})];
    let id = tokio::select! {
        result=&mut dial=>anyhow::bail!("handshake unexpectedly finished: {result:?}"),
        id=async {
            let syn=receive(peer).await?;
            let id=pair(&syn,2);
            trace.push(json!({"action":"syn","args":[],"state":{
                "kind":syn[0]>>4,"seq":pair(&syn,16),"payload":syn.len()>20
            }}));
            peer.send(&packet(0x21,id,1703,1,&[])).await?;
            let data=receive(peer).await?;
            trace.push(json!({"action":"state","args":[],"state":{
                "kind":data[0]>>4,"seq":pair(&data,16),"payload":data.len()>20
            }}));
            io::Result::Ok(id)
        }=>id?,
    };
    // Nothing acknowledged the private handshake. A tracker switch
    // drops this future. No payload may be retried in the old scope.
    drop(dial);
    let closing = receive(peer).await?;
    let later = timeout(Duration::from_millis(600), receive(peer)).await;
    let replayed = matches!(later,Ok(Ok(ref bytes)) if bytes[0]==0x01);
    trace.push(json!({"action":"revoke","args":[],"state":{
        "kind":closing[0]>>4,"offset":pair(&closing,2).wrapping_sub(id),
        "payload":closing.len()>20,"repeated":replayed
    }}));
    conformance::trace_model("bep_0029_open", 29, trace);
    Ok(())
}

#[test]
fn selective_ack_words_span_the_sequence_ring_and_bound_the_reorder_buffer() {
    for base in [0, 65_530, 65_535u16] {
        for offset in 2..=2_018u16 {
            let mut receiver = wire::Receive::after(base);
            let seq = base.wrapping_add(offset);
            let frame = Packet::decode(&packet(0x01, 4, seq, 7, b"late")).unwrap();
            receiver.accept(&frame);
            receiver.accept(&frame);
            let mask = receiver.mask();
            if offset > 2_017 {
                assert!(mask.is_empty());
                assert_eq!(receiver.credit(), 131072);
            } else {
                let bit = usize::from(offset) - 2;
                assert_eq!(mask.len(), 4 * (bit / 32 + 1));
                assert_eq!(mask[bit / 8], 1 << (bit % 8));
                assert_eq!(mask.iter().filter(|&&byte| byte != 0).count(), 1);
                assert_eq!(receiver.credit(), 131072 - 4);
            }
            assert!(receiver.readable().is_empty());
        }
    }
}

// A completed stream for admission tests. Neither side has a UDP socket.
impl UtpPort {
    pub(crate) fn in_memory(local: SocketAddr) -> (Self, UtpStream) {
        let (calls, _) = mpsc::channel(1);
        let (_, incoming) = mpsc::channel(1);
        let port = Self {
            outbound: UtpOutbound { calls, local },
            incoming,
        };
        (port, UtpStream::channel().0)
    }
}
