//! One actor owns one connection in both directions. Its bounded duplex
//! stream isolates a slow application reader from all other UDP peers.
use super::transmit::{MSS, Segment, Transmit};
use super::wire::{Kind, Packet, Receive};
use super::{Datagram, Route};
use bytes::Bytes;
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::mpsc,
    time::{Instant, sleep_until},
};

pub(super) struct Session {
    route: Route,
    packets: mpsc::Receiver<Datagram>,
    remote_id: u16,
    transmit: Transmit,
    receive: Receive,
    reply: u32,
    started: Instant,
    offset: u32,
}

impl Session {
    pub fn new(route: Route, packets: mpsc::Receiver<Datagram>, syn: Option<&Packet>) -> Self {
        let started = Instant::now();
        let offset = rand::random::<u32>();
        let remote_id = syn.map_or_else(|| route.id.wrapping_add(1), |p| p.id);
        Self {
            route,
            packets,
            remote_id,
            transmit: syn.map_or_else(
                || Transmit::starting(1, 0),
                |syn| Transmit::starting(rand::random(), syn.window),
            ),
            receive: Receive::after(syn.map_or(0, |p| p.seq)),
            reply: syn.map_or(0, |p| offset.wrapping_sub(p.timestamp)),
            started,
            offset,
        }
    }

    fn timestamp(&self) -> u32 {
        self.offset
            .wrapping_add(self.started.elapsed().as_micros() as u32)
    }

    async fn send(&self, segment: Segment) -> io::Result<()> {
        let packet = Packet {
            kind: segment.kind,
            seq: segment.seq,
            data: segment.data,
            id: if segment.kind == Kind::Syn {
                self.route.id
            } else {
                self.remote_id
            },
            timestamp: self.timestamp(),
            delay: self.reply,
            window: self.receive.credit(),
            ack: self.receive.acknowledgment(),
            // Standalone ACKs carry the mask. A retransmitted DATA
            // datagram retains its payload and stays below the IPv6 MTU.
            sack: if segment.kind == Kind::State {
                self.receive.mask()
            } else {
                Bytes::new()
            },
        };
        self.route.send(packet).await
    }

    pub async fn accept(&self) -> io::Result<()> {
        self.send(self.transmit.state()).await
    }

    pub async fn connect(&mut self) -> io::Result<()> {
        let syn = self
            .transmit
            .prepare(Kind::Syn, Bytes::new(), Instant::now());
        self.send(syn).await?;
        loop {
            tokio::select! {
                Some(Datagram{packet,..})=self.packets.recv() => {
                    if packet.kind==Kind::Reset {return Err(io::ErrorKind::ConnectionRefused.into())}
                    if packet.ack!=1 || !matches!(packet.kind,Kind::State|Kind::Data) {continue}
                    // ST_STATE has no payload. Its sequence number belongs to
                    // the first DATA packet, as in libtorrent and libutp.
                    self.receive = Receive::after(packet.seq.wrapping_sub(1));
                    return self.handle(packet).await
                }
                _ = sleep_until(self.transmit.deadline(self.started)) => {
                    if let Some(syn)=self.transmit.timeout(Instant::now())? {self.send(syn).await?}
                }
            }
        }
    }

    async fn handle(&mut self, packet: Packet) -> io::Result<()> {
        self.reply = self.timestamp().wrapping_sub(packet.timestamp);
        match packet.kind {
            Kind::Reset => return Err(io::ErrorKind::ConnectionReset.into()),
            Kind::Syn => {
                // The original handshake reply may have been lost.
                if packet.id == self.remote_id && packet.seq == self.receive.acknowledgment() {
                    self.accept().await?;
                }
                return Ok(());
            }
            _ => {}
        }
        for segment in self.transmit.acknowledge(&packet, Instant::now())? {
            self.send(segment).await?;
        }
        if matches!(packet.kind, Kind::Data | Kind::Fin) {
            self.receive.accept(&packet);
            self.send(self.transmit.state()).await?;
        }
        Ok(())
    }

    pub async fn transfer(mut self, driver: super::stream::Driver) -> io::Result<()> {
        let (device, revoked) = driver.split();
        tokio::select! {
           biased;
           _=revoked=>{
               // Do not let an unacknowledged handshake survive a tracker switch.
               let reset = Segment {kind:Kind::Reset,..self.transmit.state()};
               self.send(reset).await
           }
           result=self.drive(device)=>result,
        }
    }

    async fn drive(&mut self, device: DuplexStream) -> io::Result<()> {
        let (mut reader, mut writer) = tokio::io::split(device);
        let mut input = [0; MSS];
        let mut pending = Bytes::new();
        let mut sent_fin = None;
        let mut received_fin = false;
        let mut queued = Instant::now();
        loop {
            if self.receive.finished() && !received_fin {
                writer.shutdown().await?;
                received_fin = true;
            }
            if sent_fin.is_some() && received_fin && self.transmit.idle() {
                return Ok(());
            }

            let credit = self.transmit.budget().min(pending.len());
            if credit > 0 {
                let segment =
                    self.transmit
                        .prepare(Kind::Data, pending.split_to(credit), Instant::now());
                self.send(segment).await?;
                continue;
            }

            tokio::select! {
                Some(Datagram{packet,..})=self.packets.recv() => self.handle(packet).await?,
                count=reader.read(&mut input), if sent_fin.is_none() && pending.is_empty() => {
                    let count=count?;
                    queued=Instant::now();
                    if count==0 {
                        let fin=self.transmit.prepare(Kind::Fin,Bytes::new(),queued);
                        self.send(fin).await?;
                        sent_fin=Some(queued);
                    } else {
                        pending=Bytes::copy_from_slice(&input[..count]);
                    }
                }
                count=writer.write(self.receive.readable()), if !self.receive.readable().is_empty() => {
                    let before=self.receive.credit();
                    self.receive.release(count?);
                    if before<MSS as u32 && self.receive.credit()>=MSS as u32 {
                        self.send(self.transmit.state()).await?;
                    }
                }
                _ = sleep_until(self.transmit.deadline(queued)), if !self.transmit.idle() || !pending.is_empty() => {
                    let now=Instant::now();
                    let segment=if let Some(lost)=self.transmit.timeout(now)? {
                        lost
                    } else {
                        // A window-update ACK may itself be lost. Probe only
                        // on timeout, with at most one byte outstanding.
                        self.transmit.prepare(Kind::Data,pending.split_to(1),now)
                    };
                    self.send(segment).await?;
                }
                _ = sleep_until(sent_fin.unwrap_or(queued)+Duration::from_secs(30)), if sent_fin.is_some() && self.transmit.idle() => return Ok(()),
            }
        }
    }
}
