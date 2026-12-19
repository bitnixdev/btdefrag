//! BEP 29 network byte order and the extension chain. Sequence numbers
//! and connection IDs live in a 16-bit ring. ACKs do not consume a number.
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Data = 0,
    Fin = 1,
    State = 2,
    Reset = 3,
    Syn = 4,
}

#[derive(Debug, Clone)]
pub(super) struct Packet {
    pub kind: Kind,
    pub id: u16,
    pub timestamp: u32,
    pub delay: u32,
    pub window: u32,
    pub seq: u16,
    pub ack: u16,
    pub sack: Bytes,
    pub data: Bytes,
}

impl Packet {
    pub fn decode(mut wire: &[u8]) -> Option<Self> {
        if wire.len() < 20 {
            return None;
        }
        let kind = match wire.get_u8() {
            0x01 => Kind::Data,
            0x11 => Kind::Fin,
            0x21 => Kind::State,
            0x31 => Kind::Reset,
            0x41 => Kind::Syn,
            _ => return None,
        };
        let mut ext = wire.get_u8();
        let mut packet = Self {
            kind,
            id: wire.get_u16(),
            timestamp: wire.get_u32(),
            delay: wire.get_u32(),
            window: wire.get_u32(),
            seq: wire.get_u16(),
            ack: wire.get_u16(),
            sack: Bytes::new(),
            data: Bytes::new(),
        };
        while ext != 0 {
            let [next, len, rest @ ..] = wire else {
                return None;
            };
            let (body, tail) = rest.split_at_checked(usize::from(*len))?;
            // A few senders use short masks. Their cumulative ACK and data
            // are still meaningful. Only trust a whole number of SACK words.
            if ext == 1 && body.len() >= 4 && body.len().is_multiple_of(4) {
                packet.sack = Bytes::copy_from_slice(body);
            }
            ext = *next;
            wire = tail;
        }
        if (kind == Kind::Data) == wire.is_empty() {
            return None;
        }
        packet.data = Bytes::copy_from_slice(wire);
        Some(packet)
    }

    pub fn encode(&self) -> Bytes {
        let mut wire = BytesMut::with_capacity(26 + self.sack.len() + self.data.len());
        wire.put_u8((self.kind as u8) << 4 | 1);
        wire.put_u8(u8::from(!self.sack.is_empty()));
        wire.put_u16(self.id);
        wire.put_u32(self.timestamp);
        wire.put_u32(self.delay);
        wire.put_u32(self.window);
        wire.put_u16(self.seq);
        wire.put_u16(self.ack);
        if !self.sack.is_empty() {
            wire.put_u8(0);
            wire.put_u8(self.sack.len() as u8);
            wire.extend_from_slice(&self.sack);
        }
        wire.extend_from_slice(&self.data);
        wire.freeze()
    }

    pub fn receive_id(&self) -> u16 {
        self.id.wrapping_add(u16::from(self.kind == Kind::Syn))
    }

    pub fn acknowledges(&self, sequence: u16) -> bool {
        let bit = usize::from(sequence.wrapping_sub(self.ack).wrapping_sub(2));
        self.sack
            .get(bit / 8)
            .is_some_and(|b| b & (1 << (bit % 8)) != 0)
    }
}

// One byte encodes extension length. A mask fits 63 words, starting
// at ack + 2. Bound out-of-order space AND leave room for the missing
// datagram. A peer cannot strand our advertised window by sending gaps.
const MASK_BITS: usize = 252 * 8;
const CAPACITY: usize = 128 * 1024;

pub(super) struct Receive {
    ack: u16,
    end: Option<u16>,
    pending: HashMap<u16, Bytes>,
    ready: BytesMut,
    queued: usize,
}

impl Receive {
    pub fn after(ack: u16) -> Self {
        Self {
            ack,
            end: None,
            pending: HashMap::new(),
            ready: BytesMut::new(),
            queued: 0,
        }
    }

    pub fn accept(&mut self, packet: &Packet) {
        let gap = usize::from(packet.seq.wrapping_sub(self.ack).wrapping_sub(1));
        if gap > MASK_BITS
            || self
                .end
                .is_some_and(|end| gap + 1 >= usize::from(end.wrapping_sub(self.ack)))
        {
            return;
        }
        match packet.kind {
            Kind::Fin if self.end.is_none() => self.end = Some(packet.seq),
            Kind::Data if !self.pending.contains_key(&packet.seq) => {
                let reserve = if gap == 0 { 0 } else { 65536 };
                if self.queued + packet.data.len() + reserve > CAPACITY {
                    return;
                }
                self.queued += packet.data.len();
                self.pending.insert(packet.seq, packet.data.clone());
            }
            _ => return,
        }
        loop {
            let next = self.ack.wrapping_add(1);
            if self.end == Some(next) {
                self.ack = next;
                self.pending.clear();
                self.queued = self.ready.len();
                break;
            }
            let Some(data) = self.pending.remove(&next) else {
                break;
            };
            self.ready.extend_from_slice(&data);
            self.ack = next;
        }
    }

    pub fn acknowledgment(&self) -> u16 {
        self.ack
    }

    pub fn mask(&self) -> Bytes {
        let mut bits = Vec::new();
        for seq in self.pending.keys() {
            let i = usize::from(seq.wrapping_sub(self.ack).wrapping_sub(2));
            if i >= bits.len() * 8 {
                bits.resize(4 * (i / 32 + 1), 0)
            }
            bits[i / 8] |= 1 << (i % 8);
        }
        bits.into()
    }

    pub fn credit(&self) -> u32 {
        (CAPACITY - self.queued) as u32
    }
    pub fn finished(&self) -> bool {
        self.end == Some(self.ack) && self.ready.is_empty()
    }
    pub fn readable(&self) -> &[u8] {
        &self.ready
    }
    pub fn release(&mut self, count: usize) {
        self.ready.advance(count);
        self.queued -= count;
    }
}
