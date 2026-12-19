//! The send queue retains packet boundaries until cumulative acknowledgement.
//! Selective ACKs release credit once without advancing over a gap.
use super::wire::{Kind, Packet};
use bytes::Bytes;
use std::{collections::VecDeque, io, time::Duration};
use tokio::time::Instant;

pub(super) const MSS: usize = 1200;
const PROBE: usize = 150;
const MAX_WINDOW: usize = 256 * 1024;
const TARGET_US: i64 = 100_000;

struct Ledbat {
    // The peer clock can wrap at any time. Only differences relative
    // to the minimum in a short history are meaningful.
    minima: VecDeque<(Instant, u32)>,
    window: usize,
    rtt_us: Option<u64>,
    deviation_us: u64,
    timeout: Duration,
}

impl Default for Ledbat {
    fn default() -> Self {
        Self {
            minima: VecDeque::new(),
            window: 2 * MSS,
            rtt_us: None,
            deviation_us: 0,
            timeout: Duration::from_secs(1),
        }
    }
}

impl Ledbat {
    fn feedback(&mut self, now: Instant, sample: u32, bytes: usize) {
        while self
            .minima
            .front()
            .is_some_and(|(t, _)| now.duration_since(*t) >= Duration::from_secs(120))
        {
            self.minima.pop_front();
        }
        // One minimum per second keeps the history bounded at any rate.
        if let Some((start, min)) = self.minima.back_mut()
            && now.duration_since(*start) < Duration::from_secs(1)
        {
            if (sample.wrapping_sub(*min) as i32) < 0 {
                *min = sample;
            }
        } else {
            self.minima.push_back((now, sample));
        }
        if bytes == 0 {
            return;
        }
        let delay = self
            .minima
            .iter()
            .map(|(_, base)| i64::from(sample.wrapping_sub(*base) as i32))
            .max()
            .unwrap_or_default();
        let gain =
            (TARGET_US - delay) * MSS as i64 * bytes as i64 / TARGET_US / self.window.max(1) as i64;
        self.window = (self.window as i64 + gain).clamp(0, MAX_WINDOW as i64) as usize;
    }

    fn measured(&mut self, elapsed: Duration) {
        let sample = elapsed.as_micros().min(60_000_000) as u64;
        let smoothed = if let Some(previous) = self.rtt_us {
            self.deviation_us = (3 * self.deviation_us + previous.abs_diff(sample)) / 4;
            (7 * previous + sample) / 8
        } else {
            self.deviation_us = sample / 2;
            sample
        };
        self.rtt_us = Some(smoothed);
        self.timeout = Duration::from_micros(smoothed + 4 * self.deviation_us)
            .clamp(Duration::from_millis(500), Duration::from_secs(60));
    }

    fn backoff(&mut self) {
        self.window = PROBE;
        self.timeout = (self.timeout * 2).min(Duration::from_secs(60));
    }
}

#[derive(Clone)]
pub(super) struct Segment {
    pub seq: u16,
    pub kind: Kind,
    pub data: Bytes,
}

struct Flight {
    segment: Segment,
    sent: Instant,
    attempts: u8,
    sacked: bool,
}

impl Flight {
    fn retry(&mut self, now: Instant) -> io::Result<Segment> {
        if self.attempts >= 6 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.sent = now;
        self.attempts += 1;
        Ok(self.segment.clone())
    }
}

pub(super) struct Transmit {
    next: u16,
    queue: VecDeque<Flight>,
    duplicates: u8,
    in_flight: usize,
    credit: usize,
    delay: Ledbat,
}

impl Transmit {
    pub fn starting(next: u16, window: u32) -> Self {
        Self {
            next,
            queue: VecDeque::new(),
            duplicates: 0,
            in_flight: 0,
            credit: window as usize,
            delay: Ledbat::default(),
        }
    }

    pub fn state(&self) -> Segment {
        Segment {
            seq: self.next,
            kind: Kind::State,
            data: Bytes::new(),
        }
    }

    pub fn prepare(&mut self, kind: Kind, data: Bytes, now: Instant) -> Segment {
        let segment = Segment {
            seq: self.next,
            kind,
            data,
        };
        self.next = self.next.wrapping_add(1);
        self.in_flight += segment.data.len();
        self.queue.push_back(Flight {
            segment: segment.clone(),
            sent: now,
            attempts: 1,
            sacked: false,
        });
        segment
    }

    pub fn budget(&self) -> usize {
        if self.queue.len() >= 2016 {
            return 0;
        }
        self.credit
            .min(self.delay.window)
            .saturating_sub(self.in_flight)
            .min(MSS)
    }

    pub fn idle(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn deadline(&self, since: Instant) -> Instant {
        self.queue.front().map_or(since, |first| first.sent) + self.delay.timeout
    }

    pub fn timeout(&mut self, now: Instant) -> io::Result<Option<Segment>> {
        self.delay.backoff();
        self.queue.front_mut().map(|f| f.retry(now)).transpose()
    }

    pub fn acknowledge(&mut self, reply: &Packet, now: Instant) -> io::Result<Vec<Segment>> {
        let previous = self
            .next
            .wrapping_sub(self.queue.len() as u16)
            .wrapping_sub(1);
        let through = usize::from(reply.ack.wrapping_sub(previous));
        if through > self.queue.len() {
            return Ok(Vec::new());
        }
        self.credit = reply.window as usize;
        if through > 0 {
            self.duplicates = 0;
        } else if !self.idle() && reply.kind == Kind::State {
            self.duplicates = self.duplicates.saturating_add(1);
        }
        let mut bytes = 0;
        let mut later = 0;
        let mut resend = Vec::new();
        for (index, flight) in self.queue.iter_mut().enumerate().rev() {
            if !flight.sacked && (index < through || reply.acknowledges(flight.segment.seq)) {
                flight.sacked = true;
                bytes += flight.segment.data.len();
                // A selective ACK can release the payload before the gap closes.
                flight.segment.data = Bytes::new();
                if flight.attempts == 1 {
                    self.delay.measured(now.duration_since(flight.sent));
                }
            }
            if flight.sacked {
                later += 1;
            } else if flight.attempts == 1 && (later >= 3 || (index == 0 && self.duplicates >= 3)) {
                resend.push(flight.retry(now)?);
            }
        }
        self.queue.drain(..through);
        while self.queue.front().is_some_and(|flight| flight.sacked) {
            self.queue.pop_front();
        }
        self.in_flight -= bytes;
        if reply.delay != 0 {
            self.delay.feedback(now, reply.delay, bytes)
        }
        if !resend.is_empty() {
            self.delay.window /= 2;
            self.duplicates = 0;
            resend.reverse();
        }
        Ok(resend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn state(ack: u16, mask: u8) -> Packet {
        Packet {
            kind: Kind::State,
            id: 7,
            seq: 1,
            ack,
            timestamp: 12,
            delay: 0,
            window: 9000,
            data: Bytes::new(),
            sack: Bytes::from(vec![mask, 0, 0, 0]),
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0029_loss() -> io::Result<()> {
        let now = Instant::now();
        for input in [&[3][..], &[0, 0, 0], &[1, 1, 2], &[2, 3], &[1, 4]] {
            let mut tx = Transmit::starting(65534, 9000);
            for n in 0..4 {
                tx.prepare(Kind::Data, Bytes::from(vec![n; 600]), now);
            }
            let observe = |tx: &Transmit, retries: &[Segment]| {
                json!({
                    "window":tx.delay.window, "outstanding":tx.in_flight, "retried":!retries.is_empty()
                })
            };
            let mut trace = vec![json!({"state":observe(&tx,&[])})];
            for &count in input {
                let (action, args, retries) = if count == 4 {
                    let limit = tx.deadline(now);
                    let retry = tx.timeout(limit)?.unwrap();
                    ("timeout", vec![], vec![retry])
                } else {
                    let reply = state(65533, (1u8 << count) - 1);
                    (
                        "report",
                        vec![count],
                        tx.acknowledge(&reply, now + Duration::from_millis(35))?,
                    )
                };
                for retry in &retries {
                    assert_eq!(retry.seq, 65534);
                    assert_eq!(&retry.data[..], &[0u8; 600]);
                }
                trace.push(json!({"action":action,"args":args,"state":observe(&tx,&retries)}));
            }
            crate::bep::conformance::trace_model("bep_0029_loss", 29, trace);
        }
        Ok(())
    }

    #[test]
    fn two_minute_delay_floor_tracks_wrapping_clocks_and_yields_to_high_delay() {
        let t = Instant::now();
        let mut delay = Ledbat::default();
        delay.feedback(t, u32::MAX - 49_999, 0);
        let initial = delay.window;
        delay.feedback(t, 50_000, MSS);
        assert_eq!(delay.window, initial);
        delay.feedback(t + Duration::from_secs(119), 150_000, MSS);
        assert!(delay.window < initial);
        let reduced = delay.window;
        delay.feedback(t + Duration::from_secs(120), 150_000, MSS);
        assert!(delay.window > reduced);
    }

    #[test]
    fn retransmitted_packets_do_not_change_rtt_or_release_credit_twice() -> io::Result<()> {
        let now = Instant::now();
        let mut tx = Transmit::starting(65535, 700);
        assert_eq!(tx.budget(), 700);
        tx.prepare(Kind::Data, Bytes::from(vec![1; 700]), now);
        assert_eq!(tx.budget(), 0);
        tx.acknowledge(&state(1, 255), now)?;
        assert_eq!(tx.budget(), 0);
        let first = tx.deadline(now);
        assert_eq!(first - now, Duration::from_secs(1));
        tx.timeout(first)?;
        assert_eq!(tx.deadline(first) - first, Duration::from_secs(2));
        let later = first + Duration::from_millis(55);
        tx.acknowledge(&state(65535, 0), later)?;
        assert_eq!(tx.delay.rtt_us, None);
        assert_eq!(tx.budget(), 150);
        tx.prepare(Kind::Data, Bytes::from(vec![2; 150]), later);
        tx.acknowledge(&state(0, 0), later + Duration::from_millis(130))?;
        assert_eq!(tx.delay.timeout, Duration::from_millis(500));
        assert_eq!(tx.delay.rtt_us, Some(130000));
        Ok(())
    }
}
