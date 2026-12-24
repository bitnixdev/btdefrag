//! Per-connection feedback. Request latency includes the remote queue;
// it is not a transport-level ping.
use super::*;

pub(super) struct Flow {
    interested: bool,
    pub(super) choked: Option<Instant>,
    progress: Instant,
    sample: Instant,
    bytes: u64,
    rate: Option<u64>,
    latency: Option<Duration>,
    window: usize,
    retry: Option<Instant>,
    failures: u32,
    rejects: u64,
    timeouts: u64,
}

impl Flow {
    pub(super) fn new(choked: bool) -> Self {
        let now = Instant::now();
        Self {
            interested: false,
            choked: choked.then_some(now),
            progress: now,
            sample: now,
            bytes: 0,
            rate: None,
            latency: None,
            window: INITIAL_WINDOW,
            retry: None,
            failures: 0,
            rejects: 0,
            timeouts: 0,
        }
    }

    pub(super) fn delivered(&mut self, sent: Instant, length: u32) {
        self.progress = Instant::now();
        self.bytes += u64::from(length);
        let delay = sent.elapsed();
        self.latency = Some(self.latency.map_or(delay, |old| (old * 7 + delay) / 8));
        if self.ready() {
            self.failures = 0;
        }
    }

    fn sample(&mut self, busy: bool) {
        let elapsed = self.sample.elapsed().as_secs_f64();
        if elapsed < 0.5 {
            return;
        }
        self.sample = Instant::now();
        if self.bytes == 0 && !busy {
            return;
        }
        let rate = (std::mem::take(&mut self.bytes) as f64 / elapsed) as u64;
        let rate = self.rate.map_or(rate, |old| (old * 3 + rate) / 4);
        self.rate = Some(rate);
        if self.ready()
            && let Some(latency) = self.latency
        {
            // Keep two response times of work queued, with a floor for
            // short samples and a hard ceiling on unanswered requests.
            let target =
                (rate as f64 * latency.as_secs_f64().max(0.1) * 2.0 / 16384.0).ceil() as usize;
            self.window = target
                .clamp(4, MAX_INFLIGHT_PER_PEER)
                .clamp((self.window / 2).max(2), self.window * 2);
        }
    }

    fn ready(&self) -> bool {
        self.retry.is_none_or(|until| Instant::now() >= until)
    }

    pub(super) fn penalize(&mut self, timed_out: bool) {
        if timed_out {
            self.timeouts += 1;
        } else {
            self.rejects += 1;
        }
        // A batch of rejections is a single congestion signal.
        if self.ready() {
            self.window = (self.window / 2).max(2);
            self.retry = Some(Instant::now() + Duration::from_secs(2 << self.failures.min(4)));
            self.failures = self.failures.saturating_add(1);
        }
    }
}

impl LeechingPeerHandle {
    pub(super) fn capacity(&self) -> usize {
        if !self.flow.ready() {
            return 0;
        }
        self.flow
            .window
            .min(self.request_window)
            .saturating_sub(self.inflight.len())
    }

    fn finish_estimate(&self) -> u64 {
        let rate = self.flow.rate.unwrap_or(1024 * 1024).max(16384);
        (self.inflight.len() as u64 + 1) * 16384 * 1_000_000 / rate
    }

    fn interested(&mut self, wanted: bool) {
        if self.flow.interested == wanted {
            return;
        }
        let command = if wanted {
            PeerCommand::SendInterested
        } else {
            PeerCommand::SendNotInterested
        };
        if self.cmd_tx.try_send(command).is_ok() {
            self.flow.interested = wanted;
        }
    }

    pub(super) fn request(&mut self, block: (u32, u32, u32), raced: bool) -> bool {
        let (index, begin, length) = block;
        if self
            .cmd_tx
            .try_send(PeerCommand::RequestBlock {
                index,
                begin,
                length,
            })
            .is_err()
        {
            return false;
        }
        self.inflight.push(InFlight {
            block,
            sent: Instant::now(),
            raced,
        });
        true
    }
}

#[derive(Debug, Default)]
pub(super) struct DialHistory {
    until: Option<Instant>,
    failures: u32,
    attempts: u64,
}

impl DialHistory {
    pub(super) fn ready(&self) -> bool {
        self.until.is_none_or(|until| Instant::now() >= until)
    }
    fn recent(&self) -> bool {
        self.until
            .is_some_and(|until| until + Duration::from_secs(600) > Instant::now())
    }
    pub(super) fn disconnected(&mut self) {
        self.until = Some(Instant::now() + CONNECT_INTERVAL);
    }
    pub(super) fn finish(&mut self, failed: bool) {
        self.attempts += 1;
        let delay = if failed {
            30 << self.failures.min(4)
        } else {
            30
        };
        self.until = Some(Instant::now() + Duration::from_secs(delay));
        self.failures = if failed {
            self.failures.saturating_add(1)
        } else {
            0
        };
    }
}

impl LeechingSwarm {
    pub(super) fn refresh_interest(&mut self) {
        for id in self.peers.keys().copied().collect::<Vec<_>>() {
            self.refresh_peer(id);
        }
    }

    pub(super) fn refresh_peer(&mut self, id: [u8; 20]) {
        let wanted = self.peer_bitfields.get(&id).is_some_and(|bits| {
            self.demand.borrow().values().any(|needed| {
                bits.as_bytes()
                    .iter()
                    .zip(needed.as_bytes())
                    .any(|(have, want)| have & want != 0)
            })
        });
        if let Some(peer) = self.peers.get_mut(&id) {
            peer.interested(wanted && peer.request_window > 0);
        }
    }

    pub(super) fn best_peer(&self, index: u32, except: Option<[u8; 20]>) -> Option<[u8; 20]> {
        if !self
            .demand
            .borrow()
            .values()
            .any(|bits| bits.contains(index))
        {
            return None;
        }
        self.peers
            .iter()
            .filter(|(id, peer)| {
                Some(**id) != except
                    && peer.flow.interested
                    && peer.capacity() > 0
                    && peer.cmd_tx.capacity() > 0
                    && peer.permits(index)
                    && self.peer_has_piece(id, index)
            })
            .min_by_key(|(_, peer)| (peer.finish_estimate(), peer.suggested != Some(index)))
            .map(|(id, _)| *id)
    }

    pub(super) fn maintain_flow(&mut self) {
        self.refresh_interest();
        for peer in self.peers.values_mut() {
            peer.flow.sample(!peer.inflight.is_empty());
        }
        self.race_tail();
    }

    fn race_tail(&mut self) {
        // Only hedge at the end of selected file work, never during a
        // transient gap in the assembly queue. At most one extra per block.
        if !self.pending_requests.is_empty() {
            return;
        }
        let count: usize = self.peers.values().map(|p| p.inflight.len()).sum();
        if !(1..=16).contains(&count) {
            return;
        }
        let jobs = self.demand.borrow();
        let missing: u64 = jobs.values().map(|bits| u64::from(bits.count_ones())).sum();
        if !(1..=4).contains(&missing) {
            return;
        }
        let mut slow = Vec::new();
        for (id, peer) in &self.peers {
            for (slot, r) in peer.inflight.iter().enumerate() {
                if !r.raced
                    && r.sent.elapsed() >= Duration::from_secs(2)
                    && jobs.values().any(|bits| bits.contains(r.block.0))
                {
                    slow.push((*id, slot, r.block));
                }
            }
        }
        drop(jobs);
        for (id, slot, block) in slow {
            if let Some(other) = self.best_peer(block.0, Some(id))
                && self.peers.get_mut(&other).unwrap().request(block, true)
            {
                self.races.insert(block);
                self.peers.get_mut(&id).unwrap().inflight[slot].raced = true;
            }
        }
    }

    pub(super) fn rotate_idle(&mut self) {
        self.known_peers
            .redial
            .retain(|_, history| history.recent());
        self.known_peers
            .named_redial
            .retain(|_, history| history.recent());
        for peer in self.peers.values() {
            let f = &peer.flow;
            debug!(
                "download peer {} B/s={:?} block_rtt_ms={:?} rejects={} timeouts={} choked_s={:?} outstanding={} window={} reconnects={}",
                peer.addr,
                f.rate,
                f.latency.map(|v| v.as_millis()),
                f.rejects,
                f.timeouts,
                f.choked.map(|t| t.elapsed().as_secs()),
                peer.inflight.len(),
                f.window.min(peer.request_window),
                peer.named
                    .as_ref()
                    .map_or_else(
                        || self.known_peers.redial.get(&peer.addr),
                        |name| self.known_peers.named_redial.get(&name.endpoint_key())
                    )
                    .map_or(0, |h| h.attempts.saturating_sub(1))
            );
        }
        if self.peers.len() != MAX_PEERS {
            return;
        }
        let busy = self.busy_endpoints();
        if !self.known_peers.iter().any(|a| !busy.contains(a))
            && !self.known_peers.names.iter().any(|n| {
                self.known_peers
                    .named_redial
                    .get(&n.endpoint_key())
                    .is_none_or(DialHistory::ready)
            })
            && (!self.network.allows_exchange()
                || self
                    .pex_state
                    .candidates(self.known_peers.iter().chain(&busy), 1)
                    .is_empty())
        {
            return;
        }
        // One replacement per round. Preserve live work and upload slots.
        if let Some(peer) = self
            .peers
            .values()
            .filter(|p| {
                !p.serving
                    && p.inflight.is_empty()
                    && p.flow.progress.elapsed() >= Duration::from_secs(90)
            })
            .min_by_key(|p| p.flow.progress)
        {
            let _ = peer.cmd_tx.try_send(PeerCommand::Shutdown);
        }
    }
}
