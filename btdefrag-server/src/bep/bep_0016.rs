//! BEP 16 initial distribution. A peer may see one new piece at a time.
//! A fresh copy on a different connection is evidence of redistribution.
//! No additional capability or wire extension is required.

use super::{
    bep_0003::{bitfield::Bitfield, messages::PeerMessage},
    bep_0006::{AllowedFastSet, FastExtension},
    bep_0054::DontHave,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;

type Peer = [u8; 20];

/// Per-peer view. A watch channel replaces obsolete offers while a writer is
/// busy. Even an already queued request needs the current, advertised grant.
#[derive(Default)]
pub struct Offers(Option<Selection>);

// Completion belongs to the specific grant that was announced. An
// intervening, unpublished grant can complete while the socket is busy.
#[derive(Default)]
struct Grant {
    completed: Arc<AtomicBool>,
    piece: Option<u32>,
}

struct Selection {
    current: watch::Receiver<Grant>,
    published: Option<(Arc<AtomicBool>, u32)>,
    advertised: Bitfield,
}

impl Selection {
    fn current(&self, piece: u32) -> bool {
        self.current.has_changed().is_ok() && self.current.borrow().piece == Some(piece)
    }
}

impl Offers {
    pub fn initial(&self, fast: &FastExtension, all: &Bitfield) -> Option<PeerMessage> {
        fast.initial(self.advertised(all))
    }

    pub fn withdrawals<'a>(
        &'a self,
        prior: &'a Bitfield,
        available: &'a Bitfield,
    ) -> impl Iterator<Item = DontHave> + 'a {
        self.advertised(prior).withdrawals(available)
    }

    fn advertised<'a>(&'a self, all: &'a Bitfield) -> &'a Bitfield {
        self.0.as_ref().map_or(all, |s| &s.advertised)
    }

    pub fn retire_on_loss(&self, available: &Bitfield, total: u32) -> bool {
        self.0.is_some() && available.count_ones() != total
    }

    pub fn grants(&self, normal: AllowedFastSet) -> AllowedFastSet {
        match self.0 {
            Some(_) => AllowedFastSet::default(),
            None => normal,
        }
    }

    pub fn permits(&self, piece: u32) -> bool {
        self.0
            .as_ref()
            .is_none_or(|s| s.advertised.contains(piece) && s.current(piece))
    }

    pub(crate) fn announced(&self, piece: u32) -> bool {
        self.0
            .as_ref()
            .is_some_and(|s| s.advertised.contains(piece))
    }

    pub(crate) fn retract_before(&mut self, piece: u32) -> Option<DontHave> {
        let s = self.0.as_mut()?;
        let (done, old) = s.published.as_ref()?;
        let old = *old;
        if done.load(Ordering::Acquire) || s.current.borrow().piece != Some(piece) || old == piece {
            return None;
        }
        s.published = None;
        s.advertised.clear(old);
        Some(old.into())
    }

    /// Standard seeding never emits selective HAVE messages.
    pub async fn next(&mut self) -> Result<u32, watch::error::RecvError> {
        let Some(s) = &mut self.0 else {
            return std::future::pending().await;
        };
        loop {
            s.current.changed().await?;
            if let Some(piece_index) = s.current.borrow_and_update().piece {
                return Ok(piece_index);
            }
        }
    }

    /// Call only after checking the latest local disk inventory.
    pub fn reveal(&mut self, piece_index: u32) -> Option<PeerMessage> {
        let s = self.0.as_mut()?;
        let grant = s.current.borrow();
        if grant.piece != Some(piece_index) || s.current.has_changed().is_err() {
            return None;
        }
        s.published = Some((grant.completed.clone(), piece_index));
        s.advertised.mark(piece_index);
        Some(PeerMessage::Have { piece_index })
    }
}

/// Once a block has actually been uploaded we wait for both the recipient's
/// completion and another peer's report. Either report can arrive first.
struct Assignment {
    piece: u32,
    uploaded: bool,
    witnessed: bool,
}

impl Assignment {
    fn completed(&self, known: &Bitfield) -> bool {
        known.contains(self.piece) && (!self.uploaded || self.witnessed)
    }
}

struct Recipient {
    known: Bitfield,
    assignment: Option<Assignment>,
    permission: watch::Sender<Grant>,
}

impl Recipient {
    fn ready(&self) -> bool {
        self.assignment
            .as_ref()
            .is_some_and(|a| a.completed(&self.known))
    }

    fn offer(&mut self, piece: u32) {
        self.assignment = Some(Assignment {
            piece,
            uploaded: false,
            witnessed: false,
        });
        self.permission.send_replace(Grant {
            piece: Some(piece),
            ..Grant::default()
        });
    }

    fn finish(&mut self) {
        self.assignment = None;
        self.permission.send_modify(|grant| {
            grant.completed.store(true, Ordering::Release);
            grant.piece = None;
        });
    }
}

/// The seeding actor owns the campaign and the write end of every grant.
/// Keep unserved peers in arrival order, including those waiting for a
/// different peer to release the last eligible piece.
pub struct SuperSeed {
    pieces: u32,
    sent: Bitfield,
    peers: BTreeMap<Peer, Recipient>,
    waiting: VecDeque<Peer>,
}

impl SuperSeed {
    pub fn activate(requested: bool, pieces: u32, available: &Bitfield) -> Option<Self> {
        (requested && pieces > 0 && available.count_ones() == pieces).then(|| Self {
            pieces,
            sent: Bitfield::empty(pieces),
            peers: BTreeMap::new(),
            waiting: VecDeque::new(),
        })
    }

    pub fn join(&mut self, id: Peer) -> Offers {
        let (permission, current) = watch::channel(Grant::default());
        self.peers.insert(
            id,
            Recipient {
                known: Bitfield::empty(self.pieces),
                assignment: None,
                permission,
            },
        );
        self.waiting.push_back(id);
        self.distribute();
        Offers(Some(Selection {
            current,
            published: None,
            advertised: Bitfield::empty(self.pieces),
        }))
    }

    pub fn leave(&mut self, peer: Peer) {
        self.waiting.retain(|id| *id != peer);
        self.peers.remove(&peer);
        self.distribute();
    }

    pub fn uploaded(&mut self, id: Peer, piece: u32) {
        if let Some(assignment) = self.peers.get_mut(&id).and_then(|p| p.assignment.as_mut())
            && assignment.piece == piece
        {
            assignment.uploaded = true;
            self.sent.mark(piece);
        }
    }

    pub fn have(&mut self, id: Peer, piece: u32) {
        if let Some(peer) = self.peers.get_mut(&id)
            && peer.known.mark(piece)
        {
            self.redistributed(id, |candidate| piece == candidate);
        }
    }

    pub fn inventory(&mut self, id: Peer, pieces: Bitfield) {
        if let Some(peer) = self.peers.get_mut(&id) {
            let previous = std::mem::replace(&mut peer.known, pieces);
            self.redistributed(id, |piece| !previous.contains(piece));
        }
    }

    pub fn withdrawn(&mut self, id: Peer, piece: u32) {
        if let Some(peer) = self.peers.get_mut(&id)
            && peer.known.clear(piece)
        {
            if peer.assignment.as_ref().is_some_and(|a| a.piece == piece) {
                peer.permission
                    .send_modify(|grant| grant.piece = Some(piece));
            } else if peer.assignment.is_none() && !self.waiting.contains(&id) {
                self.waiting.push_back(id);
            }
            self.distribute();
        }
    }

    /// A bitfield already containing the initial offer must not cost the
    /// peer a turn. Reassign it immediately if we have uploaded nothing.
    fn redistributed(&mut self, reporter: Peer, new: impl Fn(u32) -> bool) {
        let holder = self.peers.get(&reporter).expect("live peer");
        let mut witnessed = Vec::new();
        for (&id, peer) in &self.peers {
            if let Some(a) = &peer.assignment
                && id != reporter
                && !a.witnessed
                && new(a.piece)
                && holder.known.contains(a.piece)
            {
                if a.uploaded {
                    witnessed.push(id);
                } else {
                    // The offer just became less scarce. Retry it before
                    // serving waiters so they can take any released piece.
                    self.waiting.push_front(id);
                }
            }
        }
        for id in witnessed {
            if let Some(a) = self.peers.get_mut(&id).and_then(|p| p.assignment.as_mut()) {
                a.witnessed = true;
            }
        }
        for (&id, peer) in &mut self.peers {
            if peer.ready() {
                peer.finish();
                self.waiting.push_back(id);
            } else if id == reporter
                && peer
                    .assignment
                    .as_ref()
                    .is_some_and(|a| peer.known.contains(a.piece))
            {
                peer.permission.send_modify(|grant| grant.piece = None);
            }
        }
        self.distribute();
    }

    /// Prefer unsent pieces, then the fewest independent copies.
    /// The first unsent piece absent from every peer is already optimal.
    fn rarest(&self, candidates: impl Iterator<Item = u32>) -> Option<u32> {
        let mut best = None;
        for piece in candidates {
            let copies = self
                .peers
                .values()
                .filter(|peer| peer.known.contains(piece))
                .count();
            let rank = (self.sent.contains(piece), copies);
            if rank == (false, 0) {
                return Some(piece);
            }
            if best.is_none_or(|(priority, _)| rank < priority) {
                best = Some((rank, piece));
            }
        }
        best.map(|(_, piece)| piece)
    }

    fn distribute(&mut self) {
        if self.waiting.is_empty() {
            return;
        }
        let mut reserved: BTreeSet<_> = self
            .peers
            .values()
            .filter_map(|p| p.assignment.as_ref().map(|a| a.piece))
            .collect();
        for _ in 0..self.waiting.len() {
            let Some(id) = self.waiting.pop_front() else {
                break;
            };
            let Some(peer) = self.peers.get(&id) else {
                continue;
            };
            if peer.known.count_ones() == self.pieces {
                continue;
            }
            let previous = peer.assignment.as_ref().map(|a| a.piece);
            let missing = (0..self.pieces)
                .filter(|piece| !peer.known.contains(*piece) && !reserved.contains(piece));
            // A tie keeps the existing grant. Never announce it twice.
            if let Some(piece) = self.rarest(previous.into_iter().chain(missing)) {
                if previous == Some(piece) {
                    continue;
                }
                if let Some(old) = previous {
                    reserved.remove(&old);
                }
                self.peers.get_mut(&id).expect("live peer").offer(piece);
                reserved.insert(piece);
            } else {
                self.waiting.push_back(id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0004::Capabilities;
    use serde_json::json;
    use tokio::time::{Duration, timeout};

    const A: Peer = [4; 20];
    const B: Peer = [5; 20];
    const C: Peer = [6; 20];

    async fn pump(offers: &mut Offers) -> Option<u32> {
        match timeout(Duration::from_millis(1), offers.next()).await {
            Err(_) => None,
            Ok(Ok(piece)) => {
                assert_eq!(
                    offers.reveal(piece),
                    Some(PeerMessage::Have { piece_index: piece })
                );
                Some(piece)
            }
            other => panic!("unexpected offer {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0016() {
        let bits = Bitfield::complete(2);
        let observed = |offers: &Offers| {
            let visible: Vec<_> = (0..2)
                .filter(|&i| offers.advertised(&bits).contains(i))
                .collect();
            let permitted: Vec<_> = (0..2).filter(|&i| offers.permits(i)).collect();
            json!({"visible":visible,"permitted":permitted})
        };
        // Connect, upload, recipient's completion, independent reports
        // and withdrawals in both arrival orders. Repeated reports never
        // turn a pre-existing copy into a fresh witness. A recipient
        // withdrawing its HAVE (W) can retry only that same piece.
        for events in [
            "UF+", "U+F", "++UF+-+", "UFFF+", "U+-F", "U++-+F", "-UUF+", "+-U+F", "UFWUF+", "UFW+F",
        ] {
            let mut seed = SuperSeed::activate(true, 2, &bits).unwrap();
            let mut first = seed.join(A);
            let mut log = vec![json!({"state":observed(&first)})];
            let _other = seed.join(B);
            seed.inventory(B, Bitfield::from_indices(2, &[1]));
            pump(&mut first).await;
            log.push(json!({"action":"connect","args":[],"state":observed(&first)}));
            for event in events.chars() {
                let (action, args) = match event {
                    'U' => {
                        seed.uploaded(A, 0);
                        ("upload", json!([]))
                    }
                    'F' => {
                        seed.have(A, 0);
                        ("finish", json!([]))
                    }
                    'W' => {
                        seed.withdrawn(A, 0);
                        ("withdraw", json!([]))
                    }
                    '+' => {
                        seed.have(B, 0);
                        ("report", json!([true]))
                    }
                    '-' => {
                        seed.withdrawn(B, 0);
                        ("report", json!([false]))
                    }
                    _ => unreachable!(),
                };
                pump(&mut first).await;
                log.push(json!({"action":action,"args":args,"state":observed(&first)}));
            }
            crate::bep::conformance::trace(16, log);
        }
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "requires spock"]
    async fn spock_bep_0016_inventory() {
        async fn observe(a: &mut Offers, b: &mut Offers) -> serde_json::Value {
            pump(a).await;
            pump(b).await;
            let allowed =
                |offers: &Offers| (0..3).filter(|&i| offers.permits(i)).collect::<Vec<_>>();
            json!({"a":allowed(a), "b":allowed(b)})
        }

        for order in [[(A, 1), (B, 0)], [(B, 0), (A, 1)]] {
            for individual in [false, true] {
                let mut seed = SuperSeed::activate(true, 3, &Bitfield::complete(3)).unwrap();
                let mut a = seed.join(A);
                let mut b = seed.join(B);
                let mut log = vec![json!({"state":observe(&mut a,&mut b).await})];
                for (peer, piece) in order {
                    if individual {
                        seed.have(peer, piece);
                    } else {
                        seed.inventory(peer, Bitfield::from_indices(3, &[piece as i32]));
                    }
                }
                log.push(
                    json!({"action":"inventories","args":[],"state":observe(&mut a,&mut b).await}),
                );
                let grants = [
                    (A, (0..3).find(|&i| a.permits(i)).unwrap()),
                    (B, (0..3).find(|&i| b.permits(i)).unwrap()),
                ];
                for (peer, piece) in grants {
                    seed.uploaded(peer, piece);
                }
                log.push(json!({"action":"upload","args":[],"state":observe(&mut a,&mut b).await}));
                for (peer, piece) in grants {
                    seed.have(peer, piece);
                }
                log.push(json!({"action":"finish","args":[],"state":observe(&mut a,&mut b).await}));
                seed.have(A, 1);
                seed.have(B, 0);
                log.push(json!({"action":"repeat","args":[],"state":observe(&mut a,&mut b).await}));
                if let Some((source, _)) = grants.iter().find(|(_, piece)| *piece == 2) {
                    seed.have(if *source == A { B } else { A }, 2);
                    log.push(
                        json!({"action":"share","args":[],"state":observe(&mut a,&mut b).await}),
                    );
                }
                crate::bep::conformance::trace_model("bep_0016_inventory", 16, log);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn existing_pieces_do_not_waste_a_turn_or_bypass_a_witness() {
        let pieces = Bitfield::complete(5);
        let mut seed = SuperSeed::activate(true, 5, &pieces).unwrap();
        let mut a = seed.join(A);
        let mut b = seed.join(B);
        assert_eq!(pump(&mut a).await, Some(0));
        assert_eq!(pump(&mut b).await, Some(1));
        seed.inventory(A, Bitfield::from_indices(5, &[0, 2]));
        assert!(!a.permits(0));
        assert!(!a.permits(3));
        assert_eq!(pump(&mut a).await, Some(3));
        assert!(a.permits(3));
        // Both alternatives have a pre-existing copy. Keep the grant
        // stable and require a fresh witness even on equal rarity.
        seed.inventory(B, Bitfield::from_indices(5, &[3, 4]));
        assert!(a.permits(3));
        seed.uploaded(A, 3);
        seed.have(A, 3);
        seed.have(B, 3);
        assert_eq!(pump(&mut a).await, None);
        assert!(!a.permits(3));
        seed.withdrawn(B, 3);
        seed.have(B, 3);
        assert_eq!(pump(&mut a).await, Some(4));
        assert!(!a.permits(3));
        assert!(!a.permits(1));
        assert!(a.permits(4));
    }

    #[tokio::test(start_paused = true)]
    async fn oldest_eligible_waiter_receives_released_piece_after_disconnect() {
        let bits = Bitfield::complete(1);
        let mut seed = SuperSeed::activate(true, 1, &bits).unwrap();
        let mut a = seed.join(A);
        let mut b = seed.join(B);
        let mut c = seed.join(C);
        assert_eq!(pump(&mut a).await, Some(0));
        assert_eq!(pump(&mut b).await, None);
        assert_eq!(pump(&mut c).await, None);
        seed.leave(A);
        assert_eq!(pump(&mut b).await, Some(0));
        assert_eq!(pump(&mut c).await, None);
        assert!(!a.permits(0));
        assert!(a.next().await.is_err());
        seed.leave(B);
        assert_eq!(pump(&mut c).await, Some(0));
        assert!(!b.permits(0));
    }

    #[tokio::test(start_paused = true)]
    async fn queued_haves_cannot_outlive_a_grant_and_former_seeds_rejoin_the_queue() {
        let bits = Bitfield::complete(1);
        let mut seed = SuperSeed::activate(true, 1, &bits).unwrap();
        let mut a = seed.join(A);
        let pending = a.next().await.unwrap();
        let mut b = seed.join(B);
        seed.inventory(A, bits);
        assert_eq!(a.reveal(pending), None);
        assert_eq!(pump(&mut b).await, Some(0));
        seed.withdrawn(A, 0);
        assert_eq!(pump(&mut a).await, None);
        seed.leave(B);
        assert_eq!(pump(&mut a).await, Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn rarest_missing_piece_wins_after_all_have_been_uploaded() {
        let bits = Bitfield::complete(4);
        let mut seed = SuperSeed::activate(true, 4, &bits).unwrap();
        for piece in 0..4 {
            let mut offers = seed.join(A);
            assert_eq!(pump(&mut offers).await, Some(piece));
            seed.uploaded(A, piece);
            seed.leave(A);
        }
        let _one = seed.join(A);
        seed.inventory(A, Bitfield::from_indices(4, &[0, 1]));
        let _two = seed.join(B);
        seed.inventory(B, Bitfield::from_indices(4, &[0]));
        let mut c = seed.join(C);
        assert_eq!(pump(&mut c).await, Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn superseed_is_opt_in_for_nonempty_complete_seeds_and_needs_no_extensions() {
        let all = Bitfield::complete(9);
        assert!(SuperSeed::activate(false, 9, &all).is_none());
        assert!(SuperSeed::activate(true, 9, &Bitfield::from_indices(9, &[2, 3])).is_none());
        assert!(SuperSeed::activate(true, 0, &Bitfield::default()).is_none());
        for capabilities in [Capabilities::default(), Capabilities::BASE] {
            let mut seed = SuperSeed::activate(true, 9, &all).unwrap();
            let mut view = seed.join(A);
            let normal = AllowedFastSet::from_pieces(vec![0, 1, 2]);
            let fast = FastExtension::from(capabilities).offering(view.grants(normal));
            assert_eq!(fast.grants().count(), 0);
            assert_eq!(
                view.initial(&fast, &all),
                Some(if capabilities.fast() {
                    PeerMessage::HaveNone
                } else {
                    PeerMessage::Bitfield {
                        bitfield: vec![0, 0],
                    }
                })
            );
            assert!(!view.permits(0));
            assert_eq!(pump(&mut view).await, Some(0));
            assert!(view.permits(0));
            assert!(!view.permits(1));
            assert!(view.retire_on_loss(&Bitfield::empty(9), 9));
            assert!(!Offers::default().retire_on_loss(&Bitfield::empty(9), 9));
            drop(seed);
            assert!(!view.permits(0));
            assert!(view.next().await.is_err());
        }
    }
}
