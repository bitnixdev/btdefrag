//! BEP 21 distinguishes peers that stopped downloading from active
//! downloaders with the same availability. It does not change piece ownership.
use crate::bep::{bep_0003::bitfield::Bitfield, bep_0010::PeerExtensionMap};
use crate::tracker::AnnounceEvent;
use anyhow::{Result, ensure};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SeedStatus {
    Downloading,
    Partial,
    Complete,
}

impl SeedStatus {
    /// Only a seeding swarm infers its status from availability. A file can
    /// have no complete pieces of its own when it shares both boundaries.
    pub fn from_bitfield(bits: &Bitfield) -> Self {
        if bits.is_partial() || (!bits.is_empty() && bits.count_ones() == 0) {
            Self::Partial
        } else {
            Self::Complete
        }
    }

    pub fn upload_only(self) -> bool {
        self == Self::Partial
    }

    /// A new tracker receives the same signal as the current tracker. Once
    /// the peer leaves the swarm, BEP 3 withdraws its registration instead.
    pub fn announce(self, event: AnnounceEvent) -> AnnounceEvent {
        match (self, event) {
            (_, AnnounceEvent::Stopped) => AnnounceEvent::Stopped,
            (Self::Partial, _) => AnnounceEvent::Paused,
            _ => event,
        }
    }

    /// A local connection policy (also described by BEP 11). A downloader
    /// can use any partial seed. Two uploaders have no data to request.
    pub fn can_exchange_with(self, peer: &PeerExtensionMap) -> bool {
        self == Self::Downloading || !peer.upload_only()
    }
}

/// BEP 48's incomplete count includes partial seeds. Older trackers and the
/// BEP 15 binary scrape do not supply the optional subset count.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct IncompletePeers {
    incomplete: u64,
    downloaders: Option<u64>,
}

impl TryFrom<(u64, Option<u64>)> for IncompletePeers {
    type Error = anyhow::Error;

    fn try_from((incomplete, downloaders): (u64, Option<u64>)) -> Result<Self> {
        ensure!(
            downloaders.is_none_or(|n| n <= incomplete),
            "downloaders exceeds incomplete"
        );
        Ok(Self {
            incomplete,
            downloaders,
        })
    }
}

impl IncompletePeers {
    pub fn partial_seeds(self) -> Option<u64> {
        self.downloaders.map(|active| self.incomplete - active)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0003::{bencode::Bencoded, messages::PeerMessage};
    use serde_json::json;

    #[test]
    fn only_real_pieces_determine_seed_status() {
        for total in 0..=33 {
            let complete = SeedStatus::from_bitfield(&Bitfield::complete(total));
            assert!(!complete.upload_only());
            assert_eq!(
                complete.announce(AnnounceEvent::Completed),
                AnnounceEvent::Completed
            );
        }
        let partial = SeedStatus::from_bitfield(&Bitfield::from_wire(10, vec![0xff, 0xbf]));
        assert!(partial.upload_only());
        assert_eq!(
            partial.announce(AnnounceEvent::Started),
            AnnounceEvent::Paused
        );
    }

    #[test]
    fn incomplete_uploaders_pause_from_first_announce_through_failover() {
        for mask in 0u8..=255 {
            let bits = Bitfield::from_wire(8, vec![mask]);
            let seed = SeedStatus::from_bitfield(&bits);
            for role in [seed, SeedStatus::Downloading] {
                let partial = role != SeedStatus::Downloading && mask != 0xff;
                assert_eq!(role.upload_only(), partial);
                for event in [
                    AnnounceEvent::Started,
                    AnnounceEvent::None,
                    AnnounceEvent::None,
                    AnnounceEvent::Completed,
                ] {
                    assert_eq!(
                        role.announce(event),
                        if partial {
                            AnnounceEvent::Paused
                        } else {
                            event
                        }
                    );
                }
                assert_eq!(
                    role.announce(AnnounceEvent::Stopped),
                    AnnounceEvent::Stopped
                );
            }
        }
    }

    #[test]
    fn a_remote_flag_never_costs_a_downloader_its_source() {
        let remote = PeerExtensionMap::default()
            .negotiated(b"d1:md11:ut_metadatai3ee11:upload_onlyi1ee")
            .unwrap();
        let retained = remote.negotiated(b"d1:pi6881ee").unwrap();
        let resumed = retained.negotiated(b"d11:upload_onlyi0ee").unwrap();
        for local in [SeedStatus::Partial, SeedStatus::Complete] {
            assert!(!local.can_exchange_with(&remote));
            assert!(!local.can_exchange_with(&retained));
            assert!(local.can_exchange_with(&resumed));
        }
        assert!(SeedStatus::Downloading.can_exchange_with(&remote));
    }

    #[test]
    fn only_known_scrape_subsets_determine_partial_seeds() {
        for incomplete in [0, 1, 2, 255, 65535, u32::MAX as u64, u64::MAX] {
            assert_eq!(
                IncompletePeers::try_from((incomplete, None))
                    .unwrap()
                    .partial_seeds(),
                None
            );
            for active in [
                0,
                1,
                incomplete / 2,
                incomplete,
                incomplete.saturating_add(1),
                u64::MAX,
            ] {
                let row = IncompletePeers::try_from((incomplete, Some(active)));
                if active > incomplete {
                    assert!(row.is_err());
                } else {
                    let partial = row.unwrap().partial_seeds().unwrap();
                    assert_eq!(partial.checked_add(active), Some(incomplete));
                }
            }
        }
    }

    // Observe the handshake bytes actually emitted, including omission.
    fn advertised(status: SeedStatus) -> bool {
        let PeerMessage::Extended { ext_id: 0, payload } = PeerExtensionMap::default().offer(
            "192.0.2.1".parse().unwrap(),
            Some(6881),
            None,
            status.upload_only(),
        ) else {
            panic!("missing extension handshake")
        };
        match Bencoded::new(&payload)
            .dictionary_value(b"upload_only")
            .unwrap()
        {
            Some(b"i1e") => true,
            None => false,
            _ => panic!("invalid upload_only value"),
        }
    }

    fn event_id(event: AnnounceEvent) -> u8 {
        match event {
            AnnounceEvent::None => 0,
            AnnounceEvent::Started => 1,
            AnnounceEvent::Paused => 2,
            AnnounceEvent::Stopped => 3,
            AnnounceEvent::Completed => 4,
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0021() {
        let mut trace = vec![
            json!({"state":{"event":event_id(SeedStatus::Downloading.announce(AnnounceEvent::None))}}),
        ];
        for (count, downloading) in [(0, true), (0, false), (1, true), (1, false), (2, false)] {
            let bits = Bitfield::from_indices(2, &(0..count).collect::<Vec<_>>());
            let status = if downloading {
                SeedStatus::Downloading
            } else {
                SeedStatus::from_bitfield(&bits)
            };
            trace.push(json!({"action":"join","args":[bits.count_ones(),downloading],"state":{
                "upload_only":advertised(status),"event":event_id(status.announce(AnnounceEvent::Started))
            }}));
            let mut peer = PeerExtensionMap::default();
            for upload in [false, true, false] {
                trace.push(json!({"action":"refresh","args":[],"state":{"event":event_id(status.announce(AnnounceEvent::None))}}));
                let payload = format!("d11:upload_onlyi{}ee", u8::from(upload));
                peer = peer.negotiated(payload.as_bytes()).unwrap();
                let closed = !status.can_exchange_with(&peer);
                trace.push(json!({"action":"peer","args":[upload],"state":{"closed":closed,"remote_only":peer.upload_only()}}));
                if closed {
                    break;
                }
            }
            trace.push(json!({"action":"leave","args":[],"state":{"event":event_id(status.announce(AnnounceEvent::Stopped))}}));
        }
        crate::bep::conformance::trace(21, trace);
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0021_scrape() {
        let initial = IncompletePeers::try_from((0, None)).unwrap();
        let mut trace = vec![json!({"state":{"partial":initial.partial_seeds()}})];
        for incomplete in 0..=3 {
            for active in [None, Some(0), Some(1), Some(2), Some(3)] {
                let result = IncompletePeers::try_from((incomplete, active));
                trace.push(json!({"action":"read","args":[incomplete,active.is_some(),active.unwrap_or_default()],
                    "state":{"accepted":result.is_ok(),"partial":result.ok().and_then(IncompletePeers::partial_seeds)}}));
            }
        }
        crate::bep::conformance::trace_model("bep_0021_scrape", 21, trace);
    }
}
