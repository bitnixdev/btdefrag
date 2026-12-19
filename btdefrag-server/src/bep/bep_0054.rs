//! BEP 54. The receive ID is local, regardless of the remote's offer.
//! Only the remote's own ID authorizes sending a withdrawal.
use crate::bep::{bep_0003::bitfield::Bitfield, bep_0010::ExtensionMessage};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DontHave(u32);

impl ExtensionMessage for DontHave {
    const NAME: &'static str = "lt_donthave";

    fn encode(&self) -> Vec<u8> {
        self.0.to_be_bytes().to_vec()
    }
}

impl TryFrom<&[u8]> for DontHave {
    type Error = std::array::TryFromSliceError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        Ok(Self(u32::from_be_bytes(bytes.try_into()?)))
    }
}

impl From<u32> for DontHave {
    fn from(piece: u32) -> Self {
        Self(piece)
    }
}

impl From<DontHave> for u32 {
    fn from(message: DontHave) -> Self {
        message.0
    }
}

impl DontHave {
    pub fn withdraw(self, available: &mut Bitfield) -> bool {
        available.clear(self.0)
    }

    /// FAST requests are still owed a PIECE or REJECT even after a withdrawal.
    pub fn silently_cancels(self, requested: u32, fast: bool) -> bool {
        !fast && requested == self.0
    }
}

impl Bitfield {
    /// Compare against this connection's last advertisement. Coalescing
    /// several detach operations cannot lose a withdrawal or send it twice.
    pub fn withdrawals<'a>(&'a self, current: &'a Self) -> impl Iterator<Item = DontHave> + 'a {
        self.as_bytes()
            .iter()
            .enumerate()
            .filter_map(move |(i, &previous)| {
                let lost = previous & !current.as_bytes().get(i).copied().unwrap_or_default();
                (lost != 0).then_some((i as u32 * 8, lost))
            })
            .flat_map(|(first, lost)| {
                (0..8).filter_map(move |bit| {
                    (lost & (0x80 >> bit) != 0).then_some(DontHave(first + bit))
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::{
        bep_0003::messages::{PeerMessage, wire_test},
        bep_0004::Capabilities,
        bep_0010::{LT_DONTHAVE_ID, PeerExtensionMap},
    };

    #[test]
    fn independent_directions_and_exact_network_order() {
        let local = PeerExtensionMap::default();
        assert_eq!(local.receiving(LT_DONTHAVE_ID), Some(DontHave::NAME));
        let message = DontHave::try_from(&[0x01, 0x23, 0x45, 0x67][..]).unwrap();
        assert_eq!(u32::from(message), 0x01234567);
        assert!(local.frame(&message).is_none());
        for id in 1..=255 {
            let handshake = format!("d1:md11:lt_donthavei{id}eee");
            let session = local.negotiated(handshake.as_bytes()).unwrap();
            let bytes = wire_test::encode(session.frame(&message).unwrap());
            assert_eq!(bytes.as_ref(), &[0, 0, 0, 6, 20, id, 1, 0x23, 0x45, 0x67]);
            let disabled = session.negotiated(b"d1:md11:lt_donthavei0eee").unwrap();
            assert!(disabled.frame(&message).is_none());
            assert_eq!(disabled.receiving(LT_DONTHAVE_ID), Some(DontHave::NAME));
        }
        for n in [0, 1, 2, 3, 5, 8, 512] {
            assert!(DontHave::try_from(vec![0; n].as_slice()).is_err());
        }
    }

    #[test]
    fn coalesced_deltas_match_set_difference_across_byte_boundaries() {
        for prior in 0..=255u8 {
            for current in 0..=255u8 {
                let mut bits = Bitfield::from_wire(11, vec![prior, current]);
                let latest = Bitfield::from_wire(11, vec![current, prior]);
                let expected: Vec<_> = (0..11)
                    .filter(|&index| bits.contains(index) && !latest.contains(index))
                    .collect();
                let changes: Vec<_> = bits.withdrawals(&latest).collect();
                assert_eq!(
                    changes.iter().copied().map(u32::from).collect::<Vec<_>>(),
                    expected
                );
                for change in changes {
                    assert!(change.withdraw(&mut bits));
                    assert!(!change.withdraw(&mut bits));
                }
                assert!(!DontHave(u32::MAX).withdraw(&mut bits));
                assert!(bits.withdrawals(&latest).next().is_none());
            }
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0054() {
        use serde_json::json;
        let observed = |bits: &Bitfield| (0..2).filter(|&p| bits.contains(p)).collect::<Vec<_>>();
        for fast in [false, true] {
            for enabled in [false, true] {
                let mut owned = Bitfield::complete(2);
                let mut known = Bitfield::complete(2);
                let mut steps =
                    vec![json!({"state":{"owned":observed(&owned),"known":observed(&known)}})];
                let capabilities = if fast {
                    Capabilities::BASE
                } else {
                    Capabilities::default()
                };
                let offer = if enabled {
                    b"d1:md11:lt_donthavei73eee".as_slice()
                } else {
                    b"d1:mdee"
                };
                let extensions = PeerExtensionMap::default().negotiated(offer).unwrap();
                let outgoing = match extensions.frame(&DontHave(0)) {
                    Some(PeerMessage::Extended { ext_id, .. }) => ext_id,
                    None => 0,
                    _ => unreachable!(),
                };
                steps.push(json!({"action":"negotiate","args":[fast,enabled],"state":{"fast":capabilities.fast(),"outgoing":outgoing}}));
                for (action, index) in [
                    ("discard", 1u32),
                    ("receive", 0),
                    ("discard", 1),
                    ("receive", 0),
                    ("discard", 0),
                    ("receive", 1),
                ] {
                    let mut sent = Vec::new();
                    let mut cancels = Vec::new();
                    if action == "discard" {
                        let before = owned.clone();
                        owned.clear(index);
                        for message in before.withdrawals(&owned) {
                            if let Some(PeerMessage::Extended { ext_id, payload }) =
                                extensions.frame(&message)
                            {
                                assert_eq!(ext_id, outgoing);
                                sent.push(u32::from(
                                    DontHave::try_from(payload.as_slice()).unwrap(),
                                ));
                            }
                        }
                    } else {
                        assert_eq!(extensions.receiving(LT_DONTHAVE_ID), Some(DontHave::NAME));
                        let notification = DontHave::try_from(&index.to_be_bytes()[..]).unwrap();
                        if notification.withdraw(&mut known) {
                            cancels.extend((0..2).filter(|&p| {
                                notification.silently_cancels(p, capabilities.fast())
                            }));
                        }
                    }
                    steps.push(json!({"action":action,"args":[index],"state":{
                        "cancels":cancels,"sent":sent,"known":observed(&known),"owned":observed(&owned)
                    }}));
                }
                crate::bep::conformance::trace(54, steps);
            }
        }
    }
}
