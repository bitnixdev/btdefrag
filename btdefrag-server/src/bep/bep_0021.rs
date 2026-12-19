//! One partial-seed decision drives both the extension handshake and announces.
use crate::bep::bep_0003::bitfield::Bitfield;
use crate::tracker::AnnounceEvent;

pub struct SeedStatus {
    partial: bool,
}

impl SeedStatus {
    pub fn from_bitfield(bits: &Bitfield) -> Self {
        Self {
            partial: bits.is_partial(),
        }
    }

    pub fn upload_only(&self) -> bool {
        self.partial
    }

    pub fn announce(&self, event: AnnounceEvent) -> AnnounceEvent {
        if self.partial && event != AnnounceEvent::Stopped {
            AnnounceEvent::Paused
        } else {
            event
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_real_pieces_determine_seed_status() {
        for total in 1..=33 {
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
    fn partial_seeds_pause_every_announce_except_stop() {
        for mask in 0u16..=255 {
            let indices: Vec<i32> = (0..8).filter(|i| mask & (1 << i) != 0).collect();
            let status = SeedStatus::from_bitfield(&Bitfield::from_indices(8, &indices));
            let partial = !matches!(mask, 0 | 255);
            assert_eq!(status.upload_only(), partial);
            for event in [
                AnnounceEvent::Started,
                AnnounceEvent::None,
                AnnounceEvent::Completed,
            ] {
                assert_eq!(
                    status.announce(event),
                    if partial {
                        AnnounceEvent::Paused
                    } else {
                        event
                    }
                );
            }
            assert_eq!(
                status.announce(AnnounceEvent::Stopped),
                AnnounceEvent::Stopped
            );
        }
    }
}
