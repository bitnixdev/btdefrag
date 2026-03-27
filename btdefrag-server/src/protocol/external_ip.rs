// BEP 24: Tracker Returns External IP
//
// Pure functions for parsing packed IP addresses from tracker responses,
// plus a CQRS observer that accumulates external IP observations from
// multiple sources (trackers, peers via BEP 10 yourip).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Parse a packed binary IP address: 4 bytes → IPv4, 16 bytes → IPv6.
pub fn parse_packed_ip(bytes: &[u8]) -> Option<IpAddr> {
    match bytes.len() {
        4 => {
            let ip = Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
            Some(IpAddr::V4(ip))
        }
        16 => {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(bytes);
            Some(IpAddr::V6(Ipv6Addr::from(octets)))
        }
        _ => None,
    }
}

/// Source of an external IP observation.
#[derive(Debug, Clone)]
pub enum ExternalIpEvent {
    /// Reported by a tracker via BEP 24 `external ip` key.
    TrackerReported { ip: IpAddr },
    /// Reported by a peer via BEP 10 `yourip` field.
    PeerReported { ip: IpAddr, peer_id: [u8; 20] },
}

/// Accumulates external IP observations from trackers and peers,
/// returning the consensus (most-observed) IP.
#[derive(Debug, Default)]
pub struct ExternalIpObserver {
    observations: Vec<IpAddr>,
}

impl ExternalIpObserver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record an external IP observation.
    pub fn apply(&mut self, event: ExternalIpEvent) {
        let ip = match event {
            ExternalIpEvent::TrackerReported { ip } => ip,
            ExternalIpEvent::PeerReported { ip, .. } => ip,
        };
        self.observations.push(ip);
    }

    /// Returns the most-observed external IP, or None if no observations.
    pub fn external_ip(&self) -> Option<IpAddr> {
        if self.observations.is_empty() {
            return None;
        }
        // Count occurrences of each IP
        let mut counts = std::collections::HashMap::<IpAddr, usize>::new();
        for ip in &self.observations {
            *counts.entry(*ip).or_default() += 1;
        }
        counts
            .into_iter()
            .max_by_key(|&(_, count)| count)
            .map(|(ip, _)| ip)
    }

    /// All observed IPs for debugging.
    pub fn observations(&self) -> &[IpAddr] {
        &self.observations
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- parse_packed_ip tests ---

    #[test]
    fn parse_packed_ip_ipv4() {
        let bytes = [192, 168, 1, 1];
        assert_eq!(
            parse_packed_ip(&bytes),
            Some(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)))
        );
    }

    #[test]
    fn parse_packed_ip_ipv6() {
        let mut bytes = [0u8; 16];
        // ::1
        bytes[15] = 1;
        assert_eq!(
            parse_packed_ip(&bytes),
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
    }

    #[test]
    fn parse_packed_ip_empty() {
        assert_eq!(parse_packed_ip(&[]), None);
    }

    #[test]
    fn parse_packed_ip_wrong_lengths() {
        assert_eq!(parse_packed_ip(&[1, 2, 3]), None);
        assert_eq!(parse_packed_ip(&[1, 2, 3, 4, 5]), None);
        assert_eq!(parse_packed_ip(&[0u8; 15]), None);
        assert_eq!(parse_packed_ip(&[0u8; 17]), None);
    }

    // --- ExternalIpObserver tests ---

    #[test]
    fn observer_empty_returns_none() {
        let observer = ExternalIpObserver::new();
        assert_eq!(observer.external_ip(), None);
        assert!(observer.observations().is_empty());
    }

    #[test]
    fn observer_single_tracker_report() {
        let mut observer = ExternalIpObserver::new();
        let ip = IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4));
        observer.apply(ExternalIpEvent::TrackerReported { ip });
        assert_eq!(observer.external_ip(), Some(ip));
    }

    #[test]
    fn observer_multiple_same_ip() {
        let mut observer = ExternalIpObserver::new();
        let ip = IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4));
        observer.apply(ExternalIpEvent::TrackerReported { ip });
        observer.apply(ExternalIpEvent::PeerReported {
            ip,
            peer_id: [0; 20],
        });
        assert_eq!(observer.external_ip(), Some(ip));
        assert_eq!(observer.observations().len(), 2);
    }

    #[test]
    fn observer_conflicting_ips_returns_majority() {
        let mut observer = ExternalIpObserver::new();
        let ip_a = IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4));
        let ip_b = IpAddr::V4(Ipv4Addr::new(5, 6, 7, 8));
        observer.apply(ExternalIpEvent::TrackerReported { ip: ip_a });
        observer.apply(ExternalIpEvent::TrackerReported { ip: ip_a });
        observer.apply(ExternalIpEvent::PeerReported {
            ip: ip_b,
            peer_id: [1; 20],
        });
        assert_eq!(observer.external_ip(), Some(ip_a));
    }

    #[test]
    fn observer_peer_and_tracker_agree() {
        let mut observer = ExternalIpObserver::new();
        let ip = IpAddr::V6(Ipv6Addr::LOCALHOST);
        observer.apply(ExternalIpEvent::TrackerReported { ip });
        observer.apply(ExternalIpEvent::PeerReported {
            ip,
            peer_id: [2; 20],
        });
        assert_eq!(observer.external_ip(), Some(ip));
    }
}
