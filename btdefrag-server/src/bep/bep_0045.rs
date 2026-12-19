//! Multiple-address DHT operation (BEP 45).

use anyhow::{Result, ensure};
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

/// One identity per explicit IP. A wildcard occupies its whole family.
#[derive(Default)]
pub(crate) struct ListenerSet([HashSet<IpAddr>; 2]);

impl ListenerSet {
    pub(crate) fn including(mut self, addr: &SocketAddr) -> Result<Self> {
        let ip = addr.ip();
        ensure!(
            ip.to_canonical() == ip
                && !ip.is_multicast()
                && !matches!(ip, IpAddr::V4(v4) if v4.is_broadcast()),
            "invalid DHT bind address {addr}"
        );
        let any = match ip {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        };
        let family = &mut self.0[usize::from(ip.is_ipv6())];
        ensure!(
            family.is_empty() || (ip != any && !family.contains(&any)),
            "overlapping wildcard DHT listener for {addr}"
        );
        ensure!(family.insert(ip), "duplicate DHT listener on {ip}");
        Ok(self)
    }
}

/// Stagger the starts of lookups for one target, without waiting for any
/// slower path to complete before trying the next address.
pub(crate) struct StartDelay(Duration);

impl From<usize> for StartDelay {
    fn from(position: usize) -> Self {
        Self(Duration::from_millis(100 * position as u64))
    }
}

impl StartDelay {
    pub(crate) async fn wait(self) {
        if !self.0.is_zero() {
            tokio::time::sleep(self.0).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::bep::{bep_0032::DhtBindings, conformance};
    use serde_json::json;
    use std::net::{IpAddr, SocketAddr};

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0045() {
        let choices = [
            "",
            "192.0.2.1",
            "192.0.2.2",
            "2001:db8:1::42",
            "2001:db8:2::42",
            "0.0.0.0",
            "::",
            "ff02::1",
        ];
        let attempt = |a: usize, b: usize| {
            let local: Vec<_> = [a, b]
                .into_iter()
                .enumerate()
                .filter(|(_, i)| *i != 0)
                .map(|(j, i)| {
                    SocketAddr::new(choices[i].parse::<IpAddr>().unwrap(), 6881 + j as u16)
                })
                .collect();
            let count = local.len();
            json!({"accepted":DhtBindings::try_from(local).is_ok(),"configured":count})
        };
        let mut observations = vec![json!({"state":attempt(0,0)})];
        for a in 0..choices.len() {
            for b in 0..choices.len() {
                observations.push(json!({"action":"bind","args":[a,b],"state":attempt(a,b)}));
            }
        }
        conformance::trace(45, observations);
    }
}
