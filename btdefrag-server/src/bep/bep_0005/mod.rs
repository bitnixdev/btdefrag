pub mod lookup;
pub mod node;
pub mod node_id;
pub mod routing;
pub mod rpc;

use crate::bep::bep_0003::bencode::Bencoded;
use anyhow::{Result, ensure};

/// BEP 5 trackerless bootstrap contacts stay unresolved until a public swarm starts.
pub struct BootstrapNodes(Vec<(String, u16)>);

impl BootstrapNodes {
    pub fn from_metainfo(bytes: &[u8]) -> Result<Self> {
        let nodes: Vec<(String, u16)> = Bencoded::new(bytes)
            .dictionary_value(b"nodes")?
            .map(serde_bencode::from_bytes)
            .transpose()?
            .unwrap_or_default();
        for (host, port) in &nodes {
            ensure!(
                !host.is_empty()
                    && !host.contains(char::is_whitespace)
                    && !host.contains('\0')
                    && *port != 0,
                "invalid BEP 5 bootstrap contact"
            );
        }
        Ok(Self(nodes))
    }
}

impl IntoIterator for BootstrapNodes {
    type Item = (String, u16);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::BootstrapNodes;

    #[test]
    fn bootstrap_contacts_preserve_names_and_both_address_families() {
        let nodes = BootstrapNodes::from_metainfo(
            b"d4:infode5:nodesll9:127.0.0.1i6881eel16:your.router.nodei4804eel11:2001:db8::1i1941eeee",
        ).unwrap();
        assert_eq!(
            nodes.into_iter().collect::<Vec<_>>(),
            [
                ("127.0.0.1".to_owned(), 6881),
                ("your.router.node".to_owned(), 4804),
                ("2001:db8::1".to_owned(), 1941),
            ]
        );
        assert_eq!(
            BootstrapNodes::from_metainfo(b"d4:infodee")
                .unwrap()
                .into_iter()
                .count(),
            0
        );
    }

    #[test]
    fn malformed_bootstrap_contacts_do_not_become_dial_targets() {
        for data in [
            b"d5:nodesll0:i6881eeee".as_slice(),
            b"d5:nodesll9:127.0.0.1i0eeee",
            b"d5:nodesll9:127.0.0.1i65536eeee",
            b"d5:nodesll9:127.0.0.1i6881ei42eeee",
        ] {
            assert!(BootstrapNodes::from_metainfo(data).is_err(), "{data:?}");
        }
    }
}
