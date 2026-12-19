//! BEP 12 assigns priority to the presence of announce-list, not its length.
//! Ignore unusable entries without manufacturing an alternate tracker URL.
use serde_bencode::value::Value;
use std::collections::HashMap;

#[derive(Clone, Default)]
pub struct TrackerTiers(Vec<Vec<String>>);

impl TrackerTiers {
    pub(super) fn from_parts(announce: Option<String>, list: Option<Vec<Vec<String>>>) -> Self {
        let mut tiers = list.unwrap_or_else(|| announce.into_iter().map(|url| vec![url]).collect());
        for tier in &mut tiers {
            tier.retain(|url| !url.trim().is_empty());
        }
        tiers.retain(|tier| !tier.is_empty());
        Self(tiers)
    }

    pub fn from_dict(dict: &HashMap<Vec<u8>, Value>) -> Self {
        let url = |value: &Value| match value {
            Value::Bytes(bytes) => std::str::from_utf8(bytes).ok().map(str::to_owned),
            _ => None,
        };
        let list = dict
            .get(b"announce-list".as_slice())
            .map(|list| match list {
                Value::List(tiers) => tiers
                    .iter()
                    .filter_map(|tier| match tier {
                        Value::List(urls) => Some(urls.iter().filter_map(url).collect()),
                        _ => None,
                    })
                    .collect(),
                _ => vec![],
            });
        Self::from_parts(dict.get(b"announce".as_slice()).and_then(url), list)
    }
    /// Append only new endpoints in their supplied tiers. Repeated selections
    /// may contain the full original list, including the promoted tracker.
    pub(crate) fn accept(&mut self, tiers: &[Vec<String>]) -> bool {
        let mut known: std::collections::HashSet<_> = self.0.iter().flatten().collect();
        let fresh: Vec<Vec<_>> = tiers
            .iter()
            .map(|tier| {
                tier.iter()
                    .filter(|url| !url.trim().is_empty() && known.insert(url))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .filter(|tier| !tier.is_empty())
            .collect();
        if fresh.is_empty() {
            return false;
        }
        self.0.extend(fresh);
        true
    }

    pub(crate) fn depth(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn since(&self, sent: &mut usize) -> Self {
        let offset = std::mem::replace(sent, self.0.len());
        Self(self.0[offset..].to_vec())
    }

    pub fn into_tiers(self) -> Vec<Vec<String>> {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Value::{Bytes, Int, List};
    #[test]
    fn malformed_entries_never_change_hostname_or_displace_valid_tiers() {
        let mut dict = HashMap::from([
            (b"announce".to_vec(), Bytes(b"https://ignored".to_vec())),
            (b"announce-list".to_vec(), List(vec![Int(1), List(vec![])])),
        ]);
        assert!(TrackerTiers::from_dict(&dict).into_tiers().is_empty());
        dict.insert(
            b"announce-list".to_vec(),
            List(vec![
                List(vec![
                    Bytes(b"udp://b".to_vec()),
                    Int(3),
                    Bytes(b"udp://a".to_vec()),
                ]),
                List(vec![Bytes(b"https://\xff".to_vec()), Bytes(Vec::new())]),
                List(vec![Bytes(b"https://c".to_vec())]),
            ]),
        );
        assert_eq!(
            TrackerTiers::from_dict(&dict).into_tiers(),
            [vec!["udp://b", "udp://a"], vec!["https://c"]]
        );
    }
}

impl std::fmt::Debug for TrackerTiers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackerTiers")
            .field("tiers", &self.0.len())
            .finish()
    }
}
