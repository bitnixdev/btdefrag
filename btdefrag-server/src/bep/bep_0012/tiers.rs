//! Metainfo order is stable until an announce session shuffles each tier.
use serde_bencode::value::Value;

#[derive(Debug, Clone)]
pub struct TrackerTiers(Vec<Vec<String>>);

impl TrackerTiers {
    pub fn new(announce: Option<String>, mut tiers: Vec<Vec<String>>) -> Self {
        tiers.retain(|tier| !tier.is_empty());
        if tiers.is_empty()
            && let Some(url) = announce
        {
            tiers.push(vec![url]);
        }
        Self(tiers)
    }

    pub fn from_dict(dict: &std::collections::HashMap<Vec<u8>, Value>) -> Self {
        fn url(value: &Value) -> Option<String> {
            match value {
                Value::Bytes(raw) => Some(String::from_utf8_lossy(raw).into_owned()),
                _ => None,
            }
        }
        let announce = dict
            .get(b"announce".as_slice())
            .and_then(url)
            .filter(|s| !s.is_empty());
        let tiers = match dict.get(b"announce-list".as_slice()) {
            Some(Value::List(tiers)) => tiers
                .iter()
                .filter_map(|tier| match tier {
                    Value::List(urls) => Some(urls.iter().filter_map(url).collect()),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        Self::new(announce, tiers)
    }

    pub fn into_tiers(self) -> Vec<Vec<String>> {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_tiers_do_not_displace_fallback_or_reorder_valid_urls() {
        let mut dict = std::collections::HashMap::from([
            (
                b"announce".to_vec(),
                Value::Bytes(b"https://fallback".to_vec()),
            ),
            (
                b"announce-list".to_vec(),
                Value::List(vec![Value::Int(1), Value::List(vec![])]),
            ),
        ]);
        assert_eq!(
            TrackerTiers::from_dict(&dict).into_tiers(),
            [vec!["https://fallback"]]
        );
        dict.insert(
            b"announce-list".to_vec(),
            Value::List(vec![
                Value::List(vec![
                    Value::Bytes(b"udp://b".to_vec()),
                    Value::Int(3),
                    Value::Bytes(b"udp://a".to_vec()),
                ]),
                Value::List(vec![Value::Bytes(b"https://c".to_vec())]),
            ]),
        );
        assert_eq!(
            TrackerTiers::from_dict(&dict).into_tiers(),
            [vec!["udp://b", "udp://a"], vec!["https://c"]]
        );
    }
}
