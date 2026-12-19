//! BEP 43. A read-only DHT node can still perform lookups and announce a
//! peer. Its own UDP socket does not provide service to other DHT nodes.
use serde_bencode::value::Value;
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DhtMode {
    #[default]
    Serving,
    ReadOnly,
}

impl From<bool> for DhtMode {
    fn from(read_only: bool) -> Self {
        if read_only {
            Self::ReadOnly
        } else {
            Self::Serving
        }
    }
}

impl From<Option<&Value>> for DhtMode {
    fn from(marker: Option<&Value>) -> Self {
        Self::from(matches!(marker, Some(Value::Int(1))))
    }
}

impl DhtMode {
    pub(crate) fn serves_queries(self) -> bool {
        self == Self::Serving
    }

    pub(crate) fn declare(self, query: &mut HashMap<Vec<u8>, Value>) {
        if self == Self::ReadOnly {
            query.insert(b"ro".to_vec(), Value::Int(1));
        }
    }
}
