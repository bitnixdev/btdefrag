//! BEP 38. Merge opaque hints, leaving the hashed info bytes untouched.
//! Identifiers narrow the local search. They never certify file contents.
use crate::bep::bep_0003::bencode::Bencoded;
use std::collections::BTreeSet;

#[derive(Debug, Ord, PartialOrd, Eq, PartialEq)]
pub(crate) enum Hint {
    Similar(Vec<u8>),
    Collection(Vec<u8>),
}

#[derive(Default)]
pub(crate) struct FileHints(BTreeSet<Hint>);

impl FileHints {
    /// Called only on a validated metainfo envelope or info dictionary.
    /// A malformed optional hint must not hide its valid siblings.
    pub(crate) fn including(mut self, raw: &[u8]) -> Self {
        let fields = Bencoded::new(raw);
        for key in [b"similar".as_slice(), b"collections"] {
            let Ok(Some(list)) = fields.dictionary_value(key) else {
                continue;
            };
            let Some(mut entries) = list.strip_prefix(b"l") else {
                continue;
            };
            while !entries.starts_with(b"e") {
                let Ok(len) = Bencoded::new(entries).value_len() else {
                    break;
                };
                let (item, rest) = entries.split_at(len);
                entries = rest;
                if let Ok(bytes) = Bencoded::new(item).byte_string() {
                    match key {
                        b"similar" if matches!(bytes.len(), 20 | 32) => {
                            self.0.insert(Hint::Similar(bytes.to_vec()))
                        }
                        b"collections" if !bytes.is_empty() => {
                            self.0.insert(Hint::Collection(bytes.to_vec()))
                        }
                        _ => false,
                    };
                }
            }
        }
        self
    }
}

impl<'a> IntoIterator for &'a FileHints {
    type Item = &'a Hint;
    type IntoIter = std::collections::btree_set::Iter<'a, Hint>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_bencode::value::Value::{Bytes, Dict, Int, List};

    #[test]
    fn merge_is_order_independent_and_rejects_non_hash_aliases() -> anyhow::Result<()> {
        for len in 0..=40 {
            let item = vec![0xff; len];
            let candidates = List(vec![Bytes(item.clone()), Int(1), Bytes(item.clone())]);
            let inner = serde_bencode::to_bytes(&Dict(
                [
                    (b"similar".to_vec(), candidates.clone()),
                    (b"collections".to_vec(), candidates),
                ]
                .into(),
            ))?;
            let outer = b"d11:collectionsl1:\0e7:similarl20:abcdabcdabcdabcdabcdee";
            let left = FileHints::default().including(&inner).including(outer);
            let right = FileHints::default()
                .including(outer)
                .including(&inner)
                .including(outer);
            assert_eq!(left.0, right.0);
            assert_eq!(
                left.0.contains(&Hint::Similar(item.clone())),
                matches!(len, 20 | 32)
            );
            assert_eq!(left.0.contains(&Hint::Collection(item)), len > 0);
            assert_eq!(
                left.0.len(),
                2 + usize::from(len > 0) + usize::from(matches!(len, 20 | 32))
            );
        }
        Ok(())
    }
}
