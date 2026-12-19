//! Bound the input before calling recursive deserializers. Keep the encoded
//! bytes available for info hashes and protocols that append a binary payload.

use anyhow::{Context, Result, bail, ensure};

/// An untrusted slice beginning with a bencoded value.
#[derive(Clone, Copy)]
pub struct Bencoded<'a>(&'a [u8]);

impl<'a> Bencoded<'a> {
    const MAX_DEPTH: usize = 100;

    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    /// Some deployed peers do not sort their dictionary keys.
    pub fn validate(self) -> Result<()> {
        ensure!(self.value_len()? == self.0.len(), "trailing bencode data");
        Ok(())
    }

    /// Outer dictionary order is immaterial to a torrent's identity. Reject
    /// duplicate keys at any depth, then authenticate exactly one canonical
    /// info value in its original encoding.
    pub fn validate_metainfo(self) -> Result<()> {
        self.validate()?;
        let info = self
            .dictionary_value(b"info")?
            .context("missing info dictionary")?;
        ensure!(info.starts_with(b"d"), "invalid info dictionary");
        Self(info).validate_canonical()
    }

    /// Identity-bearing and signed values require unique keys in byte order.
    pub fn validate_canonical(self) -> Result<()> {
        ensure!(
            self.after_value(0, true)?.0.is_empty(),
            "trailing bencode data"
        );
        Ok(())
    }

    /// Count only the first value. BEP 9 appends a block after its header.
    pub fn value_len(self) -> Result<usize> {
        Ok(self.0.len() - self.after_value(0, false)?.0.len())
    }

    /// Extract an unambiguous original value without a decode/encode roundtrip.
    pub fn dictionary_value(self, wanted: &[u8]) -> Result<Option<&'a [u8]>> {
        let mut result = None;
        self.dictionary_entries(|key, value| {
            if key == wanted {
                ensure!(result.is_none(), "duplicate bencode key");
                result = Some(value);
            }
            Ok(())
        })?;
        Ok(result)
    }

    /// Visit a dictionary without re-encoding its values. Call validate()
    /// first when all keys must be unique, as required for metainfo.
    pub(crate) fn dictionary_entries(
        self,
        mut visit: impl FnMut(&'a [u8], &'a [u8]) -> Result<()>,
    ) -> Result<()> {
        let mut entries = Self(self.0.strip_prefix(b"d").context("expected dictionary")?);
        while !entries.0.starts_with(b"e") {
            let (key, value) = entries.split_string()?;
            entries = value.after_value(1, false)?;
            visit(key, &value.0[..value.0.len() - entries.0.len()])?;
        }
        ensure!(entries.0 == b"e", "trailing bencode data");
        Ok(())
    }

    /// Require a single, minimally encoded integer in the supported range.
    pub fn integer(self) -> Result<i64> {
        self.validate()?;
        let bytes = self
            .0
            .strip_prefix(b"i")
            .and_then(|rest| rest.strip_suffix(b"e"))
            .context("expected integer")?;
        Ok(std::str::from_utf8(bytes)?.parse()?)
    }

    /// Decode a byte string without interpreting the payload as text.
    pub fn byte_string(self) -> Result<&'a [u8]> {
        let (bytes, rest) = self.split_string()?;
        ensure!(rest.0.is_empty(), "trailing bencode data");
        Ok(bytes)
    }

    fn split_string(self) -> Result<(&'a [u8], Self)> {
        let colon = self
            .0
            .iter()
            .position(|&b| b == b':')
            .context("missing string length")?;
        let digits = &self.0[..colon];
        ensure!(
            digits.iter().all(u8::is_ascii_digit) && (colon == 1 || !digits.starts_with(b"0")),
            "invalid string length"
        );
        let len = std::str::from_utf8(digits)?.parse::<usize>()?;
        let (value, rest) = self.0[colon + 1..]
            .split_at_checked(len)
            .context("truncated string")?;
        Ok((value, Self(rest)))
    }

    fn after_value(self, depth: usize, canonical: bool) -> Result<Self> {
        let (&tag, tail) = self.0.split_first().context("truncated bencode")?;
        match tag {
            b'd' | b'l' => {
                ensure!(depth < Self::MAX_DEPTH, "bencode nesting limit");
                let mut rest = Self(tail);
                let mut previous = None;
                let mut seen = std::collections::HashSet::new();
                while !rest.0.starts_with(b"e") {
                    if tag == b'd' {
                        let (key, value) = rest.split_string()?;
                        if canonical {
                            ensure!(
                                previous.is_none_or(|prev| prev < key),
                                "duplicate or unsorted bencode key"
                            );
                            previous = Some(key);
                        } else {
                            ensure!(seen.insert(key), "duplicate bencode key");
                        }
                        rest = value;
                    }
                    rest = rest.after_value(depth + 1, canonical)?;
                }
                Ok(Self(&rest.0[1..]))
            }
            b'i' => {
                let end = tail
                    .iter()
                    .position(|&b| b == b'e')
                    .context("unterminated integer")?;
                let number = &tail[..end];
                let digits = number.strip_prefix(b"-").unwrap_or(number);
                // BEP 3 imposes no numerical size limit. Fields impose their own.
                ensure!(
                    number == b"0"
                        || (matches!(digits.first(), Some(b'1'..=b'9'))
                            && digits.iter().all(u8::is_ascii_digit)),
                    "invalid integer"
                );
                Ok(Self(&tail[end + 1..]))
            }
            b'0'..=b'9' => Ok(self.split_string()?.1),
            _ => bail!("invalid bencode tag"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_metainfo_and_unsorted_peer_messages() {
        for bytes in [b"d1:zi0e1:al0:ee".as_slice(), b"d1:xd1:zi-3e1:ai0eee"] {
            Bencoded::new(bytes).validate().unwrap();
            assert!(Bencoded::new(bytes).validate_canonical().is_err());
        }
        Bencoded::new(b"d1:\x00i0e1:\xffi9999999999999999999999999ee")
            .validate_canonical()
            .unwrap();
        let duplicate = Bencoded::new(b"d4:infode4:infodee");
        assert!(duplicate.validate_canonical().is_err());
        assert!(duplicate.dictionary_value(b"info").is_err());
    }

    #[test]
    fn allow_unsorted_wrapper_but_reject_ambiguous_identity_or_discovery() {
        Bencoded::new(b"d4:infod1:ai0e1:zi1ee8:announce3:urle")
            .validate_metainfo()
            .unwrap();
        for input in [
            b"d4:infod1:zi0e1:ai1eee".as_slice(),
            b"d4:infode4:infodee",
            b"d4:infode8:announce3:url8:announce3:urle",
            b"d4:infode5:extrad1:ai1e1:ai2eee",
            b"d4:infoi0ee",
            b"d4:infod7:privatei1e7:privatei0eee",
        ] {
            assert!(
                Bencoded::new(input).validate_metainfo().is_err(),
                "{input:?}"
            );
        }
    }

    #[test]
    fn prefix_boundaries_survive_binary_values_and_truncation() {
        let header = b"d1:ali3e4:\x00de\xffe1:bi-15ee";
        let frame = [header.as_slice(), b"\x00e:d"].concat();
        assert_eq!(Bencoded::new(&frame).value_len().unwrap(), header.len());
        assert!(Bencoded::new(&frame).validate().is_err());
        for end in 0..header.len() {
            assert!(Bencoded::new(&header[..end]).value_len().is_err(), "{end}");
        }
        for malformed in [
            b"ie".as_slice(),
            b"i-0e",
            b"i03e",
            b"i-01e",
            b"i+1e",
            b"i 1e",
            b"02:be",
            b"18446744073709551615:x",
            b"di1ei2ee",
            b"d1:ae",
            b"le0:",
        ] {
            assert!(
                Bencoded::new(malformed).validate().is_err(),
                "{malformed:?}"
            );
        }
    }

    #[test]
    fn nesting_is_bounded_before_deserialization() {
        for depth in [1, 99, 100, 101, 65536] {
            let input = [vec![b'l'; depth], b"i0e".to_vec(), vec![b'e'; depth]].concat();
            assert_eq!(Bencoded::new(&input).validate().is_ok(), depth <= 100);
        }
    }
}
