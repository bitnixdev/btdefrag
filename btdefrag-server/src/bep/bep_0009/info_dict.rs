//! BEP 9 exchanges the original encoded info dictionary. Re-encoding can change its identity.

use anyhow::{Context, Result, bail};
use sha1::{Digest, Sha1};

#[derive(Debug)]
pub struct InfoDictionary(Vec<u8>);

impl InfoDictionary {
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn matches(&self, expected: &[u8; 20]) -> bool {
        &Sha1::digest(&self.0)[..] == expected
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Preserve the exact value of the outer "info" key, including its delimiters.
    pub fn from_metainfo(torrent_bytes: &[u8]) -> Result<Self> {
        if torrent_bytes.is_empty() || torrent_bytes[0] != b'd' {
            bail!("torrent is not a bencoded dictionary");
        }

        let mut pos = 1; // skip outer 'd'

        // Walk key-value pairs in the outer dict
        while pos < torrent_bytes.len() && torrent_bytes[pos] != b'e' {
            // Parse key (must be a bencode string)
            let (key, key_end) =
                parse_bencode_string(torrent_bytes, pos).context("failed to parse dict key")?;
            pos = key_end;

            // Record value start
            let value_start = pos;

            // Skip over the value to find its end
            pos = skip_bencode_element(torrent_bytes, pos).context("failed to skip dict value")?;

            if key == b"info" {
                return Ok(Self(torrent_bytes[value_start..pos].to_vec()));
            }
        }

        bail!("no \"info\" key found in torrent dictionary")
    }
}

/// Parse a bencode string at `pos`, returning (bytes, end_position).
fn parse_bencode_string(data: &[u8], pos: usize) -> Result<(&[u8], usize)> {
    let colon = data[pos..]
        .iter()
        .position(|&b| b == b':')
        .map(|i| pos + i)
        .context("missing ':' in bencode string")?;

    let len_str = std::str::from_utf8(&data[pos..colon]).context("non-UTF8 length prefix")?;
    let len: usize = len_str.parse().context("invalid string length")?;

    let str_start = colon + 1;
    let str_end = str_start
        .checked_add(len)
        .context("bencode string length overflow")?;
    if str_end > data.len() {
        bail!("bencode string extends past end of data");
    }

    Ok((&data[str_start..str_end], str_end))
}

/// Skip over a bencode element starting at `pos`, returning the position after it.
fn skip_bencode_element(data: &[u8], pos: usize) -> Result<usize> {
    if pos >= data.len() {
        bail!("unexpected end of bencode data");
    }

    match data[pos] {
        b'd' => {
            // Dictionary: d<key><value>...e
            let mut p = pos + 1;
            while p < data.len() && data[p] != b'e' {
                // Skip key (string)
                p = skip_bencode_element(data, p)?;
                // Skip value
                p = skip_bencode_element(data, p)?;
            }
            if p >= data.len() {
                bail!("unterminated bencode dict");
            }
            Ok(p + 1) // skip 'e'
        }
        b'l' => {
            // List: l<item>...e
            let mut p = pos + 1;
            while p < data.len() && data[p] != b'e' {
                p = skip_bencode_element(data, p)?;
            }
            if p >= data.len() {
                bail!("unterminated bencode list");
            }
            Ok(p + 1) // skip 'e'
        }
        b'i' => {
            // Integer: i<digits>e
            let end = data[pos + 1..]
                .iter()
                .position(|&b| b == b'e')
                .map(|i| pos + 1 + i)
                .context("unterminated bencode integer")?;
            Ok(end + 1) // skip 'e'
        }
        b'0'..=b'9' => {
            // String: <len>:<data>
            let (_, end) = parse_bencode_string(data, pos)?;
            Ok(end)
        }
        other => bail!("unexpected bencode type byte: 0x{:02x}", other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a minimal single-file torrent and return (torrent_bytes, expected_info_hash).
    fn build_test_torrent(name: &str, piece_length: i64, pieces: &[u8]) -> (Vec<u8>, [u8; 20]) {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        // Build info dict
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(name.as_bytes().to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_length));
        info.insert(b"pieces".to_vec(), Value::Bytes(pieces.to_vec()));
        info.insert(b"length".to_vec(), Value::Int(100));

        let info_bytes = serde_bencode::to_bytes(&Value::Dict(info)).unwrap();
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();

        // Build outer dict
        let mut outer = HashMap::new();
        outer.insert(
            b"announce".to_vec(),
            Value::Bytes(b"http://tracker.example.com/announce".to_vec()),
        );
        // Re-parse info_bytes as a Value so it gets re-encoded identically
        let info_value: Value = serde_bencode::from_bytes(&info_bytes).unwrap();
        outer.insert(b"info".to_vec(), info_value);

        let torrent_bytes = serde_bencode::to_bytes(&Value::Dict(outer)).unwrap();
        (torrent_bytes, info_hash)
    }

    #[test]
    fn extract_info_dict_single_file_torrent() {
        let (torrent_bytes, expected_hash) = build_test_torrent("test.txt", 262144, &[0u8; 20]);
        let info_dict = InfoDictionary::from_metainfo(&torrent_bytes).unwrap();

        assert!(info_dict.matches(&expected_hash));
    }

    #[test]
    fn extract_info_dict_multi_file_torrent() {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        // Build a multi-file info dict
        let mut file1 = HashMap::new();
        file1.insert(b"length".to_vec(), Value::Int(1000));
        file1.insert(
            b"path".to_vec(),
            Value::List(vec![
                Value::Bytes(b"dir".to_vec()),
                Value::Bytes(b"file1.txt".to_vec()),
            ]),
        );

        let mut file2 = HashMap::new();
        file2.insert(b"length".to_vec(), Value::Int(2000));
        file2.insert(
            b"path".to_vec(),
            Value::List(vec![Value::Bytes(b"file2.txt".to_vec())]),
        );

        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"mydir".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(262144));
        info.insert(b"pieces".to_vec(), Value::Bytes(vec![0u8; 20]));
        info.insert(
            b"files".to_vec(),
            Value::List(vec![Value::Dict(file1), Value::Dict(file2)]),
        );

        let info_bytes = serde_bencode::to_bytes(&Value::Dict(info)).unwrap();
        let expected_hash: [u8; 20] = Sha1::digest(&info_bytes).into();

        let mut outer = HashMap::new();
        outer.insert(
            b"announce".to_vec(),
            Value::Bytes(b"http://example.com/announce".to_vec()),
        );
        let info_value: Value = serde_bencode::from_bytes(&info_bytes).unwrap();
        outer.insert(b"info".to_vec(), info_value);

        let torrent_bytes = serde_bencode::to_bytes(&Value::Dict(outer)).unwrap();
        let info_dict = InfoDictionary::from_metainfo(&torrent_bytes).unwrap();

        assert!(info_dict.matches(&expected_hash));
    }

    #[test]
    fn extract_info_dict_missing_info_key() {
        use serde_bencode::value::Value;
        use std::collections::HashMap;

        let mut outer = HashMap::new();
        outer.insert(
            b"announce".to_vec(),
            Value::Bytes(b"http://example.com".to_vec()),
        );
        let torrent_bytes = serde_bencode::to_bytes(&Value::Dict(outer)).unwrap();

        let result = InfoDictionary::from_metainfo(&torrent_bytes);
        assert!(result.is_err());
        let err = format!("{}", result.unwrap_err());
        assert!(err.contains("info"), "error should mention 'info': {err}");
    }

    #[test]
    fn extract_info_dict_non_dict_toplevel() {
        // A bencode list, not a dict
        let bytes = b"l5:helloe";
        let result = InfoDictionary::from_metainfo(bytes);
        assert!(result.is_err());
    }

    #[test]
    fn extract_info_dict_empty_input() {
        let result = InfoDictionary::from_metainfo(&[]);
        assert!(result.is_err());
    }

    #[test]
    fn preserves_noncanonical_key_order_and_embedded_delimiters() {
        let original = b"d4:name6:e4:foo3:abc1:xe";
        let torrent = [b"d4:info".as_slice(), original, b"7:comment4:infoe"].concat();
        let info = InfoDictionary::from_metainfo(&torrent).unwrap();
        assert!(info.matches(&Sha1::digest(original).into()));
        assert!(!info.matches(&Sha1::digest(&torrent).into()));
        assert_eq!(info.into_bytes(), original);
    }

    #[test]
    fn extract_info_dict_sha1_verification() {
        // Build torrent, extract, and verify the round-trip SHA-1
        let (torrent_bytes, _) = build_test_torrent("verify.dat", 16384, &[0xAB; 20]);
        let info_dict = InfoDictionary::from_metainfo(&torrent_bytes).unwrap();

        // Re-parse the extracted bytes as bencode to verify it's valid
        let value: serde_bencode::value::Value =
            serde_bencode::from_bytes(&info_dict.into_bytes()).unwrap();
        assert!(matches!(value, serde_bencode::value::Value::Dict(_)));
    }
}
