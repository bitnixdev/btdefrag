// BEP 10 extension protocol framework.
//
// Defines the extension handshake message format and per-peer extension ID mappings.
// The extension handshake is bencoded and sent as Extended { ext_id: 0 }.

use crate::bep::bep_0003::messages::PeerMessage;
use crate::bep::bep_0009::UtMetadataMessage;
use crate::bep::bep_0011::PexMessage;
use std::collections::HashMap;

/// A BEP 10 payload. Each extension owns its advertised name and wire format.
pub trait ExtensionMessage {
    const NAME: &'static str;
    fn encode(&self) -> Vec<u8>;
}

use serde_bencode::value::Value;

/// Parsed BEP 10 extension handshake message.
#[derive(Debug, Clone, PartialEq)]
pub struct ExtensionHandshake {
    /// The `m` dictionary: extension name → message ID.
    pub extensions: HashMap<String, u8>,
    /// `p` — local TCP listen port.
    pub listen_port: Option<u16>,
    /// `v` — client name and version string.
    pub client_version: Option<String>,
    /// `yourip` — compact IP as seen by the remote peer.
    pub your_ip: Option<Vec<u8>>,
    /// `ipv6` — our compact IPv6 address (16 bytes).
    pub ipv6: Option<[u8; 16]>,
    /// `ipv4` — our compact IPv4 address (4 bytes).
    pub ipv4: Option<[u8; 4]>,
    /// `reqq` — max outstanding requests.
    pub max_requests: Option<u32>,
    /// `metadata_size` — BEP 9: total size of the info dictionary in bytes.
    pub metadata_size: Option<u64>,
    /// `upload_only` — BEP 21: peer is a partial seed (not downloading anything).
    pub upload_only: Option<bool>,
}

impl ExtensionHandshake {
    /// Build our outgoing handshake.
    pub fn ours(
        listen_port: Option<u16>,
        local: &LocalExtensionMap,
        metadata_size: Option<u64>,
        upload_only: bool,
    ) -> Self {
        let mut extensions = HashMap::new();
        for (&id, name) in &local.id_to_name {
            extensions.insert(name.clone(), id);
        }
        Self {
            extensions,
            listen_port,
            client_version: Some("btdefrag 0.1.0".to_string()),
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size,
            upload_only: if upload_only { Some(true) } else { None },
        }
    }

    /// Encode to bencoded bytes for transmission.
    pub fn encode(&self) -> Vec<u8> {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();

        // Always include `m` dict (even if empty).
        let mut m: HashMap<Vec<u8>, Value> = HashMap::new();
        for (name, &id) in &self.extensions {
            m.insert(name.as_bytes().to_vec(), Value::Int(id as i64));
        }
        dict.insert(b"m".to_vec(), Value::Dict(m));

        if let Some(port) = self.listen_port {
            dict.insert(b"p".to_vec(), Value::Int(port as i64));
        }
        if let Some(ref v) = self.client_version {
            dict.insert(b"v".to_vec(), Value::Bytes(v.as_bytes().to_vec()));
        }
        if let Some(ref ip) = self.your_ip {
            dict.insert(b"yourip".to_vec(), Value::Bytes(ip.clone()));
        }
        if let Some(ref addr) = self.ipv6 {
            dict.insert(b"ipv6".to_vec(), Value::Bytes(addr.to_vec()));
        }
        if let Some(ref addr) = self.ipv4 {
            dict.insert(b"ipv4".to_vec(), Value::Bytes(addr.to_vec()));
        }
        if let Some(reqq) = self.max_requests {
            dict.insert(b"reqq".to_vec(), Value::Int(reqq as i64));
        }
        if let Some(size) = self.metadata_size {
            dict.insert(b"metadata_size".to_vec(), Value::Int(size as i64));
        }
        if let Some(val) = self.upload_only {
            dict.insert(b"upload_only".to_vec(), Value::Int(if val { 1 } else { 0 }));
        }

        serde_bencode::to_bytes(&Value::Dict(dict)).expect("bencode encoding should not fail")
    }

    /// Decode from bencoded bytes received from a peer.
    pub fn decode(data: &[u8]) -> Result<Self, DecodeError> {
        let value: Value =
            serde_bencode::from_bytes(data).map_err(|_| DecodeError::InvalidBencode)?;

        let dict = match value {
            Value::Dict(d) => d,
            _ => return Err(DecodeError::NotADict),
        };

        // Parse `m` dict
        let mut extensions = HashMap::new();
        if let Some(Value::Dict(m)) = dict.get(&b"m".to_vec()) {
            for (name_bytes, val) in m {
                if let (Ok(name), Value::Int(id)) = (String::from_utf8(name_bytes.clone()), val) {
                    extensions.insert(name, *id as u8);
                }
            }
        }

        let listen_port = dict.get(&b"p".to_vec()).and_then(|v| {
            if let Value::Int(i) = v {
                Some(*i as u16)
            } else {
                None
            }
        });

        let client_version = dict.get(&b"v".to_vec()).and_then(|v| {
            if let Value::Bytes(b) = v {
                String::from_utf8(b.clone()).ok()
            } else {
                None
            }
        });

        let your_ip = dict.get(&b"yourip".to_vec()).and_then(|v| {
            if let Value::Bytes(b) = v {
                Some(b.clone())
            } else {
                None
            }
        });

        let ipv6 = dict.get(&b"ipv6".to_vec()).and_then(|v| {
            if let Value::Bytes(b) = v {
                <[u8; 16]>::try_from(b.as_slice()).ok()
            } else {
                None
            }
        });

        let ipv4 = dict.get(&b"ipv4".to_vec()).and_then(|v| {
            if let Value::Bytes(b) = v {
                <[u8; 4]>::try_from(b.as_slice()).ok()
            } else {
                None
            }
        });

        let max_requests = dict.get(&b"reqq".to_vec()).and_then(|v| {
            if let Value::Int(i) = v {
                Some(*i as u32)
            } else {
                None
            }
        });

        let metadata_size = dict.get(&b"metadata_size".to_vec()).and_then(|v| {
            if let Value::Int(i) = v {
                Some(*i as u64)
            } else {
                None
            }
        });

        let upload_only = dict.get(&b"upload_only".to_vec()).and_then(|v| {
            if let Value::Int(i) = v {
                Some(*i != 0)
            } else {
                None
            }
        });

        Ok(Self {
            extensions,
            listen_port,
            client_version,
            your_ip,
            ipv6,
            ipv4,
            max_requests,
            metadata_size,
            upload_only,
        })
    }
}

#[derive(Debug)]
pub enum DecodeError {
    InvalidBencode,
    NotADict,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::InvalidBencode => write!(f, "invalid bencode"),
            DecodeError::NotADict => write!(f, "extension handshake is not a dictionary"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Remote peer's extension name→ID mapping. Updated additively per BEP 10.
#[derive(Debug, Clone, Default)]
pub struct PeerExtensionMap {
    name_to_id: HashMap<String, u8>,
}

impl PeerExtensionMap {
    /// Only encode enabled extensions, using the remote peer's current ID.
    pub fn frame<M: ExtensionMessage>(&self, message: &M) -> Option<PeerMessage> {
        self.id_for(M::NAME).map(|ext_id| PeerMessage::Extended {
            ext_id,
            payload: message.encode(),
        })
    }

    pub fn accept_handshake(&mut self, payload: &[u8]) -> Result<ExtensionHandshake, DecodeError> {
        let handshake = ExtensionHandshake::decode(payload)?;
        self.update(&handshake);
        Ok(handshake)
    }

    /// Merge a handshake's `m` dict additively. ID 0 disables the extension.
    fn update(&mut self, hs: &ExtensionHandshake) {
        for (name, &id) in &hs.extensions {
            if id == 0 {
                self.name_to_id.remove(name);
            } else {
                self.name_to_id.insert(name.clone(), id);
            }
        }
    }

    /// Look up the remote peer's message ID for an extension by name.
    fn id_for(&self, name: &str) -> Option<u8> {
        self.name_to_id.get(name).copied()
    }
}

/// Our local extension ID→name mapping. Defines what IDs we assign to incoming messages.
#[derive(Debug, Clone)]
pub struct LocalExtensionMap {
    id_to_name: HashMap<u8, String>,
}

/// The local ID we assign to ut_metadata (BEP 9).
pub const UT_METADATA_ID: u8 = 1;
/// The local ID we assign to ut_pex (BEP 11).
pub const UT_PEX_ID: u8 = 2;

impl Default for LocalExtensionMap {
    fn default() -> Self {
        let mut id_to_name = HashMap::new();
        id_to_name.insert(UT_METADATA_ID, UtMetadataMessage::NAME.to_string());
        id_to_name.insert(UT_PEX_ID, PexMessage::NAME.to_string());
        Self { id_to_name }
    }
}

impl LocalExtensionMap {
    /// Suppress negotiation and inbound PEX dispatch on private torrents.
    pub fn tracker_only(mut self) -> Self {
        self.id_to_name.remove(&UT_PEX_ID);
        self
    }

    /// Look up the extension name for a message ID we assigned.
    pub fn name_for(&self, id: u8) -> Option<&str> {
        self.id_to_name.get(&id).map(|s| s.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Command-side tests ──

    #[test]
    fn encode_empty_handshake() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert!(decoded.extensions.is_empty());
        assert!(decoded.listen_port.is_none());
        assert!(decoded.client_version.is_none());
    }

    #[test]
    fn encode_with_extensions() {
        let mut extensions = HashMap::new();
        extensions.insert("ut_metadata".to_string(), 1u8);
        extensions.insert("ut_pex".to_string(), 2u8);
        let hs = ExtensionHandshake {
            extensions,
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.extensions.get("ut_metadata"), Some(&1));
        assert_eq!(decoded.extensions.get("ut_pex"), Some(&2));
    }

    #[test]
    fn encode_with_optional_fields() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: Some(6881),
            client_version: Some("test 1.0".to_string()),
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: Some(250),
            metadata_size: None,
            upload_only: None,
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.listen_port, Some(6881));
        assert_eq!(decoded.client_version.as_deref(), Some("test 1.0"));
        assert_eq!(decoded.max_requests, Some(250));
    }

    #[test]
    fn encode_omits_none_fields() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        let bytes = hs.encode();
        // Only `m` key should be present — the encoded dict should be small
        // (just "d1:mde" = 6 bytes for empty m dict)
        let value: Value = serde_bencode::from_bytes(&bytes).unwrap();
        if let Value::Dict(d) = value {
            assert_eq!(d.len(), 1, "only 'm' key expected");
            assert!(d.contains_key(&b"m".to_vec()));
        } else {
            panic!("expected dict");
        }
    }

    #[test]
    fn ours_includes_version_string() {
        let local = LocalExtensionMap::default();
        let hs = ExtensionHandshake::ours(Some(6881), &local, None, false);
        assert_eq!(hs.client_version.as_deref(), Some("btdefrag 0.1.0"));
        assert_eq!(hs.listen_port, Some(6881));
        assert_eq!(hs.extensions.get("ut_metadata"), Some(&UT_METADATA_ID));
    }

    // ── Query-side tests ──

    #[test]
    fn decode_minimal_handshake() {
        // Just an empty `m` dict
        let bytes = b"d1:mdee";
        let hs = ExtensionHandshake::decode(bytes).unwrap();
        assert!(hs.extensions.is_empty());
        assert!(hs.listen_port.is_none());
        assert!(hs.client_version.is_none());
    }

    #[test]
    fn decode_full_handshake() {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        let mut m: HashMap<Vec<u8>, Value> = HashMap::new();
        m.insert(b"ut_pex".to_vec(), Value::Int(2));
        dict.insert(b"m".to_vec(), Value::Dict(m));
        dict.insert(b"p".to_vec(), Value::Int(6881));
        dict.insert(b"v".to_vec(), Value::Bytes(b"TestClient 1.0".to_vec()));
        dict.insert(b"reqq".to_vec(), Value::Int(500));
        dict.insert(b"yourip".to_vec(), Value::Bytes(vec![127, 0, 0, 1]));
        dict.insert(b"ipv4".to_vec(), Value::Bytes(vec![192, 168, 1, 1]));
        dict.insert(b"ipv6".to_vec(), Value::Bytes(vec![0; 16]));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();

        assert_eq!(hs.extensions.get("ut_pex"), Some(&2));
        assert_eq!(hs.listen_port, Some(6881));
        assert_eq!(hs.client_version.as_deref(), Some("TestClient 1.0"));
        assert_eq!(hs.max_requests, Some(500));
        assert_eq!(hs.your_ip, Some(vec![127, 0, 0, 1]));
        assert_eq!(hs.ipv4, Some([192, 168, 1, 1]));
        assert_eq!(hs.ipv6, Some([0; 16]));
    }

    #[test]
    fn decode_unknown_keys_ignored() {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(HashMap::new()));
        dict.insert(b"totally_unknown".to_vec(), Value::Int(42));
        dict.insert(b"another".to_vec(), Value::Bytes(b"whatever".to_vec()));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();
        assert!(hs.extensions.is_empty());
    }

    #[test]
    fn decode_invalid_bencode_errors() {
        let result = ExtensionHandshake::decode(b"not bencode at all!!!");
        assert!(result.is_err());
    }

    #[test]
    fn decode_yourip_ipv4() {
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(HashMap::new()));
        dict.insert(b"yourip".to_vec(), Value::Bytes(vec![10, 0, 0, 1]));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(hs.your_ip, Some(vec![10, 0, 0, 1]));
    }

    #[test]
    fn decode_yourip_ipv6() {
        let ipv6 = vec![0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(HashMap::new()));
        dict.insert(b"yourip".to_vec(), Value::Bytes(ipv6.clone()));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(hs.your_ip, Some(ipv6));
    }

    #[test]
    fn roundtrip_encode_decode() {
        let mut extensions = HashMap::new();
        extensions.insert("ut_metadata".to_string(), 1u8);
        extensions.insert("ut_pex".to_string(), 2u8);
        let original = ExtensionHandshake {
            extensions,
            listen_port: Some(6881),
            client_version: Some("btdefrag 0.1.0".to_string()),
            your_ip: Some(vec![192, 168, 0, 1]),
            ipv6: Some([1; 16]),
            ipv4: Some([10, 0, 0, 1]),
            max_requests: Some(250),
            metadata_size: Some(31235),
            upload_only: Some(true),
        };
        let bytes = original.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    fn outgoing_frames_follow_remote_remaps_and_disable() {
        let mut remote = PeerExtensionMap::default();
        let request = UtMetadataMessage::Request { piece: 37 };
        assert!(remote.frame(&request).is_none());
        for id in [255u8, 2, 11] {
            let handshake = format!("d1:md11:ut_metadatai{id}eee");
            remote.accept_handshake(handshake.as_bytes()).unwrap();
            let Some(PeerMessage::Extended { ext_id, payload }) = remote.frame(&request) else {
                panic!("expected negotiated extension frame")
            };
            assert_eq!(ext_id, id);
            assert_eq!(UtMetadataMessage::decode(&payload).unwrap(), request);
        }
        remote
            .accept_handshake(b"d1:md11:ut_metadatai0eee")
            .unwrap();
        assert!(remote.frame(&request).is_none());
    }

    #[test]
    fn peer_extension_map_update_additive() {
        let mut map = PeerExtensionMap::default();

        let hs1 = ExtensionHandshake {
            extensions: [("ut_metadata".to_string(), 1u8)].into_iter().collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        map.update(&hs1);
        assert_eq!(map.id_for("ut_metadata"), Some(1));

        // Second handshake adds ut_pex, doesn't remove ut_metadata
        let hs2 = ExtensionHandshake {
            extensions: [("ut_pex".to_string(), 2u8)].into_iter().collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        map.update(&hs2);
        assert_eq!(map.id_for("ut_metadata"), Some(1));
        assert_eq!(map.id_for("ut_pex"), Some(2));
    }

    #[test]
    fn peer_extension_map_disable_with_zero() {
        let mut map = PeerExtensionMap::default();

        let hs1 = ExtensionHandshake {
            extensions: [
                ("ut_metadata".to_string(), 1u8),
                ("ut_pex".to_string(), 2u8),
            ]
            .into_iter()
            .collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        map.update(&hs1);

        // Disable ut_metadata with ID 0
        let hs2 = ExtensionHandshake {
            extensions: [("ut_metadata".to_string(), 0u8)].into_iter().collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        map.update(&hs2);

        assert_eq!(map.id_for("ut_metadata"), None);
        assert_eq!(map.id_for("ut_pex"), Some(2));
    }

    #[test]
    fn local_extension_map_has_ut_metadata() {
        let local = LocalExtensionMap::default();
        assert_eq!(local.name_for(UT_METADATA_ID), Some("ut_metadata"));
        assert_eq!(local.name_for(UT_PEX_ID), Some("ut_pex"));
        assert_eq!(local.name_for(0), None);
        assert_eq!(local.name_for(255), None);
    }

    #[test]
    fn decode_spec_example() {
        // From BEP 10: d1:md11:LT_metadatai1e6:ut_pexi2ee1:pi6881e1:v13:µTorrent 1.2e
        // (using ASCII 'u' instead of µ for simplicity in the test — the point
        //  is structural correctness, not exact client string bytes)
        let mut m: HashMap<Vec<u8>, Value> = HashMap::new();
        m.insert(b"LT_metadata".to_vec(), Value::Int(1));
        m.insert(b"ut_pex".to_vec(), Value::Int(2));

        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(m));
        dict.insert(b"p".to_vec(), Value::Int(6881));
        dict.insert(
            b"v".to_vec(),
            Value::Bytes("µTorrent 1.2".as_bytes().to_vec()),
        );

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();

        assert_eq!(hs.extensions.get("LT_metadata"), Some(&1));
        assert_eq!(hs.extensions.get("ut_pex"), Some(&2));
        assert_eq!(hs.listen_port, Some(6881));
        assert_eq!(hs.client_version.as_deref(), Some("µTorrent 1.2"));
    }

    // ── BEP 9 metadata_size tests ──

    #[test]
    fn encode_decode_metadata_size() {
        let hs = ExtensionHandshake {
            extensions: [("ut_metadata".to_string(), 3u8)].into_iter().collect(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: Some(31235),
            upload_only: None,
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.metadata_size, Some(31235));
        assert_eq!(decoded.extensions.get("ut_metadata"), Some(&3));
    }

    #[test]
    fn decode_bep9_spec_example() {
        // BEP 9: {'m': {'ut_metadata': 3}, 'metadata_size': 31235}
        let mut m: HashMap<Vec<u8>, Value> = HashMap::new();
        m.insert(b"ut_metadata".to_vec(), Value::Int(3));
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(m));
        dict.insert(b"metadata_size".to_vec(), Value::Int(31235));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(hs.extensions.get("ut_metadata"), Some(&3));
        assert_eq!(hs.metadata_size, Some(31235));
    }

    #[test]
    fn ours_with_metadata_size() {
        let local = LocalExtensionMap::default();
        let hs = ExtensionHandshake::ours(Some(6881), &local, Some(99999), false);
        assert_eq!(hs.metadata_size, Some(99999));
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.metadata_size, Some(99999));
    }

    #[test]
    fn ours_without_metadata_size_omits_field() {
        let local = LocalExtensionMap::default();
        let hs = ExtensionHandshake::ours(Some(6881), &local, None, false);
        assert!(hs.metadata_size.is_none());
        let bytes = hs.encode();
        let value: Value = serde_bencode::from_bytes(&bytes).unwrap();
        if let Value::Dict(d) = value {
            assert!(!d.contains_key(&b"metadata_size".to_vec()));
        } else {
            panic!("expected dict");
        }
    }

    // ── BEP 21 upload_only tests ──

    #[test]
    fn encode_decode_upload_only_true() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: Some(true),
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.upload_only, Some(true));
    }

    #[test]
    fn encode_decode_upload_only_false() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: Some(false),
        };
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.upload_only, Some(false));
    }

    #[test]
    fn upload_only_none_omits_field() {
        let hs = ExtensionHandshake {
            extensions: HashMap::new(),
            listen_port: None,
            client_version: None,
            your_ip: None,
            ipv6: None,
            ipv4: None,
            max_requests: None,
            metadata_size: None,
            upload_only: None,
        };
        let bytes = hs.encode();
        let value: Value = serde_bencode::from_bytes(&bytes).unwrap();
        if let Value::Dict(d) = value {
            assert!(!d.contains_key(&b"upload_only".to_vec()));
        } else {
            panic!("expected dict");
        }
    }

    #[test]
    fn decode_bep21_spec_example() {
        // BEP 21: {'m': {'ut_metadata': 3}, 'upload_only': 1}
        let mut m: HashMap<Vec<u8>, Value> = HashMap::new();
        m.insert(b"ut_metadata".to_vec(), Value::Int(3));
        let mut dict: HashMap<Vec<u8>, Value> = HashMap::new();
        dict.insert(b"m".to_vec(), Value::Dict(m));
        dict.insert(b"upload_only".to_vec(), Value::Int(1));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        let hs = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(hs.extensions.get("ut_metadata"), Some(&3));
        assert_eq!(hs.upload_only, Some(true));
    }

    #[test]
    fn ours_with_upload_only_true() {
        let local = LocalExtensionMap::default();
        let hs = ExtensionHandshake::ours(Some(6881), &local, None, true);
        assert_eq!(hs.upload_only, Some(true));
        let bytes = hs.encode();
        let decoded = ExtensionHandshake::decode(&bytes).unwrap();
        assert_eq!(decoded.upload_only, Some(true));
    }

    #[test]
    fn ours_with_upload_only_false_omits_field() {
        let local = LocalExtensionMap::default();
        let hs = ExtensionHandshake::ours(Some(6881), &local, None, false);
        assert!(hs.upload_only.is_none());
        let bytes = hs.encode();
        let value: Value = serde_bencode::from_bytes(&bytes).unwrap();
        if let Value::Dict(d) = value {
            assert!(!d.contains_key(&b"upload_only".to_vec()));
        } else {
            panic!("expected dict");
        }
    }
}
