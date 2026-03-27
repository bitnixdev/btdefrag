// BEP 20 — Peer ID Conventions
//
// The 20-byte peer_id encodes client identity and version.
// btdefrag uses Azureus-style: `-BD0010-` + 12 random alphanumeric.
//
// This module provides:
//   - PeerId: a value type wrapping [u8; 20]
//   - PeerId::generate(): produce our own Azureus-style peer ID (command)
//   - PeerId::identify_client(): parse a remote peer ID into client info (query)

use std::fmt;

/// BEP 20 client identifier prefix for btdefrag.
const CLIENT_PREFIX: &[u8; 8] = b"-BD0010-";

/// Characters used for the random suffix (alphanumeric per BEP 20).
const RANDOM_CHARSET: &[u8] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// A 20-byte peer ID as defined by BEP 3, with encoding conventions from BEP 20.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId(pub [u8; 20]);

/// Identified client software and version parsed from a peer ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientIdentity {
    pub client: String,
    pub version: String,
}

impl PeerId {
    /// Generate a new BEP 20 Azureus-style peer ID for btdefrag.
    ///
    /// Format: `-BD0010-` (8 bytes) + 12 random alphanumeric bytes.
    pub fn generate() -> Self {
        use rand::Rng;
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(CLIENT_PREFIX);
        let mut rng = rand::rng();
        for byte in &mut bytes[8..] {
            *byte = RANDOM_CHARSET[rng.random_range(0..RANDOM_CHARSET.len())];
        }
        Self(bytes)
    }

    /// Return the raw 20-byte array.
    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    /// Identify the client software from a peer ID using BEP 20 conventions.
    ///
    /// Attempts Azureus-style first (`-XX1234-`), then Shadow-style (`Xnnnnn-`),
    /// then known special formats.
    pub fn identify_client(&self) -> Option<ClientIdentity> {
        let b = &self.0;

        // Azureus-style: -XX1234- (dash, 2-char client, 4 version digits, dash)
        if b[0] == b'-' && b[7] == b'-' {
            let client_code = &b[1..3];
            let version_bytes = &b[3..7];
            if let (Ok(code), true) = (
                std::str::from_utf8(client_code),
                version_bytes.iter().all(|c| c.is_ascii()),
            ) {
                let client = azureus_client_name(code).to_string();
                let version = version_bytes
                    .iter()
                    .map(|&c| format!("{}", c as char))
                    .collect::<Vec<_>>()
                    .join(".");
                return Some(ClientIdentity { client, version });
            }
        }

        // MLdonkey: "-ML" + dotted version (must check before Shadow since M is alphabetic)
        if b.starts_with(b"-ML") {
            let rest = &b[3..];
            let end = rest.iter().position(|&c| c == b'-').unwrap_or(rest.len());
            let version = std::str::from_utf8(&rest[..end]).unwrap_or("?");
            return Some(ClientIdentity {
                client: "MLdonkey".to_string(),
                version: version.to_string(),
            });
        }

        // BitComet: starts with "exbc" (or "FUTB" for patched)
        if b.starts_with(b"exbc") || b.starts_with(b"FUTB") {
            let major = b[4] as u32;
            let minor = b[5] as u32;
            let client = if b[6..10] == *b"LORD" {
                "BitLord"
            } else {
                "BitComet"
            };
            return Some(ClientIdentity {
                client: client.to_string(),
                version: format!("{major}.{minor:02}"),
            });
        }

        // XBT: "XBT" + 3 ascii digits + (d or -)
        if b.starts_with(b"XBT") && b[3..6].iter().all(|c| c.is_ascii_digit()) {
            let version = format!(
                "{}.{}.{}{}",
                b[3] as char,
                b[4] as char,
                b[5] as char,
                if b[6] == b'd' { " (debug)" } else { "" }
            );
            return Some(ClientIdentity {
                client: "XBT Client".to_string(),
                version,
            });
        }

        // Opera: "OP" + 4-digit build number (must check before Shadow since O matches Osprey)
        if b.starts_with(b"OP") && b[2..6].iter().all(|c| c.is_ascii_digit()) {
            let build = std::str::from_utf8(&b[2..6]).unwrap_or("?");
            return Some(ClientIdentity {
                client: "Opera".to_string(),
                version: format!("build {build}"),
            });
        }

        // Shadow-style: first byte is client letter, then up to 5 version chars, padded with dashes
        if b[0].is_ascii_alphabetic() {
            let client_byte = b[0];
            let version_end = b[1..6]
                .iter()
                .position(|&c| c == b'-')
                .unwrap_or(5);
            let version_bytes = &b[1..1 + version_end];
            if version_bytes
                .iter()
                .all(|c| shadow_version_char(*c))
            {
                if let Some(name) = shadow_client_name(client_byte) {
                    let version = std::str::from_utf8(version_bytes)
                        .unwrap_or("?")
                        .to_string();
                    return Some(ClientIdentity {
                        client: name.to_string(),
                        version,
                    });
                }
            }
        }

        None
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId({})", hex::encode(self.0))
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Show the human-readable prefix if ASCII, otherwise hex
        let ascii_end = self.0.iter().position(|b| !b.is_ascii_graphic() && *b != b'-').unwrap_or(20);
        if ascii_end >= 8 {
            let prefix = std::str::from_utf8(&self.0[..8]).unwrap_or("????????");
            write!(f, "{prefix}...")
        } else {
            write!(f, "{}", hex::encode(self.0))
        }
    }
}

impl From<[u8; 20]> for PeerId {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

impl From<PeerId> for [u8; 20] {
    fn from(id: PeerId) -> Self {
        id.0
    }
}

impl AsRef<[u8; 20]> for PeerId {
    fn as_ref(&self) -> &[u8; 20] {
        &self.0
    }
}

impl std::ops::Deref for PeerId {
    type Target = [u8; 20];
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Resolve Azureus-style 2-letter client codes to names.
fn azureus_client_name(code: &str) -> &'static str {
    match code {
        "AG" | "A~" => "Ares",
        "AR" => "Arctic",
        "AV" => "Avicora",
        "AX" => "BitPump",
        "AZ" => "Azureus",
        "BB" => "BitBuddy",
        "BC" => "BitComet",
        "BD" => "btdefrag",
        "BF" => "Bitflu",
        "BG" => "BTG",
        "BR" => "BitRocket",
        "BS" => "BTSlave",
        "BX" => "Bittorrent X",
        "CD" => "Enhanced CTorrent",
        "CT" => "CTorrent",
        "DE" => "Deluge",
        "DP" => "Propagate Data Client",
        "EB" => "EBit",
        "ES" => "electric sheep",
        "FT" => "FoxTorrent",
        "FW" => "FrostWire",
        "FX" => "Freebox BitTorrent",
        "GS" => "GSTorrent",
        "HL" => "Halite",
        "HN" => "Hydranode",
        "KG" => "KGet",
        "KT" => "KTorrent",
        "LH" => "LH-ABC",
        "LP" => "Lphant",
        "LT" => "libtorrent",
        "lt" => "libTorrent",
        "LW" => "LimeWire",
        "MO" => "MonoTorrent",
        "MP" => "MooPolice",
        "MR" => "Miro",
        "MT" => "MoonlightTorrent",
        "NP" => "NP",
        "NX" => "Net Transport",
        "PD" => "Pando",
        "qB" => "qBittorrent",
        "QD" => "QQDownload",
        "QT" => "Qt 4 Torrent example",
        "RT" => "Retriever",
        "S~" => "Shareaza alpha/beta",
        "SB" => "Swiftbit",
        "SS" => "SwarmScope",
        "ST" => "SymTorrent",
        "st" => "sharktorrent",
        "SZ" => "Shareaza",
        "TN" => "TorrentDotNET",
        "TR" => "Transmission",
        "TS" => "Torrentstorm",
        "TT" => "TuoTu",
        "UL" => "uLeecher!",
        "UT" => "µTorrent",
        "UW" => "µTorrent Web",
        "VG" => "Vagaa",
        "WD" => "WebTorrent Desktop",
        "wF" => "wF",
        "WT" => "BitLet",
        "WW" => "WebTorrent",
        "WY" => "FireTorrent",
        "XL" => "Xunlei",
        "XT" => "XanTorrent",
        "XX" => "Xtorrent",
        "ZT" => "ZipTorrent",
        _ => "Unknown",
    }
}

/// Check if a byte is a valid Shadow-style version character.
fn shadow_version_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'.' || b == b'-'
}

/// Resolve Shadow-style single-letter client codes to names.
fn shadow_client_name(b: u8) -> Option<&'static str> {
    match b {
        b'A' => Some("ABC"),
        b'O' => Some("Osprey Permaseed"),
        b'Q' => Some("BTQueue"),
        b'R' => Some("Tribler"),
        b'S' => Some("Shadow"),
        b'T' => Some("BitTornado"),
        b'U' => Some("UPnP NAT Bit Torrent"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Generation tests (command side) ──────────────────────────────

    #[test]
    fn generated_peer_id_is_20_bytes() {
        let id = PeerId::generate();
        assert_eq!(id.0.len(), 20);
    }

    #[test]
    fn generated_peer_id_has_azureus_prefix() {
        let id = PeerId::generate();
        assert_eq!(&id.0[..8], b"-BD0010-");
    }

    #[test]
    fn generated_peer_id_suffix_is_alphanumeric() {
        let id = PeerId::generate();
        for &b in &id.0[8..] {
            assert!(
                b.is_ascii_alphanumeric(),
                "byte {b:#04x} ({}) is not alphanumeric",
                b as char
            );
        }
    }

    #[test]
    fn generated_peer_ids_are_unique() {
        let ids: Vec<PeerId> = (0..100).map(|_| PeerId::generate()).collect();
        for i in 0..ids.len() {
            for j in (i + 1)..ids.len() {
                assert_ne!(ids[i], ids[j], "collision at index {i} and {j}");
            }
        }
    }

    #[test]
    fn generated_peer_id_suffix_uses_full_charset() {
        // Generate many IDs and check that we see digits, uppercase, and lowercase
        let mut seen_digit = false;
        let mut seen_upper = false;
        let mut seen_lower = false;
        for _ in 0..200 {
            let id = PeerId::generate();
            for &b in &id.0[8..] {
                if b.is_ascii_digit() {
                    seen_digit = true;
                }
                if b.is_ascii_uppercase() {
                    seen_upper = true;
                }
                if b.is_ascii_lowercase() {
                    seen_lower = true;
                }
            }
            if seen_digit && seen_upper && seen_lower {
                break;
            }
        }
        assert!(seen_digit, "no digits seen in suffix");
        assert!(seen_upper, "no uppercase seen in suffix");
        assert!(seen_lower, "no lowercase seen in suffix");
    }

    // ── Azureus-style parsing tests (query side) ─────────────────────

    #[test]
    fn identify_btdefrag() {
        let id = PeerId::generate();
        let info = id.identify_client().expect("should identify btdefrag");
        assert_eq!(info.client, "btdefrag");
        assert_eq!(info.version, "0.0.1.0");
    }

    #[test]
    fn identify_azureus() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-AZ2060-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Azureus");
        assert_eq!(info.version, "2.0.6.0");
    }

    #[test]
    fn identify_transmission() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-TR4040-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Transmission");
        assert_eq!(info.version, "4.0.4.0");
    }

    #[test]
    fn identify_qbittorrent() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-qB4710-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "qBittorrent");
        assert_eq!(info.version, "4.7.1.0");
    }

    #[test]
    fn identify_utorrent() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-UT3550-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "µTorrent");
    }

    #[test]
    fn identify_deluge() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-DE2080-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Deluge");
        assert_eq!(info.version, "2.0.8.0");
    }

    #[test]
    fn identify_libtorrent() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-LT2020-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "libtorrent");
    }

    #[test]
    fn identify_unknown_azureus_style() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"-ZZ9999-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Unknown");
        assert_eq!(info.version, "9.9.9.9");
    }

    // ── Shadow-style parsing tests ───────────────────────────────────

    #[test]
    fn identify_shadow() {
        let mut bytes = [0u8; 20];
        bytes[..9].copy_from_slice(b"S58B-----");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Shadow");
        assert_eq!(info.version, "58B");
    }

    #[test]
    fn identify_bittornado() {
        let mut bytes = [0u8; 20];
        bytes[..9].copy_from_slice(b"T03C-----");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "BitTornado");
        assert_eq!(info.version, "03C");
    }

    #[test]
    fn identify_abc() {
        let mut bytes = [0u8; 20];
        bytes[..9].copy_from_slice(b"A310-----");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "ABC");
    }

    // ── Special format parsing tests ─────────────────────────────────

    #[test]
    fn identify_bitcomet() {
        let mut bytes = [0u8; 20];
        bytes[..4].copy_from_slice(b"exbc");
        bytes[4] = 1;  // major version 1
        bytes[5] = 30; // minor version 30
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "BitComet");
        assert_eq!(info.version, "1.30");
    }

    #[test]
    fn identify_bitlord() {
        let mut bytes = [0u8; 20];
        bytes[..4].copy_from_slice(b"exbc");
        bytes[4] = 2;
        bytes[5] = 5;
        bytes[6..10].copy_from_slice(b"LORD");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "BitLord");
        assert_eq!(info.version, "2.05");
    }

    #[test]
    fn identify_bitcomet_futb_patch() {
        let mut bytes = [0u8; 20];
        bytes[..4].copy_from_slice(b"FUTB");
        bytes[4] = 0;
        bytes[5] = 58;
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "BitComet");
    }

    #[test]
    fn identify_xbt_release() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"XBT054--");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "XBT Client");
        assert_eq!(info.version, "0.5.4");
    }

    #[test]
    fn identify_xbt_debug() {
        let mut bytes = [0u8; 20];
        bytes[..8].copy_from_slice(b"XBT054d-");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "XBT Client");
        assert_eq!(info.version, "0.5.4 (debug)");
    }

    #[test]
    fn identify_opera() {
        let mut bytes = [0u8; 20];
        bytes[..6].copy_from_slice(b"OP9451");
        // rest is random hex digits
        for b in &mut bytes[6..] {
            *b = b'a';
        }
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "Opera");
        assert_eq!(info.version, "build 9451");
    }

    #[test]
    fn identify_mldonkey() {
        let mut bytes = [0u8; 20];
        bytes[..15].copy_from_slice(b"-ML2.7.2-kgjjfk");
        let id = PeerId::from(bytes);
        let info = id.identify_client().unwrap();
        assert_eq!(info.client, "MLdonkey");
        assert_eq!(info.version, "2.7.2");
    }

    // ── Edge cases ───────────────────────────────────────────────────

    #[test]
    fn all_zeros_returns_none() {
        let id = PeerId::from([0u8; 20]);
        assert!(id.identify_client().is_none());
    }

    #[test]
    fn random_bytes_returns_none() {
        // Non-ASCII garbage that doesn't match any format
        let id = PeerId::from([0xFF; 20]);
        assert!(id.identify_client().is_none());
    }

    // ── Conversion / trait tests ─────────────────────────────────────

    #[test]
    fn from_raw_bytes_roundtrip() {
        let raw = [0x42u8; 20];
        let id = PeerId::from(raw);
        let back: [u8; 20] = id.into();
        assert_eq!(raw, back);
    }

    #[test]
    fn as_bytes_returns_inner() {
        let id = PeerId::generate();
        assert_eq!(id.as_bytes(), &id.0);
    }

    #[test]
    fn deref_to_byte_array() {
        let id = PeerId::generate();
        let slice: &[u8; 20] = &*id;
        assert_eq!(slice, &id.0);
    }

    #[test]
    fn display_shows_prefix() {
        let id = PeerId::generate();
        let s = format!("{id}");
        assert!(s.starts_with("-BD0010-"), "display was: {s}");
    }

    #[test]
    fn debug_shows_hex() {
        let id = PeerId::from([0xAB; 20]);
        let s = format!("{id:?}");
        assert!(s.contains("abababab"), "debug was: {s}");
    }

    #[test]
    fn peer_id_equality() {
        let a = PeerId::from([1u8; 20]);
        let b = PeerId::from([1u8; 20]);
        let c = PeerId::from([2u8; 20]);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn peer_id_hash_consistent() {
        use std::collections::HashSet;
        let a = PeerId::from([1u8; 20]);
        let b = PeerId::from([1u8; 20]);
        let mut set = HashSet::new();
        set.insert(a);
        assert!(set.contains(&b));
    }

    // ── BEP 20 spec compliance ───────────────────────────────────────

    #[test]
    fn azureus_style_format_matches_spec() {
        // BEP 20: dash, 2 char client, 4 ascii digits, dash, 12 random
        let id = PeerId::generate();
        assert_eq!(id.0[0], b'-', "must start with dash");
        assert_eq!(&id.0[1..3], b"BD", "client code must be BD");
        for &b in &id.0[3..7] {
            assert!(
                b.is_ascii_digit(),
                "version digit {b:#04x} is not ascii digit"
            );
        }
        assert_eq!(id.0[7], b'-', "must have trailing dash after version");
    }

    #[test]
    fn all_known_azureus_clients_from_spec() {
        // Verify every client code from the BEP 20 spec resolves to a name
        let codes = [
            "AG", "A~", "AR", "AV", "AX", "AZ", "BB", "BC", "BF", "BG", "BR", "BS", "BX",
            "CD", "CT", "DE", "DP", "EB", "ES", "FT", "FW", "FX", "GS", "HL", "HN", "KG",
            "KT", "LH", "LP", "LT", "lt", "LW", "MO", "MP", "MR", "MT", "NX", "PD", "qB",
            "QD", "QT", "RT", "S~", "SB", "SS", "ST", "st", "SZ", "TN", "TR", "TS", "TT",
            "UL", "UT", "UW", "VG", "WD", "WT", "WW", "WY", "XL", "XT", "XX", "ZT",
        ];
        for code in codes {
            let name = azureus_client_name(code);
            assert_ne!(
                name, "Unknown",
                "BEP 20 client code {code:?} should have a known name"
            );
        }
    }

    #[test]
    fn unidentified_clients_from_spec() {
        // BEP 20 lists BD, NP, and wF as "seen in the wild" without identification
        // BD is btdefrag, NP and wF are listed but unidentified
        let codes = ["BD", "NP", "wF"];
        for code in codes {
            let name = azureus_client_name(code);
            assert_ne!(name, "Unknown", "{code} is a known code from BEP 20");
        }
    }

    #[test]
    fn shadow_version_charset_matches_spec() {
        // BEP 20: "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz.-"
        for b in b'0'..=b'9' {
            assert!(shadow_version_char(b), "{} should be valid", b as char);
        }
        for b in b'A'..=b'Z' {
            assert!(shadow_version_char(b), "{} should be valid", b as char);
        }
        for b in b'a'..=b'z' {
            assert!(shadow_version_char(b), "{} should be valid", b as char);
        }
        assert!(shadow_version_char(b'.'));
        assert!(shadow_version_char(b'-'));
        assert!(!shadow_version_char(b'!'));
        assert!(!shadow_version_char(b' '));
    }

    #[test]
    fn all_known_shadow_clients_from_spec() {
        let codes = [b'A', b'O', b'Q', b'R', b'S', b'T', b'U'];
        for code in codes {
            assert!(
                shadow_client_name(code).is_some(),
                "Shadow code {:?} should have a name",
                code as char
            );
        }
    }
}
