//! BEP 20 peer IDs. A prefix gives a diagnostic hint only. Swarm membership,
//! uniqueness and self-connection checks always use all twenty opaque bytes.
use rand::{
    Rng,
    distr::{Alphanumeric, Distribution, StandardUniform},
};
use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId([u8; 20]);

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

impl Distribution<PeerId> for StandardUniform {
    fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> PeerId {
        let mut bytes = [0; 20];
        bytes[..8].copy_from_slice(b"-BD0010-");
        for byte in &mut bytes[8..] {
            *byte = rng.sample(Alphanumeric);
        }
        PeerId(bytes)
    }
}

enum Hint {
    Azureus(&'static str, [u8; 4]),
    Shadow(&'static str, Vec<u8>),
    Other(&'static str, String),
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Peer IDs can contain nicknames, control bytes or a stable hash.
        // Restrict diagnostics to known labels and validated versions.
        let hint = self.identify();
        let (name, version) = match &hint {
            Some(Hint::Azureus(name, digits)) => (*name, digits.as_slice()),
            Some(Hint::Shadow(name, digits)) => (*name, digits.as_slice()),
            Some(Hint::Other(name, version)) => {
                return if version.is_empty() {
                    f.write_str(name)
                } else {
                    write!(f, "{name} {version}")
                };
            }
            None => return f.write_str("unidentified"),
        };
        f.write_str(name)?;
        for (i, n) in version.iter().enumerate() {
            let separator = if i == 0 { " " } else { "." };
            write!(f, "{separator}{n}")?;
        }
        Ok(())
    }
}

impl PeerId {
    pub(crate) fn client_hint(&self) -> Option<String> {
        self.identify().map(|_| self.to_string())
    }

    fn identify(&self) -> Option<Hint> {
        // O and Q are overloaded in the Shadow registry. Prefer a complete
        // Opera or Queen Bee signature before attempting that convention.
        self.mainline()
            .or_else(|| self.special())
            .or_else(|| self.azureus())
            .or_else(|| self.shadow())
    }

    fn mainline(&self) -> Option<Hint> {
        let name = match self.0[0] {
            b'M' => "Mainline",
            b'Q' => "Queen Bee",
            _ => return None,
        };
        let mut fields = self.0[1..].splitn(4, |&ch| ch == b'-');
        let mut numbers = Vec::with_capacity(3);
        for _ in 0..3 {
            let digits = fields.next()?;
            if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                return None;
            }
            numbers.push(std::str::from_utf8(digits).ok()?);
        }
        let tail = fields.next()?;
        let padding = tail.len().saturating_sub(12);
        tail[..padding]
            .iter()
            .all(|&ch| ch == b'-')
            .then(|| Hint::Other(name, numbers.join(".")))
    }

    fn special(&self) -> Option<Hint> {
        let b = &self.0;
        Some(match b {
            _ if b.starts_with(b"exbc") || b.starts_with(b"FUTB") => {
                let name = if &b[6..10] == b"LORD" {
                    "BitLord"
                } else {
                    "BitComet"
                };
                Hint::Other(name, format!("{}.{:02}", b[4], b[5]))
            }
            [
                b'X',
                b'B',
                b'T',
                a,
                b,
                c,
                flag @ (b'd' | b'-'),
                b'-',
                tail @ ..,
            ] if [a, b, c].into_iter().all(u8::is_ascii_digit)
                && tail.iter().all(u8::is_ascii_alphanumeric) =>
            {
                let mode = if *flag == b'd' { " (debug)" } else { "" };
                Hint::Other(
                    "XBT Client",
                    format!("{}.{}.{}{mode}", a - b'0', b - b'0', c - b'0'),
                )
            }
            [b'O', b'P', ..]
                if b[2..6].iter().all(u8::is_ascii_digit)
                    && b[6..]
                        .iter()
                        .all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase()) =>
            {
                Hint::Other(
                    "Opera",
                    format!("build {}", std::str::from_utf8(&b[2..6]).ok()?),
                )
            }
            [b'-', b'M', b'L', ..] | [b'A', b'P', ..] => {
                let (name, start) = if b[0] == b'-' {
                    ("MLdonkey", 3)
                } else {
                    ("AllPeers", 2)
                };
                let end = start + b[start..].iter().position(|&ch| ch == b'-')?;
                let version = &b[start..end];
                if start == 3 && !version.contains(&b'.') {
                    return None;
                }
                if !version
                    .split(|&ch| ch == b'.')
                    .all(|n| !n.is_empty() && n.iter().all(u8::is_ascii_digit))
                {
                    return None;
                }
                Hint::Other(name, std::str::from_utf8(version).ok()?.to_owned())
            }
            [b'-', b'B', b'O', b'W', ..]
                if b[4..7].iter().all(u8::is_ascii_alphanumeric)
                    && b[7] == b'-'
                    && b[8..].iter().all(u8::is_ascii_uppercase) =>
            {
                let version = match &b[4..7] {
                    b"A0C" => "1.0.6",
                    code => std::str::from_utf8(code).ok()?,
                };
                Hint::Other("Bits on Wheels", version.to_owned())
            }
            _ if b.starts_with(b"AZ2500BT") => Hint::Other("BitTyrant", "1.1".into()),
            _ if b.starts_with(b"346------") => Hint::Other("TorrenTopia", "1.90".into()),
            [0, n @ (2 | 3), b'B', b'S', ..] => Hint::Other("BitSpirit", format!("{n}.x")),
            [a, b, b'R', b'S', ..] if a.is_ascii_digit() && b.is_ascii_digit() => {
                Hint::Other("Rufus", format!("{}.{}", a - b'0', b - b'0'))
            }
            [b'-', b'G', b'3', ..] => Hint::Other("G3 Torrent", String::new()),
            [b'-', b'F', b'G', ..] if b[3..7].iter().all(u8::is_ascii_digit) => {
                Hint::Other("FlashGet", std::str::from_utf8(&b[3..7]).ok()?.to_owned())
            }
            _ => return None,
        })
    }

    fn azureus(&self) -> Option<Hint> {
        let b = &self.0;
        if b[0] != b'-'
            || b[7] != b'-'
            || !b[1..3].iter().all(u8::is_ascii_graphic)
            || !b[3..7].iter().all(u8::is_ascii_digit)
        {
            return None;
        }
        let digits = std::array::from_fn(|i| b[i + 3] - b'0');
        let name = match std::str::from_utf8(&b[1..3]).ok()? {
            "AG" | "A~" => "Ares",
            "AR" => "Arctic",
            "AV" => "Avicora",
            "AX" => "BitPump",
            "AZ" => "Azureus",
            "BB" => "BitBuddy",
            "BC" => "BitComet",
            // BEP 20 lists BD as unidentified. Only our exact prefix is a local hint.
            "BD" if &b[3..7] == b"0010" => "btdefrag",
            "BD" => "BD",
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
        };
        Some(Hint::Azureus(name, digits))
    }

    fn shadow(&self) -> Option<Hint> {
        const SYMBOLS: &[u8; 64] =
            b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz.-";
        let b = &self.0;
        if &b[6..9] != b"---" {
            return None;
        }
        let name = match b[0] {
            b'A' => "ABC",
            b'O' => "Osprey Permaseed",
            b'Q' => "BTQueue",
            b'R' => "Tribler",
            b'S' => "Shadow",
            b'T' => "BitTornado",
            b'U' => "UPnP NAT Bit Torrent",
            _ => return None,
        };
        // Only trailing dashes are padding. Interior '-' is the 64th symbol.
        let last = b[1..6].iter().rposition(|&ch| ch != b'-')?;
        let version = b[1..=last + 1]
            .iter()
            .map(|ch| SYMBOLS.iter().position(|v| v == ch).map(|n| n as u8))
            .collect::<Option<Vec<_>>>()?;
        Some(Hint::Shadow(name, version))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{SeedableRng, rngs::StdRng};
    use serde_json::json;

    fn prefix(bytes: &[u8]) -> PeerId {
        let mut wire = [b'a'; 20];
        wire[..bytes.len()].copy_from_slice(bytes);
        PeerId::from(wire)
    }

    #[test]
    fn a_shared_version_prefix_does_not_make_two_peers_interchangeable() {
        let mut rng = StdRng::seed_from_u64(0x20b1_7000);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..256 {
            let peer: PeerId = rng.random();
            let wire = <[u8; 20]>::from(peer);
            assert_eq!(&wire[..8], b"-BD0010-");
            assert!(wire[8..].iter().all(u8::is_ascii_alphanumeric));
            assert_eq!(PeerId::from(wire).to_string(), "btdefrag 0.0.1.0");
            assert!(seen.insert(peer));
        }
        assert_eq!(prefix(b"-BD0300-").to_string(), "BD 0.3.0.0");
    }

    #[test]
    fn spec_vectors_include_ambiguous_prefixes_and_private_suffixes() {
        let examples: &[(&[u8], &str)] = &[
            (b"-AZ2060-", "Azureus 2.0.6.0"),
            (b"-qB4710-", "qBittorrent 4.7.1.0"),
            (b"-TR4040-", "Transmission 4.0.4.0"),
            (b"-ST1050-", "SymTorrent 1.0.5.0"),
            (b"-st1050-", "sharktorrent 1.0.5.0"),
            (b"-UT3550-", "µTorrent 3.5.5.0"),
            (b"-LT2020-", "libtorrent 2.0.2.0"),
            (b"-lt2020-", "libTorrent 2.0.2.0"),
            (b"-NP0201-", "NP 0.2.0.1"),
            (b"-wF2200-", "wF 2.2.0.0"),
            (b"-ZZ9999-", "Unknown 9.9.9.9"),
            (b"M4-3-6--", "Mainline 4.3.6"),
            (b"M4-20-8-", "Mainline 4.20.8"),
            (b"Q1-0-0--", "Queen Bee 1.0.0"),
            (b"Q1-10-0-", "Queen Bee 1.10.0"),
            (b"Q101-----", "BTQueue 1.0.1"),
            (b"S58B-----", "Shadow 5.8.11"),
            (b"T03C-----", "BitTornado 0.3.12"),
            (b"A310-----", "ABC 3.1.0"),
            (b"O47Z-----", "Osprey Permaseed 4.7.35"),
            (b"R1az.3---", "Tribler 1.36.61.62.3"),
            (b"U4-5-----", "UPnP NAT Bit Torrent 4.63.5"),
            (b"exbc\x01\x1e", "BitComet 1.30"),
            (b"exbc\x02\x05LORD", "BitLord 2.05"),
            (b"FUTB\x00\x3a", "BitComet 0.58"),
            (b"XBT054d-", "XBT Client 0.5.4 (debug)"),
            (b"XBT054--", "XBT Client 0.5.4"),
            (b"OP9451", "Opera build 9451"),
            (b"-ML2.7.2-kgjjfkd", "MLdonkey 2.7.2"),
            (b"-BOWA0C-ABCDEFGHIJKL", "Bits on Wheels 1.0.6"),
            (b"AZ2500BT", "BitTyrant 1.1"),
            (b"346------", "TorrenTopia 1.90"),
            (b"\x00\x03BS", "BitSpirit 3.x"),
            (b"\x00\x02BS", "BitSpirit 2.x"),
            (b"12RSnickname", "Rufus 1.2"),
            (b"-G3nickname\r\n", "G3 Torrent"),
            (b"-FG0180", "FlashGet 0180"),
            (b"AP0.9.2-", "AllPeers 0.9.2"),
        ];
        for &(wire, expected) in examples {
            assert_eq!(prefix(wire).to_string(), expected, "{wire:?}");
        }
    }

    #[test]
    fn malformed_ids_stay_opaque_and_never_leak_into_diagnostics() {
        for bytes in [
            b"-AZ2\n60-".as_slice(),
            b"-qB3X00-",
            b"M1--3---",
            b"T03C---",
            b"S58B--",
            b"Rinvalid",
            b"XBT054x-",
            b"XBT054--\0",
            b"OP9451F",
            b"-ML2..7-",
            b"AP3.\n2-",
            b"-BOWA0C-Z",
            &[0; 20],
            &[0xff; 20],
        ] {
            let id = prefix(bytes);
            assert_eq!(id.to_string(), "unidentified", "{bytes:?}");
            assert_eq!(&<[u8; 20]>::from(id)[..bytes.len()], bytes);
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0020() {
        let observed = |peer: PeerId| {
            let (client, component) = match peer.identify() {
                Some(Hint::Azureus("Azureus", digits)) => ("Azureus", i32::from(digits[1])),
                Some(Hint::Shadow("Shadow", digits)) => ("Shadow", i32::from(digits[1])),
                None => ("Opaque", -1),
                _ => panic!("unexpected client for {peer}"),
            };
            json!({"client":client,"component":component})
        };
        let mut run = vec![json!({"state":observed(PeerId::from([0;20]))})];
        for (shadow, base, at, last) in [
            (false, prefix(b"-AZ2060-"), 4, 7),
            (true, prefix(b"S58B-----"), 2, 8),
        ] {
            for byte in 0..=u8::MAX {
                for terminated in [false, true] {
                    let mut wire = <[u8; 20]>::from(base);
                    wire[at] = byte;
                    if !terminated {
                        wire[last] = b'!';
                    }
                    run.push(json!({"action":"observe","args":[shadow,byte,terminated],"state":observed(PeerId::from(wire))}));
                }
            }
        }
        crate::bep::conformance::trace(20, run);
    }
}
