//! BEP 47 file properties shared by v1 lists and v2 file trees.
//! Symlink targets describe metadata only. Never follow links from the network.
use crate::bep::bep_0003::metainfo::PathComponent;
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;
use std::collections::HashMap;

type Fields = HashMap<Vec<u8>, Value>;

#[derive(Clone, Debug, Default)]
pub struct FileProperties {
    padding: bool,
    hidden: bool,
    executable: bool,
    target: Option<String>,
    hint: Option<[u8; 20]>,
}

impl FileProperties {
    pub(crate) fn require_sha1_hint(&self) -> Result<[u8; 20]> {
        self.hint
            .context("BEP 49 root items require a 20-byte sha1 hint")
    }

    /// Determine length together with the attributes. Only a symlink may
    /// omit its length, and must still contribute zero bytes.
    pub fn read(fields: &Fields) -> Result<(i64, Self)> {
        let flags = match fields.get(b"attr".as_slice()) {
            Some(Value::Bytes(flags)) => flags.as_slice(),
            _ => &[],
        };
        let padding = flags.contains(&b'p');
        let symlink = flags.contains(&b'l');
        ensure!(
            !(padding && symlink),
            "conflicting padding and symlink attributes"
        );
        let size = match fields.get(b"length".as_slice()) {
            Some(Value::Int(n)) if *n >= 0 => *n,
            None if symlink => 0,
            _ => bail!("missing or invalid file length"),
        };
        let target = if symlink {
            ensure!(size == 0, "nonempty symlink");
            let path = fields
                .get(b"symlink path".as_slice())
                .context("missing symlink target")?;
            Some(Self::relative(path)?)
        } else {
            None
        };
        // Malformed optional hints cannot invalidate otherwise usable files.
        let hint = match fields.get(b"sha1".as_slice()) {
            Some(Value::Bytes(bytes)) => bytes.as_slice().try_into().ok(),
            _ => None,
        };
        Ok((
            size,
            Self {
                padding,
                hidden: flags.contains(&b'h'),
                executable: flags.contains(&b'x'),
                target,
                hint,
            },
        ))
    }

    fn relative(path: &Value) -> Result<String> {
        let Value::List(parts) = path else {
            bail!("invalid file path")
        };
        ensure!(!parts.is_empty(), "empty file path");
        let mut path = std::path::PathBuf::new();
        for part in parts {
            let Value::Bytes(bytes) = part else {
                bail!("invalid path component")
            };
            let name = std::str::from_utf8(bytes)?;
            PathComponent::try_from(name)?;
            path.push(name);
        }
        path.into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid UTF-8 path"))
    }

    /// The synthetic name is only for indexing. Repeated gaps of the same
    /// length can share a name because no padding file is written.
    pub fn v1_path(&self, fields: &Fields, size: i64) -> Result<String> {
        match fields.get(b"path".as_slice()) {
            Some(value) => Self::relative(value),
            None if self.padding => Ok(format!(".pad{}{size}", std::path::MAIN_SEPARATOR)),
            None => bail!("missing file path"),
        }
    }

    pub fn is_padding(&self) -> bool {
        self.padding
    }
    pub fn is_hidden(&self) -> bool {
        self.hidden
    }
    pub fn is_executable(&self) -> bool {
        self.executable
    }
    pub fn is_symlink(&self) -> bool {
        self.target.is_some()
    }
    pub fn link_target(&self) -> Option<&str> {
        self.target.as_deref()
    }

    /// Hints only rank candidates. Every piece still needs its wire digest.
    pub fn suggests_sha1(&self, digest: &[u8; 20]) -> bool {
        !self.padding && !self.is_symlink() && self.hint.as_ref() == Some(digest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0003::{metainfo::V1Metainfo, piece::PieceHash};
    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use crate::storage::layout::{TorrentFile, TorrentLayout};
    use crate::torrent::Metainfo;
    use serde_bencode::value::Value::{Bytes, Dict, Int, List};
    use sha1::{Digest, Sha1};

    fn single(attrs: &[u8], hint: &[u8]) -> Result<Metainfo> {
        let info = Dict(
            [
                (b"name".to_vec(), Bytes("café".as_bytes().to_vec())),
                (b"length".to_vec(), Int(3)),
                (b"piece length".to_vec(), Int(16384)),
                (b"pieces".to_vec(), Bytes(Sha1::digest(b"abc").to_vec())),
                (b"attr".to_vec(), Bytes(attrs.to_vec())),
                (b"sha1".to_vec(), Bytes(hint.to_vec())),
            ]
            .into(),
        );
        Metainfo::parse(&serde_bencode::to_bytes(&Dict(
            [(b"info".to_vec(), info)].into(),
        ))?)
    }

    #[test]
    fn flags_commute_and_hints_never_replace_canonical_piece_hashes() -> Result<()> {
        let hint: [u8; 20] = Sha1::digest(b"bad").into();
        for attrs in [b"hx".as_slice(), b"xzhx", b"hhxx", b"\xffxh"] {
            let meta = single(attrs, &hint)?;
            let file = &meta.file_metas[0];
            assert!(file.is_hidden() && file.is_executable());
            assert!(file.suggests_sha1(&hint));
            assert!(!file.is_padding() && !file.is_symlink());
            let crate::torrent::Verification::V1(hashes) = meta.verification else {
                unreachable!()
            };
            let piece = PieceHash::from(hashes[0]);
            assert!(piece.matches(b"abc"));
            assert!(!piece.matches(b"bad"));
        }
        for hint_len in [0, 1, 19, 21, 40] {
            let meta = single(b"unknown", &vec![0; hint_len])?;
            assert!(!meta.file_metas[0].suggests_sha1(&[0; 20]));
        }
        Ok(())
    }

    #[test]
    fn valid_utf8_piece_bytes_are_binary_and_both_sizes_cannot_coexist() -> Result<()> {
        let pieces = b"01234567890123456789";
        let raw = [
            b"d6:lengthi1e4:name1:a12:piece lengthi4e6:pieces20:".as_slice(),
            pieces,
            b"e",
        ]
        .concat();
        let torrent = [b"d4:info".as_slice(), &raw, b"e"].concat();
        let parsed = V1Metainfo::parse(&torrent)?;
        assert_eq!(parsed.info_hash()[..], Sha1::digest(&raw)[..]);
        let meta = Metainfo::parse(&torrent)?;
        let crate::torrent::Verification::V1(hashes) = meta.verification else {
            unreachable!()
        };
        assert_eq!(hashes, [*pieces]);
        let both = [b"d4:infod5:filesle".as_slice(), &raw[1..], b"e"].concat();
        assert!(Metainfo::parse(&both).is_err());
        Ok(())
    }

    #[test]
    fn v2_links_need_a_safe_path_and_no_piece_root() -> Result<()> {
        for target in [
            b"doc".as_slice(),
            b"",
            b".",
            b"..",
            b"../secret",
            b"/tmp",
            b"D:disk",
            b"a\\b",
            b"x\0y",
        ] {
            let entry = |props: Fields| Dict([(Vec::new(), Dict(props))].into());
            let link = entry(
                [
                    (b"attr".to_vec(), Bytes(b"lx".to_vec())),
                    (b"symlink path".to_vec(), List(vec![Bytes(target.to_vec())])),
                ]
                .into(),
            );
            let doc = entry(
                [
                    (b"length".to_vec(), Int(1)),
                    (b"pieces root".to_vec(), Bytes(vec![42; 32])),
                ]
                .into(),
            );
            let info = Dict(
                [
                    (
                        b"file tree".to_vec(),
                        Dict([(b"doc".to_vec(), doc), (b"link".to_vec(), link)].into()),
                    ),
                    (b"meta version".to_vec(), Int(2)),
                    (b"name".to_vec(), Bytes(b"docs".to_vec())),
                    (b"piece length".to_vec(), Int(16384)),
                ]
                .into(),
            );
            let parsed =
                Metainfo::restore(&serde_bencode::to_bytes(&info)?, Vec::new(), Vec::new());
            if target == b"doc" {
                let parsed = parsed?;
                let link = &parsed.file_metas[1];
                assert_eq!(link.link_target(), Some("doc"));
                assert!(link.is_symlink() && link.is_executable());
                assert_eq!(parsed.total_size(), 1);
                assert_eq!(parsed.piece_count(), 1);
            } else {
                assert!(parsed.is_err(), "accepted target {target:?}");
            }
        }
        Ok(())
    }

    fn two_files(padding: bool, link: bool, path: u8, target: u8, length: u8) -> Vec<u8> {
        let mut flags = vec![b'?'];
        if padding {
            flags.push(b'p');
        }
        if link {
            flags.push(b'l');
        }
        let mut tail = Fields::from([
            (b"attr".to_vec(), Bytes(flags)),
            (b"sha1".to_vec(), Bytes(vec![47; 20])),
        ]);
        if length != 0 {
            tail.insert(b"length".to_vec(), Int(if length == 1 { 0 } else { 3 }));
        }
        for (key, kind, valid) in [
            (b"path".as_slice(), path, b"tail".as_slice()),
            (b"symlink path", target, b"head"),
        ] {
            if kind != 0 {
                let part = if kind == 1 { valid } else { b".." };
                tail.insert(key.to_vec(), List(vec![Bytes(part.to_vec())]));
            }
        }
        let head = Dict(
            [
                (b"length".to_vec(), Int(1)),
                (b"path".to_vec(), List(vec![Bytes(b"head".to_vec())])),
            ]
            .into(),
        );
        let info = Dict(
            [
                (b"files".to_vec(), List(vec![head, Dict(tail)])),
                (b"name".to_vec(), Bytes(b"bundle".to_vec())),
                (b"piece length".to_vec(), Int(4)),
                (b"pieces".to_vec(), Bytes(vec![0xa7; 20])),
            ]
            .into(),
        );
        serde_bencode::to_bytes(&Dict([(b"info".to_vec(), info)].into())).unwrap()
    }

    #[tokio::test]
    #[ignore = "requires spock"]
    async fn spock_bep_0047() {
        use serde_json::json;
        let mut run = vec![json!({"state":{"accepted":Metainfo::parse(b"de").is_ok()}})];
        for n in 0u8..108 {
            let (padding, link, path, target, length) =
                (n % 2 != 0, n / 2 % 2 != 0, n / 4 % 3, n / 12 % 3, n / 36);
            let bytes = two_files(padding, link, path, target, length);
            let parsed = Metainfo::parse(&bytes);
            let mut state = json!({"accepted":parsed.is_ok()});
            if let Ok(meta) = &parsed {
                let file = &meta.file_metas[1];
                state["padding"] = json!(file.is_padding());
                state["link"] = json!(file.is_symlink());
                state["points_inside"] = json!(file.link_target() == Some("head"));
                state["size"] = json!(file.size);
                state["hint"] = json!(file.suggests_sha1(&[47; 20]));
            }
            run.push(
                json!({"action":"parse","args":[padding,link,path,target,length],"state":state}),
            );
            if let Ok(meta) = parsed
                && meta.file_metas[1].size > 0
            {
                let files = meta
                    .file_metas
                    .iter()
                    .map(|file| TorrentFile {
                        file_index: file.file_index,
                        path: file.path.clone(),
                        size: file.size,
                        disk_path: String::new(),
                        is_padding: file.is_padding(),
                    })
                    .collect();
                let layout = TorrentLayout::from_resolved(
                    meta.info_hash,
                    meta.piece_length,
                    TorrentVersion::V1Only,
                    files,
                );
                let response = layout.read_block(0, 1, 3).await;
                run.push(json!({"action":"request","args":[],"state":{"zero_fill":response.is_ok_and(|bytes|bytes==[0,0,0])}}));
            }
        }
        crate::bep::conformance::trace(47, run);
    }
}
