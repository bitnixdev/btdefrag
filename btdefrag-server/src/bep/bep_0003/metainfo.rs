//! V1 metainfo shared by registration and download source selection.
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;

use crate::bep::{
    bep_0003::bencode::Bencoded, bep_0009::info_dict::InfoDictionary, bep_0012::TrackerTiers,
    bep_0047::FileProperties,
};

/// A single relative path element, safe to share between v1 and v2 layouts.
pub struct PathComponent<'a>(&'a str);

impl<'a> PathComponent<'a> {
    fn new(name: &'a str) -> Self {
        Self(name)
    }
}

impl<'a> TryFrom<&'a str> for PathComponent<'a> {
    type Error = anyhow::Error;
    fn try_from(name: &'a str) -> Result<Self> {
        ensure!(
            !matches!(name, "" | "." | "..")
                && !name.contains(['/', '\\', '\0'])
                && !matches!(name.as_bytes(), [b'a'..=b'z' | b'A'..=b'Z', b':', ..]),
            "invalid torrent path component"
        );
        Ok(Self::new(name))
    }
}

impl std::fmt::Display for PathComponent<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

pub struct V1Metainfo {
    name: String,
    piece_length: i64,
    files: Vec<FileEntry>,
    trackers: TrackerTiers,
    hashes: V1Hashes,
    raw_info: InfoDictionary,
}

#[derive(Clone, Debug)]
pub struct FileEntry {
    pub file_index: i32,
    pub path: String,
    pub size: i64,
    properties: FileProperties,
}

impl FileEntry {
    pub(crate) fn require_sha1_hint(&self) -> Result<[u8; 20]> {
        self.properties.require_sha1_hint()
    }

    pub fn new(file_index: i32, path: String, size: i64, properties: FileProperties) -> Self {
        Self {
            file_index,
            path,
            size,
            properties,
        }
    }

    fn multi(index: usize, file: &Value) -> Result<Self> {
        let Value::Dict(fields) = file else {
            bail!("invalid file entry")
        };
        let (size, properties) = FileProperties::read(fields)?;
        let path = properties.v1_path(fields, size)?;
        Ok(Self::new(i32::try_from(index)?, path, size, properties))
    }

    pub fn is_padding(&self) -> bool {
        self.properties.is_padding()
    }
    pub fn is_symlink(&self) -> bool {
        self.properties.is_symlink()
    }
    pub fn link_target(&self) -> Option<&str> {
        self.properties.link_target()
    }
    pub fn is_hidden(&self) -> bool {
        self.properties.is_hidden()
    }
    pub fn is_executable(&self) -> bool {
        self.properties.is_executable()
    }
    pub fn suggests_sha1(&self, digest: &[u8; 20]) -> bool {
        self.properties.suggests_sha1(digest)
    }
}

impl V1Metainfo {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        Bencoded::new(bytes).validate_metainfo()?;
        let raw_info = InfoDictionary::from_metainfo(bytes)?;
        let Value::Dict(outer) = serde_bencode::from_bytes(bytes)? else {
            bail!("invalid metainfo dictionary")
        };
        let Some(Value::Dict(info)) = outer.get(b"info".as_slice()) else {
            bail!("missing info dictionary")
        };
        let Some(Value::Bytes(name)) = info.get(b"name".as_slice()) else {
            bail!("missing name")
        };
        let name = PathComponent::try_from(std::str::from_utf8(name)?)?.to_string();
        let Some(&Value::Int(piece_length)) = info.get(b"piece length".as_slice()) else {
            bail!("missing piece length")
        };
        let files = match (
            info.get(b"files".as_slice()),
            info.contains_key(b"length".as_slice()),
        ) {
            (Some(Value::List(files)), false) => files
                .iter()
                .enumerate()
                .map(|(index, file)| FileEntry::multi(index, file))
                .collect::<Result<Vec<_>>>()?,
            (None, true) => {
                let (size, properties) = FileProperties::read(info)?;
                vec![FileEntry::new(0, name.clone(), size, properties)]
            }
            _ => bail!("expected either length or files"),
        };
        let total = files
            .iter()
            .try_fold(0_i64, |offset, file| offset.checked_add(file.size))
            .context("torrent size overflow")?;
        let hashes = match info.get(b"root hash".as_slice()) {
            Some(Value::Bytes(root))
                if !info.contains_key(b"pieces".as_slice())
                    && !info.contains_key(b"meta version".as_slice())
                    && !info.contains_key(b"file tree".as_slice()) =>
            {
                V1Hashes::Merkle(crate::bep::bep_0030::MerkleTorrent::from_layout(
                    root,
                    piece_length,
                    total,
                )?)
            }
            Some(_) => bail!("invalid Merkle torrent"),
            None => {
                let hashes = PieceHashes::read(info)?;
                PieceHashes::validate_layout(hashes.0.len(), piece_length, total)?;
                V1Hashes::Pieces(hashes.into_hashes())
            }
        };
        Ok(Self {
            name,
            piece_length,
            files,
            trackers: TrackerTiers::from_dict(&outer),
            hashes,
            raw_info,
        })
    }

    pub fn info_hash(&self) -> [u8; 20] {
        self.raw_info.sha1()
    }

    pub fn into_parts(self) -> (Vec<FileEntry>, V1Metadata) {
        (
            self.files,
            V1Metadata {
                name: self.name,
                piece_length: self.piece_length,
                tracker_tiers: self.trackers,
                info_dict: self.raw_info.into_bytes(),
                hashes: self.hashes,
            },
        )
    }
}

pub struct V1Metadata {
    pub name: String,
    pub piece_length: i64,
    pub tracker_tiers: TrackerTiers,
    pub info_dict: Vec<u8>,
    pub hashes: V1Hashes,
}

pub enum V1Hashes {
    Pieces(Vec<[u8; 20]>),
    Merkle(crate::bep::bep_0030::MerkleTorrent),
}

pub struct PieceHashes(Vec<[u8; 20]>);

impl PieceHashes {
    /// Hybrid torrents persist v2 availability separately from the original v1 hashes.
    pub fn from_info(info: Vec<u8>, expected: &[u8; 20]) -> Result<Self> {
        let info = InfoDictionary::from_bytes(info);
        ensure!(info.matches(expected), "hybrid info hash mismatch");
        let Value::Dict(dict) = serde_bencode::from_bytes(&info.into_bytes())? else {
            anyhow::bail!("invalid info dictionary")
        };
        Self::read(&dict)
    }

    fn read(dict: &std::collections::HashMap<Vec<u8>, Value>) -> Result<Self> {
        let Some(Value::Bytes(bytes)) = dict.get(&b"pieces"[..]) else {
            anyhow::bail!("missing v1 hashes")
        };
        let (hashes, tail) = bytes.as_chunks::<20>();
        ensure!(tail.is_empty(), "invalid v1 hashes");
        Ok(Self(hashes.to_vec()))
    }

    pub fn new(hashes: Vec<[u8; 20]>) -> Self {
        Self(hashes)
    }

    pub fn into_hashes(self) -> Vec<[u8; 20]> {
        self.0
    }

    fn validate_layout(count: usize, length: i64, total: i64) -> Result<()> {
        ensure!(
            length > 0
                && length <= i64::from(u32::MAX)
                && total > 0
                && count <= i32::MAX as usize
                && (total - 1) / length + 1 == count as i64,
            "invalid torrent piece layout"
        );
        Ok(())
    }

    pub fn for_download(self, length: i64, total: i64) -> Result<Vec<[u8; 20]>> {
        Self::validate_layout(self.0.len(), length, total)?;
        Ok(self.0)
    }
}
