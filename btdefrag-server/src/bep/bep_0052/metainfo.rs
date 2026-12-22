// BEP 52 v2 torrent metainfo parsing.
//
// V2 and hybrid torrent files share BEP 47 attributes with v1.

use crate::bep::bep_0003::{
    bencode::Bencoded,
    metainfo::{FileEntry, PathComponent},
};
use crate::torrent::{Metainfo, Verification};
use anyhow::{Context, Result, bail, ensure};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

use super::layers::PieceLayers;
use super::merkle::{BLOCK_SIZE, Hash256, MerkleVerification};
use crate::bep::bep_0009::MetadataIdentity;
use crate::bep::bep_0012::TrackerTiers;
use crate::bep::bep_0047::FileProperties;

/// Which version(s) a torrent uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentVersion {
    V1Only,
    /// BEP 30 uses the v1 layout and topic, with a single SHA-1 root.
    Merkle,
    V2Only,
    Hybrid,
}

impl TorrentVersion {
    /// Detect which version a torrent file uses by examining its info dict keys.
    pub fn detect(torrent_bytes: &[u8]) -> Result<Self> {
        let raw = Bencoded::new(torrent_bytes)
            .dictionary_value(b"info")?
            .context("missing info dict")?;
        let info = Bencoded::new(raw);
        if info.dictionary_value(b"root hash")?.is_some() {
            ensure!(
                info.dictionary_value(b"pieces")?.is_none()
                    && info.dictionary_value(b"file tree")?.is_none()
                    && info.dictionary_value(b"meta version")?.is_none(),
                "ambiguous Merkle torrent"
            );
            return Ok(Self::Merkle);
        }
        match info.dictionary_value(b"meta version")? {
            Some(b"i2e") if info.dictionary_value(b"pieces")?.is_some() => Ok(Self::Hybrid),
            Some(b"i2e") => Ok(Self::V2Only),
            Some(other) => {
                let version: i64 =
                    serde_bencode::from_bytes(other).context("invalid meta version")?;
                bail!("unsupported meta version {version}");
            }
            None => {
                ensure!(
                    info.dictionary_value(b"file tree")?.is_none(),
                    "missing meta version"
                );
                Ok(Self::V1Only)
            }
        }
    }

    pub fn to_db_int(self) -> i32 {
        match self {
            TorrentVersion::V1Only => 1,
            TorrentVersion::V2Only => 2,
            TorrentVersion::Hybrid => 3,
            TorrentVersion::Merkle => 4,
        }
    }

    pub fn from_db_int(val: i32) -> Self {
        match val {
            2 => TorrentVersion::V2Only,
            3 => TorrentVersion::Hybrid,
            4 => TorrentVersion::Merkle,
            _ => TorrentVersion::V1Only,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TorrentVersion::V1Only => "v1",
            TorrentVersion::V2Only => "v2",
            TorrentVersion::Hybrid => "hybrid",
            TorrentVersion::Merkle => "merkle",
        }
    }

    pub fn has_v2(self) -> bool {
        matches!(self, TorrentVersion::V2Only | TorrentVersion::Hybrid)
    }

    pub fn has_v1(self) -> bool {
        matches!(
            self,
            TorrentVersion::V1Only | TorrentVersion::Hybrid | TorrentVersion::Merkle
        )
    }
}

/// A file entry parsed from a v2 `file tree` dict.
#[derive(Debug, Clone)]
struct V2FileEntry {
    /// Path components (e.g., ["dir", "subdir", "file.txt"]).
    path: Vec<String>,
    /// File size in bytes.
    length: u64,
    /// Merkle root of the file's 16 KiB block hashes. None for empty files (length == 0).
    pieces_root: Option<Hash256>,
    /// File attributes from the `attr` field.
    attributes: FileProperties,
}

/// BEP 9 transfers exactly `info`. Larger v2 files need their authenticated
/// piece layer from BEP 52 before the metainfo can be published.
#[derive(Clone)]
pub struct LayerPlan {
    root: Hash256,
    base: u32,
    pieces: u32,
}

impl LayerPlan {
    pub fn for_metadata(info: &[u8]) -> Result<Vec<Self>> {
        if Bencoded::new(info)
            .dictionary_value(b"meta version")?
            .is_none()
        {
            return Ok(Vec::new());
        }
        let bytes = [b"d4:info".as_slice(), info, b"12:piece layersdee"].concat();
        let manifest = V2TorrentInfo::read(&bytes)?;
        let mut files = std::collections::BTreeMap::new();
        let mut budget = 64 * 1024 * 1024usize;
        for file in manifest.files {
            if file.length <= manifest.piece_length {
                continue;
            }
            let root = file.pieces_root.context("missing pieces root")?;
            let pieces = u32::try_from(file.length.div_ceil(manifest.piece_length))?;
            if let Some(previous) = files.insert(root, pieces) {
                ensure!(pieces == previous, "conflicting piece layer lengths");
            } else {
                budget = budget
                    .checked_sub(pieces as usize * 32)
                    .context("magnet piece layers too large")?;
            }
        }
        let base = (manifest.piece_length / BLOCK_SIZE as u64).ilog2();
        Ok(files
            .into_iter()
            .map(|(root, pieces)| Self { root, base, pieces })
            .collect())
    }

    pub fn requests(&self) -> impl Iterator<Item = LayerBlock> + '_ {
        let padded = self.pieces.next_power_of_two();
        let width = padded.min(512);
        let height = padded.ilog2();
        (0..self.pieces)
            .step_by(width as usize)
            .map(move |index| LayerBlock {
                request: super::hashes::HashRequest::new(
                    self.root,
                    self.base,
                    index,
                    width,
                    height - 1,
                ),
                root_layer: self.base + height,
                bytes: (self.pieces - index).min(width) as usize * 32,
            })
    }

    pub fn finish(self, hashes: Vec<u8>) -> Result<(Vec<u8>, Vec<u8>)> {
        ensure!(
            hashes.len() == self.pieces as usize * 32,
            "incomplete piece layer"
        );
        Ok((self.root.to_vec(), hashes))
    }
}

pub struct LayerBlock {
    request: super::hashes::HashRequest,
    root_layer: u32,
    bytes: usize,
}

impl LayerBlock {
    pub fn message(&self) -> crate::bep::bep_0003::messages::PeerMessage {
        crate::bep::bep_0003::messages::PeerMessage::HashRequest(self.request)
    }

    pub fn authenticated(self, reply: &super::hashes::HashResponse) -> Result<&[u8]> {
        ensure!(
            self.request.authenticates(reply, self.root_layer),
            "invalid BEP 52 piece layer proof"
        );
        let super::hashes::HashResponse::Hashes { hashes, .. } = reply else {
            bail!("rejected piece layer");
        };
        Ok(&hashes[..self.bytes])
    }
}

/// Parsed v2 torrent metadata.
#[derive(Debug, Clone)]
pub struct V2TorrentInfo {
    version: TorrentVersion,
    name: String,
    piece_length: u64,
    files: Vec<V2FileEntry>,
    /// Map from pieces_root -> piece layer hashes for that file.
    piece_layers: PieceLayers,
    tracker_tiers: TrackerTiers,
    /// Raw bencoded info dictionary bytes.
    info_dict_bytes: Vec<u8>,
    /// SHA-256 of the info dict (the v2 info hash).
    info_hash_v2: Hash256,
    /// First 20 bytes of info_hash_v2, used on the wire for v2-only torrents.
    info_hash_v2_truncated: [u8; 20],
    /// V1 info hash (SHA-1), present only for hybrid torrents.
    info_hash_v1: Option<[u8; 20]>,
    /// V1 piece hashes, present only for hybrid torrents.
    v1_pieces: Option<Vec<[u8; 20]>>,
}

impl V2TorrentInfo {
    /// Local registration budget, independent of the magnet transfer limit.
    /// Each file owns distinct piece slots, even if its root is shared or
    /// BEP 53 skips it. Each slot costs at most one SHA-256 layer hash
    /// (64 MiB total) and one availability digest (40 MiB total).
    pub(crate) const MAX_PIECES: u64 = 64 * 1024 * 1024 / size_of::<Hash256>() as u64;

    /// Parse a v2 or hybrid torrent file.
    pub fn parse(torrent_bytes: &[u8]) -> Result<Self> {
        let parsed = Self::read(torrent_bytes)?;
        parsed.validate_piece_layers()?;
        Ok(parsed)
    }

    fn read(torrent_bytes: &[u8]) -> Result<Self> {
        let version = TorrentVersion::detect(torrent_bytes)?;
        ensure!(version.has_v2(), "not a v2 torrent");
        Bencoded::new(torrent_bytes).validate_metainfo()?;
        let value: serde_bencode::value::Value =
            serde_bencode::from_bytes(torrent_bytes).context("invalid bencode")?;

        let dict = match value {
            serde_bencode::value::Value::Dict(d) => d,
            _ => bail!("torrent is not a dict"),
        };

        let info_value = dict
            .get(&b"info"[..].to_vec())
            .context("missing info dict")?;
        let info = match info_value {
            serde_bencode::value::Value::Dict(d) => d,
            _ => bail!("info is not a dict"),
        };

        // Extract raw info dict bytes for hashing
        let info_dict_bytes = Bencoded::new(torrent_bytes)
            .dictionary_value(b"info")?
            .context("missing info dict")?
            .to_vec();

        // Compute v2 info hash (SHA-256)
        let info_hash_v2: Hash256 = {
            let mut hasher = Sha256::new();
            hasher.update(&info_dict_bytes);
            hasher.finalize().into()
        };

        let mut info_hash_v2_truncated = [0u8; 20];
        info_hash_v2_truncated.copy_from_slice(&info_hash_v2[..20]);

        // Name
        let name = match info.get(&b"name"[..].to_vec()) {
            Some(serde_bencode::value::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
            _ => bail!("missing or invalid name"),
        };

        PathComponent::try_from(name.as_str())?;
        // Piece length
        let piece_length = match info.get(&b"piece length"[..].to_vec()) {
            Some(serde_bencode::value::Value::Int(n))
                if (BLOCK_SIZE as i64..=u32::MAX as i64).contains(n)
                    && (*n as u64).is_power_of_two() =>
            {
                *n as u64
            }
            _ => bail!("missing or invalid piece length"),
        };

        // File tree
        let file_tree = match info.get(&b"file tree"[..].to_vec()) {
            Some(serde_bencode::value::Value::Dict(d)) => d,
            _ => bail!("missing or invalid file tree"),
        };

        let mut path_budget = 64 * 1024 * 1024;
        let files = FileTree(file_tree).files(&mut Vec::new(), &mut path_budget)?;
        ensure!(
            !files.is_empty() && files.len() <= i32::MAX as usize,
            "invalid file count"
        );
        let mut piece_count = 0u64;
        for file in &files {
            piece_count += file.length.div_ceil(piece_length);
            ensure!(
                piece_count <= Self::MAX_PIECES,
                "v2 registration exceeds the piece budget"
            );
        }

        // V1 pieces (for hybrid)
        let (info_hash_v1, v1_pieces) = if version.has_v1() {
            let v1_hash: [u8; 20] = {
                use sha1::Sha1;
                let mut hasher = Sha1::new();
                hasher.update(&info_dict_bytes);
                hasher.finalize().into()
            };

            let pieces_bytes = match info.get(&b"pieces"[..].to_vec()) {
                Some(serde_bencode::value::Value::Bytes(b)) => b,
                _ => bail!("invalid pieces field"),
            };
            ensure!(
                pieces_bytes.len() as u64 == 20 * piece_count,
                "hybrid piece count mismatch"
            );
            (
                Some(v1_hash),
                Some(pieces_bytes.as_chunks::<20>().0.to_vec()),
            )
        } else {
            (None, None)
        };

        // Piece layers (outer dict, not inside info)
        let piece_layers = match dict.get(&b"piece layers"[..].to_vec()) {
            Some(serde_bencode::value::Value::Dict(d)) => PieceLayers::from_dict(piece_length, d)?,
            None => bail!("missing piece layers"),
            _ => bail!("invalid piece layers"),
        };

        Ok(Self {
            tracker_tiers: TrackerTiers::from_dict(&dict),
            version,
            name,
            piece_length,
            files,
            piece_layers,
            info_dict_bytes,
            info_hash_v2,
            info_hash_v2_truncated,
            info_hash_v1,
            v1_pieces,
        })
    }

    /// Only explicit BEP 47 padding may fill the gap before the next file.
    pub fn validate_hybrid(
        &self,
        v1: &[FileEntry],
        hash: [u8; 20],
        pieces: &[[u8; 20]],
    ) -> Result<()> {
        ensure!(
            self.info_hash_v1 == Some(hash) && self.v1_pieces.as_deref() == Some(pieces),
            "inconsistent hybrid v1 identity"
        );
        let mut v2 = self.files.iter();
        let mut gap = 0;
        for entry in v1 {
            let size = u64::try_from(entry.size)?;
            if entry.is_padding() {
                ensure!(gap > 0 && size == gap, "invalid hybrid padding");
                gap = 0;
                continue;
            }
            let file = v2.next().context("extra hybrid file")?;
            ensure!(
                file.path.join(std::path::MAIN_SEPARATOR_STR) == entry.path
                    && file.length == size
                    && file.attributes.link_target() == entry.link_target(),
                "hybrid file mismatch"
            );
            if size != 0 {
                ensure!(gap == 0, "missing hybrid padding");
                gap = size.next_multiple_of(self.piece_length) - size;
            }
        }
        ensure!(v2.next().is_none(), "missing hybrid file");
        Ok(())
    }

    pub fn rooted_files<'a>(
        &'a self,
        entries: &'a [FileEntry],
    ) -> impl Iterator<Item = (i32, Hash256, Option<&'a [u8]>)> {
        entries
            .iter()
            .filter(move |file| self.version != TorrentVersion::Hybrid || !file.is_padding())
            .zip(&self.files)
            .filter_map(move |(file, entry)| {
                let root = entry.pieces_root?;
                // A short file can hash to the same root as a larger file
                // without owning that larger file's layer.
                let layer = if entry.length > self.piece_length {
                    self.piece_layers.hashes(&root).map(|l| l.as_flattened())
                } else {
                    None
                };
                Some((file.file_index, root, layer))
            })
    }

    pub(crate) fn identity(&self) -> MetadataIdentity {
        match self.info_hash_v1 {
            Some(v1) => MetadataIdentity::Hybrid {
                v1,
                v2: self.info_hash_v2,
            },
            None => MetadataIdentity::V2(self.info_hash_v2),
        }
    }

    pub fn identity_bytes(&self) -> &[u8] {
        &self.info_hash_v2
    }

    pub fn piece_count(&self) -> u32 {
        self.files
            .iter()
            .map(|file| file.length.div_ceil(self.piece_length) as u32)
            .sum()
    }

    pub(super) fn verification_plan(&self) -> super::layout::VerificationPlan<'_> {
        super::layout::VerificationPlan::new(
            self.piece_length,
            self.files
                .iter()
                .enumerate()
                .map(|(i, f)| (i as i32, f.length, f.pieces_root))
                .collect(),
            &self.piece_layers,
        )
    }

    /// Hybrid payload positions omit explicit BEP 47 padding entries.
    pub fn verification_for(&self, position: usize, length: i64) -> Result<MerkleVerification> {
        let file = self.files.get(position).context("missing v2 file")?;
        ensure!(
            u64::try_from(length)? == file.length,
            "inconsistent file length"
        );
        let root = file.pieces_root.context("empty file has no v2 hashes")?;
        Ok(self
            .piece_layers
            .verification(root, self.piece_length, file.length))
    }
}

impl From<&V2TorrentInfo> for PieceLayers {
    fn from(torrent: &V2TorrentInfo) -> Self {
        torrent.piece_layers.clone()
    }
}

impl TryFrom<Box<V2TorrentInfo>> for Metainfo {
    type Error = anyhow::Error;

    fn try_from(torrent: Box<V2TorrentInfo>) -> Result<Self> {
        ensure!(
            torrent.version == TorrentVersion::V2Only,
            "hybrid metadata requires its verified v1 layout"
        );
        Ok(Self {
            info_hash: torrent.info_hash_v2_truncated,
            name: torrent.name.clone(),
            piece_length: torrent.piece_length as i64,
            file_metas: torrent
                .files
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    FileEntry::new(
                        i as i32,
                        f.path.join(std::path::MAIN_SEPARATOR_STR),
                        f.length as i64,
                        f.attributes.clone(),
                    )
                })
                .collect(),
            tracker_url_tiers: torrent.tracker_tiers.clone().into_tiers(),
            web_seeds: Default::default(),
            local_hints: crate::bep::bep_0038::FileHints::default()
                .including(&torrent.info_dict_bytes),
            info_dict_bytes: torrent.info_dict_bytes.clone(),
            verification: Verification::V2(torrent),
        })
    }
}

impl V2TorrentInfo {
    /// Validate that piece layers match the pieces_root values in the file entries.
    pub fn validate_piece_layers(&self) -> Result<()> {
        let mut required = std::collections::HashSet::new();
        for file in &self.files {
            if file.length > self.piece_length {
                let root = file.pieces_root.context("missing pieces root")?;
                let layer = self
                    .piece_layers
                    .hashes(&root)
                    .context("missing piece layer")?;
                ensure!(
                    file.length.div_ceil(self.piece_length) == layer.len() as u64,
                    "wrong number of piece hashes for file {:?}",
                    file.path
                );
                required.insert(root);
            }
        }
        ensure!(
            self.piece_layers.covers_exactly(required.len()),
            "unreferenced piece layer"
        );
        Ok(())
    }
}

/// Recursively walk a v2 `file tree` dict to extract file entries.
///
/// The file tree is a nested dict structure where:
/// - Directory entries are dicts containing more entries
/// - File entries are dicts containing a "" key with the file's properties
struct FileTree<'a>(&'a HashMap<Vec<u8>, serde_bencode::value::Value>);

impl FileTree<'_> {
    // Charge the expanded manifest before cloning a path. An empty
    // file can repeat a long parent name without using a piece slot.
    fn files(&self, prefix: &mut Vec<String>, remaining: &mut usize) -> Result<Vec<V2FileEntry>> {
        let mut files = Vec::new();

        // File indices use the raw bencoded key order, before UTF-8 sanitization.
        let mut entries: Vec<_> = self.0.iter().collect();
        entries.sort_unstable_by_key(|(key, _)| *key);
        let mut names = std::collections::HashSet::new();
        for (key, value) in entries {
            let name = String::from_utf8_lossy(key).into_owned();
            PathComponent::try_from(name.as_str())?;
            ensure!(names.insert(name.clone()), "ambiguous sanitized path");

            match value {
                serde_bencode::value::Value::Dict(inner) => {
                    // Check if this is a file entry (has "" key) or a directory
                    if let Some(props) = inner.get(&b""[..].to_vec()) {
                        ensure!(inner.len() == 1, "a file cannot have child entries");
                        // This is a file entry
                        let props_dict = match props {
                            serde_bencode::value::Value::Dict(d) => d,
                            _ => bail!("file properties is not a dict"),
                        };

                        let (length, attributes) = FileProperties::read(props_dict)?;
                        let length = u64::try_from(length)?;

                        let pieces_root = if length > 0 {
                            match props_dict.get(&b"pieces root"[..].to_vec()) {
                                Some(serde_bencode::value::Value::Bytes(b)) if b.len() == 32 => {
                                    let mut hash = [0u8; 32];
                                    hash.copy_from_slice(b);
                                    Some(hash)
                                }
                                _ => bail!("missing or invalid pieces root for non-empty file"),
                            }
                        } else {
                            ensure!(
                                !props_dict.contains_key(&b"pieces root"[..]),
                                "empty file has a pieces root"
                            );
                            None
                        };

                        prefix.push(name);
                        *remaining = prefix
                            .iter()
                            .try_fold(
                                remaining
                                    .checked_sub(size_of::<V2FileEntry>())
                                    .context("too many file entries")?,
                                |left, part| {
                                    left.checked_sub(size_of::<String>())?
                                        .checked_sub(part.len())
                                },
                            )
                            .context("expanded file paths exceed the manifest budget")?;
                        let path = prefix.clone();
                        prefix.pop();

                        files.push(V2FileEntry {
                            path,
                            length,
                            pieces_root,
                            attributes,
                        });
                    } else {
                        // This is a directory — recurse
                        prefix.push(name);
                        files.extend(FileTree(inner).files(prefix, remaining)?);
                        prefix.pop();
                    }
                }
                _ => bail!("unexpected value type in file tree"),
            }
        }

        Ok(files)
    }
}

#[cfg(test)]
mod expansion;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0052::merkle::{MerkleNode, MerkleTree};
    use serde_bencode::value::Value;

    #[test]
    fn newer_meta_versions_take_precedence_over_layout_errors() {
        let err = V2TorrentInfo::parse(b"d4:infod12:meta versioni3eee").unwrap_err();
        assert!(err.to_string().contains("unsupported meta version 3"));
        assert!(TorrentVersion::detect(b"d4:infod9:file treedeee").is_err());
    }

    #[test]
    fn invalid_paths_and_unaddressable_sizes_never_reach_registration() {
        for path in ["", ".", "..", "../escape", "C:drive", "a\\b", "a/b", "a\0b"] {
            let bytes = build_v2_torrent("safe", 16384, vec![(path, 0, None)]);
            assert!(V2TorrentInfo::parse(&bytes).is_err(), "accepted {path:?}");
        }
        for size in [-1, i64::MAX] {
            let mut entry = HashMap::from([(b"length".to_vec(), Value::Int(size))]);
            entry.insert(b"pieces root".to_vec(), Value::Bytes(vec![3; 32]));
            let leaf = Value::Dict([(vec![], Value::Dict(entry))].into());
            let info = Value::Dict(
                [
                    (
                        b"file tree".to_vec(),
                        Value::Dict([(b"file".to_vec(), leaf)].into()),
                    ),
                    (b"meta version".to_vec(), Value::Int(2)),
                    (b"name".to_vec(), Value::Bytes(b"safe".to_vec())),
                    (b"piece length".to_vec(), Value::Int(16384)),
                ]
                .into(),
            );
            assert!(
                Metainfo::restore(&serde_bencode::to_bytes(&info).unwrap(), vec![], vec![])
                    .is_err()
            );
        }
    }

    #[test]
    fn layer_dictionary_must_exist_and_cover_exactly_the_multi_piece_files() {
        let root = [0xAA; 32].parent(&[0xAA; 32]);
        let bytes = build_v2_torrent("two", 16384, vec![("block.bin", 16385, Some(root))]);
        let info = Bencoded::new(&bytes)
            .dictionary_value(b"info")
            .unwrap()
            .unwrap();
        assert!(Metainfo::restore(info, vec![], vec![]).is_err());
        let one = build_v2_torrent("one", 16384, vec![("small.bin", 1, Some([0xBB; 32]))]);
        let info = Bencoded::new(&one)
            .dictionary_value(b"info")
            .unwrap()
            .unwrap();
        let no_layers = [b"d4:info".as_slice(), info, b"e"].concat();
        assert!(V2TorrentInfo::parse(&no_layers).is_err());
        assert!(Metainfo::restore(info, vec![(root.to_vec(), vec![0xAA; 64])], vec![]).is_err());
    }

    #[test]
    fn hybrid_import_requires_both_layouts_to_describe_the_same_files() {
        use Value::{Bytes, Dict, Int, List};
        let mut padded = vec![0; BLOCK_SIZE];
        padded[0] = 17;
        let body = vec![29; BLOCK_SIZE];
        let bytes = build_v2_torrent(
            "bundle",
            16384,
            vec![
                ("first", 1, Some(Sha256::digest(&padded[..1]).into())),
                ("second", 16384, Some(Sha256::digest(&body).into())),
            ],
        );
        let Dict(mut outer) = serde_bencode::from_bytes(&bytes).unwrap() else {
            unreachable!()
        };
        let Dict(mut info) = outer.remove(&b"info"[..]).unwrap() else {
            unreachable!()
        };
        let file = |name: &str, size, pad| {
            let mut fields = HashMap::from([
                (
                    b"path".to_vec(),
                    List(vec![Bytes(name.as_bytes().to_vec())]),
                ),
                (b"length".to_vec(), Int(size)),
            ]);
            if pad {
                fields.insert(b"attr".to_vec(), Bytes(vec![b'p']));
            }
            Dict(fields)
        };
        let first = file("first", 1, false);
        let second = file("second", 16384, false);
        let pad = file("pad", 16383, true);
        let pieces: [[u8; 20]; 2] = [
            sha1::Sha1::digest(&padded).into(),
            sha1::Sha1::digest(&body).into(),
        ];
        info.insert(b"pieces".to_vec(), Bytes(pieces.concat()));
        let cases = [
            (vec![first.clone(), pad.clone(), second.clone()], true),
            (vec![first.clone(), second.clone()], false),
            (
                vec![first.clone(), file("pad", 16382, true), second.clone()],
                false,
            ),
            (
                vec![file("different", 1, false), pad, second.clone()],
                false,
            ),
            (vec![second, first], false),
        ];
        for (files, valid) in cases {
            info.insert(b"files".to_vec(), List(files));
            let raw = serde_bencode::to_bytes(&Dict(info.clone())).unwrap();
            let result = Metainfo::restore(&raw, vec![], vec![]);
            assert_eq!(result.is_ok(), valid, "{:?}", result.err());
        }
    }

    /// Helper: build a minimal v2 torrent as bencode Value.
    fn build_v2_torrent(
        name: &str,
        piece_length: u64,
        file_entries: Vec<(&str, u64, Option<Hash256>)>,
    ) -> Vec<u8> {
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(name.as_bytes().to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(piece_length as i64));
        info.insert(b"meta version".to_vec(), Value::Int(2));

        // Build file tree
        let mut file_tree = HashMap::new();
        let mut piece_layers_dict = HashMap::new();

        for (path, length, pieces_root) in &file_entries {
            let mut props = HashMap::new();
            props.insert(b"length".to_vec(), Value::Int(*length as i64));
            if let Some(root) = pieces_root {
                props.insert(b"pieces root".to_vec(), Value::Bytes(root.to_vec()));

                // Add fake piece layer data if file has content
                if *length > piece_length {
                    let num_pieces = (*length + piece_length - 1) / piece_length;
                    let fake_hashes: Vec<u8> =
                        (0..num_pieces).flat_map(|_| [0xAA; 32].to_vec()).collect();
                    piece_layers_dict.insert(root.to_vec(), Value::Bytes(fake_hashes));
                }
            }

            let mut file_entry = HashMap::new();
            file_entry.insert(b"".to_vec(), Value::Dict(props));
            file_tree.insert(path.as_bytes().to_vec(), Value::Dict(file_entry));
        }

        info.insert(b"file tree".to_vec(), Value::Dict(file_tree));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        torrent.insert(b"piece layers".to_vec(), Value::Dict(piece_layers_dict));

        serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap()
    }

    #[test]
    fn detect_v1_only() {
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"test".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(262144));
        info.insert(b"pieces".to_vec(), Value::Bytes(vec![0; 20]));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        assert_eq!(
            TorrentVersion::detect(&bytes).unwrap(),
            TorrentVersion::V1Only
        );
    }

    #[test]
    fn detect_v2_only() {
        let root = [0xAA; 32];
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 1000, Some(root))]);
        assert_eq!(
            TorrentVersion::detect(&bytes).unwrap(),
            TorrentVersion::V2Only
        );
    }

    #[test]
    fn detect_hybrid() {
        let root = [0xBB; 32];
        // Build v2 torrent, then add v1 pieces to make it hybrid
        let value: Value = serde_bencode::from_bytes(&build_v2_torrent(
            "test",
            262144,
            vec![("file.txt", 1000, Some(root))],
        ))
        .unwrap();

        let mut dict = match value {
            Value::Dict(d) => d,
            _ => unreachable!(),
        };
        let info = match dict.get_mut(&b"info"[..].to_vec()).unwrap() {
            Value::Dict(d) => d,
            _ => unreachable!(),
        };
        // Add v1 pieces key
        info.insert(b"pieces".to_vec(), Value::Bytes(vec![0; 20]));

        let bytes = serde_bencode::to_bytes(&Value::Dict(dict)).unwrap();
        assert_eq!(
            TorrentVersion::detect(&bytes).unwrap(),
            TorrentVersion::Hybrid
        );
    }

    #[test]
    fn parse_single_file_v2() {
        let root = [0xCC; 32];
        let bytes = build_v2_torrent("myfile", 262144, vec![("file.txt", 5000, Some(root))]);
        let info = V2TorrentInfo::parse(&bytes).unwrap();

        assert_eq!(info.version, TorrentVersion::V2Only);
        assert_eq!(info.name, "myfile");
        assert_eq!(info.piece_length, 262144);
        assert_eq!(info.files.len(), 1);
        assert_eq!(info.files[0].path, vec!["file.txt"]);
        assert_eq!(info.files[0].length, 5000);
        assert_eq!(info.files[0].pieces_root, Some(root));
        assert!(info.info_hash_v1.is_none());
        assert!(info.v1_pieces.is_none());
    }

    #[test]
    fn parse_multi_file_v2() {
        let root_a = [0xDD; 32];
        let root_b = [0xEE; 32];
        let bytes = build_v2_torrent(
            "mydir",
            262144,
            vec![("a.txt", 1000, Some(root_a)), ("b.txt", 2000, Some(root_b))],
        );
        let info = V2TorrentInfo::parse(&bytes).unwrap();

        assert_eq!(info.files.len(), 2);
        // Files are sorted by path
        assert_eq!(info.files[0].path, vec!["a.txt"]);
        assert_eq!(info.files[1].path, vec!["b.txt"]);
    }

    #[test]
    fn parse_empty_file_no_pieces_root() {
        let root_a = [0xAA; 32];
        // Build torrent with one empty file and one non-empty file
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"test".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(262144));
        info.insert(b"meta version".to_vec(), Value::Int(2));

        let mut file_tree = HashMap::new();

        // Non-empty file
        let mut props_a = HashMap::new();
        props_a.insert(b"length".to_vec(), Value::Int(1000));
        props_a.insert(b"pieces root".to_vec(), Value::Bytes(root_a.to_vec()));
        let mut entry_a = HashMap::new();
        entry_a.insert(b"".to_vec(), Value::Dict(props_a));
        file_tree.insert(b"a.txt".to_vec(), Value::Dict(entry_a));

        // Empty file (no pieces_root needed)
        let mut props_b = HashMap::new();
        props_b.insert(b"length".to_vec(), Value::Int(0));
        let mut entry_b = HashMap::new();
        entry_b.insert(b"".to_vec(), Value::Dict(props_b));
        file_tree.insert(b"empty.txt".to_vec(), Value::Dict(entry_b));

        info.insert(b"file tree".to_vec(), Value::Dict(file_tree));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        torrent.insert(b"piece layers".to_vec(), Value::Dict(HashMap::new()));
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        let parsed = V2TorrentInfo::parse(&bytes).unwrap();
        assert_eq!(parsed.files.len(), 2);

        let empty_file = parsed.files.iter().find(|f| f.length == 0).unwrap();
        assert_eq!(empty_file.pieces_root, None);
    }

    #[test]
    fn parse_nested_directories() {
        // Build file tree with nested dirs: dir/subdir/file.txt
        let root = [0xFF; 32];
        let mut info = HashMap::new();
        info.insert(b"name".to_vec(), Value::Bytes(b"test".to_vec()));
        info.insert(b"piece length".to_vec(), Value::Int(262144));
        info.insert(b"meta version".to_vec(), Value::Int(2));

        // Nested: dir -> subdir -> file.txt -> {"": {length, pieces root}}
        let mut file_props = HashMap::new();
        file_props.insert(b"length".to_vec(), Value::Int(1000));
        file_props.insert(b"pieces root".to_vec(), Value::Bytes(root.to_vec()));
        let mut file_entry = HashMap::new();
        file_entry.insert(b"".to_vec(), Value::Dict(file_props));

        let mut subdir = HashMap::new();
        subdir.insert(b"file.txt".to_vec(), Value::Dict(file_entry));

        let mut dir = HashMap::new();
        dir.insert(b"subdir".to_vec(), Value::Dict(subdir));

        let mut file_tree = HashMap::new();
        file_tree.insert(b"dir".to_vec(), Value::Dict(dir));

        info.insert(b"file tree".to_vec(), Value::Dict(file_tree));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info));
        torrent.insert(b"piece layers".to_vec(), Value::Dict(HashMap::new()));
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        let parsed = V2TorrentInfo::parse(&bytes).unwrap();
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].path, vec!["dir", "subdir", "file.txt"]);
    }

    #[test]
    fn piece_layers_parsed() {
        let root = [0xAA; 32].parent(&[0xAA; 32]);
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 500000, Some(root))]);
        let info = V2TorrentInfo::parse(&bytes).unwrap();

        let hashes = info.piece_layers.hashes(&root).unwrap();
        // 500000 / 262144 = 2 pieces (ceil)
        assert_eq!(hashes.len(), 2);
    }

    #[test]
    fn piece_length_must_describe_a_complete_layer_of_blocks() {
        for length in [0, 8192, 16385, 49152, u64::MAX] {
            let bytes = build_v2_torrent("test", length, vec![("empty", 0, None)]);
            assert!(V2TorrentInfo::parse(&bytes).is_err(), "length={length}");
        }
    }

    #[test]
    fn validate_piece_layers_with_real_data() {
        // Build actual file data and compute real merkle tree
        let piece_length = (BLOCK_SIZE * 2) as u64; // 32 KiB pieces
        let file_data = vec![0xBB; BLOCK_SIZE * 4 + 5]; // 3 pieces, with a short final block
        let tree =
            MerkleTree::from_data(&file_data, file_data.len() as u64, file_data.len() as u64);
        let root = tree.root();
        let piece_hashes: Vec<_> = (0..3).map(|i| tree.node(1, i).unwrap()).collect();

        // Build torrent with real hashes
        let mut info_map = HashMap::new();
        info_map.insert(b"name".to_vec(), Value::Bytes(b"test".to_vec()));
        info_map.insert(b"piece length".to_vec(), Value::Int(piece_length as i64));
        info_map.insert(b"meta version".to_vec(), Value::Int(2));

        let mut file_props = HashMap::new();
        file_props.insert(b"length".to_vec(), Value::Int(file_data.len() as i64));
        file_props.insert(b"pieces root".to_vec(), Value::Bytes(root.to_vec()));
        let mut file_entry = HashMap::new();
        file_entry.insert(b"".to_vec(), Value::Dict(file_props));
        let mut file_tree = HashMap::new();
        file_tree.insert(b"file.dat".to_vec(), Value::Dict(file_entry));
        info_map.insert(b"file tree".to_vec(), Value::Dict(file_tree));

        // Real piece layers
        let hashes_bytes: Vec<u8> = piece_hashes.iter().flat_map(|h| h.to_vec()).collect();
        let mut piece_layers_dict = HashMap::new();
        piece_layers_dict.insert(root.to_vec(), Value::Bytes(hashes_bytes));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info_map));
        torrent.insert(b"piece layers".to_vec(), Value::Dict(piece_layers_dict));
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        let parsed = V2TorrentInfo::parse(&bytes).unwrap();
        assert_eq!(parsed.piece_count(), 3);
    }

    #[test]
    fn validate_piece_layers_fails_with_bad_hashes() {
        let root = [0xCC; 32];
        // Build torrent with mismatched piece layers
        let mut info_map = HashMap::new();
        info_map.insert(b"name".to_vec(), Value::Bytes(b"test".to_vec()));
        info_map.insert(b"piece length".to_vec(), Value::Int(262144));
        info_map.insert(b"meta version".to_vec(), Value::Int(2));

        let mut file_props = HashMap::new();
        file_props.insert(b"length".to_vec(), Value::Int(500000));
        file_props.insert(b"pieces root".to_vec(), Value::Bytes(root.to_vec()));
        let mut file_entry = HashMap::new();
        file_entry.insert(b"".to_vec(), Value::Dict(file_props));
        let mut file_tree = HashMap::new();
        file_tree.insert(b"file.dat".to_vec(), Value::Dict(file_entry));
        info_map.insert(b"file tree".to_vec(), Value::Dict(file_tree));

        // Wrong piece layer hashes (won't match root)
        let bad_hashes = vec![0xDD; 64]; // 2 fake hashes
        let mut piece_layers_dict = HashMap::new();
        piece_layers_dict.insert(root.to_vec(), Value::Bytes(bad_hashes));

        let mut torrent = HashMap::new();
        torrent.insert(b"info".to_vec(), Value::Dict(info_map));
        torrent.insert(b"piece layers".to_vec(), Value::Dict(piece_layers_dict));
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        assert!(V2TorrentInfo::parse(&bytes).is_err());
    }

    #[test]
    fn info_hash_v2_is_sha256_of_info_dict() {
        let root = [0xAA; 32];
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 1000, Some(root))]);
        let info = V2TorrentInfo::parse(&bytes).unwrap();

        // Manually verify: SHA-256 of info_dict_bytes should match info_hash_v2
        let mut hasher = Sha256::new();
        hasher.update(&info.info_dict_bytes);
        let expected: Hash256 = hasher.finalize().into();
        assert_eq!(info.info_hash_v2, expected);

        // Truncated should be first 20 bytes
        assert_eq!(info.info_hash_v2_truncated, expected[..20]);
    }
}
