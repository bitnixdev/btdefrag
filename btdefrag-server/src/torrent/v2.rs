// BEP 52 v2 torrent metainfo parsing.
//
// Parses v2 and hybrid torrent files. lava_torrent 0.11 does not support v2,
// so we parse directly from bencode.

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

use crate::torrent::file_attributes::FileAttributes;
use crate::torrent::merkle::Hash256;

/// Which version(s) a torrent uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentVersion {
    V1Only,
    V2Only,
    Hybrid,
}

impl TorrentVersion {
    pub fn to_db_int(self) -> i32 {
        match self {
            TorrentVersion::V1Only => 1,
            TorrentVersion::V2Only => 2,
            TorrentVersion::Hybrid => 3,
        }
    }

    pub fn from_db_int(val: i32) -> Self {
        match val {
            2 => TorrentVersion::V2Only,
            3 => TorrentVersion::Hybrid,
            _ => TorrentVersion::V1Only,
        }
    }

    pub fn has_v2(self) -> bool {
        matches!(self, TorrentVersion::V2Only | TorrentVersion::Hybrid)
    }

    pub fn has_v1(self) -> bool {
        matches!(self, TorrentVersion::V1Only | TorrentVersion::Hybrid)
    }
}

/// A file entry parsed from a v2 `file tree` dict.
#[derive(Debug, Clone)]
pub struct V2FileEntry {
    /// Path components (e.g., ["dir", "subdir", "file.txt"]).
    pub path: Vec<String>,
    /// File size in bytes.
    pub length: u64,
    /// Merkle root of the file's 16 KiB block hashes. None for empty files (length == 0).
    pub pieces_root: Option<Hash256>,
    /// File attributes from the `attr` field.
    pub attributes: FileAttributes,
}

/// Parsed v2 torrent metadata.
#[derive(Debug, Clone)]
pub struct V2TorrentInfo {
    pub version: TorrentVersion,
    pub name: String,
    pub piece_length: u64,
    pub files: Vec<V2FileEntry>,
    /// Map from pieces_root -> piece layer hashes for that file.
    pub piece_layers: HashMap<Hash256, Vec<Hash256>>,
    /// Raw bencoded info dictionary bytes.
    pub info_dict_bytes: Vec<u8>,
    /// SHA-256 of the info dict (the v2 info hash).
    pub info_hash_v2: Hash256,
    /// First 20 bytes of info_hash_v2, used on the wire for hybrid torrents.
    pub info_hash_v2_truncated: [u8; 20],
    /// V1 info hash (SHA-1), present only for hybrid torrents.
    pub info_hash_v1: Option<[u8; 20]>,
    /// V1 piece hashes, present only for hybrid torrents.
    pub v1_pieces: Option<Vec<[u8; 20]>>,
}

/// Detect which version a torrent file uses by examining its info dict keys.
pub fn detect_version(torrent_bytes: &[u8]) -> Result<TorrentVersion> {
    let value: serde_bencode::value::Value =
        serde_bencode::from_bytes(torrent_bytes).context("invalid bencode")?;

    let dict = match value {
        serde_bencode::value::Value::Dict(d) => d,
        _ => bail!("torrent is not a dict"),
    };

    let info = match dict.get(&b"info"[..].to_vec()) {
        Some(serde_bencode::value::Value::Dict(d)) => d,
        _ => bail!("missing or invalid info dict"),
    };

    let has_file_tree = info.contains_key(&b"file tree"[..].to_vec());
    let has_meta_version = info.contains_key(&b"meta version"[..].to_vec());
    let has_v1_pieces = info.contains_key(&b"pieces"[..].to_vec());

    match (has_file_tree || has_meta_version, has_v1_pieces) {
        (true, true) => Ok(TorrentVersion::Hybrid),
        (true, false) => Ok(TorrentVersion::V2Only),
        (false, _) => Ok(TorrentVersion::V1Only),
    }
}

/// Parse a v2 or hybrid torrent file.
pub fn parse_v2_torrent(torrent_bytes: &[u8]) -> Result<V2TorrentInfo> {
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
    let info_dict_bytes =
        serde_bencode::to_bytes(info_value).context("failed to re-encode info dict")?;

    // Compute v2 info hash (SHA-256)
    let info_hash_v2: Hash256 = {
        let mut hasher = Sha256::new();
        hasher.update(&info_dict_bytes);
        hasher.finalize().into()
    };

    let mut info_hash_v2_truncated = [0u8; 20];
    info_hash_v2_truncated.copy_from_slice(&info_hash_v2[..20]);

    // Detect version
    let has_file_tree = info.contains_key(&b"file tree"[..].to_vec());
    let has_v1_pieces = info.contains_key(&b"pieces"[..].to_vec());
    let version = match (has_file_tree, has_v1_pieces) {
        (true, true) => TorrentVersion::Hybrid,
        (true, false) => TorrentVersion::V2Only,
        (false, _) => bail!("not a v2 torrent (no file tree)"),
    };

    // Name
    let name = match info.get(&b"name"[..].to_vec()) {
        Some(serde_bencode::value::Value::Bytes(b)) => {
            String::from_utf8_lossy(b).into_owned()
        }
        _ => bail!("missing or invalid name"),
    };

    // Piece length
    let piece_length = match info.get(&b"piece length"[..].to_vec()) {
        Some(serde_bencode::value::Value::Int(n)) => *n as u64,
        _ => bail!("missing or invalid piece length"),
    };

    // File tree
    let file_tree = match info.get(&b"file tree"[..].to_vec()) {
        Some(serde_bencode::value::Value::Dict(d)) => d,
        _ => bail!("missing or invalid file tree"),
    };

    let files = walk_file_tree(file_tree, &[])?;

    // V1 pieces (for hybrid)
    let (info_hash_v1, v1_pieces) = if has_v1_pieces {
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
        let mut v1_pieces = Vec::new();
        for chunk in pieces_bytes.chunks(20) {
            if chunk.len() == 20 {
                let mut h = [0u8; 20];
                h.copy_from_slice(chunk);
                v1_pieces.push(h);
            }
        }

        (Some(v1_hash), Some(v1_pieces))
    } else {
        (None, None)
    };

    // Piece layers (outer dict, not inside info)
    let piece_layers = match dict.get(&b"piece layers"[..].to_vec()) {
        Some(serde_bencode::value::Value::Dict(d)) => parse_piece_layers(d)?,
        None => HashMap::new(),
        _ => bail!("invalid piece layers"),
    };

    Ok(V2TorrentInfo {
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

/// Recursively walk a v2 `file tree` dict to extract file entries.
///
/// The file tree is a nested dict structure where:
/// - Directory entries are dicts containing more entries
/// - File entries are dicts containing a "" key with the file's properties
fn walk_file_tree(
    dict: &HashMap<Vec<u8>, serde_bencode::value::Value>,
    path_prefix: &[String],
) -> Result<Vec<V2FileEntry>> {
    let mut files = Vec::new();

    for (key, value) in dict {
        let name = String::from_utf8_lossy(key).into_owned();

        match value {
            serde_bencode::value::Value::Dict(inner) => {
                // Check if this is a file entry (has "" key) or a directory
                if let Some(props) = inner.get(&b""[..].to_vec()) {
                    // This is a file entry
                    let props_dict = match props {
                        serde_bencode::value::Value::Dict(d) => d,
                        _ => bail!("file properties is not a dict"),
                    };

                    let length = match props_dict.get(&b"length"[..].to_vec()) {
                        Some(serde_bencode::value::Value::Int(n)) => *n as u64,
                        _ => bail!("missing or invalid file length"),
                    };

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
                        None
                    };

                    let attributes = match props_dict.get(&b"attr"[..].to_vec()) {
                        Some(serde_bencode::value::Value::Bytes(b)) => {
                            FileAttributes::from_attr_bytes(b)
                        }
                        _ => FileAttributes::empty(),
                    };

                    let mut path = path_prefix.to_vec();
                    path.push(name);

                    files.push(V2FileEntry {
                        path,
                        length,
                        pieces_root,
                        attributes,
                    });
                } else {
                    // This is a directory — recurse
                    let mut subpath = path_prefix.to_vec();
                    subpath.push(name);
                    let sub_files = walk_file_tree(inner, &subpath)?;
                    files.extend(sub_files);
                }
            }
            _ => bail!("unexpected value type in file tree"),
        }
    }

    // Sort by path for deterministic output
    files.sort_by(|a, b| a.path.cmp(&b.path));

    Ok(files)
}

/// Parse the `piece layers` dict from the outer torrent dict.
///
/// Keys are pieces_root (32-byte SHA-256), values are concatenated 32-byte hashes.
fn parse_piece_layers(
    dict: &HashMap<Vec<u8>, serde_bencode::value::Value>,
) -> Result<HashMap<Hash256, Vec<Hash256>>> {
    let mut result = HashMap::new();

    for (key, value) in dict {
        if key.len() != 32 {
            continue; // Skip invalid keys
        }
        let mut pieces_root = [0u8; 32];
        pieces_root.copy_from_slice(key);

        let hashes_bytes = match value {
            serde_bencode::value::Value::Bytes(b) => b,
            _ => continue,
        };

        if hashes_bytes.len() % 32 != 0 {
            bail!("piece layer hashes not a multiple of 32 bytes");
        }

        let hashes: Vec<Hash256> = hashes_bytes
            .chunks(32)
            .map(|chunk| {
                let mut h = [0u8; 32];
                h.copy_from_slice(chunk);
                h
            })
            .collect();

        result.insert(pieces_root, hashes);
    }

    Ok(result)
}

/// Validate that piece layers match the pieces_root values in the file entries.
pub fn validate_piece_layers(info: &V2TorrentInfo) -> Result<()> {
    use crate::torrent::merkle::merkle_root_from_leaves;

    for file in &info.files {
        if let Some(pieces_root) = file.pieces_root {
            if let Some(layer_hashes) = info.piece_layers.get(&pieces_root) {
                let computed_root = merkle_root_from_leaves(layer_hashes.clone());
                if computed_root != pieces_root {
                    bail!(
                        "piece layer root mismatch for file {:?}: expected {}, got {}",
                        file.path,
                        hex::encode(pieces_root),
                        hex::encode(computed_root)
                    );
                }
            }
            // It's valid for piece layers to be absent if piece_length == 16 KiB
            // (the piece layer IS the leaf layer, and is stored in pieces_root directly)
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::torrent::merkle::{self, BLOCK_SIZE};
    use serde_bencode::value::Value;

    /// Helper: build a minimal v2 torrent as bencode Value.
    fn build_v2_torrent(
        name: &str,
        piece_length: u64,
        file_entries: Vec<(&str, u64, Option<Hash256>)>,
    ) -> Vec<u8> {
        let mut info = HashMap::new();
        info.insert(
            b"name".to_vec(),
            Value::Bytes(name.as_bytes().to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            Value::Int(piece_length as i64),
        );
        info.insert(
            b"meta version".to_vec(),
            Value::Int(2),
        );

        // Build file tree
        let mut file_tree = HashMap::new();
        let mut piece_layers_dict = HashMap::new();

        for (path, length, pieces_root) in &file_entries {
            let mut props = HashMap::new();
            props.insert(b"length".to_vec(), Value::Int(*length as i64));
            if let Some(root) = pieces_root {
                props.insert(b"pieces root".to_vec(), Value::Bytes(root.to_vec()));

                // Add fake piece layer data if file has content
                if *length > 0 {
                    let num_pieces = (*length + piece_length - 1) / piece_length;
                    let fake_hashes: Vec<u8> = (0..num_pieces)
                        .flat_map(|_| [0xAA; 32].to_vec())
                        .collect();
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
        if !piece_layers_dict.is_empty() {
            torrent.insert(b"piece layers".to_vec(), Value::Dict(piece_layers_dict));
        }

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

        assert_eq!(detect_version(&bytes).unwrap(), TorrentVersion::V1Only);
    }

    #[test]
    fn detect_v2_only() {
        let root = [0xAA; 32];
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 1000, Some(root))]);
        assert_eq!(detect_version(&bytes).unwrap(), TorrentVersion::V2Only);
    }

    #[test]
    fn detect_hybrid() {
        let root = [0xBB; 32];
        // Build v2 torrent, then add v1 pieces to make it hybrid
        let value: Value = serde_bencode::from_bytes(
            &build_v2_torrent("test", 262144, vec![("file.txt", 1000, Some(root))]),
        )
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
        assert_eq!(detect_version(&bytes).unwrap(), TorrentVersion::Hybrid);
    }

    #[test]
    fn parse_single_file_v2() {
        let root = [0xCC; 32];
        let bytes = build_v2_torrent("myfile", 262144, vec![("file.txt", 5000, Some(root))]);
        let info = parse_v2_torrent(&bytes).unwrap();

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
            vec![
                ("a.txt", 1000, Some(root_a)),
                ("b.txt", 2000, Some(root_b)),
            ],
        );
        let info = parse_v2_torrent(&bytes).unwrap();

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
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        let parsed = parse_v2_torrent(&bytes).unwrap();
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
        let bytes = serde_bencode::to_bytes(&Value::Dict(torrent)).unwrap();

        let parsed = parse_v2_torrent(&bytes).unwrap();
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].path, vec!["dir", "subdir", "file.txt"]);
    }

    #[test]
    fn piece_layers_parsed() {
        let root = [0xAA; 32];
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 500000, Some(root))]);
        let info = parse_v2_torrent(&bytes).unwrap();

        assert!(info.piece_layers.contains_key(&root));
        let hashes = &info.piece_layers[&root];
        // 500000 / 262144 = 2 pieces (ceil)
        assert_eq!(hashes.len(), 2);
    }

    #[test]
    fn validate_piece_layers_with_real_data() {
        // Build actual file data and compute real merkle tree
        let piece_length = (BLOCK_SIZE * 2) as u64; // 32 KiB pieces
        let file_data = vec![0xBB; BLOCK_SIZE * 4]; // 4 blocks = 2 pieces
        let tree = merkle::build_merkle_tree(&file_data);
        let root = tree.last().unwrap()[0];
        let piece_hashes = merkle::extract_piece_layer(&tree, piece_length, file_data.len() as u64);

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

        let parsed = parse_v2_torrent(&bytes).unwrap();
        assert!(validate_piece_layers(&parsed).is_ok());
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

        let parsed = parse_v2_torrent(&bytes).unwrap();
        assert!(validate_piece_layers(&parsed).is_err());
    }

    #[test]
    fn info_hash_v2_is_sha256_of_info_dict() {
        let root = [0xAA; 32];
        let bytes = build_v2_torrent("test", 262144, vec![("file.txt", 1000, Some(root))]);
        let info = parse_v2_torrent(&bytes).unwrap();

        // Manually verify: SHA-256 of info_dict_bytes should match info_hash_v2
        let mut hasher = Sha256::new();
        hasher.update(&info.info_dict_bytes);
        let expected: Hash256 = hasher.finalize().into();
        assert_eq!(info.info_hash_v2, expected);

        // Truncated should be first 20 bytes
        assert_eq!(info.info_hash_v2_truncated, expected[..20]);
    }
}
