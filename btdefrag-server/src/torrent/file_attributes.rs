/// BEP 47 — Padding Files and Extended File Attributes.
///
/// Parses the `attr` field from torrent file entries into a structured type.
/// Attribute characters: `p` (padding), `h` (hidden), `x` (executable), `l` (symlink).

use lava_torrent::bencode::BencodeElem;

/// Parsed file attributes from BEP 47's `attr` field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileAttributes {
    padding: bool,
    executable: bool,
    hidden: bool,
    symlink: bool,
}

impl FileAttributes {
    /// Parse attributes from a raw `attr` bencode element.
    pub fn from_attr_elem(elem: Option<&BencodeElem>) -> Self {
        let mut attrs = Self {
            padding: false,
            executable: false,
            hidden: false,
            symlink: false,
        };

        let bytes: &[u8] = match elem {
            Some(BencodeElem::String(s)) => s.as_bytes(),
            Some(BencodeElem::Bytes(b)) => b.as_slice(),
            _ => return attrs,
        };

        for &ch in bytes {
            match ch {
                b'p' => attrs.padding = true,
                b'h' => attrs.hidden = true,
                b'x' => attrs.executable = true,
                b'l' => attrs.symlink = true,
                _ => {}
            }
        }

        attrs
    }

    /// Extract attributes from a lava_torrent file's `extra_fields`.
    pub fn from_lava_file(file: &lava_torrent::torrent::v1::File) -> Self {
        let elem = file.extra_fields.as_ref().and_then(|ef| ef.get("attr"));
        Self::from_attr_elem(elem)
    }

    /// Parse attributes from raw bytes (e.g., from serde_bencode values).
    pub fn from_attr_bytes(bytes: &[u8]) -> Self {
        let mut attrs = Self {
            padding: false,
            executable: false,
            hidden: false,
            symlink: false,
        };
        for &ch in bytes {
            match ch {
                b'p' => attrs.padding = true,
                b'h' => attrs.hidden = true,
                b'x' => attrs.executable = true,
                b'l' => attrs.symlink = true,
                _ => {}
            }
        }
        attrs
    }

    /// Returns an empty set of attributes (all false).
    pub fn empty() -> Self {
        Self {
            padding: false,
            executable: false,
            hidden: false,
            symlink: false,
        }
    }

    pub fn is_padding(&self) -> bool {
        self.padding
    }

    pub fn is_executable(&self) -> bool {
        self.executable
    }

    pub fn is_hidden(&self) -> bool {
        self.hidden
    }

    pub fn is_symlink(&self) -> bool {
        self.symlink
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn attrs_from_str(s: &str) -> FileAttributes {
        let elem = BencodeElem::String(s.to_string());
        FileAttributes::from_attr_elem(Some(&elem))
    }

    fn attrs_from_bytes(b: &[u8]) -> FileAttributes {
        let elem = BencodeElem::Bytes(b.to_vec());
        FileAttributes::from_attr_elem(Some(&elem))
    }

    // --- Command-side: from_attr_elem ---

    #[test]
    fn attr_p_only() {
        let a = attrs_from_str("p");
        assert!(a.is_padding());
        assert!(!a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_all_flags_phxl() {
        let a = attrs_from_str("phxl");
        assert!(a.is_padding());
        assert!(a.is_hidden());
        assert!(a.is_executable());
        assert!(a.is_symlink());
    }

    #[test]
    fn attr_mixed_order_xp() {
        let a = attrs_from_str("xp");
        assert!(a.is_padding());
        assert!(a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_empty_string() {
        let a = attrs_from_str("");
        assert!(!a.is_padding());
        assert!(!a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_unknown_chars_ignored() {
        let a = attrs_from_str("zpq");
        assert!(a.is_padding());
        assert!(!a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_only_unknown() {
        let a = attrs_from_str("zq");
        assert!(!a.is_padding());
        assert!(!a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_bytes_p() {
        let a = attrs_from_bytes(b"p");
        assert!(a.is_padding());
        assert!(!a.is_executable());
    }

    #[test]
    fn attr_bytes_phx() {
        let a = attrs_from_bytes(b"phx");
        assert!(a.is_padding());
        assert!(a.is_hidden());
        assert!(a.is_executable());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_missing_none() {
        let a = FileAttributes::from_attr_elem(None);
        assert!(!a.is_padding());
        assert!(!a.is_executable());
        assert!(!a.is_hidden());
        assert!(!a.is_symlink());
    }

    #[test]
    fn attr_wrong_type_int() {
        let elem = BencodeElem::Integer(42);
        let a = FileAttributes::from_attr_elem(Some(&elem));
        assert!(!a.is_padding());
        assert!(!a.is_executable());
    }

    // --- Command-side: from_lava_file ---

    #[test]
    fn from_lava_file_no_extra_fields() {
        let file = lava_torrent::torrent::v1::File {
            length: 1024,
            path: std::path::PathBuf::from("test.txt"),
            extra_fields: None,
        };
        let a = FileAttributes::from_lava_file(&file);
        assert!(!a.is_padding());
    }

    #[test]
    fn from_lava_file_with_padding() {
        let mut ef = HashMap::new();
        ef.insert("attr".to_string(), BencodeElem::String("p".to_string()));
        let file = lava_torrent::torrent::v1::File {
            length: 512,
            path: std::path::PathBuf::from(".pad/512"),
            extra_fields: Some(ef),
        };
        let a = FileAttributes::from_lava_file(&file);
        assert!(a.is_padding());
    }
}
