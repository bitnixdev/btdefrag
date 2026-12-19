pub mod bep_0044;

pub mod btdefrag {
    tonic::include_proto!("btdefrag");
}

/// The CLI resolves local paths on the caller's machine. Magnet links must
/// reach the server verbatim, including repeated query fields.
pub enum TorrentReference<'a> {
    File(&'a str),
    Magnet(&'a str),
}

impl<'a> From<&'a str> for TorrentReference<'a> {
    fn from(value: &'a str) -> Self {
        match value.split_once(':') {
            Some((scheme, _)) if scheme.eq_ignore_ascii_case("magnet") => Self::Magnet(value),
            _ => Self::File(value),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_leading_magnet_scheme_bypasses_path_resolution() {
        for text in ["MaGnEt:?xt=first&xt=second", "magnet:"] {
            assert!(
                matches!(TorrentReference::from(text),TorrentReference::Magnet(raw) if raw==text)
            );
        }
        for text in [
            "magnet.torrent",
            "🧲:file",
            "/tmp/magnet:?x",
            "C:\t.torrent",
            "magnetized:x",
        ] {
            assert!(
                matches!(TorrentReference::from(text),TorrentReference::File(path) if path==text)
            );
        }
    }
}
