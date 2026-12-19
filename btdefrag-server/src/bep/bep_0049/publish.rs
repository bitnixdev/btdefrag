//! Publish local bytes as a multi-file BEP 49 edition. Existing torrent
//! files are never re-encoded, so signatures, unknown keys and their entire
//! outer envelope survive distribution.
use super::Edition;
use crate::bep::{bep_0035::CertificateFile, bep_0039::UpdateUrl};
use crate::{
    bep::bep_0003::metainfo::PathComponent,
    torrent::{Metainfo, TorrentOutput},
};
use anyhow::{Context, Result, ensure};
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use sha1::{Digest, Sha1};
use std::{
    collections::HashSet,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

#[derive(Debug, clap::Args)]
pub struct CreateFeed {
    /// Feed name, one path component.
    #[arg(long)]
    name: String,
    /// Write new metainfo here. Existing files are never replaced.
    #[arg(long)]
    output: PathBuf,
    /// Mark this edition as an older archive.
    #[arg(long,conflicts_with_all=["previous","bep46_source"])]
    archive: bool,
    /// BEP 9 magnet of the next older archive.
    #[arg(long)]
    archive_next: Option<String>,
    /// BEP 9 magnet of the previous HEAD.
    #[arg(long)]
    previous: Option<String>,
    /// Optional BEP 46 publisher magnet.
    #[arg(long)]
    bep46_source: Option<String>,
    /// Local PEM or DER certificate pin for automatic BEP 39 updates.
    #[arg(long)]
    originator: Option<PathBuf>,
    /// Optional BEP 39 HTTP(S) endpoint without the info_hash parameter.
    #[arg(long)]
    update_url: Option<String>,
    /// Optional announce URL for this edition.
    #[arg(long)]
    tracker: Option<String>,
    /// Power-of-two piece size in bytes.
    #[arg(long, default_value_t = 65536)]
    piece_length: u32,
    /// Supply the items in publication order, oldest first.
    #[arg(required = true)]
    items: Vec<PathBuf>,
}

impl CreateFeed {
    pub fn execute(self) -> Result<()> {
        let bytes = self.encode()?;
        let metadata = Metainfo::parse(&bytes)?;
        Edition::try_from(&metadata)?;
        TorrentOutput::new(self.output).publish(&bytes)?;
        println!("magnet:?xt=urn:btih:{}", hex::encode(metadata.info_hash));
        Ok(())
    }

    fn encode(&self) -> Result<Vec<u8>> {
        ensure!(
            self.piece_length.is_power_of_two() && (16384..=16777216).contains(&self.piece_length),
            "feed piece length must be a power of two between 16 KiB and 16 MiB"
        );
        PathComponent::try_from(self.name.as_str())?;
        let mut links = std::collections::HashMap::new();
        if self.archive {
            links.insert(b"archive".to_vec(), Int(1));
        }
        for (key, link) in [
            ("prev", &self.previous),
            ("archive next", &self.archive_next),
            ("bep46 source", &self.bep46_source),
        ] {
            if let Some(uri) = link {
                links.insert(key.as_bytes().to_vec(), Bytes(uri.as_bytes().to_vec()));
            }
        }
        let mut stream = PieceStream::new(self.piece_length as usize);
        let mut files = Vec::new();
        let mut seen = HashSet::new();
        for path in &self.items {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .context("feed item needs a UTF-8 filename")?;
            PathComponent::try_from(name)?;
            ensure!(
                seen.insert(name),
                "use distinct item names when publishing a feed"
            );
            files.push(stream.include(path, name)?);
        }
        if let Some(padding) = stream.align() {
            files.push(padding);
        }
        let mut fields = std::collections::HashMap::from([
            (b"bep49".to_vec(), Dict(links)),
            (b"files".to_vec(), List(files)),
            (b"name".to_vec(), Bytes(self.name.as_bytes().to_vec())),
            (b"piece length".to_vec(), Int(i64::from(self.piece_length))),
            (b"pieces".to_vec(), Bytes(stream.hashes)),
        ]);
        if let Some(path) = self.originator.as_deref() {
            let cert = CertificateFile::from(path).originator_der()?;
            fields.insert(b"originator".to_vec(), Bytes(cert));
        }
        if let Some(raw) = &self.update_url {
            let url = UpdateUrl::try_from(raw.as_bytes())?;
            fields.insert(b"update-url".to_vec(), Bytes(url.encode()));
        }
        let mut outer = std::collections::HashMap::from([(b"info".to_vec(), Dict(fields))]);
        if let Some(tracker) = &self.tracker {
            let url = url::Url::parse(tracker)?;
            ensure!(
                url.has_host() && matches!(url.scheme(), "http" | "https" | "udp"),
                "invalid announce URL"
            );
            outer.insert(b"announce".to_vec(), Bytes(tracker.as_bytes().to_vec()));
        }
        Ok(serde_bencode::to_bytes(&Dict(outer))?)
    }
}

/// A file's hint covers exactly its bytes, even when that file shares a
/// piece with its neighbors. The piece stream alone includes the final gap.
struct PieceStream {
    length: usize,
    used: usize,
    piece: Sha1,
    hashes: Vec<u8>,
}

impl PieceStream {
    fn new(length: usize) -> Self {
        Self {
            length,
            used: 0,
            piece: Sha1::new(),
            hashes: Vec::new(),
        }
    }

    fn include(&mut self, path: &Path, name: &str) -> Result<Value> {
        ensure!(
            path.symlink_metadata()?.is_file(),
            "feed items must be regular files"
        );
        let mut file = File::open(path)?;
        let length = i64::try_from(file.metadata()?.len())?;
        let mut read = 0;
        let mut digest = Sha1::new();
        let mut buffer = [0; 65536];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            read += n as i64;
            ensure!(read <= length, "feed item changed while publishing");
            digest.update(&buffer[..n]);
            self.extend(&buffer[..n]);
        }
        ensure!(read == length, "feed item changed while publishing");
        Ok(Dict(
            [
                (b"length".to_vec(), Int(length)),
                (
                    b"path".to_vec(),
                    List(vec![Bytes(name.as_bytes().to_vec())]),
                ),
                (b"sha1".to_vec(), Bytes(digest.finalize().to_vec())),
            ]
            .into(),
        ))
    }

    fn extend(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let (bytes, rest) = data.split_at((self.length - self.used).min(data.len()));
            self.piece.update(bytes);
            self.used += bytes.len();
            data = rest;
            if self.used == self.length {
                self.hashes.extend(self.piece.finalize_reset());
                self.used = 0;
            }
        }
    }

    fn align(&mut self) -> Option<Value> {
        if self.used == 0 {
            return None;
        }
        let padding = self.length - self.used;
        let mut remaining = padding;
        let zero = [0; 16384];
        while remaining > 0 {
            let count = remaining.min(zero.len());
            self.extend(&zero[..count]);
            remaining -= count;
        }
        Some(Dict(
            [
                (b"length".to_vec(), Int(padding as i64)),
                (
                    b"path".to_vec(),
                    List(vec![
                        Bytes(b".pad".to_vec()),
                        Bytes(padding.to_string().into_bytes()),
                    ]),
                ),
                (b"attr".to_vec(), Bytes(b"p".to_vec())),
            ]
            .into(),
        ))
    }
}
