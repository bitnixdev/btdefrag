//! BEP 46. Signing happens inside the CLI so the seed never crosses the RPC
//! boundary. Either subscription ends when the user closes this command.
use anyhow::{Context, Result, bail, ensure};
use btdefrag_proto::{
    bep_0044::Signable,
    btdefrag::{FollowUpdateRequest, PublishUpdateRequest, TorrentUpdate},
};
use clap::Args;
use std::{fs::File, io::Read, path::PathBuf};
use zeroize::Zeroizing;

#[derive(Args, Debug)]
pub(super) struct Following {
    /// magnet:?xs=urn:btpk:PUBLIC_KEY with optional &s=HEX and &so=RANGES
    uri: String,
    /// Existing directory. Each version uses a separate hash directory.
    #[arg(long)]
    output: PathBuf,
}

impl TryFrom<Following> for FollowUpdateRequest {
    type Error = anyhow::Error;

    fn try_from(command: Following) -> Result<Self> {
        let root = command
            .output
            .canonicalize()
            .context("update output directory")?;
        ensure!(root.is_dir(), "expected a directory for --output");
        Ok(Self {
            uri: command.uri,
            output_directory: root.to_str().context("invalid output path")?.to_owned(),
        })
    }
}

#[derive(Args, Debug)]
pub(super) struct Publication {
    /// Public torrent registered on this server, identified by its 40-hex-digit v1 hash
    info_hash: String,
    /// Local Ed25519 seed file containing 32 raw bytes or 64 hex digits
    #[arg(long)]
    seed_file: PathBuf,
    /// Increase for each update to this key and salt
    #[arg(long,value_parser=clap::value_parser!(i64).range(0..))]
    sequence: i64,
    /// Optional salt in hex (up to 64 bytes)
    #[arg(long, default_value = "")]
    salt: String,
}

struct Seed(Zeroizing<[u8; 32]>);

impl Seed {
    fn read(reader: impl Read) -> Result<Self> {
        // Bound the read even if a much larger file is supplied. One byte
        // past the longest accepted form (64 digits + CRLF) detects excess.
        let mut input = Zeroizing::new(Vec::with_capacity(67));
        reader.take(67).read_to_end(&mut input)?;
        let mut seed = Zeroizing::new([0; 32]);
        if input.len() == 32 {
            seed.copy_from_slice(&input);
        } else {
            let bytes = input
                .strip_suffix(b"\r\n")
                .or_else(|| input.strip_suffix(b"\n"))
                .unwrap_or(&input);
            if hex::decode_to_slice(bytes, &mut *seed).is_err() {
                bail!("Ed25519 seed must contain 32 raw bytes or 64 hex digits");
            }
        }
        Ok(Self(seed))
    }

    fn publish(&self, hash: [u8; 20], sequence: i64, salt: &[u8]) -> Result<PublishUpdateRequest> {
        let value = [b"d2:ih20:".as_slice(), &hash, b"e"].concat();
        let (key, signature) = Signable::encode(salt, sequence, &value)?.sign(&self.0)?;
        let mut uri = format!("magnet:?xs=urn:btpk:{}", hex::encode(key));
        if !salt.is_empty() {
            uri.push_str("&s=");
            uri.push_str(&hex::encode(salt));
        }
        Ok(PublishUpdateRequest {
            uri,
            sequence,
            value,
            signature: signature.to_vec(),
        })
    }
}

impl TryFrom<Publication> for PublishUpdateRequest {
    type Error = anyhow::Error;

    fn try_from(command: Publication) -> Result<Self> {
        let mut hash = [0; 20];
        hex::decode_to_slice(&command.info_hash, &mut hash)
            .context("expected 40 hex digits for the info hash")?;
        ensure!(command.salt.len() <= 128, "BEP 46 salt exceeds 64 bytes");
        let salt = hex::decode(&command.salt).context("invalid hex salt")?;
        let file = File::open(&command.seed_file).context("cannot open local Ed25519 seed")?;
        ensure!(file.metadata()?.is_file(), "expected a regular seed file");
        Seed::read(file)?.publish(hash, command.sequence, &salt)
    }
}

pub(super) struct Notices(tonic::Streaming<TorrentUpdate>);

impl From<tonic::Streaming<TorrentUpdate>> for Notices {
    fn from(updates: tonic::Streaming<TorrentUpdate>) -> Self {
        Self(updates)
    }
}

impl Notices {
    pub(super) async fn print(mut self) -> Result<()> {
        while let Some(update) = self.0.message().await? {
            if !update.warning.is_empty() {
                eprintln!("{}  {}", update.uri, update.warning);
                continue;
            }
            println!(
                "{}  seq={}  ih={}",
                update.uri, update.sequence, update.info_hash
            );
            if let Some(count) = update.storage_replies {
                println!("Storage acknowledgments {count}");
            }
            for id in update.download_ids {
                println!("Download started  id={id}");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bep_0046_signed_rpc_fields_match_bep_0044() -> Result<()> {
        let raw = [7; 32];
        let reference = Seed::read(raw.as_slice())?.publish([0; 20], 0, b"")?;
        assert!(!reference.uri.contains("&s="));
        for suffix in ["", "\n", "\r\n"] {
            let input = format!("{}{suffix}", hex::encode(raw));
            let key = Seed::read(input.as_bytes())?;
            assert_eq!(key.publish([0; 20], 0, b"")?, reference);
            let rpc = key.publish([0xff; 20], 18, &[0x6e])?;
            let public = rpc
                .uri
                .strip_prefix("magnet:?xs=urn:btpk:")
                .unwrap()
                .strip_suffix("&s=6e")
                .unwrap();
            let expected = [b"d2:ih20:".as_slice(), &[0xff; 20], b"e"].concat();
            assert_eq!(rpc.value, expected);
            let signature: &[u8; 64] = rpc.signature.as_slice().try_into()?;
            let public: [u8; 32] = hex::decode(public)?.try_into().unwrap();
            Signable::encode(&[0x6e], 18, &expected)?.verify(&public, signature)?;
            assert!(
                Signable::encode(&[], 18, &expected)?
                    .verify(&public, signature)
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn bep_0046_malformed_seed_is_bounded_and_redacted() {
        for n in [0, 1, 31, 33, 64, 67, 4096] {
            let raw = vec![b'g'; n];
            let mut input = raw.as_slice();
            let err = Seed::read(&mut input).err().unwrap();
            assert_eq!(input.len(), n.saturating_sub(67));
            assert!(!err.to_string().contains("gg"));
        }
    }

    #[test]
    fn bep_0046_cli_requires_explicit_seed_and_nonnegative_sequence() {
        use crate::{Cli, Commands};
        use clap::Parser;
        let hash = "ff".repeat(20);
        let publish = ["btdefrag", "publish-update", &hash];
        assert!(Cli::try_parse_from(publish).is_err());
        let args = |seq| {
            Cli::try_parse_from(publish.into_iter().chain([
                "--seed-file",
                "publisher.seed",
                "--sequence",
                seq,
            ]))
        };
        assert!(args("-1").is_err());
        assert!(matches!(
            args("0").unwrap().command,
            Commands::PublishUpdate(_)
        ));
        let source = format!("magnet:?xs=urn:btpk:{}", "ab".repeat(32));
        let parsed =
            Cli::try_parse_from(["btdefrag", "follow-update", &source, "--output", "."]).unwrap();
        assert!(matches!(parsed.command, Commands::FollowUpdate(_)));
    }
}
