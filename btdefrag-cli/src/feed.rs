use anyhow::{Context, Result, ensure};
use btdefrag_proto::{
    TorrentReference,
    btdefrag::{
        DistributedFeedRequest, bt_defrag_client::BtDefragClient,
        distributed_feed_request::Reference,
    },
};
use std::path::PathBuf;
use tonic::transport::Channel;

#[derive(clap::Args, Debug)]
pub struct Feed {
    /// A local feed .torrent, exact topic magnet, or BEP 46 publisher magnet.
    source: String,
    /// Download to this directory and trust the feed's tracker hostnames.
    #[arg(long)]
    output: Option<PathBuf>,
    /// Select original zero-based indices from the destination edition.
    #[arg(long="item",value_delimiter=',',value_parser=clap::value_parser!(i32).range(0..))]
    items: Vec<i32>,
    /// Follow this many previous HEAD links before inspecting.
    #[arg(long, default_value_t = 0)]
    previous: u32,
    /// Follow this many archive links, after any previous HEAD links.
    #[arg(long, default_value_t = 0)]
    archives: u32,
}

impl Feed {
    fn request(self) -> Result<DistributedFeedRequest> {
        let reference = match TorrentReference::from(self.source.as_str()) {
            TorrentReference::Magnet(uri) => Reference::Magnet(uri.to_owned()),
            TorrentReference::File(path) => {
                let path = std::fs::canonicalize(path).context("feed torrent")?;
                ensure!(path.is_file(), "expected a feed file");
                Reference::TorrentPath(
                    path.into_os_string()
                        .into_string()
                        .map_err(|_| anyhow::anyhow!("invalid feed path"))?,
                )
            }
        };
        let output_directory = if let Some(dir) = self.output {
            let path = dir.canonicalize().context("feed output directory")?;
            ensure!(path.is_dir(), "feed output must be a directory");
            Some(
                path.to_str()
                    .context("invalid output directory")?
                    .to_owned(),
            )
        } else {
            None
        };
        Ok(DistributedFeedRequest {
            reference: Some(reference),
            output_directory,
            file_indices: self.items,
            previous: self.previous,
            archives: self.archives,
        })
    }

    pub async fn read(self, client: &mut BtDefragClient<Channel>) -> Result<()> {
        // A BEP 9 dictionary can occupy 16 MiB. A catalog spells 20-byte
        // hints in hex and can exceed the default RPC decoding limit.
        let feed = client
            .clone()
            .max_decoding_message_size(32 * 1024 * 1024)
            .distributed_feed(self.request()?)
            .await?
            .into_inner();
        println!(
            "{}\t{}",
            if feed.archive { "ARCHIVE" } else { "HEAD" },
            feed.info_hash
        );
        for (label, link) in [
            ("SOURCE", feed.update_source),
            ("PREVIOUS", feed.previous),
            ("ARCHIVE_NEXT", feed.archive_next),
        ] {
            if let Some(uri) = link {
                println!("{label}\t{uri}");
            }
        }
        println!("INDEX\tBYTES\tSHA1_HINT\tNAME");
        for item in feed.items {
            println!(
                "{}\t{}\t{}\t{:?}",
                item.file_index, item.length, item.sha1_hint, item.name
            );
        }
        for id in feed.download_ids {
            println!("DOWNLOAD\t{id}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Commands};
    use clap::Parser;

    #[test]
    fn bep_0049_preview_keeps_the_original_magnet_and_requires_explicit_actions() -> Result<()> {
        let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&so=0&so=2";
        let Commands::Feed(feed) = Cli::try_parse_from(["btdefrag", "feed", uri])?.command else {
            unreachable!()
        };
        let request = feed.request()?;
        assert_eq!(request.reference, Some(Reference::Magnet(uri.to_owned())));
        assert!(request.output_directory.is_none());
        assert!(request.file_indices.is_empty());
        assert_eq!((request.previous, request.archives), (0, 0));
        let Commands::Feed(feed) = Cli::try_parse_from([
            "btdefrag",
            "feed",
            "Cargo.toml",
            "--item",
            "0,2",
            "--previous",
            "1",
            "--archives",
            "2",
            "--output",
            ".",
        ])?
        .command
        else {
            unreachable!()
        };
        let request = feed.request()?;
        assert!(
            matches!(request.reference,Some(Reference::TorrentPath(path)) if std::path::Path::new(&path).is_absolute())
        );
        assert!(request.output_directory.is_some());
        assert_eq!(request.file_indices, [0, 2]);
        assert_eq!((request.previous, request.archives), (1, 2));
        assert!(Cli::try_parse_from(["btdefrag", "feed", uri, "--item=-1"]).is_err());
        Ok(())
    }
}
