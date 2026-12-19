//! Exercise the actual publication command and consumers of the same bytes.
use super::{Publication, Publisher, Runtime, StatusCode, Subscription, TrackerClient, Url};
use crate::bep::{
    bep_0003::bencode::Bencoded, bep_0035::SigningIdentity, bep_0036::Subscription as Reader,
    bep_0049::CreateFeed, conformance,
};
use anyhow::{Context, Result};
use btdefrag_proto::btdefrag::ReadRssRequest;
use clap::Parser;
use futures::TryStreamExt;
use serde_json::json;
use std::{fs, path::Path};

#[derive(Parser)]
struct Publish {
    #[command(flatten)]
    feed: CreateFeed,
}

impl Publisher {
    fn wrap(
        &self,
        next: &[u8],
        owner: &SigningIdentity,
        other: &SigningIdentity,
        variant: u8,
        embedded: bool,
    ) -> Result<Vec<u8>> {
        let signed_url = |id| {
            let url = self.endpoint(id);
            format!("d10:update-url{}:{url}e", url.len()).into_bytes()
        };
        let url = signed_url(2);
        if variant == 4 {
            return other.sign(next, Some(&signed_url(3)), embedded);
        }
        let mut signed = owner.sign(next, (variant != 3).then_some(url.as_slice()), embedded)?;
        match variant {
            1 | 3 => {
                // Unauthenticated extra fields before and between original
                // signatures and info. Move both byte ranges verbatim.
                let fields = Bencoded::new(&signed);
                let records = fields
                    .dictionary_value(b"signatures")?
                    .context("signatures")?;
                let info = fields.dictionary_value(b"info")?.context("info")?;
                let foreign = self.endpoint(3);
                Ok([
                    b"d7:comment5:later10:signatures".as_slice(),
                    records,
                    format!("10:update-url{}:{foreign}4:info", foreign.len()).as_bytes(),
                    info,
                    b"e",
                ]
                .concat())
            }
            2 => other.sign(&signed, Some(&signed_url(3)), true),
            5 => {
                let offset = signed
                    .windows(url.len())
                    .position(|w| w == url)
                    .context("missing signed URL")?;
                signed[offset..offset + url.len()].copy_from_slice(&signed_url(3));
                Ok(signed)
            }
            _ => Ok(signed),
        }
    }

    fn create_head(&self, dir: &Path, id: u8, owner: &SigningIdentity) -> Result<Vec<u8>> {
        let certificate = dir.join("certificate");
        let der = owner.certificate_der()?;
        let bytes = if id == 0 {
            der
        } else {
            openssl::x509::X509::from_der(&der)?.to_pem()?
        };
        fs::write(&certificate, bytes)?;
        let first = dir.join("z.torrent");
        fs::write(&first, self.edition(id, None, false)?)?;
        let second = dir.join("a.bin");
        fs::write(&second, b"opaque")?;
        let output = dir.join(format!("{id}.torrent"));
        Publish::try_parse_from([
            "create-feed",
            "--name",
            "edition",
            "--output",
            output.to_str().unwrap(),
            "--originator",
            certificate.to_str().unwrap(),
            "--update-url",
            &self.endpoint(id),
            first.to_str().unwrap(),
            second.to_str().unwrap(),
        ])?
        .feed
        .execute()?;
        Ok(fs::read(output)?)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0039_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let mut observations = vec![json!({"state":{"issued":dir.path().join("0.torrent").exists()}})];
    let root = server
        .create_head(dir.path(), 0, &owner)
        .and_then(Publication::try_from)
        .and_then(Subscription::from_source);
    observations.push(json!({"action":"publish","args":[],"state":{"issued":root.is_ok()}}));
    if let Err(error) = root {
        conformance::trace_model("bep_0039_publication", 39, observations);
        return Err(error);
    }
    let next = server.create_head(dir.path(), 1, &owner)?;
    let original = Publication::try_from(next.clone())?;
    let second = SigningIdentity::fixture("org.example.endorser")?;
    let listing = Publisher::listen().await?;
    let files = Publisher::listen().await?;
    for embedded in [false, true] {
        for wrapper in 0..6 {
            let wire = server.wrap(&next, &owner, &second, wrapper, embedded)?;
            let received = Publication::try_from(wire.clone())?;
            let output = tempfile::tempdir()?;
            let runtime = Runtime::local(output.path()).await?;
            let mut feed =
                Subscription::from_source(Publication::read(&dir.path().join("0.torrent")).await?)?;
            server.reply(StatusCode::OK, wire.clone());
            let approved = runtime.poll(&mut feed).await.is_ok();
            let hash = &original.meta.info_hash;
            let automatic = runtime.db.selected_files(hash).await?;
            let endpoint = Url::parse(
                feed.cursor
                    .request
                    .as_deref()
                    .context("lost live feed URL")?,
            )?;
            let route = endpoint.path().trim_start_matches('/').parse::<u8>()?;

            // RSS selection is explicit. It should only add missing files,
            // even if the same bytes just arrived through automatic updates.
            let xml = format!(
                r#"<rss version="2.0"><channel><item><guid>{}</guid><enclosure type="application/x-bittorrent" length="{}" url="{}/head"/></item></channel></rss>"#,
                original.topic(),
                wire.len(),
                files.base
            );
            listing.reply(StatusCode::OK, xml.into_bytes());
            files.reply(StatusCode::OK, wire.clone());
            let request = ReadRssRequest {
                url: format!("{}/rss", listing.base),
                output_directory: Some(output.path().to_str().unwrap().to_owned()),
                ..Default::default()
            };
            let mut entries = Reader::from_request(
                request,
                &TrackerClient::new(),
                Some(runtime.downloads.clone()),
            )?
            .loopback()
            .updates()
            .try_collect::<Vec<_>>()
            .await?;
            assert_eq!(entries.len(), 1, "one RSS enclosure must yield one result");
            let entry = entries.pop().context("missing enclosure")?;
            let selected = runtime.db.selected_files(hash).await?;
            observations.push(
                json!({"action":"deliver","args":[wrapper,embedded],"state":{
                    "auto_files":automatic,
                    "all_files":selected,
                    "rss_added":entry.download_ids.len(),
                    "next_url":route,
                    "approved":approved,
                    "exact_info":original.meta.info_dict_bytes==received.meta.info_dict_bytes,
                    "enclosure":!entry.failed && entry.torrent_bytes==Some(wire.len() as u64),
                }}),
            );
            for row in runtime.db.get_active_downloads().await? {
                runtime
                    .downloads
                    .lock()
                    .await
                    .cancel_download(row.id)
                    .await?;
            }
        }
    }
    conformance::trace_model("bep_0039_publication", 39, observations);
    Ok(())
}
