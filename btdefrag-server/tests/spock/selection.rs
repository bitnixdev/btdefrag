//! Drive the public download API, a loopback seed, SQLite and real outputs.
//! The reference sets live solely in the Spock model.
use anyhow::{Context, Result, ensure};
use btdefrag_server::{
    bep::bep_0003::{
        handshake::Handshake,
        messages::{PeerCodec, PeerMessage},
    },
    db::own::OwnDb,
    swarm::download_coordinator::DownloadCoordinator,
    torrent::Metainfo,
    tracker::TrackerClient,
};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio_util::codec::Framed;

pub struct Catalog {
    directory: TempDir,
    output: std::path::PathBuf,
    db: OwnDb,
    downloads: DownloadCoordinator,
    hash: [u8; 20],
    peer: TcpListener,
}

impl Catalog {
    pub async fn open() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        std::fs::create_dir(directory.path().join("out"))?;
        let db = OwnDb::connect(&directory.path().join("catalog.sqlite")).await?;
        let info = [
            b"d5:filesld6:lengthi1e4:pathl6:folder1:aeed6:lengthi0e4:pathl1:bee".as_slice(),
            b"d4:attr1:p6:lengthi1eed4:attr1:l4:pathl1:le12:symlink pathl1:aeee",
            b"4:name3:set12:piece lengthi2e6:pieces20:",
            &Sha1::digest(b"a\0"),
            b"e",
        ]
        .concat();
        let meta = Metainfo::restore(&info, vec![], vec![])?;
        let hash = meta.info_hash;
        db.upsert_torrent(
            &hash,
            &meta.name,
            meta.piece_length,
            meta.total_size(),
            &[],
            &[17; 20],
            6881,
            Some(&info),
            None,
            meta.version(),
        )
        .await?;
        let downloads = Self::client(&db).await?;
        let peer = TcpListener::bind("127.0.0.1:0").await?;
        Ok(Self {
            output: directory.path().join("out"),
            directory,
            db,
            downloads,
            hash,
            peer,
        })
    }

    async fn client(db: &OwnDb) -> Result<DownloadCoordinator> {
        Ok(DownloadCoordinator::new(
            db.clone(),
            Arc::new(TrackerClient::for_listener(
                &tokio::net::TcpListener::bind("127.0.0.1:0").await?,
                &[],
            )?),
            Default::default(),
            [17; 20],
            6881,
        ))
    }

    pub async fn finish(mut self) -> Result<()> {
        for row in self.db.get_active_downloads().await? {
            if row.state == "downloading" {
                self.downloads.cancel_download(row.id).await?;
            }
        }
        Ok(())
    }

    async fn seed(&self) -> Result<()> {
        let (mut socket, _) = self.peer.accept().await?;
        let request = Handshake::read(&mut socket).await?;
        let answer = Handshake::new(self.hash, [19; 20]);
        ensure!(answer.accept(&request, None)?.1.fast());
        answer.write(&mut socket).await?;
        let mut wire = Framed::new(socket, PeerCodec::default());
        wire.send(PeerMessage::HaveAll).await?;
        wire.send(PeerMessage::Unchoke).await?;
        while let Some(message) = wire.next().await {
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = message?
            {
                ensure!(index == 0 && begin == 0 && (1..=2).contains(&length));
                wire.send(PeerMessage::Piece {
                    index,
                    begin,
                    data: b"a\0"[..length as usize].to_vec(),
                })
                .await?;
                break;
            }
        }
        Ok(())
    }

    async fn published(&self) -> Result<()> {
        let ready = async {
            loop {
                let rows = self.db.get_active_downloads().await?;
                if rows
                    .iter()
                    .all(|r| r.state != "downloading" && r.state != "pending")
                {
                    return Ok(());
                }
                sleep(Duration::from_millis(2)).await;
            }
        };
        let peer = async {
            loop {
                self.seed().await?;
            }
        };
        timeout(Duration::from_secs(4), async {
            tokio::select! {result=ready=>result,result=peer=>result}
        })
        .await
        .context("waiting for loopback publication")?
    }

    pub async fn observe(&mut self, message: &Value) -> Result<Value> {
        let mut added = Vec::new();
        let mut ids_added = Vec::new();
        let mut rejected = false;
        let output = self.output.clone();
        let names = ["0-a", "1-b", "2-pad", "3-l"];
        let action = message["action"].as_str().unwrap_or("");
        match action {
            "" if message["op"] == "reset" => {}
            "Catalog::restart" => {
                self.db = OwnDb::connect(&self.directory.path().join("catalog.sqlite")).await?;
                self.downloads = Self::client(&self.db).await?;
                self.downloads.resume_downloads().await?;
            }
            "Catalog::damage" => {
                std::fs::write(output.join(names[0]), b"x")?;
                self.output = tempfile::tempdir_in(self.directory.path())?.keep();
            }
            "Catalog::remove" => {
                let (index,): (usize,) = serde_json::from_value(message["args"].clone())?;
                let path = output.join(names[index]);
                if path.exists() {
                    let path = path.canonicalize()?;
                    self.db
                        .unregister_file_by_path(path.to_str().unwrap())
                        .await?;
                    std::fs::remove_file(path)?;
                }
            }
            _ => {
                let suffix = match action {
                    "Catalog::unrestricted" => String::new(),
                    "Catalog::malformed" => "&so=0,2-".into(),
                    "Catalog::select" => {
                        let (first, last, zero): (u32, u32, bool) =
                            serde_json::from_value(message["args"].clone())?;
                        let extra = if zero { "&so=0" } else { "" };
                        format!("&so={first}-{last}{extra}")
                    }
                    _ => anyhow::bail!("unknown selection action {action}"),
                };
                let uri = format!(
                    "magnet:?xt=urn:btih:{}&x.pe={}{suffix}",
                    hex::encode(self.hash),
                    self.peer.local_addr()?
                );
                let started = async {
                    self.downloads
                        .resolver()
                        .select(&uri)
                        .await?
                        .start(&mut self.downloads, &output)
                        .await
                }
                .await;
                match started {
                    Ok(ids) => {
                        for id in ids {
                            let inputs = self.db.get_download_sources(id).await?;
                            assert_eq!(inputs.len(), 1);
                            added.push(inputs[0].file_index);
                            ids_added.push((id, inputs[0].file_index));
                        }
                    }
                    Err(_) => rejected = true,
                }
            }
        }
        self.published().await?;
        let statuses = self.downloads.list_downloads().await?;
        let complete: Vec<_> = ids_added
            .into_iter()
            .filter_map(|(id, index)| {
                statuses
                    .iter()
                    .any(|r| {
                        r.download_id == id && r.state == "complete" && r.progress_pct() == 100.0
                    })
                    .then_some(index)
            })
            .collect();
        let active = self.db.selected_files(&self.hash).await?;
        assert_eq!(
            added.len(),
            added.iter().collect::<HashSet<_>>().len(),
            "duplicate download"
        );
        let mut published = Vec::new();
        let mut unsafe_path = false;
        for entry in std::fs::read_dir(&self.output)? {
            let file = entry?;
            let name = file.file_name();
            let index = names.iter().position(|&n| n == name);
            if file.file_type()?.is_file()
                && let Some(i @ 0..=1) = index
                && std::fs::read(file.path())? == if i == 0 { b"a".as_slice() } else { b"" }
            {
                published.push(i);
            } else {
                unsafe_path = true;
            }
        }
        Ok(
            json!({"active":active,"published":published,"added":added,"complete":complete,"rejected":rejected,"unsafe_path":unsafe_path}),
        )
    }
}
