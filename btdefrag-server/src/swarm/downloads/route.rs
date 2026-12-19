//! Real tracker, metadata exchange, catalog restart and payload transfer.
//! Only the v2 swarm has a metadata peer. The SQLite primary key stays v1.
use super::*;
use crate::bep::{
    bep_0003::{
        handshake::Handshake,
        messages::{PeerCodec, PeerMessage},
    },
    bep_0009::UtMetadataMessage,
    bep_0010::{ExtensionMessage, UT_METADATA_ID},
};
use crate::db::own::DownloadState;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use sha2::Sha256;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_util::codec::Framed;

struct HybridSeed {
    tracker: TcpListener,
    peer: TcpListener,
    info: Vec<u8>,
    primary: [u8; 20],
    digest: [u8; 32],
}
#[derive(Default)]
struct Traffic {
    primary: bool,
    secondary: bool,
    dialed: bool,
}
impl HybridSeed {
    async fn bind(private: bool) -> Result<Self> {
        let info = [
            b"d9:file treed1:ad0:d6:lengthi1e11:pieces root32:".as_slice(),
            &Sha256::digest(b"a"),
            b"eee6:lengthi1e12:meta versioni2e4:name1:a12:piece lengthi16384e6:pieces20:",
            &Sha1::digest(b"a"),
            if private {
                b"7:privatei1ee".as_slice()
            } else {
                b"e"
            },
        ]
        .concat();
        Ok(Self {
            tracker: TcpListener::bind("127.0.0.1:0").await?,
            peer: TcpListener::bind("127.0.0.1:0").await?,
            primary: Sha1::digest(&info).into(),
            digest: Sha256::digest(&info).into(),
            info,
        })
    }
    fn source(&self, dual: bool) -> Result<SourceMembership> {
        let first = if dual {
            format!("xt=urn:btih:{}&", hex::encode(self.primary))
        } else {
            String::new()
        };
        Ok(SourceMembership {
            expected: ExpectedHash::Sha256(self.digest),
            file_index: 0,
            torrent_path: format!(
                "magnet:?{first}xt=urn:btmh:1220{}&tr=http://{}/announce",
                hex::encode(self.digest),
                self.tracker.local_addr()?
            ),
        })
    }
    async fn announce(
        &self,
        mut client: TcpStream,
        payload: bool,
        seen: &mut Traffic,
    ) -> Result<()> {
        let mut lines = BufReader::new(&mut client).lines();
        let request = lines.next_line().await?.context("empty announce")?;
        while lines.next_line().await?.is_some_and(|s| !s.is_empty()) {}
        let encoded = request
            .split_once("info_hash=")
            .context("missing hash")?
            .1
            .split('&')
            .next()
            .unwrap();
        let mut raw = Vec::new();
        let mut bytes = encoded.as_bytes().iter().copied();
        while let Some(b) = bytes.next() {
            if b == b'%' {
                let pair = [bytes.next().unwrap(), bytes.next().unwrap()];
                raw.push(hex::decode(pair)?[0]);
            } else {
                raw.push(b);
            }
        }
        let secondary = raw == self.digest[..20];
        ensure!(secondary || raw == self.primary, "wrong tracker swarm");
        if request.contains("event=started") {
            seen.primary |= !secondary;
            seen.secondary |= secondary;
        }
        let peers = if secondary || payload {
            [
                b"\x7f\x00\x00\x01".as_slice(),
                &self.peer.local_addr()?.port().to_be_bytes(),
            ]
            .concat()
        } else {
            Vec::new()
        };
        let body = [
            format!("d8:intervali300e5:peers{}:", peers.len()).as_bytes(),
            &peers,
            b"e",
        ]
        .concat();
        client
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        client.write_all(&body).await?;
        Ok(())
    }
    async fn transfer(
        &self,
        mut stream: TcpStream,
        payload: bool,
        seen: &mut Traffic,
    ) -> Result<()> {
        let request = Handshake::read(&mut stream).await?;
        let secondary = *self.digest.first_chunk::<20>().unwrap();
        seen.dialed = request.identifies(&secondary);
        let hash = if seen.dialed { secondary } else { self.primary };
        let reply = Handshake::new(hash, [51; 20]);
        reply.accept(&request, None)?;
        reply.write(&mut stream).await?;
        let mut wire = Framed::new(stream, PeerCodec::default());
        if payload {
            wire.send(PeerMessage::HaveAll).await?;
            wire.send(PeerMessage::Unchoke).await?;
        } else {
            let offer = format!(
                "d1:md11:ut_metadatai73ee13:metadata_sizei{}ee",
                self.info.len()
            );
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: offer.into_bytes(),
            })
            .await?;
        }
        while let Some(message) = wire.next().await {
            match message? {
                PeerMessage::Extended {
                    ext_id: 73,
                    payload: raw,
                } if !payload => {
                    assert_eq!(
                        UtMetadataMessage::decode(&raw)?,
                        UtMetadataMessage::Request { piece: 0 }
                    );
                    wire.send(PeerMessage::Extended {
                        ext_id: UT_METADATA_ID,
                        payload: UtMetadataMessage::Data {
                            piece: 0,
                            total_size: self.info.len() as u64,
                            data: self.info.clone(),
                        }
                        .encode(),
                    })
                    .await?;
                    return Ok(());
                }
                PeerMessage::Request {
                    index,
                    begin,
                    length,
                } if payload => {
                    assert_eq!((index, begin, length), (0, 0, 1));
                    wire.send(PeerMessage::Piece {
                        index,
                        begin,
                        data: b"a".to_vec(),
                    })
                    .await?;
                    return Ok(());
                }
                _ => {}
            }
        }
        anyhow::bail!("peer left before request")
    }
    async fn exchange<T>(
        &self,
        payload: bool,
        client: impl Future<Output = Result<T>>,
    ) -> Result<(Result<T>, Traffic)> {
        let mut seen = Traffic::default();
        let serve = async {
            loop {
                tokio::select! {
                    conn=self.tracker.accept()=>self.announce(conn?.0,payload,&mut seen).await?,
                    conn=self.peer.accept()=>self.transfer(conn?.0,payload,&mut seen).await?,
                }
            }
        };
        let result = tokio::select! {
            r=client=>r,
            error=serve=>return error,
        };
        Ok((result, seen))
    }
    async fn route(&self, dual: bool) -> Result<Vec<serde_json::Value>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("catalog.sqlite");
        let db = OwnDb::connect(&path).await?;
        let first = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [42; 20],
            std::num::NonZeroU16::new(6881),
        );
        let mut trace = vec![
            json!({"state":{"registered":!db.get_all_torrents().await?.is_empty()}}),
            json!({"action":"open","args":[dual],"state":{"dual":self.source(dual)?.torrent_path.contains("urn:btih")}}),
        ];
        let resolver = first.sources();
        let (input, seen) = self
            .exchange(false, resolver.parse_source(self.source(dual)?, 1))
            .await?;
        if dual {
            trace
                .push(json!({"action":"primary_empty","args":[],"state":{"primary":seen.primary}}));
        }
        trace.push(json!({"action":"secondary_seed","args":[],"state":{"primary":seen.primary,"secondary":seen.secondary}}));
        trace.push(json!({"action":"authenticate","args":[],"state":{"metadata":seen.dialed && input.is_ok()}}));
        let Ok((input, _)) = input else {
            return Ok(trace);
        };
        let out = dir.path().join("content");
        let id = db
            .create_download(out.to_str().unwrap(), 1, &[input])
            .await?;
        if dual {
            anyhow::ensure!(db.cancel_resumable_download(id).await?);
            let (retry, _) = resolver.parse_source(self.source(dual)?, 1).await?;
            db.create_download(out.to_str().unwrap(), 1, &[retry])
                .await?;
        }
        drop(resolver);
        drop(first);
        drop(db);
        let db = OwnDb::connect(&path).await?;
        let mut client = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [43; 20],
            std::num::NonZeroU16::new(6881),
        );
        for cached in [false, true] {
            let (resumed, out) = if cached {
                // Reload the original link after removing the published file.
                db.unregister_file_by_path(out.to_str().unwrap()).await?;
                std::fs::remove_file(&out)?;
                let link = client
                    .sources()
                    .select(&self.source(dual)?.torrent_path)
                    .await?;
                let ids = link.start(&mut client, dir.path()).await?;
                (ids.len(), dir.path().join("0-a"))
            } else {
                (client.resume_downloads().await?, out.clone())
            };
            trace.push(json!({"action":"restart","args":[],"state":{"registered":resumed==1 && db.get_torrent_info(&self.primary).await?.is_some()}}));
            let (result, payload) = self
                .exchange(true, async {
                    while db
                        .get_active_downloads()
                        .await?
                        .iter()
                        .any(|r| r.state == DownloadState::Downloading)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Ok(std::fs::read(out).is_ok_and(|bytes| bytes == b"a"))
                })
                .await?;
            trace.push(json!({"action":"announce","args":[],"state":{"announced":payload.secondary && !payload.primary}}));
            trace.push(json!({"action":"connect","args":[],"state":{"dialed":payload.dialed}}));
            trace.push(json!({"action":"complete","args":[],"state":{"published":result?}}));
        }
        Ok(trace)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_route() -> Result<()> {
    for private in [false, true] {
        let seed = HybridSeed::bind(private).await?;
        for dual in [false, true] {
            let trace = timeout(Duration::from_secs(6), seed.route(dual)).await??;
            crate::bep::conformance::trace_model("bep_0009_route", 9, trace);
        }
    }
    Ok(())
}
