//! Exercise the entire restored v2 download over a loopback HTTP tracker and
//! peer. The first file ends inside piece 0. The second owns pieces 1 and 2.
use super::*;
use crate::bep::bep_0003::{
    handshake::Handshake,
    messages::{PeerCodec, PeerMessage},
};
use futures::{SinkExt, StreamExt};
use serde_bencode::value::Value::{self, Bytes, Dict, Int};
use sha2::Sha256;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_util::codec::Framed;

/// A hybrid peer may only send file bytes after the v2 upgrade. The v1
/// identity still commits to the exact zero-filled gap before the next file.
#[tokio::test]
async fn hybrid_checks_both_hashes_without_requesting_padding() -> Result<()> {
    use Value::List;
    use sha1::Sha1;
    let fixture = Fixture {
        first: vec![7; 16384],
        tail: vec![9; 16],
    };
    let Dict(mut outer) =
        serde_bencode::from_bytes(&fixture.torrent("https://tracker.invalid/announce")?)?
    else {
        unreachable!()
    };
    let Some(Dict(info)) = outer.get_mut(b"info".as_slice()) else {
        unreachable!()
    };
    let file = |name: &[u8], length, padding| {
        let mut entry = std::collections::HashMap::from([
            (b"length".to_vec(), Int(length)),
            (b"path".to_vec(), List(vec![Bytes(name.to_vec())])),
        ]);
        if padding {
            entry.insert(b"attr".to_vec(), Bytes(vec![b'p']));
        }
        Dict(entry)
    };
    info.insert(
        b"files".to_vec(),
        List(vec![
            file(b"a", 1, false),
            file(b"pad", 16383, true),
            file(b"b", 16400, false),
        ]),
    );
    let mut padded = [0; 16384];
    padded[0] = b'a';
    let hashes = [
        Sha1::digest(padded),
        Sha1::digest(&fixture.first),
        Sha1::digest(&fixture.tail),
    ]
    .concat();
    info.insert(b"pieces".to_vec(), Bytes(hashes));
    let bytes = serde_bencode::to_bytes(&Dict(outer))?;
    let meta = Metainfo::parse(&bytes)?;
    let first = DownloadSource::select(&meta, 0)?;
    assert!(first.verifies(0, b"a"));
    assert!(!first.verifies(0, &padded));
    assert!(!first.verifies(0, b"b"));
    let last = DownloadSource::select(&meta, 2)?;
    assert!(last.verifies(2, &fixture.tail));
    let tmp = tempfile::tempdir()?;
    let output = tmp.path().join("a");
    std::fs::write(&output, b"a")?;
    let path = output.to_str().unwrap();
    let db = OwnDb::connect_in_memory().await?;
    let hash = meta.info_hash;
    let id = db
        .create_download(path, 1, &[first.registration(0, Some(meta))])
        .await?;
    let file_id = db.upsert_managed_file(&Sha256::digest(b"a"), 1).await?;
    db.set_download_output(id, &hash, path, file_id).await?;
    assert_eq!(db.get_have_piece_indices(&hash).await?, [0]);
    let stored = db
        .get_torrent_layout(&hash, TorrentVersion::Hybrid, 16384)
        .await?;
    assert_eq!(stored.read_piece(0).await?, padded);
    let mut other = Metainfo::parse(&bytes)?;
    let crate::torrent::Verification::Hybrid { ref mut hashes, .. } = other.verification else {
        unreachable!()
    };
    hashes[0] = Sha1::digest(b"a").into();
    assert!(!DownloadSource::select(&other, 0)?.verifies(0, b"a"));
    Ok(())
}

#[test]
fn explicit_padding_is_local_but_shared_file_bytes_still_come_from_the_peer() -> Result<()> {
    use sha1::Sha1;
    // The target b shares the leading piece with a. A pathless padding
    // entry completes its last piece. c starts at the next boundary.
    let hashes = [
        Sha1::digest(b"abbb"),
        Sha1::digest(b"b\0\0\0"),
        Sha1::digest(b"c"),
    ]
    .concat();
    let info=[b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi4e4:pathl1:beed4:attr1:p6:lengthi3eed6:lengthi1e4:pathl1:ceee4:name3:set12:piece lengthi4e6:pieces60:".as_slice(),&hashes,b"e"].concat();
    let meta = Metainfo::restore(&info, vec![], vec![])?;
    let b = DownloadSource::select(&meta, 1)?;
    assert!(b.verifies(0, b"abbb"));
    assert!(!b.verifies(0, b"bbb"));
    assert!(b.verifies(1, b"b"));
    assert!(!b.verifies(1, b"c"));
    assert!(DownloadSource::select(&meta, 2).is_err());
    assert!(DownloadSource::select(&meta, 3)?.verifies(2, b"c"));
    Ok(())
}

struct Fixture {
    first: Vec<u8>,
    tail: Vec<u8>,
}

impl Fixture {
    fn torrent(&self, tracker: &str) -> Result<Vec<u8>> {
        let a = Sha256::digest(&self.first);
        let b = Sha256::digest(&self.tail);
        let layer = [a.as_slice(), b.as_slice()].concat();
        let root = Sha256::digest(&layer).to_vec();
        let leaf = |size, hash| {
            Dict(
                [(
                    vec![],
                    Dict(
                        [
                            (b"length".to_vec(), Int(size)),
                            (b"pieces root".to_vec(), Bytes(hash)),
                        ]
                        .into(),
                    ),
                )]
                .into(),
            )
        };
        let info = Dict(
            [
                (
                    b"file tree".to_vec(),
                    Dict(
                        [
                            (b"a".to_vec(), leaf(1, Sha256::digest(b"a").to_vec())),
                            (
                                b"b".to_vec(),
                                leaf((self.first.len() + self.tail.len()) as i64, root.clone()),
                            ),
                        ]
                        .into(),
                    ),
                ),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"archive".to_vec())),
                (b"piece length".to_vec(), Int(16384)),
            ]
            .into(),
        );
        Ok(serde_bencode::to_bytes(&Dict(
            [
                (b"announce".to_vec(), Bytes(tracker.as_bytes().to_vec())),
                (b"info".to_vec(), info),
                (
                    b"piece layers".to_vec(),
                    Dict([(root, Bytes(layer))].into()),
                ),
            ]
            .into(),
        ))?)
    }

    async fn transfer(&self) -> Result<()> {
        let tracker = TcpListener::bind("127.0.0.1:0").await?;
        let peer = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        let bytes = self.torrent(&url)?;
        let meta = Metainfo::parse(&bytes)?;
        let hash = meta.info_hash;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("archive.torrent");
        let target = dir.path().join("downloaded");
        let db = OwnDb::connect_in_memory().await?;
        let mut coordinator = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0x32; 20],
            std::num::NonZeroU16::new(6881),
        );
        std::fs::write(&path, bytes)?;
        let selected = SourceMembership {
            expected: ExpectedHash::Wire(hash),
            file_index: 1,
            torrent_path: path.to_str().unwrap().to_owned(),
        };
        let size = (self.first.len() + self.tail.len()) as i64;
        let (input, source) = coordinator.sources().parse_source(selected, size).await?;
        assert!(source.matches_layout(size, 16384));
        let id = db
            .create_download(target.to_str().unwrap(), size, &[input])
            .await?;
        std::fs::remove_file(path)?;
        // Prior traffic counts across restart, but a stale verified counter
        // cannot suppress requests for bytes missing from staging.
        let prior = 16384;
        db.update_download_progress(id, prior, prior).await?;
        assert_eq!(coordinator.resume_downloads().await?, 1);

        let (mut http, _) = tracker.accept().await?;
        let mut lines = BufReader::new(&mut http).lines();
        let request = lines.next_line().await?.context("missing announce")?;
        assert!(
            request.starts_with("GET /announce?")
                && request.contains(&format!("left={}", size + 1))
        );
        while lines
            .next_line()
            .await?
            .is_some_and(|line| !line.is_empty())
        {}
        let compact = [
            b"\x7f\x00\x00\x01".as_slice(),
            &peer.local_addr()?.port().to_be_bytes(),
        ]
        .concat();
        let body = serde_bencode::to_bytes(&Value::Dict(
            [
                (b"interval".to_vec(), Int(120)),
                (b"peers".to_vec(), Bytes(compact)),
            ]
            .into(),
        ))?;
        http.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
        http.write_all(&body).await?;
        drop(http);
        let (mut stream, _) = peer.accept().await?;
        let offer = Handshake::read(&mut stream).await?;
        let response = Handshake::new(hash, [0x75; 20]);
        assert!(response.accept(&offer, None)?.1.fast());
        response.write(&mut stream).await?;
        let mut framed = Framed::new(stream, PeerCodec::default());
        framed.send(PeerMessage::HaveAll).await?;
        framed.send(PeerMessage::Unchoke).await?;
        let mut requested = Vec::new();
        while requested.len() < 3 {
            let message = framed.next().await.context("peer closed before retry")??;
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = message
            {
                assert_eq!(begin, 0);
                let data = match index {
                    1 => self.first.clone(),
                    2 if !requested.contains(&2) => vec![0; self.tail.len()],
                    2 => self.tail.clone(),
                    _ => anyhow::bail!("unexpected piece {index}"),
                };
                assert_eq!(data.len(), length as usize);
                requested.push(index);
                assert!(!target.exists());
                framed
                    .send(PeerMessage::Piece { index, begin, data })
                    .await?;
            }
        }
        requested.sort();
        assert_eq!(requested, [1, 2, 2]);
        let task = coordinator
            .active_downloads
            .remove(&id)
            .context("missing active task")?;
        assert!(!task.task.await?);
        assert_eq!(
            std::fs::read(target)?,
            [self.first.as_slice(), self.tail.as_slice()].concat()
        );
        assert_eq!(db.get_have_piece_indices(&hash).await?, [1, 2]);
        let row = db
            .get_active_downloads()
            .await?
            .into_iter()
            .find(|r| r.id == id)
            .context("missing completed download")?;
        assert_eq!(row.bytes_verified, size);
        assert_eq!(row.bytes_downloaded, prior + size + self.tail.len() as i64);
        // The layer must still authenticate the immutable info dictionary on restore.
        let (root, mut layer) = db.get_all_piece_layers(&hash).await?.pop().unwrap();
        layer[0] ^= 1;
        db.insert_piece_layers(&hash, 1, &root, &layer).await?;
        assert!(coordinator.stored_source(hash, 1).await.is_err());
        Ok(())
    }
}

#[tokio::test]
async fn restored_aligned_download_retries_corruption_and_publishes_only_the_file() -> Result<()> {
    let fixture = Fixture {
        first: vec![0x7b; 16384],
        tail: b"short v2 tail".to_vec(),
    };
    tokio::time::timeout(Duration::from_secs(8), fixture.transfer()).await?
}

/// Negotiate asymmetric BEP 10 IDs, request the authenticated dictionary and
/// obtain the missing layer over the same connection. No tracker exists here.
#[tokio::test]
async fn magnet_requires_every_sha256_byte_and_authenticates_piece_layers() -> Result<()> {
    let observations = magnet_exchanges().await?;
    let results = observations
        .iter()
        .filter(|row| row["action"] == "finish")
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 8);
    for (flags, row) in results.iter().enumerate() {
        assert_eq!(row["state"]["resolved"], flags & 3 == 3);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_v2() -> Result<()> {
    crate::bep::conformance::trace_model("bep_0009_v2", 9, magnet_exchanges().await?);
    Ok(())
}

async fn magnet_exchanges() -> Result<Vec<serde_json::Value>> {
    use crate::bep::{
        bep_0009::{Magnet, UtMetadataMessage},
        bep_0010::ExtensionMessage,
        bep_0052::{hashes::HashResponse, layers::PieceLayers},
    };
    use serde_json::json;
    let fixture = Fixture {
        first: vec![0x52; 16384],
        tail: vec![0x53; 17],
    };
    let meta = Metainfo::parse(&fixture.torrent("https://tracker.invalid/announce")?)?;
    let digest = Sha256::digest(&meta.info_dict_bytes);
    let full = ExpectedHash::try_from(hex::encode(digest).as_str())?;
    assert!(full.authenticates(&meta));
    let mut wrong = digest;
    wrong[31] ^= 1;
    assert!(!ExpectedHash::try_from(hex::encode(wrong).as_str())?.authenticates(&meta));
    let db = OwnDb::connect_in_memory().await?;
    let coordinator = Downloads::new(
        db,
        Arc::new(TrackerClient::new()),
        Default::default(),
        [46; 20],
        std::num::NonZeroU16::new(6881),
    );
    let resolver = coordinator.sources();
    let db_before = coordinator.db.get_all_torrents().await?.is_empty();
    let mut observations = vec![json!({"state":{"resolved":!db_before}})];
    for flags in 0..8 {
        let intact = flags & 1 != 0;
        let valid_proof = flags & 2 != 0;
        let future = flags & 4 != 0;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let magnet = Magnet::try_from(
            format!(
                "magnet:?xt=urn:btmh:1220{}&x.pe={address}",
                hex::encode(digest)
            )
            .as_str(),
        )?;
        if flags == 7 {
            // Existing catalog entries may predate storage of the raw dictionary.
            coordinator
                .db
                .upsert_torrent(
                    &meta.info_hash,
                    &meta.name,
                    16384,
                    16384 + 17,
                    &[],
                    &[46; 20],
                    6881,
                    None,
                    Some(&digest),
                    meta.version(),
                )
                .await?;
        }
        let mut raw = meta.info_dict_bytes.clone();
        let layers = PieceLayers::from_rows(
            16384,
            meta.rooted_files()
                .filter_map(|(_, root, layer)| Some((root.to_vec(), layer?.to_vec())))
                .collect(),
        );
        let hash = meta.info_hash;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let request = Handshake::read(&mut socket).await?;
            Handshake::new(hash, [8; 20]).accept(&request, None)?;
            Handshake::new(hash, [8; 20]).write(&mut socket).await?;
            let mut wire = Framed::new(socket, PeerCodec::default());
            assert_eq!(wire.next().await.unwrap()?, PeerMessage::HaveNone);
            let PeerMessage::Extended { ext_id: 0, payload } = wire.next().await.unwrap()? else {
                anyhow::bail!("expected handshake")
            };
            let offered = Bencoded::new(&payload).dictionary_value(b"m")?.unwrap();
            assert!(
                Bencoded::new(offered)
                    .dictionary_value(b"ut_pex")?
                    .is_none()
            );
            let local_id = serde_bencode::from_bytes::<i64>(
                Bencoded::new(offered)
                    .dictionary_value(b"ut_metadata")?
                    .unwrap(),
            )? as u8;
            if flags == 3 {
                // Initial inventory precedes the extended handshake.
                wire.feed(PeerMessage::Bitfield {
                    bitfield: vec![0x55; 20000],
                })
                .await?;
            }
            let offer = format!("d1:md11:ut_metadatai77ee13:metadata_sizei{}ee", raw.len());
            wire.send(PeerMessage::Extended {
                ext_id: 0,
                payload: offer.into_bytes(),
            })
            .await?;
            let PeerMessage::Extended {
                ext_id: 77,
                payload,
            } = wire.next().await.unwrap()?
            else {
                anyhow::bail!("expected remote ID")
            };
            assert_eq!(
                UtMetadataMessage::decode(&payload)?,
                UtMetadataMessage::Request { piece: 0 }
            );
            if future {
                wire.feed(PeerMessage::Extended {
                    ext_id: local_id,
                    payload: b"d8:msg_typei9e5:piecei0ee".to_vec(),
                })
                .await?;
            }
            if !intact {
                let pos = raw.windows(7).position(|s| s == b"archive").unwrap();
                raw[pos] ^= 1;
            }
            wire.send(PeerMessage::Extended {
                ext_id: local_id,
                payload: UtMetadataMessage::Data {
                    piece: 0,
                    total_size: raw.len() as u64,
                    data: raw,
                }
                .encode(),
            })
            .await?;
            let proof_request = match wire.next().await.transpose()? {
                Some(PeerMessage::HashRequest(req)) => {
                    let mut reply = layers.answer(req);
                    if !valid_proof && let HashResponse::Hashes { hashes, .. } = &mut reply {
                        hashes[0] ^= 1;
                    }
                    wire.send(reply.into()).await?;
                    true
                }
                None => false,
                other => anyhow::bail!("expected proof request or close, got {other:?}"),
            };
            Ok::<_, anyhow::Error>((local_id, proof_request))
        });
        let result = tokio::time::timeout(Duration::from_secs(3), resolver.magnet(&magnet)).await?;
        let (local_id, requested) =
            tokio::time::timeout(Duration::from_secs(3), server).await???;
        observations.push(json!({"action":"offer","args":[],"state":{"pending":local_id!=0}}));
        if future {
            observations.push(json!({"action":"extension","args":[],"state":{"future":future}}));
        }
        observations
            .push(json!({"action":"dictionary","args":[intact],"state":{"requested":requested}}));
        let resolved = result.is_ok();
        let verified = if let Ok(resolved) = result {
            let (downloaded, hints) = resolved.into_parts();
            assert_eq!(
                hints.contacts().collect::<Vec<_>>(),
                [(address, meta.info_hash)]
            );
            downloaded.info_dict_bytes == meta.info_dict_bytes
                && DownloadSource::select(&downloaded, 1)?.verifies(2, &fixture.tail)
        } else {
            false
        };
        if requested {
            observations.push(
                json!({"action":"hashes","args":[valid_proof],"state":{"verified":verified}}),
            );
        }
        observations.push(
            json!({"action":"finish","args":[],"state":{"resolved":resolved,"verified":verified}}),
        );
    }
    Ok(observations)
}

/// A hybrid cached under its v1 key can be re-added with only its full v2
/// topic. Unknown full digests with the same prefix must not open sockets.
#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_cached() -> Result<()> {
    use crate::bep::bep_0009::Magnet;
    use serde_json::json;
    let db = OwnDb::connect_in_memory().await?;
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [9; 20],
        std::num::NonZeroU16::new(6881),
    );
    let resolver = coordinator.sources();
    let mut trace = vec![json!({"state":{"reused":!db.get_all_torrents().await?.is_empty()}})];
    for private in [true, false] {
        let leaf = Sha256::digest(b"a");
        let piece = Sha1::digest(b"a");
        let suffix = if private {
            b"7:privatei1ee".as_slice()
        } else {
            b"e"
        };
        let info = [
            b"d9:file treed1:ad0:d6:lengthi1e11:pieces root32:".as_slice(),
            &leaf,
            b"eee6:lengthi1e12:meta versioni2e4:name1:a12:piece lengthi16384e6:pieces20:",
            &piece,
            suffix,
        ]
        .concat();
        let meta = Metainfo::restore(&info, vec![], vec![])?;
        let hash = meta.info_hash;
        let digest = Sha256::digest(&info);
        db.upsert_torrent(
            &hash,
            &meta.name,
            16384,
            1,
            &[],
            &[9; 20],
            6881,
            Some(&info),
            Some(&digest),
            meta.version(),
        )
        .await?;
        let v1 = format!("xt=urn:btih:{}", hex::encode(hash));
        let v2 = format!("xt=urn:btmh:1220{}", hex::encode(digest));
        let mut other = digest;
        other[31] ^= 1;
        let invalid = format!("xt=urn:btmh:1220{}", hex::encode(other));
        // Check the cold dual-topic preference before any v2 registration.
        // The route replay covers re-adding after cancellation of v2.
        for (topic, xt) in [
            (0, v1.clone()),
            (2, format!("{v1}&{v2}")),
            (1, v2),
            (3, invalid),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let magnet = Magnet::try_from(format!("magnet:?{xt}&x.pe={addr}").as_str())?;
            let row = db
                .known_swarm(magnet.identity())
                .await?
                .context("missing hybrid alias")?;
            let raw = row.info_dict.as_deref().context("missing stored info")?;
            trace.push(json!({"action":"lookup","args":[private,topic],
                "state":{"hit":row.info_hash==hash,"private":!Discovery::try_from(raw)?.allows_exchange(),
                         "authenticated":magnet.identity().verify(raw),"secondary":magnet.wire_hash()!=hash}}));
            let (result, dialed) = tokio::select! {
                response=resolver.magnet(&magnet)=>(response.ok(),false),
                peer=listener.accept()=>{let _=peer?;(None,true)}
            };
            let reused = result
                .as_ref()
                .is_some_and(|link| link.carries(hash, &info));
            let available = result.is_some_and(|link| link.reached(addr));
            let alternate = if available {
                let directory = tempfile::tempdir()?;
                let link = resolver
                    .select(&format!("magnet:?{xt}&x.pe={addr}"))
                    .await?;
                let ids = link.start(&mut coordinator, directory.path()).await?;
                let sent = tokio::time::timeout(Duration::from_secs(3), async {
                    let (mut conn, _) = listener.accept().await?;
                    Handshake::read(&mut conn).await
                })
                .await??;
                coordinator.cancel_download(ids[0]).await?;
                sent.identifies(digest.first_chunk::<20>().unwrap())
            } else {
                false
            };
            trace.push(
                json!({"action":"resolve","args":[],"state":{"reused":reused,"dialed":dialed}}),
            );
            trace.push(json!({"action":"allow_hint","args":[],"state":{"available":available}}));
            if available {
                trace.push(json!({"action":"connect","args":[],"state":{"alternate":alternate}}));
            }
        }
    }
    crate::bep::conformance::trace_model("bep_0009_cached", 9, trace);
    Ok(())
}
