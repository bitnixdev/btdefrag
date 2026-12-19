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
        let mut coordinator = DownloadCoordinator::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [0x32; 20],
            6881,
        );
        std::fs::write(&path, bytes)?;
        let selected = SourceMembership {
            info_hash: hash,
            file_index: 1,
            torrent_path: path.to_str().unwrap().to_owned(),
        };
        let size = (self.first.len() + self.tail.len()) as i64;
        let (input, source) = coordinator.parse_source(selected, size).await?;
        assert!(source.matches_layout(size, 16384));
        let id = db
            .create_download(target.to_str().unwrap(), size, &[input])
            .await?;
        std::fs::remove_file(path)?;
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
