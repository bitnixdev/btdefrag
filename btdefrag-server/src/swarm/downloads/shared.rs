//! One peer exposes exactly one piece spanning three regular files. Hold
//! its response until a repeated magnet has joined the existing transfer.
use super::*;
use crate::bep::bep_0003::{
    handshake::Handshake,
    messages::{PeerCodec, PeerMessage},
};
use crate::db::own::DownloadState;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};
use tokio_util::codec::Framed;

mod progress;

const DATA: &[u8] = b"abcDefgHijK!";
type Wire = Framed<TcpStream, PeerCodec>;

struct BoundaryPeer {
    listener: TcpListener,
    hash: [u8; 20],
    data: Vec<u8>,
}

impl BoundaryPeer {
    async fn send_pieces(&self, wire: &mut Wire, indices: &[u32]) -> Result<()> {
        let mut needed = indices.to_vec();
        while !needed.is_empty() {
            let Some(message) = wire.next().await else {
                anyhow::bail!("peer disconnected before the version was complete")
            };
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = message?
            {
                assert_eq!((begin, length), (0, 4));
                if let Some(position) = needed.iter().position(|&n| n == index) {
                    needed.swap_remove(position);
                    let start = index as usize * 4;
                    wire.send(PeerMessage::Piece {
                        index,
                        begin,
                        data: self.data[start..start + 4].to_vec(),
                    })
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn start(db: &OwnDb, data: &[u8]) -> Result<Self> {
        use serde_bencode::value::Value::{Bytes, Dict, Int, List};
        let files = data
            .chunks_exact(4)
            .enumerate()
            .map(|(i, _)| {
                Dict(
                    [
                        (b"length".to_vec(), Int(4)),
                        (b"path".to_vec(), List(vec![Bytes(vec![b'a' + i as u8])])),
                    ]
                    .into(),
                )
            })
            .collect();
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"files".to_vec(), List(files)),
                (b"name".to_vec(), Bytes(b"set".to_vec())),
                (
                    b"piece length".to_vec(),
                    Int(data.len().next_power_of_two() as i64),
                ),
                (b"pieces".to_vec(), Bytes(Sha1::digest(data).to_vec())),
            ]
            .into(),
        ))?;
        let hash: [u8; 20] = Sha1::digest(&info).into();
        db.upsert_torrent(
            &hash,
            "set",
            data.len().next_power_of_two() as i64,
            data.len() as i64,
            &[],
            &[1; 20],
            6881,
            Some(&info),
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        Ok(Self {
            listener: TcpListener::bind("127.0.0.1:0").await?,
            hash,
            data: data.to_vec(),
        })
    }

    async fn select(
        &self,
        coordinator: &mut Downloads,
        dir: &std::path::Path,
        so: &str,
    ) -> Result<Vec<i64>> {
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&x.pe={}&so={so}",
            hex::encode(self.hash),
            self.listener.local_addr()?
        );
        coordinator
            .sources()
            .select(&magnet)
            .await?
            .start(coordinator, dir)
            .await
    }

    async fn connect(&self, stream: TcpStream) -> Result<Wire> {
        self.advertise(stream, PeerMessage::HaveAll).await
    }

    async fn advertise(&self, stream: TcpStream, pieces: PeerMessage) -> Result<Wire> {
        let mut wire = self.report(stream, pieces, [9; 20]).await?;
        wire.send(PeerMessage::Unchoke).await?;
        Ok(wire)
    }

    async fn report(
        &self,
        mut stream: TcpStream,
        pieces: PeerMessage,
        id: [u8; 20],
    ) -> Result<Wire> {
        let offer = Handshake::read(&mut stream).await?;
        let reply = Handshake::new(self.hash, id);
        reply.accept(&offer, None)?;
        reply.write(&mut stream).await?;
        let mut wire = Framed::new(stream, PeerCodec::default());
        wire.send(pieces).await?;
        Ok(wire)
    }

    async fn request(&self, wire: &mut Wire) -> Result<()> {
        while let Some(message) = wire.next().await {
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = message?
            {
                ensure!(
                    (index, begin, length) == (0, 0, self.data.len() as u32),
                    "unexpected shared request"
                );
                return Ok(());
            }
        }
        anyhow::bail!("shared peer disconnected before request")
    }

    async fn run(
        &self,
        coordinator: &mut Downloads,
        cancel: bool,
        corrupt: bool,
    ) -> Result<Vec<Value>> {
        let dir = tempfile::tempdir()?;
        let db = coordinator.db.clone();
        let mut trace = vec![json!({"state":{"active":db.selected_files(&self.hash).await?}})];
        let ids = self.select(coordinator, dir.path(), "0-1").await?;
        let mut peer = self.connect(self.listener.accept().await?.0).await?;
        self.request(&mut peer).await?;
        let mut requests = 1;
        trace.push(json!({"action":"start","args":[],"state":{"active":db.selected_files(&self.hash).await?,"requests":requests}}));
        for (extend, so) in [(false, "0-1"), (true, "0-2")] {
            let extra = self.select(coordinator, dir.path(), so).await?;
            assert_eq!(extra.len(), usize::from(extend));
            trace.push(json!({"action":"add","args":[extend],"state":{"active":db.selected_files(&self.hash).await?}}));
        }
        if cancel {
            assert!(coordinator.cancel_download(ids[1]).await?);
            trace.push(json!({"action":"cancel","args":[1],"state":{"active":db.selected_files(&self.hash).await?}}));
        }
        if corrupt {
            peer.send(PeerMessage::Piece {
                index: 0,
                begin: 0,
                data: vec![0; DATA.len()],
            })
            .await?;
            self.request(&mut peer).await?;
            requests += 1;
            let published = db
                .get_active_downloads()
                .await?
                .iter()
                .filter(|r| r.state == DownloadState::Complete)
                .count();
            ensure!(published == 0, "corrupt output published");
            trace.push(json!({"action":"corrupt","args":[],"state":{"requests":requests,"active":db.selected_files(&self.hash).await?}}));
        }
        let reply = PeerMessage::Piece {
            index: 0,
            begin: 0,
            data: DATA.to_vec(),
        };
        peer.send(reply.clone()).await?;
        let mut sockets = vec![peer];
        let completed = async {
            for download in coordinator.active_downloads.values_mut() {
                (&mut download.task).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::pin!(completed);
        loop {
            tokio::select! {
                result = &mut completed => { result?; break; }
                connection = self.listener.accept() => {
                    let mut extra = self.connect(connection?.0).await?;
                    self.request(&mut extra).await?;
                    requests += 1;
                    extra.send(reply.clone()).await?;
                    sockets.push(extra);
                }
            }
        }
        // A completed file can leave more requests queued in the original
        // socket. Read each through EOF before reporting its wire count.
        for wire in &mut sockets {
            requests += trailing_requests(wire).await?;
        }
        let mut files = Vec::new();
        for (index, name) in ["0-a", "1-b", "2-c"].iter().enumerate() {
            let path = dir.path().join(name);
            if path.exists() {
                assert_eq!(std::fs::read(path)?, &DATA[index * 4..index * 4 + 4]);
                files.push(index);
            }
        }
        trace.push(json!({"action":"finish","args":[],"state":{"completed":files,"requests":requests,"connections":sockets.len()}}));
        Ok(trace)
    }
}

async fn transfer(cancel: bool, corrupt: bool) -> Result<Vec<Value>> {
    let db = OwnDb::connect_in_memory().await?;
    let peer = BoundaryPeer::start(&db, DATA).await?;
    let mut coordinator = Downloads::new(
        db,
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    timeout(
        Duration::from_secs(5),
        peer.run(&mut coordinator, cancel, corrupt),
    )
    .await?
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0053_shared() -> Result<()> {
    for cancel in [false, true] {
        for corrupt in [false, true] {
            crate::bep::conformance::trace_model(
                "bep_0053_shared",
                53,
                transfer(cancel, corrupt).await?,
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_one_selection_keeps_the_others_on_one_connection() -> Result<()> {
    let run = transfer(true, true).await?;
    assert_eq!(
        run.last().unwrap()["state"],
        json!({"connections":1,"requests":2,"completed":[0,2]})
    );
    Ok(())
}

#[tokio::test]
async fn queued_selections_reuse_the_verified_piece_without_opening_all_files() -> Result<()> {
    timeout(Duration::from_secs(10), queued_transfer()).await?
}

async fn queued_transfer() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let data: Vec<u8> = (0..72).collect();
    let peer = BoundaryPeer::start(&db, &data).await?;
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let dir = tempfile::tempdir()?;
    let first = peer.select(&mut coordinator, dir.path(), "0-15").await?;
    let mut wire = peer.connect(peer.listener.accept().await?.0).await?;
    peer.request(&mut wire).await?;
    // Wait for all sixteen live destinations to exist before adding more.
    while std::fs::read_dir(dir.path())?.count() < first.len() {
        tokio::task::yield_now().await;
    }
    let queued = peer.select(&mut coordinator, dir.path(), "16-17").await?;
    assert_eq!(queued.len(), 2);
    assert!(coordinator.cancel_download(queued[0]).await?);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), first.len());
    wire.send(PeerMessage::Piece {
        index: 0,
        begin: 0,
        data: data.clone(),
    })
    .await?;
    let all = async {
        for active in coordinator.active_downloads.values_mut() {
            (&mut active.task).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = all => result?,
        _ = peer.listener.accept() => anyhow::bail!("queued file opened a separate peer socket"),
        Ok(()) = peer.request(&mut wire) => anyhow::bail!("queued file re-requested a verified boundary"),
    }
    for (i, chunk) in data.chunks_exact(4).enumerate() {
        let path = dir
            .path()
            .join(format!("{i}-{}", char::from(b'a' + i as u8)));
        if i == 16 {
            assert!(!path.exists());
        } else {
            assert_eq!(std::fs::read(path)?, chunk);
        }
    }
    let rows = db.get_active_downloads().await?;
    assert_eq!(
        rows.iter()
            .filter(|row| row.state == DownloadState::Complete)
            .count(),
        17
    );
    assert_eq!(
        rows.iter().map(|row| row.bytes_downloaded).sum::<i64>(),
        data.len() as i64
    );
    Ok(())
}

#[tokio::test]
async fn three_swarms_share_verified_bytes_and_publish_two_versions() -> Result<()> {
    timeout(Duration::from_secs(10), three_versions()).await?
}

async fn three_versions() -> Result<()> {
    use crate::bep::bep_0003::metainfo::FileEntry;
    use crate::torrent::Verification;
    let dir = tempfile::tempdir()?;
    let primary = dir.path().join("image.iso");
    let db = OwnDb::connect_in_memory().await?;
    let mut sources = Vec::new();
    let mut peers = HashMap::new();
    let mut inputs = Vec::new();
    for (id, bytes, length) in [
        (3, b"abcdefgh", 4usize),
        (2, b"abcdWXYZ", 4),
        (1, b"abcdefgh", 8),
    ] {
        let hashes: Vec<[u8; 20]> = bytes
            .chunks(length)
            .map(|piece| Sha1::digest(piece).into())
            .collect();
        let meta = Metainfo {
            local_hints: Default::default(),
            web_seeds: Default::default(),
            info_hash: [id; 20],
            name: "image.iso".into(),
            piece_length: length as i64,
            tracker_url_tiers: vec![],
            info_dict_bytes: b"de".to_vec(),
            file_metas: vec![FileEntry::new(0, "image.iso".into(), 8, Default::default())],
            verification: Verification::V1(hashes),
        };
        let mut source = DownloadSource::select(&meta, 0)?;
        if id != 1 {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let hash = meta.info_hash;
            source = source.with_direct(Some(Arc::new(PeerHints::from((hash, vec![address])))));
            peers.insert(
                id,
                BoundaryPeer {
                    listener,
                    hash,
                    data: bytes.to_vec(),
                },
            );
        }
        inputs.push(source.registration(0, Some(meta)));
        sources.push(source);
    }
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [0; 20],
        std::num::NonZeroU16::new(6881),
    );
    let id = PreparedDownload {
        inputs,
        sources,
        target_size: 8,
    }
    .start(&mut coordinator, primary.to_str().unwrap())
    .await?;
    // Source 1 has no peers. Its larger piece must be assembled from
    // the correct version even though the other version finishes first.
    let second = &peers[&2];
    let mut wire = second.connect(second.listener.accept().await?.0).await?;
    second.send_pieces(&mut wire, &[0, 1]).await?;
    let alternate = dir
        .path()
        .join(format!("image.iso.{}", hex::encode([2; 20])));
    // Wait for publication before permitting the primary to respond.
    while db.get_download_sources(id).await?[1].output_path.is_none() {
        tokio::task::yield_now().await;
    }
    assert_eq!(std::fs::read(&alternate)?, b"abcdWXYZ");
    assert!(!primary.exists());
    assert_eq!(
        db.get_active_downloads().await?[0].state,
        DownloadState::Downloading
    );
    let first = &peers[&3];
    let mut wire = first.connect(first.listener.accept().await?.0).await?;
    first.send_pieces(&mut wire, &[1]).await?;
    assert!(
        !coordinator
            .active_downloads
            .remove(&id)
            .unwrap()
            .task
            .await?
    );
    assert_eq!(std::fs::read(&primary)?, b"abcdefgh");
    assert_eq!(std::fs::read(&alternate)?, b"abcdWXYZ");
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 2);
    let rows = db.get_download_sources(id).await?;
    for (row, path) in rows.iter().zip([&primary, &alternate, &primary]) {
        assert_eq!(row.output_path.as_deref(), path.to_str());
    }
    let row = db.get_active_downloads().await?.remove(0);
    assert_eq!((row.bytes_downloaded, row.bytes_verified), (12, 24));
    // File progress includes reused data. Per-torrent traffic belongs
    // only to the sessions that supplied those twelve bytes.
    for (topic, expected) in [(2, 8), (3, 4), (1, 0)] {
        loop {
            let source = db.get_torrent_info(&[topic; 20]).await?.unwrap();
            if expected > 0 && source.downloaded == 0 {
                tokio::task::yield_now().await;
                continue;
            }
            assert_eq!((source.downloaded, source.uploaded), (expected, 0));
            assert_eq!(source.last_download_at.is_some(), expected > 0);
            assert_eq!(source.last_seeder_seen_at.is_some(), expected > 0);
            assert_eq!(source.last_upload_at, None);
            break;
        }
    }
    assert_eq!(row.state, DownloadState::Complete);
    let status = coordinator.list_downloads().await?.remove(0);
    assert!(status.is_complete());
    assert_eq!(status.progress_pct(), 100.0);
    assert!(status.published(2));
    Ok(())
}

#[tokio::test]
async fn large_piece_pipelines_out_of_order_blocks_before_publication() -> Result<()> {
    use crate::bep::bep_0003::{metainfo::FileEntry, piece::BLOCK_SIZE};
    use crate::torrent::Verification;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("large.bin");
    let db = OwnDb::connect_in_memory().await?;
    let mut client = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let full = 4usize << 20;
    let hash = [7; 20];
    let peer = BoundaryPeer {
        listener: TcpListener::bind("127.0.0.1:0").await?,
        hash,
        data: (0..full + 37)
            .map(|i| (i / BLOCK_SIZE as usize) as u8)
            .collect(),
    };
    let size = peer.data.len() as i64;
    let meta = Metainfo {
        local_hints: Default::default(),
        web_seeds: Default::default(),
        info_hash: hash,
        name: "large.bin".into(),
        piece_length: full as i64,
        tracker_url_tiers: vec![],
        info_dict_bytes: b"de".to_vec(),
        file_metas: vec![FileEntry::new(
            0,
            "large.bin".into(),
            size,
            Default::default(),
        )],
        verification: Verification::V1(
            peer.data
                .chunks(full)
                .map(|chunk| Sha1::digest(chunk).into())
                .collect(),
        ),
    };
    let hints = PeerHints::from((hash, vec![peer.listener.local_addr()?]));
    let source = DownloadSource::select(&meta, 0)?.with_direct(Some(Arc::new(hints)));
    let id = PreparedDownload {
        inputs: vec![source.registration(0, Some(meta))],
        sources: vec![source],
        target_size: size,
    }
    .start(&mut client, path.to_str().unwrap())
    .await?;
    timeout(Duration::from_secs(10), async {
        let mut wire = peer
            .advertise(
                peer.listener.accept().await?.0,
                PeerMessage::Bitfield {
                    bitfield: vec![0x80],
                },
            )
            .await?;
        let mut offsets = HashSet::new();
        // One simulated RTT per batch. No response until 512 KiB is in flight.
        for _ in 0..8 {
            let mut batch = Vec::new();
            while batch.len() < 32 {
                if let PeerMessage::Request {
                    index,
                    begin,
                    length,
                } = wire.next().await.context("closed during pipeline")??
                {
                    assert_eq!((index, length), (0, BLOCK_SIZE));
                    assert!(offsets.insert(begin));
                    batch.push(begin);
                }
            }
            for begin in batch.into_iter().rev() {
                wire.feed(PeerMessage::Piece {
                    index: 0,
                    begin,
                    data: peer.data[begin as usize..(begin + BLOCK_SIZE) as usize].to_vec(),
                })
                .await?;
            }
            wire.flush().await?;
        }
        while !matches!(
            wire.next().await.context("missing HAVE")??,
            PeerMessage::Have { piece_index: 0 }
        ) {}
        let live = Arc::new(tokio::sync::Mutex::new(client));
        assert_eq!(
            Downloads::piece_counts(&db, Some(&live), &hash).await?,
            (0, 1, 2)
        );
        assert!(!path.exists());
        // A second backing for the same piece must not advance the ratio.
        db.mark_pieces_have(&hash, &[0]).await?;
        assert_eq!(
            Downloads::piece_counts(&db, Some(&live), &hash).await?,
            (1, 0, 2)
        );
        db.reset_pieces_have(&hash).await?;
        wire.send(PeerMessage::Have { piece_index: 1 }).await?;
        loop {
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = wire.next().await.context("missing tail request")??
            {
                assert_eq!((index, begin, length), (1, 0, 37));
                wire.send(PeerMessage::Piece {
                    index,
                    begin,
                    data: peer.data[full..].to_vec(),
                })
                .await?;
                break;
            }
        }
        let task = live.lock().await.active_downloads.remove(&id).unwrap();
        assert!(!task.task.await?);
        assert_eq!(
            Downloads::piece_counts(&db, Some(&live), &hash).await?,
            (2, 0, 2)
        );
        assert_eq!(std::fs::read(path)?, peer.data);
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn trailing_requests(wire: &mut Wire) -> Result<usize> {
    let mut requests = 0;
    while let Some(frame) = wire.next().await {
        if matches!(frame?, PeerMessage::Request { .. }) {
            requests += 1;
        }
    }
    Ok(requests)
}

#[tokio::test]
async fn counts_a_duplicate_queued_on_the_original_socket() -> Result<()> {
    let peer = BoundaryPeer::start(&OwnDb::connect_in_memory().await?, DATA).await?;
    let mut sender = Framed::new(
        TcpStream::connect(peer.listener.local_addr()?).await?,
        PeerCodec::default(),
    );
    let mut receiver = Framed::new(peer.listener.accept().await?.0, PeerCodec::default());
    for _ in 0..2 {
        sender
            .send(PeerMessage::Request {
                index: 0,
                begin: 0,
                length: DATA.len() as u32,
            })
            .await?;
    }
    drop(sender);
    peer.request(&mut receiver).await?;
    assert_eq!(1 + trailing_requests(&mut receiver).await?, 2);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0053_windows() -> Result<()> {
    use crate::bep::bep_0003::metainfo::FileEntry;
    use crate::torrent::Verification;
    let data: Vec<_> = (0u8..32).collect();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("complementary");
    let mut coordinator = Downloads::new(
        OwnDb::connect_in_memory().await?,
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let mut peers = Vec::new();
    let mut sources = Vec::new();
    let mut inputs = Vec::new();
    let mut blocked = Vec::new();
    for id in [2, 3] {
        let hash = [id; 20];
        let meta = Metainfo {
            local_hints: Default::default(),
            web_seeds: Default::default(),
            info_hash: hash,
            name: "set".into(),
            piece_length: 4,
            tracker_url_tiers: vec![],
            info_dict_bytes: b"de".to_vec(),
            file_metas: vec![FileEntry::new(0, "set".into(), 32, Default::default())],
            verification: Verification::V1(
                data.chunks(4)
                    .map(|chunk| Sha1::digest(chunk).into())
                    .collect(),
            ),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let choked = TcpListener::bind("127.0.0.1:0").await?;
        let hints = PeerHints::from((hash, vec![choked.local_addr()?, listener.local_addr()?]));
        blocked.push(choked);
        let source = DownloadSource::select(&meta, 0)?.with_direct(Some(Arc::new(hints)));
        inputs.push(source.registration(0, Some(meta)));
        sources.push(source);
        peers.push(BoundaryPeer {
            listener,
            hash,
            data: data.clone(),
        });
    }
    let id = PreparedDownload {
        inputs,
        sources,
        target_size: 32,
    }
    .start(&mut coordinator, path.to_str().unwrap())
    .await?;
    let mut transfer = coordinator.active_downloads.remove(&id).unwrap();
    let mut trace = vec![json!({"state":{"published":path.exists()}})];
    let mut requested = Vec::new();
    let mut choked = Vec::new();
    let finished = timeout(Duration::from_secs(4), async {
        for (peer, listener) in peers.iter().zip(blocked) {
            let wire = peer
                .report(listener.accept().await?.0, PeerMessage::HaveAll, [8; 20])
                .await?;
            choked.push(wire);
            trace.push(json!({"action":"choke","args":[],"state":{"choked":choked.len()}}));
        }
        let mut wires = Vec::new();
        for (peer, mask) in peers.iter().zip([0x0f, 0xf0]) {
            wires.push(
                peer.advertise(
                    peer.listener.accept().await?.0,
                    PeerMessage::Bitfield {
                        bitfield: vec![mask],
                    },
                )
                .await?,
            );
        }
        let [first, second] = wires.as_mut_slice() else {
            unreachable!()
        };
        loop {
            let (high, wire, frame) = tokio::select! {
                result = &mut transfer.task => { result?; break; },
                Some(frame) = first.next() => (true,&mut *first,frame?),
                Some(frame) = second.next() => (false,&mut *second,frame?),
            };
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = frame
            {
                assert_eq!((begin, length), (0, 4));
                requested.push(index);
                trace.push(
                    json!({"action":"request","args":[high,index],"state":{"requested":requested}}),
                );
                let start = index as usize * 4;
                wire.send(PeerMessage::Piece {
                    index,
                    begin,
                    data: data[start..start + 4].to_vec(),
                })
                .await?;
                // A peer may close as soon as its last available block is sent.
                if requested.iter().filter(|&&i| (i >= 4) == high).count() == 4 {
                    tokio::io::AsyncWriteExt::shutdown(wire.get_mut()).await?;
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await;
    match finished {
        Ok(result) => result?,
        Err(_) => transfer.cancel.cancel(),
    }
    let mut blocked_requests = 0;
    for wire in &mut choked {
        blocked_requests += timeout(Duration::from_secs(2), trailing_requests(wire)).await??;
    }
    trace.push(json!({"action":"publish","args":[],"state":{"blocked_requests":blocked_requests,"published":std::fs::read(path).ok().as_ref()==Some(&data)}}));
    crate::bep::conformance::trace_model("bep_0053_windows", 53, trace);
    Ok(())
}
