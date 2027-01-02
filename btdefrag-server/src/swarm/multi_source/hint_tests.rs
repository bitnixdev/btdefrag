use super::*;
use crate::{bep::conformance, swarm::catalog::SeedCatalog, tracker::TrackerClient};
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::{fs, os::unix::fs::MetadataExt, path::Path};

const WANTED: &[u8] = b"HEADBODYTAIL";

fn torrent(name: &str, data: &[u8], edition: i64) -> Value {
    let pieces: Vec<_> = data
        .chunks(4)
        .flat_map(|chunk| Sha1::digest(chunk).to_vec())
        .collect();
    Dict(
        [
            (b"edition".to_vec(), Int(edition)),
            (b"name".to_vec(), Bytes(name.as_bytes().to_vec())),
            (b"length".to_vec(), Int(data.len() as i64)),
            (b"piece length".to_vec(), Int(4)),
            (b"pieces".to_vec(), Bytes(pieces)),
        ]
        .into(),
    )
}

fn hint(into: &mut Value, key: &[u8], item: &[u8]) {
    let Dict(fields) = into else { unreachable!() };
    fields.insert(
        key.into(),
        List(vec![Bytes(item.to_vec()), Int(123), Bytes(item.to_vec())]),
    );
}

fn encode(info: Value) -> Value {
    Dict([(b"info".to_vec(), info)].into())
}

fn topic(info: &Value) -> Result<Vec<u8>> {
    Ok(Sha1::digest(serde_bencode::to_bytes(info)?).to_vec())
}

async fn seed(db: &OwnDb, root: &Path, metainfo: Value) -> Result<()> {
    let path = root.join("prior.torrent");
    fs::write(&path, serde_bencode::to_bytes(&metainfo)?)?;
    let mut host = SeedCatalog::new(
        db.clone(),
        Default::default(),
        [17; 20],
        std::num::NonZeroU16::new(6881),
        Arc::new(TrackerClient::new()),
    );
    let (tx, _rx) = tokio::sync::mpsc::channel(24);
    let result = host
        .add_torrent(path.to_str().unwrap(), Some(root.to_str().unwrap()), tx)
        .await?;
    assert_eq!(result.pieces_have, result.pieces_total);
    Ok(())
}

async fn selected(db: &OwnDb, path: &Path, raw: &[u8], index: i32) -> Result<MultiSourceDownload> {
    let meta = Metainfo::parse(raw)?;
    let source = DownloadSource::select(&meta, index)?;
    let input = source.registration(index, Some(meta));
    let id = db
        .create_download(path.to_str().unwrap(), source.size, &[input])
        .await?;
    let mut pool = SwarmPool::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [18; 20],
        std::num::NonZeroU16::new(6881),
    );
    Ok(MultiSourceDownload::joined(
        id,
        path.to_owned(),
        source.size,
        db.clone(),
        CancellationToken::new(),
        vec![source],
        &mut pool,
    ))
}

fn linked(first: &Path, second: &Path) -> bool {
    let (Ok(a), Ok(b)) = (first.symlink_metadata(), second.symlink_metadata()) else {
        return false;
    };
    a.is_file() && b.is_file() && (a.dev(), a.ino()) == (b.dev(), b.ino())
}

async fn recover(relation: u8, case: u8) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let name = if case == 0 { "renamed.ts" } else { "film.ts" };
    let old_path = root.join(name);
    let target = root.join("received.ts");
    let old_data: &[u8] = match case {
        1 => b"HEAD++ODYTAIL",
        2 => b"BODYTAIL",
        3 => b"xHEADBODYTAIL",
        6 => b"different!!!",
        7 => b"HEADBODY",
        _ => WANTED,
    };
    fs::write(&old_path, old_data)?;
    let mut old = torrent(name, old_data, 1);
    let mut new = torrent("film.ts", WANTED, 2);
    match relation {
        1 => hint(&mut new, b"similar", &topic(&old)?),
        2 => hint(&mut old, b"similar", &topic(&new)?),
        3 => hint(&mut old, b"collections", b"tv\0\xff"),
        4 => hint(&mut new, b"similar", &topic(&old)?[..19]),
        5 => hint(&mut new, b"similar", &[42; 20]),
        _ => {}
    }
    let mut envelope = encode(new);
    if relation == 3 {
        hint(&mut envelope, b"collections", b"tv\0\xff");
    }
    if relation == 5 {
        hint(&mut envelope, b"similar", &topic(&old)?);
    }
    seed(&db, &root, encode(old)).await?;
    if case == 4 {
        fs::write(&old_path, b"HEADxxxxTAIL")?;
    }
    if case == 5 {
        fs::rename(&old_path, root.join("other"))?;
        std::os::unix::fs::symlink(root.join("other"), &old_path)?;
    }
    let mut transfer = selected(&db, &target, &serde_bencode::to_bytes(&envelope)?, 0).await?;
    let related = !db
        .hinted_torrents(&transfer.sources[0].info_hash)
        .await?
        .is_empty();
    let mut outputs = transfer.open_outputs().await?;
    let mut recovered = Vec::new();
    for i in 0..3 {
        let range = i * 4..i * 4 + 4;
        if outputs.files[0].covers(range.clone()) {
            let bytes = outputs.files[0].read(range.clone()).await?;
            assert_eq!(bytes, &WANTED[range.start as usize..range.end as usize]);
            recovered.push(i);
        }
    }
    transfer.publish_ready(&mut outputs).await?;
    let published = target.exists();
    if published {
        assert_eq!(fs::read(&target)?, WANTED);
    }
    Ok(
        json!({"related":related,"recovered":recovered,"network":transfer.bytes_downloaded,"published":published,"linked":linked(&old_path,&target)}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038() -> Result<()> {
    let mut trace = vec![json!({"state":{"published":false}})];
    for relation in [1, 2, 3, 4, 5, 0] {
        for donor in 0..=7 {
            let state = recover(relation, donor).await?;
            trace.push(json!({"action":"open","args":[relation,donor],"state":state}));
        }
    }
    conformance::trace_model("bep_0038", 38, trace);
    Ok(())
}

fn pair(name: &[u8]) -> Value {
    let file = |name: &[u8], size| {
        Dict(
            [
                (b"length".to_vec(), Int(size)),
                (b"path".to_vec(), List(vec![Bytes(name.to_vec())])),
            ]
            .into(),
        )
    };
    Dict(
        [
            (
                b"files".to_vec(),
                List(vec![file(b"left", 1), file(b"right", 3)]),
            ),
            (b"name".to_vec(), Bytes(name.to_vec())),
            (b"piece length".to_vec(), Int(4)),
            (b"pieces".to_vec(), Bytes(Sha1::digest(b"QWET").to_vec())),
        ]
        .into(),
    )
}

async fn boundary(left: bool, right: bool, a: u8, b: u8, index: i32) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let target = root.join("received");
    fs::write(root.join("left"), b"Q")?;
    fs::write(root.join("right"), b"WET")?;
    let old = pair(b"old");
    let mut envelope = encode(pair(b"new"));
    hint(&mut envelope, b"similar", &topic(&old)?);
    seed(&db, &root, encode(old)).await?;
    let store = crate::storage::file_store::FileStore::new(db.clone());
    for (name, current, alternate) in [("left", left, a), ("right", right, b)] {
        let path = root.join(name);
        let backup = root.join(format!("{name}.copy"));
        let bad = if name == "left" {
            b"X".as_slice()
        } else {
            b"DRY".as_slice()
        };
        if alternate != 0 {
            fs::copy(&path, &backup)?;
            store.register_file(&backup).await?;
            if alternate == 2 {
                fs::write(&backup, bad)?;
            }
        }
        if !current {
            fs::write(&path, bad)?;
        }
    }
    let mut transfer = selected(&db, &target, &serde_bencode::to_bytes(&envelope)?, index).await?;
    let mut outputs = transfer.open_outputs().await?;
    let verified = outputs.files[0].covers(0..transfer.target_size as u64);
    transfer.publish_ready(&mut outputs).await?;
    let (name, expected) = if index == 0 {
        ("left", b"Q".as_slice())
    } else {
        ("right", b"WET".as_slice())
    };
    if target.exists() {
        assert_eq!(fs::read(&target)?, expected);
    }
    let from_backup = linked(&root.join(format!("{name}.copy")), &target);
    let linked = from_backup || linked(&root.join(name), &target);
    Ok(
        json!({"published":target.exists(),"verified":verified,"linked":linked,"from_backup":from_backup}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_boundary() -> Result<()> {
    let mut trace = vec![json!({"state":{"published":false}})];
    for left in [true, false] {
        for right in [false, true] {
            for a in 0..=2 {
                for b in [1, 0, 2] {
                    for index in 0..=1 {
                        let state = boundary(left, right, a, b, index).await?;
                        trace.push(
                            json!({"action":"open","args":[left,right,a,b,index==0],"state":state}),
                        );
                    }
                }
            }
        }
    }
    conformance::trace_model("bep_0038_boundary", 38, trace);
    Ok(())
}

fn tree(name: &[u8], hybrid: bool, v1: bool, v2: bool) -> Value {
    let root = sha2::Sha256::digest(if v2 { WANTED } else { b"old" }).to_vec();
    let leaf = Dict(
        [
            (b"length".to_vec(), Int(WANTED.len() as i64)),
            (b"pieces root".to_vec(), Bytes(root)),
        ]
        .into(),
    );
    let mut info = HashMap::from([
        (
            b"file tree".to_vec(),
            Dict([(name.to_vec(), Dict([(vec![], leaf)].into()))].into()),
        ),
        (b"meta version".to_vec(), Int(2)),
        (b"name".to_vec(), Bytes(name.to_vec())),
        (b"piece length".to_vec(), Int(16_384)),
    ]);
    if hybrid {
        info.insert(b"length".to_vec(), Int(WANTED.len() as i64));
        info.insert(
            b"pieces".to_vec(),
            Bytes(Sha1::digest(if v1 { WANTED } else { b"old" }).to_vec()),
        );
    }
    Dict(info)
}

fn with_layers(info: Value) -> Value {
    Dict(
        [
            (b"info".to_vec(), info),
            (b"piece layers".to_vec(), Dict(HashMap::new())),
        ]
        .into(),
    )
}

async fn merkle(hybrid: bool, v1: bool, v2: bool, reference: usize) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let target = root.join("received");
    let old_path = root.join("old.ts");
    fs::write(&old_path, WANTED)?;
    let old = tree(b"old.ts", false, true, true);
    let hash = sha2::Sha256::digest(serde_bencode::to_bytes(&old)?);
    let mut envelope = with_layers(tree(b"new.ts", hybrid, v1, v2));
    hint(&mut envelope, b"similar", &hash[..reference]);
    seed(&db, &root, with_layers(old)).await?;
    let mut transfer = selected(&db, &target, &serde_bencode::to_bytes(&envelope)?, 0).await?;
    let conflict = match transfer.open_outputs().await {
        Ok(mut outputs) => {
            transfer.publish_ready(&mut outputs).await?;
            false
        }
        Err(err) if err.to_string().contains("inconsistent hybrid piece") => true,
        Err(err) => return Err(err),
    };
    if target.exists() {
        assert_eq!(fs::read(&target)?, WANTED);
        assert!(linked(&old_path, &target));
    }
    Ok(json!({"published":target.exists(),"conflict":conflict}))
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_tree() -> Result<()> {
    let mut trace = vec![json!({"state":{"published":false}})];
    for hybrid in [true, false] {
        for v1 in [true, false] {
            for v2 in [true, false] {
                for reference in [20, 32] {
                    let state = merkle(hybrid, v1, v2, reference).await?;
                    trace.push(json!({"action":"open","args":[hybrid,v1,v2],"state":state}));
                }
            }
        }
    }
    conformance::trace_model("bep_0038_tree", 38, trace);
    Ok(())
}

struct LiveDownload {
    _dir: tempfile::TempDir,
    db: OwnDb,
    target: PathBuf,
    hash: [u8; 20],
    id: i64,
    coordinator: crate::swarm::downloads::Downloads,
    wire:
        tokio_util::codec::Framed<tokio::net::TcpStream, crate::bep::bep_0003::messages::PeerCodec>,
}

async fn connected(related: bool) -> Result<LiveDownload> {
    use crate::bep::bep_0003::{
        handshake::Handshake,
        messages::{PeerCodec, PeerMessage},
    };
    use crate::swarm::downloads::{Downloads, SourceMembership};
    use futures::SinkExt;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };
    use tokio_util::codec::Framed;
    let tracker = TcpListener::bind("127.0.0.1:0").await?;
    let peer = TcpListener::bind("127.0.0.1:0").await?;
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let target = root.join("received");
    let path = root.join("new.torrent");
    let original = b"HEADxxxxTAIL";
    fs::write(root.join("film.ts"), original)?;
    let old = torrent("film.ts", original, 1);
    let new = torrent("film.ts", WANTED, 2);
    let hash: [u8; 20] = topic(&new)?.try_into().unwrap();
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut envelope = Dict(
        [
            (b"info".to_vec(), new),
            (b"announce".to_vec(), Bytes(url.into_bytes())),
        ]
        .into(),
    );
    if related {
        hint(&mut envelope, b"similar", &topic(&old)?);
    }
    seed(&db, &root, encode(old)).await?;
    fs::write(&path, serde_bencode::to_bytes(&envelope)?)?;
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [22; 20],
        std::num::NonZeroU16::new(6881),
    );
    let membership = SourceMembership::try_from(btdefrag_proto::btdefrag::DownloadSourceMsg {
        info_hash: hex::encode(hash),
        file_index: 0,
        torrent_path: path.to_str().unwrap().to_owned(),
    })?;
    let prepared = coordinator
        .sources()
        .prepare(WANTED.len() as i64, vec![membership])
        .await?;
    let id = prepared
        .start(&mut coordinator, target.to_str().unwrap())
        .await?;

    let (mut connection, _) = tracker.accept().await?;
    let mut lines = BufReader::new(&mut connection).lines();
    assert!(
        lines
            .next_line()
            .await?
            .unwrap()
            .starts_with("GET /announce?")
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
    let body = serde_bencode::to_bytes(&Dict(
        [
            (b"interval".to_vec(), Int(120)),
            (b"peers".to_vec(), Bytes(compact)),
        ]
        .into(),
    ))?;
    connection
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    connection.write_all(&body).await?;
    drop(connection);
    let (mut stream, _) = peer.accept().await?;
    let offer = Handshake::read(&mut stream).await?;
    let response = Handshake::new(hash, [74; 20]);
    response.accept(&offer, None)?;
    response.write(&mut stream).await?;
    let mut wire = Framed::new(stream, PeerCodec::default());
    wire.send(PeerMessage::HaveAll).await?;
    wire.send(PeerMessage::Unchoke).await?;
    Ok(LiveDownload {
        _dir: dir,
        db,
        target,
        hash,
        id,
        coordinator,
        wire,
    })
}

async fn receive(related: bool) -> Result<serde_json::Value> {
    use crate::bep::bep_0003::messages::PeerMessage;
    use futures::{SinkExt, StreamExt};
    let LiveDownload {
        _dir,
        db,
        target,
        hash,
        id,
        coordinator,
        mut wire,
    } = connected(related).await?;
    let root = target.parent().unwrap();
    let original = b"HEADxxxxTAIL";
    let mut requests = Vec::new();
    let mut tick = interval(Duration::from_millis(10));
    let mut eof = false;
    loop {
        tokio::select! {
            _=tick.tick()=>{
                let status=coordinator.list_downloads().await?.into_iter().find(|s|s.belongs_to(id)).context("missing transfer")?;
                if status.is_complete() {
                    assert_eq!(fs::read(&target)?,WANTED);
                    assert!(status.verified(WANTED.len() as i64));
                    assert_eq!(fs::read(root.join("film.ts"))?,original);
                    assert_eq!(db.get_have_piece_indices(&hash).await?,[0,1,2]);
                    requests.sort_unstable();
                    let bytes = btdefrag_proto::btdefrag::DownloadInfo::from(status).bytes_downloaded;
                    return Ok(json!({"requests":requests,"published":target.exists(),"bytes":bytes}))
                }
            }
            message=wire.next(),if !eof=>{
                let Some(message)=message else{eof=true;continue};
                if let PeerMessage::Request{index,begin,length}=message?{
                    assert!(!target.exists());
                    assert_eq!((begin,length),(0,4));
                    assert!(!requests.contains(&index));
                    requests.push(index);
                    let start=index as usize*4;
                    let data=WANTED[start..start+4].to_vec();
                    wire.send(PeerMessage::Piece{index,begin,data}).await?;
                }
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_transfer() -> Result<()> {
    let mut trace = vec![json!({"state":{"published":false}})];
    for related in [true, false] {
        let state = tokio::time::timeout(Duration::from_secs(8), receive(related)).await??;
        trace.push(json!({"action":"receive","args":[related],"state":state}));
    }
    conformance::trace_model("bep_0038_transfer", 38, trace);
    Ok(())
}

async fn reciprocal() -> Result<Vec<serde_json::Value>> {
    use crate::bep::bep_0003::messages::PeerMessage::*;
    use futures::{SinkExt, StreamExt};
    let LiveDownload {
        _dir,
        db,
        target,
        hash,
        id,
        coordinator,
        mut wire,
    } = connected(false).await?;
    assert_eq!(wire.next().await.unwrap()?, HaveNone);
    let mut trace = vec![json!({"state":{"offered":false,"sent":false}})];
    // Supply exactly one piece. Leave all other requests outstanding.
    let mut supplied = None;
    let index = loop {
        match wire.next().await.context("peer closed before HAVE")?? {
            Request {
                index,
                begin: 0,
                length: 4,
            } if supplied.is_none() => {
                supplied = Some(index);
                let start = index as usize * 4;
                wire.send(Piece {
                    index,
                    begin: 0,
                    data: WANTED[start..start + 4].to_vec(),
                })
                .await?;
            }
            Have { piece_index } => {
                assert_eq!(supplied, Some(piece_index));
                break piece_index;
            }
            _ => {}
        }
    };
    use crate::swarm::downloads::Downloads;
    let live = Arc::new(tokio::sync::Mutex::new(coordinator));
    assert_eq!(
        Downloads::piece_counts(&db, Some(&live), &hash).await?,
        (0, 1, 3)
    );
    assert_eq!(db.count_have_pieces(&hash).await?, (0, 3));
    trace.push(json!({"action":"verify","state":{"offered":true}}));
    wire.send(Interested).await?;
    loop {
        match wire.next().await.context("peer closed before unchoke")?? {
            Unchoke => break,
            Have { .. } => panic!("advertised an incomplete piece"),
            _ => {}
        }
    }
    assert!(!target.exists());
    let request = Request {
        index,
        begin: 1,
        length: 2,
    };
    let start = index as usize * 4 + 1;
    wire.send(request.clone()).await?;
    assert_eq!(
        wire.next().await.unwrap()?,
        Piece {
            index,
            begin: 1,
            data: WANTED[start..start + 2].to_vec()
        }
    );
    trace.push(json!({"action":"request","args":[true],"state":{"sent":true}}));
    // Same-length external overwrite after warming the block witness.
    let part = OutputFile::staging_path(&target, id, &hash).unwrap();
    fs::write(part, b"xxxxxxxxxxxx")?;
    wire.send(request).await?;
    assert_eq!(
        wire.next().await.unwrap()?,
        RejectRequest {
            index,
            begin: 1,
            length: 2
        }
    );
    trace.push(json!({"action":"request","args":[false],"state":{"sent":false}}));
    assert_eq!(
        Downloads::piece_counts(&db, Some(&live), &hash).await?,
        (0, 0, 3)
    );
    assert!(live.lock().await.cancel_download(id).await?);
    assert!(wire.next().await.is_none());
    // Withdrawal can close the wire before the swarm finishes its final
    // SQLite flush. The enclosing timeout bounds both operations.
    loop {
        let row = db.get_torrent_info(&hash).await?.unwrap();
        if row.uploaded != 0 {
            assert_eq!((row.downloaded, row.uploaded), (4, 2));
            assert!(row.last_seeder_seen_at.is_some());
            assert!(row.last_seeder_seen_at <= row.last_download_at);
            assert!(row.last_download_at <= row.last_upload_at);
            break;
        }
        tokio::task::yield_now().await;
    }
    trace.push(json!({"action":"revoke","state":{"offered":false}}));
    Ok(trace)
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_staged() -> Result<()> {
    let trace = tokio::time::timeout(Duration::from_secs(25), reciprocal()).await??;
    conformance::trace_model("bep_0003_staged", 3, trace);
    Ok(())
}

async fn catalog(change: u8, alternate: bool) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let target = root.join("received");
    let path = root.join("catalog.sqlite");
    let old_path = root.join("film.ts");
    let copy = root.join("alternate.ts");
    fs::write(&old_path, WANTED)?;
    let old = torrent("film.ts", WANTED, 1);
    let old_hash: [u8; 20] = topic(&old)?.try_into().unwrap();
    let new = torrent("film.ts", WANTED, 2);
    let mut envelope = encode(old);
    hint(&mut envelope, b"similar", &topic(&new)?);
    {
        let db = OwnDb::connect(&path).await?;
        seed(&db, &root, envelope).await?;
        if alternate {
            fs::write(&copy, WANTED)?;
            crate::storage::file_store::FileStore::new(db.clone())
                .register_file(&copy)
                .await?;
        }
    }
    let db = OwnDb::connect(&path).await?;
    match change {
        1 | 4 => {
            fs::write(&old_path, b"HEADxxxxTAIL")?;
            if alternate && change == 4 {
                fs::write(&copy, b"xxxxBODYxxxx")?;
            }
        }
        2 => {
            fs::rename(&old_path, root.join("other"))?;
            std::os::unix::fs::symlink(root.join("other"), &old_path)?;
        }
        3 => {
            db.detach_and_prepare(
                Some(&old_hash),
                &[old_path.to_str().unwrap().to_owned()],
                |_, _, _, _| Ok(()),
            )
            .await?;
        }
        _ => {}
    }
    let mut transfer = selected(&db, &target, &serde_bencode::to_bytes(&encode(new))?, 0).await?;
    let hash = transfer.sources[0].info_hash;
    let related = !db.hinted_torrents(&hash).await?.is_empty();
    let mut outputs = transfer.open_outputs().await?;
    transfer.publish_ready(&mut outputs).await?;
    let source = if linked(&target, &old_path) {
        1
    } else if linked(&target, &copy) {
        2
    } else {
        0
    };
    if target.exists() {
        assert_eq!(fs::read(&target)?, WANTED);
    }
    Ok(
        json!({"related":related,"linked":source,"verified":outputs.files[0].bytes_verified,
        "available":db.get_have_piece_indices(&hash).await?.len()}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_catalog() -> Result<()> {
    let mut trace = vec![json!({"state":{"verified":0}})];
    for change in 0..=4 {
        for alternate in [false, true] {
            let state = catalog(change, alternate).await?;
            trace.push(json!({"action":"open","args":[change,alternate],"state":state}));
        }
    }
    conformance::trace_model("bep_0038_catalog", 38, trace);
    Ok(())
}

async fn publish(edited: bool, occupied: bool) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let target = root.join("received");
    let original = root.join("film.ts");
    fs::write(&original, WANTED)?;
    let old = torrent("film.ts", WANTED, 1);
    let mut envelope = encode(torrent("film.ts", WANTED, 2));
    hint(&mut envelope, b"similar", &topic(&old)?);
    seed(&db, &root, encode(old)).await?;
    let mut transfer = selected(&db, &target, &serde_bencode::to_bytes(&envelope)?, 0).await?;
    let mut outputs = transfer.open_outputs().await?;
    assert_eq!(outputs.files[0].bytes_verified, 12);
    if edited {
        fs::write(&original, b"HEADxxxxTAIL")?;
    }
    if occupied {
        fs::write(&target, b"existing file")?;
    }
    let refused = transfer.publish_ready(&mut outputs).await.is_err();
    let available = db
        .get_have_piece_indices(&transfer.sources[0].info_hash)
        .await?
        .len();
    let preserved = if occupied {
        fs::read(&target)? == b"existing file"
    } else if edited {
        !target.exists()
    } else {
        fs::read(&target)? == WANTED
    };
    Ok(
        json!({"refused":refused,"linked":linked(&original,&target),"available":available,"preserved":preserved}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_publish() -> Result<()> {
    let mut trace = vec![json!({"state":{"available":0}})];
    for edited in [false, true] {
        for occupied in [false, true] {
            let state = publish(edited, occupied).await?;
            trace.push(json!({"action":"publish","args":[edited,occupied],"state":state}));
        }
    }
    conformance::trace_model("bep_0038_publish", 38, trace);
    Ok(())
}
