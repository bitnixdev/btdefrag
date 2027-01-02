use crate::{
    bep::{bep_0052::metainfo::TorrentVersion, conformance},
    db::own::{DownloadInput, OwnDb, TorrentActivity},
    swarm::catalog::SeedCatalog,
    torrent::Metainfo,
    tracker::TrackerClient,
};
use anyhow::Result;
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use serde_json::json;
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::{collections::HashMap, sync::Arc};

mod matching;
mod ranges;
mod recovery;

fn torrent(format: u8, web: bool) -> Result<Vec<u8>> {
    let mut info = HashMap::from([
        (b"name".to_vec(), Bytes(b"asset".to_vec())),
        (b"piece length".to_vec(), Int(16384)),
    ]);
    if format != 2 {
        info.insert(b"length".to_vec(), Int(1));
        let kind = if format == 1 {
            b"root hash".as_slice()
        } else {
            b"pieces"
        };
        info.insert(kind.to_vec(), Bytes(Sha1::digest(b"x").to_vec()));
    }
    if format >= 2 {
        let file = Dict(
            [
                (b"length".to_vec(), Int(1)),
                (
                    b"pieces root".to_vec(),
                    Bytes(Sha256::digest(b"x").to_vec()),
                ),
            ]
            .into(),
        );
        info.insert(
            b"file tree".to_vec(),
            Dict([(b"asset".to_vec(), Dict([(vec![], file)].into()))].into()),
        );
        info.insert(b"meta version".to_vec(), Int(2));
    }
    let mut outer = HashMap::from([
        (b"info".to_vec(), Dict(info)),
        (b"collections".to_vec(), List(vec![Bytes(vec![0xff, 1])])),
        (b"piece layers".to_vec(), Dict(HashMap::new())),
    ]);
    if web {
        outer.insert(
            b"url-list".to_vec(),
            Bytes(b"http://127.0.0.1:1/item".to_vec()),
        );
    }
    Ok(serde_bencode::to_bytes(&Dict(outer))?)
}

async fn seed(db: &OwnDb, bytes: &[u8]) -> Result<()> {
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(file.path(), bytes)?;
    let mut coordinator = SeedCatalog::new(
        db.clone(),
        Default::default(),
        [7; 20],
        std::num::NonZeroU16::new(6881),
        Arc::new(TrackerClient::new()),
    );
    let (tx, _rx) = tokio::sync::mpsc::channel(32);
    coordinator
        .add_torrent(file.path().to_str().unwrap(), None, tx)
        .await?;
    Ok(())
}

async fn download(db: &OwnDb, meta: Metainfo, wrong: bool) -> Result<()> {
    let mut info_hash = meta.info_hash;
    if wrong {
        info_hash[0] ^= 1;
    }
    let source = DownloadInput {
        info_hash,
        file_index: 0,
        file_offset: 0,
        torrent: Some(meta),
        direct: None,
    };
    db.create_download("selected", 1, &[source]).await?;
    Ok(())
}

#[tokio::test]
async fn switching_between_seed_and_download_keeps_torrent_activity() -> Result<()> {
    for format in 0..4 {
        let db = OwnDb::connect_in_memory().await?;
        let meta = Metainfo::parse(&torrent(format, false)?)?;
        let hash = meta.info_hash;
        db.register_torrent(&meta, &[7; 20], None).await?;
        let mut session = TorrentActivity {
            last_seeder_seen_at: Some("2027-01-01T12:00:00Z".parse()?),
            ..Default::default()
        };
        session
            .downloaded
            .record(19, "2027-01-01T12:00:01Z".parse()?);
        session.uploaded.record(7, "2027-01-01T12:00:02Z".parse()?);
        session
            .save(&db, &hash, &mut TorrentActivity::default())
            .await?;
        download(&db, meta, false).await?;
        let updated = Metainfo::parse(&torrent(format, true)?)?;
        db.register_torrent(&updated, &[8; 20], None).await?;
        let row = db.get_torrent_info(&hash).await?.unwrap();
        assert_eq!((row.downloaded, row.uploaded), (19, 7));
        assert_eq!(
            row.last_seeder_seen_at.as_deref(),
            Some("2027-01-01T12:00:00.000Z")
        );
        assert_eq!(
            row.last_download_at.as_deref(),
            Some("2027-01-01T12:00:01.000Z")
        );
        assert_eq!(
            row.last_upload_at.as_deref(),
            Some("2027-01-01T12:00:02.000Z")
        );
    }
    Ok(())
}

async fn observation(format: u8, op: u8) -> Result<serde_json::Value> {
    let db = OwnDb::connect_in_memory().await?;
    let bytes = torrent(format, op != 4)?;
    let meta = Metainfo::parse(&bytes)?;
    let info = meta.info_dict_bytes.clone();
    let full = Sha256::digest(&info);
    let topic = if format == 2 {
        full[..20].to_vec()
    } else {
        Sha1::digest(&info).to_vec()
    };
    let version = [
        TorrentVersion::V1Only,
        TorrentVersion::Merkle,
        TorrentVersion::V2Only,
        TorrentVersion::Hybrid,
    ][format as usize];
    let result = match op {
        0 => download(&db, meta, false).await,
        1 => seed(&db, &bytes).await,
        2 => {
            download(&db, meta, false).await?;
            seed(&db, &bytes).await
        }
        3 => {
            seed(&db, &bytes).await?;
            download(&db, meta, false).await
        }
        4 => download(&db, meta, true).await,
        _ => {
            sqlx::query("CREATE TRIGGER deny_hint BEFORE INSERT ON torrent_hints BEGIN SELECT RAISE(ABORT,'hint rejected'); END").execute(&db.pool).await?;
            seed(&db, &bytes).await
        }
    };
    let found = db.get_torrent_info(&topic).await?;
    let exact = found.as_ref().is_some_and(|row| {
        row.meta_version == version
            && row.info_dict.as_deref() == Some(&info)
            && row.name == "asset"
            && row.piece_length == 16_384
            && row.total_size == 1
    });
    let v2 = found.is_some_and(|row| row.info_hash_v2.as_deref() == Some(full.as_slice()));
    let (stored, hints, web, listener, left, downloads) =
        sqlx::query_as::<_, (bool, bool, bool, bool, i64, i64)>(
            "SELECT EXISTS(SELECT 1 FROM torrents),
                EXISTS(SELECT 1 FROM torrent_hints WHERE kind=1 AND value=x'ff01'),
                EXISTS(SELECT 1 FROM torrent_web_seeds),
                EXISTS(SELECT 1 FROM torrents WHERE our_peer_id=? AND listen_port=6881),
                COALESCE((SELECT left_bytes FROM torrents),0),
                (SELECT count(*) FROM downloads)",
        )
        .bind([7u8; 20].as_slice())
        .fetch_one(&db.pool)
        .await?;
    Ok(
        json!({"accepted":result.is_ok(),"stored":stored,"exact":exact,"v2":v2,"hints":hints,"web":web,"listener":listener,"left":left,"downloads":downloads}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_registration() -> Result<()> {
    let mut trace = vec![json!({"state":{"stored":false}})];
    for format in 0..4 {
        for op in 0..6 {
            let state = observation(format, op).await?;
            trace.push(json!({"action":"remember","args":[format,op],"state":state}));
        }
    }
    conformance::trace_model("bep_0038_registration", 38, trace);
    Ok(())
}

#[tokio::test]
async fn failed_manifest_layout_never_exposes_a_partial_torrent() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let meta = Metainfo::parse(&torrent(0, false)?)?;
    sqlx::query("CREATE TRIGGER deny_piece BEFORE INSERT ON torrent_pieces BEGIN SELECT RAISE(ABORT,'piece rejected'); END").execute(&db.pool).await?;
    assert!(
        db.register_manifest(&meta, &[3; 20], None, None)
            .await
            .is_err()
    );
    assert!(db.get_torrent_info(&meta.info_hash).await?.is_none());
    assert!(
        db.get_torrent_inactive_files(&meta.info_hash)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_reregistration_preserves_the_previous_listener_and_mirrors() -> Result<()> {
    for format in 0..4 {
        let db = OwnDb::connect_in_memory().await?;
        let first = Metainfo::parse(&torrent(format, true)?)?;
        let update = Metainfo::parse(&torrent(format, false)?)?;
        assert_eq!(first.identity(), update.identity());
        db.register_torrent(&first, &[1; 20], std::num::NonZeroU16::new(6881))
            .await?;
        sqlx::query("CREATE TRIGGER deny_hint BEFORE INSERT ON torrent_hints BEGIN SELECT RAISE(ABORT,'hint rejected'); END").execute(&db.pool).await?;
        assert!(
            db.register_torrent(&update, &[2; 20], std::num::NonZeroU16::new(6882))
                .await
                .is_err()
        );
        let listener = sqlx::query_as::<_, (Vec<u8>, i32)>(
            "SELECT our_peer_id, listen_port FROM torrents WHERE info_hash=?",
        )
        .bind(first.info_hash.as_slice())
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(listener, (vec![1; 20], 6881));
        assert!(!db.web_seeds(&first.info_hash).await?.is_empty());
    }
    Ok(())
}

// Fixtures exercising upgrades, missing info dictionaries and intentionally
// inconsistent rows cannot come from parsed torrent bytes.
impl OwnDb {
    pub(crate) async fn upsert_torrent(
        &self,
        info_hash: &[u8],
        name: &str,
        piece_length: i64,
        total_size: i64,
        tracker_url_tiers: &[Vec<String>],
        our_peer_id: &[u8],
        listen_port: i32,
        info_dict: Option<&[u8]>,
        info_hash_v2: Option<&[u8]>,
        meta_version: TorrentVersion,
    ) -> Result<()> {
        sqlx::query(super::SEED)
            .bind(info_hash)
            .bind(name)
            .bind(piece_length)
            .bind(total_size)
            .bind(sqlx::types::Json(tracker_url_tiers))
            .bind(info_dict)
            .bind(info_hash_v2)
            .bind(meta_version.to_db_int())
            .bind(our_peer_id)
            .bind(listen_port)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
