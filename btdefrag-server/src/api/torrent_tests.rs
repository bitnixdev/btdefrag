use super::*;
use crate::{bep::bep_0052::metainfo::TorrentVersion, db::own::TorrentActivity};
use prost::Message;

#[tokio::test]
async fn listing_without_a_live_swarm_preserves_large_totals_and_optional_dates()
-> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = [5_u8; 20];
    db.upsert_torrent(
        &hash,
        "backup",
        65536,
        8_589_934_592,
        &[],
        &[7; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let rpc = BtDefragRpc {
        state: Arc::new(tokio::sync::RwLock::new(ServerState {
            scans: (Default::default(), tokio::sync::broadcast::channel(1).0),
            dht: None,
            tracker_client: Arc::new(crate::tracker::TrackerClient::new()),
            bitmagnet: None,
            own_db: Some(db.clone()),
            file_store: None,
            command_tx: None,
            downloads: None,
        })),
    };
    let mut session = TorrentActivity::default();
    let mut saved = TorrentActivity::default();
    session
        .downloaded
        .record(4_294_967_297, "2027-01-01T01:02:03Z".parse()?);
    for connected in [false, true] {
        if connected {
            session.last_seeder_seen_at = Some("2027-01-01T01:02:04Z".parse()?);
            session.uploaded.record(13, "2027-01-01T01:02:05Z".parse()?);
        }
        session.save(&db, &hash, &mut saved).await?;
        let response = rpc
            .list_torrents(Request::new(ListTorrentsRequest {}))
            .await?
            .into_inner();
        let wire = response.encode_to_vec();
        let row = ListTorrentsResponse::decode(wire.as_slice())?
            .torrents
            .remove(0);
        assert_eq!(row.downloaded, 4_294_967_297);
        assert_eq!(
            row.last_download_at.as_deref(),
            Some("2027-01-01T01:02:03.000Z")
        );
        assert_eq!(
            row.last_seeder_seen_at.as_deref(),
            connected.then_some("2027-01-01T01:02:04.000Z")
        );
        assert_eq!(
            row.last_upload_at.as_deref(),
            connected.then_some("2027-01-01T01:02:05.000Z")
        );
        assert_eq!(row.uploaded, if connected { 13 } else { 0 });
    }
    Ok(())
}
