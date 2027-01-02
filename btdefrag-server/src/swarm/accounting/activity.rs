use super::*;
use crate::bep::{
    bep_0011::Direction, bep_0052::metainfo::TorrentVersion, conformance::trace_model,
};
use anyhow::Result;
use futures::FutureExt;
use serde_json::json;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_activity() -> Result<()> {
    const START: i64 = 1_798_761_600;
    let ordinal = |date: Option<String>| -> Result<i64> {
        Ok(match date {
            Some(s) => DateTime::parse_from_rfc3339(&s)?.timestamp() - START,
            None => 0,
        })
    };
    let state = |row: crate::db::own::TorrentRow| -> Result<serde_json::Value> {
        Ok(json!({
            "seen":ordinal(row.last_seeder_seen_at)?,
            "down":ordinal(row.last_download_at)?, "up":ordinal(row.last_upload_at)?,
            "received":row.downloaded, "sent":row.uploaded,
        }))
    };
    let db = OwnDb::connect_in_memory().await?;
    let peer_id = [41; 20];
    for (i, steps) in [
        ["First", "Last", "Withdraw", "First", "Reconnect"],
        ["First", "Reconnect", "Last", "Local", "Complete"],
        ["Complete", "Download", "Upload", "Upload", "Download"],
        ["Complete", "Last", "Withdraw", "Upload", "Complete"],
    ]
    .into_iter()
    .enumerate()
    {
        let hash = [i as u8; 20];
        db.upsert_torrent(
            &hash,
            "archive",
            16384,
            24576,
            &[],
            &[2; 20],
            6881,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let live = LivePeers::default();
        live.start(2);
        live.connected(peer_id, None, Direction::Inbound, false);
        let account = Account::new(24576);
        let mut activity = Activity::default();
        let mut trace = vec![json!({"state":{"seen":0,"received":0,"sent":0}})];
        for (index, step) in steps.into_iter().enumerate() {
            let at = DateTime::from_timestamp(START + 1 + index as i64, 0).unwrap();
            let event = match step {
                "First" => Some(PeerEvent::PeerHave {
                    peer_id,
                    piece_index: 0,
                }),
                "Last" => Some(PeerEvent::PeerHave {
                    peer_id,
                    piece_index: 1,
                }),
                "Withdraw" => Some(PeerEvent::PeerDontHave {
                    peer_id,
                    withdrawal: 0.into(),
                }),
                "Complete" if i % 2 == 0 => Some(PeerEvent::PeerHaveAll { peer_id }),
                "Complete" => Some(PeerEvent::PeerBitfield {
                    peer_id,
                    bitfield: vec![0xc0],
                }),
                "Upload" => Some(PeerEvent::BlockUploaded {
                    peer_id,
                    index: 1,
                    bytes: 3,
                }),
                "Download" => {
                    account.received_at(7, at);
                    None
                }
                "Reconnect" => {
                    activity.observe_at(&live, &PeerEvent::Disconnected { peer_id }, at);
                    live.connected(peer_id, None, Direction::Outbound, true);
                    None
                }
                "Local" => {
                    account.restored(0, 24576);
                    None
                }
                _ => unreachable!(),
            };
            if let Some(event) = event {
                activity.observe_at(&live, &event, at);
            }
            activity.flush(&db, &hash, Some(&account)).await;
            let row = db.get_torrent_info(&hash).await?.unwrap();
            trace.push(json!({"action":"observe","args":[step],"state":state(row)?}));
        }
        // An idle seed must leave the writer available to active transfers
        // and scans. Repeating the checkpoint needs no database turn.
        {
            let _writer = db.scan_writer().await?;
            assert!(!activity.pending());
            assert!(
                activity
                    .flush(&db, &hash, Some(&account))
                    .now_or_never()
                    .is_some()
            );
        }
        let row = db.get_torrent_info(&hash).await?.unwrap();
        trace.push(json!({"action":"idle","args":[],"state":state(row)?}));
        trace_model("bep_0003_activity", 3, trace);
    }
    Ok(())
}
