//! Fail a real cursor write after serving a correctly signed successor.
//! The episode may also have been selected outside this subscription.
use super::*;
use crate::swarm::download_coordinator::MagnetDownload;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0039_admission() -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let source = server.signed(0, &owner)?;
    let next = server.signed(3, &owner)?;
    for existing in [false, true] {
        let dir = tempfile::tempdir()?;
        let runtime = Runtime::local(dir.path()).await?;
        let db = &runtime.db;
        let subscribe = || Subscription::from_source(Publication::try_from(source.clone())?);
        let mut feed = subscribe()?;
        let mut trace = vec![
            json!({"state":{"registered":db.get_active_downloads().await?.len(),"retired":db.get_setting(&feed.key).await?.is_some()}}),
        ];
        if existing {
            let meta = Publication::try_from(next.clone())?.meta;
            MagnetDownload::from_metainfo(meta)
                .start_in(&mut *runtime.downloads.lock().await, dir.path())
                .await?;
            trace.push(json!({"action":"existing","args":[],"state":{"registered":db.get_active_downloads().await?.len()}}));
        }
        db.block_cursor().await?;
        for blocked in [true, false] {
            if !blocked {
                db.clear_interruption().await?;
            }
            server.reply(StatusCode::OK, next.clone());
            let result = runtime.poll(&mut feed).await;
            feed = subscribe()?.resume(db).await?;
            trace.push(json!({"action":"register","args":[0,blocked],"state":{
                "registered":db.get_active_downloads().await?.len(),
                "retired":feed.cursor.request.is_none(),
                "rejected":result.is_err(),
            }}));
        }
        // Reload the committed cursor and poll again. No HTTP request can
        // escape after the endpoint is retired, even for an existing file.
        let before = server.visits.lock().unwrap().requests.len();
        let result = runtime.poll(&mut feed).await;
        assert_eq!(server.visits.lock().unwrap().requests.len(), before);
        trace.push(json!({"action":"poll_retired","args":[],"state":{
            "registered":db.get_active_downloads().await?.len(),
            "retired":feed.cursor.request.is_none(),
            "rejected":result.is_err(),
        }}));
        conformance::trace_model("bep_0039_admission", 39, trace);
    }
    Ok(())
}
