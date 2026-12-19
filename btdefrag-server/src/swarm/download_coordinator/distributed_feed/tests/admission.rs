//! A superseding signed value arrives after a successful preflight. Exercise
//! the mutable magnet and distributed feed, both with a single selected file.
use super::*;
use crate::bep::bep_0046::Updates;
use tokio::sync::Mutex;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_admission() -> Result<()> {
    observe(1).await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0049_admission() -> Result<()> {
    observe(2).await
}

async fn observe(route: u8) -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = store(&db, HashMap::new()).await?;
    let mut coordinator = downloads(&db);
    let directory = tempfile::tempdir()?;
    let mut trace = vec![json!({"state":{"registered":db.get_active_downloads().await?.len()}})];
    db.supersede_on_insert(&Published::head([42; 20], 2)?.0)
        .await?;
    for (round, blocked) in [true, false, false].into_iter().enumerate() {
        if round == 1 {
            db.clear_interruption().await?;
        }
        let signed = Published::head(hash, if blocked { 1 } else { 3 })?;
        let uri = format!("{}&so=0", signed.uri());
        let result = if route == 1 {
            let source = UpdateSource::try_from(uri.as_str())?;
            let updates = Updates::new(signed, db.clone(), Arc::new(Mutex::new(downloads(&db))));
            updates.once(source, directory.path()).await
        } else {
            let request = DistributedFeedRequest {
                reference: Some(Reference::Magnet(uri)),
                output_directory: Some(directory.path().to_string_lossy().into_owned()),
                ..Default::default()
            };
            let prepared = coordinator
                .resolver()
                .prepare_feed(request, Some(&signed))
                .await?;
            prepared
                .apply(&mut coordinator)
                .await
                .map(|edition| edition.download_ids)
        };
        trace.push(json!({"action":"register","args":[route,blocked],"state":{
            "registered":db.get_active_downloads().await?.len(),
            "rejected":result.is_err(),
        }}));
    }
    // Also exercise the no-new-files path with a separately committed
    // successor. The stale selection must not supplement peer contacts.
    let current = Published::head(hash, 3)?;
    let source = UpdateSource::try_from(current.uri().as_str())?;
    let old = source
        .latest(&current, &db)
        .await?
        .context("missing revision")?;
    let files = coordinator
        .resolver()
        .select(&format!("magnet:?xt=urn:btih:{}&so=0", hex::encode(hash)))
        .await?;
    let arrived = Published::head([42; 20], 4)?;
    source
        .latest(&arrived, &db)
        .await?
        .context("missing replacement")?;
    let result = files
        .admit_in(&mut coordinator, directory.path(), (&old).into())
        .await;
    trace.push(json!({"action":"register","args":[route,true],"state":{
        "registered":db.get_active_downloads().await?.len(),
        "rejected":result.is_err(),
    }}));
    assert_eq!(
        db.torrent_update(arrived.0.public_key(), arrived.0.salt())
            .await?
            .as_ref(),
        Some(&arrived.0)
    );
    trace_model("bep_0039_admission", 39, trace);
    Ok(())
}
