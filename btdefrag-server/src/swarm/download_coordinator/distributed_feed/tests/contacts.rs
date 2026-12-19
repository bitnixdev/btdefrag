//! A loopback listener records the first attempted TCP connection, even
//! when the endpoint supplies no metadata. Test exact links directly as
//! well as the same hints embedded in a previous HEAD or archive.
use super::*;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0049_contacts() -> Result<()> {
    let mut run = vec![json!({"state":{"dialed":false,"accepted":false,"selected":[]}})];
    for source in 0..3 {
        for hint in 0..3 {
            for cached in [false, true] {
                let state =
                    timeout(Duration::from_secs(5), observe(source, hint, cached)).await??;
                run.push(json!({"action":"inspect","args":[source,hint,cached],"state":state}));
            }
        }
    }
    trace_model("bep_0049_contacts", 49, run);
    Ok(())
}

async fn observe(source: u8, hint: u8, cached: bool) -> Result<serde_json::Value> {
    let db = OwnDb::connect_in_memory().await?;
    let mut coordinator = downloads(&db);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let target = if source == 2 {
        HashMap::from([(b"archive".to_vec(), Int(1))])
    } else {
        HashMap::new()
    };
    let hash = if cached {
        store(&db, target).await?
    } else {
        Metainfo::parse(&torrent(target)?)?.info_hash
    };
    let endpoint = listener.local_addr()?;
    let contact = match hint {
        0 => format!("x.pe={endpoint}&so=2"),
        1 => format!("tr=http://{endpoint}/announce&so=2"),
        _ => format!("x.pe={endpoint}&so=2-1"),
    };
    let uri = format!("magnet:?xt=urn:btih:{}&{contact}", hex::encode(hash));
    let link = if source == 0 {
        uri
    } else {
        let key = if source == 1 { "prev" } else { "archive next" };
        let head = store(
            &db,
            HashMap::from([(key.as_bytes().to_vec(), Bytes(uri.into_bytes()))]),
        )
        .await?;
        format!("magnet:?xt=urn:btih:{}", hex::encode(head))
    };
    let request = DistributedFeedRequest {
        reference: Some(Reference::Magnet(link)),
        previous: u32::from(source == 1),
        archives: u32::from(source == 2),
        ..Default::default()
    };
    let resolver = coordinator.resolver();
    let prepare = resolver.prepare_feed(request, None::<&Published>);
    tokio::pin!(prepare);
    let mut dialed = false;
    let result = loop {
        tokio::select! {
            biased;
            connection=listener.accept()=>{
                let (stream,_)=connection?;
                dialed=true;
                drop(stream);
            }
            result=&mut prepare=>break result,
        }
    };
    let report = match result {
        Ok(selection) => Some(selection.apply(&mut coordinator).await?),
        Err(_) => None,
    };
    assert!(
        db.get_active_downloads().await?.is_empty(),
        "inspection queued a download"
    );
    let accepted = report.is_some();
    let selected = report
        .unwrap_or_default()
        .items
        .into_iter()
        .map(|entry| entry.file_index)
        .collect::<Vec<_>>();
    Ok(json!({"dialed":dialed,"accepted":accepted,"selected":selected}))
}
