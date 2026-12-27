//! Use a separate BEP 44 store, writer and reader, then a real HTTP/2 RPC.
//! The mutable item identifies the feed. Only its exact metainfo is cached.
use super::*;
use crate::{
    api::{BtDefragRpc, ServerState},
    bep::bep_0005::node::DhtNode,
};
use btdefrag_proto::btdefrag::{
    bt_defrag_client::BtDefragClient, bt_defrag_server::BtDefragServer,
};
use tokio::{
    net::UdpSocket,
    sync::{Mutex, RwLock},
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0049_rpc() -> Result<()> {
    timeout(Duration::from_secs(15), inspect()).await?
}

async fn inspect() -> Result<()> {
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let store_socket = UdpSocket::bind("127.0.0.1:0").await?;
    let address = store_socket.local_addr()?;
    let (_storage, _) = DhtNode::start_with_socket(store_socket, cancel.clone()).await?;
    let writer = DhtNode::start("127.0.0.1:0".parse()?, cancel.clone()).await?;
    let reader = DhtNode::start("127.0.0.1:0".parse()?, cancel.clone()).await?;
    for client in [&writer, &reader] {
        client.add_bootstrap_node(address).await?;
        while client
            .bootstrap_contacts()
            .await?
            .into_iter()
            .next()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let db = OwnDb::connect_in_memory().await?;
    let embedded = format!("magnet:?xs=urn:btpk:{}", "72".repeat(32));
    let hash = store(
        &db,
        HashMap::from([(
            b"bep46 source".to_vec(),
            Bytes(embedded.as_bytes().to_vec()),
        )]),
    )
    .await?;
    let publication = Published::head(hash, 1)?;
    assert!(writer.put_mutable(&publication.0, None).await? > 0);
    let server = BtDefragRpc {
        state: Arc::new(RwLock::new(ServerState {
            scans: (Default::default(), tokio::sync::broadcast::channel(16).0),
            dht: Some(reader),
            tracker_client: Arc::new(TrackerClient::new()),
            bitmagnet: None,
            own_db: Some(db.clone()),
            file_store: None,
            command_tx: None,
            downloads: Some(Arc::new(Mutex::new(downloads(&db)))),
        })),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let incoming =
        async_stream::stream! {loop {yield listener.accept().await.map(|(stream,_)|stream);}};
    let rpc = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BtDefragServer::new(server))
            .serve_with_incoming_shutdown(incoming, cancel.clone().cancelled_owned()),
    );
    let mut client = BtDefragClient::connect(endpoint).await?;
    let observed = client
        .distributed_feed(DistributedFeedRequest {
            reference: Some(Reference::Magnet(format!("{}&so=0", publication.uri()))),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(observed.info_hash, hex::encode(hash));
    let source = match observed.update_source {
        None => 0,
        Some(uri) if uri == embedded => 1,
        Some(uri) if uri == publication.uri() => 2,
        _ => bail!("unexpected publisher"),
    };
    let displayed = observed
        .items
        .iter()
        .map(|entry| entry.file_index)
        .collect::<Vec<_>>();
    let active = db.selected_files(&hash).await?;
    drop(client);
    cancel.cancel();
    rpc.await??;
    trace_model(
        "bep_0049",
        49,
        [
            json!({"state":{"accepted":false,"source":0}}),
            json!({"action":"inspect","args":[0,0,0,1,true],"state":{"accepted":!observed.info_hash.is_empty(),"source":source,"archive":observed.archive,"previous":observed.previous.is_some(),"older":observed.archive_next.is_some()}}),
        ],
    );
    trace_model(
        "bep_0049_transfer",
        49,
        [
            json!({"state":{"active":[],"displayed":[]}}),
            json!({"action":"select","args":[[0],[],false],"state":{"active":active,"displayed":displayed,"added":observed.download_ids.len(),"rejected":false}}),
        ],
    );
    Ok(())
}
