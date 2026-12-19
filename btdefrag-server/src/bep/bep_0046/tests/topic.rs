//! Observe a publisher without a continuously connected local follower.
use super::*;
use crate::bep::{
    bep_0005::node::{DhtHandle, DhtNode},
    bep_0043::DhtMode,
};
use btdefrag_proto::btdefrag::bt_defrag_server::BtDefrag;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tonic::Request;

struct Publisher(DhtHandle);

impl Publisher {
    async fn online(serving: bool, stop: &CancellationToken) -> Result<(Self, DhtHandle)> {
        let storage = UdpSocket::bind("127.0.0.1:0").await?;
        let address = storage.local_addr()?;
        let (storage, _) = DhtNode::start_with_socket(storage, stop.clone()).await?;
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let writer = DhtNode::start_all_with_mode(
            vec![socket.try_into()?],
            if serving {
                DhtMode::Serving
            } else {
                DhtMode::ReadOnly
            },
            stop.clone(),
        )?
        .unwrap();
        writer.add_bootstrap_node(address).await?;
        while writer
            .bootstrap_contacts()
            .await?
            .into_iter()
            .next()
            .is_none()
        {
            time::sleep(Duration::from_millis(5)).await;
        }
        Ok((Self(writer), storage))
    }

    // A late join gets the retained value synchronously. Drop each
    // observer before advancing time so it cannot keep the topic alive.
    async fn retained(&self, item: &MutableItem) -> Result<bool> {
        match self.0.subscribe(item.public_key(), item.salt()).await {
            Ok(receiver) => Ok(receiver.borrow().as_ref() == Some(item)),
            Err(_) if !self.0.serves_queries() => Ok(false),
            Err(e) => Err(e),
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0050_publication() -> Result<()> {
    for serving in [true, false] {
        for cancel_first in [false, true] {
            let stop = CancellationToken::new();
            let _guard = stop.clone().drop_guard();
            let (writer, _storage) =
                time::timeout(Duration::from_secs(3), Publisher::online(serving, &stop)).await??;
            let db = OwnDb::connect_in_memory().await?;
            let item = sample(0, registered(&db, false).await?)?;
            let mut run =
                vec![json!({"state":{"confirmed":source("")?.saved(&db).await?.is_some()}})];
            let mut stream = Some(
                service(Some(writer.0.clone()), &db)
                    .publish_update(Request::new(request(&item)?))
                    .await?
                    .into_inner(),
            );
            let published = time::timeout(Duration::from_secs(3), stream.as_mut().unwrap().next())
                .await?
                .unwrap()?;
            run.push(json!({"action":"publish","args":[serving],"state":{
                "confirmed":published.storage_replies.is_some_and(|n|n>0),
                "retained":writer.retained(&item).await?
            }}));
            for cancel in [cancel_first, !cancel_first] {
                let action = if cancel {
                    drop(stream.take());
                    "cancel"
                } else {
                    advance(31).await;
                    "wait"
                };
                run.push(json!({"action":action,"args":[],"state":{"retained":writer.retained(&item).await?}}));
            }
            conformance::trace_model("bep_0050_publication", 50, run);
            // Dropping a live subscription releases the topic, but must not
            // roll back the publisher's highest acknowledged revision.
            assert_eq!(
                db.torrent_update(item.public_key(), item.salt())
                    .await?
                    .as_ref(),
                Some(&item)
            );
        }
    }
    Ok(())
}
