//! Keep the put pending while checking the real SQLite authority and the
//! fallback result of a consumer whose GET found no newer signed item.
use super::*;
use tokio::sync::{mpsc, oneshot};

pub(super) struct Put {
    pub(super) item: MutableItem,
    pub(super) result: oneshot::Sender<Result<usize>>,
}

impl FakeNetwork {
    fn held() -> (Self, mpsc::UnboundedReceiver<Put>) {
        let (pending, received) = mpsc::unbounded_channel();
        (
            Self {
                pending: Some(pending),
                ..Self::empty()
            },
            received,
        )
    }

    async fn snapshot(&self, db: &OwnDb, reported: bool) -> Result<Value> {
        let authority = source("")?;
        let saved = authority.saved(db).await?;
        let fallback = authority.latest(self, db).await?;
        assert_eq!(
            saved.as_ref().map(|r| &r.item),
            fallback.as_ref().map(|r| &r.item)
        );
        let head = fallback.as_ref().map_or(-1, Revision::sequence);
        let sent = self
            .drain()
            .iter()
            .any(|call| matches!(call, Operation::Put(_)));
        Ok(json!({"head":head,"sent":sent,"reported":reported}))
    }
}

async fn begin(
    stream: &mut Subscription,
    received: &mut mpsc::UnboundedReceiver<Put>,
) -> Result<Put> {
    time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            attempt=received.recv()=>attempt.context("publisher disconnected"),
            event=stream.next()=>anyhow::bail!("publication completed before a put: {event:?}"),
        }
    })
    .await?
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_publication() -> Result<()> {
    // Include a never-polled stream, cancellation while waiting, each
    // possible put result, and an independently learned newer revision.
    for existing in [false, true] {
        for (poll, result, remote) in [
            (false, 0, false),
            (true, 0, false),
            (true, 1, false),
            (true, 2, false),
            (true, 3, false),
            (true, 3, true),
            (true, 2, true),
        ] {
            let db = OwnDb::connect_in_memory().await?;
            let hash = registered(&db, false).await?;
            let (store, mut received) = FakeNetwork::held();
            let mut run = vec![json!({"state":store.snapshot(&db,false).await?})];
            if existing {
                source("")?.accept(&db, sample(0, hash)?).await?;
                run.push(
                    json!({"action":"receive","args":[0],"state":store.snapshot(&db,false).await?}),
                );
            }
            let item = sample(1, hash)?;
            let mut stream = store.session(&db).publish(request(&item)?).await?;
            run.push(
                json!({"action":"prepare","args":[1],"state":store.snapshot(&db,false).await?}),
            );
            let mut reported = false;
            if poll {
                let attempt = begin(&mut stream, &mut received).await?;
                assert_eq!(attempt.item, item);
                run.push(
                    json!({"action":"begin","args":[],"state":store.snapshot(&db,false).await?}),
                );
                if remote {
                    source("")?.accept(&db, sample(2, hash)?).await?;
                    run.push(json!({"action":"receive","args":[2],"state":store.snapshot(&db,false).await?}));
                }
                if result > 0 {
                    let reply = match result {
                        1 => Err(anyhow::anyhow!("storage unavailable")),
                        2 => Ok(0),
                        _ => Ok(1),
                    };
                    attempt.result.send(reply).unwrap();
                    reported = stream.next().await.context("missing put result")?.is_ok();
                }
            }
            drop(stream);
            let notified = store.push.borrow().clone();
            assert_eq!(notified, reported.then_some(item));
            run.push(json!({"action":"finish","args":[result],"state":store.snapshot(&db,reported).await?}));
            conformance::trace_model("bep_0046_publication", 46, run);
        }
    }
    Ok(())
}

#[tokio::test]
async fn no_storage_reply_keeps_the_previous_subscription_and_restart_head() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("updates.sqlite");
    let db = OwnDb::connect(&path).await?;
    let hash = registered(&db, false).await?;
    let previous = sample(0, hash)?;
    let published = FakeNetwork::empty();
    let mut stream = published.session(&db).publish(request(&previous)?).await?;
    assert_eq!(stream.next().await.unwrap()?.storage_replies, Some(3));
    let (store, mut received) = FakeNetwork::held();
    let mut candidate = store
        .session(&db)
        .publish(request(&sample(1, hash)?)?)
        .await?;
    begin(&mut candidate, &mut received)
        .await?
        .result
        .send(Ok(0))
        .unwrap();
    let result = candidate.next().await.unwrap();
    drop(candidate);
    advance(60).await;
    let heartbeat = stream.next().await.unwrap();
    drop(stream);
    drop(db);
    let reopened = OwnDb::connect(&path).await?;
    let fallback = source("")?.latest(&published, &reopened).await?.unwrap();
    assert_eq!(
        (result.is_ok(), heartbeat.is_ok(), fallback.sequence()),
        (false, true, 0)
    );
    assert_eq!(fallback.item, previous);
    Ok(())
}

#[tokio::test]
async fn competing_puts_share_an_authority_and_release_on_drop() -> Result<()> {
    for cancel in [false, true] {
        let db = OwnDb::connect_in_memory().await?;
        let hash = registered(&db, false).await?;
        let first = sample(1, hash)?;
        let value = [b"d2:ih20:".as_slice(), &hash, b"1:xi0ee"].concat();
        let conflicting = MutableItem::sign(&SEED, b"salt", 1, &value)?;
        let (store, mut received) = FakeNetwork::held();
        let mut winner = store.session(&db).publish(request(&first)?).await?;
        let mut other = store.session(&db).publish(request(&conflicting)?).await?;
        let pending = begin(&mut winner, &mut received).await?;
        assert!(
            time::timeout(Duration::from_millis(60), other.next())
                .await
                .is_err()
        );
        assert!(received.try_recv().is_err());
        // Different salts progress during a pending put. No SQLite writer
        // or download coordinator lock can be held across the network.
        let independent = MutableItem::sign(&SEED, b"other", 1, &topic(hash))?;
        let mut detached = request(&independent)?;
        detached.uri = format!(
            "magnet:?xs=urn:btpk:{}&s=6f74686572",
            hex::encode(independent.public_key())
        );
        let mut separate = store.session(&db).publish(detached).await?;
        let independent_put = begin(&mut separate, &mut received).await?;
        assert_eq!(independent_put.item, independent);
        independent_put.result.send(Ok(1)).unwrap();
        separate.next().await.unwrap()?;
        if cancel {
            drop(winner);
            let retry = begin(&mut other, &mut received).await?;
            assert_eq!(retry.item, conflicting);
            retry.result.send(Ok(1)).unwrap();
            other.next().await.unwrap()?;
            assert_eq!(source("")?.saved(&db).await?.unwrap().item, conflicting);
        } else {
            pending.result.send(Ok(1)).unwrap();
            winner.next().await.unwrap()?;
            assert!(
                time::timeout(Duration::from_secs(3), other.next())
                    .await?
                    .unwrap()
                    .is_err()
            );
            assert!(received.try_recv().is_err());
            assert_eq!(source("")?.saved(&db).await?.unwrap().item, first);
        }
    }
    Ok(())
}

#[tokio::test]
async fn stale_unpolled_publication_never_sends_a_put() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = registered(&db, false).await?;
    let proposed = sample(1, hash)?;
    let store = FakeNetwork::empty();
    let mut stream = store.session(&db).publish(request(&proposed)?).await?;
    let newest = sample(2, hash)?;
    source("")?.accept(&db, newest.clone()).await?;
    assert!(stream.next().await.unwrap().is_err());
    assert!(store.drain().is_empty());
    assert!(store.push.borrow().is_none());
    assert_eq!(source("")?.saved(&db).await?.unwrap().item, newest);
    Ok(())
}
