//! Keep a bounded set of reads moving even while SQLite commits the previous batch.
use std::{io::ErrorKind, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use futures::{Stream, StreamExt};
use tokio::{sync::mpsc, task::JoinSet};

use crate::db::own::discovery::{Discovery, Observation, Retry, RetryQueue};
use crate::storage::file_store::{FileStore, PreparedFile, ScanHashes};

type Input = Result<(PathBuf, u64, Option<Observation>)>;
type Completed = (PathBuf, u64, Result<PreparedFile>);

fn transient(error: &anyhow::Error) -> bool {
    error.downcast_ref::<std::io::Error>().is_some_and(|e| {
        matches!(
            e.kind(),
            ErrorKind::NotFound
                | ErrorKind::Interrupted
                | ErrorKind::WouldBlock
                | ErrorKind::TimedOut
                | ErrorKind::ResourceBusy
                | ErrorKind::StaleNetworkFileHandle
        )
    })
}

pub(super) fn scheduled(
    paths: impl Stream<Item = Input> + Unpin + Send + 'static,
    store: FileStore,
    hashes: Arc<ScanHashes>,
    concurrency: usize,
    discovery: Option<Discovery>,
) -> impl Stream<Item = Result<Completed>> {
    async_stream::try_stream! {
        let (tx,mut rx) = mpsc::channel(concurrency);
        // Dropping the stream cancels the dispatcher and its async workers.
        let mut dispatch = JoinSet::new();
        dispatch.spawn(run(paths, store, hashes, concurrency, discovery.map(RetryQueue::new), tx));
        while let Some(file) = rx.recv().await {
            yield file;
        }
        dispatch.join_next().await.context("missing scan dispatcher")???;
    }
}

async fn run(
    mut paths: impl Stream<Item = Input> + Unpin,
    store: FileStore,
    hashes: Arc<ScanHashes>,
    concurrency: usize,
    mut retries: Option<RetryQueue>,
    tx: mpsc::Sender<Completed>,
) -> Result<()> {
    let mut workers = JoinSet::new();
    let mut exhausted = false;
    loop {
        let deadline = retries.as_ref().and_then(RetryQueue::deadline);
        if exhausted && workers.is_empty() && deadline.is_none() {
            break;
        }
        let slot = workers.len() < concurrency;
        let entry = tokio::select! {
            biased;
            Some(completed) = workers.join_next(), if !workers.is_empty() => {
                let (attempt,mut item):(_,Completed) = completed.context("scan worker failed")?;
                if let (Some(queue),Some(attempt),Err(error))=(&mut retries,attempt,&item.2)
                    && transient(error) {
                    if queue.failed(attempt,error).await? {continue;}
                    item.2=Err(anyhow::anyhow!("{error:#} (retry limit reached)"));
                }
                if tx.send(item).await.is_err() {break;}
                continue;
            }
            _=async { if let Some(at) = deadline { tokio::time::sleep_until(at).await; } }, if slot && deadline.is_some()=>{
                retries.as_mut().context("retry without durable scan")?.claim_due().await?
            }
            entry = paths.next(), if !exhausted && slot => {
                let Some(entry) = entry else {
                    exhausted = true;
                    continue;
                };
                entry?
            }
        };
        let (path, len, observation) = entry;
        let attempt = match (&mut retries, &observation) {
            (Some(queue), Some(row)) => match queue.observe(row) {
                Retry::Dispatch(attempt) => Some(attempt),
                Retry::Waiting => continue,
                Retry::Exhausted(message) => {
                    if tx
                        .send((path, len, Err(anyhow::Error::msg(message))))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
            },
            (None, None) => None,
            _ => anyhow::bail!("scan input does not belong to dispatcher"),
        };
        let store = store.clone();
        let hashes = hashes.clone();
        workers.spawn(async move {
            let file = store
                .prepare_observed(&path, Some(hashes), observation)
                .await;
            (attempt, (path, len, file))
        });
    }
    Ok(())
}
