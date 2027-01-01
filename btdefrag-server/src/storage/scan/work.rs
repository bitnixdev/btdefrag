//! Keep a bounded set of reads moving even while SQLite commits the previous batch.
use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use futures::{Stream, StreamExt};
use tokio::{sync::mpsc, task::JoinSet};

use crate::db::own::discovery::{Discovery, Observation, Retry, RetryQueue};
use crate::storage::file_store::{FileStore, PreparedFile, ScanHashes};

type Input = Result<(PathBuf, u64, Option<Observation>)>;
type Completed = (PathBuf, u64, Result<Preparation>);

pub(super) enum Preparation {
    Current(i64),
    File(PreparedFile),
}

fn refresh_pages(
    paths: impl Stream<Item = Input> + Unpin,
    run: Discovery,
) -> impl Stream<Item = Input> {
    async_stream::try_stream! {
        // Only batch observations already available. Do not wait for a
        // slow directory or a live edit to fill the rest of the page.
        let mut pages=paths.ready_chunks(64);
        while let Some(mut page)=pages.next().await {
            // The dispatcher may stop polling for worker completions.
            // Never suspend a database writer on the result channel.
            let active = run.clone();
            let ready = tokio::spawn(async move {
                let rows=page.iter_mut().filter_map(|entry| entry.as_mut().ok()?.2.as_mut()).collect::<Vec<_>>();
                active.refresh_current(rows).await?;
                Ok::<_,anyhow::Error>(page)
            }).await??;
            for input in ready { yield input?; }
        }
    }
}

/// Preserve the original text across replay without parsing it to recover
/// the failure class.
#[derive(Debug)]
pub(super) struct Exhausted(String);
impl std::fmt::Display for Exhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

fn transient(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|e| crate::storage::transient_read(e.kind()))
}

#[derive(Default)]
pub(super) struct Activity {
    // Dispatch order, including completed jobs not yet collected. Bounded by
    // the worker limit. Task IDs distinguish aliases and same-tick launches.
    active: std::sync::Mutex<Vec<(tokio::task::Id, tokio::time::Instant)>>,
    waiting: std::sync::atomic::AtomicU64,
    retries: std::sync::atomic::AtomicU64,
}

use std::sync::atomic::Ordering::Relaxed;
impl Activity {
    pub(super) fn sample(&self) -> (usize, Option<tokio::time::Instant>, u64, u64) {
        let jobs = self.active.lock().expect("scan jobs poisoned");
        (
            jobs.len(),
            jobs.first().map(|&(_, at)| at),
            self.waiting.load(Relaxed),
            self.retries.load(Relaxed),
        )
    }
}

pub(super) fn scheduled(
    paths: impl Stream<Item = Input> + Unpin + Send + 'static,
    store: FileStore,
    hashes: Arc<ScanHashes>,
    concurrency: usize,
    discovery: Option<Discovery>,
    activity: Arc<Activity>,
) -> impl Stream<Item = Result<Completed>> {
    async_stream::try_stream! {
        let (tx,mut rx) = mpsc::channel(concurrency);
        let paths = match &discovery {
            Some(run) if run.fast => refresh_pages(paths,run.clone()).boxed(),
            _ => paths.boxed(),
        };
        // Dropping the stream cancels the dispatcher and its async workers.
        let mut dispatch = JoinSet::new();
        dispatch.spawn(run(paths, store, hashes, concurrency, discovery.map(RetryQueue::new), tx,activity));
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
    activity: Arc<Activity>,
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
            Some(completed) = workers.join_next_with_id(), if !workers.is_empty() => {
                let (id,(attempt,mut item)):(_,(_,Completed)) = completed.context("scan worker failed")?;
                activity.active.lock().expect("scan jobs poisoned").retain(|(job,_)|*job!=id);
                if let (Some(queue),Some(attempt),Err(error))=(&mut retries,attempt,&item.2)
                    && transient(error) {
                    if queue.failed(attempt,error).await? {activity.waiting.fetch_add(1,Relaxed);continue;}
                    item.2=Err(anyhow::Error::msg(Exhausted(format!("{error:#} (retry limit reached)"))));
                }
                if tx.send(item).await.is_err() {break;}
                continue;
            }
            _=async { if let Some(at) = deadline { tokio::time::sleep_until(at).await; } }, if slot && deadline.is_some()=>{
                let entry=retries.as_mut().context("retry without durable scan")?.claim_due().await?;
                activity.waiting.fetch_sub(1,Relaxed);
                activity.retries.fetch_add(1,Relaxed);
                entry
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
                Retry::Waiting => {
                    activity.waiting.fetch_add(1, Relaxed);
                    continue;
                }
                Retry::Exhausted(message) => {
                    if tx
                        .send((path, len, Err(anyhow::Error::msg(Exhausted(message)))))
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
        // Advance the retry queue's cursor even for an unchanged path.
        if let Some(id) = observation.as_ref().and_then(Observation::refreshed_id) {
            if tx
                .send((path, len, Ok(Preparation::Current(id))))
                .await
                .is_err()
            {
                break;
            }
            continue;
        }
        let store = store.clone();
        let hashes = hashes.clone();
        let started = tokio::time::Instant::now();
        let job = workers.spawn(async move {
            let file = store
                .prepare_observed(&path, Some(hashes), observation)
                .await
                .map(Preparation::File);
            (attempt, (path, len, file))
        });
        activity
            .active
            .lock()
            .expect("scan jobs poisoned")
            .push((job.id(), started));
    }
    Ok(())
}
