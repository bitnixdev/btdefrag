//! Keep a bounded set of reads moving even while SQLite commits the previous batch.
use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use futures::{Stream, StreamExt};
use tokio::{sync::mpsc, task::JoinSet};

use crate::db::own::discovery::Observation;
use crate::storage::file_store::{FileStore, PreparedFile, ScanHashes};

type Input = Result<(PathBuf, u64, Option<Observation>)>;
type Completed = (PathBuf, u64, Result<PreparedFile>);

pub(super) fn scheduled(
    mut paths: impl Stream<Item = Input> + Unpin + Send + 'static,
    store: FileStore,
    hashes: Arc<ScanHashes>,
    concurrency: usize,
) -> impl Stream<Item = Result<Completed>> {
    async_stream::try_stream! {
        let (tx,mut rx) = mpsc::channel(concurrency);
        // Dropping the stream cancels the dispatcher and its async workers.
        // A full result queue must never park a SQL lookup holding a connection.
        let mut dispatch = JoinSet::new();
        dispatch.spawn(async move {
            let mut workers = JoinSet::new();
            let mut exhausted = false;
            while !exhausted || !workers.is_empty() {
                tokio::select! {
                    entry = paths.next(), if !exhausted && workers.len() < concurrency => {
                        let Some(entry) = entry else {
                            exhausted = true;
                            continue;
                        };
                        let store = store.clone();
                        let hashes = hashes.clone();
                        workers.spawn(async move {
                            let (path,len,observation) = entry?;
                            let file = store.prepare_observed(&path,Some(hashes),observation).await;
                            Ok::<_,anyhow::Error>((path,len,file))
                        });
                    }
                    Some(completed) = workers.join_next(), if !workers.is_empty() => {
                        let item = completed.context("scan worker failed")??;
                        if tx.send(item).await.is_err() {
                            break;
                        }
                    }
                }
            }
            Ok::<_,anyhow::Error>(())
        });
        while let Some(file) = rx.recv().await {
            yield file;
        }
        dispatch.join_next().await.context("missing scan dispatcher")???;
    }
}
