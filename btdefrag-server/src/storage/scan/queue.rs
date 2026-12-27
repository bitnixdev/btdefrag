use std::ops::RangeInclusive;

use anyhow::{Context, Result};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};

use super::{PreparedFile, Registration, ScanBatch};
use crate::db::own::discovery::Discovery;

/// At most one catalog round-trip in flight. The range also covers the
/// outstanding request; newly completed hashes only extend its upper bound.
#[derive(Default)]
pub(super) struct RegistrationQueue {
    ready: Option<RangeInclusive<i64>>,
    pending: JoinSet<Result<(i64, Vec<Result<Registration>>)>>,
}

impl RegistrationQueue {
    pub(super) fn extend(&mut self, batch: RangeInclusive<i64>) {
        let first = self.ready.as_ref().unwrap_or(&batch).start();
        self.ready = Some(*first..=*batch.end());
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ready.is_none()
    }

    pub(super) fn dispatch(&mut self, discovery: &Discovery, catalog: &mpsc::Sender<ScanBatch>) {
        if !self.pending.is_empty() {
            return;
        }
        let Some(range) = self.ready.clone() else {
            return;
        };
        let run = discovery.clone();
        let catalog = catalog.clone();
        self.pending.spawn(async move {
            let receipts = run.receipts(range).await?;
            let last = receipts.last().context("missing registration receipts")?.id;
            let mut files = Vec::with_capacity(receipts.len());
            let mut rows = Vec::new();
            for receipt in receipts {
                match PreparedFile::from_receipt(receipt) {
                    Ok(file) => files.push(file),
                    Err(err) => rows.push(Err(err)),
                }
            }
            if !files.is_empty() {
                let (reply, rx) = oneshot::channel();
                catalog
                    .send(ScanBatch { files, reply })
                    .await
                    .map_err(|_| anyhow::anyhow!("scan catalog stopped"))?;
                rows.extend(rx.await??);
            }
            Ok((last, rows))
        });
    }

    pub(super) async fn receive(&mut self) -> Result<Vec<Result<Registration>>> {
        let (last, rows) = self
            .pending
            .join_next()
            .await
            .context("no registration pending")???;
        let range = self.ready.take().context("no ready observations")?;
        if last < *range.end() {
            self.ready = Some(last + 1..=*range.end());
        }
        Ok(rows)
    }
}
