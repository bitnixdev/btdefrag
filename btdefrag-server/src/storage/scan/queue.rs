use std::ops::RangeInclusive;

use anyhow::{Context, Result};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};

use super::{FileStore, PreparedFile, Registration, ScanBatch, observe_ingest};
use crate::db::own::discovery::Discovery;

type Range = RangeInclusive<i64>;
type Rows = Vec<Result<Registration>>;

/// One page in flight per lane. Only receipt IDs accumulate while either
/// consumer is blocked; the next page always comes from SQLite.
#[derive(Default)]
pub(super) struct RegistrationQueue {
    ready: Option<Range>,
    edits: Option<Range>,
    additions: JoinSet<Result<(i64, Rows, Option<Range>)>>,
    withdrawals: JoinSet<Result<(i64, Rows)>>,
}

fn extend(pending: &mut Option<Range>, batch: Range) {
    let first = *pending.as_ref().unwrap_or(&batch).start();
    *pending = Some(first..=*batch.end());
}

fn advance(pending: &mut Option<Range>, last: i64) -> Result<()> {
    let range = pending.take().context("no ready observations")?;
    if last < *range.end() {
        *pending = Some(last + 1..=*range.end());
    }
    Ok(())
}

impl RegistrationQueue {
    pub(super) fn extend(&mut self, batch: Range) {
        extend(&mut self.ready, batch)
    }

    pub(super) fn has_edits(&self) -> bool {
        self.edits.is_some()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ready.is_none() && self.edits.is_none()
    }

    pub(super) fn dispatch(
        &mut self,
        discovery: &Discovery,
        store: &FileStore,
        catalog: &mpsc::Sender<ScanBatch>,
    ) {
        if self.additions.is_empty()
            && let Some(range) = self.ready.clone()
        {
            let run = discovery.clone();
            let store = store.clone();
            self.additions.spawn(async move {
                let receipts = run.receipts(range).await?;
                let last = receipts.last().context("missing registration receipts")?.id;
                let (rows, edits) =
                    observe_ingest("registration.additions", store.commit_additions(receipts))
                        .await?;
                Ok((last, rows, edits))
            });
        }
        if !self.withdrawals.is_empty() {
            return;
        }
        let Some(range) = self.edits.clone() else {
            return;
        };
        let run = discovery.clone();
        let catalog = catalog.clone();
        self.withdrawals.spawn(async move {
            let receipts = run.receipts(range).await?;
            let last = receipts.last().context("missing edit receipts")?.id;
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

    pub(super) async fn receive(&mut self) -> Result<Rows> {
        tokio::select! {
            Some(done)=self.additions.join_next(),if !self.additions.is_empty()=>{
                let (last,rows,edits)=done??;
                advance(&mut self.ready,last)?;
                if let Some(range)=edits {extend(&mut self.edits,range);}
                Ok(rows)
            }
            Some(done)=self.withdrawals.join_next(),if !self.withdrawals.is_empty()=>{
                let (last,rows)=done??;
                advance(&mut self.edits,last)?;
                Ok(rows)
            }
        }
    }
}
