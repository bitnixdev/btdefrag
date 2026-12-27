use std::ops::RangeInclusive;

use anyhow::{Context, Result};
use btdefrag_web_types::{AdditionStep, EditStep};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

use super::{FileStore, PreparedFile, Registration, ScanBatch, observe_ingest};
use crate::db::own::discovery::Discovery;

type Range = RangeInclusive<i64>;
type Rows = Vec<Result<Registration>>;
// Include every consumed outcome, even an invalidated or rejected path.
type Settled = (Rows, u64);

/// One page in flight per lane. Only receipt IDs accumulate while either
/// consumer is blocked; the next page always comes from SQLite.
#[derive(Default)]
pub(super) struct RegistrationQueue {
    addition_step: Option<watch::Receiver<AdditionStep>>,
    edit_step: Option<watch::Receiver<EditStep>>,
    ready: Option<Range>,
    edits: Option<Range>,
    additions: JoinSet<Result<(i64, Settled, Option<Range>)>>,
    withdrawals: JoinSet<Result<(i64, Settled)>>,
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

    pub(super) fn addition_step(&self) -> Option<AdditionStep> {
        self.addition_step.as_ref().map(|s| *s.borrow())
    }
    pub(super) fn edit_step(&self) -> Option<EditStep> {
        self.edit_step.as_ref().map(|s| *s.borrow())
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
            let (step, sample) = watch::channel(AdditionStep::Loading);
            self.addition_step = Some(sample);
            self.additions.spawn(async move {
                let receipts = run.receipts(range).await?;
                let last = receipts.last().context("missing registration receipts")?.id;
                let (rows, edits, bytes, queued) = observe_ingest(
                    "registration.additions",
                    store.commit_additions(receipts, &step),
                )
                .await?;
                if queued {
                    run.additions_queued();
                }
                Ok((last, (rows, bytes), edits))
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
        let (step, sample) = watch::channel(EditStep::Loading);
        self.edit_step = Some(sample);
        self.withdrawals.spawn(async move {
            let receipts = run.receipts(range).await?;
            let last = receipts.last().context("missing edit receipts")?.id;
            let mut files = Vec::with_capacity(receipts.len());
            let mut rows = Vec::new();
            let mut bytes = 0u64;
            for receipt in receipts {
                bytes += u64::try_from(receipt.observed_size)?;
                match PreparedFile::from_receipt(receipt) {
                    Ok(file) => files.push(file),
                    Err(err) => rows.push(Err(err)),
                }
            }
            if !files.is_empty() {
                let (reply, rx) = oneshot::channel();
                step.send_replace(EditStep::Sending);
                let slot = catalog
                    .reserve()
                    .await
                    .map_err(|_| anyhow::anyhow!("scan catalog stopped"))?;
                // Publish before handing off so an immediate pickup cannot
                // be overwritten by the producer.
                step.send_replace(EditStep::Queued);
                slot.send(ScanBatch { files, reply, step });
                rows.extend(rx.await??);
            }
            Ok((last, (rows, bytes)))
        });
    }

    pub(super) async fn receive(&mut self) -> Result<Settled> {
        tokio::select! {
            Some(done)=self.additions.join_next(),if !self.additions.is_empty()=>{
                let (last,rows,edits)=done??;
                self.addition_step=None;
                advance(&mut self.ready,last)?;
                if let Some(range)=edits {extend(&mut self.edits,range);}
                Ok(rows)
            }
            Some(done)=self.withdrawals.join_next(),if !self.withdrawals.is_empty()=>{
                let (last,rows)=done??;
                self.edit_step=None;
                advance(&mut self.edits,last)?;
                Ok(rows)
            }
        }
    }
}
