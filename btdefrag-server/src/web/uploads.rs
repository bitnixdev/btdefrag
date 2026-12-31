//! Live web uploads. The catalog owns recovery and matching capacity.
use super::events::{EventTx, StateEvent};
use crate::storage::resolve::CandidateReads;
use crate::swarm::catalog::{AddTorrentResult, CatalogError};
use btdefrag_proto::btdefrag::AddTorrentProgress;
use btdefrag_web_types::{UploadActivity, UploadPhase};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

const RECENT: usize = 8;

#[derive(Clone, Default)]
pub(super) struct Uploads(Arc<Mutex<Queue>>);

#[derive(Default)]
struct Queue {
    active: VecDeque<(Arc<CandidateReads>, UploadActivity)>,
    recent: VecDeque<UploadActivity>,
}

impl Queue {
    fn update(&mut self, reads: &Arc<CandidateReads>, phase: &str) -> bool {
        let phase = match phase {
            "resolving" => UploadPhase::Matching,
            "waiting" => UploadPhase::Waiting,
            "inserting" => UploadPhase::Confirming,
            "verifying" => UploadPhase::Verifying,
            _ => return false,
        };
        let Some((_, job)) = self
            .active
            .iter_mut()
            .find(|(current, _)| Arc::ptr_eq(current, reads))
        else {
            return false;
        };
        if job.phase == phase {
            return false;
        }
        job.phase = phase;
        true
    }

    fn finish(&mut self, reads: &Arc<CandidateReads>, status: UploadPhase) {
        if let Some(index) = self
            .active
            .iter()
            .position(|(current, _)| Arc::ptr_eq(current, reads))
        {
            let (_, mut job) = self.active.remove(index).unwrap();
            job.phase = status;
            job.checks = reads.checks();
            self.recent.push_front(job);
            self.recent.truncate(RECENT);
        }
    }
}

impl Uploads {
    pub(super) fn snapshot(&self) -> Vec<UploadActivity> {
        let queue = self.0.lock().unwrap();
        queue
            .active
            .iter()
            .map(|(reads, job)| UploadActivity {
                checks: reads.checks(),
                ..job.clone()
            })
            .chain(queue.recent.iter().cloned())
            .collect()
    }

    pub(super) fn track(
        self,
        job: UploadActivity,
        reads: Arc<CandidateReads>,
        events: EventTx,
        mut progress: mpsc::Receiver<AddTorrentProgress>,
        mut reply: oneshot::Receiver<anyhow::Result<AddTorrentResult>>,
    ) {
        {
            let mut queue = self.0.lock().unwrap();
            // A previous reply can race a retry of the same torrent.
            queue
                .active
                .retain(|(_, old)| old.info_hash != job.info_hash);
            queue.recent.retain(|old| old.info_hash != job.info_hash);
            queue.active.push_back((reads.clone(), job));
        }
        let _ = events.send(StateEvent::DataChanged);
        tokio::spawn(async move {
            let status = loop {
                tokio::select! {
                    result = &mut reply => break match result {
                        Ok(Ok(_)) => UploadPhase::Complete,
                        Ok(Err(err)) => UploadPhase::Failed(match err.downcast_ref::<CatalogError>() {
                            Some(reason) => reason.to_string(),
                            None => "Matching failed. Check the data directory and retry.".into(),
                        }),
                        Err(_) => UploadPhase::Failed("Matching interrupted. Check the library before retrying.".into()),
                    },
                    Some(update) = progress.recv() => {
                        if self.0.lock().unwrap().update(&reads, &update.phase) {
                            let _ = events.send(StateEvent::DataChanged);
                        }
                    }
                }
            };
            self.0.lock().unwrap().finish(&reads, status);
            let _ = events.send(StateEvent::DataChanged);
        });
    }
}
