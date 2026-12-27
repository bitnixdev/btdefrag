use crate::db::own::matching::Attempt;
use std::collections::VecDeque;
use tokio::time::{Duration, Instant};

const RETRY_DELAY: Duration = Duration::from_millis(250);
const RETRY_LIMIT: usize = 32;

use super::SeedingLoop;
use crate::swarm::catalog::{
    CatalogError,
    manifest::{ManifestSearch, ReadTurn, Recovery, ResolvedManifest},
};
use crate::torrent::Metainfo;
use anyhow::Result;
use btdefrag_proto::btdefrag::AddTorrentProgress;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::swarm::commands::ManifestReply;

#[cfg(test)]
mod tests;

struct Request {
    topic: [u8; 20],
    directory: Result<Option<String>>,
    reply: Option<ManifestReply>,
    turn: ReadTurn,
}

/// One evaluation at a time, retaining FIFO among manifests and bounding
/// queued metadata by the existing command capacity. The actor owns replies
/// so worker failures cannot strand an admitted caller.
#[derive(Default)]
pub(super) struct Manifests {
    pub(super) recover_through: Option<i64>,
    queued: VecDeque<(ManifestSearch, Request)>,
    active: Option<Request>,
    work: JoinSet<Result<ResolvedManifest>>,
    delayed: VecDeque<(Instant, Attempt)>,
    prefer_delayed: bool,
}

impl Manifests {
    pub(super) fn running(&self) -> bool {
        self.active.is_some()
    }

    fn defer(&mut self, attempt: Attempt) {
        if self.delayed.len() < RETRY_LIMIT {
            self.delayed
                .push_back((Instant::now() + RETRY_DELAY, attempt));
        } else {
            log::debug!("manifest retry queue full; receipt remains pending for startup");
        }
    }

    pub(super) fn waiting(&self) -> bool {
        !self.running() && !self.delayed.is_empty()
    }

    pub(super) fn wakeup(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let deadline = self.delayed.front().map(|(at, _)| *at);
        async move {
            if let Some(at) = deadline {
                tokio::time::sleep_until(at).await;
            }
        }
    }

    fn start(&mut self) {
        if self.active.is_none()
            && let Some((search, request)) = self.queued.pop_front()
        {
            self.active = Some(request);
            self.work.spawn(search.evaluate());
        }
    }

    pub(super) async fn completed(&mut self) -> Result<ResolvedManifest> {
        self.work.join_next().await.expect("active manifest task")?
    }

    // Explicit directories authorize importing even an untracked path.
    // Revoke pending imports on removal: unlike managed matches they have
    // no prior location id with which to distinguish detach from absence.
    pub(super) fn revoke_imports(&mut self) {
        for request in self
            .active
            .iter_mut()
            .chain(self.queued.iter_mut().map(|(_, r)| r))
        {
            if matches!(request.directory, Ok(Some(_))) {
                request.directory = Err(CatalogError::conflict(
                    "library changed during explicit import; retry upload",
                )
                .into());
            }
        }
    }
}

impl SeedingLoop {
    /// Pull at most one stored manifest per recovery turn.
    /// A failed restore leaves its rotated token for the next startup.
    pub(super) async fn resume_manifest(&mut self) {
        if self.manifests.running() {
            return;
        }
        // Alternate within the recovery turn. A stale deferred token
        // must not strand the startup backlog, or vice versa.
        let mut turns = [ReadTurn::Initial, ReadTurn::Delayed];
        if self.manifests.prefer_delayed {
            turns.reverse();
        }
        for turn in turns {
            let source = match turn {
                ReadTurn::Initial => {
                    let Some(through) = self.manifests.recover_through else {
                        continue;
                    };
                    Recovery::Startup(through)
                }
                ReadTurn::Delayed => {
                    if self.rx.is_closed() {
                        continue;
                    }
                    let Some((_, attempt)) = self
                        .manifests
                        .delayed
                        .pop_front_if(|(at, _)| *at <= Instant::now())
                    else {
                        continue;
                    };
                    Recovery::Delayed(attempt)
                }
            };
            match self.catalog.reclaim_match(source).await {
                Ok(Some((topic, job))) => {
                    self.manifests.prefer_delayed = turn == ReadTurn::Initial;
                    self.manifests.active = Some(Request {
                        topic,
                        directory: Ok(None),
                        reply: None,
                        turn,
                    });
                    self.manifests.work.spawn(job.evaluate());
                    return;
                }
                result => {
                    if let Err(e) = result {
                        log::warn!("failed to reclaim interrupted manifest: {e:#}");
                    }
                    if turn == ReadTurn::Initial {
                        self.manifests.recover_through = None;
                    }
                }
            }
        }
    }

    pub(super) async fn schedule_manifest(
        &mut self,
        meta: Metainfo,
        directory: Option<String>,
        progress: mpsc::Sender<AddTorrentProgress>,
        reply: ManifestReply,
    ) {
        let topic = meta.info_hash;
        if self
            .manifests
            .active
            .iter()
            .chain(self.manifests.queued.iter().map(|(_, r)| r))
            .any(|r| r.topic == topic)
        {
            let _ = reply.send(Err(CatalogError::conflict(
                "torrent matching already in progress",
            )
            .into()));
            return;
        }
        match self.catalog.manifest_search(meta, progress).await {
            Ok(search) => {
                self.manifests.queued.push_back((
                    search,
                    Request {
                        topic,
                        directory: Ok(directory),
                        reply: Some(reply),
                        turn: ReadTurn::Initial,
                    },
                ));
                self.manifests.start();
                self.emit_event();
            }
            Err(err) => {
                let _ = reply.send(Err(err));
            }
        }
    }

    pub(super) async fn complete_manifest(&mut self, evidence: Result<ResolvedManifest>) {
        let request = self
            .manifests
            .active
            .take()
            .expect("active manifest request");
        let result = match (evidence, request.directory) {
            (Ok(evidence), Ok(directory)) => self
                .catalog
                .finish_manifest(evidence, directory.as_deref(), request.turn)
                .await
                .map(|(result, deferred)| {
                    if let Some(attempt) = deferred {
                        self.manifests.defer(attempt);
                    }
                    result
                }),
            (Err(err), _) | (_, Err(err)) => Err(err),
        };
        self.emit_event();
        let foreground = request.reply.is_some();
        if let Some(reply) = request.reply {
            let _ = reply.send(result);
        } else if let Err(e) = result {
            log::warn!(
                "manifest recovery failed for {}: {e:#}",
                hex::encode(request.topic)
            );
        }
        // Alternate when both sources have work. Neither side waits for
        // the other to drain, and foreground requests retain FIFO order.
        if foreground {
            self.resume_manifest().await;
            self.manifests.start();
        } else {
            self.manifests.start();
            self.resume_manifest().await;
        }
    }
}
