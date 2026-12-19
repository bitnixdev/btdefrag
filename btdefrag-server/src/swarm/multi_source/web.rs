//! Web downloads are supplemental. A slow or busy endpoint must neither
//! block the peer window nor be restarted by an unrelated peer event.
use super::{DownloadSource, OutputFile};
use crate::bep::bep_0019::{Batch, WebAccess};
use anyhow::Result;
use std::{collections::HashSet, sync::Arc};
use tokio::task::JoinSet;

pub(super) struct WebDownloads {
    access: Vec<Option<Arc<WebAccess>>>,
    busy: HashSet<usize>,
    pending: JoinSet<(usize, Result<Option<Batch>>)>,
}

impl WebDownloads {
    pub(super) fn new(access: Vec<Option<Arc<WebAccess>>>) -> Self {
        Self {
            access,
            busy: HashSet::new(),
            pending: JoinSet::new(),
        }
    }

    pub(super) fn fill(&mut self, sources: &[Arc<DownloadSource>], files: &[OutputFile]) {
        for (origin, ((source, file), access)) in
            sources.iter().zip(files).zip(&self.access).enumerate()
        {
            let Some(access) = access else { continue };
            if self.busy.contains(&origin) {
                continue;
            }
            let Some(web) = &source.web else { continue };
            let Some(gap) = file.largest_gap() else {
                continue;
            };
            self.busy.insert(origin);
            let source = source.clone();
            let web = web.clone();
            let access = access.clone();
            self.pending.spawn(async move {
                let reply = web
                    .download(&access, source.map, gap, |index, bytes| {
                        source.authenticate(index, bytes)
                    })
                    .await;
                (origin, reply)
            });
        }
    }

    pub(super) async fn receive(&mut self) -> Result<(usize, Batch)> {
        while let Some(task) = self.pending.join_next().await {
            let (origin, reply) = task?;
            // If every endpoint was retired leave this slot closed.
            if let Some(batch) = reply? {
                self.busy.remove(&origin);
                return Ok((origin, batch));
            }
        }
        std::future::pending().await
    }
}
