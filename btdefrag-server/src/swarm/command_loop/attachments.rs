//! One producer-admitted attachment. The catalog retains mutation authority
//! and the caller's reply while the owned candidate search runs.
use super::SeedingLoop;
use crate::swarm::{
    catalog::{
        CatalogError,
        attachment::{Attachment, AttachmentSearch, Matches},
    },
    commands::AttachmentReply,
};
use anyhow::Result;
use tokio::task::JoinSet;

#[derive(Default)]
pub(super) struct Attachments {
    active: Option<(Attachment, AttachmentReply)>,
    work: JoinSet<Result<Matches>>,
    revoked: bool,
}

impl Attachments {
    pub(super) fn start(
        &mut self,
        intent: Attachment,
        search: AttachmentSearch,
        reply: AttachmentReply,
    ) {
        self.active = Some((intent, reply));
        self.revoked = false;
        self.work.spawn(search.evaluate());
    }

    pub(super) fn running(&self) -> bool {
        self.active.is_some()
    }
    pub(super) fn revoke(&mut self) {
        self.revoked = true
    }
    pub(super) async fn completed(&mut self) -> Result<Matches> {
        self.work
            .join_next()
            .await
            .expect("active attachment search")?
    }
}

impl SeedingLoop {
    pub(super) async fn schedule_attach(
        &mut self,
        topic: [u8; 20],
        paths: Vec<String>,
        reply: AttachmentReply,
    ) {
        if self.attachments.running() {
            let _ = reply.send(Err(CatalogError::conflict(
                "attachment already in progress",
            )
            .into()));
            return;
        }
        match self.catalog.prepare_attach(&topic, &paths).await {
            Ok((intent, search)) => {
                self.attachments.start(intent, search, reply);
                self.emit_event();
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    pub(super) async fn complete_attach(&mut self, result: Result<Matches>) {
        let (intent, reply) = self
            .attachments
            .active
            .take()
            .expect("active attachment request");
        let evidence = if self.attachments.revoked {
            Err(CatalogError::conflict("library changed during attachment; retry attach").into())
        } else {
            result
        };
        let result = self.catalog.finish_attach(intent, evidence).await;
        self.emit_event();
        let _ = reply.send(result);
    }
}
