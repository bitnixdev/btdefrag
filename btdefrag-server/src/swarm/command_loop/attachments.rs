//! The actor owns the reply across both phases. Only completed preparation
//! pages enter a writer turn; dropping an import cannot publish more paths.
use super::SeedingLoop;
use crate::{
    storage::{file_store::PreparedFile, scan::Import},
    swarm::{
        catalog::{
            CatalogError,
            attachment::{Attachment, AttachmentSearch, Matches},
        },
        commands::AttachmentReply,
    },
};
use anyhow::Result;
use futures::StreamExt;
use tokio::task::JoinSet;

#[derive(Default)]
pub(super) enum Attachments {
    #[default]
    Idle,
    Importing {
        topic: [u8; 20],
        pages: Import,
        reply: AttachmentReply,
    },
    Searching {
        intent: Box<Attachment>,
        work: JoinSet<Result<Matches>>,
        reply: AttachmentReply,
        revoked: bool,
    },
}

pub(super) enum Turn {
    Page(Option<Result<Vec<PreparedFile>>>),
    Search(Result<Matches>),
}

fn conflict() -> anyhow::Error {
    CatalogError::conflict("library changed during attachment; retry attach").into()
}

impl Attachments {
    pub(super) fn start(
        &mut self,
        intent: Attachment,
        search: AttachmentSearch,
        reply: AttachmentReply,
    ) {
        let mut work = JoinSet::new();
        work.spawn(search.evaluate());
        *self = Self::Searching {
            intent: Box::new(intent),
            work,
            reply,
            revoked: false,
        };
    }
    pub(super) fn running(&self) -> bool {
        !matches!(self, Self::Idle)
    }
    pub(super) fn revoke(&mut self) {
        match self {
            Self::Importing { .. } => {
                if let Self::Importing { reply, .. } = std::mem::take(self) {
                    let _ = reply.send(Err(conflict()));
                }
            }
            Self::Searching { revoked, .. } => *revoked = true,
            Self::Idle => {}
        }
    }

    pub(super) async fn completed(&mut self) -> Turn {
        match self {
            Self::Importing { pages, .. } => Turn::Page(pages.next().await),
            Self::Searching { work, .. } => Turn::Search(
                work.join_next()
                    .await
                    .expect("active attachment search")
                    .unwrap_or_else(|error| Err(error.into())),
            ),
            Self::Idle => unreachable!("no active attachment"),
        }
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
        match self.catalog.attachment_import(&topic, paths).await {
            Ok(pages) => {
                self.attachments = Attachments::Importing {
                    topic,
                    pages,
                    reply,
                }
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    }

    pub(super) async fn complete_attach(&mut self, turn: Turn) {
        match (std::mem::take(&mut self.attachments), turn) {
            (
                Attachments::Importing {
                    topic,
                    pages,
                    reply,
                },
                Turn::Page(next),
            ) => {
                let error = match next {
                    Some(Ok(files)) => match self.catalog.commit_import(files).await {
                        Ok(()) => {
                            self.attachments = Attachments::Importing {
                                topic,
                                pages,
                                reply,
                            };
                            self.emit_event();
                            return;
                        }
                        Err(error) => error,
                    },
                    Some(Err(error)) => error,
                    None => match self.catalog.prepare_attach(&topic).await {
                        Ok((intent, search)) => {
                            self.attachments.start(intent, search, reply);
                            return;
                        }
                        Err(error) => error,
                    },
                };
                let _ = reply.send(Err(error));
            }
            (
                Attachments::Searching {
                    intent,
                    reply,
                    revoked,
                    ..
                },
                Turn::Search(result),
            ) => {
                let evidence = if revoked { Err(conflict()) } else { result };
                let result = self.catalog.finish_attach(*intent, evidence).await;
                let _ = reply.send(result);
            }
            _ => unreachable!("attachment phase changed within one actor turn"),
        }
        self.emit_event();
    }
}
