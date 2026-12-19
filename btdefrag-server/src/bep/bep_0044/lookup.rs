//! A lookup only yields authenticated items. Tokens stay attached to the
//! exact route and respondent that supplied them, including on dual-stack
//! lookups. Sequence-only answers can suggest redundancy, never an update.
use super::{Content, Item, ItemStore, MutableTarget, Rejection};
use crate::bep::bep_0005::{node_id::NodeId, routing::K};
use anyhow::{Result, ensure};
use std::collections::HashSet;

#[derive(Clone)]
pub(crate) enum Request {
    Immutable([u8; 20]),
    Mutable(MutableTarget, Option<i64>),
    Publish {
        item: Item,
        cas: Option<i64>,
        renew: bool,
    },
}

impl Request {
    pub fn target(&self) -> NodeId {
        NodeId::from(match self {
            Self::Immutable(hash) => *hash,
            Self::Mutable(key, _) => key.target(),
            Self::Publish { item, .. } => item.target(),
        })
    }

    pub fn since(&self) -> Option<i64> {
        match self {
            Self::Mutable(_, since) => *since,
            Self::Publish {
                item, renew: true, ..
            } => item.seq(),
            _ => None,
        }
    }

    fn key(&self) -> Option<&MutableTarget> {
        match self {
            Self::Mutable(key, _) => Some(key),
            Self::Publish {
                item: Item::Mutable(item),
                ..
            } => Some(&item.owner),
            _ => None,
        }
    }
}

/// Tracks the freshest verified value and the distinct eligible nodes
/// that indicated the exact version being renewed.
pub(crate) struct Discovery {
    request: Request,
    best: Option<Item>,
    current: HashSet<NodeId>,
    present: HashSet<NodeId>,
}

impl Discovery {
    pub fn new(request: Request) -> Self {
        Self {
            request,
            best: None,
            current: HashSet::new(),
            present: HashSet::new(),
        }
    }

    pub fn target(&self) -> NodeId {
        self.request.target()
    }
    pub fn since(&self) -> Option<i64> {
        self.request.since()
    }

    pub fn observe(&mut self, node: NodeId, eligible: bool, content: &Content) -> Result<()> {
        if !content.present() {
            ensure!(content.hint(), Rejection::Invalid);
            if let Some(seq) = content.seq() {
                ensure!(self.request.key().is_some(), Rejection::Invalid);
                if eligible && self.since() == Some(seq) {
                    self.current.insert(node);
                }
            }
            return Ok(());
        }
        let item = content.authenticate(self.request.key())?;
        ensure!(
            item.target() == *self.target().as_bytes(),
            Rejection::Invalid
        );
        ensure!(
            matches!(item, Item::Mutable(_)) == self.request.key().is_some(),
            Rejection::Invalid
        );
        if eligible {
            self.present.insert(node);
            if matches!(&self.request,Request::Publish{item:ours,..} if ours==&item) {
                self.current.insert(node);
            }
        }
        self.consider(item);
        Ok(())
    }

    /// A token alone is useful for a put. A read needs verified data.
    pub fn answered(&self, has_token: bool) -> bool {
        match self.request {
            Request::Publish { .. } => has_token,
            _ => self.best.is_some(),
        }
    }

    /// Local slots were already authenticated on entry. They participate in
    /// freshness selection without granting tokens or counting as replicas.
    pub fn include_local(&mut self, items: &ItemStore) {
        if let Some(item) = items.lookup(self.target().as_bytes()) {
            match (item, self.request.key()) {
                (Item::Immutable(_), None) => self.consider(item.clone()),
                (Item::Mutable(signed), Some(owner)) if &signed.owner == owner => {
                    self.consider(item.clone())
                }
                _ => {}
            }
        }
    }

    fn consider(&mut self, item: Item) {
        if self
            .best
            .as_ref()
            .is_none_or(|prior| item.seq() > prior.seq())
            && !matches!(self.request,Request::Mutable(_,Some(since)) if item.seq()<=Some(since))
        {
            self.best = Some(item);
        }
    }

    pub fn latest(&self) -> Option<Item> {
        self.best.clone()
    }

    /// A newer authenticated revision from either family precludes
    /// republishing a stale one anywhere.
    pub fn publishable(&self) -> Result<()> {
        if let Request::Publish { item, .. } = &self.request
            && let Some(best) = &self.best
        {
            ensure!(best == item || best.seq() < item.seq(), Rejection::Stale);
        }
        Ok(())
    }

    pub fn redundant(&self, nearest: impl Iterator<Item = NodeId>) -> bool {
        matches!(self.request, Request::Publish { renew: true, .. })
            && self.current.len() > K
            && nearest
                .take(K)
                .filter(|id| self.current.contains(id))
                .count()
                == K
    }

    pub fn proposal(&self, node: NodeId) -> Result<(Content, bool)> {
        let Request::Publish { item, cas, renew } = &self.request else {
            anyhow::bail!(Rejection::Invalid)
        };
        Ok((
            item.proposal(cas.filter(|_| self.present.contains(&node))),
            *renew && self.current.contains(&node),
        ))
    }
}
