use super::{Content, Item, Rejection};
use anyhow::{Result, ensure};
use std::{collections::HashMap, net::IpAddr};
use tokio::time::{Duration, Instant};

const TTL: Duration = Duration::from_secs(2 * 60 * 60);

struct Lease {
    item: Item,
    expires: Instant,
    owner: IpAddr,
}

impl Lease {
    fn live(&self) -> bool {
        self.expires > Instant::now()
    }

    fn replace(&mut self, incoming: Item, cas: Option<i64>) -> Result<()> {
        match (&self.item, &incoming) {
            (Item::Mutable(old), Item::Mutable(new)) => {
                ensure!(old.owner == new.owner, Rejection::Invalid);
                ensure!(cas.is_none_or(|v| v == old.sequence()), Rejection::Compare);
                if old.sequence() == new.sequence() && old.as_ref() == new.as_ref() {
                    self.expires = Instant::now() + TTL;
                }
                ensure!(new.sequence() > old.sequence(), Rejection::Stale);
            }
            (Item::Immutable(old), Item::Immutable(new)) => ensure!(old == new, Rejection::Invalid),
            _ => anyhow::bail!(Rejection::Invalid),
        }
        self.item = incoming;
        self.expires = Instant::now() + TTL;
        Ok(())
    }
}

/// Unlike an eviction cache a full storage node preserves live sequence
/// numbers and their CAS protection until expiration. No untrusted slot
/// is allocated before checking the write token and authenticating v.
#[derive(Default)]
pub(crate) struct ItemStore {
    leases: HashMap<[u8; 20], Lease>,
}

impl ItemStore {
    const CAPACITY: usize = 2048;
    const ORIGIN_LIMIT: usize = 64;

    pub fn expire(&mut self) {
        self.leases.retain(|_, slot| slot.live())
    }

    pub(super) fn lookup(&self, target: &[u8; 20]) -> Option<&Item> {
        self.leases
            .get(target)
            .filter(|slot| slot.live())
            .map(|slot| &slot.item)
    }

    pub fn resolve(&self, target: &[u8; 20], since: Option<i64>) -> Content {
        self.lookup(target)
            .map(|item| item.reply(since))
            .unwrap_or_default()
    }

    pub fn apply(
        &mut self,
        source: IpAddr,
        content: &Content,
        valid_token: bool,
        can_reply: impl FnOnce(Content) -> bool,
    ) -> Result<()> {
        ensure!(valid_token, Rejection::Invalid);
        let item = content.authenticate(None)?;
        let target = item.target();
        ensure!(can_reply(item.reply(None)), Rejection::Large);
        if let Some(slot) = self.leases.get_mut(&target).filter(|slot| slot.live()) {
            return slot.replace(item, content.compare());
        }
        // CAS is a precondition on existing values only.
        if self.leases.len() >= Self::CAPACITY {
            self.expire();
        }
        ensure!(self.leases.len() < Self::CAPACITY, Rejection::Busy);
        let owner = source.to_canonical();
        let used = self
            .leases
            .values()
            .filter(|slot| slot.owner == owner && slot.live())
            .count();
        ensure!(used < Self::ORIGIN_LIMIT, Rejection::Busy);
        self.leases.insert(
            target,
            Lease {
                item,
                owner,
                expires: Instant::now() + TTL,
            },
        );
        Ok(())
    }
}
