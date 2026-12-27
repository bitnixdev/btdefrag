//! The scan may withdraw from live peer and HTTP views while the catalog is
//! occupied. The catalog alone can open a seed or promote availability.
use super::*;
use crate::storage::file_store::ScanWithdrawals;
use std::{
    collections::HashSet,
    sync::{Mutex, Weak},
};
use tokio::sync::watch;

type View = watch::Sender<Arc<SeedView>>;

#[derive(Default)]
struct Published {
    revision: u64,
    views: HashMap<[u8; 20], Weak<View>>,
}

pub(in crate::swarm) struct LiveSeeds {
    db: OwnDb,
    published: Mutex<Published>,
}

impl LiveSeeds {
    pub(in crate::swarm) fn new(db: OwnDb) -> Self {
        Self {
            db,
            published: Default::default(),
        }
    }

    /// Never await SQLite under the registry lock. If an edit closed a gate
    /// since the read started, repeat the lookup rather than undoing it.
    pub(super) async fn publish(&self, contents: &Arc<View>, view: Arc<SeedView>) {
        loop {
            let revision = self.published.lock().unwrap().revision;
            let guarded = match self.db.pending_withdrawals(&view.layout).await {
                Ok(paths) => view.guarded(&paths).unwrap_or_else(|| view.clone()),
                Err(error) => {
                    log::error!("cannot check pending scan withdrawals: {error:#}");
                    view.closed()
                }
            };
            let mut published = self.published.lock().unwrap();
            if published.revision != revision {
                continue;
            }
            published
                .views
                .insert(view.layout.info_hash, Arc::downgrade(contents));
            contents.send_replace(guarded);
            return;
        }
    }

    pub(super) fn forget(&self, contents: &Arc<View>) {
        let topic = contents.borrow().layout.info_hash;
        let mut state = self.published.lock().unwrap();
        if state
            .views
            .get(&topic)
            .is_some_and(|w| w.ptr_eq(&Arc::downgrade(contents)))
        {
            state.views.remove(&topic);
        }
    }
}

impl ScanWithdrawals for LiveSeeds {
    fn withdraw(&self, paths: &HashSet<String>) {
        let mut published = self.published.lock().unwrap();
        published.revision = published.revision.wrapping_add(1);
        published.views.retain(|_, weak| {
            let Some(contents) = weak.upgrade() else {
                return false;
            };
            let view = contents.borrow().clone();
            if let Some(guarded) = view.guarded(paths) {
                contents.send_replace(guarded);
            }
            true
        });
    }
}

impl SeedView {
    fn guarded(&self, paths: &HashSet<String>) -> Option<Arc<Self>> {
        if paths.is_empty() {
            return None;
        }
        let available = self.layout.without_paths(paths, &self.available)?;
        Some(match Self::measured((*self.layout).clone(), available) {
            Ok(view) => Arc::new(view),
            Err(error) => {
                log::error!("cannot measure withdrawn seed: {error:#}");
                self.closed()
            }
        })
    }

    fn closed(&self) -> Arc<Self> {
        let empty = Bitfield::empty(self.layout.total_pieces);
        let status = SeedStatus::from_bitfield(&empty);
        Arc::new(Self::new(self.layout.clone(), empty, self.left, status))
    }
}
