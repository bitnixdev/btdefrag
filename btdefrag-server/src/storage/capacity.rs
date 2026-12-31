//! One FIFO for bulk digests and candidate probes per catalog.
//! Do not reserve idle cores for matching, or let slow probes take the
//! last hashing slot. With one configured hasher, probes progress separately.
use anyhow::{Result, ensure};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub(crate) struct IngestCapacity {
    workers: usize,
    shared: Arc<Semaphore>,
    probes: Arc<Semaphore>,
}

impl IngestCapacity {
    pub(crate) fn configured(limit: Option<u8>) -> Self {
        let workers = limit.map(usize::from).unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(4, usize::from)
                .min(32)
        });
        Self {
            workers,
            shared: Arc::new(Semaphore::new(workers)),
            probes: Arc::new(Semaphore::new(Self::probe_limit(workers))),
        }
    }

    fn probe_limit(workers: usize) -> usize {
        workers.saturating_sub(1).clamp(1, 4)
    }

    pub(crate) fn probe_concurrency(&self) -> usize {
        Self::probe_limit(self.workers)
    }

    pub(crate) fn concurrency(&self) -> Result<usize> {
        ensure!(
            (1..=32).contains(&self.workers),
            "scan workers must be 1..=32"
        );
        Ok(self.workers)
    }

    pub(crate) async fn hash(&self) -> Result<OwnedSemaphorePermit> {
        self.concurrency()?;
        Ok(self.shared.clone().acquire_owned().await?)
    }

    pub(crate) async fn probe<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        let matching = self.probes.clone().acquire_owned().await?;
        let shared = if self.concurrency()? > 1 {
            Some(self.hash().await?)
        } else {
            None
        };
        // A detached blocking task keeps spending CPU. Move permits into
        // the closure so cancelling its async caller cannot overbook it.
        Ok(tokio::task::spawn_blocking(move || {
            let _permits = (matching, shared);
            work()
        })
        .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        sync::oneshot,
        time::{Duration, timeout},
    };
    const LIMIT: Duration = Duration::from_secs(3);

    #[tokio::test]
    async fn probes_wait_their_turn_and_cancellation_does_not_free_running_work() -> Result<()> {
        let capacity = IngestCapacity::configured(Some(2));
        let first = capacity.hash().await?;
        let second = capacity.hash().await?;
        let (ready, began) = oneshot::channel();
        let (release, gate) = oneshot::channel::<()>();
        let mut probe = Box::pin(capacity.probe(move || {
            let _ = ready.send(());
            let _ = gate.blocking_recv();
        }));
        assert!(futures::poll!(&mut probe).is_pending());
        let mut later = Box::pin(capacity.hash());
        assert!(futures::poll!(&mut later).is_pending());
        drop(first);
        assert!(futures::poll!(&mut probe).is_pending());
        timeout(LIMIT, began).await??;
        drop(probe);
        assert!(futures::poll!(&mut later).is_pending());
        drop(second);
        let running = timeout(LIMIT, later).await??;
        let mut waiting = Box::pin(capacity.probe(|| 42));
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(running);
        // There is a free CPU, but it belongs to hashing while another
        // probe is still running on this two-worker configuration.
        assert!(futures::poll!(&mut waiting).is_pending());
        let reserved = timeout(LIMIT, capacity.hash()).await??;
        release.send(()).unwrap();
        assert_eq!(timeout(LIMIT, waiting).await??, 42);
        drop(reserved);
        Ok(())
    }

    #[tokio::test]
    async fn shared_limit_and_cancelled_waiters_preserve_every_configured_slot() -> Result<()> {
        for n in [0, 33, 255] {
            assert!(IngestCapacity::configured(Some(n)).hash().await.is_err());
        }
        for n in 1..=32 {
            let capacity = IngestCapacity::configured(Some(n));
            let other = capacity.clone();
            let mut permits = Vec::new();
            for _ in 0..n {
                permits.push(timeout(LIMIT, capacity.hash()).await??);
            }
            let mut queued = Box::pin(other.hash());
            assert!(futures::poll!(&mut queued).is_pending());
            drop(queued);
            let mut probe = Box::pin(other.probe(|| 7));
            if n == 1 {
                assert_eq!(timeout(LIMIT, probe).await??, 7);
            } else {
                assert!(futures::poll!(&mut probe).is_pending());
                drop(probe);
            }
            drop(permits);
            assert_eq!(capacity.shared.available_permits(), usize::from(n));
            assert_eq!(timeout(LIMIT, other.probe(|| 7)).await??, 7);
        }
        Ok(())
    }
}
