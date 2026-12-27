//! One bounded, speculative page while registration runs. The actor owns
//! publication, not probing. Any intervening mutation leaves the page queued.
use super::{Evidence, Reconciliation, SeedCatalog};
use crate::db::own::discovery::{Discovery, MatchPage};
use anyhow::Result;
use tokio::task::JoinSet;

pub(super) type Completed = (MatchPage, Reconciliation, Evidence);

#[derive(Default)]
pub(super) struct Early {
    run: Option<Discovery>,
    work: JoinSet<Result<Completed>>,
    invalidated: bool,
    pending: Option<Box<Completed>>,
}

impl Early {
    pub(super) fn start(&mut self, run: Discovery) {
        self.run = Some(run)
    }
    pub(super) fn busy(&self) -> bool {
        self.pending.is_some() || !self.work.is_empty()
    }
    pub(super) fn ready(&self) -> bool {
        self.run.is_some() && !self.busy()
    }
    pub(super) fn invalidate(&mut self) {
        self.invalidated = true;
    }
    pub(super) fn defer(&mut self, error: anyhow::Error) {
        log::warn!("early matching deferred to final scan reconciliation: {error:#}");
        self.run = None;
    }

    pub(super) async fn schedule(
        &mut self,
        catalog: &SeedCatalog,
        detached: &[([u8; 20], Vec<String>)],
    ) -> Result<()> {
        let Some(run) = &self.run else { return Ok(()) };
        let Some(mut page) = run.match_page().await? else {
            return Ok(());
        };
        let prepared = std::time::Instant::now();
        let paths = page.files.len();
        let mut pass = Reconciliation::early(run.clone(), std::mem::take(&mut page.files)).await?;
        for (topic, paths) in detached {
            pass.detached(*topic, paths.iter().cloned());
        }
        let Some(search) = catalog.prepare_scan_search(&mut pass).await? else {
            return page.acknowledge().await;
        };
        self.invalidated = false;
        let preparation = prepared.elapsed();
        let started = std::time::Instant::now();
        self.work.spawn(async move {
            let evidence = search.evaluate().await?;
            log::debug!(
                "early paths={paths} prepare_us={} probe_us={}",
                preparation.as_micros(),
                started.elapsed().as_micros()
            );
            Ok((page, pass, evidence))
        });
        Ok(())
    }

    pub(super) async fn completed(&mut self) -> Result<Completed> {
        if let Some(next) = self.pending.take() {
            return Ok(*next);
        }
        self.work.join_next().await.expect("active scan match")?
    }
    pub(super) async fn publish(
        &mut self,
        catalog: &mut SeedCatalog,
        done: Result<Completed>,
    ) -> Result<bool> {
        let (page, mut pass, mut evidence) = done?;
        if self.invalidated {
            log::debug!("early invalidated");
            return Ok(false);
        }
        let changed = catalog.publish_early(&mut pass, &mut evidence).await?;
        if evidence.has_winners() {
            self.pending = Some(Box::new((page, pass, evidence)));
        } else {
            page.acknowledge().await?;
        }
        Ok(changed)
    }
}
