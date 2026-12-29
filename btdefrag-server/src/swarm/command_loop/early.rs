//! One bounded, speculative page while registration runs. The actor owns
//! publication, not probing. Any intervening mutation leaves the page queued.
use super::{Evidence, Reconciliation, SeedCatalog};
use crate::db::own::discovery::{Discovery, MatchPage};
use crate::swarm::catalog::scan_match::{ConfirmedTurn, EarlyInput};
use anyhow::Result;
use tokio::task::JoinSet;

type Probed = (MatchPage, Reconciliation, Evidence);

pub(super) enum Completed {
    Idle,
    Prepared(Box<EarlyInput>),
    Probed(Box<Probed>),
    Confirmed(Box<(MatchPage, Reconciliation, ConfirmedTurn)>),
}

#[derive(Default)]
pub(super) struct Early {
    run: Option<Discovery>,
    work: JoinSet<Result<Completed>>,
    invalidated: bool,
    deferred: bool,
    stopped: Option<crate::storage::scan::ScanStop>,
}

impl Early {
    pub(super) fn start(&mut self, run: Discovery) {
        self.run = Some(run)
    }
    pub(super) fn busy(&self) -> bool {
        !self.work.is_empty()
    }
    pub(super) fn ready(&self) -> bool {
        !self.deferred && self.stopped.is_none() && self.run.is_some() && !self.busy()
    }
    pub(super) fn first_match(&self) -> impl Future<Output = ()> + use<> {
        let run = self.run.clone();
        async move {
            if let Some(run) = run {
                run.first_match().await;
            }
        }
    }
    pub(super) fn invalidate(&mut self) {
        self.invalidated = true;
    }
    pub(super) fn defer(&mut self, error: anyhow::Error) {
        log::warn!("early matching deferred to final scan reconciliation: {error:#}");
        self.deferred = true;
    }

    pub(super) async fn stop(
        &mut self,
        id: i64,
        lease: i64,
        action: crate::storage::scan::ScanStop,
    ) -> Result<()> {
        if let Some(run) = &self.run
            && match action {
                crate::storage::scan::ScanStop::Pause => run.pause(id, lease).await?,
                crate::storage::scan::ScanStop::Cancel => run.cancel(id, lease).await?,
            }
        {
            self.stopped = Some(action);
            return Ok(());
        }
        Err(crate::swarm::catalog::CatalogError::conflict(
            "Scan changed or lacks a recoverable root checkpoint.",
        )
        .into())
    }

    pub(super) fn stopped(&self) -> Option<crate::storage::scan::ScanStop> {
        self.stopped
    }

    pub(super) fn schedule(&mut self, catalog: &SeedCatalog) {
        let Some(run) = self.run.clone() else {
            return;
        };
        debug_assert!(!self.busy());
        self.invalidated = false;
        let input = catalog.early_input(run);
        self.work.spawn(async move {
            Ok(match input.await? {
                None => Completed::Idle,
                Some(input) => Completed::Prepared(Box::new(input)),
            })
        });
    }

    fn confirm(&mut self, (page, pass, evidence): Probed) {
        self.work.spawn(async move {
            let turn = evidence.confirm_topic().await?;
            Ok(Completed::Confirmed(Box::new((page, pass, turn))))
        });
    }

    pub(super) async fn completed(&mut self) -> Result<Completed> {
        self.work.join_next().await.expect("active scan match")?
    }
    pub(super) async fn publish(
        &mut self,
        catalog: &mut SeedCatalog,
        done: Result<Completed>,
        detached: &[([u8; 20], Vec<String>)],
    ) -> Result<bool> {
        if self.invalidated {
            if let Err(error) = done {
                log::debug!("early invalidated during check: {error:#}");
            } else {
                log::debug!("early invalidated");
            }
            return Ok(false);
        }
        let (page, mut pass, turn) = match done? {
            Completed::Idle => return Ok(false),
            Completed::Prepared(input) => {
                let EarlyInput {
                    page,
                    mut pass,
                    snapshot,
                    paths,
                    started,
                } = *input;
                for (topic, paths) in detached {
                    pass.detached(*topic, paths.iter().cloned());
                }
                // Early snapshots contain unbound slots only. The actor
                // supplies live swarm state after validating the read turn.
                let Some(search) = catalog.prepare_snapshot(&mut pass, snapshot)? else {
                    page.acknowledge().await?;
                    return Ok(false);
                };
                let preparation = started.elapsed();
                self.work.spawn(async move {
                    let started = std::time::Instant::now();
                    let evidence = search.evaluate().await?;
                    log::debug!(
                        "early paths={paths} prepare_us={} probe_us={}",
                        preparation.as_micros(),
                        started.elapsed().as_micros()
                    );
                    Ok(Completed::Probed(Box::new((page, pass, evidence))))
                });
                return Ok(false);
            }
            Completed::Probed(done) => {
                self.confirm(*done);
                return Ok(false);
            }
            Completed::Confirmed(done) => *done,
        };
        let (changed, evidence) = catalog.publish_early(&mut pass, turn).await?;
        if evidence.has_winners() {
            self.confirm((page, pass, evidence));
        } else {
            page.acknowledge().await?;
        }
        Ok(changed)
    }
}
