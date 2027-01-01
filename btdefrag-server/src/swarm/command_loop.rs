// Seeding loop: single-threaded actor that owns all mutable seeding state.
//
// All mutation operations are received as Command messages via an mpsc channel.
// The actor owns the SeedCatalog (which in turn owns active_swarms,
// OwnDb, FileStore, TrackerClient, SwarmRoutes).
// Only reachable via the command channel.

use btdefrag_web_types::MatchStep;
use log::{info, warn};
use tokio::sync::mpsc;

use crate::db::own::{
    OwnDb,
    discovery::{PendingScan, Refresh},
    matching::{Rechecked, VerificationRead},
};
use crate::storage::scan::{ScanProgress, ScanResult, observe_ingest};
use crate::swarm::catalog::{
    SeedCatalog,
    scan_match::{Check, Evidence, Reconciliation, Snapshot},
};
use crate::swarm::commands::Command;
use crate::web::ScanTracker;
use crate::web::events::{EventTx, StateEvent};

mod attachments;
mod early;
mod manifests;

// Only proven no-ops may keep speculative evidence. Even a failed command
// may already have committed some changes before returning an error.
enum ScanEffect {
    Unchanged,
    Recheck,
    Seeding([u8; 20]),
    Detached([u8; 20], Vec<String>),
}

// Coalesce start/stop commands without losing shared-file changes.
// A long search must not accumulate an unbounded log of commands.
#[derive(Default)]
struct Overlap {
    library: bool,
    topics: std::collections::HashSet<[u8; 20]>,
}

impl Overlap {
    fn seeding(&mut self, topic: [u8; 20]) {
        if self.topics.len() < 256 {
            self.topics.insert(topic);
        } else if !self.topics.contains(&topic) {
            self.library = true;
        }
    }
}

enum ScanRequest {
    New {
        paths: Vec<String>,
        include_dotfiles: bool,
        fast: bool,
        include_paths: bool,
    },
    Resume(PendingScan),
}

pub struct SeedingLoop {
    #[cfg(test)]
    restore_gate: Option<tokio::sync::oneshot::Receiver<()>>,
    #[cfg(test)]
    final_only: bool,
    manifests: manifests::Manifests,
    attachments: attachments::Attachments,
    recovery: Option<(ScanTracker, Vec<PendingScan>)>,
    catalog: SeedCatalog,
    rx: mpsc::Receiver<Command>,
    event_tx: EventTx,
}

impl SeedingLoop {
    pub fn new(catalog: SeedCatalog, rx: mpsc::Receiver<Command>, event_tx: EventTx) -> Self {
        Self {
            #[cfg(test)]
            final_only: false,
            #[cfg(test)]
            restore_gate: None,
            manifests: Default::default(),
            attachments: Default::default(),
            recovery: None,
            catalog,
            rx,
            event_tx,
        }
    }

    /// Commit authenticated metadata independently of startup reconciliation,
    /// directory scans and local piece matching. Preserve FIFO for swarm mutations.
    pub async fn run(mut self) {
        // Snapshot the prior process's work before intake can admit a live command.
        match self.catalog.interrupted_matches().await {
            Ok(through) => self.manifests.recover_through = through,
            Err(e) => warn!("cannot inspect interrupted manifests: {e:#}"),
        }
        let admission = self.catalog.admission();
        let events = self.event_tx.clone();
        let (forward, rx) = mpsc::channel(self.rx.max_capacity());
        let mut incoming = std::mem::replace(&mut self.rx, rx);
        // Restoration owns the catalog, but pausing only needs the scan lease.
        let (startup_tx, startup_rx) = mpsc::channel(1);
        let startup = self.recovery.is_some().then_some(startup_rx);
        let intake = async move {
            while let Some(cmd) = incoming.recv().await {
                let cmd = if matches!(cmd, Command::StopScan { .. }) && !startup_tx.is_closed() {
                    match startup_tx.send(cmd).await {
                        Ok(()) => continue,
                        Err(e) => e.0,
                    }
                } else {
                    cmd
                };
                if let Command::RegisterMetainfo {
                    ref meta,
                    preferred_topic,
                    ref gate,
                    ..
                } = cmd
                {
                    let result = if !gate.try_begin_registration() {
                        Err(
                            crate::swarm::catalog::CatalogError::conflict("magnet cancelled")
                                .into(),
                        )
                    } else {
                        admission.publish(meta, preferred_topic).await
                    };
                    if let Err(e) = result {
                        if let Command::RegisterMetainfo { reply, .. } = cmd {
                            let _ = reply.send(Err(e));
                        }
                        continue;
                    }
                    let _ = events.send(StateEvent::DataChanged);
                }
                if forward.send(cmd).await.is_err() {
                    break;
                }
            }
        };
        tokio::join!(intake, self.run_catalog(startup));
    }

    /// Reserve the shared status before any API can admit another web scan.
    /// Server startup calls this even without an HTTP listener.
    pub async fn with_scan_recovery(
        mut self,
        db: &OwnDb,
        tracker: ScanTracker,
    ) -> anyhow::Result<Self> {
        let pending = db.interrupted_scans().await?;
        if let Some(first) = pending.first() {
            tracker
                .try_run(first.label(), Some(first.run_id()))
                .map_err(|_| anyhow::anyhow!("scan already active during startup"))?;
            self.recovery = Some((tracker, pending));
        }
        Ok(self)
    }

    /// Change only the specified interrupted run at the usual lease claim.
    /// No effect on paused, retired, or future requests.
    pub fn fast_scan_recovery(mut self, run_id: Option<i64>) -> Self {
        if let (Some(id), Some((_, pending))) = (run_id, &mut self.recovery)
            && let Some(run) = pending.iter_mut().find(|run| run.run_id() == id)
        {
            run.request_fast();
        }
        self
    }

    async fn resume_seeding(&mut self) {
        #[cfg(test)]
        if let Some(gate) = self.restore_gate.take() {
            let _ = gate.await;
        }
        if let Err(e) = self.catalog.resume_seeding().await {
            warn!("failed to resume seeding: {e}");
        }
        self.resume_manifest().await;
    }

    async fn run_catalog(mut self, mut startup: Option<mpsc::Receiver<Command>>) {
        if let Some((tracker, pending)) = self.recovery.take() {
            let mut requests = pending.into_iter().peekable();
            while let Some(request) = requests.next() {
                let (progress, rx) = mpsc::channel(64);
                let events = self.event_tx.clone();
                self.emit_event();
                let (result, ()) = tokio::join!(
                    self.run_scan(
                        ScanRequest::Resume(request),
                        progress,
                        startup.take().map(|rx| (rx, &tracker))
                    ),
                    tracker.clone().follow(rx, events)
                );
                if let Err(err) = &result {
                    warn!("scan recovery failed: {err:#}");
                }
                if let Some(next) = requests.peek() {
                    tracker.advance(next.label(), next.run_id());
                } else {
                    match &result {
                        Ok(scan) => tracker.finish_ok(scan),
                        Err(err) => tracker.interrupted(err),
                    }
                }
                self.emit_event();
            }
        } else {
            self.resume_seeding().await;
        }
        self.serve_commands().await;
    }

    async fn serve_commands(mut self) {
        // Let a bounded read release its permits while the actor handles a
        // command or a foreground scan. Drop the task on shutdown.
        let wake = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut checks = tokio::task::JoinSet::new();
        checks.spawn(self.catalog.background_check(wake.clone()));
        loop {
            let cmd = tokio::select! {
                Some(result) = checks.join_next(), if !self.rx.is_closed() => {
                    match result {
                        Ok((job, read)) => {
                            let confirmed = match read {
                                Ok(read) => self.scan_work(read.confirm(), None).await.map(|(proof,_)|proof),
                                Err(error) => Err(error),
                            };
                            if let Err(error) = self.catalog.publish_background((job,confirmed)).await {
                                warn!("background piece verification deferred: {error:#}");
                            }
                            self.emit_event();
                        }
                        Err(error) => warn!("background piece worker interrupted: {error:#}"),
                    }
                    checks.spawn(self.catalog.background_check(wake.clone()));
                    continue;
                }
                result = self.attachments.completed(), if self.attachments.running()=>{
                    self.complete_attach(result).await;
                    continue;
                }
                _=self.manifests.wakeup(),if self.manifests.waiting()&&!self.rx.is_closed()=>{
                    self.resume_manifest().await;
                    continue;
                }
                result = self.manifests.completed(), if self.manifests.running() => {
                    self.complete_manifest(result).await;
                    continue;
                }
                cmd=self.rx.recv(),if !self.rx.is_closed()||!self.rx.is_empty()=>{
                    let Some(cmd)=cmd else{continue;};
                    cmd
                }
                else => break,
            };
            let (request, progress_tx, reply) = match cmd {
                Command::StopScan {
                    action: crate::storage::scan::ScanStop::Cancel,
                    id,
                    lease,
                    reply,
                } => {
                    let _ = reply.send(self.catalog.cancel_saved_scan(id, lease).await);
                    continue;
                }
                Command::Scan {
                    paths,
                    include_dotfiles,
                    fast,
                    include_paths,
                    progress_tx,
                    reply,
                } => (
                    ScanRequest::New {
                        paths,
                        include_dotfiles,
                        fast,
                        include_paths,
                    },
                    progress_tx,
                    reply,
                ),
                Command::ResumeScan {
                    pending,
                    progress_tx,
                    reply,
                } => (ScanRequest::Resume(pending), progress_tx, reply),
                other => {
                    self.handle_command(other).await;
                    continue;
                }
            };
            let result = self.run_scan(request, progress_tx, None).await;
            wake.notify_one();
            if result.is_ok() {
                self.emit_event();
            }
            let _ = reply.send(result);
        }
        info!("seeding loop shutting down (channel closed)");
    }

    async fn run_scan(
        &mut self,
        request: ScanRequest,
        progress_tx: mpsc::Sender<ScanProgress>,
        startup: Option<(mpsc::Receiver<Command>, &ScanTracker)>,
    ) -> anyhow::Result<ScanResult> {
        let (notify, mut lease) = mpsc::channel(1);
        let scan = self.catalog.directory_scan().with_matching(notify);
        let mut early = early::Early::default();
        let (tx, mut batches) = mpsc::channel(1);
        let mut detached = Vec::new();
        let progress = progress_tx.clone();
        let mut work = tokio::task::JoinSet::new();
        work.spawn(async move {
            match request {
                ScanRequest::New {
                    paths,
                    include_dotfiles,
                    fast,
                    include_paths,
                } => {
                    scan.with_fast_matching(fast)
                        .run(&paths, include_dotfiles, &progress, Some(tx), include_paths)
                        .await
                }
                ScanRequest::Resume(pending) => scan.resume(pending, &progress, tx).await,
            }
        });
        // Additions can register while the catalog restores live swarms.
        // Only content changes require serialized withdrawal.
        if let Some((mut controls, tracker)) = startup {
            let restore = self.resume_seeding();
            tokio::pin!(restore);
            let mut restored = false;
            loop {
                tokio::select! {
                    _ = &mut restore, if !restored => {
                        // Drain any control that won the race with close.
                        controls.close();
                        restored=true;
                    }
                    Some(run) = lease.recv() => early.start(run),
                    command = controls.recv() => {
                        let Some(Command::StopScan {id,lease: expected,reply,action})=command else {
                            if !restored {restore.await;}
                            break;
                        };
                        if let Ok(run)=lease.try_recv(){early.start(run);}
                        let result=early.stop(id,expected,action).await;
                        if result.is_ok(){
                            work.abort_all();
                            tracker.stopped_during_startup(action);
                        }
                        let _=reply.send(result);
                    }
                }
            }
        }
        let mut registration = None;
        let mut first_match = true;
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(250));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let result = loop {
            if let Some(stop) = early.stopped() {
                // Dropping both JoinSets aborts registration and speculative
                // matching. The new lease already fences any detached work.
                return Err(stop.into());
            }
            if !early.busy()
                && let Some(done) = registration.take()
            {
                break done;
            }
            tokio::select! {
                Some(result) = work.join_next() => registration=Some(result??),
                Some(run)=lease.recv()=>{
                    #[cfg(test)]
                    if self.final_only {continue;}
                    early.start(run);
                }
                // A timer can probe an empty outbox just before the first
                // addition commits. Advance only that first useful turn.
                _=early.first_match(),if first_match && early.ready() && registration.is_none()=>{
                    first_match=false;
                    tick.reset();
                    early.schedule(&self.catalog);
                }
                _=tick.tick(),if early.ready() && registration.is_none()=>{
                    early.schedule(&self.catalog);
                }
                done=early.completed(),if early.busy()=>{
                    if matches!(done,Ok(early::Completed::Prepared(_))){first_match=false;}
                    self.publish_turn(&mut early,done,&mut detached).await;
                }
                Some(batch) = batches.recv() => {
                    batch.applying();
                    early.invalidate();
                    let result = observe_ingest("catalog.scan_edits", self.catalog.commit_scan_batch(batch.files)).await;
                    let _ = batch.reply.send(result);
                }
                result=self.attachments.completed(),if self.attachments.running()=>{
                    early.invalidate();
                    self.complete_attach(result).await;
                }
                _=self.manifests.wakeup(),if self.manifests.waiting()&&!self.rx.is_closed()=>{
                    self.resume_manifest().await;
                }
                result = self.manifests.completed(), if self.manifests.running() => {
                    early.invalidate();
                    self.complete_manifest(result).await;
                }
                Some(other) = self.rx.recv() => self.scan_command(other,&mut early,&mut detached).await,
            }
        };
        let mut pass = self
            .catalog
            .begin_reconciliation(result, &progress_tx)
            .await?;
        for (topic, paths) in detached {
            pass.detached(topic, paths);
        }
        let matched = self.match_scan(&mut pass).await;
        let activity = pass.activity.clone();
        let repairs = self.repair_memberships(&activity).await;
        activity.step(MatchStep::VerificationQueue);
        let mut pending = self.catalog.apply_scan(pass, matched, repairs);
        while let Some(refresh) = pending.next().await? {
            activity.update(|p| {
                p.step = if refresh.is_retry() {
                    p.retries += 1;
                    MatchStep::Retrying
                } else {
                    MatchStep::Verifying
                }
            });
            let outcome = self.refresh_scan_topic(&refresh, activity.clone()).await;
            pending.record(refresh, outcome).await?;
            activity.update(|p| {
                p.checks += 1;
                p.pieces_checked = 0;
                p.pieces_total = 0;
                p.step = MatchStep::VerificationQueue;
            });
            self.emit_event();
        }
        let result = pending.finish()?;
        activity.step(MatchStep::Finishing);
        result.reconciled().await
    }

    async fn publish_turn(
        &mut self,
        early: &mut early::Early,
        done: anyhow::Result<early::Completed>,
        detached: &mut Vec<([u8; 20], Vec<String>)>,
    ) {
        match early.publish(&mut self.catalog, done, detached).await {
            Ok(true) => self.emit_event(),
            Ok(false) => {}
            Err(e) => early.defer(e),
        }
        // A confirmation can complete immediately. Don't leave a queued command
        // competing with every topic in select!, or drain a hot queue forever.
        if early.busy()
            && let Ok(command) = self.rx.try_recv()
        {
            self.scan_command(command, early, detached).await;
        }
    }

    async fn scan_command(
        &mut self,
        other: Command,
        early: &mut early::Early,
        detached: &mut Vec<([u8; 20], Vec<String>)>,
    ) {
        if let Command::StopScan {
            id,
            lease,
            reply,
            action,
        } = other
        {
            let result = early.stop(id, lease, action).await;
            let _ = reply.send(result);
            return;
        }
        let stage = match &other {
            Command::AddTorrent { .. } => "catalog.scan_edits.blocked_by_add_torrent",
            Command::RegisterMetainfo { .. } => "catalog.scan_edits.blocked_by_registration",
            Command::AttachPaths { .. } => "catalog.scan_edits.blocked_by_attach",
            _ => "catalog.scan_edits.blocked_by_catalog_command",
        };
        match observe_ingest(stage, self.dispatch(other)).await {
            ScanEffect::Unchanged => {}
            ScanEffect::Recheck | ScanEffect::Seeding(_) => early.invalidate(),
            ScanEffect::Detached(topic, paths) => {
                early.invalidate();
                detached.push((topic, paths));
            }
        }
    }

    async fn refresh_scan_topic(
        &mut self,
        check: &Check,
        activity: crate::storage::scan::MatchActivity,
    ) -> anyhow::Result<VerificationRead> {
        let refresh = &check.refresh;
        let (checked, overlap) = self
            .scan_work(check.evaluate(&self.catalog, activity.clone()), None)
            .await?;
        self.finish_verification(refresh, checked, overlap, activity)
            .await
    }

    async fn finish_verification(
        &mut self,
        refresh: &Refresh,
        checked: Option<Rechecked>,
        overlap: Overlap,
        activity: crate::storage::scan::MatchActivity,
    ) -> anyhow::Result<VerificationRead> {
        let topic = refresh.topic;
        // Start the stamp pass only once the actor has accepted the read
        // result. A long command may have run since the last piece read.
        let (attempt, late) = match checked {
            Some(checked) => {
                let (confirmed, late) = self
                    .scan_work(async move { Ok(checked.confirm().await) }, None)
                    .await?;
                let result = match confirmed {
                    Ok(proof) => self.catalog.publish_check(refresh, Some(proof)).await,
                    Err(error) => Err(error),
                };
                (result, late)
            }
            None => (
                self.catalog.publish_check(refresh, None).await,
                Overlap::default(),
            ),
        };
        if let Err(error) = &attempt
            && (overlap.library
                || late.library
                || overlap.topics.contains(&topic)
                || late.topics.contains(&topic))
        {
            log::debug!("retrying overlapping scan verification: {error:#}");
            let (fresh, _) = self
                .scan_work(self.catalog.final_check(refresh, activity), None)
                .await?;
            let replacement = match fresh {
                Some(fresh) => Some(self.scan_work(fresh.confirm(), None).await?.0),
                None => None,
            };
            return self.catalog.publish_check(refresh, replacement).await;
        }
        attempt
    }

    async fn scan_work<T: Send + 'static>(
        &mut self,
        work_item: impl Future<Output = anyhow::Result<T>> + Send + 'static,
        mut pass: Option<&mut Reconciliation>,
    ) -> anyhow::Result<(T, Overlap)> {
        let mut work = tokio::task::JoinSet::new();
        work.spawn(work_item);
        let mut overlap = Overlap::default();
        let evidence = loop {
            tokio::select! {
                Some(done)=work.join_next()=>break done??,
                result=self.attachments.completed(),if self.attachments.running()=>{
                    self.complete_attach(result).await;
                    overlap.library=true;
                }
                _=self.manifests.wakeup(),if self.manifests.waiting()&&!self.rx.is_closed()=>{
                    self.resume_manifest().await;
                }
                result=self.manifests.completed(),if self.manifests.running()=>{
                    self.complete_manifest(result).await;
                    overlap.library=true;
                }
                Some(command)=self.rx.recv()=>{
                    match self.dispatch(command).await {
                        ScanEffect::Unchanged=>{},
                        ScanEffect::Seeding(topic)=>overlap.seeding(topic),
                        ScanEffect::Recheck=>overlap.library=true,
                        ScanEffect::Detached(topic,paths)=>{
                            overlap.library=true;
                            if let Some(pass)=pass.as_mut(){pass.detached(topic,paths);}
                        }
                    }
                }
            }
        };
        Ok((evidence, overlap))
    }

    // Finish each worker before retrying. Persistent churn must not spin
    // forever or retire a run with incomplete matching.
    async fn match_scan(&mut self, pass: &mut Reconciliation) -> anyhow::Result<()> {
        for attempt in 1..=4 {
            pass.activity.update(|p| {
                p.step = MatchStep::Snapshot;
                p.attempt = attempt;
                p.candidates_checked = 0;
                p.candidates_total = 0;
                p.active_probes = 0;
            });
            let (mut snapshot, changed) = self
                .scan_work(self.catalog.scan_snapshot(pass), Some(pass))
                .await?;
            if changed.library || snapshot.affected(&changed.topics) {
                continue;
            }
            if !self.relocate_scan(pass, &mut snapshot).await? {
                continue;
            }
            let Some(search) = self.catalog.prepare_snapshot(pass, snapshot)? else {
                return Ok(());
            };
            let (evidence, overlap) = self.scan_work(search.evaluate(), Some(pass)).await?;
            if evidence.affected(&overlap.topics) {
                continue;
            }
            let current = if overlap.library {
                pass.activity.step(MatchStep::Revalidating);
                self.revalidate_scan(pass, evidence).await?
            } else {
                Some(evidence)
            };
            if let Some(evidence) = current
                && self.bind_scan(pass, evidence).await?
            {
                return Ok(());
            }
        }
        anyhow::bail!("library kept changing during matching; retry scan")
    }

    async fn bind_scan(
        &mut self,
        pass: &mut Reconciliation,
        mut evidence: Evidence,
    ) -> anyhow::Result<bool> {
        pass.activity.step(MatchStep::Publishing);
        if let Some(update) = self.catalog.update_misses(&mut evidence) {
            let (cache, overlap) = self.scan_work(update, Some(pass)).await?;
            if overlap.library || evidence.affected(&overlap.topics) {
                return Ok(false);
            }
            self.catalog.accept_misses(cache);
        }
        let mut downgraded = std::collections::HashSet::new();
        for winner in evidence.bindings(pass) {
            pass.activity.step(MatchStep::Publishing);
            let (checked, overlap) = self.scan_work(winner.check(), Some(pass)).await?;
            // Previous commits remain durable; never publish the current
            // winner or the remaining suffix after a relevant mutation.
            if overlap.library || winner.affected(&overlap.topics) {
                return Ok(false);
            }
            winner
                .publish(&self.catalog, pass, checked, &mut downgraded)
                .await;
        }
        Ok(true)
    }

    async fn repair_memberships(
        &mut self,
        activity: &crate::storage::scan::MatchActivity,
    ) -> anyhow::Result<u64> {
        activity.step(MatchStep::Memberships);
        let mut next = Some(self.catalog.membership_repairs());
        let mut total = 0;
        while let Some(read) = next {
            // No matching remains. Each write rechecks current eligibility,
            // including pauses, removed paths and competing memberships.
            let (page, _) = self.scan_work(read.page(), None).await?;
            let Some(batch) = page else {
                break;
            };
            let (created, more) = batch.commit().await?;
            total += created;
            activity.update(|p| p.membership_pages += 1);
            next = more;
        }
        Ok(total)
    }

    async fn relocate_scan(
        &mut self,
        pass: &mut Reconciliation,
        snapshot: &mut Snapshot,
    ) -> anyhow::Result<bool> {
        while let Some(check) = snapshot.next_relocation(pass) {
            pass.activity.step(MatchStep::Relocating);
            let (checked, overlap) = self.scan_work(check, Some(pass)).await?;
            if overlap.library || snapshot.affected(&overlap.topics) {
                return Ok(false);
            }
            self.catalog.publish_relocation(pass, checked).await;
        }
        Ok(true)
    }

    async fn revalidate_scan(
        &mut self,
        pass: &mut Reconciliation,
        evidence: Evidence,
    ) -> anyhow::Result<Option<Evidence>> {
        if !self.catalog.views_current(pass, &evidence) {
            return Ok(None);
        }
        let (current, overlap) = self
            .scan_work(self.catalog.search_current(pass, evidence), Some(pass))
            .await?;
        // The comparison itself spans multiple queries. A late detach can
        // leave the same path registered, so also compare live exclusions.
        Ok(current.filter(|e| {
            !overlap.library && !e.affected(&overlap.topics) && self.catalog.views_current(pass, e)
        }))
    }

    fn emit_event(&self) {
        let _ = self.event_tx.send(StateEvent::DataChanged);
    }

    pub(super) async fn handle_command(&mut self, cmd: Command) {
        let _ = self.dispatch(cmd).await;
    }

    /// Return successful topic-local withdrawals so an overlapping scan
    /// cannot rediscover a path still registered for another torrent.
    async fn dispatch(&mut self, cmd: Command) -> ScanEffect {
        match cmd {
            Command::AddTorrent {
                torrent_path,
                data_directory,
                progress_tx,
                reply,
            } => match self.catalog.admit_upload(&torrent_path, &progress_tx).await {
                Ok(meta) => {
                    self.schedule_manifest(meta, data_directory, progress_tx, reply)
                        .await
                }
                Err(err) => {
                    let _ = reply.send(Err(err));
                }
            },

            Command::RegisterMetainfo {
                meta,
                data_directory,
                gate,
                reply,
                ..
            } => {
                if !gate.admitted() {
                    let _ = reply.send(Err(crate::swarm::catalog::CatalogError::conflict(
                        "magnet cancelled",
                    )
                    .into()));
                    return ScanEffect::Unchanged;
                }
                // Magnets have no upload progress consumer. Drop the receiver
                // before awaiting so a second progress send cannot block.
                let (progress, _) = mpsc::channel(1);
                self.schedule_manifest(*meta, data_directory, progress, reply)
                    .await;
            }

            Command::AttachPaths {
                info_hash,
                paths,
                reply,
            } => {
                self.schedule_attach(info_hash, paths, reply).await;
            }

            Command::DetachPaths {
                info_hash,
                paths,
                reply,
            } => {
                let result = match info_hash {
                    Some(ih) => self.catalog.detach_paths(&ih, &paths).await,
                    None => self.catalog.detach_all(&paths).await,
                };
                if result.is_ok() {
                    self.manifests.revoke_imports();
                    self.attachments.revoke();
                    self.emit_event();
                    let _ = reply.send(result);
                    return info_hash.map_or(ScanEffect::Recheck, |topic| {
                        ScanEffect::Detached(topic, paths)
                    });
                }
                let _ = reply.send(result);
            }

            Command::StartTorrent { info_hash, reply } => {
                let result = self.catalog.start_torrent(&info_hash).await;
                if result.is_ok()
                    || matches!(
                        result
                            .as_ref()
                            .err()
                            .and_then(|e| e.downcast_ref::<crate::swarm::catalog::CatalogError>()),
                        Some(crate::swarm::catalog::CatalogError::Conflict(_))
                    )
                {
                    self.emit_event();
                }
                let _ = reply.send(result);
                return ScanEffect::Seeding(info_hash);
            }

            Command::StopTorrent { info_hash, reply } => {
                let result = self.catalog.stop_torrent(&info_hash).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
                return ScanEffect::Seeding(info_hash);
            }

            Command::StopFile { disk_path, reply } => {
                let result = self.catalog.stop_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::ResumeFile { disk_path, reply } => {
                let result = self.catalog.resume_file(&disk_path).await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::RemoveFile { disk_path, reply } => {
                let result = self.catalog.remove_file(&disk_path).await;
                if result.is_ok() {
                    self.manifests.revoke_imports();
                    self.attachments.revoke();
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::UnregisterFile { file, reply } => {
                let result = self.catalog.unregister(file).await;
                if matches!(&result, Ok((false, _))) {
                    let _ = reply.send(result);
                    return ScanEffect::Unchanged;
                }
                if matches!(&result, Ok((true, _))) {
                    self.manifests.revoke_imports();
                    self.attachments.revoke();
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::StopScan { reply, .. } => {
                let _ = reply.send(Err(crate::swarm::catalog::CatalogError::conflict(
                    "Scan is no longer registering files.",
                )
                .into()));
                return ScanEffect::Unchanged;
            }
            Command::Scan { reply, .. } | Command::ResumeScan { reply, .. } => {
                let _ = reply.send(Err(anyhow::anyhow!("directory scan already running")));
                return ScanEffect::Unchanged;
            }

            Command::FillFile {
                target_path,
                source_info_hash,
                source_file_index,
                reply,
            } => {
                let result = self
                    .catalog
                    .fill_file(&target_path, &source_info_hash, source_file_index)
                    .await;
                if result.is_ok() {
                    self.emit_event();
                }
                let _ = reply.send(result);
            }

            Command::SeedPublished { topic, pieces } => {
                self.catalog.seed_published(topic, pieces).await;
                self.emit_event();
            }
        }
        ScanEffect::Recheck
    }
}

#[cfg(test)]
mod tests {
    mod attachment;
    mod early;
    mod matching;
    mod sharing;
    use super::*;
    use crate::swarm::commands::CommandQueue;
    use std::sync::Arc;
    use tokio::sync::oneshot;

    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use crate::swarm::inbound::SwarmRoutes;
    use crate::tracker::TrackerClient;

    #[tokio::test]
    async fn pause_recovery_while_seed_restoration_owns_catalog() -> anyhow::Result<()> {
        use crate::storage::scan::ScanStop;
        for action in [ScanStop::Pause, ScanStop::Cancel] {
            let tmp = tempfile::tempdir()?;
            let root = tmp.path().canonicalize()?;
            std::fs::write(root.join("new"), b"registered during restore")?;
            let db = OwnDb::connect_in_memory().await?;
            let run = db.discovery(&[root.display().to_string()], false).await?;
            let catalog = SeedCatalog::new(
                db.clone(),
                SwarmRoutes::default(),
                [1; 20],
                None,
                Arc::new(TrackerClient::new()),
            );
            let (tx, rx) = CommandQueue::channel(4);
            let (events, _) = tokio::sync::broadcast::channel(8);
            let tracker = ScanTracker::default();
            let mut actor = SeedingLoop::new(catalog, rx, events)
                .with_scan_recovery(&db, tracker.clone())
                .await?;
            let (release, gate) = oneshot::channel();
            actor.restore_gate = Some(gate);
            let task = tokio::spawn(actor.run());
            let limit = std::time::Duration::from_secs(5);
            let (id, lease) = tokio::time::timeout(limit, async {
                loop {
                    if let Some(status) = tracker.snapshot()
                        && status.files_registered == 1
                    {
                        let pipeline = status.pipeline.unwrap();
                        break (pipeline.run_id.unwrap(), pipeline.lease.unwrap());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await?;
            for expected in [run.lease(), lease] {
                let (reply, result) = oneshot::channel();
                tx.send(Command::StopScan {
                    action,
                    id,
                    lease: expected,
                    reply,
                })
                .await
                .unwrap();
                assert_eq!(
                    tokio::time::timeout(limit, result).await??.is_ok(),
                    expected == lease
                );
            }
            assert_eq!(tracker.snapshot().unwrap().phase, action.phase());
            assert!(db.interrupted_scans().await?.is_empty());
            let saved = db.unfinished_scans(None, None).await?.runs;
            match action {
                ScanStop::Pause => assert!(saved[0].paused),
                ScanStop::Cancel => assert!(saved.is_empty()),
            }
            release.send(()).unwrap();
            drop(tx);
            tokio::time::timeout(limit, task).await??;
            assert!(!tracker.snapshot().unwrap().active);
            assert_eq!(db.count_managed_files().await?, 1);
            assert_eq!(tracker.snapshot().unwrap().phase, action.phase());
        }
        Ok(())
    }

    /// Hold a real catalog command at its progress send, not with a slow disk
    /// or a timing-dependent large torrent. Several batches must finish hashing
    /// before the first registration can be acknowledged.
    #[tokio::test]
    async fn scan_during_blocked_catalog_command() -> anyhow::Result<()> {
        use crate::storage::scan::ScanProgress;
        use std::time::Duration;
        use tokio::time::timeout;

        let dir = tempfile::tempdir()?;
        let root = dir.path().join("library");
        std::fs::create_dir(&root)?;
        const COUNT: u64 = 97;
        for n in 0..COUNT {
            std::fs::write(root.join(n.to_string()), [n as u8; 32768])?;
        }
        let torrent = dir.path().join("example.torrent");
        std::fs::write(
            &torrent,
            b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrstee",
        )?;
        let catalog = SeedCatalog::new(
            crate::db::own::OwnDb::connect_in_memory().await?,
            SwarmRoutes::default(),
            [1; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, rx) = CommandQueue::channel(1);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let actor = tokio::spawn(SeedingLoop::new(catalog, rx, events).run_catalog(None));
        // Prevent even the first Walking notification until the actor takes AddTorrent.
        let (progress_tx, mut progress) = mpsc::channel(16);
        let gate = progress_tx.reserve_many(16).await.unwrap();
        let (reply, scan) = oneshot::channel();
        tx.send(Command::Scan {
            paths: vec![root.display().to_string()],
            include_dotfiles: false,
            fast: false,
            include_paths: false,
            progress_tx: progress_tx.clone(),
            reply,
        })
        .await
        .unwrap();
        let (add_tx, add_rx) = mpsc::channel(1);
        let (reply, mut added) = tx.manifest_reply().await;
        tx.send(Command::AddTorrent {
            torrent_path: torrent.display().to_string(),
            data_directory: None,
            progress_tx: add_tx,
            reply,
        })
        .await
        .unwrap();
        let limit = Duration::from_secs(5);
        // A control behind the upload must still reach the actor while the
        // only manifest slot is occupied and scan progress cannot drain.
        let (reply, removed) = oneshot::channel();
        tx.send(Command::UnregisterFile {
            file: crate::swarm::commands::FileRef::Id(999),
            reply,
        })
        .await
        .unwrap();
        assert!(!timeout(limit, removed).await???.0);
        drop(gate);
        timeout(limit, async {
            while let Some(event) = progress.recv().await {
                if let ScanProgress::Registering {
                    found,
                    registered,
                    rates,
                    ..
                } = event
                    && rates.hashed == COUNT * 32768
                    && registered == COUNT
                {
                    assert_eq!(found, COUNT);
                    return;
                }
            }
            panic!("scan closed before registering the backlog");
        })
        .await?;
        assert!(matches!(
            added.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(add_rx);
        timeout(limit, added).await???;
        assert_eq!(timeout(limit, scan).await???.files_registered, COUNT);
        drop(tx);
        timeout(limit, actor).await??;
        Ok(())
    }

    #[tokio::test]
    async fn registration_completes_while_scan_progress_is_backpressured() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("unrelated"), b"abc")?;
        let db = crate::db::own::OwnDb::connect_in_memory().await?;
        let catalog = SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [1; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (tx, rx) = CommandQueue::channel(4);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let actor = tokio::spawn(SeedingLoop::new(catalog, rx, events).run());
        let (progress_tx, mut progress) = mpsc::channel(1);
        let (reply, scan) = oneshot::channel();
        tx.send(Command::Scan {
            paths: vec![dir.path().display().to_string()],
            include_dotfiles: false,
            fast: false,
            include_paths: true,
            progress_tx,
            reply,
        })
        .await
        .unwrap();
        let meta = crate::torrent::Metainfo::restore(
            b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
            vec![],
            vec![],
        )?;
        let (reply, registered) = tx.manifest_reply().await;
        tx.send(Command::RegisterMetainfo {
            meta: Box::new(meta),
            data_directory: None,
            preferred_topic: None,
            gate: crate::swarm::commands::RegistrationGate::new(),
            reply,
        })
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), registered).await???;
        assert!(matches!(
            progress.recv().await,
            Some(crate::storage::scan::ScanProgress::Walking)
        ));
        drop(progress);
        let result = scan.await??;
        assert_eq!(result.files_registered, 1);
        assert_eq!(
            result.file_paths,
            vec![dir.path().join("unrelated").display().to_string()]
        );
        drop(tx);
        actor.await?;
        Ok(())
    }

    #[tokio::test]
    async fn start_torrent_conflict_emits_data_changed_event() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = crate::db::own::OwnDb::connect(&dir.path().join("loop.db"))
            .await
            .unwrap();
        let hash = [0x44u8; 20];
        db.upsert_torrent(
            &hash,
            "zero-pieces",
            16_384,
            100,
            &[],
            &[0; 20],
            0,
            None,
            None,
            TorrentVersion::V1Only,
        )
        .await
        .unwrap();
        db.update_torrent_state(&hash, crate::db::own::TorrentState::Stopped)
            .await
            .unwrap();

        let catalog = SeedCatalog::new(
            db,
            SwarmRoutes::default(),
            [0x11; 20],
            None,
            Arc::new(TrackerClient::new()),
        );
        let (_tx, rx) = mpsc::channel(4);
        let (event_tx, mut event_rx) = tokio::sync::broadcast::channel(8);
        let mut actor = SeedingLoop::new(catalog, rx, event_tx);

        let (reply_tx, reply_rx) = oneshot::channel();
        actor
            .handle_command(Command::StartTorrent {
                info_hash: hash,
                reply: reply_tx,
            })
            .await;

        let err = reply_rx.await.unwrap().unwrap_err();
        assert!(matches!(
            err.downcast_ref::<crate::swarm::catalog::CatalogError>(),
            Some(crate::swarm::catalog::CatalogError::Conflict(_))
        ));
        assert!(
            matches!(event_rx.try_recv(), Ok(StateEvent::DataChanged)),
            "expected DataChanged event after StartTorrent conflict"
        );
    }
}
