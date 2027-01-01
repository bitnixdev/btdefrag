use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use anyhow::{Context, Result};
mod hashing;
mod timing;
pub(crate) use hashing::ScanHashes;
use sha2::{Digest, Sha256};
pub(crate) use timing::RegistrationSample;

use crate::bep::bep_0052::merkle::StreamingMerkleRoot;
use crate::db::own::{
    DedupGroup, OwnDb,
    discovery::{Claim, Digest as ScanDigest, Observation, Receipt},
};

/// Result of registering a single file.
pub enum RegisterResult {
    /// File was newly registered with the given file_id.
    Registered(i64),
    /// File was already known (inode match), location refreshed.
    AlreadyKnown(i64),
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, sqlx::FromRow, serde::Serialize)]
pub(crate) struct Stamp {
    pub(crate) size: i64,
    pub(crate) inode: i64,
    pub(crate) device: i64,
    pub(crate) mtime: i64,
}

impl Stamp {
    pub(crate) async fn matches(self, path: &str) -> bool {
        tokio::fs::symlink_metadata(path)
            .await
            .is_ok_and(|m| m.is_file() && Self::from(&m) == self)
    }
}

impl From<&std::fs::Metadata> for Stamp {
    fn from(m: &std::fs::Metadata) -> Self {
        Self {
            size: m.len() as i64,
            inode: m.ino() as i64,
            device: m.dev() as i64,
            mtime: metadata_mtime_ns(m),
        }
    }
}

#[derive(Default)]
pub(crate) struct EditPaths {
    guarded: std::collections::HashSet<String>,
    displaced: std::collections::HashSet<String>,
}

#[derive(Clone, Copy)]
enum EditSource<'a> {
    Receipt(&'a std::collections::HashSet<String>),
    Attachment,
}

/// Distinguish a failed publication check from an intentionally revoked
/// claim. Only the former needs another preparation pass.
#[derive(Debug)]
pub(super) struct RetryRegistration {
    claim: Claim,
    path: String,
    observed: Option<Stamp>,
}

impl std::fmt::Display for RetryRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "registration needs replay: {}", self.path)
    }
}

enum Identity {
    Known(i64),
    Hashed(ScanDigest),
    Shared(ScanDigest),
    Restored(ScanDigest),
}

pub(crate) struct PreparedFile {
    pub(crate) path: String,
    stamp: Stamp,
    identity: Identity,
    claim: Option<Claim>,
}

impl PreparedFile {
    pub(super) fn from_receipt(mut receipt: Receipt) -> Result<Self> {
        let identity = match receipt.known_id {
            Some(id) => Identity::Known(id),
            None if receipt.hashed => Identity::Hashed(receipt.digest()?),
            None => Identity::Restored(receipt.digest()?),
        };
        Ok(Self {
            path: receipt.canonical,
            stamp: receipt.stamp,
            identity,
            claim: Some(receipt.claim),
        })
    }

    pub(crate) fn hashed_bytes(&self) -> u64 {
        if matches!(self.identity, Identity::Hashed(..)) {
            self.stamp.size as u64
        } else {
            0
        }
    }
}

pub(crate) struct Registration {
    pub(crate) path: String,
    pub(crate) result: RegisterResult,
    pub(crate) edited: Vec<String>,
}

/// The staging task can only revoke offers. It never owns swarm lifetimes
/// or publishes new availability.
pub(crate) trait ScanWithdrawals: Send + Sync {
    fn withdraw(&self, paths: &std::collections::HashSet<String>);
}

/// Content-addressed file store backed by the own database.
#[derive(Clone)]
pub struct FileStore {
    db: OwnDb,
    withdrawals: Option<std::sync::Arc<dyn ScanWithdrawals>>,
    report: std::sync::Arc<dyn Fn(RegistrationSample) + Send + Sync>,
}

impl FileStore {
    pub fn new(db: OwnDb) -> Self {
        Self {
            db,
            withdrawals: None,
            report: std::sync::Arc::new(RegistrationSample::log),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_report(
        self,
        report: impl Fn(RegistrationSample) + Send + Sync + 'static,
    ) -> Self {
        Self {
            report: std::sync::Arc::new(report),
            ..self
        }
    }

    pub(crate) fn with_withdrawals(self, withdrawals: std::sync::Arc<dyn ScanWithdrawals>) -> Self {
        Self {
            withdrawals: Some(withdrawals),
            ..self
        }
    }

    pub(super) async fn restore_withdrawals(
        &self,
        run: &crate::db::own::discovery::Discovery,
    ) -> Result<()> {
        run.restore_withdrawals(self.withdrawals.as_deref()).await
    }

    pub(super) async fn discover(
        &self,
        paths: &[String],
        include_dotfiles: bool,
        fast: bool,
    ) -> Result<crate::db::own::discovery::Discovery> {
        self.db
            .discovery_with_mode(paths, include_dotfiles, fast)
            .await
    }

    /// Register a file: stat it, check if its inode+size+mtime is already known
    /// (skip hashing if so), otherwise compute SHA-256 and upsert managed_file + file_location.
    pub async fn register_file(&self, path: &Path) -> Result<RegisterResult> {
        let (result, _) = self.register_file_tracking(path).await?;
        Ok(result)
    }

    /// Like `register_file`, and also returns any paths (including hardlink
    /// aliases sharing the modified inode) whose content identity changed.
    pub async fn register_file_tracking(
        &self,
        path: &Path,
    ) -> Result<(RegisterResult, Vec<String>)> {
        let prepared = self.prepare(path, None).await?;
        let mut rows = self.commit_batch(vec![prepared]).await?;
        let row = rows.pop().context("missing file registration")??;
        Ok((row.result, row.edited))
    }

    /// Unlike an explicit import, a managed match may refresh a location
    /// but must never recreate one that disappeared while checking pieces.
    pub(crate) async fn refresh_match(
        &self,
        attempt: &crate::db::own::matching::Attempt,
        index: i32,
        path: &str,
        expected: Option<i64>,
    ) -> Result<(crate::db::own::matching::Binding, Vec<String>)> {
        let file = self.prepare(Path::new(path), None).await?;
        anyhow::ensure!(file.path == path, "match path redirected");
        let stamp = file.stamp;
        let mut tx = self.db.begin_scan_batch().await?;
        attempt.check(&mut tx, path, expected).await?;
        let (mut rows, _) = self.register(&mut tx, vec![file]).await?;
        let row = rows.pop().context("missing candidate registration")??;
        let id = match row.result {
            RegisterResult::Registered(id) | RegisterResult::AlreadyKnown(id) => id,
        };
        let binding =
            crate::db::own::matching::Binding::capture(&mut tx, index, id, row.path, stamp).await?;
        tx.commit().await?;
        Ok((binding, row.edited))
    }

    pub(crate) async fn prepare(
        &self,
        path: &Path,
        scan: Option<std::sync::Arc<ScanHashes>>,
    ) -> Result<PreparedFile> {
        self.prepare_observed(path, scan, None).await
    }

    pub(crate) async fn prepare_observed(
        &self,
        path: &Path,
        scan: Option<std::sync::Arc<ScanHashes>>,
        observation: Option<Observation>,
    ) -> Result<PreparedFile> {
        // A walker names a directory entry, not just an inode. Resolving
        // the entire path concurrently can substitute a different hardlink
        // on macOS. Resolve directory symlinks but keep the observed leaf.
        let canonical = if observation.is_some() || scan.is_some() {
            let absolute = std::path::absolute(path)?;
            let parent = absolute.parent().context("scan file without parent")?;
            let name = absolute.file_name().context("scan file without name")?;
            tokio::fs::canonicalize(parent)
                .await
                .with_context(|| format!("canonicalize failed: {}", parent.display()))?
                .join(name)
        } else {
            tokio::fs::canonicalize(path)
                .await
                .with_context(|| format!("canonicalize failed: {}", path.display()))?
        };
        let path = canonical.to_str().context("non-UTF-8 path")?.to_owned();
        let meta = tokio::fs::symlink_metadata(&canonical).await?;
        anyhow::ensure!(meta.is_file(), "not a regular file: {path}");
        let stamp = Stamp::from(&meta);
        let (claim, restored) = match observation {
            Some(observed) => {
                let (claim, digest) = observed.validate(&self.db, &stamp, &path).await?;
                (Some(claim), digest)
            }
            None => (None, None),
        };
        let identity = if let Some(id) = self
            .db
            .find_verified_location_by_inode(stamp.inode, stamp.device, stamp.size, stamp.mtime)
            .await?
        {
            Identity::Known(id)
        } else if let Some(digest) = restored {
            Identity::Restored(digest)
        } else {
            Identity::hash(canonical, stamp, &meta, scan).await?
        };
        Ok(PreparedFile {
            path,
            stamp,
            identity,
            claim,
        })
    }

    /// Mark each registration ready in the same transaction as its digest.
    /// Downstream latency must not occupy a hash slot.
    pub(crate) async fn stage(
        &self,
        files: &[PreparedFile],
    ) -> Result<std::ops::RangeInclusive<i64>> {
        let mut digests = Vec::with_capacity(files.len());
        let mut receipts = Vec::with_capacity(files.len());
        for file in files {
            let claim = file
                .claim
                .as_ref()
                .context("scan file without observation")?;
            let known = match &file.identity {
                Identity::Hashed(digest) | Identity::Shared(digest) => {
                    digests.push((claim, file.path.as_str(), digest));
                    None
                }
                Identity::Restored(_) => None,
                Identity::Known(id) => Some(*id),
            };
            receipts.push((
                claim,
                file.path.as_str(),
                known,
                matches!(file.identity, Identity::Hashed(_)),
                file.stamp,
            ));
        }
        let timing_page = timing::Page::new("staging", files.len(), None);
        let mut conn = self.db.scan_writer().await?;
        let (mut tx, write) = timing_page.begin(&mut conn).await?;
        Claim::stage(&mut tx, &digests).await?;
        let range = Receipt::publish(&mut tx, &receipts).await?;
        let paths = Receipt::withdrawals(&mut tx, &range).await?;
        let sample = write.commit(tx).await?;
        drop(conn);
        if !paths.is_empty()
            && let Some(live) = &self.withdrawals
        {
            live.withdraw(&paths);
        }
        (self.report)(sample);
        Ok(range)
    }

    /// Return a sparse range of edits for the catalog. An unrelated addition
    /// never waits for a live withdrawal or a torrent match.
    pub(super) async fn commit_additions(
        &self,
        page: Vec<Receipt>,
        step: &tokio::sync::watch::Sender<btdefrag_web_types::AdditionStep>,
    ) -> Result<(
        Vec<Result<Registration>>,
        Option<std::ops::RangeInclusive<i64>>,
        u64,
        bool,
    )> {
        let timing_page = timing::Page::new(
            "registration",
            page.len(),
            page.iter().filter_map(|r| r.claim.staged_at_us).min(),
        );
        use btdefrag_web_types::AdditionStep;
        step.send_replace(AdditionStep::WaitingForWriter);
        let mut conn = self.db.scan_writer().await?;
        step.send_replace(AdditionStep::OpeningTransaction);
        let (mut tx, write) = timing_page.begin(&mut conn).await?;
        step.send_replace(AdditionStep::Registering);
        let taken = Receipt::take_additions(&mut tx, &page).await?;
        let mut deferred = None;
        let mut rows = Vec::new();
        let mut files = Vec::with_capacity(taken.len());
        let mut bytes = 0u64;
        for receipt in page {
            if !taken.contains(&receipt.id) {
                let range = deferred.get_or_insert(receipt.id..=receipt.id);
                *range = *range.start()..=receipt.id;
                continue;
            }
            bytes += u64::try_from(receipt.observed_size)?;
            match PreparedFile::from_receipt(receipt) {
                Ok(file) => files.push(file),
                Err(error) => rows.push(Err(error)),
            }
        }
        let (added, queued) = self.register(&mut tx, files).await?;
        rows.extend(added);
        anyhow::ensure!(
            rows.iter().flatten().all(|row| row.edited.is_empty()),
            "registration requires catalog withdrawal"
        );
        let mut withdrawn = std::collections::HashSet::new();
        for retry in rows
            .iter()
            .filter_map(|row| row.as_ref().err()?.downcast_ref::<RetryRegistration>())
        {
            withdrawn.extend(
                Receipt::retry_registration(&mut tx, &retry.claim, &retry.path, retry.observed)
                    .await?,
            );
        }
        let sample = write.commit(tx).await?;
        drop(conn);
        if !withdrawn.is_empty()
            && let Some(live) = &self.withdrawals
        {
            live.withdraw(&withdrawn);
        }
        (self.report)(sample);
        Ok((rows, deferred, bytes, queued))
    }

    /// Avoid withdrawing unchanged active paths or treating them as
    /// unavailable alternate copies during an explicit directory import.
    pub(crate) async fn import_edits(
        &self,
        files: &[PreparedFile],
    ) -> Result<std::collections::HashSet<String>> {
        let paths = files
            .iter()
            .map(|f| (f.path.as_str(), f.stamp.inode, f.stamp.device))
            .collect::<Vec<_>>();
        let mut guarded = std::collections::HashSet::new();
        for (n, path, id, digest) in self.db.import_identities(&paths).await? {
            let file = &files[n];
            let same = match &file.identity {
                Identity::Known(expected) => id == *expected,
                Identity::Hashed(d) | Identity::Shared(d) | Identity::Restored(d) => {
                    digest.as_slice() == d.sha
                }
            };
            if !same {
                guarded.insert(path);
                guarded.insert(file.path.clone());
            }
        }
        Ok(guarded)
    }

    pub(crate) async fn edit_paths(&self, files: &[PreparedFile]) -> Result<EditPaths> {
        let mut paths = std::collections::HashSet::new();
        let mut displaced = std::collections::HashSet::new();
        for file in files {
            paths.insert(file.path.clone());
            if let Some(claim) = &file.claim {
                displaced.extend(claim.displaced_paths(&self.db).await?);
            }
            paths.extend(
                self.db
                    .edit_aliases(file.stamp.inode, file.stamp.device)
                    .await?,
            );
        }
        paths.extend(displaced.iter().cloned());
        Ok(EditPaths {
            guarded: paths,
            displaced,
        })
    }

    /// One durable boundary for receipt consumption, identity changes, binding
    /// repair, and piece withdrawal. Never commit a newly discovered alias
    /// that was not covered by the live read gate.
    pub(crate) async fn commit_edits(
        &self,
        files: Vec<PreparedFile>,
        paths: &EditPaths,
    ) -> Result<(Vec<Result<Registration>>, Vec<[u8; 20]>)> {
        self.commit_guarded(files, &paths.guarded, EditSource::Receipt(&paths.displaced))
            .await
    }

    pub(crate) async fn commit_import(
        &self,
        files: Vec<PreparedFile>,
        guarded: &std::collections::HashSet<String>,
    ) -> Result<(Vec<Result<Registration>>, Vec<[u8; 20]>)> {
        self.commit_guarded(files, guarded, EditSource::Attachment)
            .await
    }

    async fn commit_guarded(
        &self,
        files: Vec<PreparedFile>,
        guarded: &std::collections::HashSet<String>,
        source: EditSource<'_>,
    ) -> Result<(Vec<Result<Registration>>, Vec<[u8; 20]>)> {
        let timing_page = timing::Page::new(
            match source {
                EditSource::Receipt(_) => "edits",
                EditSource::Attachment => "attachment",
            },
            files.len(),
            files
                .iter()
                .filter_map(|file| file.claim.as_ref()?.staged_at_us)
                .min(),
        );
        let paths = guarded.iter().cloned().collect::<Vec<_>>();
        // A different inode at the scanned name says nothing about
        // the old siblings. Give those bindings a chance to prove their
        // original content, without allowing ordinary edits to self-certify.
        let (proofs, remaining) = match source {
            EditSource::Receipt(displaced) => {
                let run = files
                    .first()
                    .and_then(|f| f.claim.as_ref())
                    .context("missing edit claim")?
                    .run_id;
                anyhow::ensure!(
                    files
                        .iter()
                        .all(|file| file.claim.as_ref().is_some_and(|claim| claim.run_id == run)),
                    "mixed scan runs"
                );
                let remaining = if displaced.is_empty() {
                    None
                } else {
                    let siblings = displaced.iter().cloned().collect::<Vec<_>>();
                    Some(self.db.verify_remaining(&siblings, run).await?)
                };
                (
                    self.db.verify_scan_alternates(&paths, run).await?,
                    remaining,
                )
            }
            EditSource::Attachment => (self.db.verify_alternates(&paths).await?, None),
        };
        let mut conn = self.db.scan_writer().await?;
        let (mut tx, write) = timing_page.begin(&mut conn).await?;
        let mut edited = Vec::new();
        let mut displaced = std::collections::HashSet::new();
        for file in &files {
            match (source, &file.claim) {
                (EditSource::Receipt(_), Some(claim)) => {
                    displaced.extend(claim.consume_edit(&mut tx).await?)
                }
                (EditSource::Attachment, None) => {}
                _ => anyhow::bail!("edit claim does not match registration source"),
            }
        }
        if let EditSource::Receipt(expected) = source {
            anyhow::ensure!(
                &displaced == expected,
                "displaced hardlinks changed during scan edit"
            );
        }
        // A rejected edit must not consume its receipt or leave old piece
        // credit behind an apparently successful registration.
        let mut rows = Vec::with_capacity(files.len());
        let guard = match source {
            EditSource::Receipt(_) => Some(guarded),
            EditSource::Attachment => None,
        };
        let (registered, _) = self.register_guarded(&mut tx, files, guard).await?;
        for result in registered {
            match result {
                Ok(mut row) => {
                    edited.append(&mut row.edited);
                    rows.push(Ok(row));
                }
                // A stale page containing an edit cannot reopen a masked
                // alias. Only additive imports may skip a missing sibling.
                Err(error) if matches!(source, EditSource::Attachment) && guarded.is_empty() => {
                    rows.push(Err(error));
                }
                Err(error) => return Err(error),
            }
        }
        anyhow::ensure!(
            edited.iter().all(|path| guarded.contains(path)),
            "hardlink set changed during scan edit"
        );
        let mut topics = OwnDb::invalidate_edits_in(&mut tx, &edited, &proofs).await?;
        if let Some(remaining) = remaining {
            // Other files in this same page may already have replaced
            // a displaced binding. Their ordinary edit takes precedence.
            for path in &edited {
                displaced.remove(path);
            }
            let siblings = displaced.into_iter().collect::<Vec<_>>();
            topics.extend(OwnDb::invalidate_edits_in(&mut tx, &siblings, &remaining).await?);
            edited.extend(siblings);
        }
        let changed = edited.iter().collect::<std::collections::HashSet<_>>();
        let revalidated = paths
            .into_iter()
            .filter(|p| !changed.contains(p))
            .collect::<Vec<_>>();
        if !revalidated.is_empty() {
            topics.extend(OwnDb::revalidated_topics(&mut tx, &revalidated).await?);
        }
        let sample = write.commit(tx).await?;
        drop(conn);
        (self.report)(sample);
        Ok((rows, topics))
    }

    pub(crate) async fn commit_batch(
        &self,
        files: Vec<PreparedFile>,
    ) -> Result<Vec<Result<Registration>>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        // Hashes can wait behind another catalog command. Never publish stale evidence.
        use crate::storage::scan::observe_ingest;
        let mut tx = observe_ingest("registration.begin", self.db.begin_scan_batch()).await?;
        let (rows, _) = self.register(&mut tx, files).await?;
        observe_ingest("registration.commit", tx.commit()).await?;
        Ok(rows)
    }

    /// Close live views when the check fails, before any subsequent SQL
    /// can abort the page. A rollback leaves the original staged receipt
    /// for the next view publication to check.
    async fn rejected(
        &self,
        tx: &mut sqlx::SqliteConnection,
        claim: Option<Claim>,
        path: String,
        observed: Option<Stamp>,
        error: anyhow::Error,
    ) -> Result<anyhow::Error> {
        let Some(claim) = claim else { return Ok(error) };
        if let Some(live) = &self.withdrawals {
            let mut paths = std::collections::HashSet::from([path.clone()]);
            if let Some(stamp) = observed {
                paths.extend(OwnDb::aliases_in(&mut *tx, stamp.inode, stamp.device).await?);
            }
            live.withdraw(&paths);
        }
        Ok(error.context(RetryRegistration {
            claim,
            path,
            observed,
        }))
    }

    async fn register(
        &self,
        tx: &mut sqlx::SqliteConnection,
        files: Vec<PreparedFile>,
    ) -> Result<(Vec<Result<Registration>>, bool)> {
        self.register_guarded(tx, files, None).await
    }

    async fn register_guarded(
        &self,
        tx: &mut sqlx::SqliteConnection,
        files: Vec<PreparedFile>,
        guard: Option<&std::collections::HashSet<String>>,
    ) -> Result<(Vec<Result<Registration>>, bool)> {
        let mut rows = Vec::with_capacity(files.len());
        let mut matching = Vec::new();
        let started = std::time::Instant::now();
        // The writer excludes other mutations. These upserts never delete
        // locations or change scan generations, leases or exclusions. Keep
        // filesystem stamps and cached inode checks at each individual write.
        let claims = files
            .iter()
            .enumerate()
            .filter_map(|(slot, file)| Some((slot, file.claim.as_ref()?, file.path.as_str())))
            .collect::<Vec<_>>();
        let revoked = Claim::revoked(tx, &claims).await?;
        // Staging already masked the durable withdrawals. Only extend
        // that gate to the preflight aliases after consuming every receipt
        // and validating the whole page under this writer. A stale page
        // must not revoke a newer, independently verified live view.
        if let Some(paths) = guard {
            anyhow::ensure!(
                revoked.is_empty(),
                "scan observation superseded or detached"
            );
            if let Some(live) = &self.withdrawals {
                live.withdraw(paths);
            }
        }
        for (slot, file) in files.into_iter().enumerate() {
            let PreparedFile {
                path,
                stamp,
                identity,
                claim,
            } = file;
            if revoked.contains(&slot) {
                rows.push(Err(anyhow::anyhow!(
                    "scan observation superseded or detached: {path}"
                )));
                continue;
            }
            match tokio::fs::symlink_metadata(&path).await {
                Ok(m) if m.is_file() && Stamp::from(&m) == stamp => {}
                Ok(m) => {
                    let error = anyhow::anyhow!("file changed before registration: {path}");
                    rows.push(Err(self
                        .rejected(tx, claim, path, m.is_file().then(|| Stamp::from(&m)), error)
                        .await?));
                    continue;
                }
                Err(err) => {
                    let error = anyhow::Error::new(err)
                        .context(format!("check file before registration: {path}"));
                    rows.push(Err(self.rejected(tx, claim, path, None, error).await?));
                    continue;
                }
            }
            let (id, result) = match identity {
                Identity::Known(id) => {
                    // Detach or an edit may have retired the observed identity
                    // while this batch waited for the catalog.
                    if OwnDb::verified_inode(tx, stamp.inode, stamp.device, stamp.size, stamp.mtime)
                        .await?
                        != Some(id)
                    {
                        let error =
                            anyhow::anyhow!("cached identity changed before registration: {path}");
                        rows.push(Err(self
                            .rejected(tx, claim, path, Some(stamp), error)
                            .await?));
                        continue;
                    }
                    (id, RegisterResult::AlreadyKnown(id))
                }
                Identity::Hashed(ScanDigest { sha, root })
                | Identity::Shared(ScanDigest { sha, root })
                | Identity::Restored(ScanDigest { sha, root }) => {
                    let id = OwnDb::store_digest(
                        tx,
                        &sha,
                        stamp.size,
                        root.as_ref().map(|r| r.as_slice()),
                    )
                    .await?;
                    (id, RegisterResult::Registered(id))
                }
            };
            let edited =
                OwnDb::store_location(tx, id, &path, stamp.inode, stamp.device, Some(stamp.mtime))
                    .await?;
            if let Some(claim) = claim {
                matching.push((claim, path.clone(), id, stamp.size));
            }
            rows.push(Ok(Registration {
                path,
                result,
                edited,
            }));
        }
        let accepted = matching
            .iter()
            .map(|(claim, path, id, size)| (claim, path.as_str(), *id, *size))
            .collect::<Vec<_>>();
        let queued = Claim::enqueue_matches(tx, &accepted).await?;
        log::debug!(
            "ingest registration rows={} transaction_us={}",
            rows.len(),
            started.elapsed().as_micros()
        );
        Ok((rows, queued))
    }

    /// Count how many of the given managed file IDs are paused from sharing.
    pub(crate) async fn count_paused(
        &self,
        seen: &std::collections::BTreeMap<i64, String>,
    ) -> Result<u64> {
        self.db.count_paused_files(seen).await
    }

    /// Check if a path is already registered with matching size and mtime.
    pub async fn is_registered(&self, path: &Path) -> Result<bool> {
        let meta = tokio::fs::metadata(path).await?;
        let size = meta.len() as i64;
        let inode = meta.ino() as i64;
        let device = meta.dev() as i64;
        let mtime_ns = metadata_mtime_ns(&meta);
        Ok(self
            .db
            .find_verified_location_by_inode(inode, device, size, mtime_ns)
            .await?
            .is_some())
    }

    /// Find groups of files eligible for hardlink deduplication.
    pub async fn find_dedup_candidates(&self) -> Result<Vec<DedupGroup>> {
        self.db.find_hardlink_candidates().await
    }

    pub async fn relocate(
        &self,
        file_id: i64,
        path: &str,
        inode: i64,
        device: i64,
        mtime_ns: Option<i64>,
    ) -> Result<()> {
        let _ = self
            .db
            .upsert_file_location_with_mtime(file_id, path, inode, device, mtime_ns)
            .await?;
        Ok(())
    }
}

pub(crate) fn metadata_mtime_ns(meta: &std::fs::Metadata) -> i64 {
    meta.mtime()
        .saturating_mul(1_000_000_000)
        .saturating_add(meta.mtime_nsec())
}

/// SHA-256 of the bytes at a path, read in 64KB chunks.
pub(crate) struct FileDigest<'a>(&'a Path);

impl FileDigest<'_> {
    pub(crate) fn new(path: &Path) -> FileDigest<'_> {
        FileDigest(path)
    }

    pub(crate) fn sha256(&self) -> Result<[u8; 32]> {
        let mut file = std::fs::File::open(self.0)
            .with_context(|| format!("open failed: {}", self.0.display()))?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = file
                .read(&mut buf)
                .with_context(|| format!("read failed: {}", self.0.display()))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hasher.finalize().into())
    }

    pub(crate) fn sha256_checked(&self) -> Result<([u8; 32], i64, i64, i64, i64)> {
        let (sha256, _v2_root, size, ino, dev, mtime) = self.hashes_checked()?;
        Ok((sha256, size, ino, dev, mtime))
    }

    /// Hash an opened file handle (SHA-256 and BEP 52 Merkle root in one pass)
    /// and verify its inode, device, size, and mtime did not change before/after
    /// reading or at the path on disk.
    pub(crate) fn hashes_checked(
        &self,
    ) -> Result<([u8; 32], Option<[u8; 32]>, i64, i64, i64, i64)> {
        self.hash_counted(None)
    }

    pub(crate) fn hash_counted(
        &self,
        bytes: Option<&std::sync::atomic::AtomicU64>,
    ) -> Result<([u8; 32], Option<[u8; 32]>, i64, i64, i64, i64)> {
        self.hash_until(bytes, || false)
    }

    fn hash_until(
        &self,
        bytes: Option<&std::sync::atomic::AtomicU64>,
        cancelled: impl Fn() -> bool,
    ) -> Result<([u8; 32], Option<[u8; 32]>, i64, i64, i64, i64)> {
        let mut file = std::fs::File::open(self.0)
            .with_context(|| format!("open failed: {}", self.0.display()))?;
        let before = file
            .metadata()
            .with_context(|| format!("fstat before hash failed: {}", self.0.display()))?;
        anyhow::ensure!(before.is_file(), "not a regular file: {}", self.0.display());
        let mut hasher = Sha256::new();
        let mut merkle = StreamingMerkleRoot::new();
        let mut total = 0u64;
        let mut consume = |chunk: &[u8]| -> Result<()> {
            anyhow::ensure!(!cancelled(), "hash no longer requested");
            hasher.update(chunk);
            merkle.update(chunk);
            total += chunk.len() as u64;
            if let Some(count) = bytes {
                count.fetch_add(chunk.len() as u64, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        };
        if bytes.is_some() && before.len() >= 8 * 1024 * 1024 {
            // Double buffer large scan reads without spawning a thread per small file.
            std::thread::scope(|scope| -> Result<()> {
                let (free, empty) = std::sync::mpsc::sync_channel(2);
                let (full, ready) = std::sync::mpsc::sync_channel(2);
                for _ in 0..2 {
                    free.send(vec![0u8; 256 * 1024])?;
                }
                let file = &mut file;
                let reader = std::thread::Builder::new().spawn_scoped(
                    scope,
                    move || -> std::io::Result<()> {
                        while let Ok(mut buf) = empty.recv() {
                            let n = file.read(&mut buf)?;
                            if n == 0 || full.send((buf, n)).is_err() {
                                break;
                            }
                        }
                        Ok(())
                    },
                )?;
                for (buf, n) in ready {
                    consume(&buf[..n])?;
                    let _ = free.send(buf);
                }
                reader
                    .join()
                    .map_err(|_| anyhow::anyhow!("scan reader panicked"))??;
                Ok(())
            })
            .with_context(|| format!("read failed: {}", self.0.display()))?;
        } else {
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = file
                    .read(&mut buf)
                    .with_context(|| format!("read failed: {}", self.0.display()))?;
                if n == 0 {
                    break;
                }
                consume(&buf[..n])?;
            }
        }
        let after = file
            .metadata()
            .with_context(|| format!("fstat after hash failed: {}", self.0.display()))?;
        let on_path = std::fs::symlink_metadata(self.0)
            .with_context(|| format!("stat path after hash failed: {}", self.0.display()))?;
        let before_mtime = metadata_mtime_ns(&before);
        let after_mtime = metadata_mtime_ns(&after);
        let path_mtime = metadata_mtime_ns(&on_path);
        anyhow::ensure!(
            total == before.len()
                && before.len() == after.len()
                && before.ino() == after.ino()
                && before.dev() == after.dev()
                && before_mtime == after_mtime
                && on_path.is_file()
                && on_path.ino() == before.ino()
                && on_path.dev() == before.dev()
                && on_path.len() == before.len()
                && path_mtime == before_mtime,
            std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!("file changed while hashing: {}", self.0.display())
            )
        );
        Ok((
            hasher.finalize().into(),
            merkle.finish(),
            before.len() as i64,
            before.ino() as i64,
            before.dev() as i64,
            before_mtime,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn replaced_input_returns_retryable_error_not_the_new_digest() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("input");
        std::fs::write(&path, b"original")?;
        let meta = path.metadata()?;
        let stamp = Stamp::from(&meta);
        std::fs::write(&path, b"replacement")?;
        let Err(error) = Identity::hash(path, stamp, &meta, None).await else {
            panic!("accepted replacement for an earlier observation")
        };
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ResourceBusy
        );
        Ok(())
    }

    #[test]
    fn cancelled_hash_stops_before_consuming_the_next_buffer() -> Result<()> {
        use std::sync::atomic::{AtomicU64, Ordering};
        let f = tempfile::NamedTempFile::new()?;
        for (size, first) in [(512 * 1024, 64 * 1024), (16 * 1024 * 1024, 256 * 1024)] {
            f.as_file().set_len(size)?;
            let count = AtomicU64::new(0);
            let error = FileDigest::new(f.path())
                .hash_until(Some(&count), || count.load(Ordering::Relaxed) > 0)
                .unwrap_err();
            assert!(format!("{error:#}").contains("hash no longer requested"));
            assert_eq!(count.load(Ordering::Relaxed), first);
        }
        Ok(())
    }

    #[test]
    fn pipelined_digest_matches_serial_across_buffer_and_merkle_boundaries() -> Result<()> {
        let f = tempfile::NamedTempFile::new()?;
        let data = (0..(8 * 1024 * 1024 + 17))
            .map(|i| ((i * 31 + i / 16384) % 251) as u8)
            .collect::<Vec<_>>();
        std::fs::write(f.path(), &data)?;
        let digest = FileDigest::new(f.path());
        let count = std::sync::atomic::AtomicU64::new(0);
        assert_eq!(digest.hash_counted(Some(&count))?, digest.hashes_checked()?);
        assert_eq!(
            count.load(std::sync::atomic::Ordering::Relaxed),
            data.len() as u64
        );
        Ok(())
    }

    #[tokio::test]
    async fn late_addition_does_not_roll_back_healthy_or_revive_removed_paths() -> Result<()> {
        use futures::TryStreamExt;
        use std::fs;
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        for name in ["changed", "removed", "healthy"] {
            fs::write(root.join(name), name)?;
        }
        let removed = root.join("removed");
        store.register_file(&removed).await?;
        let run = db.discovery(&[root.display().to_string()], false).await?;
        let mut files = Vec::new();
        for (path, _, row) in run.start().1.try_collect::<Vec<_>>().await? {
            files.push(store.prepare_observed(&path, None, row).await?);
        }
        let range = store.stage(&files).await?;
        let page = run.receipts(range).await?;
        assert!(
            db.unregister_file_by_path(removed.to_str().unwrap())
                .await?
        );
        fs::remove_file(root.join("changed"))?;
        let (step, _) = tokio::sync::watch::channel(btdefrag_web_types::AdditionStep::Loading);
        let (rows, edits, _, _) = store.commit_additions(page, &step).await?;
        assert!(edits.is_none());
        assert_eq!(rows.len(), 3);
        assert_eq!(rows.iter().flatten().count(), 1);
        assert_eq!(
            rows.iter()
                .filter_map(|r| r.as_ref().err())
                .filter(|e| e.is::<RetryRegistration>())
                .count(),
            1
        );
        assert_eq!(db.count_managed_files().await?, 1);
        assert!(
            db.find_by_sha256(&Sha256::digest(b"healthy"))
                .await?
                .is_some()
        );
        assert!(run.receipts(1..=i64::MAX).await?.is_empty());
        let checkpoint = db.unfinished_scans(None, None).await?.runs.remove(0);
        assert!(checkpoint.registration_pending);
        Ok(())
    }

    #[tokio::test]
    async fn addition_reports_writer_wait_before_opening_transaction() -> Result<()> {
        use btdefrag_web_types::AdditionStep;
        use futures::TryStreamExt;
        let f = tempfile::NamedTempFile::new()?;
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let run = db
            .discovery(&[f.path().display().to_string()], false)
            .await?;
        let mut input: Vec<_> = run.start().1.try_collect().await?;
        let file = store
            .prepare_observed(f.path(), None, input.pop().unwrap().2)
            .await?;
        let page = run.receipts(store.stage(&[file]).await?).await?;
        let writer = db.scan_writer().await?;
        let (step, mut observed) = tokio::sync::watch::channel(AdditionStep::Loading);
        let commit = store.commit_additions(page, &step);
        tokio::pin!(commit);
        // Poll to the blocked writer, not just the first notification.
        assert!(futures::poll!(&mut commit).is_pending());
        assert_eq!(
            *observed.borrow_and_update(),
            AdditionStep::WaitingForWriter
        );
        drop(writer);
        let (mut rows, edits, bytes, queued) = commit.await?;
        assert!(!queued);
        rows.remove(0)?;
        assert!(edits.is_none() && bytes == 0);
        assert_eq!(*observed.borrow(), AdditionStep::Registering);
        Ok(())
    }

    #[tokio::test]
    async fn takeover_blocks_late_receipts_even_when_the_file_is_unchanged() -> Result<()> {
        use futures::TryStreamExt;
        let f = tempfile::NamedTempFile::new()?;
        std::fs::write(f.path(), b"stable")?;
        let roots = [f.path().display().to_string()];
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let old = db.discovery(&roots, false).await?;
        let mut input: Vec<_> = old.start().1.try_collect().await?;
        let stale = store
            .prepare_observed(f.path(), None, input.pop().unwrap().2)
            .await?;
        let range = store.stage(std::slice::from_ref(&stale)).await?;
        let current = db.discovery(&roots, false).await?;
        assert!(current.receipts(range).await?.is_empty());
        let mut input: Vec<_> = current.start().1.try_collect().await?;
        let fresh = store
            .prepare_observed(f.path(), None, input.pop().unwrap().2)
            .await?;
        assert_eq!(fresh.hashed_bytes(), 0);
        let range = store.stage(&[fresh]).await?;
        assert!(store.stage(std::slice::from_ref(&stale)).await.is_err());
        assert!(store.commit_batch(vec![stale]).await?[0].is_err());
        let valid = PreparedFile::from_receipt(current.receipts(range).await?.remove(0))?;
        store.commit_batch(vec![valid]).await?.remove(0)?;
        assert_eq!(db.count_managed_files().await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn detach_invalidates_queued_cache_hit_and_reconciliation_candidate() -> Result<()> {
        let f = tempfile::NamedTempFile::new()?;
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let RegisterResult::Registered(id) = store.register_file(f.path()).await? else {
            panic!("fresh file")
        };
        let queued = store.prepare(f.path(), None).await?;
        let path = queued.path.clone();
        assert!(db.delete_file_location_by_path(id, &path).await?);
        assert!(store.commit_batch(vec![queued]).await?[0].is_err());
        assert!(
            db.find_managed_files_for_scanned(&[(id, path)])
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn queued_digest_cannot_register_a_replaced_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let path = dir.path().join("changed");
        let other = dir.path().join("other");
        std::fs::write(&path, b"old")?;
        std::fs::write(&other, b"correct")?;
        let files = vec![
            store.prepare(&path, None).await?,
            store.prepare(&other, None).await?,
        ];
        std::fs::write(&path, b"now changed")?;
        let rows = store.commit_batch(files).await?;
        assert!(rows[0].is_err());
        assert!(rows[1].is_ok());
        assert_eq!(db.list_managed_files().await?.len(), 1);
        assert!(!store.is_registered(&path).await?);
        Ok(())
    }

    #[tokio::test]
    async fn alias_batches_recheck_each_name_and_roll_back_on_lookup_failure() -> Result<()> {
        use std::fs;
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let new_link = root.join("new");
        fs::write(&new_link, b"before")?;
        let mut unchanged = Vec::new();
        for i in 0..137 {
            let path = root.join(format!("alias-{i:03}"));
            fs::hard_link(&new_link, &path)?;
            store.register_file(&path).await?;
            if i % 16 == 0 {
                fs::remove_file(&path)?;
                match i % 3 {
                    0 => std::os::unix::fs::symlink(&new_link, &path)?,
                    1 => fs::write(&path, b"unrelated")?,
                    _ => {}
                }
            } else {
                unchanged.push(path.display().to_string());
            }
        }
        let parent = root.join("nested");
        fs::create_dir(&parent)?;
        let child = parent.join("child");
        fs::hard_link(&new_link, &child)?;
        store.register_file(&child).await?;
        fs::remove_file(&child)?;
        fs::remove_dir(&parent)?;
        fs::write(&parent, b"not a directory")?;
        fs::write(&new_link, b"after edit")?;
        let err = store
            .register_file(&new_link)
            .await
            .err()
            .expect("lookup failure");
        assert!(
            format!("{err:#}").contains("check edited hardlink"),
            "{err:#}"
        );
        assert_eq!(db.count_managed_files().await?, 1);
        fs::remove_file(&parent)?;
        let (RegisterResult::Registered(id), edited) =
            store.register_file_tracking(&new_link).await?
        else {
            panic!("new digest was not rolled back")
        };
        assert_eq!(edited.len(), 138);
        unchanged.push(new_link.display().to_string());
        assert_eq!(db.file_location_paths_for_id(id).await?, unchanged);
        Ok(())
    }

    #[tokio::test]
    async fn register_file_rehashes_on_in_place_edit_and_prunes_orphan() -> Result<()> {
        let db = OwnDb::connect_in_memory().await?;
        let store = FileStore::new(db.clone());
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("mutable.bin");

        std::fs::write(&path, b"version-one-data")?;
        let first_id = match store.register_file(&path).await? {
            RegisterResult::Registered(id) => id,
            RegisterResult::AlreadyKnown(_) => anyhow::bail!("expected initial registration"),
        };
        assert!(matches!(
            store.register_file(&path).await?,
            RegisterResult::AlreadyKnown(id) if id == first_id
        ));

        // Overwrite in-place with different size (preserves inode on Unix).
        std::fs::write(&path, b"version-two-longer-data")?;
        let second_id = match store.register_file(&path).await? {
            RegisterResult::Registered(id) => id,
            RegisterResult::AlreadyKnown(_) => anyhow::bail!("expected re-hash after edit"),
        };
        assert_ne!(first_id, second_id);

        // Orphaned managed_file from version-one must be pruned.
        let files = db.list_managed_files().await?;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].0.id, second_id);
        assert_eq!(files[0].0.size, b"version-two-longer-data".len() as i64);
        Ok(())
    }
}
