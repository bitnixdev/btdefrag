//! Attach imports only the requested paths. All other candidate reads are
//! managed-only and can run without a mutable borrow of the catalog.
use super::manifest::ManagedCandidates;
use super::*;
use crate::db::own::{
    TorrentRow,
    matching::{Attempt, Binding, CheckedBindings},
};

pub(in crate::swarm) struct Attachment {
    attempt: Attempt,
    topic: [u8; 20],
    torrent_info: TorrentRow,
    validated_hybrid: Option<(TorrentLayout, Metainfo)>,
    effective_version: TorrentVersion,
}

pub(in crate::swarm) struct AttachmentSearch {
    candidates: ManagedCandidates,
    db: OwnDb,
    layout: TorrentLayout,
    proof: Arc<CandidateProof>,
}

pub(in crate::swarm) struct Matches {
    layout: TorrentLayout,
    proof: Arc<CandidateProof>,
    selected: HashMap<i32, (i64, String, MatchOutcome)>,
}

impl AttachmentSearch {
    pub(in crate::swarm) async fn evaluate(self) -> Result<Matches> {
        let db_file_layout = &self.layout;
        let info_hash = &db_file_layout.info_hash;
        let proof = self.proof.clone();
        let mut exact_matches: HashMap<i32, (i64, String, MatchOutcome)> = HashMap::new();
        let mut needs_range: Vec<(i32, i64, i64)> = Vec::new();

        for f in db_file_layout.files.iter() {
            if f.size == 0 || f.is_padding || proof.is_synthetic(f.file_index) {
                continue;
            }
            if self
                .db
                .is_torrent_file_paused(info_hash, f.file_index)
                .await?
            {
                continue;
            }

            let matched = self
                .candidates
                .resolve_managed_candidate(&proof, f.file_index, f.offset_in_torrent, f.size, None)
                .await?;
            let is_complete = matched.as_ref().is_some_and(|(_, _, o)| o.is_complete());
            if let Some(m) = matched {
                exact_matches.insert(f.file_index, m);
            }
            if !is_complete {
                needs_range.push((f.file_index, f.offset_in_torrent, f.size));
            }
        }

        if !needs_range.is_empty() {
            let ranged = self
                .candidates
                .resolve_non_exact_batch(&proof, &needs_range)
                .await?;
            for (file_index, cand) in ranged {
                let replace = exact_matches
                    .get(&file_index)
                    .and_then(|(_, _, prev)| prev.rank())
                    .is_none_or(|prev_rank| cand.2.rank().is_some_and(|r| r > prev_rank));
                if replace {
                    exact_matches.insert(file_index, cand);
                }
            }
        }

        // An unreadable library is not evidence that an existing seed
        // has no matches. A healthy alternative can still be published.
        if exact_matches.is_empty() {
            self.candidates.ensure_readable()?;
        }
        Ok(Matches {
            layout: self.layout,
            proof,
            selected: exact_matches,
        })
    }
}

impl SeedCatalog {
    pub async fn attach_paths(
        &mut self,
        info_hash: &[u8; 20],
        paths: &[String],
    ) -> Result<AttachResult> {
        use futures::StreamExt;
        let mut import = self.attachment_import(info_hash, paths.to_vec()).await?;
        while let Some(page) = import.next().await {
            self.commit_import(page?).await?;
        }
        let (intent, search) = self.prepare_attach(info_hash).await?;
        let result = self
            .confirm_attachment(&intent, search.evaluate().await)
            .await;
        self.finish_attach(intent, result).await
    }

    pub(in crate::swarm) async fn attachment_import(
        &self,
        topic: &[u8; 20],
        paths: Vec<String>,
    ) -> Result<crate::storage::scan::Import> {
        anyhow::ensure!(
            self.db.get_torrent_info(topic).await?.is_some(),
            "torrent not found"
        );
        self.directory_scan().import(paths)
    }

    pub(in crate::swarm) async fn commit_import(
        &mut self,
        files: Vec<crate::storage::file_store::PreparedFile>,
    ) -> Result<()> {
        let guarded = self.file_store.import_edits(&files).await?;
        if !guarded.is_empty() {
            self.live.withdraw(&guarded);
        }
        let (rows, topics) = self.file_store.commit_import(files, &guarded).await?;
        self.sync_invalidated_swarms(&topics).await;
        for row in rows {
            if let Err(error) = row {
                warn!("attachment registration failed: {error:#}");
            }
        }
        Ok(())
    }

    pub(in crate::swarm) async fn prepare_attach(
        &mut self,
        info_hash: &[u8; 20],
    ) -> Result<(Attachment, AttachmentSearch)> {
        let torrent_info = self
            .db
            .get_torrent_info(info_hash)
            .await?
            .context("torrent removed during attach")?;
        // Validate stored hybrid identity and layout BEFORE stopping the active swarm,
        // resetting credit, or modifying any file bindings.
        let validated_hybrid = if torrent_info.meta_version == TorrentVersion::Hybrid {
            self.stored()
                .validate_restored_hybrid(
                    *info_hash,
                    torrent_info.info_dict.as_deref(),
                    torrent_info.info_hash_v2.as_deref(),
                    torrent_info.piece_length,
                )
                .await?
        } else {
            None
        };
        let effective_version =
            if torrent_info.meta_version == TorrentVersion::Hybrid && validated_hybrid.is_none() {
                TorrentVersion::V1Only
            } else {
                torrent_info.meta_version
            };

        // Re-resolve all torrent files via managed_files
        let db_file_layout = self
            .db
            .get_torrent_layout(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
            )
            .await?;
        let total_size: i64 = db_file_layout.files.iter().map(|f| f.size).sum();
        let proof = self
            .stored()
            .candidate_proof_for_stored(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
                total_size,
                torrent_info.info_dict.as_deref(),
            )
            .await?;

        let attempt = self
            .db
            .begin_attachment(*info_hash, torrent_info.state)
            .await?;
        let search = AttachmentSearch {
            candidates: self.managed_candidates().for_attachment(&attempt),
            db: self.db.clone(),
            layout: db_file_layout,
            proof,
        };
        Ok((
            Attachment {
                attempt,
                topic: *info_hash,
                torrent_info,
                validated_hybrid,
                effective_version,
            },
            search,
        ))
    }

    pub(in crate::swarm) async fn attachment_bindings(
        &mut self,
        intent: &Attachment,
        matches: Matches,
    ) -> Result<Vec<Binding>> {
        let Matches {
            layout,
            proof,
            mut selected,
        } = matches;
        let mut bindings = Vec::new();
        for file in layout.files.iter() {
            let Some((expected, path, outcome)) = selected.remove(&file.file_index) else {
                continue;
            };
            let (binding, edited) = self
                .file_store
                .refresh_match(&intent.attempt, file.file_index, &path, Some(expected))
                .await?;
            self.invalidate_scan_edits(&edited).await?;
            if binding.resolved_path().is_empty() {
                continue;
            }
            if binding.needs_recheck(Some(expected)) {
                let proof = proof.clone();
                let (index, offset, size) = (file.file_index, file.offset_in_torrent, file.size);
                let refreshed = tokio::task::spawn_blocking(move || {
                    proof.try_verify_path_sync(index, offset, size, std::path::Path::new(&path))
                })
                .await??;
                anyhow::ensure!(refreshed == outcome, "attachment candidate changed; retry");
            }
            bindings.push(binding);
        }

        Ok(bindings)
    }

    async fn confirm_attachment(
        &mut self,
        intent: &Attachment,
        result: Result<Matches>,
    ) -> Result<CheckedBindings> {
        let bindings = self.attachment_bindings(intent, result?).await?;
        CheckedBindings::confirm(bindings).await
    }

    pub(in crate::swarm) async fn finish_attach(
        &mut self,
        intent: Attachment,
        result: Result<CheckedBindings>,
    ) -> Result<AttachResult> {
        let Attachment {
            attempt,
            topic,
            torrent_info,
            validated_hybrid,
            effective_version,
        } = intent;
        let info_hash = &topic;
        let publication = match result {
            Ok(bindings) => bindings.attach(&attempt, &self.db).await,
            Err(error) => Err(error),
        };
        let files_resolved = match publication {
            Ok(count) => count,
            Err(error) => {
                attempt
                    .cancel_attachment(&self.db)
                    .await
                    .with_context(|| format!("cleaning up failed attach: {error:#}"))?;
                return Err(error);
            }
        };
        // State, bindings and piece reset committed together. A failed search
        // or stale attempt never interrupts the previous live view.
        if let Some(old) = self.active_swarms.remove(info_hash) {
            self.routes.unregister(&old.cancel()).await;
        }
        // Re-verify pieces
        let layout = self
            .db
            .get_torrent_layout(
                info_hash,
                torrent_info.meta_version,
                torrent_info.piece_length,
            )
            .await?;

        let (progress_tx, _) = mpsc::channel(1);

        let (pieces_have, total_pieces) = if files_resolved == 0 {
            (0u32, 0u32)
        } else if let Some((_, meta)) = validated_hybrid {
            let Verification::Hybrid { hashes, v2 } = &meta.verification else {
                return Err(CatalogError::conflict("expected hybrid metainfo").into());
            };
            let plan = VerificationPlan::from_metainfo(v2);
            let tp = hashes.len() as u32;
            let ph = self
                .verify_pieces_v2(&layout, &plan, Some(hashes), &progress_tx)
                .await
                .context("hybrid piece verification failed")?;
            (ph, tp)
        } else if effective_version == TorrentVersion::Merkle {
            (
                self.verify_merkle(
                    &layout,
                    torrent_info.info_dict.as_deref(),
                    torrent_info.piece_length,
                )
                .await?,
                layout.total_pieces,
            )
        } else if effective_version == TorrentVersion::V2Only {
            let v2_info = self
                .load_v2_verify_info(info_hash, torrent_info.piece_length)
                .await?;
            let tp = v2_info.piece_count();
            let ph = self
                .verify_pieces_v2(&layout, &v2_info, None, &progress_tx)
                .await
                .context("v2 piece verification failed")?;
            (ph, tp)
        } else {
            let expected = self
                .db
                .wire_hashes(
                    info_hash,
                    torrent_info.meta_version,
                    torrent_info.info_dict.as_deref(),
                )
                .await?
                .into_hashes();
            let tp = expected.len() as u32;
            let ph = if !expected.is_empty() {
                self.verify_stored_pieces(
                    &layout,
                    torrent_info.piece_length,
                    torrent_info.meta_version,
                    &expected,
                    &progress_tx,
                )
                .await
                .context("piece verification failed")?
            } else {
                0
            };
            (ph, tp)
        };

        let state = if torrent_info.state == TorrentState::Stopped {
            "stopped"
        } else if pieces_have > 0 {
            self.db
                .update_torrent_state(info_hash, TorrentState::Seeding)
                .await?;
            let seeding_row = crate::db::own::TorrentRow {
                meta_version: effective_version,
                ..torrent_info
            };
            self.restore_swarm(seeding_row).await?;
            "seeding"
        } else {
            self.db
                .update_torrent_state(info_hash, TorrentState::Registered)
                .await?;
            "registered"
        };

        Ok(AttachResult {
            files_resolved,
            pieces_have,
            pieces_total: total_pieces,
            state: state.to_string(),
        })
    }
}
