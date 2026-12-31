//! File handles remain local until their turn. Matching runs on the server.
use super::*;
use crate::domain::PickedTorrent;
use btdefrag_web_types::ActionOutcome;
use rune::{FileDialogOptions, FileHandle};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadItem {
    pub file: PickedTorrent,
    pub failure: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UploadBatch {
    pub(crate) files: Vec<UploadItem>,
    pub(crate) index: usize,
    pub(crate) directory: Option<String>,
}

impl UploadBatch {
    fn action(&self) -> ActionKind {
        ActionKind::UploadTorrent {
            file: self.files[self.index].file.clone(),
            data_directory: self.directory.clone(),
        }
    }
}

impl UiState {
    pub(crate) fn uploading(&self) -> Option<&UploadBatch> {
        self.view
            .actions
            .submissions
            .values()
            .find_map(|context| match &context.draft {
                SubmittedDraft::Upload(batch) => Some(batch),
                _ => None,
            })
    }

    pub(super) fn upload_locked(&self) -> bool {
        matches!(self.composer(), AddComposer::Upload { .. }) && self.uploading().is_some()
    }

    pub fn upload_data_dir_edit_mut(&mut self) -> Option<&mut TextEdit> {
        if self.upload_locked() {
            return None;
        }
        match &mut self.view.controls.composer {
            AddComposer::Upload { data_dir, .. } => Some(data_dir),
            _ => None,
        }
    }

    fn can_pick(&self) -> bool {
        matches!(self.composer(), AddComposer::Upload { .. }) && self.uploading().is_none()
    }

    pub fn open_file_picker(&mut self, tx: &mut Tx) {
        if !self.can_pick() {
            return;
        }
        let expected = self.view.controls.bump_composer_gen();
        tx.pick_files(
            FileDialogOptions::new().filter("Torrent files", &["torrent"]),
            move |state: &mut Self, result, _| {
                if state.view.controls.composer_gen() != expected || !state.can_pick() {
                    return;
                }
                match result {
                    Ok(Some(files)) => {
                        state.on_torrent_files_dropped(&files);
                    }
                    Ok(None) => {}
                    Err(err) => state.view.feedback.error(err.to_string()),
                }
            },
        );
    }

    pub fn set_upload_drag_hover(&mut self, hover: bool) {
        if self.can_pick() {
            self.view.controls.set_drag_hover(hover);
        }
    }

    pub fn on_torrent_files_dropped(&mut self, files: &[FileHandle]) -> bool {
        if !self.can_pick() || files.is_empty() {
            return false;
        }
        let (valid, invalid): (Vec<_>, Vec<_>) = files.iter().cloned().partition(|file| {
            file.name()
                .rsplit_once('.')
                .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("torrent"))
        });
        if !invalid.is_empty() {
            self.on_torrent_files_rejected(&invalid);
        }
        if !valid.is_empty() {
            self.view.controls.bump_composer_gen();
            self.view.controls.set_drag_hover(false);
            if let AddComposer::Upload { files, .. } = &mut self.view.controls.composer {
                *files = valid
                    .into_iter()
                    .map(|file| UploadItem {
                        file: PickedTorrent(Arc::new(file)),
                        failure: None,
                    })
                    .collect();
            }
        }
        true
    }

    pub fn on_torrent_files_rejected(&mut self, files: &[FileHandle]) -> bool {
        if !self.can_pick() {
            return false;
        }
        self.view.controls.set_drag_hover(false);
        let name = files.first().map(FileHandle::name).unwrap_or("file");
        self.view
            .feedback
            .error(format!("Unsupported file “{name}”. Choose .torrent files."));
        true
    }

    pub fn submit_upload(&mut self) -> bool {
        if !self.can_pick() {
            return false;
        }
        let AddComposer::Upload {
            files, data_dir, ..
        } = self.composer()
        else {
            return false;
        };
        if files.is_empty() {
            return false;
        }
        let mut batch = UploadBatch {
            files: files.clone(),
            directory: trimmed_non_empty(&data_dir.text)
                .or_else(|| self.default_directory().map(str::to_owned)),
            index: 0,
        };
        for file in &mut batch.files {
            file.failure = None;
        }
        self.view.controls.set_drag_hover(false);
        let action = batch.action();
        let context = SubmissionContext {
            composer_gen: self.view.controls.bump_composer_gen(),
            origin_route: self.route.clone(),
            draft: SubmittedDraft::Upload(batch),
        };
        self.trigger_submission(action, context)
    }

    pub(super) fn uploaded(
        &mut self,
        key: ActionKey,
        action_id: u64,
        result: Result<ActionOutcome, BackendError>,
        info_hash: Option<InfoHashHex>,
        tx: &mut Tx,
    ) -> bool {
        // A stale reply must not release the next file's pending key.
        if !self.view.actions.submissions.contains_key(&action_id) {
            return false;
        }
        let Some(mut context) = self.view.actions.finish(&key, action_id) else {
            return false;
        };
        let SubmittedDraft::Upload(batch) = &mut context.draft else {
            return false;
        };
        let outcome = result.unwrap_or_else(|err| ActionOutcome {
            ok: false,
            message: err.to_string(),
        });
        if !outcome.ok {
            batch.files[batch.index].failure = Some(outcome.message.clone());
        }
        batch.index += 1;
        let total = batch.files.len();
        if batch.index < total {
            return self.trigger_submission(batch.action(), context);
        }
        let current = self.view.controls.composer_gen() == context.composer_gen;
        batch.files.retain(|item| item.failure.is_some());
        let failed = batch.files.len();
        if failed > 0 {
            // Closing the form does not cancel an upload. Keep the rejected handles and
            // submitted directory until Upload is next opened, leaving other drafts alone.
            let controls = &mut self.view.controls;
            let directory = batch
                .directory
                .as_deref()
                .map(TextEdit::new)
                .unwrap_or_else(|| controls.default_path());
            controls.rejected_uploads = Some((std::mem::take(&mut batch.files), directory));
            if matches!(controls.composer, AddComposer::Upload { .. }) {
                controls.open_upload();
            }
            self.view.feedback.error(if total == 1 {
                outcome.message
            } else {
                format!(
                    "{} of {total} uploads accepted. {failed} failed.",
                    total - failed
                )
            });
        } else {
            let message = if total == 1 {
                outcome.message
            } else {
                format!("{total} torrents uploaded. Follow matching in Activity.")
            };
            self.view.feedback.show(
                ToastNotice::from_outcome(ActionOutcome { ok: true, message }),
                tx,
            );
            if current {
                self.view
                    .controls
                    .close_composer_if_gen(context.composer_gen);
                if total == 1
                    && context.origin_route == self.route
                    && let Some(hash) = info_hash
                {
                    self.open_torrent(hash, tx);
                    return true;
                }
            }
        }
        if failed < total {
            self.request_refresh(false);
        }
        true
    }
}
