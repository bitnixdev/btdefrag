//! Scan progress and saved checkpoints appear in both Browse and Activity.
use super::*;
use crate::domain::{ActionKind, ScanStage, ScanStatusItem, StageState};
use btdefrag_web_types::{ScanRootIssue, ScanRun, ScanRunPage};

fn note(text: impl Into<String>, color: Color) -> El {
    label(text, BODY, color).w_full().wrap_anywhere()
}

fn directory(path: &str, p: Palette) -> El {
    row()
        .w_full()
        .items_center()
        .gap(8.)
        .child(icon(&FOLDER, 16.).color(p.dim))
        .child(
            flex().child(
                label(path, NAME, p.ink)
                    .w_full()
                    .wrap_anywhere()
                    .selectable(true),
            ),
        )
}

fn stage_row(stage: ScanStage) -> El {
    let p = Palette::browse();
    let ink = match stage.state {
        StageState::Complete => p.good,
        StageState::Running => p.accent,
        StageState::Waiting => p.dim,
        StageState::Quiet => p.warn,
    };
    let heading = row()
        .w(108.)
        .items_center()
        .gap(6.)
        .child(dot(ink))
        .child(label(stage.title, STRONG, p.ink));
    item().key(format!("scan-{}", stage.title)).py(8.).child(
        row()
            .w_full()
            .gap(6.)
            .flex_wrap()
            .child(heading)
            .child(flex().min_w(200.).child(note(
                stage.detail,
                if stage.state == StageState::Quiet {
                    p.warn
                } else {
                    p.dim
                },
            ))),
    )
}

pub(super) fn status(kit: &Kit, state: &UiState, scan: Option<&ScanStatusItem>) -> El {
    let p = Palette::browse();
    let Some(scan) = scan else {
        return empty("No recent scan");
    };
    if scan.phase == "background"
        && let Some(text) = scan.verification_line()
    {
        return item().child(note(text, p.accent));
    }
    let ink = if scan.error.is_some() || scan.phase == "error" {
        p.bad
    } else if scan.active {
        p.accent
    } else if matches!(scan.phase.as_str(), "paused" | "cancelled") || !scan.errors.is_empty() {
        p.warn
    } else {
        p.good
    };
    let summary = scan.summary_line();
    let mut block = item()
        .child(
            directory(&scan.path, p)
                .child(actions::copy(kit, "scan path", &scan.path, p).key("copy-scan-path")),
        )
        .child(super::status(scan.phase_label(), ink));
    if scan.error.is_some() || (scan.phase != "walking" && summary != scan.path) {
        block = block.child(note(
            &summary,
            if scan.error.is_some() { p.bad } else { p.dim },
        ));
    }
    if scan.active
        && let Some(fraction) = scan.progress_fraction()
    {
        block = block.child(
            progress(
                kit,
                fraction,
                &summary,
                format!("Scan progress for {}", scan.path),
                ink,
            )
            .key("scan-progress-bar"),
        );
    }
    if let Some(detail) = scan.activity_line() {
        block = block.child(note(detail, p.dim));
    }
    if let Some(detail) = scan.verification_line() {
        block = block.child(note(detail, p.accent));
    }
    if let Some(throughput) = scan.throughput() {
        block = block.child(note(throughput, p.ink));
    }
    if scan.active && !scan.current_path.is_empty() {
        block = block.child(
            row()
                .w_full()
                .items_center()
                .gap(6.)
                .child(icon(&FILE, 15.).color(p.dim))
                .child(
                    flex().child(
                        clipped(&scan.current_path, NUM, p.dim)
                            .w_full()
                            .truncate_middle(),
                    ),
                )
                .child(
                    actions::copy(kit, "current path", &scan.current_path, p)
                        .key("copy-scan-current"),
                ),
        );
    }
    if scan.active
        && scan.phase == "registering"
        && let Some(pipeline) = &scan.pipeline
        && !pipeline.registration_complete
        && let (Some(id), Some(lease)) = (pipeline.run_id, pipeline.lease)
    {
        let pause = ActionKind::PauseScan { id, lease };
        let pending = state.is_action_pending(&pause.key());
        let cancelling = state.is_action_pending(&ActionKind::CancelScan { id, lease }.key());
        let button = actions::mutation(
            state,
            pause,
            "Pause scan",
            "Pausing…",
            p.accent,
            !cancelling,
        )
        .key(format!("pause-scan-{id}"));
        block = block.child(controls(state, id, lease, pending, line().child(button)));
    }
    let mut list = col()
        .w_full()
        .key("scan-status-card")
        .child(block)
        .children(scan.stages().into_iter().map(stage_row));
    let failure = scan.failure_line();
    if failure.is_some() || !scan.errors.is_empty() {
        let mut warnings = item().py(8.);
        if let Some(detail) = failure {
            warnings = warnings.child(note(detail, p.warn));
        }
        let (visible, more) = scan.errors.split_at(scan.errors.len().min(3));
        let message = |err: &String| note(err, p.warn).selectable(true);
        warnings = warnings.children(visible.iter().map(message));
        if !more.is_empty() {
            let expanded = state.showing_scan_errors();
            let title = if expanded {
                "Hide additional messages".to_owned()
            } else {
                count(more.len() as u64, "more message")
            };
            warnings = warnings.child(
                rune_kit_core::Collapsible::new(&title, expanded)
                    .key("scan-errors")
                    .ghost()
                    .arrow_start()
                    .arrow_always()
                    .arrow_color(p.accent)
                    .title_with(move |_, _| label(title, STRONG, p.accent))
                    .on_toggle(UiState::toggle_scan_errors)
                    .child(col().w_full().gap(7.).children(more.iter().map(message)))
                    .build(kit),
            );
        }
        list = list.child(warnings);
    }
    list
}

fn controls(state: &UiState, id: i64, lease: i64, busy: bool, buttons: El) -> El {
    let p = Palette::browse();
    let cancel = ActionKind::CancelScan { id, lease };
    let pending = state.is_action_pending(&cancel.key());
    let confirm = state.confirming_scan(id, lease);
    let title = if pending {
        "Cancelling…"
    } else if confirm {
        "Discard checkpoint"
    } else {
        "Cancel scan"
    };
    let discard = actions::control(title, p.bad, !busy && !pending, move |s: &mut UiState| {
        if confirm {
            s.trigger_action(cancel.clone());
        } else {
            s.confirm_scan_cancel(Some((id, lease)));
        }
    })
    .key(format!("cancel-scan-{id}"));
    if !confirm {
        return buttons.child(discard);
    }
    let keep = button("Keep scan", p)
        .key(format!("keep-scan-{id}"))
        .on_press(|s: &mut UiState| s.confirm_scan_cancel(None));
    col()
        .w_full()
        .gap(7.)
        .child(note(
            "You won’t be able to resume this scan. Registered files stay in your library.",
            p.warn,
        ))
        .child(line().child(keep).child(discard))
}

pub(super) fn unfinished(state: &UiState, active: bool, page: &ScanRunPage) -> El {
    let p = Palette::browse();
    let mut list = col()
        .w_full()
        .key("unfinished-scans")
        .child(band("Unfinished scans"));
    for run in &page.runs {
        list = list.child(checkpoint(state, active, run));
    }
    if page.runs.is_empty() {
        list = list.child(empty("No more unfinished scans."));
    }
    if state.later_scans() || page.next.is_some() {
        let mut buttons = line();
        if state.later_scans() {
            buttons = buttons.child(
                button("First scans", p)
                    .key("first-scans")
                    .on_press(|s: &mut UiState| s.show_scans(None)),
            );
        }
        if let Some(after) = page.next {
            buttons = buttons.child(
                button("Next scans", p)
                    .key("next-scans")
                    .on_press(move |s: &mut UiState| s.show_scans(Some(after))),
            );
        }
        list = list.child(item().child(buttons));
    }
    list
}

fn checkpoint(state: &UiState, active: bool, run: &ScanRun) -> El {
    let p = Palette::browse();
    let (id, lease) = (run.id, run.lease);
    let mut meta = line()
        .child(label(format!("Scan {id}"), STRONG, p.ink))
        .child(super::status(
            if run.paused { "Paused" } else { "Saved" },
            if run.paused { p.idle } else { p.dim },
        ));
    if run.root_count > 1 {
        meta = meta.child(label(count(run.root_count, "root"), CAPTION, p.dim));
    }
    if run.include_dotfiles {
        meta = meta.child(label("Includes hidden files", CAPTION, p.dim));
    }
    if run.fast {
        meta = meta.child(label("Fast scan", CAPTION, p.dim));
    }
    let stages = [
        (run.discovery_pending, "discovery"),
        (run.registration_pending, "registration"),
        (run.verification_pending, "verification"),
    ]
    .into_iter()
    .filter_map(|(pending, name)| pending.then_some(name))
    .collect::<Vec<_>>();
    let detail = if stages.is_empty() {
        "Scan checkpoint saved".to_owned()
    } else {
        format!("Pending · {}", stages.join(", "))
    };
    let mut block = item()
        .key(format!("checkpoint-{id}"))
        .child(directory(&run.first_root, p))
        .child(meta)
        .child(note(detail, p.dim));
    if let Some(issue) = run.recovery_issue {
        let message = match issue {
            ScanRootIssue::Unavailable => "Root unavailable at last check. Check the mount.",
            ScanRootIssue::Changed => "Root changed. Restore the original mount before retrying.",
            ScanRootIssue::Incomplete => {
                "Original root could not be verified. Check the path before rescanning."
            }
        };
        block = block.child(note(message, p.warn));
    }
    let resume = ActionKind::ResumeScan { id, lease };
    let resuming = state.is_action_pending(&resume.key());
    let mut buttons = line();
    if run.recovery_issue != Some(ScanRootIssue::Incomplete) {
        let enabled = !active
            && !resuming
            && !state.is_action_pending(&ActionKind::CancelScan { id, lease }.key());
        buttons = buttons.child(
            actions::mutation(state, resume, "Resume scan", "Resuming…", p.accent, enabled)
                .key(format!("resume-scan-{id}")),
        );
        if run.exhausted_reads {
            block = block.child(note(
                "Some files reached the read retry limit. Resume skips those files.",
                p.warn,
            ));
            buttons = buttons.child(
                actions::mutation(
                    state,
                    ActionKind::RetryScanReads { id, lease },
                    "Resume and retry reads",
                    "Resuming…",
                    p.accent,
                    enabled,
                )
                .key(format!("retry-scan-{id}")),
            );
        }
    }
    block.child(controls(state, id, lease, active || resuming, buttons))
}
