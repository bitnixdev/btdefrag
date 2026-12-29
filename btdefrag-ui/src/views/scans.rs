//! Scan progress and saved checkpoints appear in both Browse and Activity.
use super::*;
use crate::domain::{ActionKind, ScanStatusItem};
use btdefrag_web_types::{ScanRootIssue, ScanRun, ScanRunPage};

fn note(text: impl Into<String>, color: Color) -> El {
    label(text, BODY, color).w_full().wrap_anywhere()
}

pub(super) fn status(kit: &Kit, state: &UiState, scan: Option<&ScanStatusItem>) -> El {
    let p = Palette::browse();
    let Some(scan) = scan else {
        return empty("No recent scan");
    };
    let ink = if scan.error.is_some() {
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
        .key("scan-status-card")
        .child(super::status(scan.phase_label(), ink))
        .child(
            label(&scan.path, NUM, p.ink)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        )
        .child(note(
            &summary,
            if scan.error.is_some() { p.bad } else { p.dim },
        ));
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
    for (stage, detail) in scan.stages() {
        block = block.child(
            col()
                .w_full()
                .gap(3.)
                .child(label(stage, STRONG, p.ink))
                .child(note(detail, p.dim)),
        );
    }
    if let Some(detail) = scan.activity_line() {
        block = block.child(note(detail, p.dim));
    }
    if let Some(throughput) = scan.throughput() {
        block = block.child(note(throughput, p.ink));
    }
    if scan.active && !scan.current_path.is_empty() {
        block = block.child(
            clipped(&scan.current_path, NUM, p.dim)
                .w_full()
                .truncate_middle(),
        );
    }
    if let Some(failure) = scan.failure_line() {
        block = block.child(note(failure, p.warn));
    }
    for err in scan.errors.iter().take(5) {
        block = block.child(note(err, p.warn));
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
    block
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
    let mut title = format!("Scan {id}");
    if run.paused {
        title.push_str(" · Paused");
    }
    if run.root_count > 1 {
        title.push_str(&format!(" · {} roots", run.root_count));
    }
    if run.include_dotfiles {
        title.push_str(" · includes hidden files");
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
        format!("Pending: {}", stages.join(", "))
    };
    let mut block = item()
        .key(format!("checkpoint-{id}"))
        .child(label(title, NAME, p.ink).w_full().wrap())
        .child(
            label(&run.first_root, NUM, p.dim)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        )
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
