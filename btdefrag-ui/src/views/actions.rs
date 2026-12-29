//! Compact controls for pending requests and scoped file operations.
use super::*;
use crate::domain::{ActionKind, DownloadId, InfoHashHex};
use rune::IntoPressHandler;

pub(super) fn control<M>(
    title: &str,
    ink: Color,
    enabled: bool,
    press: impl IntoPressHandler<M>,
) -> El {
    let p = Palette::browse();
    if enabled {
        button_with_ink(title, ink, p).on_press(press)
    } else {
        button_with_ink(title, p.dim, p)
            .disabled(true)
            .fill(p.stripe)
            .opacity(0.72)
    }
}

pub(super) fn submit<M>(title: &str, enabled: bool, press: impl IntoPressHandler<M>) -> El {
    let p = Palette::browse();
    let button = control(title, p.base, enabled, press);
    if enabled {
        button
            .fill(p.accent)
            .border(1., p.accent)
            .hover_fill(p.accent.mix(p.ink, 0.18))
    } else {
        button
    }
}

pub(in crate::views) fn copy(kit: &Kit, name: &'static str, value: &str, p: Palette) -> El {
    let value = value.to_owned();
    let title = format!("Copy {name}");
    action(
        row()
            .size(22., 22.)
            .items_center()
            .justify_center()
            .radius(3.),
        p,
    )
    .label(&title)
    .help(title)
    .child(icon(kit.glyph.copy, 15.).color(p.dim))
    .on_press(move |_: &mut UiState, tx: &mut Tx| {
        tx.copy_then(value.clone(), move |s: &mut UiState, result, tx| {
            s.copied(name, result.is_ok(), tx)
        });
    })
}

pub(super) fn mutation(
    state: &UiState,
    action: ActionKind,
    title: &str,
    busy: &str,
    ink: Color,
    enabled: bool,
) -> El {
    let pending = state.is_action_pending(&action.key());
    control(
        if pending { busy } else { title },
        ink,
        enabled && !pending,
        move |s: &mut UiState| {
            s.trigger_action(action.clone());
        },
    )
}

pub(super) fn cancel_magnet(state: &UiState, hash: &InfoHashHex, failed: bool) -> El {
    mutation(
        state,
        ActionKind::CancelMagnet(hash.clone()),
        if failed { "Remove" } else { "Cancel" },
        "Removing…",
        Palette::browse().bad,
        true,
    )
    .key(format!("cancel-magnet-{}", hash.full()))
}

pub(super) fn cancel_download(state: &UiState, id: DownloadId, enabled: bool, prefix: &str) -> El {
    mutation(
        state,
        ActionKind::CancelDownload(id),
        "Cancel",
        "Cancelling…",
        Palette::browse().bad,
        enabled,
    )
    .key(format!("cancel-{prefix}-{id}"))
}
