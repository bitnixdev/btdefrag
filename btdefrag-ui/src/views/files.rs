//! Content identity and physical copies are independent of per-source piece coverage.
use super::*;
use crate::domain::{ByteSize, FileHash};
use crate::state::BrowseAction;
use btdefrag_web_types::{LocationSnapshot, LocationState};

pub(super) fn link(title: &str, route: Route) -> El {
    let p = Palette::browse();
    action(
        label(title, NAME, p.accent)
            .min_w(0.)
            .max_w_full()
            .wrap_anywhere(),
        p,
    )
    .label(title)
    .href(route.canonical_path())
    .on_press(move |s: &mut UiState, tx: &mut Tx| {
        s.navigate(route.clone(), true, tx);
    })
}

pub(super) fn file_link(name: &str, hash: Option<&FileHash>) -> El {
    if let Some(hash) = hash {
        link(name, hash.browse())
    } else {
        label(name, NAME, Palette::browse().ink)
            .w_full()
            .wrap_anywhere()
    }
}

pub(super) fn file_status(paused: bool, sources: i64, p: Palette) -> El {
    if paused {
        status("Paused", p.idle)
    } else if sources == 0 {
        status("Unmatched", p.warn)
    } else if sources > 1 {
        status("Shared", p.good)
    } else {
        status("Linked", p.dim)
    }
}

pub(super) fn location(loc: &LocationSnapshot, expected: i64, p: Palette) -> El {
    let size = PathSize::at(loc, expected);
    let mut meta =
        row()
            .w_full()
            .items_center()
            .gap(8.)
            .child(label(size.label(), STRONG, p.path(size)));
    if let LocationState::Present(bytes) = loc.state {
        if matches!(size, PathSize::Short(_) | PathSize::Oversized) {
            meta = meta.flex_wrap().child(
                label(format!("{} on disk", count(bytes, "byte")), NUM, p.dim).selectable(true),
            );
        } else {
            meta = meta.child(
                clipped(
                    format!("{} on disk", ByteSize::new(bytes as i64)),
                    CAPTION,
                    p.dim,
                )
                .help(format!("{} on disk", count(bytes, "byte"))),
            );
        }
    }
    if let Some(end) = loc.path.rfind('/')
        && loc.path.starts_with('/')
    {
        let folder = &loc.path[..=end];
        let link = action(row().items_center().gap(5.).h(22.).px(4.).radius(3.), p)
            .key(format!("folder-{}", loc.path))
            .label(format!("Browse folder {folder}"))
            .child(icon(&FOLDER, 14.).color(p.accent))
            .child(label("Folder", STRONG, p.accent));
        let folder = if folder == "/" {
            String::new()
        } else {
            folder.to_owned()
        };
        let link = link.on_press(move |s: &mut UiState, tx: &mut Tx| {
            s.browse(BrowseAction::Location(folder.clone()), tx);
        });
        meta = meta.child(el().grow(1.)).child(link);
    }
    row()
        .w_full()
        .gap(8.)
        .px(13.)
        .py(8.)
        .border_sides([0., 0., 1., 0.], p.line)
        .child(icon(&DRIVE, 15.).color(p.dim))
        .child(
            flex()
                .gap(5.)
                .child(
                    label(&loc.path, NUM, p.ink)
                        .w_full()
                        .wrap_anywhere()
                        .selectable(true),
                )
                .child(meta),
        )
}
