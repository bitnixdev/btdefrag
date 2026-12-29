//! Rehearse a single path change. The sample has no filesystem or daemon
//! access. Its source memberships and piece observations are immutable.
use rune::{El, TextEdit, Tx, col, el, icon, row};
use rune_kit_core::{Kit, TextInput};

use super::{
    Design,
    catalog::{Filters, directory},
    file::{PathSize, SeedFile},
    model::{Focus, Preview, SourceCoverage, count},
    navigator::Navigator,
    style::*,
};
use crate::domain::{FileHash, FileViewData};

pub(super) struct Draft {
    source: String,
    destination: TextEdit,
}

pub(super) struct Moved {
    hash: FileHash,
    from: String,
    to: String,
}

impl Draft {
    pub fn new(source: String) -> Self {
        Self {
            destination: TextEdit::new(&source),
            source,
        }
    }

    pub fn check(&self, nav: &Navigator) -> Result<(), &'static str> {
        let path = self.destination.text.as_str();
        if path == self.source {
            return Err("Choose a new folder or edit the filename.");
        }
        if !path.starts_with('/')
            || directory(path).is_empty()
            || path.chars().any(char::is_control)
            || path[1..].split('/').any(|s| matches!(s, "" | "." | ".."))
        {
            return Err("Enter an absolute path with a disk root and filename.");
        }
        if nav.folders.contains(path) || nav.archive.occupied(path) {
            return Err("That path is already in use. Choose a different name.");
        }
        let mut parent = directory(path);
        while !parent.is_empty() && !nav.folders.contains(parent) {
            if nav.archive.occupied(parent) {
                return Err("A file already occupies a parent folder.");
            }
            parent = directory(parent);
        }
        Ok(())
    }

    fn choose(&mut self, dir: &str) {
        let name = self
            .destination
            .text
            .rsplit('/')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.source.rsplit('/').next().unwrap());
        self.destination = TextEdit::new(format!("{dir}/{name}"));
    }
}

impl Preview {
    pub fn follow_folder(&mut self, folder: String, tx: &mut Tx) {
        let Some(file) = self.selected() else { return };
        let base = if file.in_torrent(&self.focus.base) {
            self.focus.base.clone()
        } else {
            file.swarms()
                .next()
                .map(|r| r.info_hash.clone())
                .unwrap_or_else(|| self.focus.base.clone())
        };
        let next = Focus {
            design: Design::Browse,
            base,
            other: None,
            file: self.focus.file.clone(),
        };
        let prev = self.url();
        self.nav.filters = Filters {
            folder,
            ..Default::default()
        };
        self.nav.expand_scope();
        self.nav.refresh("", true);
        self.transition(prev, next, tx);
    }

    fn move_path(&mut self, change: &Moved, tx: &mut Tx) {
        let Some(file) = self
            .files
            .iter_mut()
            .find(|f| f.file.sha256.as_ref() == Some(&change.hash))
        else {
            return;
        };
        let Some(loc) = file
            .locations
            .iter_mut()
            .find(|l| l.path == change.from && PathSize::at(l, file.size) == PathSize::Full)
        else {
            return;
        };
        let path = file
            .file
            .paths
            .iter_mut()
            .find(|p| **p == change.from)
            .expect("sample location has a matching path");
        *path = change.to.clone();
        loc.path = change.to.clone();
        self.nav.archive.save(file);
        self.nav.index_folders();
        self.follow_folder(directory(&change.to).to_owned(), tx);
        self.inspecting = true;
    }

    pub fn simulate(&mut self, tx: &mut Tx) {
        let Some(draft) = &self.movement else { return };
        if draft.check(&self.nav).is_err() {
            return;
        }
        let Some(hash) = self.focus.file.clone() else {
            return;
        };
        let change = Moved {
            hash,
            from: draft.source.clone(),
            to: draft.destination.text.clone(),
        };
        self.movement = None;
        self.move_path(&change, tx);
        self.undo = Some(change);
    }

    fn undo_move(&mut self, tx: &mut Tx) {
        if let Some(last) = self.undo.take() {
            self.move_path(
                &Moved {
                    hash: last.hash,
                    from: last.to,
                    to: last.from,
                },
                tx,
            );
        }
    }
}

pub(super) fn notice(s: &Preview, f: &FileViewData, p: Palette) -> El {
    let Some(moved) = s.undo.as_ref().filter(|m| m.hash.full() == f.digest()) else {
        return el().h(0.);
    };
    row()
        .w_full()
        .px(12.)
        .py(7.)
        .items_center()
        .gap(8.)
        .fill(p.selected)
        .child(
            flex()
                .gap(3.)
                .child(label(
                    format!("Moved in sample · {} linked", count(f.views().1, "torrent")),
                    STRONG,
                    p.accent,
                ))
                .child(clipped(&moved.to, NUM, p.ink)),
        )
        .child(
            button("Undo", p)
                .key("undo-move")
                .on_press(Preview::undo_move),
        )
}

fn editor(
    draft: &Draft,
    f: &FileViewData,
    p: Palette,
    kit: &Kit,
    check: Result<(), &'static str>,
) -> El {
    let input = TextInput::new(&draft.destination)
        .width(None)
        .height(36.)
        .text_style(BODY)
        .label("New disk path")
        .on_edit(|s: &mut Preview| &mut s.movement.as_mut().expect("active move").destination)
        .build(kit)
        .key("destination");
    let mut choices = row().w_full().items_center().gap(6.).flex_wrap();
    for dir in ["/vault/favorites", "/atlas/library", "/mirror/backup"] {
        choices = choices.child(button(dir, p).key(format!("use-{dir}")).on_press(
            move |s: &mut Preview| {
                if let Some(d) = &mut s.movement {
                    d.choose(dir);
                }
            },
        ));
    }
    let (hint, color) = match check {
        Ok(()) => (
            "Available in this sample. Other copies stay in place.",
            p.good,
        ),
        Err(why) => (
            why,
            if draft.destination.text == draft.source {
                p.dim
            } else {
                p.bad
            },
        ),
    };
    let mut left = col()
        .w_full()
        .gap(10.)
        .child(label("CURRENT DISK PATH", SMALL, p.dim))
        .child(
            label(&draft.source, NUM, p.ink)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        )
        .child(label("NEW DISK PATH", SMALL, p.dim).mt(10.))
        .child(input)
        .child(choices)
        .child(label(hint, BODY, color).w_full().wrap_anywhere())
        .child(separator(p).mt(10.))
        .child(
            row()
                .w_full()
                .items_center()
                .gap(8.)
                .child(label("SAME CONTENT", SMALL, p.dim))
                .child(label(f.file.size.to_string(), NUM, p.ink)),
        )
        .child(
            label(format!("SHA-256  {}", f.digest()), NUM, p.dim)
                .w_full()
                .wrap_anywhere()
                .selectable(true),
        );
    if f.locations.len() > 1 {
        left = left.child(label("OTHER LOCATIONS", SMALL, p.dim).mt(10.));
        for l in f.locations.iter().filter(|l| l.path != draft.source) {
            let state = PathSize::at(l, f.size);
            left = left.child(
                row()
                    .w_full()
                    .gap(8.)
                    .items_center()
                    .child(icon(&DRIVE, 15.).color(p.dim))
                    .child(flex().child(label(&l.path, NUM, p.ink).w_full().wrap_anywhere()))
                    .child(label(state.label(), STRONG, p.path(state))),
            );
        }
    }
    left
}

fn sources(s: &Preview, f: &FileViewData, p: Palette) -> El {
    let (active, total) = f.views();
    let mut right = col()
        .w_full()
        .gap(10.)
        .child(
            row()
                .w_full()
                .items_center()
                .gap(6.)
                .child(icon(&RELATED, 16.).color(p.accent))
                .child(label("SOURCE TORRENTS", SMALL, p.dim))
                .child(label(total.to_string(), NUM, p.ink))
                .child(el().grow(1.))
                .child(label(format!("{active} seeding"), STRONG, p.dim)),
        )
        .child(
            label(
                "Original paths and file memberships stay unchanged.",
                BODY,
                p.ink,
            )
            .w_full()
            .wrap_anywhere(),
        );
    if total == 0 {
        return right.child(label("No torrent uses this file.", NAME, p.dim));
    }
    for r in f.swarms() {
        let files = s.members(&r.info_hash);
        let full = files.iter().filter(|m| m.full() > 0).count();
        let coverage = SourceCoverage::of(&files, &r.info_hash);
        right = right.child(separator(p)).child(
            row()
                .w_full()
                .items_center()
                .gap(7.)
                .child(dot(p.swarm(r.status)))
                .child(clipped(&r.name, NAME, p.ink))
                .child(el().grow(1.))
                .child(label(r.status.label(), STRONG, p.swarm(r.status))),
        );
        for member in f
            .file
            .torrents
            .iter()
            .filter(|m| m.info_hash == r.info_hash)
        {
            right = right.child(
                label(&member.path_in_torrent, NUM, p.ink)
                    .w_full()
                    .wrap_anywhere()
                    .selectable(true),
            );
        }
        let color = if coverage.verified == coverage.nonempty && coverage.paused == 0 {
            p.good
        } else {
            p.warn
        };
        right = right.child(
            row()
                .w_full()
                .items_center()
                .flex_wrap()
                .gap(10.)
                .child(label(coverage.label(), STRONG, color))
                .child(label(
                    format!("{full}/{} full size", files.len()),
                    CAPTION,
                    p.dim,
                )),
        );
    }
    let note = "Counts show current coverage. Full size measures length. Live seeding would require verified pieces at the new path.";
    right
        .child(separator(p))
        .child(label(note, BODY, p.dim).w_full().wrap_anywhere())
}

pub(super) fn view(
    draft: &Draft,
    s: &Preview,
    f: &FileViewData,
    p: Palette,
    kit: &Kit,
    w: f32,
) -> El {
    let check = draft.check(&s.nav);
    let wide = w >= 860.;
    let pad = if wide { 24. } else { 14. };
    let edit = editor(draft, f, p, kit, check);
    let impact = sources(s, f, p);
    let content = if wide {
        row()
            .w_full()
            .gap(24.)
            .child(flex().child(edit))
            .child(el().w(1.).fill(p.line))
            .child(flex().child(impact))
    } else {
        col()
            .w_full()
            .gap(20.)
            .child(edit)
            .child(separator(p))
            .child(impact)
    };
    let mut confirm = row().h(32.).px(14.).radius(5.).items_center();
    let tint = if check.is_ok() {
        confirm = action(confirm, p)
            .key("apply-move")
            .label("Move in sample")
            .on_press(Preview::simulate)
            .fill(p.accent)
            .hover_fill(p.accent.mix(p.ink, 0.14));
        p.base
    } else {
        confirm = confirm.fill(p.line);
        p.dim
    };
    let name = draft.source.rsplit('/').next().unwrap();
    let heading = row()
        .w_full()
        .items_center()
        .h(49.)
        .px(pad)
        .gap(8.)
        .fill(p.chrome)
        .child(icon(&MARK, 22.).color(p.accent))
        .child(label("Move & rename", TITLE, p.ink))
        .child(el().grow(1.))
        .child(label("SAMPLE DATA", SMALL, p.dim));
    let layout = col()
        .w_full()
        .padding(pad)
        .gap(16.)
        .child(
            label(name, if wide { HEADING } else { TITLE }, p.ink)
                .w_full()
                .wrap_anywhere(),
        )
        .child(
            label(
                "Simulation only. No disk writes. Reload to restore the sample library.",
                BODY,
                p.dim,
            )
            .w_full()
            .wrap_anywhere(),
        )
        .child(separator(p))
        .child(content);
    let footer = row()
        .w_full()
        .h(55.)
        .px(pad)
        .gap(10.)
        .items_center()
        .justify_end()
        .child(
            button("Cancel", p)
                .h(32.)
                .key("cancel-move")
                .on_press(|s: &mut Preview| s.movement = None),
        )
        .child(confirm.child(label("Move in sample", STRONG, tint)));
    let body = col()
        .w_full()
        .max_w(1100.)
        .min_h(0.)
        .h_full()
        .fill(p.base)
        .border_sides([0., 1., 0., 1.], p.line)
        .child(heading)
        .child(separator(p))
        .child(
            flex()
                .w_full()
                .key("move-scroll")
                .scroll(Default::default())
                .child(layout),
        )
        .child(separator(p))
        .child(footer);
    col().w_full().h_full().items_center().child(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destinations_protect_existing_files_folders_and_implicit_release_paths() {
        let nav = Navigator::new();
        let mut request = Draft::new("/atlas/linux/ubuntu-24.04.3-desktop-amd64.iso".into());
        assert!(request.check(&nav).is_err());
        for path in [
            "relative/leaf",
            "/",
            "/vault",
            "/vault/",
            "/vault//file",
            "/vault/../x",
            "/vault/./x",
            "/vault/abc\0def",
            "/atlas/notes",
            "/atlas/notes/rename.txt",
            "/atlas/notes/rename.txt/inside",
            "/atlas/linux/debian/amd64/debian-amd64-v6249-01.iso",
            "/usb/manifests/debian/debian-v0412-index.txt",
        ] {
            request.destination = TextEdit::new(path);
            assert!(request.check(&nav).is_err(), "{path:?}");
        }
        for path in [
            "/local/研究/Ubuntu 24.iso",
            "/vault/projects/notes & drafts.txt",
            "/atlas/notes/rename.txt.bak",
        ] {
            request.destination = TextEdit::new(path);
            assert!(request.check(&nav).is_ok(), "{path:?}");
        }
    }
}
