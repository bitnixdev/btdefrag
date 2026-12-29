//! Three ways to follow the same torrent → file → torrent relationships.
//! Separate, opt-in Rune entry point. No daemon or disk operations.
mod browse;
mod catalog;
mod compare;
mod detail;
mod editions;
pub(crate) mod file;
mod model;
mod navigation;
mod navigator;
mod related;
mod relocate;
mod sample;
use crate::style;
#[cfg(test)]
mod tests;

use rune::{App, AppSpec, Cx, El, Tx, col, icon, row};
use rune_kit_core::Kit;

use crate::domain::{FileViewData, TorrentRefItem};
use file::SeedFile;
use model::{Focus, Preview};
use navigator::Panel;
use style::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Design {
    Browse,
    Related,
    Compare,
}

impl Design {
    const ALL: [Self; 3] = [Self::Browse, Self::Related, Self::Compare];

    fn slug(self) -> &'static str {
        match self {
            Self::Browse => "browse",
            Self::Related => "related",
            Self::Compare => "compare",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::Browse => "Browse",
            Self::Related => "Related",
            Self::Compare => "Compare",
        }
    }
}

pub(super) fn run() {
    #[cfg(target_arch = "wasm32")]
    let url = rune::web::current_url().unwrap_or_default();
    #[cfg(not(target_arch = "wasm32"))]
    let url = String::new();
    app(url).run();
}

fn app(url: String) -> App<Preview> {
    let app = App::new_with(
        AppSpec::without_init("btdefrag • Sample library", (1440.0, 900.0), view),
        move || Preview::new(&url),
    );
    let ready = app.handle();
    app.on_ready(move |_| {
        crate::finish_startup();
        ready.update(|s, tx| s.reveal(tx));
    })
    .on_url_change(|s: &mut Preview, url, tx| {
        s.restore(url);
        s.reveal(tx);
    })
}

fn view(s: &Preview, cx: &mut Cx<Preview>) -> El {
    style::configure(cx);
    let p = Palette::browse();
    let kit = &BROWSE_KIT;
    let [t, r, b, l] = cx.safe_area();
    let (width, height) = cx.window_size();
    let w = width - l - r;
    if let (Some(draft), Some(file)) = (&s.movement, s.selected()) {
        return col()
            .w_full()
            .h_full()
            .pt(t)
            .pr(r)
            .pb(b)
            .pl(l)
            .fill(p.stripe)
            .child(relocate::view(draft, s, file, p, kit, w));
    }
    let h = height - t - b - header_height(w);
    let body = if s.choosing || !s.query.text.trim().is_empty() {
        navigation::results(s, p, kit, w).key("library-results")
    } else if s.inspecting
        && let Some(f) = s.selected()
        && (w < 900.0 || f.file.torrents.is_empty())
    {
        flex()
            .key("file-detail")
            .w_full()
            .child(
                row()
                    .w_full()
                    .px(12.0)
                    .h(39.0)
                    .items_center()
                    .fill(p.chrome)
                    .child(button("Back", p).key("close-file").on_press(
                        |s: &mut Preview, tx: &mut Tx| {
                            s.inspecting = false;
                            if s.selected().is_some_and(|f| f.file.torrents.is_empty()) {
                                s.filter(model::Scope::All, tx);
                                s.choosing = true;
                            }
                        },
                    )),
            )
            .child(detail::pane(s, f, p, kit, w))
    } else {
        match s.focus.design {
            Design::Browse | Design::Related => {
                browse::view(s, p, kit, w).key(s.focus.design.slug())
            }
            Design::Compare => {
                compare::view(s, p, kit, w, h).key(if s.picking_other && w < 900.0 {
                    "choose-comparison"
                } else {
                    "compare"
                })
            }
        }
    };
    col()
        .w_full()
        .h_full()
        .pt(t)
        .pr(r)
        .pb(b)
        .pl(l)
        .fill(p.base)
        .child(header(s, kit, p, w))
        .child(body.grow(1.0).min_h(0.0))
}

fn header(s: &Preview, kit: &Kit, p: Palette, w: f32) -> El {
    let tabs = Design::ALL.map(|d| {
        let glyph = match d {
            Design::Browse => &BROWSE,
            Design::Related => &RELATED,
            Design::Compare => &COMPARE,
        };
        nav_tab(d.title(), glyph, s.focus.design == d, w, p)
            .key(format!("design-{}", d.slug()))
            .on_press(move |s: &mut Preview, tx: &mut Tx| s.switch(d, tx))
    });
    let bar = nav_bar(tabs, w, p);
    let mut search = search_field(&s.query, kit)
        .label("Search library")
        .placeholder(if w < 370.0 || (INLINE_SEARCH..900.0).contains(&w) {
            "Search library"
        } else {
            "Find a torrent, file, path or SHA-256"
        })
        .on_edit(|s: &mut Preview| &mut s.query)
        .on_change(Preview::search);
    if !s.query.text.is_empty() {
        search = search
            .clear_button()
            .clear_button_label("Clear search")
            .on_action(|s: &mut Preview, tx: &mut Tx| {
                s.query = Default::default();
                s.search(tx);
            });
    }
    let search = search.build(kit).key("search");
    let badge = label("SAMPLE DATA", SMALL, p.dim);
    if w >= INLINE_SEARCH {
        nav_header(bar.child(badge).child(search_slot(search, w)), p)
    } else {
        nav_header(bar, p).child(search_row().child(flex().child(search)).child(badge))
    }
}

fn chooser(p: Palette) -> El {
    button("Torrents", p)
        .key("choose-torrent")
        .on_press(|s: &mut Preview| {
            s.choosing = true;
            s.nav.panel = Panel::Torrents;
        })
}

fn torrent_row(s: &Preview, choice: &catalog::TorrentChoice, p: Palette) -> El {
    let r = &choice.item;
    let id = r.info_hash.clone();
    let active = s.focus.base == id;
    let linked = s.selected().filter(|f| {
        !active
            && f.in_torrent(&id)
            && s.nav.filters.contains(f, &id)
            && s.query.text.trim().is_empty()
    });
    let scoped = s.nav.filters.files_scoped() || !s.query.text.trim().is_empty();
    let via = linked
        .and_then(|f| f.file.sha256.clone())
        .or_else(|| scoped.then(|| choice.via.clone()));
    let metadata = if scoped && choice.matched < choice.total {
        format!("{} matched · {} files", choice.matched, choice.total)
    } else {
        choice.summary.clone()
    };
    let mut title = row().w_full().gap(6.0).items_center().child(clipped(
        &r.name,
        NAME,
        if active || linked.is_some() {
            p.accent
        } else {
            p.ink
        },
    ));
    let help = if let Some(f) = linked {
        title = title.child(icon(&RELATED, 14.0).color(p.accent));
        format!("Contains the selected file as {}", f.name_in(&id))
    } else {
        format!("{} · {} · {}", r.name, r.status.label(), id.full())
    };
    let mut line = action(row().w_full().items_center().gap(9.0).px(13.0).h(48.0), p)
        .label(format!("Open {}", r.name))
        .help(help)
        .child(dot(p.swarm(r.status)))
        .child(
            flex()
                .gap(3.0)
                .child(title)
                .child(clipped(metadata, CAPTION, p.dim)),
        )
        .child(icon(&PEOPLE, 14.0).color(p.dim))
        .child(label(r.peer_count.to_string(), NUM, p.dim))
        .on_press(move |s: &mut Preview, tx: &mut Tx| {
            if s.focus.design == Design::Compare {
                // The picker changes A. Keep B unless selecting B itself, which swaps the pair.
                let other = if s.focus.other.as_ref() == Some(&id) {
                    Some(s.focus.base.clone())
                } else {
                    s.focus.other.clone()
                };
                s.navigate(
                    Focus {
                        design: Design::Compare,
                        base: id.clone(),
                        other,
                        file: via.clone(),
                    },
                    tx,
                );
            } else {
                s.open(id.clone(), via.clone(), tx);
            }
        });
    if active {
        line = line
            .fill(p.selected)
            .border_sides([0.0, 0.0, 0.0, 3.0], p.accent);
    }
    line
}

fn open_file(line: El, f: &FileViewData, p: Palette) -> El {
    let sha = f.file.sha256.clone().expect("sample has digest");
    action(line, p)
        .key(format!("file-{}", sha.full()))
        .label(format!("Inspect {}", f.file.display_name()))
        .on_press(move |s: &mut Preview, tx: &mut Tx| s.inspect(sha.clone(), tx))
}

fn jump(line: El, r: &TorrentRefItem, f: &FileViewData, p: Palette) -> El {
    let id = r.info_hash.clone();
    let via = f.file.sha256.clone();
    action(line, p)
        .label(format!("Open {} via {}", r.name, f.file.display_name()))
        .on_press(move |s: &mut Preview, tx: &mut Tx| s.open(id.clone(), via.clone(), tx))
}
