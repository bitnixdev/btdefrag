//! Three ways to follow the same torrent → file → torrent relationships.
//! Separate, opt-in Rune entry point. No daemon or disk operations.
mod browse;
mod compare;
mod detail;
mod file;
mod model;
mod related;
mod sample;
mod style;
#[cfg(test)]
mod tests;

use rune::{App, AppSpec, Cx, El, Tx, col, el, icon, row};
use rune_kit_core::{Kit, TextInput};

use crate::domain::{FileViewData, TorrentRefItem};
use file::SeedFile;
use model::{Focus, Preview, amount, count};
use style::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Design {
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
    app.on_ready(move |_| ready.update(|s, tx| s.reveal(tx)))
        .on_url_change(|s: &mut Preview, url, tx| {
            s.restore(url);
            s.reveal(tx);
        })
}

fn view(s: &Preview, cx: &mut Cx<Preview>) -> El {
    let p = Palette::for_design(s.focus.design);
    let mut kit = Kit::neutral(s.focus.design == Design::Related);
    kit.c.bg_base = p.base;
    let [t, r, b, l] = cx.safe_area();
    let (width, height) = cx.window_size();
    let w = width - l - r;
    let h = height - t - b - if w < 740.0 { 85.0 } else { 50.0 };
    let body = if s.choosing || !s.query.text.trim().is_empty() {
        search_results(s, p, w).key("library-results")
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
            .child(detail::pane(s, f, p, &kit, w))
    } else {
        match s.focus.design {
            Design::Browse | Design::Related => {
                browse::view(s, p, &kit, w).key(s.focus.design.slug())
            }
            Design::Compare => {
                compare::view(s, p, &kit, w, h).key(if s.picking_other && w < 900.0 {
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
        .child(header(s, &kit, p, w))
        .child(body.grow(1.0).min_h(0.0))
}

fn header(s: &Preview, kit: &Kit, p: Palette, w: f32) -> El {
    let narrow = w < 560.0;
    let mut bar = row()
        .w_full()
        .h(49.0)
        .items_center()
        .px(if narrow { 10.0 } else { 17.0 })
        .gap(if narrow { 6.0 } else { 13.0 })
        .child(icon(&MARK, 24.0).color(p.accent));
    if !narrow {
        bar = bar
            .child(label("btdefrag", WORDMARK, p.ink).ml(-6.0).mr(10.0))
            .child(el().w(1.0).h(22.0).fill(p.line));
    }
    let tabs = row().h_full().items_center().children(Design::ALL.map(|d| {
        let active = s.focus.design == d;
        let ink = if active { p.accent } else { p.dim };
        let glyph = match d {
            Design::Browse => &BROWSE,
            Design::Related => &RELATED,
            Design::Compare => &COMPARE,
        };
        let mut tab = action(
            row()
                .items_center()
                .gap(6.0)
                .h_full()
                .px(if narrow { 8.0 } else { 15.0 }),
            p,
        )
        .key(format!("design-{}", d.slug()))
        .label(d.title())
        .on_press(move |s: &mut Preview, tx: &mut Tx| s.switch(d, tx));
        if active {
            tab = tab.pt(2.0).border_sides([0.0, 0.0, 2.0, 0.0], ink);
        }
        if w >= 370.0 {
            tab = tab.child(icon(glyph, 17.0).color(ink));
        }
        tab.child(label(d.title(), NAME, ink))
    }));
    bar = bar.child(tabs).child(el().grow(1.0));
    let mut search = TextInput::new(&s.query)
        .width(None)
        .height(30.0)
        .text_style(BODY)
        .label("Search library")
        .placeholder(if w < 370.0 || (740.0..900.0).contains(&w) {
            "Search library"
        } else {
            "Find a torrent, file, path or SHA-256"
        })
        .leading_icon(kit.glyph.search)
        .leading_icon_size(15.0)
        .on_edit(|s: &mut Preview| &mut s.query);
    if !s.query.text.is_empty() {
        search = search
            .clear_button()
            .clear_button_label("Clear search")
            .on_action(|s: &mut Preview, _| s.query = Default::default());
    }
    let search = search.build(kit).key("search");
    let badge = label("SAMPLE DATA", SMALL, p.dim);
    let mut top = col()
        .w_full()
        .fill(p.chrome)
        .border_sides([0.0, 0.0, 1.0, 0.0], p.line);
    if w >= 740.0 {
        top = top.child(
            bar.child(badge).child(
                col()
                    .w((w * 0.27).clamp(210.0, 415.0))
                    .shrink()
                    .child(search),
            ),
        );
    } else {
        top = top.child(bar).child(
            row()
                .w_full()
                .h(35.0)
                .items_center()
                .px(10.0)
                .pb(5.0)
                .gap(8.0)
                .child(flex().child(search))
                .child(badge),
        );
    }
    top
}

fn chooser(p: Palette) -> El {
    button("Torrents", p)
        .key("choose-torrent")
        .on_press(|s: &mut Preview| s.choosing = true)
}

fn torrent_row(s: &Preview, r: &TorrentRefItem, p: Palette) -> El {
    let id = r.info_hash.clone();
    let active = s.focus.base == id;
    let linked = s.selected().filter(|f| !active && f.in_torrent(&id));
    let via = linked.and_then(|f| f.file.sha256.clone());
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
        .key(format!("torrent-{}", id.short()))
        .label(format!("Open {}", r.name))
        .help(help)
        .child(dot(p.swarm(r.status)))
        .child(
            flex()
                .gap(3.0)
                .child(title)
                .child(label(amount(&s.members(&id)), CAPTION, p.dim)),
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

fn search_results(s: &Preview, p: Palette, w: f32) -> El {
    let files = s.find_files();
    let torrents: Vec<_> = s
        .catalog()
        .filter(|r| files.iter().any(|f| f.in_torrent(&r.info_hash)))
        .collect();
    let mut body = flex()
        .w_full()
        .child(
            row()
                .w_full()
                .h(45.0)
                .px(14.0)
                .items_center()
                .justify_between()
                .child(label(
                    if s.choosing {
                        "Library"
                    } else {
                        "Search results"
                    },
                    TITLE,
                    p.ink,
                ))
                .child(
                    button("Close", p)
                        .key("close-search")
                        .on_press(|s: &mut Preview| {
                            s.query = Default::default();
                            s.choosing = false;
                        }),
                ),
        )
        .child(separator(p));
    if files.is_empty() {
        return body.child(flex().w_full().items_center().justify_center().child(label(
            "No matching torrents or files",
            TITLE,
            p.dim,
        )));
    }
    let torrent_list = col()
        .w_full()
        .child(section("TORRENTS", torrents.len(), p))
        .children(torrents.into_iter().map(|r| torrent_row(s, r, p)));
    let mut file_list = col().w_full().child(section("FILES", files.len(), p));
    for f in files {
        let file = f.file.sha256.clone();
        let base = if f.in_torrent(&s.focus.base) {
            s.focus.base.clone()
        } else {
            f.swarms()
                .next()
                .map_or_else(|| s.focus.base.clone(), |r| r.info_hash.clone())
        };
        let title = f.file.display_name();
        file_list = file_list.child(
            action(row().items_center().w_full().h(39.0).px(14.0).gap(10.0), p)
                .child(icon(&FILE, 16.0).color(p.accent))
                .child(flex().child(clipped(&title, NAME, p.ink)))
                .child(label(f.file.size.to_string(), NUM, p.dim))
                .child(label(count(f.views().1, "torrent"), CAPTION, p.dim))
                .key(format!("find-{}", f.digest()))
                .label(format!("Inspect {title}"))
                .on_press(move |s: &mut Preview, tx: &mut Tx| {
                    s.navigate(
                        Focus {
                            design: Design::Browse,
                            base: base.clone(),
                            other: None,
                            file: file.clone(),
                        },
                        tx,
                    );
                    s.inspecting = true;
                }),
        );
    }
    if w >= 770.0 {
        body = body.child(
            row()
                .grow(1.0)
                .min_h(0.0)
                .w_full()
                .child(
                    col()
                        .w(320.0)
                        .h_full()
                        .scroll(Default::default())
                        .fill(p.stripe)
                        .child(torrent_list),
                )
                .child(flex().h_full().scroll(Default::default()).child(file_list)),
        );
    } else {
        body = body.child(
            flex()
                .w_full()
                .scroll(Default::default())
                .child(torrent_list)
                .child(file_list),
        );
    }
    body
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
