mod source;
mod toolbar;
pub(crate) use source::*;
pub(crate) use toolbar::*;

use rune::{Color, Cursor, El, Icon, TextEdit, TextStyle, col, el, row, text};
use rune_kit_core::{Kit, PaletteFocus, PaletteSeed, TextInput, TooltipAppearance, TooltipStyle};
use std::sync::LazyLock;

#[cfg(feature = "design-preview")]
use crate::preview::file::FileState;
use btdefrag_web_types::{LocationSnapshot, LocationState};
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PathSize {
    Missing,
    Unavailable,
    Oversized,
    Empty,
    Short(u64),
    Full,
}

impl PathSize {
    pub fn at(loc: &LocationSnapshot, expected: i64) -> Self {
        match loc.state {
            LocationState::Missing => Self::Missing,
            LocationState::Unavailable => Self::Unavailable,
            LocationState::Present(n) if i64::try_from(n) == Ok(expected) => Self::Full,
            LocationState::Present(0) => Self::Empty,
            LocationState::Present(n) if n < expected as u64 => {
                Self::Short(((n as u128 * 100) / expected as u128) as u64)
            }
            LocationState::Present(_) => Self::Oversized,
        }
    }

    pub fn label(self) -> String {
        match self {
            Self::Missing => "Missing".into(),
            Self::Unavailable => "Unavailable".into(),
            Self::Oversized => "Oversize".into(),
            Self::Empty => "Empty".into(),
            Self::Short(0) => "<1%".into(),
            Self::Short(n) => format!("{n}%"),
            Self::Full => "Full size".into(),
        }
    }
}

use crate::domain::{PieceRatio, ProgressRatio, TorrentStatus};
pub(crate) use crate::domain::{count, number};

pub(crate) const WORDMARK: TextStyle = TextStyle::new(17.0, 700.0);
pub(crate) const HEADING: TextStyle = TextStyle::new(22.0, 680.0);
pub(crate) const NAME: TextStyle = TextStyle::new(13.0, 600.0);
pub(crate) const TITLE: TextStyle = TextStyle::new(15.0, 600.0);
pub(crate) const STRONG: TextStyle = TextStyle::new(12.0, 600.0);
pub(crate) const BODY: TextStyle = TextStyle::new(12.0, 450.0);
pub(crate) const CAPTION: TextStyle = TextStyle::new(11.5, 450.0);
pub(crate) const SMALL: TextStyle = TextStyle::new(10.5, 600.0);
pub(crate) const NUM: TextStyle = TextStyle::new(11.5, 450.0).mono().features("'tnum' 1");

#[derive(Clone, Copy)]
pub(crate) struct Palette {
    pub base: Color,
    pub chrome: Color,
    pub stripe: Color,
    pub line: Color,
    pub ink: Color,
    pub dim: Color,
    pub accent: Color,
    pub selected: Color,
    pub good: Color,
    pub warn: Color,
    pub bad: Color,
    pub idle: Color,
}

impl Palette {
    pub fn browse() -> Self {
        Self {
            base: Color::srgb(0x0f141c),
            chrome: Color::srgb(0x192230),
            stripe: Color::srgb(0x141b26),
            line: Color::srgb(0x303e51),
            ink: Color::srgb(0xe6edf7),
            dim: Color::srgb(0xa8b8ce),
            accent: Color::srgb(0x83b7ff),
            selected: Color::srgb(0x1c3556),
            good: Color::srgb(0x56d9ae),
            warn: Color::srgb(0xffbc70),
            bad: Color::srgb(0xff929d),
            idle: Color::srgb(0xc3a6ff),
        }
    }

    fn hover(self) -> Color {
        self.selected.mix(self.accent, 0.05)
    }

    pub fn path(self, size: PathSize) -> Color {
        match size {
            PathSize::Full => self.good,
            PathSize::Short(_) | PathSize::Empty => self.warn,
            PathSize::Unavailable => self.idle,
            _ => self.bad,
        }
    }

    #[cfg(feature = "design-preview")]
    pub fn status(self, status: FileState) -> Color {
        match status {
            FileState::Seeding => self.good,
            FileState::Partial => self.warn,
            FileState::Paused => self.idle,
            FileState::Verifying => self.accent,
            FileState::Unmatched | FileState::Idle => self.dim,
        }
    }

    pub fn swarm(self, status: TorrentStatus) -> Color {
        match status {
            TorrentStatus::Seeding => self.good,
            TorrentStatus::Verifying
            | TorrentStatus::FetchingMetadata
            | TorrentStatus::AwaitingRegistration => self.accent,
            TorrentStatus::Failed => self.bad,
            _ => self.dim,
        }
    }
}

/// Let Rune derive controls and interaction states from the same Browse colors as the panes.
pub(crate) static BROWSE_KIT: LazyLock<Kit> = LazyLock::new(|| {
    let p = Palette::browse();
    let mut kit = Kit::from_palette_focus(
        PaletteSeed {
            bg: p.base,
            fg: p.ink,
            accent: p.accent,
        },
        PaletteFocus::Accent,
    );
    kit.metrics.checkbox = Some(rune_kit_core::CheckboxColors {
        fill: p.accent,
        border: p.accent,
        mark: p.base,
        unchecked_fill: Some(p.base),
        unchecked_border: Some(p.dim),
        ..rune_kit_core::CheckboxColors::kit(&kit)
    });
    kit.metrics.progress = Some(rune_kit_core::ProgressMetrics {
        height: 5.,
        border_width: 0.,
        track_radius: 2.,
        fill_radius: 2.,
    });
    // Rune's half-point field outlines need more contrast than full-width dividers.
    kit.c.border_base = p.line.mix(p.dim, 0.25);
    kit.c.text_faint = p.dim;
    kit.c.icon_muted = p.dim;
    kit
});

pub(crate) fn configure<S>(cx: &mut rune::Cx<S>) {
    let p = Palette::browse();
    cx.web_focus();
    cx.tab_into_view();
    cx.focus_ring(1.5, -1., p.accent);
    cx.help_look(
        TooltipStyle::from_kit(&BROWSE_KIT, TooltipAppearance::Standard)
            .help_look()
            .font(BODY)
            .fill(p.base)
            .ink(p.ink)
            .ring(1., p.line)
            .padding(9., 6.)
            .radius(5.)
            .max_width(Some(360.)),
    );
}

pub(crate) fn text_field(edit: &TextEdit) -> TextInput {
    TextInput::new(edit)
        .width(None)
        .height(30.)
        .text_style(BODY)
}

pub(crate) fn search_field(edit: &TextEdit, kit: &Kit) -> TextInput {
    text_field(edit)
        .leading_icon(kit.glyph.search)
        .leading_icon_size(15.)
}

pub(crate) fn label(value: impl Into<String>, font: TextStyle, color: Color) -> El {
    text(value.into()).font(font).color(color)
}

pub(crate) fn clipped(value: impl Into<String>, font: TextStyle, color: Color) -> El {
    let value = value.into();
    label(&value, font, color)
        .min_w(0.0)
        .shrink()
        .truncate()
        .help_when_truncated(value)
}

pub(crate) fn flex() -> El {
    col().grow(1.0).shrink().min_w(0.0).min_h(0.0)
}

pub(crate) fn action(e: El, p: Palette) -> El {
    e.cursor(Cursor::Pointer)
        .focusable(true)
        .focus_ring(1.5, -1.0, p.accent)
        .hover_fill(p.hover())
}

pub(crate) fn dot(color: Color) -> El {
    el().size(6.0, 6.0).radius(3.0).fill(color)
}

// Keep the endpoints exact even when a single piece or file is tiny
// compared with the rest of the torrent.
pub(crate) fn piece_percent(pieces: PieceRatio) -> String {
    if pieces.is_partial() && pieces.fraction() > 0.99 {
        ">99%".into()
    } else if pieces.has_any() && pieces.fraction() < 0.01 {
        "<1%".into()
    } else {
        pieces.percent_text()
    }
}

#[cfg(feature = "design-preview")]
pub(crate) fn overlap(shared: i64, union: i64) -> String {
    let percent = 100.0 * shared as f64 / union as f64;
    if shared > 0 && percent < 0.1 {
        "<0.1%".into()
    } else if shared < union && percent > 99.9 {
        ">99.9%".into()
    } else {
        format!("{percent:.1}%")
    }
}

pub(crate) fn piece_meter(ratio: PieceRatio, width: f32, p: Palette) -> El {
    if !ratio.is_partial() && !ratio.is_complete() {
        return label("—", NUM, p.dim).help("No piece count for this entry");
    }
    let ink = if ratio.is_complete() {
        p.good
    } else if ratio.has_any() {
        p.warn
    } else {
        p.bad
    };
    gauge(
        piece_width(ratio, width),
        piece_percent(ratio),
        width,
        ink,
        p,
    )
}

pub(crate) fn download_meter(verified: i64, total: i64, width: f32, p: Palette) -> El {
    if total <= 0 {
        return label("—", NUM, p.dim).help("Unknown download size");
    }
    let ratio = ProgressRatio::new(verified, total);
    let complete = verified >= total;
    let ink = if complete { p.good } else { p.accent };
    let filled = filled_width(ratio.fraction(), complete, width);
    gauge(filled, ratio.percent_text(), width, ink, p)
        .help(format!("Verified download · {}", ratio.summary()))
}

fn gauge(filled: f32, percent: String, width: f32, ink: Color, p: Palette) -> El {
    let mut gauge = row().gap(6.).items_center();
    if width > 0. {
        gauge = gauge.child(meter(filled, ink, p, width));
    }
    gauge.child(label(percent, NUM, ink))
}

// Partial coverage always gets one pixel of ink and one pixel of track.
// Use integer counts for the endpoints even if f32 rounded the ratio to 1.
fn piece_width(ratio: PieceRatio, width: f32) -> f32 {
    filled_width(ratio.fraction(), ratio.is_complete(), width)
}

fn filled_width(fraction: f32, complete: bool, width: f32) -> f32 {
    if complete {
        width
    } else if fraction > 0. && width >= 2. {
        (width * fraction).round().clamp(1., width - 1.)
    } else {
        0.
    }
}

pub(crate) fn meter(filled: f32, color: Color, p: Palette, width: f32) -> El {
    row().w(width).h(5.0).radius(1.5).fill(p.line).child(
        el().w(filled.clamp(0., width))
            .h_full()
            .radius(1.5)
            .fill(color),
    )
}

pub(crate) static MARK: Icon = Icon {
    name: "btdefrag-pieces",
    view: 24.0,
    body: r#"<path fill="currentColor" d="M1 2h6v6H1zM9 2h14v6H9zM1 10h14v5H1zM17 10h6v5h-6zM1 17h6v5H1zM9 17h6v5H9z"/>"#,
};

pub(crate) static FILE: Icon = Icon {
    name: "managed-file",
    view: 16.0,
    body: r#"<path d="M3 1.5h6l4 4v9H3zM9 2v4h4M5 9h6M5 11.5h4" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linejoin="round"/>"#,
};

pub(crate) static DRIVE: Icon = Icon {
    name: "disk-path",
    view: 18.0,
    body: r#"<path d="M2 10l2-6h10l2 6v4H2zM2 10h14M4 12h2M7 12h1" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linejoin="round"/>"#,
};

pub(crate) static BROWSE: Icon = Icon {
    name: "browse",
    view: 20.0,
    body: r#"<path d="M2 3.5h16v13H2zM7 3.5v13M10 7h5M10 10h5M10 13h3" stroke="currentColor" stroke-width="1.5" fill="none" stroke-linejoin="round"/>"#,
};

pub(crate) static ACTIVITY: Icon = Icon {
    name: "activity",
    view: 20.,
    body: r#"<path d="M1.5 10h4L8 3l4 14 2.5-7h4" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.7"/>"#,
};

pub(crate) static SETTINGS: Icon = Icon {
    name: "settings",
    view: 20.,
    body: r#"<g stroke="currentColor" fill="none" stroke-width="1.5" stroke-linecap="round"><path d="M2 6h3m4 0h9M2 14h9m4 0h3"/><circle cx="7" cy="6" r="2"/><circle cx="13" cy="14" r="2"/></g>"#,
};

pub(crate) static RELATED: Icon = Icon {
    name: "shared-files",
    view: 20.0,
    body: r#"<g stroke="currentColor" stroke-linecap="round" fill="none" stroke-width="1.65"><path d="M7.6 6.4 9.9 4a4.3 4.3 0 016.1 6.1l-2.4 2.4M12.4 13.6 10.1 16A4.3 4.3 0 014 9.9l2.4-2.4M7.1 12.9l5.8-5.8"/></g>"#,
};

pub(crate) static DOWN: Icon = Icon {
    name: "expanded",
    view: 16.0,
    body: r#"<path d="M3.5 6 8 10.5 12.5 6" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>"#,
};

pub(crate) static RIGHT: Icon = Icon {
    name: "collapsed",
    view: 16.0,
    body: r#"<path d="m6 3.5 4.5 4.5L6 12.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>"#,
};

pub(crate) static FOLDER: Icon = Icon {
    name: "folder",
    view: 16.0,
    body: r#"<path d="M1.5 4V3h5l1.8 2h6.2v8h-13V4ZM2 6.8h12" stroke="currentColor" fill="none" stroke-width="1.3" stroke-linejoin="round"/>"#,
};

#[cfg(feature = "design-preview")]
pub(crate) static COMPARE: Icon = Icon {
    name: "overlap",
    view: 20.0,
    body: r#"<g stroke="currentColor" fill="none" stroke-width="1.6"><circle cx="7" cy="10" r="5.8"/><circle cx="13" cy="10" r="5.8"/></g>"#,
};

pub(crate) static NEXT: Icon = Icon {
    name: "next-torrent",
    view: 16.0,
    body: r#"<path d="M2 8h11M8.5 3.5 13 8l-4.5 4.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round"/>"#,
};

pub(crate) static PEOPLE: Icon = Icon {
    name: "peers",
    view: 18.0,
    body: r#"<g fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"><circle cx="6.5" cy="5.5" r="3"/><path d="M1.5 15a5 5 0 0110 0M12 3a3 3 0 010 5.5M13 10.5q3.5 1 3.5 4.5"/></g>"#,
};

pub(crate) fn pane_message(title: &str, p: Palette) -> El {
    flex()
        .w_full()
        .items_center()
        .justify_center()
        .gap(10.)
        .px(16.)
        .child(label(title, NAME, p.dim).wrap().align(rune::Align::Center))
}

const MEMBER_FILTERS: &str = "member-filters";

pub(crate) fn filter_bar(p: Palette) -> El {
    row()
        .key(MEMBER_FILTERS)
        .w_full()
        .px(6.)
        .min_h(38.)
        .py(5.)
        .flex_wrap()
        .gap(3.)
        .items_center()
        .fill(p.stripe)
        .border_sides([1., 0., 1., 0.], p.line)
}

pub(crate) fn filter_hint(control: El, text: impl Into<String>, width: f32) -> El {
    // Keep the first result and, on narrow panes, any earlier row of tabs visible.
    let control = control.help(text).help_above();
    if width < 660. {
        control.help_anchor(MEMBER_FILTERS)
    } else {
        control
    }
}

pub(crate) fn filter_tab(title: &str, selected: bool, ink: Color, w: f32, p: Palette) -> El {
    let mut tab = action(
        row()
            .items_center()
            .px(if w < 350. {
                4.
            } else if w < 420. {
                6.
            } else {
                9.
            })
            .h(26.)
            .gap(6.)
            .radius(4.),
        p,
    )
    .label(title)
    .a11y_selected(selected)
    .child(label(title, STRONG, ink));
    if selected {
        tab = tab.fill(p.selected);
    }
    tab
}

pub(crate) fn button(title: &str, p: Palette) -> El {
    button_with_ink(title, p.accent, p)
}

pub(crate) fn primary_button(button: El, p: Palette) -> El {
    button
        .fill(p.accent)
        .border(1., p.accent)
        .hover_fill(p.accent.mix(p.ink, 0.18))
        .focus_ring(2., 2., p.accent)
}

pub(crate) fn button_with_ink(title: &str, ink: Color, p: Palette) -> El {
    action(
        row()
            .items_center()
            .justify_center()
            .gap(5.0)
            .h(27.0)
            .px(9.0)
            .radius(5.0)
            .fill(p.base)
            .border(1.0, p.line),
        p,
    )
    .role("button")
    .label(title)
    .child(label(title, STRONG, ink))
}

pub(crate) fn separator(p: Palette) -> El {
    el().w_full().h(1.0).fill(p.line)
}

pub(crate) fn section(title: &str, n: usize, p: Palette) -> El {
    let n = number(n);
    row().w_full().items_center().h(33.).px(14.).gap(7.).child(
        row()
            .items_center()
            .gap(7.)
            .role("heading")
            .label(format!("{title} ({n})"))
            .child(label(title.to_ascii_uppercase(), SMALL, p.dim))
            .child(label(n, NUM, p.dim)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dark_controls_keep_text_legible() {
        let kit = &BROWSE_KIT;
        assert!(kit.dark);
        let shortfalls = kit.text_short_of_floor();
        assert!(shortfalls.is_empty(), "{shortfalls:?}");

        let p = Palette::browse();
        for bg in [p.base, p.chrome, p.stripe, p.selected, p.hover()] {
            for fg in [p.ink, p.dim, p.accent, p.good, p.warn, p.bad, p.idle] {
                let contrast = (fg.luminance() + 0.05) / (bg.luminance() + 0.05);
                assert!(contrast >= 4.5, "{} on {}: {contrast}", fg.hex(), bg.hex());
            }
        }
    }

    #[test]
    fn only_empty_and_complete_piece_sets_reach_the_ends_of_a_meter() {
        for total in [2, 103_242, u32::MAX as u64, u64::MAX] {
            for width in [44., 60., 84.] {
                assert_eq!(piece_width(PieceRatio::new(0, total), width), 0.);
                assert_eq!(piece_width(PieceRatio::new(total, total), width), width);
                for have in [1, total / 2, total - 1] {
                    assert!(
                        (1. ..=width - 1.)
                            .contains(&piece_width(PieceRatio::new(have, total), width))
                    );
                }
            }
        }
    }
}
