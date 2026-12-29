use rune::{Color, Cursor, El, Icon, TextStyle, col, el, row, text};

use super::Design;
use super::file::{FileState, PathSize};
use crate::domain::{PieceRatio, TorrentStatus};

pub(super) const WORDMARK: TextStyle = TextStyle::new(17.0, 700.0);
pub(super) const HEADING: TextStyle = TextStyle::new(22.0, 680.0);
pub(super) const NAME: TextStyle = TextStyle::new(13.0, 600.0);
pub(super) const TITLE: TextStyle = TextStyle::new(15.0, 600.0);
pub(super) const STRONG: TextStyle = TextStyle::new(12.0, 600.0);
pub(super) const BODY: TextStyle = TextStyle::new(12.0, 450.0);
pub(super) const CAPTION: TextStyle = TextStyle::new(11.5, 450.0);
pub(super) const SMALL: TextStyle = TextStyle::new(10.5, 600.0);
pub(super) const NUM: TextStyle = TextStyle::new(11.5, 450.0).mono().features("'tnum' 1");

#[derive(Clone, Copy)]
pub(super) struct Palette {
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
    pub fn for_design(d: Design) -> Self {
        match d {
            Design::Browse => Self {
                base: Color::srgb(0xffffff),
                chrome: Color::srgb(0xf1f5fb),
                stripe: Color::srgb(0xf8fafd),
                line: Color::srgb(0xdce3ed),
                ink: Color::srgb(0x162942),
                dim: Color::srgb(0x536680),
                accent: Color::srgb(0x174ed4),
                selected: Color::srgb(0xe0ecff),
                good: Color::srgb(0x00765e),
                warn: Color::srgb(0xa65100),
                bad: Color::srgb(0xc03345),
                idle: Color::srgb(0x7254a3),
            },
            Design::Related => Self {
                base: Color::srgb(0x0f161f),
                chrome: Color::srgb(0x161f2b),
                stripe: Color::srgb(0x131c27),
                line: Color::srgb(0x2b394a),
                ink: Color::srgb(0xe9eff7),
                dim: Color::srgb(0xa1b1c6),
                accent: Color::srgb(0x8ee4fa),
                selected: Color::srgb(0x203c50),
                good: Color::srgb(0x63e2bb),
                warn: Color::srgb(0xffc372),
                bad: Color::srgb(0xff8991),
                idle: Color::srgb(0xb7aaff),
            },
            Design::Compare => Self {
                base: Color::srgb(0xfffefb),
                chrome: Color::srgb(0xf4f2ec),
                stripe: Color::srgb(0xfaf9f6),
                line: Color::srgb(0xe2dfd7),
                ink: Color::srgb(0x272725),
                dim: Color::srgb(0x66645f),
                accent: Color::srgb(0xb23c0e),
                selected: Color::srgb(0xffe5d1),
                good: Color::srgb(0x117569),
                warn: Color::srgb(0xa25c04),
                bad: Color::srgb(0xbf3732),
                idle: Color::srgb(0x625994),
            },
        }
    }

    pub fn path(self, size: PathSize) -> Color {
        match size {
            PathSize::Full => self.good,
            PathSize::Short(_) | PathSize::Empty => self.warn,
            PathSize::Unavailable => self.idle,
            _ => self.bad,
        }
    }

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
            TorrentStatus::Verifying => self.accent,
            _ => self.dim,
        }
    }
}

pub(super) fn label(value: impl Into<String>, font: TextStyle, color: Color) -> El {
    text(value.into()).font(font).color(color)
}

pub(super) fn clipped(value: impl Into<String>, font: TextStyle, color: Color) -> El {
    let value = value.into();
    label(&value, font, color)
        .min_w(0.0)
        .shrink()
        .truncate()
        .help_when_truncated(value)
}

pub(super) fn flex() -> El {
    col().grow(1.0).shrink().min_w(0.0).min_h(0.0)
}

pub(super) fn action(e: El, p: Palette) -> El {
    e.cursor(Cursor::Pointer)
        .focusable(true)
        .focus_ring(1.5, -1.0, p.accent)
        .hover_fill(p.selected.mix(p.accent, 0.08))
}

pub(super) fn dot(color: Color) -> El {
    el().size(6.0, 6.0).radius(3.0).fill(color)
}

// Keep the endpoints exact even when a single piece or file is tiny
// compared with the rest of the torrent.
pub(super) fn piece_percent(pieces: PieceRatio) -> String {
    if pieces.is_partial() && pieces.fraction() > 0.99 {
        ">99%".into()
    } else if pieces.has_any() && pieces.fraction() < 0.01 {
        "<1%".into()
    } else {
        pieces.percent_text()
    }
}

pub(super) fn overlap(shared: i64, union: i64) -> String {
    let percent = 100.0 * shared as f64 / union as f64;
    if shared > 0 && percent < 0.1 {
        "<0.1%".into()
    } else if shared < union && percent > 99.9 {
        ">99.9%".into()
    } else {
        format!("{percent:.1}%")
    }
}

pub(super) fn meter(fraction: f32, color: Color, p: Palette, width: f32) -> El {
    row().w(width).h(5.0).radius(1.5).fill(p.line).child(
        el().w((width * fraction.clamp(0.0, 1.0)).round())
            .h_full()
            .radius(1.5)
            .fill(color),
    )
}

pub(super) static MARK: Icon = Icon {
    name: "btdefrag-pieces",
    view: 24.0,
    body: r#"<path fill="currentColor" d="M1 2h6v6H1zM9 2h14v6H9zM1 10h14v5H1zM17 10h6v5h-6zM1 17h6v5H1zM9 17h6v5H9z"/>"#,
};

pub(super) static FILE: Icon = Icon {
    name: "managed-file",
    view: 16.0,
    body: r#"<path d="M3 1.5h6l4 4v9H3zM9 2v4h4M5 9h6M5 11.5h4" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linejoin="round"/>"#,
};

pub(super) static DRIVE: Icon = Icon {
    name: "disk-path",
    view: 18.0,
    body: r#"<path d="M2 10l2-6h10l2 6v4H2zM2 10h14M4 12h2M7 12h1" fill="none" stroke="currentColor" stroke-width="1.3" stroke-linejoin="round"/>"#,
};

pub(super) static BROWSE: Icon = Icon {
    name: "browse",
    view: 20.0,
    body: r#"<path d="M2 3.5h16v13H2zM7 3.5v13M10 7h5M10 10h5M10 13h3" stroke="currentColor" stroke-width="1.5" fill="none" stroke-linejoin="round"/>"#,
};

pub(super) static RELATED: Icon = Icon {
    name: "shared-files",
    view: 20.0,
    body: r#"<g stroke="currentColor" stroke-linecap="round" fill="none" stroke-width="1.65"><path d="M7.6 6.4 9.9 4a4.3 4.3 0 016.1 6.1l-2.4 2.4M12.4 13.6 10.1 16A4.3 4.3 0 014 9.9l2.4-2.4M7.1 12.9l5.8-5.8"/></g>"#,
};

pub(super) static DOWN: Icon = Icon {
    name: "expanded",
    view: 16.0,
    body: r#"<path d="M3.5 6 8 10.5 12.5 6" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>"#,
};

pub(super) static RIGHT: Icon = Icon {
    name: "collapsed",
    view: 16.0,
    body: r#"<path d="m6 3.5 4.5 4.5L6 12.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>"#,
};

pub(super) static FOLDER: Icon = Icon {
    name: "folder",
    view: 16.0,
    body: r#"<path d="M1.5 4V3h5l1.8 2h6.2v8h-13V4ZM2 6.8h12" stroke="currentColor" fill="none" stroke-width="1.3" stroke-linejoin="round"/>"#,
};

pub(super) static COMPARE: Icon = Icon {
    name: "overlap",
    view: 20.0,
    body: r#"<g stroke="currentColor" fill="none" stroke-width="1.6"><circle cx="7" cy="10" r="5.8"/><circle cx="13" cy="10" r="5.8"/></g>"#,
};

pub(super) static NEXT: Icon = Icon {
    name: "next-torrent",
    view: 16.0,
    body: r#"<path d="M2 8h11M8.5 3.5 13 8l-4.5 4.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round"/>"#,
};

pub(super) static PEOPLE: Icon = Icon {
    name: "peers",
    view: 18.0,
    body: r#"<g fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"><circle cx="6.5" cy="5.5" r="3"/><path d="M1.5 15a5 5 0 0110 0M12 3a3 3 0 010 5.5M13 10.5q3.5 1 3.5 4.5"/></g>"#,
};

pub(super) fn button(title: &str, p: Palette) -> El {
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
    .label(title)
    .child(label(title, STRONG, p.accent))
}

pub(super) fn separator(p: Palette) -> El {
    el().w_full().h(1.0).fill(p.line)
}

pub(super) fn section(title: &str, n: usize, p: Palette) -> El {
    row()
        .w_full()
        .items_center()
        .h(33.0)
        .px(14.0)
        .gap(7.0)
        .child(label(title, SMALL, p.dim))
        .child(label(n.to_string(), NUM, p.dim))
}
