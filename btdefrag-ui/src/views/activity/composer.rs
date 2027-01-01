use super::*;
use crate::domain::{ActionKey, ByteSize};
use crate::state::AddComposer;
use rune::{Icon, TextEdit};
use rune_kit_core::{Checkbox, TextArea};

fn directory(
    kit: &Kit,
    state: &UiState,
    key: &str,
    edit: &TextEdit,
    update: fn(&mut UiState) -> Option<&mut TextEdit>,
    submit: fn(&mut UiState) -> bool,
) -> El {
    let p = Palette::browse();
    let (title, hint) = match state.composer() {
        AddComposer::Scan { .. } => ("Directory path", "/path/to/directory"),
        _ => (
            "Data directory",
            "Folder to match existing files (optional)",
        ),
    };
    let mut heading = line().child(label(title, STRONG, p.dim));
    if let Some(path) = state.default_directory() {
        let reset = if edit.text.trim().is_empty() || edit.text.trim() == path {
            label("Server default", CAPTION, p.accent)
        } else {
            button_with_ink("Use default", p.accent, p)
                .key("use-default-directory")
                .on_press(UiState::use_default_directory)
        };
        heading = heading.child(reset.help(format!("Server default · {path}")));
    }
    col().w_full().gap(4.).child(heading).child(
        text_field(edit)
            .label(title)
            .placeholder(state.default_directory().unwrap_or(hint))
            .on_edit_opt(update)
            .on_submit(move |s: &mut UiState, _| {
                submit(s);
            })
            .build(kit)
            .key(key),
    )
}

fn panel(title: &str, glyph: &'static Icon, p: Palette) -> El {
    item()
        .gap(11.)
        .py(13.)
        .fill(p.stripe)
        .role("form")
        .label(title)
        .child(
            row()
                .items_center()
                .gap(7.)
                .child(icon(glyph, 17.).color(p.accent))
                .child(label(title, TITLE, p.ink).role("heading")),
        )
}

fn footer(submit: El, trigger: &'static str, uploading: bool) -> El {
    let p = Palette::browse();
    line().child(submit).child(
        button_with_ink(if uploading { "Close" } else { "Cancel" }, p.dim, p)
            .on_press(move |s: &mut UiState, tx: &mut Tx| {
                s.close_composer();
                tx.focus(trigger, tx.focus_visible());
            })
            .key("cancel-composer"),
    )
}

fn dropzone(files: &[crate::state::UploadItem], hover: bool, current: Option<usize>) -> El {
    let p = Palette::browse();
    let title = if hover {
        "Release to select files".into()
    } else {
        match files.len() {
            0 => "Drop .torrent files here".into(),
            1 => "Selected file".into(),
            n => format!("Selected files · {}", number(n)),
        }
    };
    let mut list = col()
        .w_full()
        .gap(4.)
        .max_h(160.)
        .scroll(Default::default());
    if files.is_empty() {
        list = list.child(label("No file selected", BODY, p.dim));
    }
    for (i, item) in files.iter().enumerate() {
        let file = &item.file.0;
        let ink = if item.failure.is_some() {
            p.bad
        } else if current == Some(i) {
            p.accent
        } else {
            p.ink
        };
        let mut entry = row()
            .w_full()
            .gap(8.)
            .items_center()
            .child(clipped(file.name(), NUM, ink).truncate_middle().grow(1.));
        if current.is_some_and(|index| i < index) && item.failure.is_none() {
            entry = entry.child(label("Accepted", CAPTION, p.good));
        } else if let Some(size) = file.size() {
            entry = entry.child(label(ByteSize::new(size as i64).to_string(), NUM, p.dim));
        }
        list = list.child(entry);
        if let Some(message) = &item.failure {
            list = list.child(label(message, CAPTION, p.bad).w_full().wrap_anywhere());
        }
    }
    let mut zone = col()
        .key("upload-dropzone")
        .w_full()
        .padding(10.)
        .gap(6.)
        .radius(5.)
        .fill(if hover { p.selected } else { p.base })
        .border(1., if hover { p.accent } else { p.line });
    if current.is_none() {
        zone = zone
            .accepts_extensions(&["torrent"])
            .on_drop_hover(|s: &mut UiState, over, _| s.set_upload_drag_hover(over))
            .on_drop_file_handles(|s: &mut UiState, files, _| {
                s.on_torrent_files_dropped(files);
            })
            .on_drop_rejected_file_handles(|s: &mut UiState, files, _| {
                s.on_torrent_files_rejected(files);
            });
    }
    let choose = actions::control(
        if files.is_empty() {
            "Choose files…"
        } else {
            "Change files…"
        },
        p.accent,
        current.is_none(),
        UiState::open_file_picker,
    )
    .key("choose-torrent-file");
    zone.child(
        line()
            .child(label(title, STRONG, p.ink))
            .child(el().grow(1.))
            .child(choose),
    )
    .child(list)
}

pub(super) fn form(kit: &Kit, state: &UiState) -> Option<El> {
    let p = Palette::browse();
    Some(match state.composer() {
        AddComposer::Closed => return None,
        AddComposer::Magnet { uri, output_dir } => {
            let pending = state.is_action_pending(&ActionKey::new("add-magnet"));
            let submit = actions::submit(
                if pending { "Adding…" } else { "Add magnet" },
                !pending && !uri.text.trim().is_empty(),
                |s: &mut UiState| {
                    s.submit_magnet();
                },
            )
            .key("submit-magnet");
            let uri = col()
                .w_full()
                .gap(4.)
                .child(label("Magnet URI", STRONG, p.dim))
                .child(
                    TextArea::new(uri)
                        .label("Magnet URI")
                        .placeholder("magnet:?xt=urn:btih:…")
                        .width(None)
                        .auto_grow(3, 6)
                        .scroll_bar(true)
                        .return_inserts_newline(true)
                        .on_edit_opt(UiState::magnet_uri_edit_mut)
                        .on_submit(|s: &mut UiState, _| {
                            s.submit_magnet();
                        })
                        .build(kit)
                        .key("magnet-uri-input"),
                );
            let directory = directory(
                kit,
                state,
                "magnet-output-dir-input",
                output_dir,
                UiState::magnet_output_dir_edit_mut,
                UiState::submit_magnet,
            );
            panel("Add magnet link", &RELATED, p)
                .key("magnet-composer")
                .child(uri)
                .child(directory)
                .child(footer(submit, "open-magnet-composer", false))
        }
        AddComposer::Upload {
            data_dir,
            files,
            drag_hover,
        } => {
            let pending = state.uploading();
            let choices = pending.map_or(files.as_slice(), |batch| batch.files.as_slice());
            let retry = choices.iter().any(|file| file.failure.is_some());
            let title = match pending {
                Some(batch) if choices.len() > 1 => {
                    format!("Uploading {} of {}…", batch.index + 1, choices.len())
                }
                Some(_) => "Uploading…".into(),
                None if retry => format!("Retry {}", count(choices.len() as u64, "file")),
                None if choices.len() > 1 => {
                    format!("Upload {}", count(choices.len() as u64, "file"))
                }
                None => "Upload".into(),
            };
            let submit = actions::submit(
                &title,
                pending.is_none() && !files.is_empty(),
                |s: &mut UiState| {
                    s.submit_upload();
                },
            )
            .key("submit-upload");
            let mut form = panel("Upload .torrent files", &FILE, p)
                .key("upload-composer")
                .child(dropzone(choices, *drag_hover, pending.map(|b| b.index)));
            if let Some(batch) = pending {
                let path = batch
                    .directory
                    .as_deref()
                    .or_else(|| state.default_directory())
                    .unwrap_or("No directory specified");
                form = form.child(label(format!("Data directory · {path}"), BODY, p.dim).w_full().wrap_anywhere())
                    .child(label("You can close this form. Keep this tab open until the upload finishes.", CAPTION, p.dim).w_full().wrap());
            } else {
                form = form.child(directory(
                    kit,
                    state,
                    "upload-data-dir-input",
                    data_dir,
                    UiState::upload_data_dir_edit_mut,
                    UiState::submit_upload,
                ));
            }
            form.child(footer(submit, "open-upload-composer", pending.is_some()))
        }
        AddComposer::Scan {
            path,
            include_dotfiles,
            fast,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("scan-directory"));
            let toggle = Checkbox::new(*include_dotfiles)
                .label("Include dotfiles")
                .label_with(move |_, _| label("Include dotfiles", BODY, p.ink))
                .on_toggle(UiState::toggle_scan_dotfiles)
                .build(kit)
                .key("scan-include-dotfiles");
            let fast_toggle = Checkbox::new(*fast)
                .label("Fast scan")
                .label_with(move |_, _| label("Fast scan", BODY, p.ink))
                .on_toggle(UiState::toggle_fast_scan)
                .build(kit)
                .key("scan-fast");
            let help = if *fast {
                "Check known files and sample exact-size copies. This can miss partial files."
            } else {
                "Find complete and partial files. Verify their pieces against v1 and v2 torrents."
            };
            let submit = actions::submit(
                if pending { "Starting…" } else { "Start scan" },
                !pending && (!path.text.trim().is_empty() || state.default_directory().is_some()),
                |s: &mut UiState| {
                    s.submit_scan();
                },
            )
            .key("submit-scan");
            panel("Scan directory", &FOLDER, p)
                .key("scan-composer")
                .child(label(help, BODY, p.dim).w_full().wrap())
                .child(directory(
                    kit,
                    state,
                    "scan-path-input",
                    path,
                    UiState::scan_path_edit_mut,
                    UiState::submit_scan,
                ))
                .child(toggle)
                .child(fast_toggle)
                .child(footer(submit, "open-scan-composer", false))
        }
    })
}
