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

fn footer(submit: El, trigger: &'static str) -> El {
    let p = Palette::browse();
    line().child(submit).child(
        button_with_ink("Cancel", p.dim, p)
            .on_press(move |s: &mut UiState, tx: &mut Tx| {
                s.close_composer();
                tx.focus(trigger, tx.focus_visible());
            })
            .key("cancel-composer"),
    )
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
                .child(footer(submit, "open-magnet-composer"))
        }
        AddComposer::Upload {
            data_dir,
            file_name,
            file_bytes,
            drag_hover,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("upload-torrent"));
            let has_file = file_name.is_some() && file_bytes.is_some();
            let selection = match (file_name, file_bytes) {
                (Some(name), Some(bytes)) => {
                    format!("{name} ({})", ByteSize::new(bytes.len() as i64))
                }
                (Some(name), None) => name.clone(),
                _ => "No file selected".to_owned(),
            };
            let dropzone = row()
                .key("upload-dropzone")
                .w_full()
                .padding(12.)
                .flex_wrap()
                .items_center()
                .gap(10.)
                .radius(5.)
                .fill(if *drag_hover { p.selected } else { p.base })
                .border(1., if *drag_hover { p.accent } else { p.line })
                .accepts_extensions(&["torrent"])
                .on_drop_hover(|s: &mut UiState, over, _| {
                    s.set_upload_drag_hover(over);
                })
                .on_drop_file_handles(|s: &mut UiState, files, _| {
                    s.on_torrent_files_dropped(files);
                })
                .on_drop_rejected_file_handles(|s: &mut UiState, files, _| {
                    s.on_torrent_files_rejected(files);
                })
                .child(
                    flex()
                        .min_w(218.)
                        .gap(4.)
                        .child(
                            label(
                                if *drag_hover {
                                    "Release to attach this file"
                                } else if has_file {
                                    "Selected file"
                                } else {
                                    "Drop a .torrent file here"
                                },
                                STRONG,
                                if *drag_hover { p.accent } else { p.ink },
                            )
                            .wrap(),
                        )
                        .child(
                            label(selection, NUM, if has_file { p.good } else { p.dim })
                                .w_full()
                                .wrap_anywhere(),
                        ),
                )
                .child(
                    button(
                        if has_file {
                            "Change file…"
                        } else {
                            "Choose .torrent file…"
                        },
                        p,
                    )
                    .key("choose-torrent-file")
                    .on_press(UiState::open_file_picker),
                );
            let submit = actions::submit(
                if pending {
                    "Uploading…"
                } else {
                    "Upload & inspect"
                },
                has_file && !pending,
                |s: &mut UiState| {
                    s.submit_upload();
                },
            )
            .key("submit-upload");
            panel("Upload .torrent", &FILE, p)
                .key("upload-composer")
                .child(dropzone)
                .child(directory(
                    kit,
                    state,
                    "upload-data-dir-input",
                    data_dir,
                    UiState::upload_data_dir_edit_mut,
                    UiState::submit_upload,
                ))
                .child(footer(submit, "open-upload-composer"))
        }
        AddComposer::Scan {
            path,
            include_dotfiles,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("scan-directory"));
            let toggle = Checkbox::new(*include_dotfiles)
                .label("Include dotfiles")
                .label_with(move |_, _| label("Include dotfiles", BODY, p.ink))
                .on_toggle(UiState::toggle_scan_dotfiles)
                .build(kit)
                .key("scan-include-dotfiles");
            let submit = actions::submit(
                if pending { "Starting…" } else { "Start scan" },
                !pending && (!path.text.trim().is_empty() || state.default_directory().is_some()),
                |s: &mut UiState| {
                    s.submit_scan();
                },
            )
            .key("submit-scan");
            panel("Scan directory", &FOLDER, p).key("scan-composer")
                .child(label("Find complete and partial files. Verify their pieces against v1 and v2 torrents.", BODY, p.dim).w_full().wrap())
                .child(directory(kit, state, "scan-path-input",
                    path, UiState::scan_path_edit_mut, UiState::submit_scan))
                .child(toggle).child(footer(submit, "open-scan-composer"))
        }
    })
}
