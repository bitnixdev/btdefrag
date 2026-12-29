use super::*;
use crate::domain::{ActionKey, ByteSize};
use crate::state::AddComposer;
use rune::TextEdit;
use rune_kit_core::TextInput;

fn field(
    kit: &Kit,
    title: &str,
    hint: &str,
    key: &str,
    edit: &TextEdit,
    update: fn(&mut UiState) -> Option<&mut TextEdit>,
    submit: fn(&mut UiState) -> bool,
) -> El {
    col()
        .w_full()
        .gap(4.)
        .child(label(title, STRONG, Palette::browse().dim))
        .child(
            TextInput::new(edit)
                .label(title)
                .placeholder(hint)
                .width(None)
                .height(30.)
                .text_style(BODY)
                .on_edit_opt(update)
                .on_submit(move |s: &mut UiState, _| {
                    submit(s);
                })
                .build(kit)
                .key(key),
        )
}

fn footer(submit: El) -> El {
    line().child(submit).child(
        button_with_ink("Cancel", Palette::browse().dim, Palette::browse())
            .on_press(UiState::close_composer)
            .key("cancel-composer"),
    )
}

pub(super) fn form(kit: &Kit, state: &UiState) -> Option<El> {
    let p = Palette::browse();
    let form = item().gap(11.).py(14.).fill(p.stripe);
    Some(match state.composer() {
        AddComposer::Closed => return None,
        AddComposer::Magnet { uri, output_dir } => {
            let pending = state.is_action_pending(&ActionKey::new("add-magnet"));
            let submit = actions::control(
                if pending { "Adding…" } else { "Add Magnet" },
                p.accent,
                !pending && !uri.text.trim().is_empty(),
                |s: &mut UiState| {
                    s.submit_magnet();
                },
            )
            .key("submit-magnet");
            form.key("magnet-composer")
                .child(label("Add Magnet Link", TITLE, p.ink))
                .child(field(
                    kit,
                    "Magnet URI",
                    "magnet:?xt=urn:btih:…",
                    "magnet-uri-input",
                    uri,
                    UiState::magnet_uri_edit_mut,
                    UiState::submit_magnet,
                ))
                .child(field(
                    kit,
                    "Data directory",
                    "Optional folder to match existing files",
                    "magnet-output-dir-input",
                    output_dir,
                    UiState::magnet_output_dir_edit_mut,
                    UiState::submit_magnet,
                ))
                .child(footer(submit))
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
            let dropzone = col()
                .key("upload-dropzone")
                .w_full()
                .padding(14.)
                .items_center()
                .gap(8.)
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
                    label(
                        if *drag_hover {
                            "Release to attach .torrent file"
                        } else {
                            "Drop a .torrent file here or browse"
                        },
                        NAME,
                        if *drag_hover { p.accent } else { p.ink },
                    )
                    .wrap(),
                )
                .child(
                    label(selection, NUM, if has_file { p.good } else { p.dim })
                        .max_w_full()
                        .wrap_anywhere(),
                )
                .child(
                    button("Choose .torrent file…", p)
                        .key("choose-torrent-file")
                        .on_press(UiState::open_file_picker),
                );
            let submit = actions::control(
                if pending {
                    "Uploading…"
                } else {
                    "Upload & Inspect"
                },
                p.accent,
                has_file && !pending,
                |s: &mut UiState| {
                    s.submit_upload();
                },
            )
            .key("submit-upload");
            form.key("upload-composer")
                .child(label("Upload .torrent", TITLE, p.ink))
                .child(dropzone)
                .child(field(
                    kit,
                    "Data directory",
                    "Optional folder on disk",
                    "upload-data-dir-input",
                    data_dir,
                    UiState::upload_data_dir_edit_mut,
                    UiState::submit_upload,
                ))
                .child(footer(submit))
        }
        AddComposer::Scan {
            path,
            include_dotfiles,
        } => {
            let pending = state.is_action_pending(&ActionKey::new("scan-directory"));
            let toggle = button(
                if *include_dotfiles {
                    "Include dotfiles: On"
                } else {
                    "Include dotfiles: Off"
                },
                p,
            )
            .key("scan-include-dotfiles")
            .a11y_selected(*include_dotfiles)
            .fill(if *include_dotfiles {
                p.selected
            } else {
                p.base
            })
            .on_press(UiState::toggle_scan_dotfiles);
            let submit = actions::control(
                if pending { "Starting…" } else { "Start Scan" },
                p.accent,
                !pending && !path.text.trim().is_empty(),
                |s: &mut UiState| {
                    s.submit_scan();
                },
            )
            .key("submit-scan");
            form.key("scan-composer")
                .child(label("Scan Directory", TITLE, p.ink))
                .child(label("Find complete and partial files and verify their pieces against v1 and v2 torrents.", BODY, p.dim).w_full().wrap())
                .child(field(kit, "Directory path", "/path/to/directory", "scan-path-input",
                    path, UiState::scan_path_edit_mut, UiState::submit_scan))
                .child(footer(submit).child(toggle))
        }
    })
}
