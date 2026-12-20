use std::fs;
use std::path::{Path, PathBuf};

const REQUIRED_ASSETS: &[&str] = &["index.html", "app.js", "app_bg.wasm"];

fn main() {
    println!("cargo:rerun-if-env-changed=BTDEFRAG_UI_DIST");

    let out_dir = std::env::var("OUT_DIR").expect("OUT_DIR not set");
    let assets_dir = Path::new(&out_dir).join("assets");
    fs::create_dir_all(&assets_dir).expect("failed to create OUT_DIR/assets directory");

    let generated = match std::env::var_os("BTDEFRAG_UI_DIST") {
        Some(raw) => {
            let dist = PathBuf::from(raw);
            if !dist.is_dir() {
                panic!(
                    "BTDEFRAG_UI_DIST={} does not exist or is not a directory",
                    dist.display()
                );
            }
            let dist = fs::canonicalize(&dist)
                .unwrap_or_else(|e| panic!("failed to canonicalize {}: {e}", dist.display()));
            for required in REQUIRED_ASSETS {
                let path = dist.join(required);
                if !path.is_file() {
                    panic!(
                        "BTDEFRAG_UI_DIST={} is missing required file '{required}'",
                        dist.display()
                    );
                }
            }

            let mut files = Vec::new();
            collect_files(&dist, &dist, &mut files);
            files.sort_by(|a, b| a.0.cmp(&b.0));

            let mut entries = String::new();
            for (rel_path, abs_path) in files {
                let bytes = fs::read(&abs_path)
                    .unwrap_or_else(|e| panic!("failed to read {}: {e}", abs_path.display()));
                let etag = fnv1a_etag(&bytes);
                let abs_str = abs_path
                    .to_str()
                    .unwrap_or_else(|| panic!("non-UTF-8 asset path: {}", abs_path.display()));
                entries.push_str(&format!(
                    "    EmbeddedAsset {{\n        path: {rel_path:?},\n        bytes: include_bytes!({abs_str:?}),\n        etag: {etag:?},\n    }},\n"
                ));
            }
            format!(
                "pub struct EmbeddedAsset {{\n    pub path: &'static str,\n    pub bytes: &'static [u8],\n    pub etag: &'static str,\n}}\n\npub const EMBEDDED_ASSETS: &[EmbeddedAsset] = &[\n{entries}];\n"
            )
        }
        None => {
            "pub struct EmbeddedAsset {\n    pub path: &'static str,\n    pub bytes: &'static [u8],\n    pub etag: &'static str,\n}\n\npub const EMBEDDED_ASSETS: &[EmbeddedAsset] = &[];\n"
                .to_string()
        }
    };

    fs::write(assets_dir.join("generated.rs"), generated).expect("failed to write generated.rs");
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read directory {}: {e}", dir.display()))
        .map(|entry| entry.unwrap_or_else(|e| panic!("failed to read dir entry: {e}")))
        .collect();
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let path = entry.path();
        let file_type = entry
            .file_type()
            .unwrap_or_else(|e| panic!("failed to stat {}: {e}", path.display()));
        if file_type.is_dir() {
            collect_files(root, &path, out);
        } else {
            println!("cargo:rerun-if-changed={}", path.display());
            let rel = path
                .strip_prefix(root)
                .expect("asset must be under BTDEFRAG_UI_DIST");
            let rel_posix = rel
                .components()
                .map(|c| {
                    c.as_os_str()
                        .to_str()
                        .unwrap_or_else(|| panic!("non-UTF-8 asset path: {}", path.display()))
                })
                .collect::<Vec<_>>()
                .join("/");
            out.push((rel_posix, path));
        }
    }
}

fn fnv1a_etag(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("\"{hash:016x}\"")
}
