use std::borrow::Cow;
use std::fs;
use std::path::{Component, Path, PathBuf};

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use percent_encoding::percent_decode_str;

use super::AppState;

mod generated {
    include!(concat!(env!("OUT_DIR"), "/assets/generated.rs"));
}

const UNBUNDLED_MESSAGE: &str = "UI bundle not built; set --ui-dir or build with BTDEFRAG_UI_DIST";
const CACHE_CONTROL: &str = "no-cache";

/// Resolves static UI assets from an explicit disk directory or the embedded bundle.
pub(super) struct AssetCatalog {
    ui_dir: Option<PathBuf>,
}

struct ResolvedAsset {
    bytes: Cow<'static, [u8]>,
    content_type: &'static str,
    etag: Cow<'static, str>,
}

#[derive(Debug)]
enum LookupError {
    InvalidPath,
    NotFound,
    Unbundled(String),
    Io(std::io::Error),
}

impl AssetCatalog {
    pub(super) fn new(ui_dir: Option<PathBuf>) -> Self {
        Self { ui_dir }
    }

    fn resolve(&self, rel_path: &str) -> Result<ResolvedAsset, LookupError> {
        let rel_path = validate_rel_path(rel_path).ok_or(LookupError::InvalidPath)?;

        if let Some(root) = &self.ui_dir {
            return self.resolve_from_disk(root, rel_path);
        }

        if !generated::EMBEDDED_ASSETS.is_empty() {
            return self.resolve_embedded(rel_path);
        }

        Err(LookupError::Unbundled(UNBUNDLED_MESSAGE.to_string()))
    }

    fn resolve_from_disk(&self, root: &Path, rel_path: &str) -> Result<ResolvedAsset, LookupError> {
        let canonical_root = match fs::canonicalize(root) {
            Ok(p) if p.is_dir() => p,
            Ok(_) => {
                return Err(LookupError::Unbundled(format!(
                    "UI directory is not a directory: {}",
                    root.display()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(LookupError::Unbundled(format!(
                    "UI directory does not exist: {}",
                    root.display()
                )));
            }
            Err(e) => return Err(LookupError::Io(e)),
        };

        let candidate = canonical_root.join(rel_path);
        let canonical_target = match fs::canonicalize(&candidate) {
            Ok(p) => p,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(LookupError::NotFound);
            }
            Err(e) => return Err(LookupError::Io(e)),
        };

        if !canonical_target.starts_with(&canonical_root) {
            return Err(LookupError::InvalidPath);
        }
        if !canonical_target.is_file() {
            return Err(LookupError::NotFound);
        }

        let bytes = fs::read(&canonical_target).map_err(LookupError::Io)?;
        let etag = fnv1a_etag(&bytes);
        Ok(ResolvedAsset {
            bytes: Cow::Owned(bytes),
            content_type: content_type_for(rel_path),
            etag: Cow::Owned(etag),
        })
    }

    fn resolve_embedded(&self, rel_path: &str) -> Result<ResolvedAsset, LookupError> {
        let entry = generated::EMBEDDED_ASSETS
            .iter()
            .find(|a| a.path == rel_path)
            .ok_or(LookupError::NotFound)?;

        Ok(ResolvedAsset {
            bytes: Cow::Borrowed(entry.bytes),
            content_type: content_type_for(rel_path),
            etag: Cow::Borrowed(entry.etag),
        })
    }
}

pub(super) async fn index(State(state): State<AppState>, headers: HeaderMap) -> Response {
    serve_rel_path(&AssetCatalog::new(state.ui_dir), "index.html", &headers)
}

pub(super) async fn asset(State(state): State<AppState>, uri: Uri, headers: HeaderMap) -> Response {
    let decoded = match percent_decode_str(uri.path()).decode_utf8() {
        Ok(s) => s,
        Err(_) => return (StatusCode::BAD_REQUEST, "invalid asset path").into_response(),
    };

    if decoded == "/api" || decoded.starts_with("/api/") {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }

    let Some(rel_path) = decoded.strip_prefix('/') else {
        return (StatusCode::BAD_REQUEST, "invalid asset path").into_response();
    };

    serve_rel_path(&AssetCatalog::new(state.ui_dir), rel_path, &headers)
}

fn serve_rel_path(catalog: &AssetCatalog, rel_path: &str, headers: &HeaderMap) -> Response {
    let asset = match catalog.resolve(rel_path) {
        Ok(asset) => asset,
        Err(LookupError::InvalidPath) => {
            return (StatusCode::BAD_REQUEST, "invalid asset path").into_response();
        }
        Err(LookupError::NotFound) => {
            return (StatusCode::NOT_FOUND, "not found").into_response();
        }
        Err(LookupError::Unbundled(msg)) => {
            return (StatusCode::SERVICE_UNAVAILABLE, msg).into_response();
        }
        Err(LookupError::Io(e)) => {
            log::error!("failed to read UI asset '{rel_path}': {e}");
            return (StatusCode::INTERNAL_SERVER_ERROR, "failed to read asset").into_response();
        }
    };

    let Ok(etag_value) = HeaderValue::from_str(&asset.etag) else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "invalid etag").into_response();
    };

    if etag_matches(headers, &asset.etag) {
        return (
            StatusCode::NOT_MODIFIED,
            [
                (header::ETAG, etag_value),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static(CACHE_CONTROL),
                ),
            ],
        )
            .into_response();
    }

    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static(asset.content_type),
            ),
            (header::ETAG, etag_value),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static(CACHE_CONTROL),
            ),
        ],
        asset.bytes.into_owned(),
    )
        .into_response()
}

fn validate_rel_path(rel_path: &str) -> Option<&str> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\0')
        || rel_path.contains('\\')
    {
        return None;
    }

    for segment in rel_path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
    }

    for component in Path::new(rel_path).components() {
        match component {
            Component::Normal(_) => {}
            _ => return None,
        }
    }

    Some(rel_path)
}

fn content_type_for(rel_path: &str) -> &'static str {
    match Path::new(rel_path)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.to_ascii_lowercase())
        .as_deref()
    {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "application/javascript; charset=utf-8",
        Some("wasm") => "application/wasm",
        Some("ttf") => "font/ttf",
        Some("woff2") => "font/woff2",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("json") => "application/json",
        _ => "application/octet-stream",
    }
}

fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .any(|candidate| {
            candidate == "*"
                || candidate == etag
                || candidate.strip_prefix("W/").map(str::trim) == Some(etag)
        })
}

fn fnv1a_etag(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("\"{hash:016x}\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_bundle_matches_build_env() {
        if option_env!("BTDEFRAG_UI_DIST").is_some() {
            let catalog = AssetCatalog::new(None);
            for (path, expected_type) in [
                ("index.html", "text/html; charset=utf-8"),
                ("app.js", "application/javascript; charset=utf-8"),
                ("app_bg.wasm", "application/wasm"),
            ] {
                let asset = catalog.resolve(path).expect("embedded asset missing");
                assert_eq!(asset.content_type, expected_type);
                assert!(!asset.bytes.is_empty());
            }
        }
    }
}
