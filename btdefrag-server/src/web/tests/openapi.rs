use std::collections::BTreeSet;

use btdefrag_web_types::{
    AddMagnetRequest, DownloadFilesRequest, MAX_TORRENT_UPLOAD_BYTES, ScanDirectoryRequest,
    UpdateTrackerListSettingsRequest,
};
use serde_json::Value;

use super::{OwnDb, TestServer, base_state, read_json};

fn check_references(document: &Value, node: &Value) {
    match node {
        Value::Object(fields) => {
            if let Some(reference) = fields.get("$ref") {
                let pointer = reference.as_str().unwrap().strip_prefix('#').unwrap();
                assert!(document.pointer(pointer).is_some(), "unresolved {pointer}");
            }
            for value in fields.values() {
                check_references(document, value);
            }
        }
        Value::Array(items) => {
            for value in items {
                check_references(document, value);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn discover_the_web_api_without_credentials_or_a_ui_bundle() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let server = TestServer::start(base_state(db, Some(dir.path().join("no-ui"))).await).await;
    let root = server.client.get(server.url("/")).send().await?;
    assert_eq!(root.status(), 503);
    let link = root.headers()["link"].to_str()?;
    assert!(link.contains(r#"rel="service-desc""#));
    let target = link.split_once('>').unwrap().0.strip_prefix('<').unwrap();
    let response = server.client.get(server.url(target)).send().await?;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    let api: Value = read_json(response).await;
    for url in ["/api", "/openapi.json"] {
        let response = server.client.get(server.url(url)).send().await?;
        assert_eq!(read_json::<Value>(response).await, api);
    }
    assert!(api["openapi"].as_str().unwrap().starts_with("3.1."));
    assert!(api["security"].as_array().is_none_or(Vec::is_empty));
    check_references(&api, &api);

    let mut operations = BTreeSet::new();
    for (path, item) in api["paths"].as_object().unwrap() {
        for (method, op) in item.as_object().unwrap() {
            let id = op["operationId"].as_str().unwrap();
            assert!(!id.is_empty() && operations.insert(id), "{method} {path}");
            assert!(op["security"].as_array().is_none_or(Vec::is_empty), "{id}");
            assert!(op["responses"]["200"]["content"].is_object(), "{id}");
            let mut template = path.clone();
            for param in op["parameters"].as_array().into_iter().flatten() {
                if param["in"] == "path" {
                    assert_eq!(param["required"], true, "{id}");
                    let key = format!("{{{}}}", param["name"].as_str().unwrap());
                    assert!(template.contains(&key), "{id} {key}");
                    template = template.replace(&key, "value");
                }
            }
            assert!(!template.contains('{'), "{id} {template}");
        }
    }
    assert!(operations.contains("torrent_swarm"));
    assert_eq!(operations.len(), 30);
    Ok(())
}

fn parameter<'a>(op: &'a Value, name: &str) -> &'a Value {
    op["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|param| param["name"] == name)
        .unwrap_or_else(|| panic!("missing {name} in {}", op["operationId"]))
}

#[tokio::test]
async fn minimal_json_examples_build_valid_ui_requests() -> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let server = TestServer::start(base_state(db, None).await).await;
    let api: Value = read_json(server.client.get(server.url("/api")).send().await?).await;
    let request_schema = |path: &str, method: &str| {
        let body = &api["paths"][path][method]["requestBody"];
        assert_eq!(body["required"], true, "{method} {path}");
        let reference = body["content"]["application/json"]["schema"]["$ref"]
            .as_str()
            .unwrap();
        api.pointer(reference.strip_prefix('#').unwrap()).unwrap()
    };
    let example = |path: &str, method: &str| {
        let schema = request_schema(path, method);
        let mut example = serde_json::json!({});
        for key in schema["required"].as_array().unwrap() {
            let key = key.as_str().unwrap();
            example[key] = schema["properties"][key]["examples"][0].clone();
        }
        example
    };

    let scan: ScanDirectoryRequest = serde_json::from_value(example("/api/scan", "post"))?;
    assert!(!scan.include_dotfiles);
    assert!(!scan.fast);
    let magnet: AddMagnetRequest = serde_json::from_value(example("/api/torrents/magnet", "post"))?;
    assert!(magnet.uri.starts_with("magnet:") && magnet.data_directory.is_none());
    let fields = &request_schema("/api/torrents/{hash}/files/download", "post")["properties"];
    let batch: DownloadFilesRequest = serde_json::from_value(serde_json::json!({
        "file_indices": fields["file_indices"]["examples"][0]
    }))?;
    assert!(!batch.file_indices.is_empty() && batch.file_indices.iter().all(|i| *i >= 0));
    let folders: DownloadFilesRequest = serde_json::from_value(serde_json::json!({
        "prefixes": fields["prefixes"]["examples"][0]
    }))?;
    assert!(!folders.prefixes.is_empty() && folders.prefixes.iter().all(|p| p.ends_with('/')));
    let settings: UpdateTrackerListSettingsRequest =
        serde_json::from_value(example("/api/settings/trackers", "put"))?;
    for url in settings.urls {
        url::Url::parse(&url)?;
    }
    Ok(())
}

#[tokio::test]
async fn describe_method_specific_ids_leases_and_non_json_payloads() -> anyhow::Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let server = TestServer::start(base_state(db, None).await).await;
    let response = server
        .client
        .get(server.url("/api/openapi.json"))
        .send()
        .await?;
    let api: Value = read_json(response).await;
    let paths = &api["paths"];
    let file = &paths["/api/files/{id}"];
    assert_eq!(parameter(&file["get"], "id")["schema"]["type"], "string");
    assert_eq!(
        parameter(&file["delete"], "id")["schema"]["type"],
        "integer"
    );
    let browse = &paths["/api/browse"]["get"];
    for name in ["view", "within", "prefix", "scan_after"] {
        let param = parameter(browse, name);
        assert_eq!(param["in"], "query");
        assert_ne!(param["required"], true);
    }
    let resume = &paths["/api/scans/{id}/resume"]["post"];
    assert_eq!(parameter(resume, "lease")["required"], true);
    assert_eq!(parameter(resume, "retry_reads")["schema"]["default"], false);
    let missing = server
        .client
        .post(server.url("/api/scans/17/resume"))
        .send()
        .await?;
    assert_eq!(missing.status(), 400);

    let upload = &paths["/api/torrents/upload"]["post"];
    let raw = &upload["requestBody"]["content"]["application/octet-stream"]["schema"];
    assert_eq!(raw["format"], "binary");
    assert_eq!(raw["maxLength"], MAX_TORRENT_UPLOAD_BYTES);
    for code in ["200", "202"] {
        assert_eq!(
            upload["responses"][code]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/UploadTorrentOutcome"
        );
    }
    let events = &paths["/api/events"]["get"];
    let stream = server
        .client
        .get(server.url("/api/events?scan_progress=true"))
        .send()
        .await?;
    let mime = stream.headers()["content-type"].to_str()?;
    assert_eq!(mime, "text/event-stream");
    assert!(events["responses"]["200"]["content"][mime].is_object());
    Ok(())
}
