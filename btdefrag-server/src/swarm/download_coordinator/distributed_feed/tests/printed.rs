//! Replay the redacted link clients receive as a new BEP 9 input.
//! Compare all positions before the additional root-item filter.
use super::*;
use crate::bep::bep_0009::Magnet;

fn positions(link: &Magnet) -> Vec<i32> {
    FileSelection::try_from(link)
        .and_then(|selection| Ok(selection.pending(4, &HashSet::new())?.collect()))
        .unwrap_or_default()
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0049_printed() -> Result<()> {
    let unavailable =
        json!({"accepted":false,"leaked":false,"exact":false,"followed":[],"copied":[]});
    let mut events = vec![json!({"state":unavailable})];
    let v1 = format!("xt=urn:btih:{}", "ab".repeat(20));
    let v2 = format!("xt=urn:btmh:1220{}", "cd".repeat(32));
    let hybrid = format!("{v1}&{v2}");
    let cases = [
        "",
        "&so=2",
        "&so=1-2",
        "&so=0&so=2",
        "&%73o=0%2C2-3",
        "&so=0,4",
        "&so=2-1",
        "&so=0&so=%26tr%3Dsecret",
        "&so=",
        "&so=0-2&so=1&so=0-2",
    ];
    for (identity, topic) in [v1, v2, hybrid].iter().enumerate() {
        for (key, hop, archive) in [
            ("prev", Hop::Previous, false),
            ("archive next", Hop::Archive, true),
        ] {
            for (choice, term) in cases.iter().enumerate() {
                let uri = format!(
                    "magnet:?{topic}&dn=secret&tr=https://tracker.invalid/secret&x.pe=127.0.0.1:5555{term}"
                );
                let bytes = torrent(HashMap::from([(
                    key.as_bytes().to_vec(),
                    Bytes(uri.into_bytes()),
                )]))?;
                let state = match Edition::try_from(&Metainfo::parse(&bytes)?) {
                    Err(_) => unavailable.clone(),
                    Ok(edition) => {
                        let followed = edition.follow(hop, FeedContacts::PublicIps)?;
                        let report = edition.report(None, Vec::new());
                        let text = if archive {
                            report.archive_next
                        } else {
                            report.previous
                        }
                        .context("missing printed link")?;
                        let copied = Magnet::try_from(text.as_str())?;
                        let url = url::Url::parse(&text)?;
                        let leaked = text.contains("secret")
                            || url
                                .query_pairs()
                                .any(|(key, _)| !matches!(key.as_ref(), "xt" | "so"));
                        json!({"accepted":true,"leaked":leaked,"exact":copied.identity()==followed.identity(),
                            "followed":positions(&followed),"copied":positions(&copied)})
                    }
                };
                events
                    .push(json!({"action":"read","args":[identity,archive,choice],"state":state}));
            }
        }
    }
    trace_model("bep_0049_printed", 49, events);
    Ok(())
}

#[tokio::test]
async fn bep_0049_copying_a_reported_link_preserves_the_original_selection() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let mut coordinator = downloads(&db);
    for archive in [false, true] {
        let target = if archive {
            HashMap::from([(b"archive".to_vec(), Int(1))])
        } else {
            HashMap::new()
        };
        let hash = store(&db, target).await?;
        let key = if archive { "archive next" } else { "prev" };
        let link = format!(
            "magnet:?xt=urn:btih:{}&so=2&tr=http://127.0.0.1/secret&x.pe=127.0.0.1:5555",
            hex::encode(hash)
        );
        let head = store(
            &db,
            HashMap::from([(key.as_bytes().to_vec(), Bytes(link.into_bytes()))]),
        )
        .await?;
        let request = DistributedFeedRequest {
            reference: Some(Reference::Magnet(format!(
                "magnet:?xt=urn:btih:{}",
                hex::encode(head)
            ))),
            ..Default::default()
        };
        let report = inspect(&mut coordinator, request.clone()).await?;
        let printed = if archive {
            report.archive_next
        } else {
            report.previous
        }
        .context("missing edition link")?;
        let followed = inspect(
            &mut coordinator,
            DistributedFeedRequest {
                previous: u32::from(!archive),
                archives: u32::from(archive),
                ..request
            },
        )
        .await?;
        let copied = inspect(
            &mut coordinator,
            DistributedFeedRequest {
                reference: Some(Reference::Magnet(printed)),
                ..Default::default()
            },
        )
        .await?;
        assert!(followed.items.iter().map(|item| item.file_index).eq([2]));
        assert_eq!(copied, followed);
        assert!(db.selected_files(&hash).await?.is_empty());
    }
    Ok(())
}

async fn inspect(
    coordinator: &mut DownloadCoordinator,
    request: DistributedFeedRequest,
) -> Result<DistributedFeedResponse> {
    coordinator
        .resolver()
        .prepare_feed(request, None::<&Published>)
        .await?
        .apply(coordinator)
        .await
}
