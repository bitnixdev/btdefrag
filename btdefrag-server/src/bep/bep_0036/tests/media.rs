use super::*;

#[test]
#[ignore = "requires spock"]
fn spock_bep_0036_media() -> Result<()> {
    let empty = channel("")?;
    let mut run = vec![json!({"state":{"path":empty.entries.len(),"ttl":empty.seconds}})];
    let others = [
        "",
        r#"<m:content type="image/jpeg" url="https://feed.example/2" fileSize="2048"/>"#,
        r#"<m:content type="application/x-bittorrent" url="https://feed.example/2" filesize="777"/>"#,
        r#"<m:content type="application/x-bittorrent" fileSize="1024"/>"#,
        r#"<m:content type="image/jpeg" url="https://feed.example/1" fileSize="512"/>"#,
    ];
    let matching = r#"<m:content type="application/x-bittorrent" url="https://feed.example/1" fileSize="12216320"/>"#;
    let enclosure = r#"<enclosure type="application/x-bittorrent" url="https://feed.example/1" length="12216"/>"#;
    for (other, extra) in others.iter().enumerate() {
        for media in [matching, ""] {
            for main in ["", enclosure] {
                for first in [true, false] {
                    let tags = if first {
                        format!("{extra}{media}{main}")
                    } else {
                        format!("{main}{media}{extra}")
                    };
                    for ttl in ["<ttl>17</ttl>", ""] {
                        let feed = channel(&format!("{ttl}<item>{tags}</item>"))?;
                        let selected = feed.entries.first();
                        let path = selected
                            .map(|item| item.link.0.path().trim_start_matches('/').parse::<u8>())
                            .transpose()?
                            .unwrap_or_default();
                        run.push(json!({
                            "action": "read",
                            "args": [!media.is_empty(), !main.is_empty(), other, first, !ttl.is_empty()],
                            "state": {
                                "path": path,
                                "length": selected.and_then(|item| item.torrent_bytes).unwrap_or_default(),
                                "content": selected.and_then(|item| item.content_bytes).unwrap_or_default(),
                                "ttl": feed.seconds
                            }
                        }));
                    }
                }
            }
        }
    }
    conformance::trace_model("bep_0036_media", 36, run);
    Ok(())
}

#[test]
fn sizes_survive_qualified_attributes_and_supplemental_tracker_hints() -> Result<()> {
    let link = format!("magnet:?xt=urn:btih:{}&amp;so=1", "07".repeat(20));
    let entries = channel(&format!(
        r#"<item>
            <enclosure type="application/x-bittorrent" url="{link}"/>
            <m:content url="{link}" fileSize="0"/>
            <t:torrent><t:trackers><t:tracker>https://tracker.example/announce</t:tracker></t:trackers></t:torrent>
        </item>
        <item>
            <enclosure type="application/x-bittorrent" url="https://feed.example/1"/>
            <m:content url="https://feed.example/1" fileSize="77"/>
            <t:contentlength>123</t:contentlength>
        </item>"#
    ))?.entries;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].content_bytes, Some(0));
    assert_eq!(entries[0].torrent_bytes, None);
    assert_eq!(
        Magnet::try_from(entries[0].link.0.as_str())?
            .trackers()
            .next(),
        Some("https://tracker.example/announce")
    );
    assert_eq!(entries[1].content_bytes, Some(123));
    Ok(())
}
