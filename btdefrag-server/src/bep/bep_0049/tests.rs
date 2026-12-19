use super::*;
use crate::{
    bep::conformance::{trace, trace_model},
    torrent::Verification,
};
use btdefrag_proto::btdefrag::DistributedFeedResponse;
use clap::Parser;
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::{collections::HashMap, fs};

pub(crate) const CONTENT: [&[u8]; 4] = [b"HEAD", b"meta", b"data", b"\0\0\0\0"];
type Fields = HashMap<Vec<u8>, Value>;

/// Deliberately provide the same stale hint and filename for different
/// contents. Only the authenticated piece hashes may drive validation.
fn fixture(marker: Option<Value>, multi: bool, hints: [u8; 3]) -> Result<Vec<u8>> {
    let mut info = Fields::from([
        (b"name".to_vec(), Bytes(b"edition".to_vec())),
        (b"piece length".to_vec(), Int(4)),
        (
            b"pieces".to_vec(),
            Bytes(CONTENT.iter().flat_map(Sha1::digest).collect()),
        ),
    ]);
    if let Some(marker) = marker {
        info.insert(b"bep49".to_vec(), marker);
    }
    if multi {
        let mut files = Vec::new();
        for (index, hint) in hints.into_iter().enumerate() {
            let path = if index == 1 {
                vec![Bytes(b"meta".to_vec()), Bytes(b"index".to_vec())]
            } else {
                vec![Bytes(b"release.torrent".to_vec())]
            };
            let mut file =
                Fields::from([(b"length".to_vec(), Int(4)), (b"path".to_vec(), List(path))]);
            if hint != 0 {
                file.insert(
                    b"sha1".to_vec(),
                    Bytes(vec![0; if hint == 1 { 20 } else { 19 }]),
                );
            }
            files.push(Dict(file));
        }
        files.push(Dict(Fields::from([
            (b"path".to_vec(), List(vec![Bytes(b"gap".to_vec())])),
            (b"length".to_vec(), Int(4)),
            (b"attr".to_vec(), Bytes(b"p".to_vec())),
        ])));
        info.insert(b"files".to_vec(), List(files));
    } else {
        info.insert(b"length".to_vec(), Int(16));
        info.insert(b"sha1".to_vec(), Bytes(vec![0; 20]));
    }
    Ok(serde_bencode::to_bytes(&Dict(Fields::from([(
        b"info".to_vec(),
        Dict(info),
    )])))?)
}

pub(crate) fn torrent(links: Fields) -> Result<Vec<u8>> {
    fixture(Some(Dict(links)), true, [1, 0, 1])
}

fn describe(bytes: &[u8], publisher: Option<&UpdateSource>) -> Result<DistributedFeedResponse> {
    Ok(Edition::try_from(&Metainfo::parse(bytes)?)?
        .select(&FileSelection::default(), &[])?
        .report(publisher, Vec::new()))
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0049() -> Result<()> {
    let exact = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
    let embedded = format!("magnet:?xs=urn:btpk:{}", "cd".repeat(32));
    let lookup = format!("magnet:?xs=urn:btpk:{}&s=01", "ef".repeat(32));
    let authority = UpdateSource::try_from(lookup.as_str())?;
    let mut events = vec![
        json!({"state":{"accepted":false,"archive":false,"older":false,"previous":false,"source":0}}),
    ];
    for code in 0..81 {
        let [role, prev, older, source] = [code % 3, code / 3 % 3, code / 9 % 3, code / 27];
        let mut links = Fields::new();
        if role != 0 {
            links.insert(b"archive".to_vec(), Int(role));
        }
        for (key, kind, right, wrong) in [
            ("prev", prev, &exact, &embedded),
            ("archive next", older, &exact, &embedded),
            ("bep46 source", source, &embedded, &exact),
        ] {
            if kind != 0 {
                let link = if kind == 1 { right } else { wrong };
                links.insert(key.as_bytes().to_vec(), Bytes(link.as_bytes().to_vec()));
            }
        }
        let bytes = torrent(links)?;
        for pinned in [false, true] {
            let observed = describe(&bytes, pinned.then_some(&authority));
            let accepted = observed.is_ok();
            let edition = observed.unwrap_or_default();
            let actual = match edition.update_source {
                None => 0,
                Some(link) if link == embedded => 1,
                Some(link) if link == lookup => 2,
                Some(_) => bail!("unknown publisher"),
            };
            events.push(json!({"action":"inspect","args":[role,prev,older,source,pinned],"state":{
                "accepted":accepted,"archive":edition.archive,"older":edition.archive_next.is_some(),
                "previous":edition.previous.is_some(),"source":actual,
            }}));
        }
    }
    trace(49, events);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0049_items() -> Result<()> {
    let mut events = vec![json!({"state":{"accepted":false,"items":[]}})];
    for code in 0u8..81 {
        let [marker, first, second, nested] = [code % 3, code / 3 % 3, code / 9 % 3, code / 27];
        let field = match marker {
            0 => None,
            1 => Some(Dict(Fields::new())),
            _ => Some(Int(1)),
        };
        for multi in [false, true] {
            let bytes = fixture(field.clone(), multi, [first, nested, second])?;
            let observed = describe(&bytes, None);
            let accepted = observed.is_ok();
            let items = observed
                .unwrap_or_default()
                .items
                .into_iter()
                .map(|item| item.file_index)
                .collect::<Vec<_>>();
            events.push(json!({"action":"index","args":[marker,multi,first,second,nested],"state":{"accepted":accepted,"items":items}}));
        }
    }
    trace_model("bep_0049_items", 49, events);
    Ok(())
}

#[test]
fn links_retain_exact_topics_without_disclosing_contacts() -> Result<()> {
    let topics = format!(
        "magnet:?xt=urn:btih:{}&xt=urn:btmh:1220{}",
        "ab".repeat(20),
        "cd".repeat(32)
    );
    let link = format!("{topics}&tr=https%3A%2F%2Ftracker.invalid%2Fsecret&x.pe=127.0.0.1:5555");
    let bytes = torrent(Fields::from([
        (b"archive".to_vec(), Int(0)),
        (b"unknown extension".to_vec(), Int(42)),
        (b"prev".to_vec(), Bytes(link.into_bytes())),
    ]))?;
    let feed = Edition::try_from(&Metainfo::parse(&bytes)?)?;
    let inspected = feed.follow(Hop::Previous, FeedContacts::PublicIps)?;
    assert!(inspected.peers().next().is_none());
    assert!(inspected.trackers().next().is_none());
    let trusted = feed.follow(Hop::Previous, FeedContacts::TrustedNames)?;
    assert!(trusted.peers().next().is_none());
    assert_eq!(
        trusted.trackers().next(),
        Some("https://tracker.invalid/secret")
    );
    let report = feed
        .select(&FileSelection::default(), &[])?
        .report(None, Vec::new());
    assert_eq!(report.previous, Some(topics));
    assert_eq!(report.items.len(), 2);
    assert_eq!(report.items[0].name, report.items[1].name);
    for field in [
        Bytes(vec![0xff]),
        Int(1),
        Bytes(b"https://invalid.example".to_vec()),
    ] {
        assert!(describe(&torrent(Fields::from([(b"prev".to_vec(), field)]))?, None).is_err());
    }
    Ok(())
}

#[derive(Parser)]
struct Publisher {
    #[command(flatten)]
    create: CreateFeed,
}

#[test]
fn publisher_preserves_insertion_order_file_hints_and_boundary_pieces() -> Result<()> {
    let root = tempfile::tempdir()?;
    let oldest = root.path().join("z.torrent");
    let newest = root.path().join("a.bin");
    let output = root.path().join("feed.torrent");
    let envelope = b"d4:infode7:foreign3:rawe";
    fs::write(&oldest, envelope)?;
    for total in [16_383usize, 16_384, 16_385, 131_073] {
        let later = vec![0xb7; total - envelope.len()];
        fs::write(&newest, &later)?;
        let publish = || {
            Publisher::try_parse_from([
                "create-feed",
                "--name",
                "feed",
                "--piece-length",
                "16384",
                "--output",
                output.to_str().unwrap(),
                oldest.to_str().unwrap(),
                newest.to_str().unwrap(),
            ])
        };
        publish()?.create.execute()?;
        let original = fs::read(&output)?;
        let edition = describe(&original, None)?;
        assert_eq!(edition.items.len(), 2);
        for (item, (name, data)) in edition.items.iter().zip([
            ("z.torrent", envelope.as_slice()),
            ("a.bin", later.as_slice()),
        ]) {
            assert_eq!(item.name, name);
            assert_eq!(item.length, data.len() as u64);
            assert_eq!(item.sha1_hint, hex::encode(Sha1::digest(data)));
        }
        let meta = Metainfo::parse(&original)?;
        let mut content = [envelope.as_slice(), later.as_slice()].concat();
        content.resize(total.next_multiple_of(16_384), 0);
        assert_eq!(meta.total_size() as usize, content.len());
        assert_eq!(
            meta.file_metas.last().unwrap().is_padding(),
            total % 16_384 != 0
        );
        let Verification::V1(hashes) = meta.verification else {
            bail!("expected v1")
        };
        let (pieces, tail) = content.as_chunks::<16_384>();
        assert!(tail.is_empty());
        assert!(
            hashes
                .iter()
                .map(|hash| hash.as_slice())
                .eq(pieces.iter().map(|piece| Sha1::digest(piece).to_vec()))
        );
        fs::write(&newest, b"replacement")?;
        assert!(publish()?.create.execute().is_err());
        assert_eq!(fs::read(&output)?, original);
        fs::remove_file(&output)?;
    }
    Ok(())
}

#[test]
fn publisher_rejects_ambiguous_items_and_invalid_links() -> Result<()> {
    let root = tempfile::tempdir()?;
    let output = root.path().join("feed.torrent");
    let file = root.path().join("item");
    fs::write(&file, b"data")?;
    let item = file.to_str().unwrap();
    for extra in [
        vec![item],
        vec!["--previous", "bogus"],
        vec!["--archive", "--bep46-source", "bogus"],
        vec!["--piece-length", "16385"],
        vec!["--originator", item],
        vec!["--update-url", "file:///path"],
        vec!["--update-url", "https://user:password@example.org/"],
        vec!["--update-url", "https://updates.example/?%69nfo_hash=bad"],
    ] {
        let mut args = vec![
            "create-feed",
            "--name",
            "feed",
            "--output",
            output.to_str().unwrap(),
            item,
        ];
        args.extend(extra);
        if let Ok(parsed) = Publisher::try_parse_from(args) {
            assert!(parsed.create.execute().is_err());
        }
        assert!(!output.exists());
    }
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0049_tracker_hints() -> Result<()> {
    let mut events = vec![json!({"state":{"trackers":0,"peers":0,"eligible":[],"exact":false}})];
    let hosts = [
        "8.8.8.8",
        "[2606:4700:4700::1111]",
        "feed.example",
        "127.0.0.1",
        "tracker.LOCAL.",
        "[::ffff:127.0.0.1]",
        "user:pw@feed.example",
        "192.168.1.7",
        "0x7f.0x0.0x0.1",
    ];
    for (protocol, scheme) in ["http", "https", "udp"].iter().enumerate() {
        for (host, name) in hosts.iter().enumerate() {
            let tracker = format!("{scheme}://{name}:8765/announce");
            let mut url = url::Url::parse(&format!(
                "magnet:?xt=urn:btih:{}&x.pe=127.0.0.1:55&so=0&so=2",
                "07".repeat(20)
            ))?;
            url.query_pairs_mut().append_pair("tr", &tracker);
            let bytes = torrent(Fields::from([(
                b"archive next".to_vec(),
                Bytes(url.as_str().as_bytes().to_vec()),
            )]))?;
            let feed = Edition::try_from(&Metainfo::parse(&bytes)?)?;
            for trust in [false, true] {
                let policy = if trust {
                    FeedContacts::TrustedNames
                } else {
                    FeedContacts::PublicIps
                };
                let link = feed.follow(Hop::Archive, policy)?;
                let eligible = FileSelection::try_from(&link)?
                    .pending(4, &HashSet::new())?
                    .collect::<Vec<_>>();
                events.push(json!({"action":"follow","args":[protocol,host,trust],"state":{
                  "trackers":link.trackers().count(),"peers":link.peers().count(),"eligible":eligible,"exact":link.wire_hash()==[7;20]
                }}));
            }
        }
    }
    trace_model("bep_0049_tracker_hints", 49, events);
    Ok(())
}
