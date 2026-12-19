use crate::bep::{bep_0007::AnnounceSources, bep_0015::UdpTrackerClient, conformance};
use crate::tracker::{AnnounceEvent, AnnounceRequest};
use anyhow::Result;
use serde_json::{Value, json};
use tokio::{
    net::UdpSocket,
    time::{Duration, timeout},
};

struct Tracker(UdpSocket);

impl Tracker {
    fn request(&self, suffix: &str) -> Result<AnnounceRequest> {
        Ok(AnnounceRequest {
            tracker_url: format!("udp://user:secret@{}{suffix}", self.0.local_addr()?),
            info_hash: [0x41; 20],
            peer_id: [0x15; 20],
            port: 6881,
            downloaded: 0,
            left: 1,
            uploaded: 0,
            event: AnnounceEvent::Started,
            compact: true,
            key: 42,
            numwant: None,
        })
    }

    async fn respond(&self) -> Result<Value> {
        let mut buffer = [0; 2048];
        let (size, sender) = self.0.recv_from(&mut buffer).await?;
        let packet = &buffer[..size];
        let code = u32::from_be_bytes(packet[8..12].try_into()?);
        let mut response = packet[8..16].to_vec();
        response.resize(if code == 0 { 16 } else { 20 }, 0);
        self.0.send_to(&response, sender).await?;
        Ok(json!({"code":code,"size":size,"tail":packet.get(98..).unwrap_or_default()}))
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0041() -> Result<()> {
    let tracker = Tracker(UdpSocket::bind("127.0.0.1:0").await?);
    let client = UdpTrackerClient::from_sources(AnnounceSources::default())?;
    let full = format!("/{}", "x".repeat(254));
    let targets = [
        ("directory", "/dir?a=b&c=d".to_owned()),
        ("bare", String::new()),
        ("query", "?a=b".to_owned()),
        ("delimiter", "/?".to_owned()),
        ("escaped", "/%2F?x=%2b+#secret".to_owned()),
        ("fragment", "#private?pass=key".to_owned()),
        ("full", full.clone()),
        ("split", format!("{full}z")),
        ("third", format!("{full}{}z", "y".repeat(255))),
    ];
    let send = async {
        for (_, suffix) in &targets {
            client.announce(&tracker.request(suffix)?).await?;
        }
        client
            .scrape(&tracker.request("/dir?a=b&c=d")?.tracker_url, &[[0x41; 20]])
            .await?;
        Ok::<_, anyhow::Error>(())
    };
    let capture = async {
        let mut run = vec![json!({"state":tracker.respond().await?})];
        for (name, _) in &targets {
            run.push(json!({"action":"announce","args":[name],"state":tracker.respond().await?}));
        }
        run.push(json!({"action":"scrape","args":[],"state":tracker.respond().await?}));
        Ok::<_, anyhow::Error>(run)
    };
    let (_, run) = timeout(Duration::from_secs(3), async {
        tokio::try_join!(send, capture)
    })
    .await??;
    conformance::trace(41, run);
    Ok(())
}

#[test]
fn bep_examples_preserve_explicit_empty_and_end_of_options() -> Result<()> {
    use super::AnnounceOptions;
    let mut padded = b"\x02\x0c/dir?a=b&c=d\x01\x01\x00".to_vec();
    padded.extend_from_slice(&[2, 1, b'!', 2]);
    let options = AnnounceOptions::try_from(padded.as_slice())?;
    assert_eq!(
        Option::<Vec<u8>>::from(options).as_deref(),
        Some(b"/dir?a=b&c=d".as_slice())
    );
    let mut explicit = vec![];
    AnnounceOptions::try_from(&[2, 0][..])?.append(&mut explicit)?;
    assert_eq!(explicit, [2, 0]);
    for short in [&[2][..], &[3], &[2, 2, 47], &[2, 1, 47, 255, 2, 1]] {
        assert!(AnnounceOptions::try_from(short).is_err(), "{short:?}");
    }
    Ok(())
}

#[test]
fn every_split_preserves_opaque_url_data_amid_padding_and_unknown_options() -> Result<()> {
    use super::AnnounceOptions;
    let path = b"/%F0%9F%93%81?auth=AA%2B%2F+&k=1&k=2&empty=";
    for split in 0..=path.len() {
        let (a, b) = path.split_at(split);
        let mut encoded = vec![2, u8::try_from(a.len())?];
        encoded.extend_from_slice(a);
        encoded.extend_from_slice(&[1, 3, 4, 0, 1, 2, 255, 255, 0, 1, 2, u8::try_from(b.len())?]);
        encoded.extend_from_slice(b);
        let options = AnnounceOptions::try_from(encoded.as_slice())?;
        assert_eq!(
            Option::<Vec<u8>>::from(options).as_deref(),
            Some(path.as_slice()),
            "split {split}"
        );
    }
    Ok(())
}

#[test]
fn round_trip_across_chunk_and_datagram_boundaries() -> Result<()> {
    use super::AnnounceOptions;
    use url::Url;
    // 254 full options and a 149-byte final one exhaust the non-jumbo UDP budget.
    for size in (1..=766).chain([64_770, 64_771, 64_919, 64_920]) {
        let suffix = format!("?{}", "x".repeat(size - 1));
        let url = Url::parse(&format!("udp://[::1]:6969{suffix}#redacted"))?;
        let mut bytes = vec![0; 98];
        let result = AnnounceOptions::from(&url).append(&mut bytes);
        if size == 64_920 {
            assert!(result.is_err());
            assert_eq!(bytes.len(), 98);
            continue;
        }
        result?;
        let options = AnnounceOptions::try_from(&bytes[98..])?;
        assert_eq!(
            Option::<Vec<u8>>::from(options).as_deref(),
            Some(suffix.as_bytes()),
            "size {size}"
        );
        if size == 64_919 {
            assert_eq!(bytes.len(), 65_527);
            bytes.push(1);
            assert!(AnnounceOptions::try_from(&bytes[98..]).is_err());
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0041_options() {
    let observe = |bytes: &[u8]| {
        let result = super::AnnounceOptions::try_from(bytes);
        let valid = result.is_ok();
        let data = result.ok().and_then(Option::<Vec<u8>>::from);
        json!({"valid": valid, "present": data.is_some(), "data": data.unwrap_or_default()})
    };
    let mut run = vec![json!({"state":observe(&[])})];
    for first in [0, 1, 2, 3, 255] {
        for second in [0, 1, 2, 3, 255] {
            for empty in [false, true] {
                for (suffix, tail) in [
                    ("clean", &[][..]),
                    ("no_length", &[255]),
                    ("short_body", &[2, 1]),
                ] {
                    let mut bytes = vec![first];
                    if first >= 2 {
                        bytes.extend_from_slice(if empty { &[0][..] } else { &[1, b'/'] });
                    }
                    bytes.push(second);
                    if second >= 2 {
                        bytes.extend_from_slice(&[1, b'?']);
                    }
                    bytes.extend_from_slice(tail);
                    run.push(json!({"action":"parse","args":[first,second,empty,suffix],"state":observe(&bytes)}));
                }
            }
        }
    }
    conformance::trace_model("bep_0041_options", 41, run);
}
