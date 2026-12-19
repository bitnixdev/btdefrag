use super::*;
use crate::{
    bep::{bep_0003::piece::PieceHash, conformance},
    storage::output::OutputFile,
    tracker::TrackerClient,
};
use axum::{
    Router,
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU8, AtomicUsize, Ordering::SeqCst},
};

struct Catalog {
    private: bool,
    merkle: bool,
    multi: bool,
}
impl Catalog {
    fn torrent(&self, roots: Option<Value>) -> Result<Metainfo> {
        let mut info = HashMap::from([
            (b"name".to_vec(), Bytes(b"archive +%?.bin".to_vec())),
            (b"piece length".to_vec(), Int(4)),
            (
                b"pieces".to_vec(),
                Bytes(
                    [
                        Sha1::digest(b"abcd").to_vec(),
                        Sha1::digest(b"efgh").to_vec(),
                    ]
                    .concat(),
                ),
            ),
            (b"private".to_vec(), Int(self.private as i64)),
        ]);
        if self.multi {
            info.insert(
                b"files".to_vec(),
                List(vec![Dict(
                    [
                        (b"length".to_vec(), Int(8)),
                        (
                            b"path".to_vec(),
                            List(vec![Bytes(b"dir".to_vec()), Bytes(b"f #2.bin".to_vec())]),
                        ),
                    ]
                    .into(),
                )]),
            );
        } else {
            info.insert(b"length".to_vec(), Int(8));
        }
        let mut root = HashMap::from([(b"info".to_vec(), Dict(info.clone()))]);
        if let Some(urls) = roots {
            root.insert(b"url-list".to_vec(), urls);
        }
        let meta = Metainfo::parse(&serde_bencode::to_bytes(&Dict(root))?)?;
        if !self.merkle {
            return Ok(meta);
        }
        // Replay a stored BEP 30 identity against previously cached URLs.
        info.remove(b"pieces".as_slice());
        info.insert(b"root hash".to_vec(), Bytes(vec![7; 20]));
        Ok(Metainfo {
            info_dict_bytes: serde_bencode::to_bytes(&Dict(info))?,
            ..meta
        })
    }

    fn observe(&self, kind: u8, directory: bool) -> Result<serde_json::Value> {
        let path = if directory { "base/" } else { "file" };
        let url = Bytes(format!("https://host.invalid/{path}?token=x%2By#frag").into_bytes());
        let roots = match kind {
            0 => Some(url),
            1 => Some(List(vec![
                Int(0),
                Bytes(vec![255]),
                url.clone(),
                url,
                Bytes(b"invalid".to_vec()),
                Bytes(b"http://other.invalid/".to_vec()),
            ])),
            2 => Some(Bytes(b"ftp://mirror.invalid/archive".to_vec())),
            3 => None,
            _ => Some(Bytes(b"https://user:password@mirror.invalid/".to_vec())),
        };
        let meta = self.torrent(roots)?;
        let restricted = !WebSeeds::permits(&meta.info_dict_bytes)?;
        let Some(web) = meta.web_seeds.bind(&meta, &[(0, 0)])? else {
            return Ok(json!({"count":0,"first":0,"restricted":restricted}));
        };
        let Endpoint::Root(base) = &web.endpoints[0] else {
            unreachable!()
        };
        let target = web.files.first_target(base)?;
        assert_eq!(target.query(), Some("token=x%2By"));
        assert_eq!(target.fragment(), None);
        let first = match target.path() {
            "/file" => 1,
            "/base/archive%20+%25%3F.bin" => 2,
            "/base/archive%20+%25%3F.bin/dir/f%20%232.bin"
            | "/file/archive%20+%25%3F.bin/dir/f%20%232.bin" => 3,
            _ => 4,
        };
        Ok(json!({"count":web.endpoints.len(),"first":first,"restricted":restricted}))
    }
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0019() -> Result<()> {
    let empty = Catalog {
        private: false,
        merkle: false,
        multi: false,
    };
    let mut run = vec![json!({"state":empty.observe(3,false)?})];
    for flags in 0..16 {
        let (private, merkle, multi, directory) = (
            flags & 1 != 0,
            flags & 2 != 0,
            flags & 4 != 0,
            flags & 8 != 0,
        );
        let catalog = Catalog {
            private,
            merkle,
            multi,
        };
        for kind in 0..=4 {
            run.push(json!({"action":"load","args":[kind,private,merkle,multi,directory],"state":catalog.observe(kind,directory)?}));
        }
    }
    conformance::trace(19, run);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0019_mirror() -> Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/file", listener.local_addr()?);
    let replies = Arc::new((AtomicU8::new(0), AtomicUsize::new(0)));
    let traffic = replies.clone();
    let router = Router::new().fallback(get(move |headers: HeaderMap| {
        let kind = traffic.0.load(SeqCst);
        traffic.1.fetch_add(1, SeqCst);
        async move {
            use StatusCode as S;
            let (status, span, data) = match kind {
                1 => (S::PARTIAL_CONTENT, "bytes 4-7/8", "efgX"),
                2 => (S::SERVICE_UNAVAILABLE, "", ""),
                3 => (S::OK, "", "efgh"),
                4 => (S::PARTIAL_CONTENT, "bytes 0-3/8", "efgh"),
                5 => (S::PARTIAL_CONTENT, "bytes 4-7/8", "efg"),
                6 => (S::PARTIAL_CONTENT, "bytes 4-7/8", "efghi"),
                7 => (S::TEMPORARY_REDIRECT, "", ""),
                _ => (S::PARTIAL_CONTENT, "bytes 4-7/8", "efgh"),
            };
            if headers["range"] != "bytes=4-7" || headers["accept-encoding"] != "identity" {
                return (S::BAD_REQUEST, [("content-range", "")], "");
            }
            (
                status,
                [if kind == 7 {
                    ("location", "/other")
                } else {
                    ("content-range", span)
                }],
                data,
            )
        }
    }));
    let (done, stop) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stop.await;
            })
            .await
    });
    let access = WebAccess::loopback(Arc::new(TrackerClient::new()));
    let meta = Catalog {
        private: false,
        merkle: false,
        multi: false,
    }
    .torrent(Some(Bytes(url.into_bytes())))?;
    let hash = PieceHash::from(<[u8; 20]>::from(Sha1::digest(b"efgh")));
    let map = PieceMap::new(4, 8, 0, 8);
    for first in 0..=7 {
        let web = meta.web_seeds.bind(&meta, &[(0, 0)])?.unwrap();
        let endpoint = access.for_swarm().lease(&web.endpoints[0]);
        let mut run =
            vec![json!({"state":{"retired":endpoint.session.lock().await.due.is_none()}})];
        for (kind, elapsed) in [(first, false), (0, false), (0, true)] {
            if elapsed {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(31)).await;
                tokio::time::resume();
            }
            replies.0.store(kind, SeqCst);
            replies.1.store(0, SeqCst);
            let reply = endpoint
                .attempt(&access, &web.files, map, 4..8, &|index, bytes| {
                    Ok(index == 1 && hash.matches(bytes))
                })
                .await?;
            let sent = replies.1.load(SeqCst);
            assert!(sent <= 1, "followed redirect");
            let due = endpoint.session.lock().await.due;
            let accepted = matches!(reply,Attempt::Reply(batch) if !batch.pieces.is_empty());
            run.push(json!({"action":"attempt","args":[kind,elapsed],"state":{
                "cooling":due.is_some_and(|when|when>Instant::now()),"retired":due.is_none(),
                "contacted":sent==1,"accepted":accepted,
            }}));
        }
        conformance::trace_model("bep_0019_mirror", 19, run);
    }
    done.send(()).unwrap();
    server.await??;
    Ok(())
}

#[test]
fn retain_non_http_metadata_without_connecting() -> Result<()> {
    let catalog = Catalog {
        private: false,
        merkle: false,
        multi: false,
    };
    let meta = catalog.torrent(Some(Bytes(b"ftp://host.invalid/file".to_vec())))?;
    let serialized = serde_json::to_vec(&meta.web_seeds)?;
    let stored: WebSeeds = serde_json::from_slice(&serialized)?;
    assert_eq!(stored.roots, ["ftp://host.invalid/file"]);
    assert!(stored.bind(&meta, &[(0, 0)])?.is_none());
    Ok(())
}

#[test]
fn untrusted_hosts_never_build_a_local_client() -> Result<()> {
    let access = WebAccess::new(Arc::new(TrackerClient::new()));
    for host in [
        "localhost",
        "printer",
        "archive.local.",
        "sub.localhost.",
        "127.0.0.1",
        "0x7f000001",
        "169.254.169.254",
        "10.0.0.1",
        "192.168.1.1",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "[fd00::1]",
    ] {
        assert!(
            access
                .client(&Url::parse(&format!("http://{host}/"))?)
                .is_err(),
            "{host}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn largest_gap_matches_each_eight_byte_coverage_pattern() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let target = dir.path().join("sample");
    for mask in 0..=255u8 {
        let mut file = OutputFile::temporary(&target, 8).await?;
        for byte in (0..8).rev() {
            if mask & (1 << byte) != 0 {
                file.write(byte, b"x").await?;
            }
        }
        let expected = (1..=8).rev().find_map(|size| {
            (0..=8 - size)
                .map(|start| start..start + size)
                .find(|range| range.clone().all(|byte| mask & (1 << byte) == 0))
        });
        assert_eq!(file.largest_gap(), expected, "coverage {mask:08b}");
    }
    Ok(())
}
