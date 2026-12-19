//! Observe the actual HTTP request and BEP 41 datagram on a two-tier switch.
//! Only the local DNS TXT policy is injected.
use super::*;
use crate::bep::{
    bep_0027::{Discovery, TrackerRegistry},
    conformance,
};
use axum::{
    Router,
    extract::{Path, RawQuery},
    routing::get,
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::{sync::Mutex, time::Duration};
use tokio::{
    net::{TcpListener, UdpSocket},
    task::JoinSet,
    time::timeout,
};

#[derive(Default)]
struct Traffic {
    calls: Vec<u8>,
    keys: usize,
    auth: bool,
}

impl Traffic {
    fn http(&mut self, tier: u8, raw: &str) -> &'static str {
        self.calls.push(tier);
        for (name, value) in url::form_urlencoded::parse(raw.as_bytes()) {
            if name.eq_ignore_ascii_case("key") {
                self.keys += 1;
                self.auth |= value == "auth+token";
            }
        }
        if tier == 0 && !raw.contains("event=started") {
            "d14:failure reason4:busy8:retry in5:nevere"
        } else {
            "d8:intervali300e5:peers0:e"
        }
    }

    async fn observe(
        log: &Mutex<Self>,
        session: &mut TrackerSession,
        event: AnnounceEvent,
    ) -> Value {
        let scope = session.peer_task(std::future::ready(()));
        let notices = session.announce(event, 1, 2).collect::<Vec<_>>().await;
        let traffic = std::mem::take(&mut *log.lock().unwrap());
        json!({
            "calls":traffic.calls,
            "keys":traffic.keys,
            "auth":traffic.auth,
            "expired":scope.await.is_none(),
            "changed":notices.iter().any(|n| matches!(n,Announcement::TrackerChanged)),
            "accepted":notices.iter().any(|n| matches!(n,Announcement::Response{..})),
        })
    }
}

#[derive(Clone, Copy)]
struct Backup {
    query: &'static str,
    suffix: &'static str,
}

impl Backup {
    async fn replay(self, restricted: bool, permitted: bool) -> Result<Vec<Value>> {
        let http = TcpListener::bind("127.0.0.1:0").await?;
        let tcp_port = http.local_addr()?.port();
        let udp = UdpSocket::bind("127.0.0.1:0").await?;
        let udp_port = udp.local_addr()?.port();
        let policy = if permitted {
            format!("BITTORRENT TCP:{tcp_port} UDP:{udp_port}")
        } else {
            "BITTORRENT DENY ALL".into()
        };
        let client = TrackerClient::for_listener(&http, &[])?.with_loopback_txt(&policy);
        let backup = if self.query == "URLData" {
            format!("udp://localhost:{udp_port}/1{}", self.suffix)
        } else {
            format!("http://localhost:{tcp_port}/1{}", self.suffix)
        };
        let discovery = if restricted {
            Discovery::TrackerOnly
        } else {
            Discovery::Public
        };
        let tiers = vec![vec![format!("http://127.0.0.1:{tcp_port}/0")], vec![backup]];
        let mut session = TrackerSession::new(
            Arc::new(client),
            AnnounceList::from_tiers_unshuffled(tiers),
            TrackerRegistry::default().participate([9; 20], discovery),
            [9; 20],
            [8; 20],
            std::num::NonZeroU16::new(6881),
            3,
        );
        let traffic = Arc::new(Mutex::new(Traffic::default()));
        let web = traffic.clone();
        let app = Router::new().route(
            "/{tier}",
            get(
                move |Path(tier): Path<u8>, RawQuery(query): RawQuery| async move {
                    web.lock().unwrap().http(tier, &query.unwrap_or_default())
                },
            ),
        );
        let mut servers = JoinSet::new();
        servers.spawn(async move { axum::serve(http, app).await.unwrap() });
        let wire = traffic.clone();
        let key = session.key;
        servers.spawn(async move {
            let mut packet = [0; 2048];
            loop {
                let (n, source) = udp.recv_from(&mut packet).await.unwrap();
                let mut reply = packet[8..16].to_vec();
                match u32::from_be_bytes(packet[8..12].try_into().unwrap()) {
                    0 => reply.extend(19u64.to_be_bytes()),
                    1 => {
                        let path = format!("/1{}", self.suffix);
                        let mut seen = wire.lock().unwrap();
                        seen.calls.push(2);
                        if packet[88..92] == key.to_be_bytes()
                            && packet[98..100] == [2, path.len() as u8]
                            && &packet[100..n] == path.as_bytes()
                        {
                            seen.keys += 1;
                        }
                        reply.extend(300u32.to_be_bytes());
                        reply.extend([0; 8]);
                    }
                    _ => panic!("unexpected UDP operation"),
                }
                udp.send_to(&reply, source).await.unwrap();
            }
        });
        let empty = traffic.lock().unwrap().calls.clone();
        let start = Traffic::observe(&traffic, &mut session, AnnounceEvent::Started).await;
        let refresh = Traffic::observe(&traffic, &mut session, AnnounceEvent::None).await;
        let stop = Traffic::observe(&traffic, &mut session, AnnounceEvent::Stopped).await;
        Ok(vec![
            json!({"state":{"calls":empty}}),
            json!({"action":"start","args":[restricted],"state":start}),
            json!({"action":"refresh","args":[self.query,permitted],"state":refresh}),
            json!({"action":"stop","args":[],"state":stop}),
        ])
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_announce() -> Result<()> {
    for (query, suffix) in [
        ("Authentication", "?token=value&%6bey=auth%2Btoken&"),
        ("Conflicting", "?token=ok&%69nfo%5Fhash=other"),
        ("Conflicting", "?%69pv6=2001:db8::7"),
        ("Conflicting", "?event=stopped"),
        ("Duplicate", "?key=a&%6bey=b"),
        ("Opaque", "?passkey=a%26info_hash%3Db"),
        ("URLData", "?key=opaque&info_hash=token"),
    ] {
        for restricted in [true, false] {
            for permitted in [true, false] {
                let case = Backup { query, suffix };
                let states =
                    timeout(Duration::from_secs(4), case.replay(restricted, permitted)).await??;
                conformance::trace_model("bep_0003_announce", 3, states);
            }
        }
    }
    Ok(())
}
