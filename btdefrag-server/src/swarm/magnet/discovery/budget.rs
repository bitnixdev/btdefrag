//! A real UDP tracker answers CONNECT but drops the primary announce.
//! Advance Tokio time after seeing that announce, leaving the clock live
//! between ticks for local TCP, UDP and HTTP I/O.
use super::*;
use std::sync::atomic::AtomicUsize;

// The deadline can win the select while advance() is yielding. Restore the
// clock even if that branch is dropped before the next observation.
struct ResumeClock;

impl Drop for ResumeClock {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

#[derive(Default)]
struct Visits {
    primary: AtomicUsize,
    alternate: AtomicBool,
    backup: AtomicBool,
    stopped: AtomicBool,
}

impl Visits {
    async fn primary_tracker(
        &self,
        socket: UdpSocket,
        v2: [u8; 20],
        backup: bool,
        port: u16,
    ) -> Result<()> {
        let mut packet = [0; 512];
        loop {
            let (bytes, source) = socket.recv_from(&mut packet).await?;
            ensure!(bytes >= 16);
            let mut response = packet[8..16].to_vec();
            if packet[8..12] == 0u32.to_be_bytes() {
                response.extend_from_slice(&1u64.to_be_bytes());
            } else {
                ensure!(bytes >= 98 && packet[8..12] == 1u32.to_be_bytes());
                if packet[16..36] != v2 {
                    self.primary.fetch_add(1, SeqCst);
                    continue;
                }
                self.alternate.store(true, SeqCst);
                if backup {
                    continue;
                }
                if packet[80..84] == 3u32.to_be_bytes() {
                    self.stopped.store(true, SeqCst);
                }
                response.extend_from_slice(&60u32.to_be_bytes());
                response.extend_from_slice(&[0; 8]);
                response.extend_from_slice(&[127, 0, 0, 1]);
                response.extend_from_slice(&port.to_be_bytes());
            }
            socket.send_to(&response, source).await?;
        }
    }

    async fn elapse(&self, backup: bool) {
        loop {
            tokio::time::sleep(Duration::from_millis(5)).await;
            // Never move the clock during a healthy peer transfer or its
            // three-second shutdown. A response may arrive during sleep.
            if self.primary.load(SeqCst) > 0
                && !self.backup.load(SeqCst)
                && (backup || !self.alternate.load(SeqCst))
            {
                tokio::time::pause();
                let _resume = ResumeClock;
                tokio::time::advance(Duration::from_secs(3)).await;
            }
        }
    }

    async fn observe(self: Arc<Self>, hybrid: bool, backup: bool) -> Result<()> {
        let seed = Seed::library(true)?;
        let peers = TcpListener::bind("127.0.0.1:0").await?;
        let port = peers.local_addr()?.port();
        let udp = UdpSocket::bind("127.0.0.1:0").await?;
        let http = TcpListener::bind("127.0.0.1:0").await?;
        let standby = format!("http://{}/announce", http.local_addr()?);
        let v2 = Sha256::digest(&seed.info);
        let mut uri = format!(
            "magnet:?xt=urn:btih:{}",
            hex::encode(Sha1::digest(&seed.info))
        );
        if hybrid {
            uri.push_str(&format!("&xt=urn:btmh:1220{}", hex::encode(v2)));
        }
        uri.push_str(&format!("&tr=udp://{}/announce", udp.local_addr()?));
        if backup {
            uri.push_str(&format!("&tr={standby}"));
        }
        let magnet = Magnet::try_from(uri.as_str())?;
        let visits = self.clone();
        let app = Router::new().route(
            "/announce",
            get(move |uri: axum::http::Uri| async move {
                visits.backup.store(true, SeqCst);
                if uri.query().is_some_and(|q| q.contains("event=stopped")) {
                    visits.stopped.store(true, SeqCst);
                }
                [
                    b"d8:intervali60e5:peers6:\x7f\0\0\x01".as_slice(),
                    &port.to_be_bytes(),
                    b"e",
                ]
                .concat()
            }),
        );
        let resolver = MagnetLookup::new(
            Default::default(),
            Arc::new(TrackerClient::new()),
            [7; 20],
            std::num::NonZeroU16::new(6881),
        );
        let observations = Observed::default();
        let before = json!({"state":{"contacted":self.primary.load(SeqCst)>0}});
        let result = tokio::select! {
            value=resolver.routed(&magnet)=>value,
            response=self.primary_tracker(udp,v2[..20].try_into().unwrap(),backup,port)=>{response?;bail!("UDP tracker stopped")},
            response=axum::serve(http,app)=>{response?;bail!("HTTP tracker stopped")},
            Err(error)=seed.serve(peers,Scenario::PrivateWithTracker,false,&observations)=>return Err(error),
            ()=self.elapse(backup)=>unreachable!(),
        };
        let metadata = result.as_ref().ok().map(|r| &r.meta);
        trace_model(
            "bep_0009_budget",
            9,
            [
                before,
                json!({
                    "action":"resolve","args":[hybrid,backup],"state":{
                        "contacted":self.primary.load(SeqCst)>0,
                        "retried":self.primary.load(SeqCst)>1,
                        "alternate":self.alternate.load(SeqCst),
                        "backup":self.backup.load(SeqCst),
                        "verified":metadata.is_some_and(|m|m.info_dict_bytes==seed.info),
                        "promoted":metadata.is_some_and(|m|m.tracker_url_tiers[0][0]==standby),
                        "stopped":self.stopped.load(SeqCst),
                    }
                }),
            ],
        );
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0009_budget() -> Result<()> {
    for hybrid in [false, true] {
        for backup in [true, false] {
            Arc::new(Visits::default()).observe(hybrid, backup).await?;
        }
    }
    Ok(())
}
