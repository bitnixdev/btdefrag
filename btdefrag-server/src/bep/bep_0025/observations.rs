//! Replay a real Hickory resolver against a loopback nameserver. Return a
//! single A or AAAA record at a chosen suffix depth and log all questions.
use super::*;
use crate::bep::conformance;
use anyhow::{Result, ensure};
use hickory_resolver::{
    config::{NameServerConfig, ResolveHosts, ResolverConfig, ResolverOpts},
    name_server::TokioConnectionProvider,
    proto::{
        op::{Message, MessageType, ResponseCode},
        rr::{
            RData, Record, RecordType,
            rdata::{A, AAAA, PTR},
        },
        xfer::Protocol,
    },
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{net::UdpSocket, time::timeout};

struct Zone {
    domain: Name,
    record: RecordType,
    depth: usize,
}

impl Zone {
    async fn replay(&self) -> Result<Vec<Value>> {
        let server = UdpSocket::bind("127.0.0.1:0").await?;
        let mut config = ResolverConfig::new();
        config.add_name_server(NameServerConfig::new(server.local_addr()?, Protocol::Udp));
        let mut opts = ResolverOpts::default();
        opts.use_hosts_file = ResolveHosts::Never;
        let resolver =
            TokioResolver::builder_with_config(config, TokioConnectionProvider::default())
                .with_options(opts)
                .build();
        let mut queried = Vec::<usize>::new();
        let mut asked = false;
        let mut trace = vec![json!({"state":{"ptr":asked,"attempted":queried}})];
        let ipv6 = self.record == RecordType::AAAA;
        let address = if ipv6 {
            "2606:4700:4700::1111"
        } else {
            "69.107.0.14"
        }
        .parse::<IpAddr>()?;
        let discovery = async {
            let sources = AnnounceSources::default();
            let result = resolver.locate(address, &sources);
            tokio::pin!(result);
            let mut buf = [0; 2048];
            loop {
                let (n, src) = tokio::select! {
                    found=&mut result=>break Ok::<_,anyhow::Error>(found),
                    request=server.recv_from(&mut buf)=>request?,
                };
                let request = Message::from_vec(&buf[..n])?;
                let q = request.query().unwrap();
                let mut reply = Message::new();
                reply
                    .set_id(request.id())
                    .add_query(q.clone())
                    .set_message_type(MessageType::Response)
                    .set_authoritative(true)
                    .set_recursion_available(true);
                let answer = match q.query_type() {
                    RecordType::PTR => {
                        ensure!(!asked && q.name() == &Name::from(address));
                        asked = true;
                        (!self.domain.is_root()).then(|| RData::PTR(PTR(self.domain.clone())))
                    }
                    kind @ (RecordType::A | RecordType::AAAA) => {
                        ensure!(asked && q.name().is_fqdn());
                        ensure!(q.name().iter().next() == Some(b"bittorrent-tracker".as_slice()));
                        let suffix = q.name().base_name();
                        ensure!(suffix.zone_of(&self.domain));
                        let n = suffix.iter().count();
                        if queried.last() != Some(&n) {
                            queried.push(n);
                        }
                        if kind == self.record && n == self.depth {
                            Some(if ipv6 {
                                RData::AAAA(AAAA("2606:4700:4700::1001".parse()?))
                            } else {
                                RData::A(A("206.13.28.15".parse()?))
                            })
                        } else {
                            None
                        }
                    }
                    unexpected => anyhow::bail!("unexpected DNS request {unexpected}"),
                };
                if let Some(data) = answer {
                    reply.add_answer(Record::from_rdata(q.name().clone(), 2, data));
                } else if q.query_type() == RecordType::PTR
                    || q.name().base_name().iter().count() != self.depth
                {
                    reply.set_response_code(ResponseCode::NXDomain);
                }
                server.send_to(&reply.to_vec()?, src).await?;
            }
        };
        let selected = timeout(Duration::from_secs(3), discovery).await??;
        if let Some(ip) = selected {
            assert_eq!(ip.port(), 80);
            assert_eq!(ip.is_ipv6(), ipv6);
        }
        trace.push(json!({"action":"join","args":[true,false,true],"state":{"ptr":asked}}));
        let country = self.domain.to_ascii().ends_with(".nz.");
        trace.push(
            json!({"action":"reverse","args":[country,!self.domain.is_root()],
            "state":{"remaining":queried.first().copied().unwrap_or(0)}}),
        );
        for (i, &depth) in queried.iter().enumerate() {
            let found = if selected.is_some() && i + 1 == queried.len() {
                depth
            } else {
                0
            };
            trace.push(json!({"action":"forward","args":[depth==self.depth],
                "state":{"attempted":queried[..=i],"found":found,
                    "remaining":queried.get(i+1).copied().unwrap_or(0)}}));
        }
        Ok(trace)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0025() -> Result<()> {
    for suffix in ["net", "nz"] {
        for depth in 0..=4 {
            for record in [RecordType::A, RecordType::AAAA] {
                let domain = Name::from_ascii(format!("host.net.isp.{suffix}."))?;
                conformance::trace(
                    25,
                    Zone {
                        domain,
                        record,
                        depth,
                    }
                    .replay()
                    .await?,
                );
            }
        }
    }
    conformance::trace(
        25,
        Zone {
            domain: Name::root(),
            record: RecordType::A,
            depth: 0,
        }
        .replay()
        .await?,
    );
    Ok(())
}

#[test]
fn fully_qualified_candidates_match_bep25_example() {
    let host = Name::from_ascii("adsl-69-107-0-14.dsl.pltn13.pacbell.net.").unwrap();
    assert!(Candidates(host).map(|name| name.to_ascii()).eq([
        "bittorrent-tracker.adsl-69-107-0-14.dsl.pltn13.pacbell.net.",
        "bittorrent-tracker.dsl.pltn13.pacbell.net.",
        "bittorrent-tracker.pltn13.pacbell.net.",
        "bittorrent-tracker.pacbell.net.",
    ]));
    for tld in [".", "com.", "net.", "org.", "a1.", "123."] {
        assert!(Candidates(Name::from_ascii(tld).unwrap()).next().is_none());
    }
}
