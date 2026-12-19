//! Drop the schedule poll after an actual datagram. A tracker that has
//! only seen CONNECT cannot need terminal events for this torrent.
use super::*;
use crate::{
    bep::{
        bep_0012::AnnounceList,
        bep_0027::{Discovery, TrackerRegistry},
        conformance,
    },
    tracker::{TrackerSchedule, TrackerSession},
};
use std::sync::Arc;

mod dual;

impl Packet {
    fn events(&self) -> Vec<u32> {
        if self.action() == 1 {
            vec![u32::from_be_bytes(self.bytes[80..84].try_into().unwrap())]
        } else {
            vec![]
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0015_registration() -> Result<()> {
    for (cached, submitted, accepted) in [
        (false, false, false),
        (false, true, false),
        (false, true, true),
        (true, true, false),
        (true, true, true),
    ] {
        let wire = Fixture::at("127.0.0.1:0").await?;
        let client = Arc::new(TrackerClient::new());
        let url = wire.request(8).tracker_url;
        if cached {
            let warm = async {
                wire.connect(42).await?;
                let scrape = wire.read().await?;
                assert_eq!(scrape.action(), 2);
                wire.send(&scrape, 2, &[0; 12]).await
            };
            tokio::try_join!(client.scrape_udp(&url, &[[8; 20]]), warm)?;
        }
        let mut session = TrackerSession::new(
            client,
            AnnounceList::from_torrent(Some(&url), None),
            TrackerRegistry::default().participate([8; 20], Discovery::Public),
            [8; 20],
            [9; 20],
            std::num::NonZeroU16::new(6881),
            8,
        );
        let mut schedule = TrackerSchedule::default();
        let mut trace = vec![json!({"state":{"registered":session.event()==AnnounceEvent::None}})];
        let mut packet = tokio::select! {
            _ = schedule.next(&mut session,AnnounceEvent::Started,0,0,None)=>bail!("early reply"),
            packet = wire.read()=>packet?,
        };
        trace.push(json!({"action":"send","args":[cached],"state":{"action_id":packet.action(),"events":packet.events()}}));
        if submitted && !cached {
            wire.send(&packet, 0, &42u64.to_be_bytes()).await?;
            packet = tokio::select! {
                _ = schedule.next(&mut session,AnnounceEvent::Started,0,0,None)=>bail!("early reply"),
                packet = wire.read()=>packet?,
            };
            trace.push(json!({"action":"lease","args":[],"state":{"action_id":packet.action(),"events":packet.events()}}));
        }
        {
            let mut settle = std::pin::pin!(schedule.settle(&mut session));
            let waiting = futures::poll!(settle.as_mut()).is_pending();
            trace.push(json!({"action":"close","args":[],"state":{"waiting":waiting}}));
            if submitted && waiting {
                if accepted {
                    wire.send(&packet, 1, &[0; 12]).await?;
                } else {
                    wire.send(&packet, 3, b"declined").await?;
                }
                timeout(WAIT, settle).await?;
            }
        }
        if submitted {
            let registered = session.event() == AnnounceEvent::None;
            let send = async {
                schedule.complete(&mut session, 0, 8).await;
                session.stop(0, 8, Some(0)).await;
                Ok::<_, anyhow::Error>(())
            };
            let observe = async {
                let mut events = Vec::new();
                if registered {
                    for _ in 0..2 {
                        let reply = wire.read().await?;
                        events.extend(reply.events());
                        wire.send(&reply, 1, &[0; 12]).await?;
                    }
                }
                Ok::<_, anyhow::Error>(events)
            };
            let (_, events) = tokio::try_join!(send, observe)?;
            trace.push(json!({"action":"reply","args":[accepted],"state":{"registered":registered,"events":events}}));
        }
        conformance::trace_model("bep_0015_registration", 15, trace);
    }
    Ok(())
}
