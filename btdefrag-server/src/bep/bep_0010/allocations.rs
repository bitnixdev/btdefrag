use super::*;
use crate::bep::{
    bep_0003::messages::wire_test, bep_0054::DontHave, bep_0055::UT_HOLEPUNCH_ID,
    conformance::trace_model,
};
use serde_json::json;

const NAMES: [&str; 4] = ["ut_metadata", "ut_pex", "lt_donthave", "ut_holepunch"];

fn wire_id(message: Option<PeerMessage>) -> u8 {
    let Some(message) = message else { return 0 };
    let wire = wire_test::encode(message);
    assert_eq!(wire[4], 20);
    assert_ne!(wire[5], 0);
    wire[5]
}

fn observe(peer: &PeerExtensionMap) -> serde_json::Value {
    let PeerMessage::Extended { ext_id: 0, payload } =
        peer.offer("127.0.0.1".parse().unwrap(), None, None, false)
    else {
        panic!("expected LTEP offer")
    };
    let mapping = Bencoded::new(&payload)
        .dictionary_value(b"m")
        .unwrap()
        .unwrap();
    let offered: HashMap<String, u8> = serde_bencode::from_bytes(mapping).unwrap();
    for (name, &id) in &offered {
        assert_ne!(id, 0);
        assert_eq!(peer.receiving(id), Some(name.as_str()));
    }
    let request = UtMetadataMessage::Request { piece: 0 };
    let pex = PexMessage::decode(b"d5:added6:\x01\x02\x03\x04\x1a\xe1e").unwrap();
    let punch = Holepunch::Rendezvous("11.22.33.44:5000".parse().unwrap());
    let frames = [
        peer.frame(&request),
        peer.frame(&pex),
        peer.frame(&DontHave::from(7)),
        peer.frame(&punch),
    ];
    let sent: Vec<_> = NAMES.into_iter().zip(frames.map(wire_id)).collect();
    json!({
        "offered": offered.keys().collect::<Vec<_>>(),
        "remote": NAMES.map(|name| (name, peer.remote.extensions.get(name).copied().unwrap_or(0))),
        "sent": sent,
        "flag": peer.advertises_holepunch(),
    })
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0010_allocations() -> anyhow::Result<()> {
    let tcp = LocalExtensionMap::default();
    let utp = tcp.clone().with::<Holepunch>(UT_HOLEPUNCH_ID)?;
    let private = PeerExtensionMap::new(utp.clone().tracker_only());
    for (link, local) in [
        ("Tcp", tcp),
        ("Utp", utp),
        ("Private", private.local.clone()),
    ] {
        let mut peer = PeerExtensionMap::new(local);
        let mut run = vec![
            json!({"state":observe(&private)}),
            json!({"action":"open","args":[link],"state":observe(&peer)}),
        ];
        // Every ordered pair. Collide, remap, disable and reuse a slot.
        // Uppercase UT_PEX is an unrelated extension under BEP 10.
        for a in NAMES {
            for b in NAMES {
                for (name, id) in [(a, 20), (b, 20), (b, 255), (a, 0), (a, 255), (b, 0), (a, 0)] {
                    let patch = format!("d1:md{}:{name}i{id}e6:UT_PEXi99eee", name.len());
                    let result = peer.negotiated(patch.as_bytes());
                    let accepted = result.is_ok();
                    if let Ok(next) = result {
                        peer = next;
                    }
                    let mut state = observe(&peer);
                    state["accepted"] = json!(accepted);
                    run.push(json!({"action":"change","args":[name,id],"state":state}));
                }
            }
        }
        trace_model("bep_0010_allocations", 10, run);
    }
    Ok(())
}
