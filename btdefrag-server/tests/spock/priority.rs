//! Cross BEPs 10, 24 and 40 with the two published priority vectors.
use anyhow::{Result, ensure};
use btdefrag_server::bep::{
    bep_0010::PeerExtensionMap, bep_0024::ExternalIpConsensus, bep_0040::PeerPriority,
};
use serde_json::{Value, json};
use tokio::time::{Duration, advance};

pub async fn observe(input: &Value) -> Result<Value> {
    let votes = ExternalIpConsensus::default();
    let mut output = json!({"first":false,"quorum":false,"renewed":false,"reordered":false});
    if input["op"] == "reset" {
        return Ok(output);
    }
    ensure!(
        input["action"] == "Evidence::sample",
        "unknown evidence action"
    );
    let (aliased, update): (bool, u8) = serde_json::from_value(input["args"].clone())?;
    tokio::time::pause();
    let address = "123.213.32.10".parse()?;
    let peer = "11.13.15.17".parse()?;
    let tracker = if aliased {
        "11.13.15.23"
    } else {
        "11.13.17.23"
    };
    let report = b"d6:yourip4:\x7b\xd5\x20\x0ae";
    let offered = PeerExtensionMap::default().negotiated(report)?;
    offered.observe_address(peer, &votes);
    output["first"] = json!(votes.confirmed().next().is_some());
    advance(Duration::from_secs(1800)).await;
    votes.record(tracker.parse()?, address);
    output["quorum"] = json!(votes.confirmed().any(|ip| ip == address));
    let message: &[u8] = match update {
        0 => report,
        1 => b"d4:reqqi30ee",
        2 => b"d6:yourip3:bade",
        _ => b"d1:pi9131ee",
    };
    offered.negotiated(message)?.observe_address(peer, &votes);
    advance(Duration::from_secs(1800)).await;
    let priority = votes
        .confirmed()
        .fold(PeerPriority::new(6881), PeerPriority::observed);
    let low = "123.213.32.234:23456".parse()?;
    let high = "98.76.54.32:6881".parse()?;
    assert_eq!(
        priority.rank(high).is_some(),
        priority.rank(low).is_some(),
        "address confidence applies to both IPv4 candidates"
    );
    output["renewed"] = json!(votes.confirmed().any(|ip| ip == address));
    output["reordered"] = json!(priority.prioritized([low, high]) == [high, low]);
    tokio::time::resume();
    Ok(output)
}
