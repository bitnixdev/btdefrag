use super::*;
use crate::bep::bep_0005::node::DhtNode;
use serde_json::json;
use tokio::{
    net::UdpSocket,
    time::{Duration, timeout},
};

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0050_scope() -> Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let remote = socket.local_addr()?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let (handle, id) = DhtNode::start_with_socket(socket, cancel.clone()).await?;
    let client = UdpSocket::bind("127.0.0.1:0").await?;
    client.connect(remote).await?;
    let mut trace =
        vec![json!({"state":{"reply":if client.try_recv(&mut [0;1024]).is_err(){-1}else{0}}})];
    let targets = [
        [0; 20],
        MutableTarget::salted([8; 32], b"a")?.target(),
        MutableTarget::salted([8; 32], b"b")?.target(),
        [3; 20],
        [4; 20],
        [5; 20],
    ];
    let _a = handle.subscribe([8; 32], b"a").await?;
    let _b = handle.subscribe([8; 32], b"b").await?;
    let barrier = Header {
        topic: [0; 20],
        local: [9; 20].into(),
        remote,
        transaction: b"barrier",
    }
    .query(b"ping", Fields::new())?;
    let mut barrier = Body(&barrier.payload).fields()?;
    barrier.remove(b"c".as_slice());
    barrier.insert(b"ro".to_vec(), Value::Int(1));
    let barrier = serde_bencode::to_bytes(&Value::Dict(barrier))?;
    for (channel, target) in targets.into_iter().enumerate() {
        let mut token = Value::Bytes(Vec::new());
        for (method, name) in [
            b"ping".as_slice(),
            b"find_node",
            b"get_peers",
            b"announce_peer",
            b"get",
            b"get",
            b"put",
            b"extension",
        ]
        .into_iter()
        .enumerate()
        {
            if channel == 0 && method > 3 {
                continue;
            }
            let tid = [channel as u8, method as u8];
            let mut args = Fields::new();
            match method {
                1 | 4 | 5 => {
                    args.insert(
                        b"target".to_vec(),
                        Value::Bytes(if method == 5 {
                            vec![76; 20]
                        } else {
                            target.to_vec()
                        }),
                    );
                }
                2 | 3 => {
                    args.insert(b"info_hash".to_vec(), Value::Bytes(target.to_vec()));
                    if method == 3 {
                        args.insert(b"port".to_vec(), Value::Int(1));
                        args.insert(b"token".to_vec(), Value::Bytes(vec![1]));
                    }
                }
                6 => {
                    args.insert(b"token".to_vec(), token.clone());
                    args.insert(b"v".to_vec(), Value::Int(5));
                }
                _ => {}
            }
            let packet = Header {
                topic: target,
                local: [9; 20].into(),
                remote,
                transaction: &tid,
            }
            .query(name, args)?;
            let mut request = Body(&packet.payload).fields()?;
            request.insert(b"ro".to_vec(), Value::Int(1));
            match channel {
                0 => {
                    request.remove(b"c".as_slice());
                }
                4 => {
                    request.insert(b"c".to_vec(), Value::Bytes(vec![4; 19]));
                }
                5 => {
                    request.insert(b"c".to_vec(), Value::Int(3));
                }
                _ => {}
            }
            client
                .send(&serde_bencode::to_bytes(&Value::Dict(request))?)
                .await?;
            // A following ordinary ping lets us observe silence without timers.
            client.send(&barrier).await?;
            let (mut reply, mut success) = (-1, false);
            loop {
                let mut bytes = [0; 1024];
                let size = timeout(Duration::from_secs(2), client.recv(&mut bytes)).await??;
                let response = Body(&bytes[..size]).fields()?;
                if response[b"t".as_slice()] == Value::Bytes(b"barrier".to_vec()) {
                    break;
                }
                assert_eq!(response[b"t".as_slice()], Value::Bytes(tid.to_vec()));
                assert_eq!(reply, -1);
                reply = match response.get(b"c".as_slice()) {
                    None => 0,
                    Some(Value::Bytes(bytes)) => targets
                        .iter()
                        .position(|n| n.as_slice() == bytes)
                        .map_or(-2, |n| n as i32),
                    _ => -2,
                };
                if let Some(Value::Dict(r)) = response.get(b"r".as_slice()) {
                    success = true;
                    assert_eq!(r[b"id".as_slice()], Value::Bytes(id.to_vec()));
                    if method == 4 {
                        token = r[b"token".as_slice()].clone();
                    }
                } else {
                    assert!(response.contains_key(b"e".as_slice()));
                }
            }
            trace.push(json!({"action":"receive","args":[channel,method],"state":{"reply":reply,"success":success}}));
        }
    }
    cancel.cancel();
    crate::bep::conformance::trace_model("bep_0050_scope", 50, trace);
    Ok(())
}
