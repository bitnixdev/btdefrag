//! Model-directed announcements and sampling over a real loopback KRPC socket.
//! Decode independent bencode observations, including the empty samples key.
use anyhow::{Context, Result, bail, ensure};
use btdefrag_server::bep::bep_0005::node::{DhtHandle, DhtNode};
use serde_bencode::value::Value::{self as Bencode, Bytes, Dict, Int, List};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::{net::UdpSocket, time::timeout};
use tokio_util::sync::{CancellationToken, DropGuard};

type Body = HashMap<Vec<u8>, Bencode>;

pub struct Probe {
    peer: UdpSocket,
    _node: DhtHandle,
    _stop: DropGuard,
    serial: u32,
}

impl Probe {
    pub async fn open() -> Result<Self> {
        let cancel = CancellationToken::new();
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let peer = UdpSocket::bind("127.0.0.1:0").await?;
        peer.connect(socket.local_addr()?).await?;
        let (node, _) = DhtNode::start_with_socket(socket, cancel.clone()).await?;
        Ok(Self {
            peer,
            _node: node,
            _stop: cancel.drop_guard(),
            serial: 0,
        })
    }

    async fn query(&mut self, method: &[u8], mut arguments: Body) -> Result<Body> {
        self.serial += 1;
        let transaction = Bytes(self.serial.to_be_bytes().to_vec());
        arguments.insert(b"id".to_vec(), Bytes(vec![9; 20]));
        let request = Dict(
            [
                (b"t".to_vec(), transaction.clone()),
                (b"y".to_vec(), Bytes(b"q".to_vec())),
                (b"q".to_vec(), Bytes(method.to_vec())),
                (b"a".to_vec(), Dict(arguments)),
            ]
            .into(),
        );
        self.peer.send(&serde_bencode::to_bytes(&request)?).await?;
        let mut buffer = [0; 1500];
        let size = timeout(Duration::from_secs(3), self.peer.recv(&mut buffer)).await??;
        assert!(size <= 1024, "response exceeds BEP 32 limit");
        let Dict(mut envelope) = serde_bencode::from_bytes(&buffer[..size])? else {
            bail!("invalid KRPC envelope")
        };
        assert_eq!(envelope.get(b"t".as_slice()), Some(&transaction));
        match envelope.remove(b"r".as_slice()) {
            Some(Dict(reply)) => Ok(reply),
            _ if envelope.contains_key(b"e".as_slice()) => Ok(Body::new()),
            _ => bail!("missing KRPC result"),
        }
    }

    async fn swarm(&mut self, key: u8) -> Result<Body> {
        self.query(
            b"get_peers",
            [(b"info_hash".to_vec(), Bytes(vec![key; 20]))].into(),
        )
        .await
    }

    async fn announce(&mut self, key: u8) -> Result<()> {
        let token = self
            .swarm(key)
            .await?
            .remove(b"token".as_slice())
            .context("no announce token")?;
        let reply = self
            .query(
                b"announce_peer",
                [
                    (b"info_hash".to_vec(), Bytes(vec![key; 20])),
                    (b"port".to_vec(), Int(6881)),
                    (b"token".to_vec(), token),
                ]
                .into(),
            )
            .await?;
        ensure!(
            reply.contains_key(b"id".as_slice()),
            "announcement was not accepted"
        );
        Ok(())
    }

    async fn sample(&mut self, target: u8, both: bool) -> Result<Value> {
        let mut args = Body::from([(b"target".to_vec(), Bytes(vec![target; 20]))]);
        if both {
            args.insert(
                b"want".to_vec(),
                List(vec![Bytes(b"n4".to_vec()), Bytes(b"n6".to_vec())]),
            );
        }
        let reply = self.query(b"sample_infohashes", args).await?;
        let Some(Bytes(hashes)) = reply.get(b"samples".as_slice()) else {
            return Ok(json!({"supported":false}));
        };
        assert!(hashes.len().is_multiple_of(20));
        let mut observed = Vec::new();
        for hash in hashes.chunks_exact(20) {
            assert_eq!(hash, &[hash[0]; 20]);
            assert!(!observed.contains(&hash[0]), "duplicate sample");
            observed.push(hash[0]);
        }
        observed.sort_unstable();
        let int = |key: &[u8]| match reply.get(key) {
            Some(Int(n)) => *n,
            _ => -1,
        };
        assert!(
            matches!(reply.get(b"nodes".as_slice()),Some(Bytes(bytes)) if bytes.len().is_multiple_of(26))
        );
        Ok(
            json!({"supported":true,"samples":observed,"count":int(b"num"),"interval":int(b"interval"),
            "both":matches!(reply.get(b"nodes6".as_slice()),Some(Bytes(bytes)) if bytes.len().is_multiple_of(38))}),
        )
    }

    pub async fn observe(&mut self, input: &Value) -> Result<Value> {
        if input["op"] != "reset" {
            match input["action"].as_str() {
                Some("Index::announce") => {
                    self.announce(serde_json::from_value(input["args"][0].clone())?)
                        .await?
                }
                Some("Index::sample") => {
                    let (target, both) = serde_json::from_value(input["args"].clone())?;
                    return self.sample(target, both).await;
                }
                _ => bail!("unrecognized sampling action"),
            }
        }
        let mut stored = Vec::new();
        for key in 0..2 {
            if matches!(self.swarm(key).await?.get(b"values".as_slice()),Some(List(peers)) if !peers.is_empty())
            {
                stored.push(key);
            }
        }
        Ok(json!({"stored":stored}))
    }
}
