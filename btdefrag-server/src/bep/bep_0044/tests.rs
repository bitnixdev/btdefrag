use super::*;
use serde_bencode::value::Value;

#[test]
fn all_three_published_vectors_use_the_exact_signed_octets() -> Result<()> {
    let key = hex::decode("77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548")?
        .try_into()
        .unwrap();
    let v = b"12:Hello World!";
    let plain = ImmutableItem::try_from(v.as_slice())?;
    assert_eq!(
        hex::encode(plain.target()),
        "e5f96f6f38320f0f33959cb4d3d656452117aadb"
    );
    for (salt, target, signature) in [
        (
            b"".as_slice(),
            "4a533d47ec9c7d95b1ad75f576cffc641853b750",
            concat!(
                "305ac8aeb6c9c151fa120f120ea2cfb923564e11552d06a5d856091e5e853cff",
                "1260d3f39e4999684aa92eb73ffd136e6f4f3ecbfda0ce53a1608ecd7ae21f01"
            ),
        ),
        (
            b"foobar",
            "411eba73b6f087ca51a3795d9c8c938d365e32c1",
            concat!(
                "6834284b6b24c3204eb2fea824d82f88883a3d95e8b4a21b8c0ded553d17d17d",
                "df9a8a7104b1258f30bed3787e6cb896fca78c58f8e03b5f18f14951a87d9a08"
            ),
        ),
    ] {
        let signature = hex::decode(signature)?.try_into().unwrap();
        let item = MutableItem::verify(key, salt, 1, signature, v)?;
        assert_eq!(hex::encode(item.target()), target);
        assert_eq!(item.as_ref(), v);
        let put = Value::Dict(item.put_fields(b"tok", Some(0))?);
        assert_eq!(
            MutableItem::from_put(&serde_bencode::to_bytes(&put)?)?,
            item
        );
        let reply = serde_bencode::to_bytes(&Value::Dict(item.reply_fields(None)?))?;
        assert!(Bencoded::new(&reply).dictionary_value(b"salt")?.is_none());
        assert_eq!(item.owner.from_reply(&reply)?.as_ref(), Some(&item));
        assert!(MutableItem::verify(key, salt, 0, signature, v).is_err());
    }
    Ok(())
}

#[test]
fn accepted_value_and_salt_boundaries_apply_to_the_bencoded_data() -> Result<()> {
    let mut value = b"996:".to_vec();
    value.resize(1000, b'x');
    let item = MutableItem::sign(&[3; 32], &[0; 64], i64::MAX, &value)?;
    MutableItem::verify(
        item.public_key(),
        item.salt(),
        item.sequence(),
        item.signature(),
        item.as_ref(),
    )?;
    assert!(MutableItem::sign(&[3; 32], &[0; 65], 0, &value).is_err());
    assert!(MutableItem::sign(&[3; 32], b"", -1, &value).is_err());
    value[2] = b'7';
    value.push(b'x');
    assert!(ImmutableItem::try_from(value.as_slice()).is_err());
    for bytes in [
        b"d1:zi2e1:ai1ee".as_slice(),
        b"d1:ai1e1:ai2ee",
        b"i-0e",
        b"i1e1:t",
    ] {
        assert!(ImmutableItem::try_from(bytes).is_err());
        assert!(MutableItem::sign(&[3; 32], b"", 1, bytes).is_err());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0044_wire() -> anyhow::Result<()> {
    use crate::bep::{bep_0003::bencode::Bencoded, bep_0005::node::DhtNode, conformance};
    use serde_json::json;
    use tokio::net::UdpSocket;
    use tokio::time::{Duration, timeout};
    use tokio_util::sync::CancellationToken;
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let server = UdpSocket::bind("127.0.0.1:0").await?;
    let addr = server.local_addr()?;
    let (_handle, _) = DhtNode::start_with_socket(server, cancel).await?;
    let peer = UdpSocket::bind("127.0.0.1:0").await?;
    peer.connect(addr).await?;
    let mut packet = [0u8; 1500];
    let mut trace = vec![];
    let mut token = Vec::new();
    for request in [
        b"d1:ad2:id20:01234567890123456789e1:q4:ping1:t2:aa1:y1:qe".as_slice(),
        b"d1:ad2:id20:012345678901234567896:target20:01234567890123456789e1:q3:get1:t2:ab1:y1:qe",
    ] {
        peer.send(request).await?;
        let len = timeout(Duration::from_secs(3), peer.recv(&mut packet)).await??;
        let envelope = Bencoded::new(&packet[..len]);
        if let Some(error) = envelope.dictionary_value(b"e")? {
            let (status, _): (i64, String) = serde_bencode::from_bytes(error)?;
            trace.push(json!({"action":"get","args":[-1],"state":{"status":status}}));
        } else {
            let reply = Bencoded::new(envelope.dictionary_value(b"r")?.unwrap());
            let status = if reply.dictionary_value(b"id")?.is_some() {
                0
            } else {
                203
            };
            if trace.is_empty() {
                trace.push(json!({"state":{"status":status}}));
            } else {
                token = Bencoded::new(reply.dictionary_value(b"token")?.unwrap())
                    .byte_string()?
                    .to_vec();
                assert!(!token.is_empty());
                assert!(reply.dictionary_value(b"nodes")?.is_some());
                assert!(reply.dictionary_value(b"nodes6")?.is_some());
                trace.push(json!({"action":"get","args":[-1],"state":{"status":status,"returned":if reply.dictionary_value(b"v")?.is_none(){-1}else{0}}}));
            }
        }
    }
    for kind in 0..=4 {
        let mut request = b"d1:a".to_vec();
        request.extend(super::replay::InvalidProposal(kind).arguments(&token)?);
        request.extend(b"1:q3:put1:t2:zz1:y1:qe");
        peer.send(&request).await?;
        let len = timeout(Duration::from_secs(3), peer.recv(&mut packet)).await??;
        let envelope = Bencoded::new(&packet[..len]);
        assert_eq!(envelope.dictionary_value(b"t")?, Some(b"2:zz".as_slice()));
        let status = match envelope.dictionary_value(b"e")? {
            Some(error) => serde_bencode::from_bytes::<(i64, String)>(error)?.0,
            None => 0,
        };
        trace.push(json!({"action":"invalid","args":[kind],"state":{"status":status}}));
    }
    conformance::trace(44, trace);
    Ok(())
}

#[tokio::test]
async fn loopback_client_and_server_preserve_arbitrary_values_and_reject_conflicts() -> Result<()> {
    use crate::bep::bep_0005::node::DhtNode;
    use tokio::{
        net::UdpSocket,
        time::{Duration, sleep, timeout},
    };
    use tokio_util::sync::CancellationToken;
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        let cancel = CancellationToken::new();
        let _guard = cancel.clone().drop_guard();
        let server = UdpSocket::bind(bind).await?;
        let addr = server.local_addr()?;
        let (_storage, _) = DhtNode::start_with_socket(server, cancel.clone()).await?;
        let (client, _) = DhtNode::start_with_socket(UdpSocket::bind(bind).await?, cancel).await?;
        client.ping(addr).await?;
        timeout(Duration::from_secs(5), async {
            while client
                .bootstrap_contacts()
                .await?
                .into_iter()
                .next()
                .is_none()
            {
                sleep(Duration::from_millis(5)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        for value in [
            b"0:".as_slice(),
            b"i18446744073709551616001e",
            b"l4:testde0:e",
            b"d1:ad1:bi0ee1:ci7ee",
        ] {
            let item = ImmutableItem::try_from(value)?;
            assert!(client.get_immutable(item.target()).await?.is_none());
            assert_eq!(client.put_immutable(&item).await?, 1);
            assert_eq!(
                client.get_immutable(item.target()).await?.as_ref(),
                Some(&item)
            );
            assert_eq!(client.refresh_immutable(&item).await?, 1);
        }
        let salt = b"\x00s\xff";
        let initial = MutableItem::sign(&[12; 32], salt, 0, b"i18446744073709551616001e")?;
        let key = initial.public_key();
        let next = MutableItem::sign(&[12; 32], salt, 1, b"d2:heli0e1:bee")?;
        assert_eq!(client.put_mutable(&initial, Some(11)).await?, 1);
        assert_eq!(
            client.get_mutable(key, salt, None).await?.as_ref(),
            Some(&initial)
        );
        assert!(client.get_mutable(key, b"other", None).await?.is_none());
        assert!(client.get_mutable(key, salt, Some(0)).await?.is_none());
        let conflict = client.put_mutable(&next, Some(7)).await.unwrap_err();
        assert_eq!(
            conflict.downcast_ref::<Rejection>(),
            Some(&Rejection::Compare)
        );
        assert_eq!(client.put_mutable(&next, Some(0)).await?, 1);
        assert_eq!(
            client.get_mutable(key, salt, Some(0)).await?.as_ref(),
            Some(&next)
        );
        assert!(client.put_mutable(&initial, None).await.is_err());
        let stale = client.put_mutable(&next, None).await.unwrap_err();
        assert_eq!(stale.downcast_ref::<Rejection>(), Some(&Rejection::Stale));
        assert_eq!(client.refresh_mutable(&next).await?, 0);
        assert_eq!(
            client.get_mutable(key, salt, None).await?.as_ref(),
            Some(&next)
        );
        // A stored item may fit a normal request but not a very long
        // transaction ID. Reply with a typed error instead of timing out.
        use crate::bep::bep_0005::rpc::{KrpcMessage, QueryKind, TransactionId};
        let fits = format!("800:{}", "x".repeat(800));
        let stored = ImmutableItem::try_from(fits.as_bytes())?;
        assert_eq!(client.put_immutable(&stored).await?, 1);
        let raw = UdpSocket::bind(bind).await?;
        raw.connect(addr).await?;
        let tid = TransactionId(vec![1; 256]);
        let get = KrpcMessage::Query {
            transaction_id: tid.clone(),
            query: QueryKind::ItemGet {
                id: [8; 20].into(),
                target: stored.target().into(),
                since: None,
            },
        };
        raw.send(&get.encode()?).await?;
        let mut packet = [0u8; 1500];
        let len = timeout(Duration::from_secs(3), raw.recv(&mut packet)).await??;
        assert!(len <= 1024);
        assert!(matches!(KrpcMessage::decode(&packet[..len])?,
            KrpcMessage::Error{transaction_id,code:205,..} if transaction_id==tid));
        let large = format!("996:{}", "x".repeat(996));
        let item = ImmutableItem::try_from(large.as_bytes())?;
        let error = client.put_immutable(&item).await.unwrap_err();
        assert_eq!(error.downcast_ref::<Rejection>(), Some(&Rejection::Large));
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn per_ip_and_global_quotas_preserve_live_slots_and_release_expired_ones() -> Result<()> {
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::time::{Duration, advance};
    let mut store = ItemStore::default();
    let item =
        |n: u32| Item::Immutable(ImmutableItem::try_from(format!("i{n}e").as_bytes()).unwrap());
    let source = |n: u32| IpAddr::V4(Ipv4Addr::new(127, 0, 0, n as u8));
    for n in 0..2048 {
        store.apply(source(n / 64), &item(n).proposal(None), true, |_| true)?;
        if n == 63 {
            let mapped = IpAddr::V6(Ipv4Addr::new(127, 0, 0, 0).to_ipv6_mapped());
            let error = store
                .apply(mapped, &item(64).proposal(None), true, |_| true)
                .unwrap_err();
            assert_eq!(error.downcast_ref::<Rejection>(), Some(&Rejection::Busy));
        }
    }
    let extra = item(2048).proposal(None);
    let blocked = store.apply(source(32), &extra, true, |_| true).unwrap_err();
    assert_eq!(blocked.downcast_ref::<Rejection>(), Some(&Rejection::Busy));
    assert!(store.resolve(&item(0).target(), None).present());
    advance(Duration::from_secs(3600)).await;
    store.apply(source(1), &item(0).proposal(None), true, |_| true)?;
    advance(Duration::from_secs(3600)).await;
    store.apply(source(32), &extra, true, |_| true)?;
    assert!(store.resolve(&item(0).target(), None).present());
    assert!(!store.resolve(&item(1).target(), None).present());
    Ok(())
}

#[test]
fn lookups_require_the_requested_immutable_hash_and_only_compare_existing_values() -> Result<()> {
    use crate::bep::bep_0005::node_id::NodeId;
    let honest = Item::Immutable(ImmutableItem::try_from(b"i1e".as_slice())?);
    let other = Item::Immutable(ImmutableItem::try_from(b"i2e".as_slice())?);
    let a = NodeId::from([3; 20]);
    let b = NodeId::from([4; 20]);
    let mut query = Discovery::new(Request::Immutable(honest.target()));
    assert!(query.observe(a, true, &other.reply(None)).is_err());
    assert!(query.latest().is_none());
    query.observe(b, true, &honest.reply(None))?;
    assert_eq!(query.latest().as_ref(), Some(&honest));
    let signed = |n| MutableItem::sign(&[6; 32], b"", n, b"d1:yi1ee").map(Item::Mutable);
    let mut publish = Discovery::new(Request::Publish {
        item: signed(2)?,
        cas: Some(1),
        renew: false,
    });
    publish.observe(a, true, &signed(1)?.reply(None))?;
    assert_eq!(publish.proposal(a)?.0.compare(), Some(1));
    assert_eq!(publish.proposal(b)?.0.compare(), None);
    publish.publishable()?;
    publish.observe(b, true, &signed(3)?.reply(None))?;
    assert!(publish.publishable().is_err());
    Ok(())
}
