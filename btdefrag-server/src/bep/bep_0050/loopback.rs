use super::*;
use crate::bep::{
    bep_0005::node::{DhtHandle, DhtNode},
    bep_0043::DhtMode,
};
use tokio::{
    net::UdpSocket,
    time::{Duration, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

struct Listener {
    address: SocketAddr,
    dht: DhtHandle,
}

impl Listener {
    async fn bind(cancel: &CancellationToken) -> Result<Self> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let address = socket.local_addr()?;
        let (dht, _) = DhtNode::start_with_socket(socket, cancel.clone()).await?;
        Ok(Self { address, dht })
    }

    async fn bootstrap(&self, via: &Self) -> Result<()> {
        self.dht.ping(via.address).await?;
        while self
            .dht
            .bootstrap_contacts()
            .await?
            .into_iter()
            .next()
            .is_none()
        {
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    async fn announced(&self, target: Target, via: &Self) -> Result<()> {
        while !via.dht.get_peers(target).await?.contains(&self.address) {
            sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn bootstrap_announce_listen_port_and_receive_later_updates_without_polling() -> Result<()> {
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let bootstrap = Listener::bind(&cancel).await?;
    let writer = Listener::bind(&cancel).await?;
    let reader = Listener::bind(&cancel).await?;
    let initial = MutableItem::sign(&[9; 32], b"press", 0, b"4:news")?;
    let next = MutableItem::sign(&[9; 32], b"press", 1, b"3:new")?;
    let last = MutableItem::sign(&[9; 32], b"press", 2, b"4:last")?;
    timeout(Duration::from_secs(5), async {
        writer.bootstrap(&bootstrap).await?;
        writer.dht.publish(&initial).await?;
        writer.announced(initial.target(), &bootstrap).await?;
        reader.bootstrap(&bootstrap).await?;
        let mut updates = reader
            .dht
            .subscribe(initial.public_key(), initial.salt())
            .await?;
        updates.changed().await?;
        assert_eq!(updates.borrow_and_update().as_ref(), Some(&initial));
        reader.announced(initial.target(), &bootstrap).await?;
        // A new revision is sent through the overlay. BEP 5 bootstrap
        // renewal (one minute or more) cannot satisfy this deadline.
        writer.dht.publish(&next).await?;
        updates.changed().await?;
        assert_eq!(updates.borrow_and_update().as_ref(), Some(&next));
        let mut reverse = writer
            .dht
            .subscribe(initial.public_key(), initial.salt())
            .await?;
        assert_eq!(reverse.borrow_and_update().as_ref(), Some(&next));
        reader.dht.publish(&last).await?;
        reverse.changed().await?;
        assert_eq!(reverse.borrow_and_update().as_ref(), Some(&last));
        assert!(writer.dht.publish(&next).await.is_err());
        assert_eq!(reverse.borrow().as_ref(), Some(&last));
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn read_only_socket_never_joins_a_topic() -> Result<()> {
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let dht =
        DhtNode::start_all_with_mode(vec![socket.try_into()?], DhtMode::ReadOnly, cancel)?.unwrap();
    let item = MutableItem::sign(&[6; 32], b"", 1, b"1:y")?;
    assert!(dht.subscribe(item.public_key(), item.salt()).await.is_err());
    assert!(dht.publish(&item).await.is_err());
    Ok(())
}
