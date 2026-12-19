use super::{MutableItem, UpdateNetwork};
use crate::bep::bep_0005::node::DhtHandle;
use anyhow::Result;
use tokio::sync::watch;

#[tonic::async_trait]
impl UpdateNetwork for DhtHandle {
    async fn newer(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>> {
        self.get_mutable(key, salt, since).await
    }

    async fn listen(
        &self,
        key: [u8; 32],
        salt: &[u8],
    ) -> Result<watch::Receiver<Option<MutableItem>>> {
        self.subscribe(key, salt).await
    }

    async fn announce(&self, item: &MutableItem) -> Result<usize> {
        self.put_mutable(item, None).await
    }

    async fn notify(&self, item: &MutableItem) {
        // BEP 50 push augments BEP 44. Polling still works if the overlay
        // is unavailable after the confirmed revision was admitted.
        if self.publish(item).await.is_err() {
            log::warn!("BEP 46 published to the DHT but the BEP 50 relay failed");
        }
    }

    async fn renew(&self, item: &MutableItem) -> Result<usize> {
        self.refresh_mutable(item).await
    }
}
