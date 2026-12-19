//! One operator-requested public endpoint. Referrals are returned as
//! untrusted data and never contacted automatically.
use super::NodeSample;
use crate::bep::{
    bep_0005::{node::DhtHandle, node_id::NodeId},
    bep_0024::PublicAddress,
};
use anyhow::{Context, Result, ensure};
use btdefrag_proto::btdefrag::{DhtSampleRequest, DhtSampleResponse, SampleContact};
use std::net::SocketAddr;

pub(crate) struct SampleRequest {
    endpoint: SocketAddr,
    target: NodeId,
}

impl TryFrom<DhtSampleRequest> for SampleRequest {
    type Error = anyhow::Error;
    fn try_from(request: DhtSampleRequest) -> Result<Self> {
        let endpoint = request
            .node_addr
            .parse::<SocketAddr>()
            .context("expected a numeric IP:port")?;
        ensure!(
            endpoint.port() != 0 && PublicAddress::try_from(endpoint.ip()).is_ok(),
            "expected a public DHT endpoint"
        );
        let target = if let Some(text) = request.target {
            let mut bytes = [0; 20];
            hex::decode_to_slice(text, &mut bytes)
                .context("target requires 40 hexadecimal digits")?;
            NodeId::from(bytes)
        } else {
            NodeId::generate()
        };
        Ok(Self { endpoint, target })
    }
}

impl SampleRequest {
    pub(crate) async fn execute(self, dht: &DhtHandle) -> Result<DhtSampleResponse> {
        Ok(dht
            .sample_infohashes(self.endpoint, self.target)
            .await?
            .into())
    }
}

impl From<NodeSample> for DhtSampleResponse {
    fn from(page: NodeSample) -> Self {
        let contacts = [false, true]
            .into_iter()
            .flat_map(|v6| page.nodes.contacts(v6))
            .map(|contact| SampleContact {
                node_id: hex::encode(contact.id.as_bytes()),
                node_addr: contact.addr.to_string(),
            })
            .collect();
        Self {
            node_id: hex::encode(page.sender.as_bytes()),
            interval: page.interval,
            num: page.total,
            samples: page.hashes.into_iter().map(hex::encode).collect(),
            contacts,
        }
    }
}
