//! A scrape is an explicit operation on a locally authenticated public swarm.
//! Reject disabled discovery and missing metadata before contacting any host.
use super::Estimate;
use crate::{
    bep::{
        bep_0005::node::DhtHandle, bep_0009::MetadataIdentity, bep_0027::Discovery,
        bep_0048::Scrape,
    },
    db::own::OwnDb,
    tracker::TrackerClient,
};
use btdefrag_proto::btdefrag::{
    DhtScrapeRequest, DhtScrapeResponse, ScrapeResponse, SwarmEstimate, dht_scrape_response::Source,
};
use tokio::time::{Duration, timeout};
use tonic::Status;

pub(crate) struct SwarmScrape(MetadataIdentity);

impl TryFrom<DhtScrapeRequest> for SwarmScrape {
    type Error = Status;
    fn try_from(request: DhtScrapeRequest) -> Result<Self, Self::Error> {
        let invalid =
            || Status::invalid_argument("expected a 40 or 64 digit hexadecimal info hash");
        let identity = match request.info_hash.len() {
            40 => {
                let mut hash = [0; 20];
                hex::decode_to_slice(request.info_hash, &mut hash).map_err(|_| invalid())?;
                MetadataIdentity::V1(hash)
            }
            64 => {
                let mut hash = [0; 32];
                hex::decode_to_slice(request.info_hash, &mut hash).map_err(|_| invalid())?;
                MetadataIdentity::V2(hash)
            }
            _ => return Err(invalid()),
        };
        Ok(Self(identity))
    }
}
impl From<Estimate> for SwarmEstimate {
    fn from(estimate: Estimate) -> Self {
        Self {
            seeds: estimate.seeds,
            peers: estimate.peers,
        }
    }
}

impl SwarmScrape {
    pub(crate) async fn run(
        self,
        db: &OwnDb,
        dht: &DhtHandle,
        tracker: &TrackerClient,
    ) -> Result<DhtScrapeResponse, Status> {
        let denied =
            || Status::failed_precondition("requires a registered, verified public torrent");
        let row = db
            .known_swarm(self.0)
            .await
            .map_err(|_| Status::unavailable("torrent database unavailable"))?
            .ok_or_else(denied)?;
        let metadata = row.info_dict.as_deref().ok_or_else(denied)?;
        if !self.0.verify(metadata)
            || !Discovery::try_from(metadata).is_ok_and(Discovery::allows_exchange)
        {
            return Err(denied());
        }
        let topic = self.0.wire_hash();
        let topics = [hex::encode(topic)];
        // Reuse BEP 48 transport limits, DNS preferences and retry backoff.
        // A reported zero is authoritative, an omitted row is not.
        let attempt = async {
            for endpoint in row.tracker_url_tiers.iter().flatten().take(8) {
                let Ok(request) = Scrape::try_from((endpoint.as_str(), topics.as_slice())) else {
                    continue;
                };
                let Ok(report) = tracker.scrape(request).await else {
                    continue;
                };
                let report: ScrapeResponse = report.into();
                if let Some(counts) = report.rows.into_iter().next().and_then(|row| row.counts) {
                    return Some(Source::Tracker(counts));
                }
            }
            None
        };
        let source = match timeout(Duration::from_secs(10), attempt).await {
            Ok(Some(counts)) => counts,
            _ => {
                let estimate = dht
                    .scrape(topic)
                    .await
                    .map_err(|_| Status::unavailable("DHT scrape busy or no usable estimate"))?;
                Source::Dht(estimate.into())
            }
        };
        Ok(DhtScrapeResponse {
            source: Some(source),
        })
    }
}
