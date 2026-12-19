//! Only the transport adapter depends on the RPC messages.
use super::{Counts, Scrape, ScrapeReport};
use btdefrag_proto::btdefrag::{ScrapeRequest, ScrapeResponse, ScrapeRow, SwarmCounts};

impl TryFrom<ScrapeRequest> for Scrape {
    type Error = anyhow::Error;
    fn try_from(request: ScrapeRequest) -> anyhow::Result<Self> {
        Self::try_from((request.tracker_url.as_str(), request.info_hashes.as_slice()))
    }
}

impl From<ScrapeReport> for ScrapeResponse {
    fn from(report: ScrapeReport) -> Self {
        Self {
            rows: report
                .0
                .into_iter()
                .map(|(hash, counts)| ScrapeRow {
                    info_hash: hex::encode(hash),
                    counts: counts.map(Into::into),
                })
                .collect(),
        }
    }
}

impl From<Counts> for SwarmCounts {
    fn from(row: Counts) -> Self {
        Self {
            complete: row.complete,
            downloaded: row.downloaded,
            incomplete: row.incomplete,
            downloaders: row.downloaders,
            partial_seeds: row.partial_seeds,
        }
    }
}
