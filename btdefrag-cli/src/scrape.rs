//! Tracker counters are exact. DHT estimates only cover the current population.
use anyhow::Context;
use btdefrag_proto::btdefrag::{DhtScrapeResponse, ScrapeResponse, dht_scrape_response::Source};
use std::fmt::{self, Display, Formatter};

struct OptionalCount(Option<u64>);

impl Display for OptionalCount {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => value.fmt(out),
            None => out.write_str("-"),
        }
    }
}

pub(super) struct SwarmTable(Source);

impl TryFrom<DhtScrapeResponse> for SwarmTable {
    type Error = anyhow::Error;
    fn try_from(reply: DhtScrapeResponse) -> anyhow::Result<Self> {
        reply.source.map(Self).context("missing scrape result")
    }
}

impl Display for SwarmTable {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        writeln!(
            out,
            "SOURCE\tSEEDS\tNON_SEEDS\tDOWNLOADED\tDOWNLOADERS\tPARTIAL_SEEDS"
        )?;
        match &self.0 {
            Source::Tracker(counts) => write!(
                out,
                "tracker\t{}\t{}\t{}\t{}\t{}",
                counts.complete,
                counts.incomplete,
                counts.downloaded,
                OptionalCount(counts.downloaders),
                OptionalCount(counts.partial_seeds)
            ),
            Source::Dht(estimate) => write!(
                out,
                "DHT estimate\t{:.2}\t{:.2}\t-\t-\t-",
                estimate.seeds, estimate.peers
            ),
        }
    }
}

pub(super) struct TrackerTable(ScrapeResponse);

impl From<ScrapeResponse> for TrackerTable {
    fn from(reply: ScrapeResponse) -> Self {
        Self(reply)
    }
}

impl Display for TrackerTable {
    fn fmt(&self, out: &mut Formatter<'_>) -> fmt::Result {
        out.write_str("INFO_HASH\tCOMPLETE\tDOWNLOADED\tINCOMPLETE\tDOWNLOADERS\tPARTIAL_SEEDS")?;
        for row in &self.0.rows {
            write!(out, "\n{}\t", row.info_hash)?;
            match &row.counts {
                Some(counts) => write!(
                    out,
                    "{}\t{}\t{}\t{}\t{}",
                    counts.complete,
                    counts.downloaded,
                    counts.incomplete,
                    OptionalCount(counts.downloaders),
                    OptionalCount(counts.partial_seeds)
                )?,
                None => out.write_str("-\t-\t-\t-\t-")?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use btdefrag_proto::btdefrag::{ScrapeRow, SwarmCounts, SwarmEstimate};

    // BEP 48 loopback fixture, answer 2 for the x topic.
    const LISTED: SwarmCounts = SwarmCounts {
        complete: 11,
        downloaded: 13772,
        incomplete: 19,
        downloaders: Some(4),
        partial_seeds: Some(15),
    };

    #[test]
    fn dht_scrape_preserves_tracker_counts_and_marks_missing_data() {
        let header = "SOURCE\tSEEDS\tNON_SEEDS\tDOWNLOADED\tDOWNLOADERS\tPARTIAL_SEEDS";
        for (source, row) in [
            (Source::Tracker(LISTED), "tracker\t11\t19\t13772\t4\t15"),
            (
                Source::Tracker(SwarmCounts::default()),
                "tracker\t0\t0\t0\t-\t-",
            ),
            (
                Source::Tracker(SwarmCounts {
                    downloaders: Some(0),
                    partial_seeds: Some(0),
                    ..Default::default()
                }),
                "tracker\t0\t0\t0\t0\t0",
            ),
            (
                Source::Dht(SwarmEstimate {
                    seeds: 1224.9308,
                    peers: 0.0,
                }),
                "DHT estimate\t1224.93\t0.00\t-\t-\t-",
            ),
        ] {
            let table = SwarmTable::try_from(DhtScrapeResponse {
                source: Some(source),
            })
            .unwrap();
            assert_eq!(table.to_string(), format!("{header}\n{row}"));
        }
        assert!(SwarmTable::try_from(DhtScrapeResponse::default()).is_err());
    }

    #[test]
    fn tracker_scrape_keeps_the_original_column_order_and_missing_rows() {
        let reply = ScrapeResponse {
            rows: vec![
                ScrapeRow {
                    info_hash: "x".into(),
                    counts: Some(LISTED),
                },
                ScrapeRow {
                    info_hash: "y".into(),
                    counts: None,
                },
            ],
        };
        assert_eq!(
            TrackerTable::from(reply).to_string(),
            concat!(
                "INFO_HASH\tCOMPLETE\tDOWNLOADED\tINCOMPLETE\tDOWNLOADERS\tPARTIAL_SEEDS\n",
                "x\t11\t13772\t19\t4\t15\n",
                "y\t-\t-\t-\t-\t-",
            )
        );
    }
}
