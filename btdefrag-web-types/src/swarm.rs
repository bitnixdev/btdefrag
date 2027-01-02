//! Observations shared by the two torrent inspectors.
use serde::{Deserialize, Serialize};

/// Persisted payload bytes and UTC event times for one torrent across
/// sessions. A missing time means the server has no record of that event.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentHistory {
    pub downloaded: i64,
    pub uploaded: i64,
    pub last_seeder_seen_at: Option<String>,
    pub last_download_at: Option<String>,
    pub last_upload_at: Option<String>,
}

/// The lightweight poll keeps the original live fields at the top level.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SwarmUpdate {
    #[serde(flatten)]
    pub swarm: SwarmSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<TorrentHistory>,
}

/// One tracker announce, never a sum across overlapping trackers.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackerPopulation {
    pub seeders: u32,
    pub leechers: u32,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SwarmSnapshot {
    pub total_pieces: u32,
    pub seeders: u32,
    /// Distributed copies from remote inventories only. Unknown when the
    /// piece domain is empty or no connected peer has reported inventory.
    pub availability: Option<f64>,
    pub tracker: Option<TrackerPopulation>,
    /// One row per distinct connected peer, including seeders.
    pub peers: Vec<ConnectedPeer>,
}

impl SwarmSnapshot {
    pub fn unknown_inventories(&self) -> usize {
        self.peers
            .iter()
            .filter(|peer| peer.pieces.is_none())
            .count()
    }
}

/// Payload totals cover the current connections. Rates are bytes per
/// second over the most recent five seconds, including idle time.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectedPeer {
    /// An IP and port when known. Never a proxy address.
    pub address: Option<String>,
    pub client: Option<String>,
    pub pieces: Option<u32>,
    pub inbound: bool,
    pub utp: bool,
    pub interested: bool,
    pub uploaded: u64,
    pub downloaded: u64,
    pub upload_rate: u64,
    pub download_rate: u64,
}
