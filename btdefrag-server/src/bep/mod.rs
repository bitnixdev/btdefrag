//! Protocol implementations indexed by the corresponding bittorrent.org specification.
//! Connections, tracker dispatch and swarm lifetimes live outside this module.

/// Base protocol, v1 metainfo and HTTP announces.
pub mod bep_0003;
/// Reserved flags and message allocations.
pub mod bep_0004;
/// Distributed hash table.
pub mod bep_0005;
/// Fast extension.
pub mod bep_0006;
/// IPv6 tracker support.
pub mod bep_0007;
/// Metadata exchange.
pub mod bep_0009;
/// Extension negotiation.
pub mod bep_0010;
/// Peer exchange.
pub mod bep_0011;
/// Multitracker tiers.
pub mod bep_0012;
/// Local Service Discovery.
pub mod bep_0014;
/// UDP tracker protocol.
pub mod bep_0015;
/// Initial distribution for full seeds.
pub mod bep_0016;
/// HTTP seed scripts with per-endpoint retry control.
pub mod bep_0017;
/// GetRight webseeds and the shared HTTP seed client.
pub mod bep_0019;
/// Peer ID conventions.
pub mod bep_0020;
/// Partial seeds.
pub mod bep_0021;
/// Compact peer lists.
pub mod bep_0023;
/// External IP address.
pub mod bep_0024;
/// Alternate ISP cache discovery.
pub mod bep_0025;
/// Private tracker isolation.
pub mod bep_0027;
/// UDP peer transport with delay-based congestion control.
pub mod bep_0029;
/// SHA-1 Merkle torrent authentication and extension frames.
pub mod bep_0030;
/// Failure retry intervals for tracker queries.
pub mod bep_0031;
/// IPv6 DHT extensions.
pub mod bep_0032;
/// Distributed swarm scrapes.
pub mod bep_0033;
/// DNS tracker preferences.
pub mod bep_0034;
/// Torrent signatures and explicit publisher trust.
pub mod bep_0035;
/// Torrent RSS feeds.
pub mod bep_0036;
/// Anonymous BitTorrent over SOCKS5.
pub mod bep_0037;
/// Local file reuse via similar and collections hints.
pub mod bep_0038;
/// Signed torrent updates via feed URL.
pub mod bep_0039;
/// Canonical peer priority.
pub mod bep_0040;
/// UDP tracker URL options.
pub mod bep_0041;
/// Security extension for DHT identity and storage.
pub mod bep_0042;
/// Read-only DHT nodes.
pub mod bep_0043;
/// DHT storage of immutable and signed mutable data.
pub mod bep_0044;
/// Multiple-address DHT operation.
pub mod bep_0045;
/// Torrent updates via DHT mutable items.
pub mod bep_0046;
/// File attributes.
pub mod bep_0047;
/// HTTP and UDP tracker statistics.
pub mod bep_0048;
/// Distributed torrent feeds.
pub mod bep_0049;
/// Publish/subscribe for BEP 44 mutable items.
pub mod bep_0050;
/// A bounded sample of public DHT peer-store keys.
pub mod bep_0051;
/// BitTorrent v2 and hybrid metainfo, Merkle trees and hash exchange.
pub mod bep_0052;

/// Select-only file ranges in magnet URIs.
pub mod bep_0053;
/// Withdrawing unavailable pieces.
pub mod bep_0054;
/// Peer rendezvous over uTP.
pub mod bep_0055;

#[cfg(test)]
pub(crate) mod conformance;
