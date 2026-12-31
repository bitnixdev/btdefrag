# Protocol & BEPs

Always read `bittorrent.org/bep_NNNN.rst` before implementing or changing a BEP. Put spec logic and tests in `btdefrag-server/src/bep/bep_NNNN.rs` (or directory) and index it in `btdefrag-server/src/bep/mod.rs` (all 47 non-deferred BEPs are indexed there).

Model protocol interactions in `spec/*.spock` before editing Rust, and verify with `nix develop -c check-beps` (driver tests live in `btdefrag-server/tests/spock`).

Module ownership:
- `protocol/peer.rs` — connection I/O and negotiated message dispatch
- `tracker/` — tracker transport dispatch (HTTP/UDP) and tiered announces
- `torrent/` — version/identity selection and cross-torrent file comparison
- `swarm/` — coordination with storage, persistence, and peer lifecycles

Key protocol invariants (full list in `.agents/invariants.json`, `INV-001`–`INV-008`):
- **Identity & hybrids (`INV-001`)**: preserve raw `info` dict bytes; authenticate hybrids against both supplied digests and abort on disagreement; preserve the negotiated wire topic across discovery, PEX, cache, and restart. Pure v2 aligns each nonempty file to a piece boundary (`TorrentLayout::from_resolved` excludes gaps); hybrids use v1 wire identity, explicit BEP 47 padding, and SHA-1 pieces while retaining v2 hash exchange; `pieces_root` is stable across piece lengths. Parse file attributes via `FileProperties` and rely on piece verification for integrity.
- **Private isolation & retry state (`INV-002`, `INV-007`)**: `Discovery` (`bep_0027`) gates all public discovery; once authenticated as private, keep one active tracker at a time and complete revocation of prior peer sockets, pending handshakes, and queued work before announcing to its replacement; never leak passkeys in logs, errors, or API/UI output. Keep progress, transport permissions, and retry deadlines with their live swarm and source, and honor requested backoff.
- **Live reads & withdrawals (`INV-003`, `INV-004`)**: authenticate complete pieces before crediting reused bytes; recheck live seed view and file boundaries when serving peer blocks or HTTP seeds; withdraw/retire obsolete offers and settle each accepted FAST/v2 request once.
- **DHT & signed feeds (`INV-005`, `INV-006`)**: bind each DHT transaction, token, reply, and advertised port to its originating socket; bind feed revisions to the authorized publisher and explicit `so` file selection, refusing stale/invalid updates without advancing cursors or widening selections, and promote local publications only after storage acknowledgement.
- **Atomic registration (`INV-008`)**: register torrent identity, listener, local hints, webseeds, and pending files in one transaction (`OwnDb::register_torrent` or a download transaction; `upsert_torrent` is test-only), preserving prior state on failure.
- **Guardrails**: never infer capabilities or trust from BEP 20 peer-ID prefixes; never migrate private, tokenized, or authenticated trackers via BEP 34 DNS; never fetch BEP 38 hinted swarms merely because referenced; direct discovery survives PEX referral withdrawal; keep stored torrent JSON backward compatible.

### Handshake Reserved Bits

| Byte          | Mask   | BEP    | Feature                         |
| ------------- | ------ | ------ | ------------------------------- |
| `reserved[5]` | `0x10` | BEP 10 | Extension protocol              |
| `reserved[7]` | `0x10` | BEP 52 | V2 upgrade on validated hybrids |
| `reserved[7]` | `0x08` | BEP 4  | NAT traversal                   |
| `reserved[7]` | `0x04` | BEP 6  | Fast extension                  |
| `reserved[7]` | `0x02` | BEP 4  | XBT peer exchange               |
| `reserved[7]` | `0x01` | BEP 5  | DHT                             |
