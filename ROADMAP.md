# Roadmap

## Implemented

- **Content-addressed storage & partial seeding** — SHA-256 file scanning, deduplication, many-to-many file/torrent memberships, partial piece verification, attach/detach, file pause/resume.
- **Multi-source downloading** — Cross-swarm piece translation across differing piece sizes, v1/v2/hybrid verification, SHA-256 finalization, local catalog reuse hints (BEP 38).
- **BitTorrent protocol coverage** — All 47 non-deferred BEPs in `bittorrent.org/` (core wire, v2/hybrid, DHT + IPv6/security/read-only/BEP 44/45/46/50/51, uTP, PEX, LSD, HTTP/UDP trackers, private torrents with passkey preservation/redaction, magnets, super-seeding, webseeds/HTTP seeding, RSS/distributed feeds, offline signing/updates, SOCKS5 proxy mode, holepunch), verified with Spock models (`nix develop -c check-beps`).
- **Interfaces & deployment** — gRPC daemon and CLI (`btdefrag-server`, `btdefrag`), Rune WASM web UI (`btdefrag-ui`) with live SSE updates and async pending magnets, NixOS module, private-swarm benchmark harness (`lab/`).
- **Manual Bitmagnet lookup** — `btdefrag search` (name/size lookup) and `btdefrag find-alternatives` (interior piece comparison when comparable hashes exist).

## Remaining

- **On-demand Bitmagnet discovery (`btdefrag discover <file-id>`)** — Extract `find-alternatives` into a reusable `DiscoveryEngine`, persist candidate state (`discovery_candidates`), and auto-register verified alternatives.
- **Background discovery polling** — Periodic `DiscoveryPoller` (`--discovery-interval`) to discover new swarms for managed and incomplete files automatically.
- **Approximate upload totals per file** — Count uploaded payload bytes across all torrents sharing the same managed file, including repeat uploads. Split blocks crossing file boundaries by overlap, exclude padding, and count hardlinked paths only once. Show when counting began rather than attributing historical torrent totals to every file.
- **Hide torrents in UX** — Continue shifting UI and CLI flows from torrent management to file-level sharing and retrieval.
- **Live interop & scale testing** — Real-world client interoperability, NAT/uTP behavior, and multi-swarm benchmarking beyond the LAN lab.
