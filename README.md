# btdefrag

File-centric, content-addressed BitTorrent daemon and CLI. Tracks files by SHA-256 so a single file on disk can back multiple torrents across different directory layouts and piece sizes.

## Philosophy

- **Files are the atoms; torrents are views.** Content (SHA-256) is identity, not path or torrent. Adding a `.torrent` resolves entries to existing managed files with no data duplication.
- **Multi-source across swarms.** Download a file from multiple torrents with different piece lengths by translating through file-relative byte ranges.
- **Partial seeding is first-class.** Verify and seed whatever pieces you already have, and attach more paths later.
- **Torrents are an implementation detail.** The goal is file-level sharing and retrieval rather than per-torrent management.

## Quick start

Enter the Nix dev shell, build, and start the daemon:

```sh
nix develop
cargo build --workspace --locked
./target/debug/btdefrag-server
```

State lives in SQLite under the platform data directory (`btdefrag/btdefrag.db`; override with `--db` / `BTDEFRAG_DB`). Set `BITMAGNET_DB` to a PostgreSQL connection string for Bitmagnet search and alternative lookup.

Use the CLI in another terminal (connects to `http://[::1]:50051`; override with `BTDEFRAG_SERVER`). Both processes must see the same file paths:

```sh
export PATH="$PWD/target/debug:$PATH"
btdefrag health
btdefrag scan /data/media
btdefrag seed my-torrent.torrent
btdefrag files
btdefrag torrents
```

For the web UI at `http://[::1]:3000/`, run a Nix build (`nix build .#btdefrag-server`, which embeds the UI) or pass `--ui-dir` pointing to built UI assets (`nix build .#btdefrag-ui`).

Run `btdefrag-server --help` and `btdefrag --help` for all flags and subcommands.

## Roadmap

See [ROADMAP.md](ROADMAP.md).
