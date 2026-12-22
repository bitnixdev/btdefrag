# Private swarm pilot

Nomad job `btdefrag-swarm` (namespace `btdefrag-lab` on `tasty-paper`) runs four unprivileged Nix allocations on an isolated bridge:

- Tracker serves a private 32 MiB v1 torrent; only the two seeders (Transmission, qBittorrent) receive the fixture bytes.
- Runner starts each trial with an empty DB/dir, calls `DownloadFile` over loopback gRPC, and loops through Transmission, qBittorrent, and both (5 s between trials, 5 min between cycles).
- Timing measures `DownloadFile` to visible output (50 ms polling), excluding daemon startup and SHA-256 verification. Shared host load and page cache affect LAN timings.

## Inspect results

Pick the benchmark allocation from `nomad job status -namespace=btdefrag-lab btdefrag-swarm` (runner logs one JSON record per trial; daemon logs go to stderr):

```sh
nomad alloc logs -namespace=btdefrag-lab "$ALLOC" runner
nomad alloc logs -namespace=btdefrag-lab -stderr "$ALLOC" runner
nomad alloc exec -namespace=btdefrag-lab -task=runner -t=false "$ALLOC" bun /local/nix-profile/share/btdefrag-lab/verify.ts
```

Trials are also recorded in `/results/trials.sqlite` on the ZFS volume (keyed by Nix `build`/`harness` store paths; interrupted runs may leave gaps):

```sql
SELECT build, scenario, count(*) AS attempts,
       count(json_extract(result, '$.error')) AS failures,
       round(avg(json_extract(result, '$.elapsedMs'))) AS mean_ms
FROM trials
GROUP BY build, harness, scenario;
```

## Deploy a new build

Run `bun test lab`, build both Linux outputs on the target (or copy closures), and keep GC roots while deploying:

```sh
nix build .#btdefrag-server -o result-server
nix build .#btdefrag-lab -o result-lab
readlink result-server result-lab
```

Pin both store paths in `terraform/stacks/tasty-paper/btdefrag-swarm.tf` (infrastructure repo), review the `nomad_job.btdefrag_swarm` plan, and apply. Preserve the results volume, verify all four allocations are running, and confirm each scenario's SHA-256 digest before comparing timings.
