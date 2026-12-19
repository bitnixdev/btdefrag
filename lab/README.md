# Private swarm pilot

The Nomad service `btdefrag-swarm` runs in namespace `btdefrag-lab` on
`tasty-paper`. Four unprivileged Nix allocations share an isolated bridge.
The tracker generates a private 32 MiB v1 torrent and gives the fixture bytes
only to the two seeders during setup. The benchmark requests the metainfo and
calls the daemon through loopback gRPC. Each download starts with an empty
directory and database.

Each cycle tries Transmission, qBittorrent, then both. The tracker restricts
discovery by IP for single-seed runs. The mixed run allows both peers without
requiring each to contribute bytes. The controller waits five seconds between
trials and another five minutes between cycles. Time to publication starts
before DownloadFile and ends when the output becomes visible, sampled every
50 ms. It excludes daemon startup and independent SHA-256 verification.
These are LAN interoperability measurements. Shared host load and filesystem
caches affect timings.

## Inspect results

With Nomad access, select the running benchmark allocation from
`nomad job status -namespace=btdefrag-lab btdefrag-swarm`. The runner prints
one JSON record per finished trial. Daemon diagnostics go to stderr.

```sh
nomad alloc logs -namespace=btdefrag-lab "$ALLOC" runner
nomad alloc logs -namespace=btdefrag-lab -stderr "$ALLOC" runner
nomad alloc exec -namespace=btdefrag-lab -task=runner -t=false "$ALLOC" bun /local/nix-profile/share/btdefrag-lab/verify.ts
```

The benchmark stores the same observations in `/results/trials.sqlite` on
the dedicated ZFS volume. The build and harness columns identify Nix outputs.
Count errors separately when comparing timing distributions. An interrupted
allocation can leave a gap before a trial is recorded.

```sql
SELECT build, scenario, count(*) AS attempts,
       count(json_extract(result, '$.error')) AS failures,
       round(avg(json_extract(result, '$.elapsedMs'))) AS mean_ms
FROM trials
GROUP BY build, harness, scenario;
```

## Update a build

Run `bun test lab` and build the two Linux outputs on the target or copy their
closures to it. Keep the outputs rooted while deploying. The job reads exact
store paths, so every deployment must stage both outputs first.

```sh
nix build .#btdefrag-server -o result-server
nix build .#btdefrag-lab -o result-lab
readlink result-server
readlink result-lab
```

Pin the paths in `terraform/stacks/tasty-paper/btdefrag-swarm.tf` in the
infrastructure repo. Review the Terraform plan for `nomad_job.btdefrag_swarm`
and apply from that repo's dev shell. Preserve the results volume across
updates. Verify all four allocations are running and check each scenario for
the expected SHA-256 digest before comparing builds.
