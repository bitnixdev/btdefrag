// Run inside the benchmark allocation after a full cycle.
import { Database } from "bun:sqlite";
import { strict as assert } from "node:assert";
import { realpathSync } from "node:fs";
import { dirname } from "node:path";

const db = new Database("/results/trials.sqlite", { readonly: true });
const current = db
  .query(
    `SELECT started, scenario, result FROM trials WHERE build = ? AND harness = ?
   ORDER BY id DESC LIMIT 3`,
  )
  .all(
    process.env.SERVER_PACKAGE!,
    dirname(realpathSync(import.meta.path)),
  ) as {
  started: string;
  scenario: string;
  result: string;
}[];

const addresses = [process.env.TRANSMISSION_IP, process.env.QBITTORRENT_IP];
assert(
  addresses.every(Boolean) && addresses[0] !== addresses[1],
  "Missing distinct seeders",
);
const response = await fetch(
  "http://" + process.env.TRACKER_IP + ":9000/status",
  { signal: AbortSignal.timeout(5000) },
);
const { complete, infoHash } = await response.json();
for (const ip of addresses) assert(complete.includes(ip), "Missing seed " + ip);
for (const [scenario, ips] of [
  ["transmission", addresses.slice(0, 1)],
  ["qbittorrent", addresses.slice(1)],
  ["both", addresses],
] as const) {
  const row = current.find((t) => t.scenario === scenario);
  assert(
    row,
    "No recent " + scenario + " result for current build and harness",
  );
  const result = JSON.parse(row.result);
  assert(!result.error, result.error);
  assert.deepEqual(result.ips, ips);
  assert.equal(result.infoHash, infoHash);
  assert.equal(result.bytes, 33554432);
  assert.equal(
    result.sha256,
    "5a1dc94fadf3dadddbd85993812423eac120ecf344cc5182339d4d22558b1d47",
  );
  console.log(row.started, scenario, result.elapsedMs + " ms", result.sha256);
}
