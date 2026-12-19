import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { networkInterfaces } from "node:os";
import { mkdir, rm } from "node:fs/promises";
import { seed } from "./peers";

const role = process.env.NOMAD_GROUP_NAME;
const local = process.env.NOMAD_TASK_DIR!;
const work = local + "/work";
const tracker = "http://" + process.env.TRACKER_IP + ":9000";
const scenarios = ["transmission", "qbittorrent", "both"] as const;

async function get(path: string) {
  // Nomad registers the tracker before the HTTP listener is ready.
  const deadline = performance.now() + 30000;
  for (;;) {
    try {
      const res = await fetch(tracker + path, {
        signal: AbortSignal.timeout(10000),
      });
      if (!res.ok) throw Error(path + ": HTTP " + res.status);
      return res;
    } catch (err) {
      if (performance.now() >= deadline) throw err;
      await Bun.sleep(1000);
    }
  }
}

async function reset() {
  if (!local) throw Error("Missing Nomad task directory");
  await rm(work, { recursive: true, force: true });
  await mkdir(work);
}

async function rpc(method: string, body = {}) {
  const proc = Bun.spawn(
    [
      "grpcurl",
      "-plaintext",
      "-max-time",
      "5",
      "-import-path",
      import.meta.dir,
      "-proto",
      "btdefrag.proto",
      "-d",
      JSON.stringify(body),
      "127.0.0.1:50051",
      "btdefrag.BtDefrag/" + method,
    ],
    { stderr: "pipe" },
  );
  const [code, out, err] = await Promise.all([
    proc.exited,
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ]);
  if (code) throw Error(err);
  return JSON.parse(out);
}

async function trial(scenario: (typeof scenarios)[number]) {
  await reset();
  const sources = scenario === "both" ? scenarios.slice(0, 2) : [scenario];
  const ips = sources.map((name) => process.env[name.toUpperCase() + "_IP"]);
  let status;
  for (let i = 0; i < 90; i++) {
    status = await (await get("/status")).json();
    if (ips.every((ip) => ip && status.complete.includes(ip))) break;
    if (i === 89)
      throw Error("Seeds unavailable: " + JSON.stringify({ ips, status }));
    await Bun.sleep(1000);
  }
  const torrentPath = work + "/fixture.torrent";
  await Bun.write(
    torrentPath,
    await get("/fixture.torrent" + (ips.length === 1 ? "?seed=" + ips[0] : "")),
  );
  const outputPath = work + "/fixture.bin";
  const daemon = Bun.spawn(
    [
      "btdefrag-server",
      "--db",
      work + "/state.sqlite",
      "--listen",
      "127.0.0.1:50051",
      "--bt-listen",
      "0.0.0.0:6881",
      "--default-download-dir",
      work,
    ],
    {
      cwd: work,
      env: {
        ...process.env,
        BTDEFRAG_WEB_LISTEN: "",
        RUST_LOG: "info,btdefrag_server::protocol::peer=debug",
      },
      stdout: "inherit",
      stderr: "inherit",
    },
  );
  try {
    for (let attempt = 0; ; attempt++) {
      try {
        await rpc("Health");
        break;
      } catch (err) {
        if (daemon.exitCode !== null || attempt >= 30) throw err;
        await Bun.sleep(200);
      }
    }
    const start = performance.now();
    const download = await rpc("DownloadFile", {
      fileSize: status.size,
      outputPath,
      sources: [{ infoHash: status.infoHash, fileIndex: 0, torrentPath }],
    });
    if (download.error || !download.downloadId)
      throw Error(JSON.stringify(download));
    const file = Bun.file(outputPath);
    while (!(await file.exists())) {
      if (daemon.exitCode !== null || daemon.signalCode)
        throw Error("Daemon exited during transfer");
      if (performance.now() - start > 120000)
        throw Error(
          "Transfer timeout: " + JSON.stringify(await rpc("ListDownloads")),
        );
      await Bun.sleep(50);
    }
    const elapsedMs = Math.round(performance.now() - start);
    const bytes = await Bun.file(outputPath).arrayBuffer();
    const sha256 = createHash("sha256")
      .update(new Uint8Array(bytes))
      .digest("hex");
    if (bytes.byteLength !== status.size || sha256 !== status.sha256)
      throw Error("Fixture mismatch: " + sha256);
    return {
      ips,
      elapsedMs,
      bytes: bytes.byteLength,
      sha256,
      infoHash: status.infoHash,
    };
  } finally {
    daemon.kill();
    const timer = setTimeout(() => daemon.kill("SIGKILL"), 5000);
    await daemon.exited;
    clearTimeout(timer);
  }
}

async function benchmark() {
  const db = new Database("/results/trials.sqlite", { create: true });
  db.run(
    "CREATE TABLE IF NOT EXISTS trials(id INTEGER PRIMARY KEY, started TEXT, build TEXT, harness TEXT, scenario TEXT, result TEXT)",
  );
  const insert = db.prepare(
    "INSERT INTO trials(started,build,harness,scenario,result) VALUES(?,?,?,?,?)",
  );
  for (;;) {
    for (const scenario of scenarios) {
      const started = new Date().toISOString();
      console.log("Starting", scenario);
      const result = await trial(scenario).catch((error) => ({
        error: String(error),
      }));
      const record = {
        started,
        build: process.env.SERVER_PACKAGE!,
        harness: import.meta.dir,
        scenario,
        ...result,
      };
      insert.run(
        started,
        record.build,
        record.harness,
        scenario,
        JSON.stringify(result),
      );
      console.log(JSON.stringify(record));
      await Bun.sleep(5000);
    }
    await Bun.sleep(300000);
  }
}

if (role === "tracker") {
  const ip = Object.values(networkInterfaces())
    .flat()
    .find((i) => i?.family === "IPv4" && !i.internal)?.address;
  if (!ip) throw Error("No allocation IP");
  const { tracker: makeTracker } = await import("./tracker");
  const handle = makeTracker(ip);
  Bun.serve({
    hostname: ip,
    port: 9000,
    fetch: (req, server) => handle(req, server.requestIP(req)?.address ?? ""),
  });
  console.log("Tracker ready at", ip);
} else if (role === "qbittorrent" || role === "transmission") {
  await reset();
  for (const name of ["fixture.bin", "fixture.torrent"])
    await Bun.write(work + "/" + name, await get("/" + name));
  const child = await seed(role, work);
  process.on("SIGTERM", () => child.kill());
  process.exit(await child.exited);
} else if (role === "benchmark") await benchmark();
else throw Error("Unknown role: " + role);
