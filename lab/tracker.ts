import { createHash } from "node:crypto";
import { isIPv4 } from "node:net";

const size = 32 * 1024 * 1024;
const pieceLength = 256 * 1024;
// Fixed SHAKE output gives each piece different, reproducible bytes.
const data = createHash("shake256", { outputLength: size })
  .update("btdefrag swarm pilot v1")
  .digest();
const sha256 = createHash("sha256").update(data).digest("hex");

function join(...parts: (string | Buffer)[]) {
  return Buffer.concat(
    parts.map((p) => (typeof p === "string" ? Buffer.from(p) : p)),
  );
}
function bytes(value: Buffer | string) {
  return join(`${Buffer.byteLength(value)}:`, value);
}

const pieces = [];
for (let offset = 0; offset < size; offset += pieceLength) {
  pieces.push(
    createHash("sha1")
      .update(data.subarray(offset, offset + pieceLength))
      .digest(),
  );
}
// BEP 3 dictionary keys must be sorted. Only the raw info dictionary is hashed.
const info = join(
  `d6:lengthi${size}e4:name11:fixture.bin12:piece lengthi${pieceLength}e6:pieces`,
  bytes(Buffer.concat(pieces)),
  "7:privatei1ee",
);
const infoHash = createHash("sha1").update(info).digest("hex");

function matchesHash(url: URL) {
  // URLSearchParams would replace non-UTF-8 bytes in a binary info_hash.
  const raw = /[?&]info_hash=([^&]*)/.exec(url.search)?.[1];
  if (!raw) return false;
  const binary = raw
    .replaceAll("+", " ")
    .replace(/%([0-9a-f]{2})/gi, (_, hex) =>
      String.fromCharCode(parseInt(hex, 16)),
    );
  return Buffer.from(binary, "latin1").toString("hex") === infoHash;
}

export function tracker(ip: string) {
  if (!isIPv4(ip)) throw new Error("TRACKER_IP must be an IPv4 address");
  // The pilot runs one client per allocation. Never trust an announced IP.
  const peers = new Map<
    string,
    { port: number; complete: boolean; seen: number; seed: string | null }
  >();
  return (request: Request, address: string, now = Date.now()) => {
    const url = new URL(request.url);
    if (request.method !== "GET") return new Response(null, { status: 405 });
    const seed = url.searchParams.get("seed");
    if (seed !== null && !isIPv4(seed))
      return new Response("invalid seed", { status: 400 });
    for (const [host, peer] of peers) {
      // btdefrag currently reannounces every 30 minutes.
      if (now - peer.seen >= 3600_000) peers.delete(host);
    }
    switch (url.pathname) {
      case "/fixture.bin":
        return new Response(data);
      case "/fixture.torrent": {
        const announce =
          "http://" + ip + ":9000/announce" + (seed ? "?seed=" + seed : "");
        const torrent = join(
          "d8:announce",
          bytes(announce),
          "4:info",
          info,
          "e",
        );
        return new Response(torrent, {
          headers: { "Content-Type": "application/x-bittorrent" },
        });
      }
      case "/status": {
        const complete = [...peers]
          .filter(([, p]) => p.complete)
          .map(([host]) => host)
          .sort();
        return Response.json({ infoHash, sha256, size, complete });
      }
      case "/announce": {
        const port = Number(url.searchParams.get("port"));
        const left = url.searchParams.get("left");
        if (
          !isIPv4(address) ||
          !matchesHash(url) ||
          !Number.isInteger(port) ||
          port < 1 ||
          port > 65535 ||
          !left ||
          !/^\d+$/.test(left)
        ) {
          return new Response(
            join("d14:failure reason", bytes("invalid announce"), "e"),
          );
        }
        if (url.searchParams.get("event") === "stopped") peers.delete(address);
        else
          peers.set(address, {
            port,
            complete: Number(left) === 0,
            seed,
            seen: now,
          });
        const compact: number[] = [];
        for (const [host, peer] of peers) {
          // Keep a targeted trial private in both discovery directions.
          if (
            host !== address &&
            (!seed || host === seed) &&
            (!peer.seed || peer.seed === address)
          )
            compact.push(
              ...host.split(".").map(Number),
              peer.port >> 8,
              peer.port & 255,
            );
        }
        return new Response(
          join("d8:intervali10e5:peers", bytes(Buffer.from(compact)), "e"),
        );
      }
      default:
        return new Response(null, { status: 404 });
    }
  };
}
