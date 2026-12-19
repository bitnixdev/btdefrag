import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { tracker } from "./tracker";

const ip = "10.203.47.2",
  seedA = "10.203.47.3",
  seedB = "10.203.47.4",
  client = "10.203.47.5";
const request = (path: string) => new Request("http://" + ip + ":9000/" + path);

test("each private torrent verifies all 128 pieces and keeps the same identity across seed choices", async () => {
  const handle = tracker(ip);
  const data = Buffer.from(
    await handle(request("fixture.bin"), client).arrayBuffer(),
  );
  const { infoHash, sha256, size } = await handle(
    request("status"),
    client,
  ).json();
  expect(size).toBe(33554432);
  expect(data.length).toBe(size);
  expect(createHash("sha256").update(data).digest("hex")).toBe(sha256);
  expect(sha256).toBe(
    "5a1dc94fadf3dadddbd85993812423eac120ecf344cc5182339d4d22558b1d47",
  );
  for (const suffix of ["", "?seed=" + seedA, "?seed=" + seedB]) {
    const torrent = Buffer.from(
      await handle(request("fixture.torrent" + suffix), client).arrayBuffer(),
    );
    const announce = "http://" + ip + ":9000/announce" + suffix;
    const prefix = "d8:announce" + announce.length + ":" + announce + "4:info";
    expect(torrent.subarray(0, prefix.length).toString()).toBe(prefix);
    const raw = torrent.subarray(prefix.length, -1);
    expect(createHash("sha1").update(raw).digest("hex")).toBe(infoHash);
    const marker = "6:pieces2560:";
    const start = raw.indexOf(marker) + marker.length;
    for (let i = 0; i < 128; i++) {
      expect(raw.subarray(start + i * 20, start + (i + 1) * 20)).toEqual(
        createHash("sha1")
          .update(data.subarray(i << 18, (i + 1) << 18))
          .digest(),
      );
    }
    expect(raw.subarray(start + 2560).toString()).toBe("7:privatei1ee");
  }
});

test("binary announces isolate targeted downloads in both directions and forget stopped or expired peers", async () => {
  const handle = tracker(ip);
  const status = async (now = 0) =>
    handle(request("status"), client, now).json();
  const hash = (await status()).infoHash.replace(/../g, "%$&");
  const announce = async (address: string, params: string, infoHash = hash) =>
    Buffer.from(
      await handle(
        request(
          "announce?" +
            params +
            "&info_hash=" +
            infoHash +
            "&port=6881&ip=192.0.2.99",
        ),
        address,
        0,
      ).arrayBuffer(),
    ).toString("latin1");
  expect(await announce(seedA, "left=0", "%01")).toContain("failure reason");
  expect((await status()).complete).toEqual([]);
  await announce(seedA, "left=0");
  await announce(seedB, "left=0");
  expect((await status()).complete).toEqual([seedA, seedB]);
  const a = "\x0a\xcb\x2f\x03\x1a\xe1",
    b = "\x0a\xcb\x2f\x04\x1a\xe1";
  expect(await announce(client, "seed=" + seedA + "&left=512")).toBe(
    "d8:intervali10e5:peers6:" + a + "e",
  );
  expect(await announce(seedB, "left=0")).toBe(
    "d8:intervali10e5:peers6:" + a + "e",
  );
  expect(await announce(client, "left=512")).toBe(
    "d8:intervali10e5:peers12:" + a + b + "e",
  );
  await announce(seedA, "left=0&event=stopped");
  expect((await status()).complete).toEqual([seedB]);
  expect((await status(3600000)).complete).toEqual([]);
});
