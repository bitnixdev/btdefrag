import { copyFile, mkdir, mkdtemp } from "node:fs/promises";
import { join, resolve } from "node:path";

// Each allocation owns a fixture directory. Always verify its contents from a
// fresh client profile, including after a restart with the same data.
export async function seed(
  client: "qbittorrent" | "transmission",
  dir: string,
): Promise<Bun.Subprocess> {
  const root = resolve(dir);
  const torrent = join(root, "fixture.torrent");
  const profile = await mkdtemp(join(root, `${client}-`));
  const options = {
    cwd: root,
    env: { HOME: profile, TMPDIR: profile, PATH: process.env.PATH },
    stdout: "inherit",
    stderr: "inherit",
  } as const;

  if (client === "qbittorrent") {
    // qBittorrent 5.3 on Linux uses .conf and a separate WebUI group.
    await Bun.write(
      join(profile, "qBittorrent/config/qBittorrent.conf"),
      String.raw`[BitTorrent]
Session\DHTEnabled=false
Session\LSDEnabled=false
Session\PeXEnabled=false
Session\WebTorrentSTUNServer=

[Network]
PortForwardingEnabled=false

[Preferences]
Connection\ResolvePeerCountries=false

[WebUI]
Enabled=false
Address=127.0.0.1
`,
    );
    return Bun.spawn(
      [
        "qbittorrent-nox",
        "--confirm-legal-notice",
        `--profile=${profile}`,
        "--torrenting-port=6881",
        `--save-path=${root}`,
        torrent,
      ],
      options,
    );
  }

  // Transmission renames imported files. Watch a private copy only.
  const watch = join(profile, "watch");
  await mkdir(watch);
  await copyFile(torrent, join(watch, "fixture.torrent"));
  await Bun.write(
    join(profile, "settings.json"),
    JSON.stringify({
      download_dir: root,
      watch_dir: watch,
      watch_dir_enabled: true,
      peer_port: 6881,
      port_forwarding_enabled: false,
      dht_enabled: false,
      lpd_enabled: false,
      pex_enabled: false,
      rpc_enabled: false,
      rpc_bind_address: "127.0.0.1",
    }),
  );
  return Bun.spawn(
    ["transmission-daemon", "--foreground", "--config-dir", profile],
    {
      ...options,
      // Transmission 4.1 opts into the snake_case settings format.
      env: { ...options.env, TR_SAVE_VERSION_FORMAT: "5" },
    },
  );
}
