{pkgs, ...}: let
  beps = pkgs.callPackage ../bep-checks.nix {};
  udptConfig = pkgs.writeText "udpt.toml" ''
    mode = "dynamic"

    [udp]
    announce_interval = 120
    bind_address = "0.0.0.0:9001"
  '';

  qbittorrentWebUIPort = "18080";

  qbittorrentConfig = pkgs.writeText "qBittorrent.ini" ''
    [Preferences]
    WebUI\LocalHostAuth=false
  '';

  qbittorrent = pkgs.writeShellScriptBin "qbittorrent-dev" ''
    PROFILE="''${SUPERVISORD_CWD:-.}/.dev/qbittorrent"
    CONF_DIR="$PROFILE/qBittorrent/config"
    mkdir -p "$CONF_DIR"
    if [ ! -f "$CONF_DIR/qBittorrent.ini" ]; then
      cp ${qbittorrentConfig} "$CONF_DIR/qBittorrent.ini"
    fi
    exec ${pkgs.qbittorrent-nox}/Applications/qbittorrent-nox.app/Contents/MacOS/qbittorrent-nox \
      --confirm-legal-notice \
      --profile="$PROFILE" \
      --webui-port=${qbittorrentWebUIPort}
  '';
in {
  config = {
    devShell = {
      contents = with pkgs; [
        protobuf
        openssl
        pkg-config
        postgresql
        udpt
        lld
        wasm-bindgen-cli
        (pkgs.callPackage ../packages/spock.nix {})
        (pkgs.writeShellApplication {
          name = "check-beps";
          text = ''
            ${beps.before}
            trap 'rm -f -- "$BTDEFRAG_SPOCK_REPORTS"/{models,drivers,trace-*}; rmdir -- "$BTDEFRAG_SPOCK_REPORTS"' EXIT
            cargo test --workspace --locked -- --include-ignored
            ${beps.after}
          '';
        })
      ];
    };
    programs.rust.enable = true;
    programs.supervisord.enable = true;
    programs.supervisord.programs = {
      btdefrag = {
        autostart = false;
        command = "./target/release/btdefrag-server --ui-dir ./btdefrag-ui/dist";
        restart_when_binary_changed = true;
      };
      udpt = {
        command = "${pkgs.udpt}/bin/udpt-rs -c ${udptConfig}";
      };
      qbittorrent = {
        command = "${qbittorrent}/bin/qbittorrent-dev";
      };
    };
  };
}
