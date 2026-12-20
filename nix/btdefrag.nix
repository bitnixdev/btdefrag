self: {
  config,
  lib,
  pkgs,
  ...
}: let
  inherit (lib) hasPrefix literalExpression mkDefault mkEnableOption mkIf mkOption optional optionalAttrs types;
  cfg = config.services.btdefrag;
  defaultDownloadDir = "/var/lib/btdefrag/downloads";
  downloadDirStr = toString cfg.downloadDir;
  insideStateDir = downloadDirStr == "/var/lib/btdefrag" || hasPrefix "/var/lib/btdefrag/" downloadDirStr;
in {
  options.services.btdefrag = {
    enable = mkEnableOption "btdefrag BitTorrent server";

    package = mkOption {
      type = types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.btdefrag-server;
      defaultText = literalExpression "btdefrag.packages.\${pkgs.stdenv.hostPlatform.system}.btdefrag-server";
      description = "btdefrag server package.";
    };

    user = mkOption {
      type = types.str;
      default = "btdefrag";
      description = "User the server runs as.";
    };

    group = mkOption {
      type = types.str;
      default = "btdefrag";
      description = "Group the server runs as.";
    };

    downloadDir = mkOption {
      type = types.path;
      default = defaultDownloadDir;
      description = "Directory for downloaded files. Outside /var/lib/btdefrag the caller must create it and make it writable by the service user.";
    };

    webListen = mkOption {
      type = types.str;
      default = "[::1]:3000";
      description = "Web UI listen address. An empty string disables the web UI.";
    };

    grpcListen = mkOption {
      type = types.str;
      default = "[::1]:50051";
      description = "gRPC listen address.";
    };

    btListen = mkOption {
      type = types.str;
      default = "[::]:6881";
      description = "BitTorrent peer listen address.";
    };

    utp = mkOption {
      type = types.bool;
      default = true;
      description = "Enable BEP 29 uTP on the peer listener's UDP port.";
    };
  };

  config = mkIf cfg.enable {
    users.groups = mkIf (cfg.group == "btdefrag") {btdefrag = {};};

    users.users = mkIf (cfg.user == "btdefrag") {
      btdefrag = {
        isSystemUser = true;
        group = cfg.group;
        home = "/var/lib/btdefrag";
        description = "btdefrag BitTorrent server user";
      };
    };

    systemd.services.btdefrag = {
      description = "btdefrag BitTorrent server";
      wantedBy = ["multi-user.target"];
      environment =
        {
          BTDEFRAG_DB = "/var/lib/btdefrag/btdefrag.db";
          BTDEFRAG_DOWNLOAD_DIR = downloadDirStr;
          BTDEFRAG_LISTEN = cfg.grpcListen;
          BTDEFRAG_WEB_LISTEN = cfg.webListen;
          BTDEFRAG_BT_LISTEN = cfg.btListen;
          XDG_DATA_HOME = "/var/lib";
        }
        // optionalAttrs cfg.utp {BTDEFRAG_UTP = "true";};
      serviceConfig = {
        ExecStart = "${cfg.package}/bin/btdefrag-server";
        Restart = "on-failure";
        RestartSec = 5;
        User = cfg.user;
        Group = cfg.group;
        StateDirectory =
          if downloadDirStr == defaultDownloadDir
          then ["btdefrag" "btdefrag/downloads"]
          else "btdefrag";
        StateDirectoryMode = "0750";
        UMask = mkDefault "0027";
        PrivateTmp = true;
        NoNewPrivileges = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        ReadWritePaths = optional (!insideStateDir) downloadDirStr;
      };
    };
  };
}
