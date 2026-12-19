{
  lib,
  callPackage,
  rustPlatform,
  fetchurl,
  pkg-config,
  protobuf,
  openssl,
  sqlite,
}: let
  beps = callPackage ../bep-checks.nix {};
in
  rustPlatform.buildRustPackage {
    pname = "btdefrag-server";
    version = (builtins.fromTOML (builtins.readFile ../../btdefrag-server/Cargo.toml)).package.version;
    src = lib.fileset.toSource {
      root = ../..;
      fileset = lib.fileset.unions [
        ../../Cargo.toml
        ../../Cargo.lock
        ../../btdefrag-cli
        ../../btdefrag-proto
        ../../btdefrag-server
        ../../spec
      ];
    };
    cargoLock = {
      lockFile = ../../Cargo.lock;
      outputHashes."bluth-0.1.6" = "sha256-Jm2Xt0fm4cZpsWmtZezsq/sXDx3QOVfentUXpuKQYPI=";
    };
    cargoBuildFlags = ["-p" "btdefrag-server"];
    cargoTestFlags = ["-p" "btdefrag-server"];
    nativeCheckInputs = [(callPackage ./spock.nix {})];
    checkFlags = ["--include-ignored"];
    preCheck = beps.before;
    postCheck = beps.after;
    nativeBuildInputs = [pkg-config protobuf];
    buildInputs = [openssl sqlite];
    env.DATASTAR_JS = fetchurl {
      url = "https://cdn.jsdelivr.net/gh/starfederation/datastar@v1.0.0-RC.8/bundles/datastar.js";
      hash = "sha256-x/adLyjKDV9Nyay99c9ZC7QR0CeFx0+GiZxhHYHGrc0=";
    };
  }
