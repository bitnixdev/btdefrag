{
  lib,
  callPackage,
  rustPlatform,
  pkg-config,
  protobuf,
  openssl,
  sqlite,
}:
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
      ../../btdefrag-ui
      ../../btdefrag-web-types
    ];
  };
  cargoLock = {
    lockFile = ../../Cargo.lock;
    outputHashes = {
      "rune-0.0.1" = "sha256-WAzNvmfT4lcsCc64fz0vBz+uW5U+b8tvmvD8dzb6HB8=";
    };
  };
  cargoBuildFlags = ["-p" "btdefrag-server"];
  # Run the workspace and protocol suites explicitly with nix develop -c check-beps.
  doCheck = false;
  nativeBuildInputs = [pkg-config protobuf];
  buildInputs = [openssl sqlite];
  env.BTDEFRAG_UI_DIST = callPackage ./btdefrag-ui.nix {};
}
