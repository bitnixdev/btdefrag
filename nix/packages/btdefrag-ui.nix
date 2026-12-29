{
  lib,
  rustPlatform,
  wasm-bindgen-cli,
  lld,
  designPreview ? false,
}:
rustPlatform.buildRustPackage {
  pname = "btdefrag-ui";
  version = (builtins.fromTOML (builtins.readFile ../../btdefrag-ui/Cargo.toml)).package.version;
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
  nativeBuildInputs = [wasm-bindgen-cli lld];
  doCheck = false;

  buildPhase = ''
    runHook preBuild
    cargo build --release --locked --offline --target wasm32-unknown-unknown -p btdefrag-ui ${lib.optionalString designPreview "--features design-preview"}
    runHook postBuild
  '';

  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    wasm-bindgen \
      --target web \
      --out-name app \
      --out-dir "$out" \
      target/wasm32-unknown-unknown/release/btdefrag_ui.wasm
    cp btdefrag-ui/index.html "$out/index.html"
    font_dir=""
    for candidate in "$cargoDeps"/rune-text-fonts-*/assets/web ../cargo-vendor-dir/rune-text-fonts-*/assets/web; do
      if [ -d "$candidate" ]; then
        font_dir="$candidate"
        break
      fi
    done
    if [ -n "$font_dir" ]; then
      cp "$font_dir/Inter-Regular.ttf" "$font_dir/Inter-Medium.ttf" "$font_dir/Inter-SemiBold.ttf" "$out/"
    else
      echo "ERROR: could not find rune-text-fonts Inter-*.ttf in cargoDeps='$cargoDeps'" >&2
      exit 1
    fi
    runHook postInstall
  '';
}
