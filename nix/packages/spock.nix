{
  lib,
  stdenvNoCC,
  fetchurl,
}: let
  releases = {
    aarch64-darwin = {
      target = "aarch64-apple-darwin";
      sha256 = "cb3fd0a39edd98c1d041ace0ef5afedc836e6079f7145d88aea2ce55d37ec4c0";
    };
    x86_64-darwin = {
      target = "x86_64-apple-darwin";
      sha256 = "ba2502f7e40ccceae4c48b4b1503f4e3addae9ec8d038f0e507ed60f7f79dab5";
    };
    aarch64-linux = {
      target = "aarch64-unknown-linux-musl";
      sha256 = "a376ca271aed22c96e4f0fa9ac8600385dcd2c19b7c4e568f46ba27d8978a972";
    };
    x86_64-linux = {
      target = "x86_64-unknown-linux-musl";
      sha256 = "f7ae5ca79a7386361ebc39b60920ed438e6a8679867cfeaae2e8efba856f08ee";
    };
  };
  release = releases.${stdenvNoCC.hostPlatform.system};
in
  stdenvNoCC.mkDerivation (finalAttrs: {
    pname = "spock";
    version = "0.18.0";
    src = fetchurl {
      url = "https://github.com/leostera/spock/releases/download/v${finalAttrs.version}/spock-${release.target}.tar.gz";
      inherit (release) sha256;
    };
    sourceRoot = ".";
    dontStrip = true;
    installPhase = ''
      runHook preInstall
      install -Dm755 spock "$out/bin/spock"
      runHook postInstall
    '';
    meta = {
      description = "Model checker and trace validator for protocol specifications";
      homepage = "https://github.com/leostera/spock";
      license = lib.licenses.mit;
      platforms = builtins.attrNames releases;
      mainProgram = "spock";
    };
  })
