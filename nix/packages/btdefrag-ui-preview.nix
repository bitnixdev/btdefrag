{
  callPackage,
  miniserve,
  writeShellApplication,
}: let
  assets = callPackage ./btdefrag-ui.nix {designPreview = true;};
in
  writeShellApplication {
    name = "btdefrag-ui-preview";
    runtimeInputs = [miniserve];
    text = ''
      port="''${PORT:-8080}"
      echo "btdefrag sample library at http://127.0.0.1:$port/?preview=browse"
      exec miniserve --interfaces 127.0.0.1 --port "$port" --index index.html ${assets}
    '';
  }
