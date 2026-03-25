{pkgs, ...}: {
  config = {
    devShell = {
      contents = with pkgs; [
        protobuf
        openssl
        pkg-config
      ];
    };
    programs.rust.enable = true;
  };
}
