{pkgs, ...}: {
  config = {
    devShell = {
      contents = with pkgs; [
        protobuf
        openssl
        pkg-config
        postgresql
      ];
    };
    programs.rust.enable = true;
  };
}
