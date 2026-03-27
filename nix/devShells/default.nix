{pkgs, ...}: let
  udptConfig = pkgs.writeText "udpt.conf" ''
    mode = "dynamic"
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
      ];
    };
    programs.rust.enable = true;
    programs.supervisord.enable = true;
    programs.supervisord.programs = {
      btdefrag = {
        command = "./target/debug/btdefrag";
      };
      udpt = {
        command = "${pkgs.udpt}/bin/udpt -c ${udptConfig}";
      };
    };
  };
}
