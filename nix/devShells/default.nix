{pkgs, ...}: {
  config = {
    devShell = {
      contents = with pkgs; [
        protobuf
      ];
    };
    programs.rust.enable = true;
  };
}
