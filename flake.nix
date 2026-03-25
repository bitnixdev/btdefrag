{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    nixpkgs-staging.url = "github:jasonrm/nixpkgs-staging";

    chips = {
      url = "github:jasonrm/nix-chips";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.nixpkgs-staging.follows = "nixpkgs-staging";
    };
  };

  outputs = {
    self,
    nixpkgs,
    chips,
    # rust-overlay,
    ...
  }:
    chips.lib.use {
      devShellsDir = ./nix/devShells;
      overlays = [
        # rust-overlay.overlays.default
      ];
    };
}
