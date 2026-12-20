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

  outputs = inputs @ {chips, ...}:
    chips.lib.mkFlake {
      inherit inputs;
      sources.devShells = ./nix/devShells;
      sources.packages = ./nix/packages;
      modules.nixos = [(import ./nix/btdefrag.nix inputs.self)];
    };
}
