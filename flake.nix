{
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixpkgs-unstable";
    flake-utils = {
      url = "github:numtide/flake-utils";
    };
  };

  outputs = {
    nixpkgs,
    flake-utils,
    ...
  }:
    flake-utils.lib.eachDefaultSystem (system: let
      pkgs = nixpkgs.legacyPackages.${system};
      dotnet-sdk = pkgs.dotnetCorePackages.sdk_11_0;
    in {
      devShells.default = pkgs.mkShell {
        buildInputs = [pkgs.alejandra pkgs.nodejs dotnet-sdk pkgs.python3 pkgs.xmlstarlet];
      };
    });
}
