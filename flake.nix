{
  description = "Go development environment for xds-relay";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/9166c1c574e359658c018c4a8a852ded7e553a18";

  outputs = { nixpkgs, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
    in
    {
      devShells = nixpkgs.lib.genAttrs systems (system:
        let
          pkgs = import nixpkgs { inherit system; };
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              go
              gnumake
              golangci-lint
              gotools
              protobuf
              bash
              coreutils
              shellcheck
              shfmt
            ];
            GOTOOLCHAIN = "local";
            GOROOT = "${pkgs.go}/share/go";
          };
        });
    };
}
