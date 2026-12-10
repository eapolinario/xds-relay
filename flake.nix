{
  description = "Go development environment for xds-relay";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/9166c1c574e359658c018c4a8a852ded7e553a18";
  inputs.nixpkgs-darwin-x86.url = "github:NixOS/nixpkgs/04967369f959c95053d8a64d7b979bbdcc65e677";

  outputs = { nixpkgs, nixpkgs-darwin-x86, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
    in
    {
      devShells = nixpkgs.lib.genAttrs systems (system:
        let
          source = if system == "x86_64-darwin" then nixpkgs-darwin-x86 else nixpkgs;
          pkgs = import source { inherit system; };
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              go_1_27
              gnumake
              golangci-lint
              gopls
              gotools
              protobuf
              bash
              coreutils
              shellcheck
              shfmt
            ];
            GOTOOLCHAIN = "local";
            GOROOT = "${pkgs.go_1_27}/share/go";
          };
        });
    };
}
