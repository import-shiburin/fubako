{
  description = "fubako - an IMAP, LMTP and ManageSieve mail store on object storage";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f system nixpkgs.legacyPackages.${system});

      version = "0.1.0-${self.shortRev or self.dirtyShortRev or "dirty"}";

      # What the integration tests start: a throwaway PostgreSQL on a unix
      # socket, an S3 server on a posix directory, and Dovecot as the reference
      # the differential FETCH test compares against.
      testServers = pkgs: [
        pkgs.postgresql_18
        pkgs.versitygw
        pkgs.dovecot
      ];
    in
    {
      packages = forAllSystems (
        system: pkgs: rec {
          default = fubako;
          fubako = pkgs.callPackage ./nix/fubako.nix { inherit version; };
        }
      );

      checks = forAllSystems (
        system: pkgs: {
          unit = pkgs.callPackage ./nix/fubako.nix {
            runTests = true;
            testInputs = testServers pkgs;
          };
        }
      );

      devShells = forAllSystems (
        system: pkgs: {
          default = pkgs.mkShell {
            packages = [
              pkgs.go
              pkgs.gopls
              pkgs.go-tools # staticcheck
              pkgs.gotestsum
              pkgs.jq
            ]
            ++ testServers pkgs;

            shellHook = ''
              export CGO_ENABLED=0
            '';
          };
        }
      );

      formatter = forAllSystems (system: pkgs: pkgs.nixfmt-rfc-style);
    };
}
