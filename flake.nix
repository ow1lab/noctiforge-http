{
  description = "Configuration-driven NoctiForge HTTP invocation adapter";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    crane.url = "github:ipetkov/crane/v0.23.4";
  };

  outputs =
    { nixpkgs, crane, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      perSystem = forAllSystems (
        system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          inherit (pkgs) lib;
          craneLib = crane.mkLib pkgs;
          commonArgs = {
            pname = "noctiforge-http";
            version = "0.1.0";
            src = craneLib.cleanCargoSource ./.;
            # The protocol crate's build script uses workspace-relative proto paths.
            # Keep the exact schemas from its Cargo-locked checkout when vendoring.
            cargoVendorDir = craneLib.vendorCargoDeps {
              src = craneLib.cleanCargoSource ./.;
              overrideVendorGitCheckout =
                packages: drv:
                if lib.any (p: p.name == "noctiforge-protocol") packages then
                  drv.overrideAttrs (old: {
                    postInstall = (old.postInstall or "") + ''
                      for crate in "$out"/noctiforge-protocol-*; do
                        cp -r proto "$crate/proto"
                        substituteInPlace "$crate/build.rs" \
                          --replace-fail '"../../proto' '"proto'
                      done
                    '';
                  })
                else
                  drv;
            };
            strictDeps = true;
            nativeBuildInputs = [ pkgs.protobuf ];
            PROTOC = "${pkgs.protobuf}/bin/protoc";
            cargoExtraArgs = "--locked";
          };
          cargoArtifacts = craneLib.buildDepsOnly commonArgs;
          package = craneLib.buildPackage (
            commonArgs
            // {
              inherit cargoArtifacts;
              doCheck = false;
              meta = {
                description = "Expose configured NoctiForge artifacts over HTTP";
                license = lib.licenses.asl20;
                platforms = systems;
                mainProgram = "noctiforge-http";
              };
            }
          );
        in
        {
          packages = {
            default = package;
            noctiforge-http = package;
          };
          apps.default = {
            type = "app";
            program = lib.getExe package;
            meta.description = package.meta.description;
          };
          checks = {
            tests = craneLib.cargoTest (commonArgs // { inherit cargoArtifacts; });
            clippy = craneLib.cargoClippy (
              commonArgs
              // {
                inherit cargoArtifacts;
                cargoClippyExtraArgs = "--all-targets -- -D warnings";
              }
            );
            fmt = craneLib.cargoFmt { inherit (commonArgs) src; };
          };
          devShell = craneLib.devShell {
            inputsFrom = [ cargoArtifacts ];
            packages = [
              pkgs.protobuf
              pkgs.python3
              pkgs.jq
              pkgs.shellcheck
              pkgs.nixfmt
            ];
            PROTOC = commonArgs.PROTOC;
          };
          formatter = pkgs.nixfmt;
        }
      );
    in
    {
      packages = forAllSystems (system: perSystem.${system}.packages);
      apps = forAllSystems (system: perSystem.${system}.apps);
      checks = forAllSystems (system: perSystem.${system}.checks);
      devShells = forAllSystems (system: {
        default = perSystem.${system}.devShell;
      });
      formatter = forAllSystems (system: perSystem.${system}.formatter);
    };
}
