{
  inputs.adapter.url = "github:ow1lab/noctiforge-http";

  outputs = { adapter, ... }: {
    packages = builtins.mapAttrs (_system: packages: {
      default = packages.default;
    }) adapter.packages;
  };
}
