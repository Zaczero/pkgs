{ hostSystem }:
let
  nixpkgs = import ../nix/pinned-nixpkgs.nix;
  host = import nixpkgs {
    system = hostSystem;
    config = { };
    overlays = [ ];
  };
  target = import nixpkgs {
    system = "aarch64-linux";
    config = { };
    overlays = [ ];
  };
  gcc = target.stdenv.cc.cc;
  xxhash = host.xxhash;
in
{
  source = toString nixpkgs;
  inherit hostSystem;
  targetSystem = "aarch64-linux";
  versions = {
    glibc = target.glibc.version;
    gcc = gcc.version;
    qemu = host.qemu-user.version;
    xxhash = xxhash.version;
  };
  components = {
    glibc = target.glibc.outPath;
    headers = target.glibc.dev.outPath;
    gcc = gcc.outPath;
    libgcc = gcc.libgcc.outPath;
    qemu = host.qemu-user.outPath;
    xxhash = xxhash.outPath;
  };
}
