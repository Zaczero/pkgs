# NixOS system channel selected on 2026-10-06 for libraries loaded by
# offloaded artifacts. Update this pin with the supported runtime-channel change.
builtins.fetchTarball {
  url = "https://releases.nixos.org/nixos/26.05/nixos-26.05.11150.825e2028c29b/nixexprs.tar.xz";
  sha256 = "sha256-4XF6NXFWmQPM0xHuxTw+iQEA6mUtmDQNJoVd4u9GkLw=";
}
