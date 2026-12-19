{
  offloaded ? false,
  curlProvider ? false,
}:
let
  tools = import (import ./nix/pinned-nixpkgs.nix) { };
  runtime = if offloaded then import (import ./nix/pinned-native-runtime.nix) { } else tools;
  toolLLVM = tools.llvmPackages_latest;
  runtimeLLVM = runtime.llvmPackages_latest;
in
tools.mkShell {
  packages = [
    toolLLVM.llvm
    toolLLVM.llvm.dev
    toolLLVM.lldb
    toolLLVM.clang
    toolLLVM.lld
    toolLLVM.bintools
    tools.glibcLocales
    runtimeLLVM.llvm.lib
    runtimeLLVM.libclang.dev
    runtimeLLVM.libclang.lib
    tools.binutils
    tools.cmake
    tools.m4
    tools.python3
    tools.pkg-config
    tools.patchelf
    tools.wasmtime
    tools.coreutils
    tools.bashInteractive
    tools.xvfb
    tools.xvfb-run
    tools.xauth
    tools.xclip
    runtime.libx11
    runtime.libx11.dev
    runtime.SDL2
    runtime.SDL2.dev
    runtime.libxtst
    runtime.libxdamage.dev
    runtime.libxi
    runtime.xorgproto
    runtime.libglvnd
    runtime.libglvnd.dev
    runtime.mesa
    runtime.curl
    runtime.curl.dev
  ]
  ++ tools.lib.optionals curlProvider [
    tools.apt
    tools.dpkg
    tools.gnupg
    tools.b3sum
    tools.wayland-scanner
    tools.autoconf
    tools.automake
    tools.libtool
    tools.gnumake
    tools.patch
    tools.gnutar
    tools.xz
    tools.gzip
    tools.perl
  ];

  JAI_LIBLLVM = "${runtimeLLVM.llvm.lib}/lib/libLLVM.so";
  LIBCLANG_PATH = "${runtimeLLVM.libclang.lib}/lib/libclang.so";
  LOCALE_ARCHIVE = "${tools.glibcLocales}/lib/locale/locale-archive";
  PKG_CONFIG_PATH =
    tools.lib.makeSearchPath "lib/pkgconfig" [
      runtime.libx11.dev
      runtime.libxtst
      runtime.libxdamage.dev
      runtime.libxi.dev
      runtime.libglvnd.dev
      runtime.SDL2.dev
      runtime.curl.dev
    ]
    + ":"
    + tools.lib.makeSearchPath "share/pkgconfig" [ runtime.xorgproto ];
  JAI_TEST_GLX_PROVIDER_PATH = "${runtime.mesa}/lib";
  NIX_NO_SELF_RPATH = true;

  shellHook = ''
    # Keep host headers for native fixtures, but don't inject host hardening
    # flags (notably -fPIC) into explicitly targeted objects or SDK builds.
    export JAI_TEST_CROSS_CLANG="''${JAI_TEST_CROSS_CLANG:-${toolLLVM.clang-unwrapped}/bin/clang}"
    export JAI_AARCH64_CLANG="''${JAI_AARCH64_CLANG:-${toolLLVM.clang-unwrapped}/bin/clang}"
    # Keep the cached static binary ahead of mkShell's dynamic build-host splice.
    export PATH="${tools.pkgsStatic.qemu-user}/bin:$PATH"
    ${tools.lib.optionalString offloaded ''
      # Jai asks CC for the native CRT and libm. The tools channel can require
      # newer glibc symbols than the runtime that loads the resulting program.
      export CC="${runtime.stdenv.cc}/bin/cc"
      export CXX="${runtime.stdenv.cc}/bin/c++"
    ''}
    # A development shell has no build output, so its environment must not name the unbuilt $out path.
    unset out
  '';
}
