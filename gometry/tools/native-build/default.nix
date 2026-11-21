# Package the private Gometry environment against the already-installed
# build-offload client. The worker receives the launcher and its closure via
# the same runtime projection as other Nix tools, not a new installation.
{
  pkgs,
  ordinaryShell,
  catalog ? null,
  compiler ? "clang",
  candidateRecipes ? null,
  installedCargo ? /run/current-system/sw/bin/cargo,
  compilerCache ? null,
}:
let
  inherit (pkgs) lib;
  # Only the private offload client needs the desktop launcher's command line.
  # Fleet workers get their Cargo, mbx and output resolver from compilerCache.
  client =
    let
      parsed = builtins.match ''exec ([^ ]+) cargo ([^ ]+) "\$@"'' (
        builtins.elemAt (lib.splitString "\n" (builtins.readFile installedCargo)) 1
      );
    in
    if parsed == null then
      throw "the private Gometry trial requires the installed build-offload Cargo launcher"
    else
      parsed;
  # Attach Nix dependency context to paths read from the installed package.
  installed =
    path:
    let
      match = builtins.match "(/nix/store/[^/]+)(/.*)?" path;
    in
    if match == null then
      throw "expected an installed build-offload store path"
    else
      builtins.storePath (builtins.elemAt match 0)
      + lib.optionalString (builtins.elemAt match 1 != null) (builtins.elemAt match 1);
  fleet = installed (builtins.elemAt client 0);
  # readFile checks context for references in installed files. Obtain this
  # package's immutable JSON from its real output, then restore its tool roots.
  baseFile = builtins.elemAt client 1;
  base = builtins.fromJSON (builtins.unsafeDiscardStringContext (builtins.readFile baseFile));
  cargo = installed (if compilerCache == null then base.Cargo else compilerCache.Cargo);
  nextest = pkgs.writeShellScriptBin "cargo-nextest" ''
    exec /run/current-system/sw/bin/cargo-nextest "$@"
  '';
  cargoEntry = pkgs.writeShellScriptBin "cargo" ''
    config="''${GOMETRY_NATIVE_CLIENT_CONFIG:-}"
    if [[ -z "$config" ]]; then
      exec ${toString installedCargo} "$@"
    fi
    unset GOMETRY_NATIVE_CLIENT_CONFIG
    unset GOMETRY_NATIVE_REQUEST GOMETRY_NATIVE_RUST_TARGET
    unset GOMETRY_NATIVE_TOOLCHAIN GOMETRY_NATIVE_CONTRACT GOMETRY_NATIVE_INSTALL
    exec ${fleet} cargo "$config" "$@"
  '';
  projectPath = "${cargoEntry}/bin:${builtins.dirOf cargo}:${nextest}/bin:${toolPath}";
  mbx = installed (if compilerCache == null then base.Mbx else compilerCache.Mbx);
  resolver = if compilerCache == null then null else installed compilerCache.ResolveOutputs;
  cc =
    if compiler == "clang" then
      pkgs.clang
    else if compiler == "gcc" then
      pkgs.stdenv.cc
    else
      throw "Gometry native trial compiler must be clang or gcc";
  host = "x86_64-unknown-linux-gnu";
  toolPath = lib.makeBinPath [
    cc
    pkgs.bash
    pkgs.coreutils
    pkgs.cmake
    pkgs.git
    pkgs.gnumake
    pkgs.pkg-config
    (lib.getBin pkgs.sqlite)
    pkgs.python3
    pkgs.uv
  ];
  # Only the declared development recipe is eligible. These are authored
  # settings, not a capture of a shell or of the developer's Cargo config.
  native = {
    CC = "${cc}/bin/cc";
    CXX = "${cc}/bin/c++";
    AR = "${cc}/bin/ar";
    RANLIB = "${cc}/bin/ranlib";
    LC_CTYPE = "C.UTF-8";
    NIX_CFLAGS_COMPILE = "-frandom-seed=gometry";
    NIX_HARDENING_ENABLE = "bindnow format fortify fortify3 libcxxhardeningfast pic relro stackclashprotection stackprotector strictflexarrays1 strictoverflow zerocallusedregs";
    NIX_CC_WRAPPER_TARGET_HOST_x86_64_unknown_linux_gnu = "1";
    NIX_BINTOOLS_WRAPPER_TARGET_HOST_x86_64_unknown_linux_gnu = "1";
  };
  declarations =
    debug:
    lib.concatStringsSep "\n" (
      lib.mapAttrsToList (name: value: "=${name}\t${value}") (
        native
        // {
          HOST = host;
          TARGET = host;
          DEBUG = debug;
          PROFILE = "debug";
        }
      )
    );
  # This installed Cargo wrapper adds its pinned credential backend to the
  # loader path. The project cannot substitute a different libsecret closure.
  cargoSecretLine = lib.findFirst (line: lib.hasPrefix "LD_LIBRARY_PATH='" line) null (
    lib.splitString "\n" (builtins.readFile cargo)
  );
  cargoSecret =
    if cargoSecretLine == null then
      ""
    else
      let
        match = builtins.match "LD_LIBRARY_PATH='([^']+)'[$]LD_LIBRARY_PATH" cargoSecretLine;
      in
      if match == null then
        throw "unrecognized installed Cargo loader wrapper"
      else
        ":" + installed (builtins.head match);
  context =
    debug:
    pkgs.writeText "gometry-native-environment" (
      lib.concatStringsSep "\n" [
        (declarations debug)
        ("@PATH\t${toolPath}")
        ("@LD_LIBRARY_PATH\t${builtins.dirOf (builtins.dirOf cargo)}/lib/rustlib/${host}/lib${cargoSecret}")
        (builtins.readFile ./build-context.env)
      ]
    );
  # Run the same pinned stdenv setup hooks in a clean Nix build. Record only
  # the native controls we recognize, never the user's activated shell.
  shellDefaults = ordinaryShell.overrideAttrs (_: {
    name = "gometry-native-shell-defaults";
    shellHook = "";
    buildPhase = ''
      deriveSeed() { local tail=''${1##*/}; printf '%s' "''${tail:0:10}"; }
      buildSeed=$(deriveSeed "$out")
      for key in CC CXX AR RANLIB AS LD NM OBJCOPY OBJDUMP READELF SIZE STRINGS STRIP \
        NIX_CC NIX_BINTOOLS NIX_CFLAGS_COMPILE NIX_LDFLAGS NIX_HARDENING_ENABLE \
        NIX_CC_WRAPPER_TARGET_HOST_x86_64_unknown_linux_gnu NIX_BINTOOLS_WRAPPER_TARGET_HOST_x86_64_unknown_linux_gnu \
        CMAKE_INCLUDE_PATH CMAKE_LIBRARY_PATH NIXPKGS_CMAKE_PREFIX_PATH; do
        if [[ -v $key ]]; then
          value=''${!key}
          case "$key" in
            NIX_CFLAGS_COMPILE)
              value=" $value "
              value="''${value// -frandom-seed=$buildSeed / -frandom-seed=@GOMETRY_SHELL_SEED@ }"
              value="''${value:1:-1}"
              ;;
            NIX_LDFLAGS)
              value=" $value "
              value="''${value// -rpath $out\/lib / -rpath @GOMETRY_SHELL_OUT@\/lib }"
              value="''${value:1:-1}"
              ;;
          esac
          printf '%s\t%s\n' "$key" "$value"
        fi
      done > "$out"
      printf '%s\n' $'NIX_ENFORCE_NO_NATIVE\t0' $'SOURCE_DATE_EPOCH\t315532800' >> "$out"
      printf 'NIX_LD\t%s\n' ${pkgs.stdenv.cc.bintools.dynamicLinker} >> "$out"
      printf 'NIX_LD_LIBRARY_PATH\t%s\n' ${pkgs.stdenv.cc.libc}/lib:${pkgs.python3}/lib >> "$out"
    '';
  });
  # Approve only the deployed adapter qualified against the actual CMake
  # forwarding recipe. Another build reporting the same version is not proof.
  supportedCandidates = [
    "tiff"
    "proj"
  ];
  selectedRecipes =
    if candidateRecipes != null then
      candidateRecipes
    else if catalog != null then
      supportedCandidates
    else
      [ ];
  qualifiedMbx = "4eb41c1d2bebccacff60cfc5fb9fe7902ad484b20a2008f74f5087a2150cb9ff";
  contract = pkgs.runCommand "gometry-native-contract-v1" { nativeBuildInputs = [ pkgs.b3sum ]; } ''
    mkdir -p "$out"
    cp ${context "false"} "$out/native.env"
    cp ${context "true"} "$out/spherical.env"
    printf %s ${lib.escapeShellArg "${pkgs.stdenv.cc}"} > "$out/ordinary-compiler"
    cp ${./native-controls} "$out/native-controls"
    cp ${shellDefaults} "$out/shell-defaults"
    cat > "$out/fleet-defaults" <<'EOF'
    ${"CMAKE_PREFIX_PATH\t/run/current-system/sw"}
    ${"NIX_LD_LIBRARY_PATH\t/run/current-system/sw/share/nix-ld/lib"}
    ${"CPATH\t/run/current-system/sw/include"}
    ${"LIBRARY_PATH\t/run/current-system/sw/lib"}
    ${"PKG_CONFIG_PATH\t/run/current-system/sw/lib/pkgconfig:/run/current-system/sw/share/pkgconfig"}
    EOF
    ${lib.optionalString (selectedRecipes != [ ]) ''
      printf '%s\n' ${lib.escapeShellArgs selectedRecipes} > "$out/portable-recipes"
    ''}
    printf '%s\n' ${lib.getExe pkgs.cmake} > "$out/cmake.path"
    executable=$(realpath ${mbx})
    if printf '%s  %s\n' ${qualifiedMbx} "$executable" | sha256sum --status --check; then
      # mbx names .mbx-shims/native by the canonical executable's path bytes,
      # not by the executable contents used above to qualify the adapter.
      digest=$(printf '%s' "$executable" | b3sum --no-names)
      printf '%s\n' mbx-cmake-explicit-1.30.0-v1 "$executable" "$digest" > "$out/mbx-cmake"
    fi
  '';
  worker = pkgs.writeTextFile {
    name = "gometry-native-mbx-v1";
    executable = true;
    text = ''
      #!${lib.getExe pkgs.python3}
      ${builtins.readFile ./worker.py}
      main(
          bwrap=${builtins.toJSON (lib.getExe pkgs.bubblewrap)},
          resolver=${if resolver == null then "None" else builtins.toJSON resolver},
          cargo=${builtins.toJSON cargo},
          mbx=${builtins.toJSON mbx},
          compiler=${builtins.toJSON "${cc}"},
          contract=${builtins.toJSON "${contract}"},
          install=${
            if catalog == null then "None" else builtins.toJSON (builtins.storePath (toString catalog))
          },
      )
    '';
  };
  config = pkgs.writeText "gometry-native-client-v1.json" (
    builtins.toJSON (
      base
      // lib.genAttrs [ "Cargo" "Flock" "Git" "Opener" "Worker" ] (name: installed base.${name})
      // {
        Mbx = worker;
      }
    )
  );

  # This entry carries the privately provisioned client directly, so a normal
  # project shell needs only to add the application's bin directory to PATH.
  provisionedCargo = pkgs.writeShellScriptBin "cargo" ''
    export GOMETRY_NATIVE_CLIENT_CONFIG=${config}
    exec ${cargoEntry}/bin/cargo "$@"
  '';

in
assert lib.assertMsg pkgs.stdenv.hostPlatform.isx86_64
  "the private Gometry trial uses x86-64 Linux";
assert lib.assertMsg pkgs.stdenv.hostPlatform.isLinux "the private Gometry trial uses x86-64 Linux";
assert lib.assertMsg (
  builtins.isList selectedRecipes
  && builtins.all (recipe: builtins.elem recipe supportedCandidates) selectedRecipes
  && lib.unique selectedRecipes == selectedRecipes
) "Gometry native trial candidate recipes must be distinct supported components";
pkgs.symlinkJoin {
  name = "gometry-native-shell";
  paths = [
    provisionedCargo
    (pkgs.writeShellScriptBin "gometry-native-shell" ''
      set -euo pipefail
      qualification=false
      if [[ "''${1:-}" == --qualification ]]; then
        qualification=true
        shift
      fi
      if (( $# == 0 )); then
        set -- ${lib.getExe pkgs.bash} --noprofile --norc -i
      fi
      if [[ "$qualification" == false ]]; then
        # Keep the existing project shell and caller settings. Only cargo
        # discovery changes; a stock request sees those same settings.
        export PATH=${cargoEntry}/bin:$PATH GOMETRY_NATIVE_CLIENT_CONFIG=${config}
        exec "$@"
      fi
      exec ${lib.getExe' pkgs.coreutils "env"} -i \
        HOME="$HOME" USER="''${USER:-}" XDG_RUNTIME_DIR="''${XDG_RUNTIME_DIR:-}" TERM="''${TERM:-dumb}" \
        PATH=${projectPath} GOMETRY_NATIVE_CLIENT_CONFIG=${config} \
        CMAKE=${lib.getExe pkgs.cmake} PYO3_PYTHON=${lib.getExe pkgs.python3} MATURIN_PEP517_ARGS='--profile dev' \
        SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt \
        ${
          lib.concatStringsSep " \\\n    " (
            lib.mapAttrsToList (name: value: lib.escapeShellArg "${name}=${value}") native
          )
        } \
        "$@"
    '')
  ];
  passthru.projectWorker = worker;
  meta.mainProgram = "gometry-native-shell";
}
