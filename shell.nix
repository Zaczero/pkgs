{
  nativeTrial ? false,
  nativeTrialCatalog ? null,
  nativeTrialCompiler ? "clang",
  nativeTrialRecipes ? null,
}:

let
  pkgs = import (fetchTarball {
    url = "https://github.com/NixOS/nixpkgs/archive/f20cd90e28fe0403873f473b29e42662cd86e8c4.tar.gz";
    sha256 = "1vv6crfchmhjk5j61zgajggc3cgkalak2rvng07g41cvlcf6ldhj";
  }) { };
  python = pkgs.python3;

  makeScript =
    with pkgs;
    name: text:
    writeTextFile {
      inherit name;
      executable = true;
      destination = "/bin/${name}";
      text = ''
        #!${runtimeShell} -e
        shopt -s extglob nullglob globstar
        ${text}
      '';
      checkPhase = ''
        ${stdenv.shellDryRun} "$target"
        ${shellcheck}/bin/shellcheck -e SC1091 "$target"
      '';
      meta.mainProgram = name;
    };

  packages' = with pkgs; [
    cargo-about
    cmake
    h2spec
    k6
    lychee
    oha
    python
    pyright

    (makeScript "nixpkgs-update" ''
      revision=$(curl -fsSL https://channels.nixos.org/nixpkgs-unstable/git-revision)
      [[ "$revision" =~ ^[0-9a-f]{40}$ ]]
      hash=$(nix-prefetch-url --unpack "https://github.com/NixOS/nixpkgs/archive/$revision.tar.gz")
      sed -i \
        -e "s|nixpkgs/archive/[0-9a-f]\{40\}|nixpkgs/archive/$revision|" \
        -e "s|sha256 = \"[^\"]*\"|sha256 = \"$hash\"|" shell.nix
      echo "Nixpkgs updated to $revision"
    '')

    # docs-{serve,build,deploy} act on the package in CWD. Each requires a
    # properdocs.yml and docs tooling in the default dev dependency group.
    # site_url selects the fleet's Cloudflare static publication.
    (makeScript "docs-serve" ''
      export MATURIN_IMPORT_HOOK_ENABLED=0
      unset SOURCE_DATE_EPOCH
      if [ ! -f properdocs.yml ]; then
        echo "no properdocs.yml in $(pwd)" >&2
        exit 1
      fi
      uv sync
      if [ -f tools/check.py ]; then
        uv run --no-sync python tools/check.py --prepare
      fi
      exec uv run --no-sync properdocs serve --no-strict --dev-addr 127.0.0.1:8765 "$@"
    '')

    (makeScript "docs-build" ''
      export MATURIN_IMPORT_HOOK_ENABLED=0
      unset SOURCE_DATE_EPOCH
      if [ ! -f properdocs.yml ]; then
        echo "no properdocs.yml in $(pwd)" >&2
        exit 1
      fi
      uv sync
      if [ -f tools/check.py ]; then
        uv run --no-sync python tools/check.py --prepare
      fi
      uv run --no-sync properdocs build --strict --clean "$@"
      if [ -f tools/docs/check.py ]; then
        uv run --no-sync python tools/docs/check.py
      fi
    '')

    (makeScript "docs-deploy" ''
      export MATURIN_IMPORT_HOOK_ENABLED=0
      unset SOURCE_DATE_EPOCH
      if [ ! -f properdocs.yml ]; then
        echo "no properdocs.yml in $(pwd)" >&2
        exit 1
      fi
      host=$(${gnugrep}/bin/grep -m1 '^site_url:' properdocs.yml \
        | sed -E 's|.*://||; s|/.*||')
      if [ -z "$host" ]; then
        echo "could not derive host from properdocs.yml site_url" >&2
        exit 1
      fi

      dry_run=false
      if [ "''${1:-}" = "--dry-run" ] || [ "''${1:-}" = "-n" ]; then
        dry_run=true
        echo "DRY RUN: build and validation will run; nothing will contact compute."
      fi

      docs-build

      echo "Target: $host on Cloudflare"
      if [ "$dry_run" = true ]; then
        echo "DRY RUN: publication skipped."
      else
        set -o pipefail
        printf -v command 'fleet-static-publish %q' "$host"
        # The hostname is parsed locally and quoted for the remote shell.
        # shellcheck disable=SC2029
        tar --dereference -C site -cf - . | ssh compute "$command"
      fi
      echo "Done."
    '')
  ];

  shell' = ''
    export TZ=UTC
    export SSL_CERT_FILE="''${SSL_CERT_FILE:-${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt}"
    export NIX_ENFORCE_NO_NATIVE=0
    export NIX_ENFORCE_PURITY=0
    export PYTHONPATH=""
    # PyO3 test executables embed this interpreter; nix-ld needs its LIBDIR to
    # resolve that same libpython through the FHS loader.
    export PYO3_PYTHON="${python}/bin/python3"
    python_libdir="$(${python}/bin/python3 -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')"
    export NIX_LD_LIBRARY_PATH="$python_libdir''${NIX_LD_LIBRARY_PATH:+:$NIX_LD_LIBRARY_PATH}"
    ${pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
      # FHS interpreters must load extensions with the shell compiler's libc.
      export NIX_LD="${pkgs.stdenv.cc.bintools.dynamicLinker}"
      export NIX_LD_LIBRARY_PATH="${pkgs.stdenv.cc.libc}/lib:$NIX_LD_LIBRARY_PATH"
    ''}
    export COVERAGE_CORE=sysmon

    # `uv sync` builds through maturin's PEP 517 backend, which defaults to
    # plain `--release` (thin LTO and default codegen-units), measured at 37 s for a one-line
    # change against 2 s for dev. The import hook is separately unset above, so
    # both paths agree on dev. Dev also turns on debug_assertions and
    # overflow-checks, which release omits and which nothing else exercises.
    #
    # Two consequences worth knowing: `uv build` run *in this shell* produces a
    # dev-profile wheel (publishing happens in CI via cibuildwheel, which does
    # not source this shell), and benchmarks must still build release -- see
    # h2corn/bench/README.md.
    export MATURIN_PEP517_ARGS="--profile dev"
  '';
  ordinaryShell = pkgs.mkShell {
    buildInputs = packages';
    shellHook = shell';
  };
  nativeBuild = args: import ./gometry/tools/native-build ({ inherit pkgs ordinaryShell; } // args);
  catalogPointer = "/etc/native-build/gometry";
  compilerCacheFile = "/etc/cargo/compiler-cache.json";
  fleetCatalogPath =
    if builtins.pathExists catalogPointer then
      pkgs.lib.removeSuffix "\n" (builtins.readFile catalogPointer)
    else
      "";
  hasFleetNative =
    pkgs.stdenv.hostPlatform.isLinux
    && pkgs.stdenv.hostPlatform.isx86_64
    && builtins.match "/nix/store/[0-9a-z]{32}-gometry-native-catalogs" fleetCatalogPath != null
    && builtins.pathExists fleetCatalogPath
    && builtins.pathExists compilerCacheFile;
  fleetNative = nativeBuild {
    catalog = builtins.storePath fleetCatalogPath;
    compilerCache = builtins.fromJSON (
      builtins.unsafeDiscardStringContext (builtins.readFile compilerCacheFile)
    );
  };
in
if nativeTrial then
  nativeBuild {
    catalog = nativeTrialCatalog;
    compiler = nativeTrialCompiler;
    candidateRecipes = nativeTrialRecipes;
  }
else if hasFleetNative then
  ordinaryShell.overrideAttrs (previous: {
    shellHook = previous.shellHook + ''
      export FLEET_CARGO_MBX=${fleetNative.projectWorker}
      export GOMETRY_NATIVE_SHELL_PROVIDER="$FLEET_CARGO_MBX"
      export GOMETRY_NATIVE_SHELL_OUT="$out"
    '';
  })
else
  ordinaryShell
