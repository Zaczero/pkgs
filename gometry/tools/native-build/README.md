# Native development builds

On supported fleet hosts, enter the ordinary project shell and run Cargo as
usual. Fleet configuration provides the compiler-cache descriptor and immutable
catalog collection. The shell selects the project worker without replacing Cargo
or requiring per-user setup. The native build scripts select matching installs by
recipe identity, not by branch name. Unsupported settings or missing installs
continue to build from source.

## Qualify native installs

Build a disposable qualification application from the repository root on an x86-64
Linux build-offload host. The optional catalog is the realized path printed by the
[catalog assembler](../native_catalog.md).

```sh
app=$(nix-build shell.nix --arg nativeTrial true \
  --argstr nativeTrialCatalog "$catalog" --out-link ./native-qualification)
"$app/bin/gometry-native-shell" --qualification cargo build -p gometry --lib
```

The out-link retains the application's immutable closure during qualification.
The normal project shell does not read per-user catalog paths. Omit the catalog
argument to qualify managed source without a catalog.

The ordinary shell preserves the user Cargo home, project Cargo configuration and
environment overrides. The worker recognizes unchanged Nix setup defaults and
exact fleet search defaults without replacing the interactive environment. On an admitted
build, only the bundled dependencies use the pinned native tools, headers, and linker defaults,
whether they select an installation or compile from source. Additional compiler, flag,
generator, header, library or loader settings use stock Cargo. A shell that has inherited native
settings from another development shell is not necessarily equivalent to this project’s shell.

The packaging step selects the optional catalog once for the private environment, not for each
Cargo invocation. The installed Cargo entry still works when this private integration is absent,
and the private entry can build without an available catalog. Unrelated projects keep stock Cargo
behavior; they need no pins or changes.

For a controlled worker qualification, pass `--qualification` as the first argument. This mode
intentionally starts the declared native tools in a clean environment, not the ordinary project
shell. Its default compiler is Clang; select GCC with `--argstr nativeTrialCompiler gcc` when
building the application. To use a verified catalog, pass `--argstr nativeTrialCatalog "$catalog"`
at that same step, where `catalog` is the canonical store path printed by the catalog assembler.
With no catalog, managed dependencies build from source. An artifact qualified for a different
recipe does not become eligible merely by appearing in a catalog. Exit to return to the original
shell environment.

The private client changes only the selected mbx program in the installed client configuration.
It uses the existing build-offload socket, output directories, dependency cache, compiler cache,
and build-script cache. Each independent checkout can use the same realized application and
catalog; it does not need shared writable Cargo output directories, client registrations,
extra worker configuration, or a separate service. The existing runtime projection brings the
application's immutable Nix closure into each request. Rebuild the application if the installed
Cargo/mbx package or the project's tool declaration changes, not after editing source or Cargo
configuration. Those files are resolved from the current request snapshot. The immutable
shell-default declaration enters request freshness, but not the identity of an unchanged
sealed native archive.

## Private candidate production

Provisioning with a catalog automatically enables the supported recipes. Each owner still
checks the resolved native inputs before reuse. With no catalog, portable CMake receipts are
off unless a maintainer explicitly selects recipes for a frozen producer run. For private
bootstrap or qualification, `--arg nativeTrialRecipes '[ "tiff" ]'` restricts the recipe
list; an explicit empty list disables it even with a catalog. A matching hit does not issue
a producer receipt. An eligible source build may record a local receipt, but nothing is staged
or published unless a maintainer explicitly captures and assembles a successful producer action.
Record the realized declaration, compiler, source revision, upstream paths and receipt digests.

## Selection boundary

The worker provider recognizes the installed client's normalized build/check, compile-only test,
and library rustc requests for the Gometry workspace. The compiling Cargo child of a managed
plugin is selected separately from any local discovery commands. The provider asks real Cargo
for merged configuration, including includes and command-line overrides; effective relative
configuration outside the exact native declaration declines the managed recipe rather than being
reinterpreted. Worker preflight never exports a raw Cargo configuration or hashes caller values.
Stock requests do not get a synthetic freshness key. Native owners declare known stock wrapper
and loader inputs to Cargo and mbx; settings outside those and the owners’ normal dependencies
retain stock Cargo freshness semantics. Directly spawning a bare Cargo from another build script is
not a supported managed flow; use the regular project Cargo entry for a separate request.

The worker's per-action filesystem contains a stable watched selection file and a separate scope
record with the resolved target directory, intermediate build directory, and optional original
CMake executable. The stable file has the same content and timestamp in independent eligible
requests and is absent from stock requests. Cargo watches its presence and mbx keys its bytes;
the private roots do not enter a reusable native archive identity. Native build-script owners
still check the actual post-Cargo environment before using the recipe. The project recipe
excludes only Cargo's implicit Rust-output loader prefix from the verified native subprocess;
Rust's own loader path is unchanged. An effective explicit loader or tool override uses stock
native compilation instead. The `GOMETRY_NATIVE_*` protocol settings are private, not Cargo
`[env]` inputs; a copied managed request value without its worker selection conservatively
rebuilds that owner and is not replayable. Ordinary stock builds without the private stamp do not
pay that cost.
