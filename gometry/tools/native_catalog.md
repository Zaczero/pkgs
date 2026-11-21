# Assemble a private native catalog

Ordinary Cargo builds do not run the assembler. It is a maintainer tool for
staging the outputs of **already successful canonical Cargo builds** under one
native compiler configuration. It neither runs Cargo nor publishes to a cache.
Source distribution notices remain owned by the release packaging.

Use it from a Linux Nix environment with `<nixpkgs>` and the local builder tools
available. Start with one trusted producer record for a GCC or Clang matrix.
Use the actual `OUT_DIR` of each owner (for example, from its successful Cargo
`build-script-executed` JSON message) and retain the corresponding source and
build outputs until capture and assembly finish. A catalog hit or stock source build returns a
nonproducer marker; it cannot authorize restaging an older desktop receipt.
The assembler never searches a Cargo build tree for outputs.

A producer starts by capturing the actual managed caller, with Cargo JSON enabled, into a new file:

```sh
python3 gometry/tools/native_catalog.py capture "$action" -- \
  "$app/bin/gometry-native-shell" --qualification \
  cargo build --locked --offline -p gometry --lib --message-format=json
```

Use the same capture for every new component in that action, as the plan's absolute
`cargo_action` path. A terminal Cargo success alone is insufficient: capture publishes its
file only after the managed caller (including artifact return) exits successfully. The
assembler cross-checks exact owner, `OUT_DIR`, link roots, owner-reported receipt digest
and actual returned bytes. The capture is trusted maintainer evidence, not authentication
of arbitrary JSON and not proof a build script executed instead of being legitimately
replayed. Reuse a trusted previous successful action only with its matching returned artifacts.

## Bootstrap SQLite and TIFF

Start with SQLite and TIFF. Paths shown here are placeholders for the actual
producer records.

```json
{
  "compiler": "clang",
  "configuration": "the immutable native policy used by the producer runs",
  "cargo_action": "/absolute/path/to/returned-cargo.jsonl",
  "components": {
    "sqlite": {"out": "/build/sqlite/out", "source": "/checkout/vendor/libsqlite3-sys"},
    "tiff": {"out": "/build/tiff/out", "source": "/checkout/vendor/libtiff/source"}
  }
}
```

```sh
python3 gometry/tools/native_catalog.py bootstrap.json ./native-bootstrap
```

The command prints the immutable aggregate path. Keep `./native-bootstrap/catalog`
while using the result: it is the local Nix out-link that retains the aggregate and
its component closure. Do not move the out-link. Use the printed path as the
catalog input of the private native build configuration for the PROJ producer.
SQLite and TIFF can then hit; missing PROJ follows its normal source path. The
catalog does not package zlib: Cargo keeps supplying its actual resolved zlib
as a dependency.

The `configuration` identifies the exact selected native policy, not a toolchain
selector or a proof of which compiler ran. Use the same immutable policy identity
in both stages and record separately how the producer runs were qualified.

## Add PROJ without changing its dependency paths

In the second plan, set `bootstrap` to the first immutable catalog path or its
`catalog` out-link. Select only newly produced roles under `components`:

```json
{
  "compiler": "clang",
  "configuration": "the immutable native policy used by the producer runs",
  "cargo_action": "/absolute/path/to/returned-cargo.jsonl",
  "bootstrap": "/absolute/path/to/native-bootstrap/catalog",
  "components": {
    "proj": {"out": "/build/proj/out", "source": "/build/extracted-proj-source"}
  }
}
```

`source` names the SQLite crate root, the pinned TIFF source tree, or the
extracted PROJ source directory containing `COPYING`, respectively. The CMake
owners' install prefix is `OUT_DIR/gometry-native-source` unless a retained
producer record explicitly names a different absolute `install` path. TIFF and
PROJ archives are selected through the actual install manifest. The tool accepts
only the owner receipt's exact required file set. It copies regular files into
isolated staging and checks
receipt digests against the bytes copied before importing anything into Nix.

The PROJ producer must have configured against the exact immutable SQLite and
TIFF paths in the bootstrap. The assembler checks those paths in its CMake
cache, and carries the existing component roots forward without restaging. A
new aggregate therefore does not change the absolute dependency paths, but
replacing an upstream component requires a fresh matching PROJ producer.

By default, the output is a private **candidate**: a supplied receipt must agree
with the file bytes, but that alone does not establish its provenance. Add
`receipt_sha256` to an owner entry when you have its independently recorded
receipt digest. To attach digests from a trusted earlier producer record after
bootstrapping, use a `bootstrap_receipts` object mapping selected roles to their
expected receipt digests. These are compared to the receipts recorded in the
immutable bootstrap; its component roots do not change.

Use `--complete` to require all three owners and trusted receipt digests for
all of them. This verifies the selection and packaging, not compiler, ABI or
runtime qualification. Do not derive the expected digests from the mutable files
you are about to stage and treat that as independent provenance. Changing the
matrix or any native dependency still requires the corresponding owner and
runtime qualification; a candidate does not enroll a recipe.

```sh
catalog=$(python3 gometry/tools/native_catalog.py complete.json ./native-complete --complete)
nix-store -q --references "$catalog"
nix-store -q --requisites "$catalog"
```

A successful aggregate retains each listed component through its own out-link;
there is no need to keep the bootstrap out-link once the complete output is
rooted. Use a new output directory for each result. A failed run does not replace
an existing path or register a usable catalog. An interruption can leave a
private unfinished output directory or unrooted Nix inputs; use a new directory
for another attempt.

The focused producer gate uses fixture receipts and real Nix store closure
checks without building native libraries:

```sh
pytest gometry/tools/tests/test_native_catalog.py
```
