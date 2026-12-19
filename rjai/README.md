# RJAI — an unofficial Jai compiler and standard library

[Playground](https://rjai.monicz.dev/) · [Install](#install-a-release) · [Build from source](#build-from-source) · [Modules](modules/) · [Changelog](../CHANGELOG.md#rjai)

RJAI targets **Jai 0.2** on Linux, Windows and macOS (x64 and ARM64).
Each compiler builds native executables and Wasm64. See the
[platform guide](BUILD.md) for cross-compilation and optional libraries.

Some modules may be missing and behavior may differ from the official compiler.
RJAI is not affiliated with or endorsed by Jonathan Blow or Thekla.

## Install a release

Download the archive for your host from [GitHub Releases](https://github.com/Zaczero/pkgs/releases?q=rjai-)
and [verify it](BUILD.md#verify-a-download).
The examples use RJAI 1.0.0. Keep `bin/`, `modules/` and `lib/` together in
the extracted `rjai-1.0.0/` directory.

### Linux

- x64: `rjai-1.0.0-linux-x64.tar.xz`
- ARM64: `rjai-1.0.0-linux-arm64.tar.xz`

LLVM and LLD are included. Install a C toolchain and the
[Linux runtime dependencies](BUILD.md#use-the-linux-download).

### macOS

- Intel: `rjai-1.0.0-macos-x64.tar.xz`
- Apple Silicon: `rjai-1.0.0-macos-arm64.tar.xz`

Install the Xcode Command Line Tools and
[LLVM with LLD](BUILD.md#windows-and-macos).

On Linux or macOS, extract the archive and add `bin` to `PATH` (Linux x64 example):

```sh
tar -xf rjai-1.0.0-linux-x64.tar.xz
export PATH="$PWD/rjai-1.0.0/bin:$PATH"
```

### Windows

- x64: `rjai-1.0.0-windows-x64.zip`
- ARM64: `rjai-1.0.0-windows-arm64.zip`

Install [MSVC, the Windows SDK and LLVM with LLD](BUILD.md#windows-and-macos).
In Developer PowerShell for your architecture (x64 example):

```powershell
Expand-Archive .\rjai-1.0.0-windows-x64.zip .
$env:Path = "$PWD\rjai-1.0.0\bin;$env:Path"
```

### Compile and run

Save this as `hello.jai`:

```jai
#import "Basic";
main :: () {
    print("Hello, world!\n");
}
```

Run `jai run hello.jai` to build the executable and print `Hello, world!`.
See `jai help` for compiler options.

## Build from source

Install the [source build prerequisites](BUILD.md#source-compiler-inputs).
From `rjai/` in the source archive or checkout:

```sh
cargo build --release --locked -p jai_driver --bin jai
```

Run `target/release/jai` (`.\target\release\jai.exe` on Windows) or add
`target/release` to `PATH`. Keep the source tree and build outputs in place:
the compiler uses `modules/` from the source and runtime libraries built by Cargo.
Try the [hello.jai example](#compile-and-run) with this compiler.

## Third-party components

See [licenses/](licenses/) and [vendor/](vendor/). Downloads include third-party
notices and MPL crate sources under `lib/jai/licenses/`.
