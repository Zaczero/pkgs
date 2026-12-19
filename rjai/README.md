# RJAI — an unofficial Jai compiler and standard library

[Playground](https://rjai.monicz.dev/) · [Install](#install-a-release) · [Build from source](#build-from-source) · [Modules](modules/) · [Changelog](../CHANGELOG.md#rjai)

RJAI targets **Jai 0.2** on Linux, Windows and macOS (x64 and ARM64).
Each compiler builds native executables and Wasm64. See the
[platform guide](BUILD.md) for cross-compilation and optional libraries.

Some modules may be missing and behavior may differ from the official compiler.
RJAI is not affiliated with or endorsed by Jonathan Blow or Thekla.

## Install a release

Download the archive for your platform from [GitHub Releases](https://github.com/Zaczero/pkgs/releases?q=rjai-).
Keep the extracted directory together. After adding `bin` to `PATH`, run `jai --version`
to check the installation and `jai help` for compiler options.

### Linux x64

Linux downloads include LLVM and LLD. Install a C toolchain for native builds.
On Ubuntu or Debian:

```sh
apt install build-essential zlib1g libstdc++6 xz-utils
tar -xf rjai-1.0.0.tar.xz
export PATH="$PWD/rjai-1.0.0/bin:$PATH"
```

See [Linux requirements and other distributions](BUILD.md#use-the-linux-download).

### Windows x64

Install [MSVC, the Windows SDK and LLVM with LLD](BUILD.md#windows-and-macos).
In Developer PowerShell:

```powershell
Expand-Archive .\rjai-1.0.0-windows-x64.zip .
$env:Path = "$PWD\rjai-1.0.0\bin;$env:Path"
```

### macOS on Apple Silicon

Install the [Xcode Command Line Tools](https://developer.apple.com/documentation/xcode/installing-the-command-line-tools/).
With [Homebrew](https://formulae.brew.sh/formula/lld):

```sh
brew install lld
tar -xf rjai-1.0.0-macos-arm64.tar.xz
export PATH="$PWD/rjai-1.0.0/bin:$PATH"
```

## Build from source

Install [nightly Rust](https://rustup.rs/), a C toolchain and shared LLVM 20+
with matching LLD. See [platform packages](BUILD.md#source-compiler-inputs)
for your system. From `rjai/` in the source archive or checkout:

```sh
cargo build --release --locked -p jai_driver --bin jai
```

Run `target/release/jai` (`.\target\release\jai.exe` on Windows) or add
`target/release` to `PATH`. Keep the source tree and build outputs in place:
the compiler uses `modules/` from the source and runtime libraries built by Cargo.

## Third-party components

See [licenses/](licenses/) and [vendor/](vendor/). Downloads include third-party
notices and MPL crate sources under `lib/jai/licenses/`.
