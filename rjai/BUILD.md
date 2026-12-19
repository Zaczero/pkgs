# RJAI platform guide

[Install a release](README.md#install-a-release) · [Build from source](#source-compiler-inputs) · [Cross-compile](#cross-compiling-from-source)

## Verify a download

For Linux x64, with `COMMIT` set to the full commit ID from a trusted copy of
the `rjai-1.0.0` tag:

```sh
gh attestation verify rjai-1.0.0-linux-x64.tar.xz --repo Zaczero/pkgs \
  --signer-workflow Zaczero/pkgs/.github/workflows/rjai-candidates.yaml \
  --source-ref refs/tags/rjai-1.0.0 --source-digest "$COMMIT"
```

For other hosts, substitute the [archive filename](README.md#install-a-release).

## Use the Linux download

Both archives include LLVM and LLD. They require glibc 2.35+, zlib and
libstdc++ with `GLIBCXX_3.4.30`. The x64 compiler requires x86-64-v2.
For native builds, install a C toolchain:

| Distribution | Install |
| --- | --- |
| Ubuntu, Debian | `apt install build-essential zlib1g libstdc++6 xz-utils` |
| Fedora | `dnf install gcc` |
| Arch | `pacman -S gcc` |
| Void | `xbps-install gcc xz` |

For Linux x64 to ARM64 cross-compilation, the **Linux x64 download** already
includes the Jai ARM64 runtime archives, but not an ARM64 glibc sysroot.
Install your distribution’s cross toolchain and glibc development files
(`gcc-aarch64-linux-gnu` and `libc6-dev-arm64-cross` on Ubuntu). The compiler
looks for `aarch64-linux-gnu-gcc` on `PATH`; set `JAI_AARCH64_CROSS_PREFIX`
to another tool prefix, including the trailing dash, to override it. Use
`jai build main.jai --target linux-arm64`. To run hosted output, see
[Run Linux ARM64 output](#run-linux-arm64-output).

## Windows and macOS

Downloads and source builds use shared **LLVM 20+ and matching LLD**.

- **Windows:** install [MSVC Build Tools](https://learn.microsoft.com/en-us/cpp/build/building-on-the-command-line?view=msvc-170)
  with Desktop development with C++, the Windows SDK and the Visual C++ runtime.
  On ARM64 include the ARM64/ARM64EC build tools. Use Developer PowerShell for
  your native architecture so `INCLUDE` and `LIB` select the right headers and
  libraries. Install [LLVM](https://github.com/llvm/llvm-project/releases) with
  `LLVM-C.dll` and `lld-link`. RJAI also searches `Program Files\LLVM`.
- **macOS:** install [Xcode Command Line Tools](https://developer.apple.com/documentation/xcode/installing-the-command-line-tools/)
  and upstream LLVM with `libLLVM.dylib` and `ld64.lld`. On Apple Silicon,
  [Homebrew](https://formulae.brew.sh/formula/lld) supplies both: `brew install lld`.
  On Intel, use
  `pixi exec -s llvmdev -s lld -- zsh`.

Set `JAI_LIBLLVM` to select a specific shared library.
Creating static libraries requires
`llvm-ar` (Homebrew: `export PATH="$(brew --prefix llvm)/bin:$PATH"`).
Only metaprograms that invoke tools directly in the download’s
`bin` directory need extra setup. From the extracted directory, run
`.\setup.cmd` on Windows or `sh setup.sh` on macOS with LLD, `llvm-ar` and
(on macOS) `llvm-config` on `PATH`. Keep LLVM installed. Remove the resulting
copies (Windows) or symlinks (macOS) before switching versions.

## Compiler resource limits

Set these environment variables to unsigned decimal counts:

- `JAI_SOURCE_BYTES`: physical source bytes per workspace, counting each file once (default 256 MiB).
- `JAI_CODE_RENDER_BYTES`: bytes per rendered `Code` value (default 64 MiB).
- `JAI_CODE_RENDER_OCCURRENCES`: syntax nodes visited per render, counting repeated uses of shared nodes (default 1,048,576).
- `JAI_LINK_OUTPUT_BYTES`: diagnostic bytes retained per tool output stream (default 8 MiB). Truncation does not change the tool's exit status.

## Source compiler inputs

Install [nightly Rust with Cargo](https://rustup.rs/), the host C toolchain,
shared LLVM 20+ and matching LLD. On [Windows and macOS](#windows-and-macos)
use the same tools as for downloads. Windows also needs `clang-cl` on `PATH`
and the MSVC Rust toolchain.

After installing the prerequisites, [build the compiler](README.md#build-from-source).
If LLVM discovery selects the wrong version, set `JAI_LIBLLVM` to the shared library path.

### Linux packages

On Ubuntu 26.04 LTS, choose LLVM 22 explicitly: the unversioned packages
select LLVM 21. Enable Ubuntu’s Universe repository for the numbered packages.

| Distribution | Install |
| --- | --- |
| Ubuntu 26.04 LTS (Resolute) | `apt install build-essential lld-22` |
| Ubuntu 24.04 LTS (Noble) | `apt install build-essential llvm-20-dev lld-20` (universe, including updates) |
| Ubuntu 22.04 LTS (Jammy) | Enable the [official LLVM package repository](https://apt.llvm.org/) for `llvm-toolchain-jammy-22` with its signing key, then install `build-essential llvm-22-dev lld-22`. The stock Jammy `llvm-dev` is not sufficient. |
| Fedora | `dnf install gcc lld` |
| Arch | `pacman -S --needed gcc lld` |
| Void | `xbps-install base-devel curl llvm lld` |

On Ubuntu 26.04, `lld-22` installs `libllvm22`. RJAI can use the numbered
library and linker without LLVM headers, `llvm-config` or a `PATH` change.
Install `llvm-22` as well for `llvm-ar` and `llvm-config-22`. On Fedora and
Arch, install `llvm` for `llvm-ar`.

### Optional libraries

The native compiler build does not require `tools/setup_source.py` or external providers.

For binding generation also install the matching shared **libclang** and Clang
resource headers (Ubuntu with LLVM 22: `clang-22 libclang-22-dev`; Fedora: `clang clang-devel`;
Arch: `clang`; Void: `clang clang21-devel`).

On Void, for `Bindings_Generator`, also set
`export LIBCLANG_PATH="$(llvm-config --libdir)/libclang.so"` before running
Jai: Void installs the unversioned library outside the default search paths.

For **STB and FreeType**, add Python 3.10+, CMake and GNU Make (Ninja on Windows).
On Windows and macOS also install Clang, matching libclang and resource headers
for the FreeType and ImGui generators. Set `JAI_CLANG` and `LIBCLANG_PATH` to
select them. Windows needs `llvm-lib`. Keep `target` and `modules` on the same
filesystem. Run `python tools/setup_source.py` on Windows or
`python3 tools/setup_source.py` on macOS. Set up [ImGui](modules/ImGui/provider.md)
and [SDL2](modules/SDL/provider.md) separately if needed.

**On Linux**, put LLVM's
`bin` directory on `PATH` so setup can find `ld.lld` and `llvm-ar`. On Ubuntu
26.04, install `llvm-22` and run `export PATH="$(llvm-config-22 --bindir):$PATH"`.
From the source root, run:

```sh
python3 tools/setup_source.py
```

Linux setup links `bin/lld-linux` and `bin/llvm-ar` to LLVM tools. Remove
these links before switching LLVM installations.

## Cross-compiling from source

Start with the native compiler and Python 3.10+. Run these commands from `rjai/`.
For a Windows or macOS download, use matching sources and add `--prefix PATH`
to `install_cross_runtime.py` to install into the writable archive root. The
installer needs hard links and will not replace existing runtime files. It
does not install SDKs or providers. Use `jai build` rather than `jai run` when
the host cannot run the target binary.

**Windows x64 to ARM64:** install the ARM64 MSVC tools alongside x64. In
x64 Developer PowerShell, keep the host `LIB` for Cargo and generators:

```powershell
rustup target add aarch64-pc-windows-msvc
python tools/install_cross_runtime.py aarch64-pc-windows-msvc
```

For STB, FreeType and ImGui set `JAI_WINDOWS_ARM64_LIB` to the ARM64 shell’s
`LIB` and run `python tools/setup_source.py --windows-arm64` in the x64 shell.
For the final link switch to x64 host tools with **ARM64 target libraries** in
`LIB` and build with `-target windows-arm64`. Don't mix both CPUs in `LIB`.

**Between Macs:** on Intel use `aarch64-apple-darwin` for `TRIPLE`; on Apple
Silicon use `x86_64-apple-darwin`. Run `rustup target add TRIPLE` followed by
`python3 tools/install_cross_runtime.py TRIPLE`. For optional libraries run
`python3 tools/setup_source.py --macos-cross`. Use `SDKROOT` or the SDK
selected by `xcrun`.

**Windows x64 or macOS to Linux x64:** supply a self-contained glibc development
sysroot including startup objects and GCC support libraries. Set
`JAI_LINUX_X64_SYSROOT` to its absolute path. Install upstream Clang, `llvm-ar`
and `ld.lld`, then run `rustup target add x86_64-unknown-linux-gnu`. Set
`CC_x86_64_unknown_linux_gnu` to `clang`, `AR_x86_64_unknown_linux_gnu` to
`llvm-ar` and `CFLAGS_x86_64_unknown_linux_gnu` to
`--target=x86_64-unknown-linux-gnu --sysroot=/path/to/sysroot` using that same
path. Run `python3 tools/install_cross_runtime.py x86_64-unknown-linux-gnu`
(`python` on Windows) and build with `-target linux-x64`.

**Linux x64 to ARM64 from source:** set up the [host LLVM tools](#optional-libraries),
then install an AArch64 GNU/Linux cross GCC, binutils,
glibc development files, `xxhsum` and the matching nightly Rust target. For
example, on Ubuntu:

```sh
apt install cmake make gcc-aarch64-linux-gnu libc6-dev-arm64-cross xxhash
rustup target add aarch64-unknown-linux-gnu
python3 tools/setup_source.py --aarch64
```

Setup queries `aarch64-linux-gnu-gcc` for its link inputs; use `--cross-prefix PREFIX`
for an alternative GCC/binutils prefix. The cross kit must include glibc headers
in `include/` beside its startup object directory. A compiler for bare metal
or Linux kernel builds alone is not enough. After setup, pass `--target linux-arm64`
to `jai build`.

Each `setup_source.py` run selects host libraries **plus the flags given**, replacing the
previous selection. Rerun with all desired flags after changing compiler,
SDK or provider inputs, moving the source tree or cleaning build outputs.
Keep the source and build outputs together.

### Run Linux ARM64 output

On Linux x64, `jai run main.jai --target linux-arm64` uses `qemu-aarch64`.
Install it on `PATH` or set `JAI_QEMU_AARCH64` to its executable path. Hosted
output also needs an AArch64 glibc guest sysroot. If RJAI cannot discover one,
set `JAI_AARCH64_SYSROOT` to its path. Building alone does not require QEMU.

## Wasm64

For source builds, put `wasm-ld` on `PATH`.
For **STB and FreeType**, install the [host dependencies](#optional-libraries),
put Clang, LLD and llvm-ar 23 on `PATH` and run `rustup component add rust-src`.
Run `python3 tools/setup_source.py --wasm64` (`python` on Windows) or, on Linux x64, combine both cross targets with
`python3 tools/setup_source.py --aarch64 --wasm64`.

Browsers need Memory64 and JavaScript bindings for imported functions.
See the [playground runtime](playground/runtime/memory64.ts) for the import
object and [WebAssembly.instantiate](https://developer.mozilla.org/en-US/docs/WebAssembly/Reference/JavaScript_interface/instantiate_static)
for the browser API. FreeType also needs Wasm exception handling.
