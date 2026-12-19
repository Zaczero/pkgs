RJAI third-party notices: Linux release

Third-party material retains its own terms. This inventory covers the release
compiler, target runtime archives and bundled tools. Some dependencies are
used only on particular targets. If you distribute output containing these
components, review the applicable notices and terms for that output too.

In the source tree, see vendor/freetype/PROVENANCE.md, vendor/stb/README.md,
vendor/imgui/PROVENANCE.md and crates/jai_native_providers/wasm64/math/COPYRIGHT.
The release build collects additional notices from the actual dependencies.
For Windows and macOS downloads, see desktop.txt in the source tree.
In the source tree, licenses/LLVM.txt and licenses/Clang.txt cover C API
declarations adapted in crates/jai_llvm/src/bindings.rs and
modules/Bindings_Generator/libclang.jai respectively (llvm/LICENSE.TXT
and clang/LICENSE.TXT at llvmorg-23.1.6). In Linux downloads see the
corresponding versioned notices below.

In the Linux download, relative to lib/jai/licenses/:

* inventory.json identifies the Rust revision, compiler and runtime hashes,
  registry crate checksums and private Jammy link inputs. crates.json lists
  licence expressions. crates/NAME-VERSION.txt contains each crate's notices,
  including the Microsoft mimalloc MIT notice in libmimalloc-sys-0.1.49.txt
  and Unicode terms in unicode-ident-1.0.27.txt. For iced-x86 1.21.0 the MIT
  notice is from the upstream repository at the crate's source commit.
* The complete unmodified Source Code Form of imbl 7.0.2 and imbl-sized-chunks
  0.2.0 is included under the Mozilla Public License 2.0 (or later). Extract
  crates/imbl-7.0.2.crate and crates/imbl-sized-chunks-0.2.0.crate with
  tar -xzf. See LICENCE.md inside each or the adjacent .txt files for terms.
* rust/COPYRIGHT-library.html, rust/licenses/ and rust/Cargo.lock identify
  Rust's standard library and dependencies. See rust/vendor/ for their
  package notices and rust/compiler-builtins/ for compiler-builtins and libm.
  The Rust library generally offers MIT or Apache 2.0; compiler-builtins
  specifies MIT AND Apache 2.0 with LLVM exception. Individual terms apply.
* LLVM-23.1.4.txt, LLD-23.1.4.txt and binding-parser/Clang-23.1.4.txt cover
  LLVM (including llvm-ar), LLD and Clang/libclang: Apache 2.0 with LLVM
  exceptions and legacy notices. See components/LLVM-23.1.4-third-party.txt
  and the resource headers for additional copyrights and conditions.
* jammy/ contains package notices for zlib (Zlib), Zstandard (BSD option;
  see components/zstd-1.4.8.txt), libstdc++ and libgcc (GPLv3 with GCC
  Runtime Library Exception 3.1 where marked; see components/), and glibc
  (LGPL 2.1 or later with file-specific terms). The compiler uses the host's
  replaceable shared glibc and links startup code from libc6-dev and GCC.
  See components/glibc-startup.txt for the startup file exceptions.
  No standalone GNU libraries or CRT are supplied.
  The GCC exception concerns eligible combinations with independent modules,
  not unrestricted redistribution of the runtime itself.

Relative to the installation root:

* modules/stb_*/notices/ and modules/freetype/notices/ cover bundled STB,
  FreeType (FTL option), dlg (Boost Software License 1.0), contributed code
  and the musl-based Wasm64 math subset (wasm-math-COPYRIGHT).
  Module sources and headers contain additional notices, including
  Sun Microsystems' in modules/Math/cephes.jai.
* See modules/ImGui/bridge/LICENSE*.txt for Dear Bindings and Dear ImGui (MIT),
  modules/GetRect/assets/LICENSE.txt for Inter (OFL), modules/SDL/LICENSE.txt
  for SDL declarations (Zlib, including Sound_Player's adapted audio types),
  modules/Curl/COPYING for curl, modules/X11/NOTICES.txt for X11 declarations,
  and modules/GL/ and modules/Vulkan/ for Khronos notices and Apache 2.0.
