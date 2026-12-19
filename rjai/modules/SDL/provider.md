# SDL2

Install SDL2 for the target. For `#run`, also install a host build on the
host loader’s search path; linker `-L` options do not set that path.
Jai owns `main`: call `SDL_SetMainReady()` before initialization and do not
link SDL2main.

## Linux

Use the SDL2 development package (`sdl2` in pkg-config, `libSDL2.so` for
linking, `libSDL2-2.0.so.0` at runtime).

## Windows and macOS

Use SDL2 2.32.10.

* Windows x64 MSVC: upstream `SDL2-devel-2.32.10-VC.zip`, `lib/x64/SDL2.lib`
  and `SDL2.dll`; the SDL thread API also needs the application's UCRT.
* Windows ARM64 MSVC: build SDL2 from source with the Visual Studio CMake
  generator, `-A ARM64 -DSDL_SHARED=ON -DSDL_STATIC=OFF`, and use the
  resulting Release `SDL2.lib` and `SDL2.dll`, not the x64 pair.
* macOS: build the upstream SDL2 release tarball as a shared library, e.g.
  configure CMake with `-DSDL_SHARED=ON -DSDL_STATIC=OFF -DSDL_FRAMEWORK=OFF`
  for the target architecture. Provide `libSDL2.dylib` on the linker search
  path and its installed dylib at its recorded install name. An SDL2.framework
  alone does not provide `-lSDL2`.

## Binding sources

The Linux headers come from Nixpkgs’ SDL2 alias, `sdl2-compat` 2.32.68
(NixOS 26.05.11150, revision `825e2028c29b`, `nix/pinned-native-runtime.nix`).
The combined header digest (SHA-256 of the `sha256sum` output for
`SDL2/*.h` in filename order under `include`, C locale) is
`4e83a8ce713df3744f1b2f8096d5228492fc5bce8a153c1117e271efdbfccadc`.

`generate.jai` reads the Linux headers for each architecture; `desktop_abi.py`
adapts the x64 declarations for Windows and macOS. The x64 Linux layout
oracle is `tests/layout_oracle.c`, with results in `tests/layout-linux-x86_64.txt`.
