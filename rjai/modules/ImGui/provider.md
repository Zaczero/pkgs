# Dear ImGui

`#import "ImGui"` supplies the C adapter, not the C++ library. Build
[Dear ImGui 1.91.9b](https://github.com/ocornut/imgui/tree/f5befd2d29e66809cd1110a152e375a7f1981f06)
with its stock `imconfig.h` and SDL2 and OpenGL3 backends. Supply matching
[SDL2](../SDL/provider.md) and C++ runtime libraries for the target.

Use a fresh build directory per target. Set `IMGUI_SRC` to the absolute
path of the extracted release. Windows and macOS can also use `vendor/imgui`
from RJAI source; Linux needs the complete release for `imgui_demo.cpp`.
Windows and macOS bindings omit the demo APIs.

## Linux (Bash)

Set `CXX` and `AR` to the target compiler and archiver. Make the target’s
`sdl2.pc` available to pkg-config.

```bash
set -eu
for src in "$IMGUI_SRC"/{imgui,imgui_demo,imgui_draw,imgui_tables,imgui_widgets}.cpp \
           "$IMGUI_SRC"/backends/imgui_impl_{sdl2,opengl3}.cpp; do
  "$CXX" -std=c++11 -O2 -fPIC -I"$IMGUI_SRC" $(pkg-config --cflags sdl2) \
    -c "$src" -o "$(basename "${src%.cpp}").o"
done
"$AR" crs libimgui.a imgui*.o
```

Then [add the archive directory to the linker search path](#link-on-linux-and-macos).

## Windows (MSVC Developer PowerShell)

Set `SDL_INCLUDE` to the directory containing `SDL.h` and `SDL_LIB` to the
one containing the target `SDL2.lib`. Use the x64 shell for x64, or the
x64_arm64 shell for ARM64 from x64. Make `SDL2.dll` available at runtime.

```powershell
$i = $env:IMGUI_SRC
cl /nologo /c /utf-8 /O2 /MD /EHsc "/I$i" "/I$i\backends" "/I$env:SDL_INCLUDE" `
    "$i\imgui.cpp" "$i\imgui_draw.cpp" "$i\imgui_tables.cpp" "$i\imgui_widgets.cpp" `
    "$i\backends\imgui_impl_sdl2.cpp" "$i\backends\imgui_impl_opengl3.cpp"
if ($LASTEXITCODE) { throw 'Compilation failed' }
lib /nologo /OUT:imgui.lib imgui.obj imgui_draw.obj imgui_tables.obj `
    imgui_widgets.obj imgui_impl_sdl2.obj imgui_impl_opengl3.obj
if ($LASTEXITCODE) { throw 'Archive creation failed' }
$env:LIB = "$PWD;$env:SDL_LIB;$env:LIB"
```

For an ARM64 target from an x64 **source checkout**, first run
`python tools/setup_source.py --windows-arm64` from `rjai/` in the x64 shell
with `JAI_WINDOWS_ARM64_LIB` set to the x64_arm64 shell’s `LIB`. Build clients
with `-target windows-arm64`. Keep host DLLs separate for `#run`.

## macOS (Xcode Command Line Tools, Bash)

Set `cpu` to `arm64` or `x86_64`, and `SDL_INCLUDE` to the directory containing
`SDL.h`.

```bash
set -eu
i="$IMGUI_SRC"
xcrun clang++ -arch "$cpu" -std=c++11 -O2 -c -I"$i" -I"$i/backends" -I"$SDL_INCLUDE" \
    "$i"/{imgui,imgui_draw,imgui_tables,imgui_widgets}.cpp \
    "$i"/backends/imgui_impl_{sdl2,opengl3}.cpp
xcrun libtool -static -o libimgui.a imgui*.o
```

Then [add the archive and SDL2 library directories to the linker search path](#link-on-linux-and-macos).

## Link on Linux and macOS

Set `Build_Options.additional_linker_arguments` in your Jai source, not on
the `jai build` command line. Use the absolute directory containing
`libimgui.a` in place of `/path/to/imgui-build`:

```jai
#import "Compiler";
#run {
    options := get_build_options();
    options.additional_linker_arguments = string.["-L/path/to/imgui-build"];
    set_build_options(options);
}
```

On macOS add `"-L/path/to/sdl2-lib"` to the array for the directory containing
`libSDL2.dylib`. Keep any other linker arguments your build already sets.
These flags do not change the host loader’s search path for `#run` (see [SDL2](../SDL/provider.md)).

## Adapter sources

Dear Bindings v0.29 (`20fd3a9189a7e5e5f40940450667f2e2b5f19c56`) generated
`bridge/dcimgui*` and `bridge/backends/`. Keep both MIT notices with the
adapter: [Dear Bindings](bridge/LICENSE.txt) and [Dear ImGui](bridge/LICENSE-ImGui.txt).
