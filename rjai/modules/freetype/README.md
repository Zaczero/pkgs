# FreeType bindings

`#import "freetype"` loads declarations for the target’s FreeType 2.14.3
build. Use memory-backed fonts on Wasm64, which lacks file stream support.
See the [FreeType API reference](https://freetype.org/freetype2/docs/reference/)
for the C interfaces.

The checkout includes declarations for Linux x64, Linux ARM64 and Wasm64.
For source builds, run `python tools/setup_source.py` on Windows or
`python3 tools/setup_source.py` on macOS from `rjai/` to build the native
provider and generate matching declarations.
