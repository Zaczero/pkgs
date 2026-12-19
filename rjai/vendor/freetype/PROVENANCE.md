# FreeType 2.14.3

Source: [FreeType release archive](https://download-mirror.savannah.gnu.org/releases/freetype/freetype-2.14.3.tar.xz).

Released March 22, 2026. Archive SHA256:
`36bc4f1cc413335368ee656c42afca65c5a3987e8768cc28cf11ba775e785a5f`.
The vendor tree adds this file and the [Boost Software License 1.0](https://www.boost.org/LICENSE_1_0.txt)
in `src/dlg/LICENSE` for dlg (Copyright (c) 2019 nyorain).
The generated site under `docs/reference/` is omitted; see the
[FreeType API reference](https://freetype.org/freetype2/docs/reference/).

## Distribution license

The project selects the FreeType License (FTL) alternative in `LICENSE.TXT`.
Retain `docs/FTL.TXT` and original copyrights. Separate contributed BDF/PCF/hash,
bundled zlib and HarfBuzz-derived code retain their notices identified in
`LICENSE.TXT`. The build publishes those notices with the artifacts.

Portions of this software are copyright © 2026 The FreeType Project
(https://freetype.org).
All rights reserved. This software is based in part on the work of the
FreeType Team.

## Build configuration

RJAI builds static and shared libraries for hosted targets and only a static
archive for freestanding targets. The latter builds define
`FT_CONFIG_OPTION_DISABLE_STREAM_SUPPORT` in the generated `ftoption.h`;
load fonts from memory rather than files. The vendored header is unchanged.

The build uses FreeType’s internal zlib, not a system copy. It omits bzip2,
PNG, Brotli and HarfBuzz, so bzip2-compressed fonts, embedded PNG decoding,
WOFF2 and HarfBuzz-assisted auto-hinting are unavailable. Harmony LCD
rendering supports custom geometry, not LCD filter weights.
