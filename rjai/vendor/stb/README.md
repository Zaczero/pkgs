# stb

Source: [nothings/stb](https://github.com/nothings/stb/tree/2c980bb59875b0d32144a71867fbdebb2f77cd20).
See `LICENSE` for the MIT License and public-domain alternatives.

`stb_image.h` is v2.30 based on that upstream file, with a local patch. It adds
`stbi_zlib_decode_noheader_buffer_with_consumed` and input-bit accounting to
report the raw DEFLATE stream's consumed byte extent despite Huffman read-ahead;
the existing decoder APIs leave that tracking disabled. The patch also rejects
invalid DEFLATE `HLIT` values above 286. `modules/Ico_File/png.jai` uses the
consumed extent to locate the immediate Adler-32 trailer in PNG IDAT data.

The local patch to `stb_image_write.h` v1.16 emits the Radiance dimension
line without stdio so the callback HDR encoder works on freestanding targets.

`stb_image_resize.h` is v0.97 from `deprecated/stb_image_resize.h` at the
same upstream commit, unchanged. Jai's public bindings use this API rather
than the incompatible `stb_image_resize2` API.

The local patch to `stb_vorbis.c` checks memory seeks against the remaining
length before forming a pointer, avoiding out-of-array pointer arithmetic.
