# blurhash-rs

Encode images as compact [BlurHash](https://blurha.sh) placeholders and decode
them into [Pillow](https://python-pillow.org/) previews or raw RGB bytes.
Written in Rust, for Python 3.11+.

## Installation

```sh
pip install blurhash-rs
```

If pip needs to build from source, install Rust nightly with
`rustup toolchain install nightly --profile minimal` and a native linker
(`build-essential` on Debian or Ubuntu), then retry the install. On x86-64,
both wheels and source builds target `x86-64-v2`.

## Encode and decode an image

```py
from PIL import Image
from blurhash_rs import decode, encode

image = Image.new("RGB", (24, 16), (40, 100, 180))
blurhash = encode(image)
preview = decode(blurhash, 32, 24)

print(blurhash)
```

`preview` is a 32 × 24 RGB image. For raw 8-bit RGB buffers without importing
Pillow, use `encode_rgb` and `decode_rgb`.

## Encode an image file

```py
from PIL import Image
from blurhash_rs import encode

# Use your image's path.
with Image.open("photo.jpg") as opened:
    image = opened.copy()

image.thumbnail((100, 100))
blurhash = encode(image, x_components=4, y_components=3)
```

You can also pass a filename directly to `encode`. Images you supply remain
open and unchanged. Alpha is discarded, so composite transparent images onto
your chosen background first.

## Benchmarks

**120–325× faster encoding and 16–25× faster decoding** than
[`blurhash-python`](https://github.com/woltapp/blurhash-python) on 32–128 px
square RGB [Pillow](https://python-pillow.org/) images (4 × 3 components).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/encode-dark.svg">
  <img src="benchmarks/encode.svg" alt="Median time to encode 32, 64, and 128 pixel square RGB images with 4 by 3 components.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/encode-workloads-dark.svg">
  <img src="benchmarks/encode-workloads.svg" alt="Median time to encode landscape and portrait images, 1 by 1 and 9 by 9 component cases, and RGBA or grayscale input.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/decode-dark.svg">
  <img src="benchmarks/decode.svg" alt="Median time to decode 32, 64, and 128 pixel square RGB images with 4 by 3 components.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="benchmarks/decode-workloads-dark.svg">
  <img src="benchmarks/decode-workloads.svg" alt="Median time to decode landscape and portrait output sizes and 1 by 1 or 9 by 9 component cases.">
</picture>

<details>
<summary>Square RGB median timings</summary>

| Workload, median time per image | blurhash-rs 3.0.0 | blurhash 1.1.5 | blurhash-python 1.2.2 |
| --- | ---: | ---: | ---: |
| Encode 32 × 32 square RGB, 4 × 3 | 4.31 µs | 5.32 ms | 516 µs |
| Encode 64 × 64 square RGB, 4 × 3 | 8.33 µs | 19.7 ms | 2.08 ms |
| Encode 128 × 128 square RGB, 4 × 3 | 26 µs | 76.7 ms | 8.44 ms |
| Decode 32 × 32 square RGB, 4 × 3 | 11 µs | 6.01 ms | 173 µs |
| Decode 64 × 64 square RGB, 4 × 3 | 31.6 µs | 22.5 ms | 794 µs |
| Decode 128 × 128 square RGB, 4 × 3 | 114 µs | 98.5 ms | 2.73 ms |

</details>

All three encoders produced identical hashes; decoded RGB channels differed by
at most one 8-bit level. Measurements used CPython 3.15.1, Pillow 13.0.0, NumPy 2.5.4,
and a shared Ryzen 9 5950X workstation running Linux 7.3.6. Values are
medians of twelve worker-process means; chart whiskers show 95% bootstrap intervals.

[Full workload medians](benchmarks/results.md) ·
Raw [PyPerf](https://pyperf.readthedocs.io/) results: [blurhash-rs](benchmarks/blurhash-rs.json),
[blurhash](benchmarks/blurhash.json), and
[blurhash-python](benchmarks/blurhash-python.json) ·
[Benchmark source](benchmark.py)

## API reference

### `encode` and `encode_rgb`

Pass a Pillow `Image` or a source accepted by `Image.open` to `encode`, or raw
RGB bytes with positive dimensions to `encode_rgb`. The `x_components` and
`y_components` counts, each from 1 through 9 (default `4` and `3`), control the
hash's detail.

### `decode` and `decode_rgb`

Pass a hash and positive output dimensions to get an RGB Pillow `Image`
(`decode`) or packed RGB bytes (`decode_rgb`). Use finite, nonnegative `punch`
values (default `1.0`) to control contrast: zero shows the constant DC color,
values between zero and one reduce contrast, and values above one increase it.

### `BlurhashDecodeError`

This exception reports an invalid hash, image dimension, or contrast scale
from `decode`. Its `blurhash` attribute contains the hash passed to the
decoder.

[Full reference](python/blurhash_rs/__init__.py) ·
[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
