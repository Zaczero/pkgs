# polyline-rs

[![PyPI - Python Version](https://shields.monicz.dev/pypi/pyversions/polyline-rs)](https://pypi.org/p/polyline-rs)

Encode and decode Google Encoded Polyline strings from Python with an explicit
choice of `(longitude, latitude)` (`order='lonlat'`, default) or
`(latitude, longitude)` (`order='latlon'`) coordinate order. Requires Python
3.11 or newer.

[Encoded Polyline Algorithm Format](https://developers.google.com/maps/documentation/utilities/polylinealgorithm)

## Installation

```sh
pip install polyline-rs
```

If pip needs to build from source, install Rust nightly with
`rustup toolchain install nightly --profile minimal` and a native linker
(`build-essential` on Debian or Ubuntu), then retry the install. On x86-64,
both wheels and source builds target `x86-64-v2`.

## Basic usage

```py
from polyline_rs import decode, encode

line = encode(
    [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)],
    precision=5,
    order='latlon',
)
assert line == "_p~iF~ps|U_ulLnnqC_mqNvxq`@"

lonlat = decode(line, precision=5)  # Default order='lonlat'.
latlon = decode(line, precision=5, order='latlon')
```

## Coordinate and precision limits

Use the same precision when encoding and decoding; `5` means five decimal
places. Coordinates are rounded half away from zero. Scaled coordinates and
their successive differences must fit signed 32-bit integers; overflow and
malformed encodings raise `ValueError`.

Each input row must contain at least two numbers; additional values are ignored.

## API reference and support

The function signatures and error contracts are documented in the
[package typing stubs](https://github.com/Zaczero/pkgs/blob/main/polyline-rs/python/polyline_rs/_lib.pyi).

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
