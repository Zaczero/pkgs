# osm-shortlink

[![PyPI - Python Version](https://shields.monicz.dev/pypi/pyversions/osm-shortlink)](https://pypi.org/p/osm-shortlink)

Encode and decode [OpenStreetMap](https://www.openstreetmap.org/) shortlink
codes from Python 3.11 or newer. The API uses explicit `(longitude, latitude)`
coordinates with a keyword-only `zoom` (default `16`).

## Installation

```sh
pip install osm-shortlink
```

If pip needs to build from source, install Rust nightly with
`rustup toolchain install nightly --profile minimal` and a native linker
(`build-essential` on Debian or Ubuntu), then retry the install. On x86-64,
both wheels and source builds target `x86-64-v2`.

## Basic usage

```py
from osm_shortlink import ShortlinkLocation, decode, encode

code = encode(0.055, 51.511, zoom=9)
assert code == '0EEQjE--'

location = decode(code)
assert location == ShortlinkLocation(0.054931640625, 51.510772705078125, 9)
lon, lat, zoom = location  # Tuple unpacking and .lon/.lat/.zoom both work.
```

The decoded coordinate is the grid-aligned location represented by the code,
not a bit-for-bit copy of the input. In this example it identifies the cell
containing longitude `0.055` and latitude `51.511`.

## Coordinate and code behavior

Longitude and latitude must be finite. Longitude wraps around the world;
latitude reflects across either pole and shifts longitude by 180 degrees. The
north pole maps to the highest latitude cell.
Zoom values from 0 through 22 are supported (`zoom=16` by default).

The decoder ignores characters outside its alphabet and accepts the legacy
`@` and `=` spellings. It is a shortlink-code decoder, not a complete URL
parser. Too-short and too-long encoded values raise `ValueError`.

## Format specification

The [OpenStreetMap Shortlink format](https://wiki.openstreetmap.org/wiki/Shortlink)
defines the token and its coordinate quantization.

## API reference and support

The function signatures and behavior are documented in the
[package reference](https://github.com/Zaczero/pkgs/blob/main/osm-shortlink/python/osm_shortlink/__init__.py)
and [native typing stubs](https://github.com/Zaczero/pkgs/blob/main/osm-shortlink/python/osm_shortlink/_lib.pyi).

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
