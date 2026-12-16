---
description: Built-in Jupyter HTML/SVG previews across gometry types and interactive lonboard maps with gm.explore().
---

# Notebooks & visualization

Every core gometry type renders a rich, theme-adaptive HTML or SVG preview in
Jupyter with no optional dependencies. Install `gometry[viz]` to add interactive
[lonboard](https://developmentseed.org/lonboard/) maps.

## Built-in notebook previews

In Jupyter and other IPython frontends, gometry objects render automatically via
`_repr_html_` and `_repr_svg_`. Styling adapts to light and dark notebook themes,
and large inputs are bounded so previews stay responsive:

| Type | Notebook preview |
| --- | --- |
| [`Geometry`][gometry.Geometry] | Inline SVG preview with geometry type, CRS, and bounds summary (complex shapes are downsampled for display) |
| [`GeometryArray`][gometry.GeometryArray] | Interactive lonboard map when `gometry[viz]` is installed and the CRS can be displayed in WGS 84; otherwise a capped SVG thumbnail grid |
| [`CRS`][gometry.CRS] | Structured authority, axis, and unit summary card |
| [`Feature`][gometry.Feature], [`Features`][gometry.Features] | Geometry SVG preview alongside feature ID and properties table |
| [`H3Cell`][gometry.H3Cell], [`S2Cell`][gometry.S2Cell], [`GeohashCell`][gometry.GeohashCell], [`Tile`][gometry.Tile], [`CellArray`][gometry.CellArray] | Cell metadata and inline polygon SVG preview (capped grid for arrays) |
| [`SpatialIndex`][gometry.SpatialIndex] | Index size, CRS, and spatial extent card |
| [`ListArray`][gometry.ListArray] | Row count, total elements, and sample row lengths |

Representative notebook outputs rendered directly from gometry's `_repr_html_`:

=== "GeometryArray"

    ```python title="partial: notebook cell"
    import gometry as gm

    wgs84 = gm.Space(crs=4326)
    arr = gm.GeometryArray([
        gm.box(0, 0, 2, 2, space=wgs84),
        gm.Point(1, 1, space=wgs84).buffer(10_000),
        gm.LineString([(0, 0), (1, 2), (2, 0)], space=wgs84),
        gm.Polygon([(0, 0), (2, 0), (1, 2)], space=wgs84),
    ], space=wgs84)
    arr
    ```

    ```python exec="on" html="true"
    import gometry as gm

    wgs84 = gm.Space(crs=4326)
    arr = gm.GeometryArray([
        gm.box(0, 0, 2, 2, space=wgs84),
        gm.Point(1, 1, space=wgs84).buffer(10_000),
        gm.LineString([(0, 0), (1, 2), (2, 0)], space=wgs84),
        gm.Polygon([(0, 0), (2, 0), (1, 2)], space=wgs84),
    ], space=wgs84)
    print(arr._repr_html_svg())
    ```

=== "Features"

    ```python title="partial: notebook cell"
    import gometry as gm

    features = gm.from_geojson('''
    {"type":"FeatureCollection","features":[
      {"type":"Feature","id":"eiffel","properties":{"name":"Eiffel Tower","kind":"landmark"},
       "geometry":{"type":"Point","coordinates":[2.2945,48.8584]}},
      {"type":"Feature","id":"champ","properties":{"name":"Champ-de-Mars","kind":"park"},
       "geometry":{"type":"Polygon","coordinates":[[[2.290,48.855],[2.296,48.855],[2.296,48.858],[2.290,48.858],[2.290,48.855]]]}}
    ]}
    ''', crs=4326)
    features
    ```

    ```python exec="on" html="true"
    import gometry as gm

    features = gm.from_geojson('''
    {"type":"FeatureCollection","features":[
      {"type":"Feature","id":"eiffel","properties":{"name":"Eiffel Tower","kind":"landmark"},
       "geometry":{"type":"Point","coordinates":[2.2945,48.8584]}},
      {"type":"Feature","id":"champ","properties":{"name":"Champ-de-Mars","kind":"park"},
       "geometry":{"type":"Polygon","coordinates":[[[2.290,48.855],[2.296,48.855],[2.296,48.858],[2.290,48.858],[2.290,48.855]]]}}
    ]}
    ''', crs=4326)
    print(features._repr_html_())
    ```

=== "CellArray"

    ```python title="partial: notebook cell"
    import gometry as gm

    station = gm.Point(2.2945, 48.8584, space=gm.Space(crs=4326))
    cells = gm.h3_cover(station.buffer(500), resolution=10)
    cells
    ```

    ```python exec="on" html="true"
    import gometry as gm

    station = gm.Point(2.2945, 48.8584, space=gm.Space(crs=4326))
    cells = gm.h3_cover(station.buffer(500), resolution=10)
    print(cells._repr_html_())
    ```

=== "CRS & SpatialIndex"

    ```python title="partial: notebook cell"
    import gometry as gm

    crs = gm.CRS(4326)
    idx = gm.SpatialIndex(gm.points([2.29, 2.31, 2.35], [48.85, 48.86, 48.87], space=gm.Space(crs=crs)))
    crs, idx
    ```

    ```python exec="on" html="true"
    import gometry as gm

    crs = gm.CRS(4326)
    idx = gm.SpatialIndex(gm.points([2.29, 2.31, 2.35], [48.85, 48.86, 48.87], space=gm.Space(crs=crs)))
    print(crs._repr_html_())
    print(idx._repr_html_())
    ```

To force the lightweight SVG grid for a `GeometryArray` even when lonboard is
installed, call `_repr_html_svg()`.

## Interactive maps with `gm.explore()`

Install `gometry[viz]` to enable interactive maps:

=== "uv"

    ```bash
    uv add "gometry[viz]"
    ```

=== "pip"

    ```bash
    pip install "gometry[viz]"
    ```

[`gm.explore`][gometry.explore] accepts a [`Geometry`][gometry.Geometry],
[`GeometryArray`][gometry.GeometryArray], [`Features`][gometry.Features],
scalar [`Cell`][gometry.Cell], or [`CellArray`][gometry.CellArray] and hands it
to lonboard through the Arrow PyCapsule interface. Inputs need a CRS and finite
bounds; cells and cell arrays convert to their WGS 84 polygons automatically.

```python title="partial: requires gometry[viz]"
import gometry as gm

station = gm.Point(2.2945, 48.8584, space=gm.Space(crs=4326))
cells = gm.h3_cover(station.buffer(500), resolution=10)

gm.explore(
    cells,
    polygon_kwargs={"get_fill_color": [15, 118, 110, 120]},
)
```

By default, `explore()` renders points, lines, and polygons distinctly with
hover inspection. Pass lonboard's `scatterplot_kwargs`, `path_kwargs`,
`polygon_kwargs`, or `map_kwargs` to customize styling.

For hover attributes, pass a typed Arrow table or compatible scalar columns.
`explore()` rejects mixed text and bytes, booleans mixed with numbers, and
integer/float mixtures that would round an integer. This also applies to the
properties and IDs of a `Features` selection. Arrow columns can have different
chunk boundaries. Hover attributes use dictionary labels, not codes: for
multi-chunk dictionaries or dictionaries containing null labels, `explore()`
passes the typed label values to lonboard, preserving missing entries.

Pass pandas columns directly to `attributes=`. For example, a nullable
`Int64` Series keeps its missing rows without requiring PyArrow. NumPy
dates, timestamps and durations keep [their units](arrow.md#exact-property-values);
both `NaT` and masked entries are missing. For timezone-aware pandas
timestamps, use a named `ZoneInfo` zone or a fixed offset in whole minutes.

If the properties already include `geometry` or `id`, choose distinct names
for the map's geometry and feature ID with
`gm.explore(features, geometry="shape", id_column="fid")`. This leaves the
properties unchanged. `geometry=` also works with `attributes=`. A map has
one geometry column; use `features.select_columns(...)` to keep just the
attributes you want to show.

!!! note "WGS 84 display reprojection and automatic fallback"
    lonboard expects WGS 84 longitude/latitude display coordinates.
    `gm.explore()` and `GeometryArray._repr_html_` reproject projected and
    non-WGS 84 geographic frames toward EPSG:4326 for display. If an array has
    no CRS, cannot be reprojected, or exceeds the automatic preview size cap,
    `GeometryArray._repr_html_` falls back to the SVG grid automatically.

## See also

- [Arrow & storage](arrow.md) — Arrow PyCapsules used to feed lonboard.
- [Arrays & performance](../guide/arrays.md) — vectorized array workflows.
- [Grids & geocodes](../guide/grids.md) — H3, S2, Geohash, and XYZ tile cells.
