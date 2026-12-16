---
description: Arrow C Data Interface and GeoArrow interchange in gometry — dependency-free PyCapsules, packed layouts, pyarrow via gometry[arrow], and GeoParquet.
---

# Arrow & storage

Exchange geometry columns through [GeoArrow](https://geoarrow.org/), store them
in GeoParquet, or export cell IDs as Arrow columns. Install PyArrow support for
the conversion and file examples:

```bash
uv add "gometry[arrow]"
```

Consumers that use the [Arrow PyCapsule protocol](#arrow-pycapsules-without-pyarrow)
can exchange data without PyArrow installed.

## Round-trip

A `GeometryArray` converts to an Arrow array with
`to_arrow` and back with `gm.from_arrow`, retaining CRS and coordinate epoch:

```python exec="on" source="block" result="text"
import gometry as gm

arr = gm.GeometryArray([
    gm.Point(21.0, 52.0, space=gm.Space(crs=4326)),
    gm.Point(22.0, 52.0, space=gm.Space(crs=4326)),
])

ga = arr.to_arrow()
print("arrow type:", ga.type)

restored = gm.from_arrow(ga)
print("round-trip:", [g.to_wkt() for g in restored])
print("crs preserved:", restored.crs.to_authority())
```

### Geographic drawings

GeoArrow and GeoParquet edge metadata selects the stored curve model:
`edges="planar"` or omitted means Planar, and `edges="spherical"` means
Spherical. The CRS and curve model are retained independently in the geometry's
Space, including on point-only and empty columns. Ellipsoidal geodesic edge
labels do not map to either model and are rejected.

These formats do not define gometry's periodic Chart model or a general
per-ring global-interior flag. A chart value therefore needs an explicit
conversion before export.

A plain binary WKB column has no GeoArrow edge declaration. For these
columns, `gm.from_arrow(data, space=space)` interprets the same coordinates
as `gm.from_wkb(data, space=space)`. For example, in a WGS84 Chart space the
edge from 170° to −170° crosses the date line. In a Planar space it crosses
Greenwich. A `geoarrow.wkb` extension with omitted `edges` already declares
Planar, so an incompatible `space=` is an error.

Geographic polygon import uses directed-left
boundaries by default; `gm.from_arrow(..., interior="smaller")` selects the
smaller region explicitly, while `interior="left"` names that default. WKB/WKT
readers use their separate `convention=` option. Coordinate interchange
preserves the declared curve model but does not serialize every owning-value
detail; use pickle when the complete Space and selected polygon interiors must
round-trip.
See [text formats](text-formats.md) for the corresponding WKB/WKT limits.

## Feature tables

`gm.from_arrow` returns a `GeometryArray` for a geometry column and `Features`
for a geometry-bearing table, record batch or reader. It also accepts providers
of the Arrow C array and stream interfaces without requiring PyArrow for import.
The feature snapshot keeps attributes and explicit feature IDs aligned with its
geometries:

```python exec="on" source="block" result="text"
import gometry as gm
import numpy as np
import pyarrow as pa

features = gm.Features.from_columns(
    gm.points([10, 20, 30], [40, 50, 60], space=gm.Space(crs=3857)),
    columns={
        "name": pa.array(["west", "center", "east"]),
        "rank": np.array([2, 4, 6], dtype=np.int16),
    },
    ids=np.array([1000, 1001, 1002], dtype=np.uint64),
)
selected = features[[2, 0]].with_columns(
    {"rank": np.array([7, 9], dtype=np.int16)}
)
table = selected.to_arrow()
restored = gm.from_arrow(table)

print("names:", list(restored.column("name")))
print("IDs:", list(restored.ids))
print("rank type:", table.schema.field("rank").type)
```

Import copies input buffers, so later changes to the producer cannot change the
features. Replacements share unchanged columns. Whole-column
and contiguous-window exports share compatible owned buffers; gathers may
allocate. Use `features.materialize()` to detach a small selection from its
larger backing storage.

Selecting rows preserves the order you asked for, including duplicates. An
exported column can have multiple chunks. In particular, dictionary codes
belong to their original batch: `0` can mean a different label in each one.
Read the column's values rather than comparing codes across batches. You
don't need `combine_chunks()` to read or export a selection.

If you control the encoding, prefer plain strings for unique IDs. Alternating
between two dictionaries can require one chunk per row to keep each code with
its original labels. For a dataframe, use `features.to_pandas()` directly
instead of asking pandas to combine those Arrow chunks.

For a record-batch stream, `gm.from_arrow(reader)` returns one `Features`
snapshot. It copies each batch before pulling the next and can infer a CRS
from an EWKB record after leading empty or all-missing batches.

Use `gm.from_arrow_batches(reader)` instead to get one feature
snapshot at a time. Closing the iterator releases its stream; the caller owns
the original reader. Each geometry column gets its own Space from the schema
and the first batch's present records. `space=` or `crs=`/`epoch=`/`model=`
apply to the primary geometry column. Each later batch must agree, including
for secondary geometry columns. `srids=` maps source identifiers to CRSs for
all geometry columns; different identifiers may resolve to the same CRS.
Use `interior="left"` or `"smaller"` to select the geographic ring convention
for every batch. By default, the interior is on the left of the directed ring.

Declare the CRS upfront when mixing plain WKB and EWKB. For example, an
EWKB point tagged 4326 does not supply a CRS for a later plain WKB point,
even across a batch boundary. An empty or all-missing first batch with no
declared CRS commits an unreferenced Space immediately. Later empty or
all-missing batches keep the established Space. A conflicting batch fails
before it is yielded; earlier snapshots remain valid.

Put geometry and ID declarations on the reader schema. A PyArrow reader may
also expose metadata on individual batches. The first batch can fill gaps in
the reader's declarations; later batches cannot change a column's role or
Space. Unknown extension types, including those nested inside a dictionary,
raise `TypeError` rather than silently exposing their storage. Pass a PyArrow
table or reader directly to retain per-batch declarations. An Arrow C stream
exposes only its stream schema.

Declare an ID column only for strings, finite numbers or nulls. An invalid ID
stops the reader at that batch. Use `id_column=None` to keep the column as
ordinary data, for example when it includes `NaN` measurements.

When you read a row, **Arrow dates, times, timestamps and durations** use
[`ArrowValue`][gometry.ArrowValue]. Python's `datetime` cannot retain the
source unit, and some values exceed its range. Keeping the type on every
non-null value lets you rebuild rows without guessing from the first one.
Nulls are `None`. The same rule applies inside lists and structs.

```python exec="on" source="block" result="text"
import gometry as gm
import pyarrow as pa

times = gm.Features.from_columns(
    gm.points([1], [2]),
    columns={"observed": pa.array([1], type=pa.timestamp("ns", tz="UTC"))},
)
observed = times.column("observed")[0]
print(observed.type, observed.value)
print(pa.array(observed).type)
```

Use `.value` for the integer count in the field's own units, or `.as_py()`
for calendar arithmetic when Python can represent the value exactly.
For `observed` above, `.as_py()` raises `GeometryError`: one nanosecond
would round to zero. `pa.array(observed)` imports a one-element Arrow array.
Other values with no faithful Python representation also use `ArrowValue`.
The result does not depend on which optional provider is installed. Python
and NumPy temporal inputs keep their own scalar types.

An Arrow struct with unique field names reads as a mapping. If two fields
have the same name, the **struct itself** is an `ArrowValue`: a Python dict
would lose a field. Use `pa.array(value).field(0)` to read the first field
by position. Calling `.as_py()` raises `TypeError` in this case. Arrow maps
read as ordered key-value pairs, including repeated keys. The outer
`Feature.properties` mapping always requires unique string keys.

When you rebuild a column from individual `ArrowValue` objects, use the
same Arrow type for all present values and `None` for missing ones. Gometry
keeps the fields in order, even inside another struct. If you put several
values in a new Python list, Arrow needs one dictionary per encoded field
in that list, so codes can change. Select rows from the original table
instead when the encoding matters.

Use names without embedded NUL characters for Arrow C exchange. A nested
PyArrow field with an embedded NUL raises `TypeError` on feature import
rather than silently shortening the name. A C-only provider exposes just
the name before the terminator. This restriction doesn't apply to binary
metadata or to the top-level names of a directly supplied PyArrow table.

For a whole column, prefer `times.to_arrow()["observed"]`. A list of rows
without any present values cannot tell you the field type. See
[typed dataframe export](dataframes.md#keep-arrow-properties-in-a-geodataframe)
to work with the buffers directly.

Feature IDs have an explicit role. Export records the ID column's name in the
schema metadata key `gometry:feature_id`; import honors that declaration. A
column merely named `id` remains an ordinary property unless declared as the
ID column. Use `gm.from_arrow(table, id_column="fid")` to select the role, or
`id_column=None` to import all non-geometry columns as properties. ID zero is
preserved. When you rename a geometry or ID on Arrow or GeoParquet export,
its field metadata follows the role. Reusing the old name for a property
does not copy that metadata. Replacing IDs keeps an imported ID field;
removing the IDs and adding them again creates a new field.

When a table contains several recognized geometry columns, pass
`geometry="column_name"` to select the active geometry. Other geometry columns
remain typed attributes. Sparse Python properties become rectangular columns
on Arrow export: an absent key and an explicitly null value both become an
Arrow null. The original feature snapshot retains that distinction.

### Exact property values

[Feature table export][gometry.Features.to_arrow] and
[GeoParquet export][gometry.Features.to_geoparquet] infer signed 64-bit integers
for untyped integer properties when they fit. Nonnegative values that require
more range use unsigned 64-bit integers. Values that cannot share one integer
type, or that would lose integer precision in a mixed floating-point column,
raise `TypeError` naming the property. Use a typed Arrow column if you need a
different representation, such as a decimal column. Extended-precision NumPy
floats cannot be exported to Arrow automatically.

For Python properties, each field needs a compatible type, including list
elements and fields inside structs. Mixing text with bytes, booleans with
numbers, dates with datetimes, or naive and timezone-aware datetimes raises
`TypeError` rather than converting one to the other. Aware datetimes with
different offsets keep their instants but share a column timezone. Time-of-day
fields cannot carry a timezone. Already typed Arrow columns retain their schema.

To reuse a single column from an Arrow table, pass the column directly:
`rows.with_columns({'count': table.column('count')})`. For IDs, use
`rows.with_ids(table.column('station_id'))`. `Features.from_columns` accepts
the same inputs. Arrow C arrays and streams work without PyArrow, including
arro3 columns from a map layer. Rows match by position, not by ID. A struct
column stays one property; use `gm.from_arrow(table)` for a whole feature table.
For a GeoArrow extension from a generic exporter, decode it with `gm.from_arrow`
before attaching it as a geometry-valued property.

For `Features.from_columns`, pass `pa.array(series)` to keep nanoseconds and
the timezone of a pandas Series, rather than individual `pd.Timestamp` values.
Pandas `ArrowDtype` columns already use this typed path, including in
`from_geopandas`. See [pandas property values](dataframes.md#exact-feature-property-values)
for the native pandas datetime path. `to_geoparquet(attributes=...)` also
accepts typed pandas columns directly; object columns and Python sequences
use the same compatibility checks as inferred feature properties.

NumPy temporal properties use Arrow Date32 for `datetime64[D]`, or timestamps
and durations for `s`, `ms`, `us`, and `ns`. Both masked entries and NumPy
`NaT` read as `None` and export as null. Arrow uses its own validity bitmap,
so all valid counts remain values. When inferring a field, nonmissing NumPy
temporal values must have the same kind and unit. Conversion rejects
out-of-range dates and counts rather than wrapping.
NumPy byte order is normalized at Arrow export when needed; the stored feature
snapshot is unchanged.

## GeoParquet — durable columnar storage

[`GeometryArray.to_geoparquet()`][gometry.GeometryArray.to_geoparquet] and
`Features.to_geoparquet()` write geometry and aligned attributes to a file.
For [PostGIS curves and surfaces](../guide/curves.md), use `linearize()` before
GeoParquet export, or store the exact WKB as ordinary binary data.
[`gm.from_geoparquet`][gometry.from_geoparquet] returns `Features`, retaining
CRS, coordinate epoch, missing rows and any declared ID role.

```python exec="on" source="block" result="text"
import tempfile

import gometry as gm

geoms = gm.GeometryArray([
    gm.Point(21.0, 52.0, space=gm.Space(crs=4326)),
    None,
    gm.Point(22.0, 52.5, space=gm.Space(crs=4326)),
])
attributes = {"name": ["west", None, "east"], "geometry": ["red", None, "blue"]}

with tempfile.TemporaryDirectory() as tmp:
    path = f"{tmp}/places.parquet"
    geoms.to_geoparquet(path, attributes=attributes, geometry="shape")
    features = gm.from_geoparquet(path)

print("GeoParquet:", features.geometries, features.geometries.crs.to_authority())
print("file mask:", features.geometries.is_missing.tolist())
print("names:", list(features.column("name")))
print("colors:", list(features.column("geometry")))

```

For a scalar or array, `geometry=` names the output geometry column.
The default (`None`) uses `"geometry"`. Here `"shape"` leaves `"geometry"`
free for an attribute, whether you supply a mapping or a `pyarrow.Table`.

Use `features.to_geoparquet(path, geometry="shape", id_column="fid")` to
choose output names without changing the properties. The primary geometry
is identified by name, not position. When exporting an imported Arrow table,
the geometry fields retain their source order and custom field metadata;
the writer generates geometry declarations for the output encoding.

An explicit feature ID is stored as a named column and its role is recorded
in `gometry:feature_id` schema metadata. `columns=` selects properties while
retaining the active geometry and ID role. Pass `id_column=None` when reading
to treat that column as an ordinary property instead.

Keep PyArrow's default `store_schema=True`. GeoParquet export rejects
`store_schema=False` because it removes the metadata, and rejects
`flavor="spark"` if it would rewrite column names behind those declarations.

Each read opens one Parquet file, not a dataset directory. `filters=` accepts
PyArrow Parquet predicates or a compute expression. You can filter on fields
omitted from `columns=`. Named predicates let the reader project only the
required columns; a compute expression may require reading all columns. If
you supply a seekable binary stream, the reader leaves it open and does not
prefetch by default.

If you inspect an in-memory file directly with PyArrow, use
`with pq.ParquetFile(stream) as file:` and `file.read(use_threads=False)`
in short-lived scripts. A threaded read can finish before its workers
release the Python stream. `gm.from_geoparquet` reads batches from the
open file instead of launching a dataset scan.

`to_geoparquet(attributes=...)` treats all supplied columns as properties.
Names must be unique. A projected `pyarrow.Table` can retain an ID declaration
after the ID column is gone, so the writer ignores that declaration. Write
`Features` to preserve the ID role. Some Arrow columns can be written but not
read back as `Features` properties, such as unknown extension values.

The writer stores the typed values rather than the Arrow dictionary for
durations, time-zone-aware timestamps and dictionaries with null labels.
This preserves units, named zones and missing values even inside structs,
lists and maps. String categories with missing indices but no null labels
still pass through as dictionaries.

Map keys cannot be null. If a dictionary key refers to a null label, the
writer trims the column to the selected rows before checking again. It
rejects any remaining null keys, even those hidden under a nested null
struct, because PyArrow can abort when decoding them.

PyArrow can abort when a list or map contains dictionary-backed extension
values and a batch has no child values. Gometry raises `ArrowNotImplementedError`
before reading such a column. Exclude it with `columns=` and use named
predicates on other fields. Ordinary dictionary values inside lists and
top-level dictionary-backed WKB remain supported.

### Read GeoParquet in pages

Use `from_geoparquet(..., stream=True)` when the selected rows need not all
fit in memory. Pass the pages directly to `to_geojson(..., stream=True)` to
write one FeatureCollection without assembling the whole document. Close the
reader if the destination fails or you stop early. An open file you supplied
remains yours. The example uses WGS 84 point coordinates with Planar edges;
the GeoJSON writer does not reproject other frames.

```python exec="on" source="block" result="text"
from contextlib import closing
from io import BytesIO
from tempfile import TemporaryFile

import gometry as gm

source = BytesIO()
gm.Features([gm.Point(21, 52, space=gm.Space(crs=4326))]).to_geoparquet(source)
with closing(gm.from_geoparquet(source, stream=True)) as pages, TemporaryFile() as output:
    output.writelines(gm.to_geojson(pages, stream=True))
    print(output.tell() > 0)
```

`batch_size` limits input rows per page, not bytes. A single geometry, property
or Parquet dictionary can still be large. Row groups retain their requested
order and repetitions, and a bbox filter still tests exact intersection. An
opaque Arrow filter expression may require reading unselected columns; select
explicit fields in a Parquet predicate list when possible. A selection with
no matches produces one empty `Features` page with its schema and Space.

### Write typed point pages to one GeoParquet file

If your producer already declares its columns and coordinate system, you can
append one page at a time with PyArrow's `ParquetWriter`. Declare nullable
columns before the first page: a column that starts with nulls may contain
text later. This example writes planar EPSG:4326 points as plain WKB, without
promising a whole-file bounding box or a covering index. It does not transform
coordinates. Do not reuse the declaration for pages in a different Space.

```python exec="on" source="block" result="text"
import json
from tempfile import TemporaryFile

import gometry as gm
import pyarrow as pa
import pyarrow.parquet as pq

space = gm.Space(crs=4326)
geo = {"version": "1.1.0", "primary_column": "location", "columns": {
    "location": {"encoding": "WKB", "geometry_types": ["Point"],
                 "crs": gm.CRS(4326).to_projjson(as_dict=True)}
}}
schema = pa.schema([("location", pa.binary()), ("mobile", pa.string())],
                   metadata={b"geo": json.dumps(geo).encode("utf-8")})

# Each item is one page from the producer: XY columns and aligned attributes.
pages = [([21.0], [52.0], [None]), ([22.0], [52.5], ["example contact"])]
with TemporaryFile() as output:
    with pq.ParquetWriter(output, schema) as writer:
        for x, y, mobile in pages:
            points = gm.points(x, y, space=space)
            wkb = points.to_arrow(encoding="wkb").storage
            writer.write_batch(pa.RecordBatch.from_arrays(
                [wkb, pa.array(mobile, type=pa.string())], schema=schema))
    restored = gm.from_geoparquet(output)
    print(list(restored.column("mobile")))
```

This recipe fixes the geometry kind and attribute types; it is not schema
inference for arbitrary pages. A source error can leave a partial output.
For an existing local destination, write a temporary file in the same
directory and replace the destination only after the writer closes successfully.

### Encodings

The default is WKB with GeoParquet 1.1 metadata.
Choose `encoding='geoarrow'` for separated coordinates in a homogeneous
GeoParquet 1.1 column, or `encoding='geometry'` for native Parquet `GEOMETRY`
with GeoParquet 2.0 metadata. Native geometry preserves XY, XYZ, XYM and XYZM;
the 1.1 encodings support XY and XYZ and reject M rather than silently dropping
it. Every encoding retains the column's supported Planar or Spherical edge
model. Native Parquet `GEOGRAPHY` selects Spherical Space; incompatible
explicit edge metadata is rejected.

### Spatial reads

The 1.1 writer includes a per-row bbox covering; native geometry uses Parquet's
row-group geospatial statistics.

Read a spatial subset with
`gm.from_geoparquet(path, bbox=(xmin, ymin, xmax, ymax))`. The rectangle uses the
selected column's CRS, includes boundary contact, and can cross the geographic
longitude seam. Coverings or statistics prune candidate reads, then exact
intersection refinement selects geometry and attributes together. Missing and
empty geometries do not match. Attribute `filters`, `columns` and `row_groups`
compose with the spatial selection; requested row-group order and repetitions
are retained. Geographic pruning uses conservative latitude bounds; native
coordinate statistics do not exclude potentially polar areal geometries.

### Streams and metadata

Native Parquet geometry can also be read without `geo` metadata. When several
geometry columns have no declared primary, select one with `geometry='name'`.
Native logical types, stored Arrow metadata and any GeoParquet declarations
must describe the same frame.

The GeoParquet reader and writer also accept binary streams, including
`io.BytesIO` and `pyarrow.NativeFile`. Readers require a seekable binary source;
writers require a writable binary sink. Both leave caller-owned streams open.
Text streams are unsupported.

## Arrow PyCapsules without pyarrow

`Geometry` and `GeometryArray` implement the Arrow PyCapsule protocol with no
optional dependency:

- `__arrow_c_schema__` → a capsule named `arrow_schema`
- `__arrow_c_array__` → a `(schema_capsule, array_capsule)` tuple named
  `arrow_schema` and `arrow_array`
- `__arrow_c_stream__` → a capsule named `arrow_array_stream`

Cell identity arrays also implement `__arrow_c_array__`. H3, S2, tile, H3 edge,
and H3 vertex IDs use `uint64`; geohash cells use UTF-8 tokens. `CellArray`
missing rows are Arrow nulls. These primitive columns do not carry the grid
kind: pass the known cell type to [`CellArray`][gometry.CellArray] when importing
IDs, or construct an [`H3EdgeArray`][gometry.H3EdgeArray] or
[`H3VertexArray`][gometry.H3VertexArray] from its IDs.

A consumer that implements the Arrow C Data Interface can import the GeoArrow
buffers straight from these capsules **without pyarrow installed**. Whether a
consumer preserves GeoArrow extension metadata is version- and adapter-specific;
see the [compatibility matrix](../about/compatibility.md) for deployed
integration details. Install `gometry[arrow]` for [`(...).to_arrow()`][gometry.Geometry.to_arrow] to return
a concrete pyarrow array or to ingest an older pyarrow-only object.

The tuple is the Arrow C Data Interface boundary; it is not a geometry result
that can be passed to [`from_arrow`][gometry.from_arrow] directly. A consumer receives the object
implementing `__arrow_c_array__`, calls it, and owns the two capsules for the
duration of the import.

```python exec="on" source="block" result="text"
import gometry as gm

values = gm.points([21.0, 22.0], [52.0, 52.5], space=gm.Space(crs=4326))
schema_capsule, array_capsule = values.__arrow_c_array__()
print('schema:', 'arrow_schema' in repr(schema_capsule))
print('array:', 'arrow_array' in repr(array_capsule))
```

## Cell IDs and geohash tokens

Install `gometry[arrow]` to use PyArrow with the cell-array protocol. Numeric
cell arrays become `uint64` columns; geohash cells become UTF-8 token columns.
Missing `CellArray` entries remain Arrow nulls.

```python exec="on" source="block" result="text"
import pyarrow as pa

import gometry as gm

cell = gm.H3Cell(13.4, 52.5, resolution=7)
cells = gm.CellArray([cell, None])
ids = pa.array(cells)
restored = gm.CellArray(ids.to_pylist(), type=gm.H3Cell)
tokens = pa.array(gm.CellArray([gm.GeohashCell('u33d')]))

print("ID column:", ids.type, ids.to_pylist())
print("restored grid:", restored.grid)
print("geohash tokens:", tokens.type, tokens.to_pylist())
```

Contiguous numeric arrays and slices retain their ID buffers through the Arrow
capsules. Gathered selections own a compact ID buffer, and geohash export
encodes token bytes. Arrow schema requests must match the exported primitive
type.

## Native packed layouts vs WKB fallback

Homogeneous **XY / XYZ / XYM / XYZM** point, multipoint, linestring,
multilinestring, polygon, and multipolygon arrays without explicit empty
multipart members use the native GeoArrow coordinate layout with separated
`x`/`y`/`z`/`m` children. gometry exports may
share immutable gometry-owned buffers with a consumer.

Import does not retain
shared views of foreign memory. PyArrow arrays, chunked arrays, tables, record
batches, and record batch readers are copied through PyArrow.
Other capsule providers use the dependency-free Arrow C interface; their
selected geometry buffers are copied before validation and decoding.

Mixed geometry types, mixed coordinate axes, and geometry
collections fall back to GeoArrow **WKB** encoding to retain their structure. The
PyArrow export path also uses WKB when explicit multipart member slots cannot
be represented by its selected native layout; the Arrow-C nested layout
retains explicit empty line and polygon slots.

### Arrow C capsule trust model

The [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html)
does not provide general buffer capacities. Providers must obey its exported
structures, pointer tables, readable spans, capsule names, and release-callback
rules; a provider that forges pointers or capacities is outside this boundary.
Native producers must keep exported memory valid and its addressed contents
quiescent until release; PyArrow objects must not be modified during
`from_arrow`. Once the copy is complete, later changes do not affect the
result; copying does not make concurrent writes safe.

gometry copies and validates imported geometry buffers, rejecting malformed
schemas, offsets, validity data, encodings, and non-finite coordinates.
Resource budgets and untrusted-input
limits are documented in [Security & untrusted input](../about/security.md).

## CRS as PROJJSON, epoch and exact identity as gometry extensions

The GeoArrow extension metadata writes the CRS as **PROJJSON** — GeoArrow's
recommended encoding and the one [GeoParquet](https://geoparquet.org/) 1.1
requires for its `crs` field. gometry also writes
`gometry:crs_definition`, a namespaced string containing the exact CRS
definition stored by the producer. Its readers restore that exact identity only
after verifying that it describes the standard PROJJSON CRS. External
standard-only metadata continues to use the CRS decoded from PROJJSON or an
authority string.

This extra identity field matters because a standardized CRS can remain
spatially equivalent while its stored representation changes. For example, an
`EPSG:4326` geometry may be represented by a PROJJSON object after an
interchange round trip; gometry's exact CRS equality distinguishes those
definitions. Third-party transformations that discard `gometry:crs_definition`
retain the standard CRS meaning but cannot preserve the producer's exact
definition spelling.

The **coordinate epoch** is **not** part of the GeoArrow extension-types
standard; gometry stores it as an additional JSON member in the same extension
metadata blob so it can survive a columnar round-trip when both sides are
gometry (or another reader that understands this extension). Other producers may
omit `epoch` entirely. WKB/EWKB and GeoJSON still cannot carry epoch — only this
gometry GeoArrow extension field and GeoParquet column metadata do.

## Requested C schemas

The Arrow C array and stream exporters accept a request matching their default
physical schema and reject a different layout. Some PyArrow `DataType` requests
carry only that physical schema and omit the GeoArrow extension metadata; those
exports use the requested physical type. Use `GeometryArray.to_arrow()` when the
result must itself remain a GeoArrow extension array with CRS and epoch metadata.

## Capsule consumers without pyarrow

Pass the gometry object to a consumer that supports the Arrow PyCapsule
protocol and GeoArrow. To import, pass the provider object to `from_arrow`.

gometry's [`to_polars()`][gometry.GeometryArray.to_polars] /
[`from_polars()`][gometry.from_polars] adapter instead uses a batched WKB/EWKB `Binary`
Series so it remains independent of PyArrow; that boundary is covered in
[DataFrames](dataframes.md). The lonboard adapter passes the geometry array, or
an Arrow-compatible table when attributes are supplied, through the direct
capsule route.

<a id="lonboard-maps-in-notebooks"></a>

See [Notebooks & visualization](visualization.md) for notebook previews and
interactive lonboard maps.

## See also

- [DataFrames](dataframes.md) — pandas / polars / GeoPandas storage boundaries.
- [Text & binary formats](text-formats.md) — WKB/EWKB for database boundaries.
- [NumPy arrays & coordinates](numpy.md) — extracting raw coordinate buffers.
- [Ecosystem & interoperability](index.md) — choosing an interchange boundary.
