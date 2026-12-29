# Changelog

[blurhash-rs](#blurhash-rs) · [githead](#githead) · [gometry](#gometry) ·
[gres](#gres) · [h2corn](#h2corn) · [httpx-secure](#httpx-secure) ·
[jinja2-htmlmin](#jinja2-htmlmin) · [lrucache-rs](#lrucache-rs) ·
[osm-shortlink](#osm-shortlink) · [polyline-rs](#polyline-rs) ·
[rjai](#rjai) · [sizestr](#sizestr) · [starlette-compress](#starlette-compress) ·
[totp-rs](#totp-rs) · [zid](#zid)

## blurhash-rs

### blurhash-rs 3.0.4

- `decode()` and `decode_rgb()` are faster for common 4×3 BlurHashes at the default `punch=1`.
- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### blurhash-rs 3.0.3

- Decoding rejects reserved size flags and out-of-range base colors. Pickling a decode error preserves the original BlurHash.
- `encode_rgb()` preserves `OverflowError` from a custom `__index__` and reports the 1–9 component limit even for very large integers.

### blurhash-rs 3.0.1

- The package is now dual-licensed under Apache 2.0 or MIT.
- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### blurhash-rs 3.0.0

- **Breaking:** Replace `blurhash_encode()` and `blurhash_decode()` with `encode()` and `decode()` for Pillow images.
- `encode_rgb()` and `decode_rgb()` are now public. They work with packed RGB bytes without importing Pillow, which remains an installation dependency. If you already call `decode_rgb()` directly, pass `punch` by keyword; it defaults to `1.0`.

### blurhash-rs 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- `BlurhashDecodeError` now inherits from `ValueError`.
- `punch` values between zero and one now reduce contrast instead of being treated as one. Use zero for a solid-color preview. Negative and nonfinite values now raise `BlurhashDecodeError`.
- Zero-sized images and dimensions that exceed the supported storage range now raise an error.

### blurhash-rs 1.1.0

- Decoding accepts surrounding whitespace and rejects out-of-range detail components. `BlurhashDecodeError` now reports why decoding failed and still retains the supplied hash.
- Added Windows x86-64 wheels for standard and free-threaded CPython 3.14.

### blurhash-rs 1.0.0

- Initial release: encode Pillow images or files as BlurHash placeholders and decode hashes into RGB Pillow previews.

## githead

### githead 2.0.3

- Fixed a `pip` error when unpacking source distributions. Wheel installs were unaffected.

### githead 2.0.2

- `githead()` now accepts tabs after `ref:`, raises `ValueError` for empty symbolic references, and rejects a `HEAD` symlink that resolves outside the Git metadata directory.
- `HEAD` and loose references are read as UTF-8 rather than using the system locale.

### githead 2.0.1

- Maintenance release. No change to how `githead()` resolves symbolic or detached `HEAD`.

### githead 2.0.0

- **Breaking:** Requires Python 3.11 or later. Keep githead 1.2.2 on Python 3.9 or 3.10.

### githead 1.2.2

- Changed the license from the Unlicense to Zero-Clause BSD (0BSD).

### githead 1.2.1

- Source builds use Hatchling instead of setuptools. If you supply build dependencies yourself, install `hatchling`.

### githead 1.2.0

- **Breaking:** If you pass the Git directory by keyword, rename `dir_=` to `git_dir=`. Positional calls still work.
- githead no longer needs a platform-specific wheel or Rust compiler to install.

### githead 1.1.0

- **Breaking:** Requires Python 3.9 or later. Keep githead 1.0.0 on Python 3.8.

### githead 1.0.0

- Read the current commit with `githead()`, including detached `HEAD` and loose branch references. Pass a Git metadata directory to read a different checkout.

## gometry

### gometry 4.0.0

- **Breaking: recheck measurement units.** `require()` now reads GeoJSON text and bytes as CRS84 by default. A line from (0, 0) to (1, 0) measures about 111,319 meters instead of 1. For unreferenced XY, use `require(data, space=gm.Space())` or `from_geojson(data, crs=None)`. `require(data, crs=None)` does not opt out.
- **Breaking:** `from_geojson()` accepts documents and mappings, not `__geo_interface__` providers or native geometries. Use `from_geo_interface()` for literal coordinates, including projected data and pixels. Pass Shapely objects directly to preserve SRIDs and distinguish M from Z.
- **Check Arrow row access.** Non-null dates, times, timestamps and durations now return `ArrowValue`. Use `.value` for the count in the original unit or `.as_py()` for an exact Python conversion. [Arrow readers](gometry/docs/ecosystem/arrow.md) reject conflicting geometry declarations across batches and unsupported extension types.
- Build feature tables with `Features.from_rows()` or pass aligned Arrow columns to `Features.from_columns()`. Choose `geometry=` and `id_column=` on GeoParquet export to avoid property name collisions. [DataFrame exports](gometry/docs/ecosystem/dataframes.md) accept an explicit pandas index and distinguish numeric NaN from missing values.
- `SpatialIndex.nearest(..., ties=True)` now finds ties it could miss, including reversed road segments. `exclusive=True` excludes structurally equal geometries, not their reversals. Choose a direction explicitly when routing.
- When comparing area reports, use the same [repair policy](gometry/docs/guide/validation.md) before overlay. `make_valid()` applies odd winding (`linework`, the default) or nonzero winding (`structure`) to each ring separately. Both methods union repaired polygon members.
- Use `Geometry.index_windows` and `GeometryArray.total_index_windows` to [skip unrelated pages](gometry/docs/guide/indexing.md) without losing matches at ±180°. Test the actual predicate on the remaining rows.
- Fixed projected paths crossing the antimeridian, geographic bounds near the poles and missed grid contacts at cell boundaries. Rhumb routes from a pole now follow the destination meridian.
- Large Voronoi diagrams can now complete under the default work limit where redundant checks previously exhausted it.

### gometry 3.0.0

- **Check code that unpacks `coords.to_nested()`.** Empty multipart members now keep their positions: `()` for a point and `[]` for a line or polygon. Iterate `coords` for vertices only, or call `remove_empty_parts()` to prune empty members recursively before export. Missing array rows stay `None`.
- **Coordinate slices have narrower types.** `coords.select('XY')[:]` gives `list[tuple[float, float]]`. If a type checker rejects an older `list[tuple[float | None, ...]]` annotation, use `Sequence` for read-only access or assign `list(coords)` to the annotated list before appending other values.
- If you use `gres[postgis]`, upgrade Gres to 2.0.1 or later alongside Gometry. The extra in Gres 2.0.0 requires `gometry<3`.
- **Recheck results from custom Web Mercator WKT2 definitions.** A familiar CRS name could override an explicit conversion, silently dropping offsets. Recompute affected coordinates from the original definition and source data.
- `CRS.to_epsg()` and `identify()` recognize more WKT definitions rounded by GDAL or PROJ. Even a confidence score of 100 does not establish equivalence. Use `same_as()` to compare definitions.
- Import projected or local coordinates directly from a mapping or `__geo_interface__` provider with `from_geo_interface()`. Use `from_geojson()` for GeoJSON features and their properties.
- For uncut footprints known to cover less than a hemisphere, `with_space(..., interior="smaller")` selects the smaller side regardless of ring direction. The default still follows the left side.
- Converting spherical polygons to planar longitude and latitude with `to_space()` now closes both sides of the antimeridian cut, including holes and polar caps.
- Ellipsoidal area measurements are more accurate for long, narrow polygons where subtracting large areas could obscure the result.

### gometry 2.3.1

- **Check MLT v2 caches from other writers.** A mismatched reader can silently return incorrect feature IDs or vertex measures. This release reads the interleaved FastPFOR layout used by `mlt-core` 0.28. Gometry’s own `to_mlt()` does not use FastPFOR.
- Check the [MLT cache upgrade guide](gometry/docs/ecosystem/vector-tiles.md#upgrading-an-mlt-cache) even if decoding succeeds. Rebuild affected results from source. If tiles are your only copy, keep them and recover the data with the original reader.
- On a Warsaw road tile with nested properties and 1,069 features, decoding to raw tile coordinates took 62% less time and encoding took 26% less time than in 2.3.0.
- MLT v1 tiles with mismatched geometry, ID or property counts now raise an error instead of returning misaligned features.

### gometry 2.3.0

- Fixed a hang when intersecting polygons on a fixed grid. `snap_to_grid(repair=True)` also handles valid polygons that previously failed during repair.
- Spherical geostationary projections now reject points on the far side of Earth instead of placing them on the visible disc. Read geostationary CRS definitions from CF metadata and test pixel visibility with `CRS.geostationary_footprint(x, y)` using two 1D axes.
- `crs_transform()` and `crs_apply()` preserve multidimensional NumPy shapes and broadcast scalars. Set `domain_errors="mask"` to get a validity mask and NaNs for projection misses. Invalid inputs and missing required grids still raise errors.
- For failed transforms, inspect `code` and `coordinate_index` on `TransformError` instead of parsing the message. Geometry array errors report the logical row when known.
- `triangle_mesh()` returns vertices and triangle indices directly, without duplicate closing vertices. The default method handles holes with constrained triangulation, including courtyards that touch the outer ring.
- Use `round_corners(max_displacement=..., fixed_vertices=...)` to smooth bends without moving junctions. `tolerance` controls curve approximation separately.
- `CRS.same_as(..., mode="equivalent")` compares CRS meaning without ignoring axis order. Traditional PROJ strings can now identify a CRS without an explicit `+type=crs`.
- Each of the 64 wheels is 2.1–4.5% smaller than its 2.2.2 counterpart. The source archive shrank from 26.2 MB to 21.0 MB.

### gometry 2.2.2

- `pluscode_encode()` and `osm_shortlink_encode()` now use the Z coordinate when converting geocentric points to longitude and latitude. Supply a physical Z value for geocentric inputs.
- Grid constructors now wrap longitude consistently whether you pass a point, a geometry array, an iterator, or coordinate columns. For example, 540° and −180° select the same cell.
- Arrow feature imports use each geometry column’s own coordinate frame instead of assuming all geometry columns share one.
- Errors in a later batch during MVT preparation or encoding now name the feature’s position across the whole input, not just its batch.

### gometry 2.2.1

- Pass a chunked Arrow binary array or Arrow C stream directly to `from_wkb()`. Missing rows and order are preserved, and conflicting SRIDs are rejected across batches. Use `from_arrow()` for GeoArrow extension columns so their metadata is retained.
- `from_mlt()` rejects `tile=` and `frame=` when placing a layer would discard named vertex or triangle measures. Omit placement to keep the measures in an `MLTLayer`.
- Gometry reads a foreign object’s `__geo_interface__` only once per import, so a descriptor that cannot be read twice works with `from_geojson()`, `GeometryArray`, `SpatialIndex`, and `require()`.
- An exhausted `SpatialIndex` iterator stays exhausted after the index changes. Mutating the index still invalidates an iterator that has not finished.

### gometry 2.1.1

- Fixed a `ty` type-checking failure for CRS inputs that expose a `.crs` or `.srs` property, including nested holders. Runtime CRS handling is unchanged.

### gometry 2.1.0

- **Treat pickles as release-specific.** Keep the version that wrote your trusted pickles available until you have migrated the data.
- `from_wkb()` rejects fixed-width NumPy byte and void arrays (`S` and `V`), which can obscure trailing NUL bytes. Use the original WKB or EWKB bytes in a list or an array with `dtype=object`.
- GeoJSON imports and exports reject non-JSON property values and identify the offending feature and property. Convert values such as `Decimal`, dates and bytes explicitly.
- Read MapLibre Tile v1 and v2 layers with `from_mlt()`, and write the experimental v2 format with `to_mlt()`. Use `MLTLayer` to retain tile-local meshes and named vertex or triangle measures. Keep caches tied to the writer’s v2 layout.
- Write a GeoJSON FeatureCollection to a binary stream with `to_geojson(..., stream=True)`, or read one GeoParquet file in bounded row batches with `from_geoparquet(..., stream=True, batch_size=...)`.
- Computed NumPy results, such as predicate arrays and group counts, are now writable. Views that borrow coordinates from a geometry remain read-only.
- Feature exports to Arrow, pandas, and Polars preserve large integers instead of rounding them through floating point when a column contains missing values.

### gometry 2.0.0

- **Migrate geometry pickles before upgrading.** This release cannot open 1.0.0 geometry or geometry-array pickles. Open trusted pickles with 1.0.0 and export the geometry, retaining its CRS and epoch separately.
- **Breaking:** Move constructor arguments `crs=` and `epoch=` into `space=Space(...)`. The default model is planar even for a geographic CRS. To retain the old longitude/latitude edge interpretation, use `Space(crs=4326, model="chart")` for WGS 84, including when restoring saved data.
- **Breaking:** Replace `geom.repair()` with `geom.make_valid()`, `Groups` with `ListArray`, and grid-specific functions such as `h3_union(a, b)` with `CellArray` methods such as `a.union(b)`.
- **Breaking:** Replace `to_feature()` and `to_feature_collection()` with `Feature` and `Features`. Use `.__geo_interface__` for a GeoJSON mapping or `.to_geojson()` for text.
- **Breaking:** Replace `to_wkb(include_srid=True)` with `to_wkb(srid="auto")`, or pass an explicit SRID and mapping. Use `to_wkb_column()` for packed columns and `convention="postgis_geography"` for spherical PostGIS geography.
- Use `with_space()` to assign a new interpretation without moving coordinates, `to_space()` to transform the shape, or `to_space_vertices()` to transform just the vertices and reconnect them.
- Choose `model="spherical"` for great-circle arcs, predicates and overlays without first projecting to a plane. You can choose a measurement metric separately from the edge model.
- Read and write circular curves and surface types such as `CurvePolygon`, `Triangle`, and `TIN` without flattening them to linear geometry in WKT or WKB.
- Use immutable `Features` snapshots to select or transform geometries without losing alignment with their properties and IDs. Exchange feature batches with Arrow through `from_arrow_batches()`.
- Read and write Mapbox Vector Tiles with `from_mvt()` and `to_mvt()`. Index features once with `MVTSource` and use `mvt_tiles()` to generate tiles across a zoom range.
- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### gometry 1.0.0

- First release of Gometry, a Python geometry engine with scalar and batched predicates, overlays, measurements, and CRS transformations. Wheels do not require system GEOS, GDAL, or PROJ.
- Exchange data with NumPy and GeoArrow, or read and write WKT, WKB, EWKB, and GeoJSON.
- Index geometries for spatial queries and map locations or geometry coverage to H3, S2, geohash, and XYZ cells.

## gres

### gres 3.1.0

- **Check past Arrow imports for duplicates.** When inferring columns from an iterator that restarts on `iter()`, `copy_from_arrow()` could write the first batch twice. It now reads each batch once.
- `stream()` now raises `RuntimeError` instead of silently ending a loop when a row converter raises `StopAsyncIteration` in async code or `StopIteration` in sync code.
- Share settings across connections and pools with `ConnectionConfig`. Use [`configure=`](gres/docs/guide/pools.md#set-up-each-session) to run setup SQL such as `SET ROLE` before lending a session.
- Use [`SyncConnection` or `SyncPool`](gres/docs/guide/connections.md#synchronous-api) in blocking code. SQLAlchemy’s `create_engine()` and `create_async_engine()` now both accept `postgresql+gres://`.
- Check [`error.database_unavailable`](gres/docs/guide/errors.md#http-503-for-database-failures) to distinguish connection loss or pool exhaustion from query errors. It doesn’t tell you whether a write is safe to retry.
- PostGIS queries now pick up newly registered SRIDs specified by `SpatialParameter` or a typed geometry column without calling `invalidate_types()`.
- Native extensions reading `Vector`, `HalfVector`, `PgPath` or `PgPolygon` now get `IndexError` instead of the wrong element for out-of-range negative indices.

### gres 3.0.0

- **Check writes:** Some `RETURNING` conversions no longer block execution. `INSERT … RETURNING 4` with `row=scalar(complex | float)` now runs and returns `4.0`. `RETURNING 'oops'::bytea` with `row=scalar(int)` can commit despite `errors.DecodingError`. Let the error escape `transaction()` to roll back.
- **Check writes:** Direct queries, prepared calls, `execute_many()` and row COPY now unpack text, bytes, bytearrays and Gres sequences such as `BitString` as [positional rows](gres/docs/guide/queries.md#parameter-binding). Direct queries now unpack `memoryview` too. `'US'` supplies two fields; use `('US',)` for one.
- **Check writes:** A [prepared positional `Query`](gres/docs/guide/queries.md#prepared-statements) now runs with its bound values when you omit `params` or pass `None`. To override them, pass all outer data values in `$n` order, skipping identifiers and SQL fragments.
- **Check writes:** Gres fixed skipped conversions and swapped composite fields. Check earlier parameter writes and row COPY if an `Adapter` encoder, a `CompositeBinding` or its encoder can be falsy.
- **Breaking:** [Typed columns](gres/docs/guide/queries.md#column-conversions) now use Python constructors for built-in conversions. For `bool`, text `'off'` becomes `True` instead of `False`. Use `::boolean` in SQL. Select `bytea` for `bytes`: `bytes(n)` allocates `n` zero bytes.
- **Breaking:** Converting `float` to `Decimal` now preserves the exact binary value. Select `numeric` for exact amounts. With `InvalidOperation` disabled, malformed text can produce `NaN`. Converting text or `numeric` to `float` can now yield infinity or zero instead of raising.
- **Breaking:** Unions keep matches, then widen to the nearest requested type along `int → float → complex`. `4.5::float8` with `scalar(int | str)` now raises `errors.DecodingError` instead of returning `4`. Use `scalar(int)` to truncate.
- **Breaking:** Gres now wraps `ArithmeticError` from column constructors in `errors.DecodingError`; inspect `__cause__`.
- **Breaking:** Dataclass, `NamedTuple` and `TypedDict` fields now use [generic type arguments](gres/docs/guide/queries.md#models-and-type-aliases). With `Box[int]`, `quantity: T` can return `7` instead of `'7'`.
- **Breaking (typing):** `scalar(list)` and `scalar(dict)` now infer `list[object]` and `dict[object, object]`. Specify element types for narrower results.
- **Breaking:** Pass explicit `columns` as a list or tuple to `insert()`, `copy_from_rows()` and `copy_from_arrow()`: `columns=['id']`, not `columns='id'`.
- **Breaking:** `values()` now matches named tuples by name and requires sequences for positional rows. Use `tuple(row)` for positional order. `Query` and `values()` now read sequences by index, not iteration order. SQL helpers honor overridden mapping lookups.
- **Breaking:** Prepared calls and `execute_many()` now reject keys that supplied SQL structure instead of silently using the original table. To change `$table`, bind a new query before preparing it. Remove unused positional arguments from nested and prepared queries.
- **Breaking:** Raw `SAVEPOINT` and `RELEASE` inside `transaction()` now close the session. Nest `transaction()` blocks instead. After `await tx.rollback()`, `tx` and its prepared statements can no longer write outside the transaction.
- **Breaking:** `copy_from_arrow()` now reserves the destination connection during column inference and counts that time against the timeout. Use a separate source connection. Zero-field schemas now raise `ValueError`.
- Fixed partial commits when an `execute_many()` or [COPY](gres/docs/guide/bulk.md#copy-input-and-output) producer caught cancellation and returned while Gres was waiting for input.
- Fixed cases where Gres ignored falsy column adapters or returned the wrong type with a custom `Decoding` subclass.
- In managed transactions, [`errors.TimeoutError.transaction_aborted`](gres/docs/guide/errors.md#retry-safety) now reports when an interrupted batch requires rollback. `False` doesn’t rule out execution.
- `stream()` and `stream_arrow()` now raise a timeout instead of yielding results converted past the deadline.
- Fixed transaction leaks and pools exceeding `max_size` when an asyncio task factory refused cleanup.
- Fetching large JSONB lists and PostgreSQL arrays of JSON documents uses less client CPU than in 2.0.1.

### gres 2.0.1

- `gres[postgis]` now installs alongside Gometry 3 and still supports Gometry 2. The SQLAlchemy and OpenTelemetry extras also keep their minimum versions without blocking newer releases.
- Fixed a false “no unique database SRID” error when a local `spatial_ref_sys` entry matches a geometry’s CRS but a rounded definition also suggests a different EPSG code. Query parameters and GeoArrow COPY now check equivalence before choosing the SRID.

### gres 2.0.0

- **Breaking:** Typed fields now convert like `scalar(T)` and enforce `Literal` choices. For example, requesting `int` for `2.7` returns `2`.
- **Check numeric precision.** `scalar(float)` and `float` fields round to the nearest double instead of rejecting a loss of precision. Keep `Decimal` for exact PostgreSQL `numeric` results and `int` for large integers.
- **Check writes before retrying.** A `RETURNING` conversion can fail after a write has run (`dispatch_state="possibly_sent"`). To roll back on a decoding error, let the exception leave the transaction block.
- Decode PostgreSQL named composites and arrays of composites directly into nested dataclasses.
- GeoArrow streams can infer a column’s coordinate system from later batches when the first batch contains only nulls.
- Pool timeouts now distinguish waiting for a slot (`pool_wait`) from opening a connection (`connect`). Cleanup no longer hides the original exception if closing also fails.
- When installing from a source distribution, rustup now selects Rust nightly from the archive root even if your default toolchain is stable.

### gres 1.1.3

- On Python 3.14 and later, `Query()` raises `TypeError` instead of ignoring separate parameters supplied with a t-string. Interpolate the values in the template or pass SQL text with placeholders and a separate parameter bundle.
- Type checkers accept `EwkbGeometry` and `EwkbGeography` as buffers. `Array.to_list()` also preserves the declared element type.

### gres 1.1.0

- **Rebuild cached queries.** This release cannot load `Query` objects pickled by 1.0.0.
- **Check typed rows.** Annotate nullable fields as `T | None`. Typed tuple, dictionary and named rows now reject unexpected `NULL` values. Dataclass constructors can take keyword-only fields and `InitVar` values from columns.
- `scalar(float)` rejects conversions that would silently lose precision. Cast in SQL if rounding is intentional.
- OpenTelemetry spans can now include SQL text for statements without parameters. If SQL literals or comments contain sensitive data, set `trace_query_text=False` to keep summaries without the text.
- Use `fetch_arrow()` for a single Arrow table that can outlive the session, or `stream_arrow()` for batches.
- Use `scalar(EwkbGeometry)` or `scalar(EwkbGeography)` to fetch exact PostGIS bytes for one query without changing the connection’s default decoding policy.
- Array parameters and typed COPY rows accept mixed lists and tuples for rectangular arrays. Use `Array` to make the shape explicit when a tuple can also represent one element.
- Bind temporary enums and composites with `Identifier("pg_temp", name)`. Create and use a temporary type on the same connection lease.
- An idle `pool.connection()` block can exit before reset finishes. Resetting connections still count toward `max_size`; the pool retires a connection if reset fails.
- If PostgreSQL terminates an idle session, `SessionTerminatedError` preserves its SQLSTATE. An idle transaction terminated before commit reports `tx.outcome == "rolled_back"`.
- If an input or encoding error interrupts `execute_many()` after some writes, catching it does not prevent rollback. Use a nested transaction to isolate the batch. JSONB writes with Python lists or dictionaries can now be pipelined.
- COPY errors identify the failing row and, when available, the column. For raw `copy_in()`, pass an iterable of buffers such as `[data]`, not a single bytes object.
- PostgreSQL geometry values support positional pattern matching and `copy.replace()`. For example, unpack a `PgPoint` into `x, y`. pgvector values are now hashable.

### gres 1.0.0

- First release of Gres, an async PostgreSQL and PostGIS driver for CPython 3.11 or later. Fetch typed scalar, tuple or dataclass results and preserve PostgreSQL-specific values such as array bounds and infinite dates.
- Stream Arrow results, bulk-load Python rows or Arrow data with binary COPY, and read PostGIS values as gometry objects, GeoArrow columns or exact EWKB.
- Use connection pools, PgBouncer transaction mode, `LISTEN`/`NOTIFY`, OpenTelemetry or the async `postgresql+gres` SQLAlchemy dialect. TCP connections verify the server certificate and hostname by default.

## h2corn

### h2corn 8.0.0

- **Breaking:** Rename `timeout_h2_response_stall` to `timeout_response_stall` in `Config`, `RequestPolicy` and TOML. Use `--timeout-response-stall` or `H2CORN_TIMEOUT_RESPONSE_STALL`. The 60-second default now covers stalled HTTP/1 writes too. HTTP/2 socket progress restarts `timeout_h2_write`.
- **Breaking:** On POSIX, `run()` now raises `SystemExit(1)` instead of `RuntimeError` after logging a fatal worker failure. Catch `SystemExit` in custom launchers. This does not affect embedded `Server` instances.
- **Breaking:** `h2_initial_stream_window_size` now defaults to `None`. HTTP/2 uploads start with a 256 KiB window that can grow to 8 MiB on the first body read. Set `8388608` to keep the previous fixed window and avoid an extra round trip on large uploads.
- **Breaking:** With `lifespan="auto"`, allow `extensions` on the original scope after receiving `lifespan.startup`. Check there for `h2corn.drain` and `h2corn.http.static`. Static hits bypass authentication and middleware. If h2corn skips lifespan, requests no longer inherit partial startup state.
- **Breaking:** Requests on queued connections can now start after `Server.shutdown()`. Keep resources available until `wait_closed()` completes.
- Once h2corn writes the full response to the socket, a disconnect no longer cancels application cleanup. Set a deadline for cleanup that could hang.
- `pathsend` and `zerocopysend` transfers over 128 KiB now wait for socket writes. You can delete or replace a file after `pathsend` returns.
- HTTP/2 clients can wait for `100 Continue` before uploading. Busy HTTP/1.1 servers can return `503` before inviting the upload.
- `asyncio.create_task()` now accepts `receive()` and `send()` even when they complete immediately. Cancelling a pending `receive()` leaves the body for the next read.
- Access logs mask the values of common query parameters such as `token`, `key` and `code`. Applications still receive the original query.

### h2corn 7.0.0

- **Breaking:** Replace standalone `h2corn.serve(app, config)` with `h2corn.run(app, config)`. For factories, use `run(factory=create_app, config=config)`.
- **Breaking:** Replace `Server(create_app, config, factory=True)` with `Server(factory=create_app, config=config)`. Read the factory from `server.factory`, not `server.app`. Both are read-only.
- **Breaking:** Replace `Config(host="127.0.0.1", port=9000)` with `Config(bind="127.0.0.1:9000")`. Change a single TCP listener’s port with `cfg = cfg.with_tcp(port=9000)`.
- **Breaking:** Nonempty `root_path` must start with `/`. h2corn strips trailing slashes, treats `/` as no mount and ignores relative `X-Forwarded-Prefix` values.
- **Breaking:** On POSIX, catch `RuntimeError` instead of `SystemExit` for fatal supervisor errors. Worker import and factory failures now stop initial startup or abort a [rolling replacement](h2corn/docs/guide/operations.md#startup-failures) without retrying.
- For POSIX code reloads on `SIGHUP`, use `run("shop:app")` or `run(factory="shop:create_app")` without importing the app in the parent.
- `Config.load()` combines TOML with `H2CORN_*` server settings. The CLI now accepts related options across sources, such as `max_requests_jitter` in TOML and `--max-requests` on the command line.
- Use `--stripped-prefix` or the `stripped-prefix` forwarded field to [restore a prefix removed by a proxy](h2corn/docs/guide/proxy.md#mount-paths) to `path` and `root_path`.
- Forwarded clients no longer inherit the proxy’s port. Missing ports become `0` in ASGI and are omitted from access logs. Forwarded `wss` now gives HTTP requests `https` and WebSockets `wss`.
- PROXY protocol now rejects empty `trusted_peers` at configuration time instead of refusing every connection.
- In `auto` mode, h2corn can now skip lifespan if the app raises before returning an awaitable. Set `lifespan="on"` to require startup.
- Supervised workers shut down lifespans concurrently across loops. After startup fails, all loops share one `timeout_lifespan_shutdown` window for cleanup.
- With `timeout_graceful_shutdown=0`, embedded `serve()` no longer waits indefinitely after `shutdown()`. It raises `RuntimeError` if requests outlive cancellation cleanup.
- Fixed startup and shutdown hangs when asyncio hooks read `server.addresses`.

### h2corn 6.0.0

- **Breaking:** With `lifespan="on"`, startup scopes now include `extensions`. If your app validates scope keys, allow this key and read capabilities with `scope.get("extensions", {})`. The default `auto` mode still omits it from lifespan scopes.
- **Check lifespan failures.** If the lifespan task raises, is cancelled or reports failure after startup, the worker now drains and stops, even in `auto` mode. The supervisor replaces a failed serving worker. Embedded `Server.serve()` raises `RuntimeError`.
- HTTP/1.1 WebSocket writes now time out after the ping interval plus the Pong timeout without progress (90 seconds by default). Setting either to `None` disables this write limit. On HTTP/2 a missed Pong ends only that stream.
- Use `--no-h2-extended-connect` to keep WebSockets on HTTP/1.1 without disabling ordinary HTTP/2 requests. Leave HTTP/1.1 enabled and configure the browser-facing proxy accordingly.
- With `lifespan="on"`, `h2corn.drain` lets long-running requests wind down as soon as graceful draining starts, before `lifespan.shutdown`.
- `h2corn.http.static` serves constant GET responses, including precompressed variants, registered during required startup. **Hits bypass application authentication and middleware.** Register only public content and keep a normal route for misses.
- Send a range of immutable `bytes` with `h2corn.http.bytespan` without making a Python slice. Each queued range retains the whole backing object.
- `h2corn.websocket.utf8` exchanges validated UTF-8 bytes as WebSocket text, not binary messages. [Check each callback](h2corn/docs/asgi.md#websocket-text-as-utf-8-bytes) before using it so middleware still runs.
- Send-only and receive-only WebSocket apps can release the unused callback. Queued replies are preserved, and a normal local close now waits briefly for the peer’s reply.
- Fixed WebSocket reads that could hang during a handshake or streamed denial when the client disconnected. Cancelling a later read no longer hides a disconnect from an earlier reader.
- Short HTTP/2 replies can make progress alongside stalled downloads and WebSockets. Buffered WebSocket fragments no longer wait for another network read.
- HTTP/2 apps can send `103 Early Hints` before `http.response.start`. Application failures before final headers are committed return an empty `500`, including for `HEAD`.
- A request’s last nonempty body event can now signal EOF. Check `more_body` rather than waiting for an empty event.
- `zerocopysend` checks the declared `Content-Length` even for a single file segment, so a file that shrinks cannot silently produce a shorter range.
- For direct TLS, each HTTP or WebSocket scope gets its own `tls` dictionary. Changes no longer leak to other requests on the same connection.

### h2corn 5.1.0

- Use `await server.wait_closed()` before reusing an embedded server. A shutdown timeout can return control before all resources have been released.
- `trusted_peers` now accepts IPv4 networks written with dotted netmasks and rejects scoped IPv6 addresses that cannot match a peer.
- Chunked HTTP/1.1 uploads deliver available bytes without waiting for another read. Read any request data you need before the final `send()` succeeds; subsequent `receive()` calls return `http.disconnect`.
- `HEAD` and `304` responses no longer report an unknown length as zero. `pathsend` now uses the measured file size even for these responses and for responses with trailers.
- HTTP/2 WebSocket tunnels no longer inherit HTTP request-body limits. Closing or denying a WebSocket wakes pending readers after queued messages are delivered.

### h2corn 5.0.2

- With `lifespan="on"`, startup now fails if the app cancels itself or sends an unrelated event before receiving `lifespan.startup`. `lifespan="auto"` still falls back for apps without lifespan support.
- Middleware changes to `scope["asgi"]` no longer leak into other requests. Parameterless ASGI extension metadata is now read-only; put custom keys in the outer `scope["extensions"]` mapping instead.
- Startup cleanup no longer hangs if a worker ignores termination. Configuration now rejects `max_requests` plus `max_requests_jitter` values that exceed the unsigned 64-bit limit.
- Request paths now preserve valid percent-decoded characters when a different escape decodes to invalid UTF-8.

### h2corn 5.0.0

- **Breaking:** Rename `ca_certs` to `cafile`, `limit_request_line` to `limit_request_line_size` and `max_request_body_size` to `limit_request_body_size`. Update CLI flags, environment variables and request policies too. Replace `--header` with `--response-header`.
- **Check configuration before restarting.** Do not combine `H2CORN_BIND` with `H2CORN_HOST` or `H2CORN_PORT`. If `trusted_peers` lists specific peers, remove `*` from the list; it means every peer and cannot be combined with restrictions.
- CLI lists replace inherited lists rather than appending to them. Use `--unset` or `H2CORN_UNSET` to clear inherited paths and process identities instead of passing empty strings. `--check-config` now validates process identities as well as TLS material.
- Set application import options with `H2CORN_FACTORY`, `H2CORN_APP_DIR`, and `H2CORN_ENV_FILE`. A request policy accepts `"none"` to disable a limit explicitly; omit the field to inherit the global setting.
- A lifespan startup failure now stops initial startup instead of repeatedly restarting workers. A failed rolling replacement leaves existing workers serving; send `SIGHUP` to retry once the app is fixed.
- A blocked stderr pipe no longer stalls requests or shutdown. When output cannot keep up, h2corn may drop access log records and reports the loss when output resumes.
- HTTP/1 apps can receive `http.disconnect` when a client leaves after uploading the request. When closing HTTP/1 or HTTP/2 connections, h2corn gives the peer a chance to receive the final response or control frame even if it is still sending.

### h2corn 4.0.0

- **Breaking:** Rename `h2_timeout_response_stall` and `h2_timeout_write` to `timeout_h2_response_stall` and `timeout_h2_write` in configuration, CLI flags and environment variables. Update the stall timeout in request policies too.
- **Breaking:** Import `ConnectionASGIVersions` instead of `HTTPASGIVersions` from `h2corn.types`.
- An ASGI `receive()` retained after a request has finished now returns `http.disconnect` even after the server’s event loop has stopped processing request events.
- h2corn is now available under either the Apache 2.0 or MIT license.
- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### h2corn 3.0.0

- **Breaking:** Import ASGI and configuration types such as `ASGIApp`, `HTTPScope`, and `ProxyProtocolMode` from `h2corn.types` instead of `h2corn`. Use `Server.is_draining` instead of `Server.releasing`; sends on a closed stream raise `h2corn.SendAfterCloseError`, an `OSError` subclass.
- **Breaking:** Rename `forwarded_allow_ips` to `trusted_peers`, `uds_permissions` to `unix_permissions`, `cert_reqs` to `client_cert_mode` and `pid` to `pidfile`. Update matching CLI flags and environment variables too.
- **Breaking:** Replace `max_concurrent_streams` with `h2_max_concurrent_streams` and `websocket_ping_timeout` with `timeout_websocket_ping`.
- **Breaking:** Disable optional settings such as `max_requests`, `limit_connections` and `timeout_keep_alive` with `None` in Python or `"none"` in configuration, not `0`. A graceful shutdown timeout of `0` still means no drain wait.
- Request policies can now specify only the fields they override. Omitted fields inherit global settings.
- Fixed truncated compressed WebSocket messages and hangs when lifespan shutdown timed out.
- HTTP/2 `TE` now accepts only `trailers`. `zerocopysend` rejects Linux `O_PATH` descriptors at `send()` instead of failing during transfer.
- Development reload no longer restarts just because a watched file was read. Stopping reload also reaps a worker that ignores `SIGTERM`.
- Abandoned ASGI receive calls no longer retain waiters or discard pending body bytes, and retained request callbacks no longer keep closed event loops alive.

### h2corn 2.0.0

- **Breaking:** Use `server_header="off"`, `"on"` (server name) or `"full"` (name and version) instead of a boolean. Unknown `H2CORN_*` variables and booleans supplied as numeric limits now fail validation.
- **Breaking:** `host` and `port` are now constructor arguments only. Read `config.bind` for configured listeners or `server.addresses` for the addresses in use after startup.
- **Breaking:** `websocket_max_message_size` no longer accepts `"inherit"`. Set a byte limit explicitly, keep the 16 MiB default or use `0` for no limit.
- **Check proxy settings.** By default, `forwarded_fields` accepts only client address and scheme from trusted peers. Opt in to host, port or prefix forwarding as needed, or select `forwarded` for RFC 7239 instead of `X-Forwarded-*`.
- When `proxy_headers=True`, neither `forwarded_allow_ips` nor `forwarded_fields` can be empty. Use `proxy_headers=False` if you do not need forwarding.
- Wheels now cover Windows on Arm64 and CPython 3.15. PyPy and free-threaded CPython 3.13 wheels are no longer available.
- On direct TLS connections, HTTP and WebSocket apps can read TLS details and any verified client certificate from `scope["extensions"]["tls"]`. `--check-config` now validates TLS material without starting the server.
- Run Connect-generated ASGI apps alongside ordinary HTTP routes. Enable native HTTP/2 gRPC with `--grpc` or `Config(grpc=True)`; Connect and gRPC-Web do not need that flag. Use request policies to give upload or RPC paths their own body and response-stall limits.
- Use `Server.wait_started()` to await usable listeners and completed lifespan startup, or `Type=notify` in systemd to wait for all workers. Application factories run on their own serving loops, so resources created during lifespan stay with the app that uses them.
- Select `--log-format json` for machine-readable access and error logs on stderr. Disabling access logs still leaves startup and error diagnostics enabled.
- Send HTTP/2 Early Hints before the final response and serve file ranges from descriptors with ASGI `http.response.zerocopysend` on Unix. The app can close its descriptor as soon as `send()` returns.
- HTTP/2 uploads use 8 MiB receive windows by default. A stream blocked on response flow control no longer prevents the server from receiving more data on the connection; `h2_timeout_write` separately bounds output blocked at the transport.
- An incomplete HTTP/2 header block that times out now closes the connection with `COMPRESSION_ERROR`. A request-body idle timeout still resets only the affected stream.
- HTTP/1.1 requests must include a valid `Host` header, even with an absolute request URI. `pathsend` uses the actual file length and returns `403` for directories.

### h2corn 1.5.1

- Linux workers no longer exit immediately when the h2corn supervisor itself is PID 1, as in a container.
- Worker health checks allow asynchronous ASGI startup to finish, and repeated unexpected worker exits count as failures even if the exit status is zero.

### h2corn 1.5.0

- **Check HTTP/2 upload window settings on high-latency links.** The default receive windows dropped from 16 MiB each to 1 MiB per stream and 2 MiB per connection to limit buffered uploads. Tune them with `--h2-initial-stream-window-size` and `--h2-initial-connection-window-size`.
- The new `--loop auto` default prefers `uvloop` when installed. Use `--loop asyncio` to keep the standard-library loop, or install `h2corn[uvloop]` on supported platforms.
- On free-threaded CPython, use `--loop-threads` to run application callbacks on multiple event loops per worker.
- Where supported, use `--reuse-port` to start a new server on the same TCP port before stopping the old one. Embedded servers can bind port `0` and read the assigned address from `Server.addresses`.
- HTTP/1.1 ASGI scopes preserve the original request-path bytes in `raw_path`. Streamed responses and large file transfers also avoid unnecessary copying.
- HTTP/2 connections close when peers repeatedly open and immediately reset streams. On Linux, workers stop when their supervisor is killed instead of remaining orphaned.

### h2corn 1.4.5

- `--limit-request-fields` now applies to HTTP/2 as well as HTTP/1.1. Repeated headers count separately toward the default limit of 100; review the limit if clients legitimately send more. The compressed-header size cap now also checks blocks that fit in a single frame.
- HTTP/2 resets individual response streams after 60 seconds blocked by the client's flow-control window. Adjust the deadline with `--h2-timeout-response-stall`, or set it to `0` to disable it.

### h2corn 1.4.4

- Maintenance release. No changes to the ASGI interface or server settings.

### h2corn 1.4.3

- On Linux, `--reload` keeps watching for file changes after the set of watched directories changes.

### h2corn 1.4.2

- ASGI `http.response.pathsend` now returns `404` for a missing file or a path whose parent is not a directory, and `403` when access is denied.

### h2corn 1.4.1

- The documentation site adds deployment guides for proxies, TLS, and worker operations, a configuration reference, and examples for embedding the server.

### h2corn 1.4.0

- HTTP/1.1 closes the connection after a body-size rejection instead of trying to parse leftover body bytes as a new request.

### h2corn 1.3.3

- Run the CLI with `python -m h2corn` as an alternative to the `h2corn` executable. Development reload uses the package entry point too.

### h2corn 1.3.2

- ASGI `http.response.pathsend` accepts paths relative to the server's working directory; absolute paths still work.

### h2corn 1.3.1

- ASGI scopes use the connection's scheme instead of trusting a client-supplied scheme. TLS requests report `https` and TLS WebSockets report `wss`; configured trusted proxy headers can still override the scheme.

### h2corn 1.3.0

- Serve TLS directly on TCP listeners with `--certfile` and `--keyfile`. TLS negotiates HTTP/2 or HTTP/1.1 by default; pass `--no-http1` for HTTP/2 only.
- To verify client certificates, supply `--ca-certs` and set `--cert-reqs` to `optional` or `required`.

### h2corn 1.2.3

- The PyPI listing now links to the package source and issue tracker in the shared repository.

### h2corn 1.2.2

- Fixed links to benchmark charts in the PyPI description.

### h2corn 1.2.1

- Packaging update. No change to server behavior or configuration.

### h2corn 1.2.0

- Start from an application factory with `--factory`, change the import directory with `--app-dir`, or load application environment variables before import with `--env-file`. Existing environment variables take precedence.
- Validate or inspect server settings with `--check-config` and `--print-config` without importing the app or starting a listener. Use `--lifespan` to disable lifespan handling or require the app to support it.
- Use `--reload` to restart a single-worker development server on source changes. Configure watched directories and glob patterns with `--reload-dir`, `--reload-include`, and `--reload-exclude`.
- On Unix, use `--pid` to record the server PID and `--user`, `--group`, and `--umask` to control process identity and file permissions. When dropping privileges, workers import the application after switching identity.

### h2corn 1.1.0

- **Breaking:** Replace `-b`, `--uds` and `--fd` with repeatable `--bind` entries. Use `unix:PATH` for Unix sockets and `fd://N` for inherited listeners. Use `bind` in TOML or Python and `H2CORN_BIND` in the environment.
- **Breaking:** Replace `--timeout-read` with `--timeout-request-header` (10 seconds) and `--timeout-request-body-idle` (60 seconds). Update `timeout_read` in configuration too.
- Keep-alive now defaults to 120 seconds and worker health checks to 30 seconds. WebSockets send pings every 60 seconds with a 30-second pong deadline.
- Review the new default limits: a 1 MiB HTTP/1.1 request head, 100 HTTP/1.1 headers, 1 MiB each for compressed and decoded HTTP/2 headers, and a 1 GiB request body. Use `--limit-connections` to cap open connections per worker.
- Binding TCP port `0` reports the kernel-assigned port, including in the ASGI scope. Multiple port-`0` listeners share an assigned port.
- HTTP/2 resets streams with stalled request bodies or fragmented headers without closing other streams. HTTP request-body idle timeouts no longer close idle WebSocket sessions.

### h2corn 1.0.0

- First release of the ASGI server for Python 3.11 and later, with HTTP/2 cleartext behind a reverse proxy, HTTP/1.1 compatibility, and WebSockets over both protocols.
- Run an application with `h2corn module:app` or embed it with `Server`. Multi-worker deployments support graceful shutdown, rolling reload, live scaling, and worker recycling; trusted proxies can pass client metadata through forwarded headers or PROXY protocol v1/v2.

## httpx-secure

### httpx-secure 3.0.0

- **Upgrade:** If you relied on `httpx-secure` to install HTTPX, use `pip install 'httpx-secure[httpx]'`. The bare package no longer installs an HTTP client. For HTTPX2, use `httpx-secure[httpx2]`.
- `httpx_ssrf_protection()` now accepts both `Client` and `AsyncClient` from HTTPX and HTTPX2. Use a synchronous validator with `Client`.
- Pass a `bool` for `check_globally_reachable` and return `True` or `False` from validators. Wrong option types, including a non-integer `dns_cache_size`, now raise `TypeError`.
- Catch `SSRFProtectionError` and check `exc.reason` instead of parsing messages. Denial messages omit the hostname and IP; `exc.hostname`, `exc.ip_addr` and `exc.port` retain the details. Denials raised during requests still match the client's `RequestError`; errors you construct yourself no longer do.
- Validator results that arrive after the connect deadline are discarded rather than cached. Blocking calls can still delay the timeout.

### httpx-secure 2.0.5

- You can install `httpx-secure` with HTTPX 0.29. The package no longer caps HTTPX, HTTPCore or AnyIO versions. Minimum versions and request handling are unchanged.

### httpx-secure 2.0.4

- Fixed a `pip` error when unpacking source distributions. Wheel installs were unaffected.

### httpx-secure 2.0.3

- Non-integer DNS cache sizes now raise `ValueError` during setup. Use `0` to disable caching.

### httpx-secure 2.0.2

- The default address policy now blocks IPv4 and IPv6 multicast, site-local and scoped IPv6 addresses, and IPv4-mapped IPv6 destinations with a non-public IPv4 address.
- Exceptions raised by a custom validator, including `SSRFProtectionError`, propagate without being cached; returning `False` still caches the denial if caching is enabled.
- Copying or pickling `SSRFProtectionError` preserves the message, hostname, IP address and port, but not the live request.
- Setup rejects negative DNS cache sizes and negative or non-finite cache lifetimes and probe delays. Use `dns_cache_size=0` to disable retention.

### httpx-secure 2.0.1

- Clarified that `trust_env=False` also disables environment-provided certificate settings. Pass an explicit SSL context through `verify=` if you need custom trust roots.

### httpx-secure 2.0.0

- **Breaking:** Requires Python 3.11 or later, `httpx>=0.28.1,<0.29`, `httpcore>=1.0.9,<1.1` and AnyIO 4.
- **Breaking:** Configure a direct `AsyncClient` once, with no active or queued requests or open responses. Existing idle connections expire before reuse. Proxies, Unix sockets and custom transports are rejected.
- Protection applies when opening connections without rewriting request URLs. Connections use the validated IP while preserving the original hostname for TLS, cookies, redirects and connection reuse. Hostname selection can open a TCP probe before authorization, but sends no application data on that probe.
- Authorization lasts for the connection's lifetime. To apply revised validation rules immediately, close the client and configure a new one; DNS cache expiry applies only to new connections.
- The current request's connect timeout covers endpoint selection, asynchronous validation and the final TCP connection. Cached denials raise a fresh `SSRFProtectionError` bound to the current request.

### httpx-secure 1.3.0

- The default policy checks the embedded IPv4 address in well-known NAT64 destinations and blocks it if it is not globally reachable.

### httpx-secure 1.2.0

- Hostname selection uses the client's configured connect timeout. Catch HTTPX `ConnectTimeout` or `ConnectError` for selection failures instead of `SSRFProtectionError`.
- Requires HTTPX 0.20 or later and AnyIO 3 or later.

### httpx-secure 1.1.0

- Hostname selection can try alternate addresses rather than using only the first DNS result. Use `happy_eyeballs_delay` to tune the delay between attempts. Selection now opens a TCP probe before address validation.
- The default DNS cache lifetime increases from five to ten minutes, and the cache now remembers policy denials as well as approved addresses.

### httpx-secure 1.0.0

- Add destination checks to an HTTPX `AsyncClient` with `httpx_ssrf_protection()`. By default it blocks non-global destinations; supply a synchronous or asynchronous validator for application-specific rules.

## jinja2-htmlmin

### jinja2-htmlmin 2.0.7

- Fixed a `pip` error when unpacking source distributions. Wheel installs were unaffected.

### jinja2-htmlmin 2.0.6

- Skip minification when a Jinja extension overrides `preprocess`, so the extension receives the original template exactly once.

### jinja2-htmlmin 2.0.5

- The loader keeps the original template if minification would lose or reorder Jinja code. For example, `remove_comments=True` no longer drops assignments inside HTML comments that affect rendering.
- `from jinja2_htmlmin import *` now imports only `minify_loader`.

### jinja2-htmlmin 2.0.2

- The `minify_loader()` reference now lists the `htmlmin2` options you can pass, including comment removal and whitespace handling.

### jinja2-htmlmin 2.0.1

- Maintenance release. No changes to the loader API or minification rules.

### jinja2-htmlmin 2.0.0

- **Breaking:** Requires Python 3.11 or later. Keep jinja2-htmlmin 1.1.0 on Python 3.9 or 3.10.
- Concurrent template loads through one wrapped loader no longer share parser state. Some invalid minifier options now fail at template load time. Load a representative template at startup if you need early validation.
- Unfinished Jinja tags reach Jinja's parser unchanged, so syntax errors retain the original template location.

### jinja2-htmlmin 1.1.0

- Preserve multiline Jinja tags, raw blocks, custom delimiters, and line statements and comments during minification. Dynamic tag names and Jinja expressions in quoted attribute values are also preserved.
- Literal text that resembles a minifier placeholder no longer gets replaced or crashes template loading.

### jinja2-htmlmin 1.0.1

- Fixed `NameError: name '_Loader' is not defined` when importing `minify_loader`.

### jinja2-htmlmin 1.0.0

- Wrap a Jinja loader with `minify_loader()` to minify HTML at template load time rather than on every render.

## lrucache-rs

### lrucache-rs 2.0.5

- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### lrucache-rs 2.0.4

- Membership checks on `cache.items()` return `False` for inputs that are not two-element tuples, including two-element lists.
- `sys.getsizeof(cache)` now includes native storage reserved by the cache, but not the keys or values themselves.
- When the cache cannot store `None`, type checkers now require an explicit non-`None` default for `setdefault()`.

### lrucache-rs 2.0.2

- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### lrucache-rs 2.0.1

- `LRUCache[K, V]` now preserves type arguments at runtime. Use plain `LRUCache` in `isinstance()` and `issubclass()` checks; the parameterized form raises `TypeError`.
- Type checkers accept `maxsize` values that implement `__index__`.
- Iterating over just keys or just values uses less temporary memory for the snapshot.

### lrucache-rs 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- Nonpositive or out-of-range integer capacities raise `ValueError`; non-indexable capacities raise `TypeError`.
- Use live `keys()`, `items()`, and `values()` views. Their iterators snapshot entries without changing recency, and the cache compares by contents with other mappings.
- `pop()` and `setdefault()` are atomic for individual keys. `update()` can leave earlier entries in place if its input fails partway through.
- Key comparisons can call back into the same cache without deadlocking. Avoid repeatedly changing membership during comparison, or a lookup may never finish. Reference cycles through cached objects can be collected.

### lrucache-rs 1.6.0

- Use `peek()` to read without changing eviction order, `popitem()` to remove the least recently used pair, `clear()` to empty the cache, and `maxsize` to inspect its capacity.
- Exceptions from a key's equality comparison now propagate to the caller instead of causing a Rust panic.
- Added Windows x86-64 wheels for standard and free-threaded CPython 3.14.

### lrucache-rs 1.5.0

- Assigning to an existing key replaces its value instead of only refreshing its recency. Unhashable keys now raise `TypeError` instead of causing a Rust panic.
- The extension supports free-threaded CPython, and `LRUCache[K, V]` can be used at runtime.

### lrucache-rs 1.4.0

- Use `cache[key]`, `del cache[key]`, `key in cache`, `len(cache)`, and iteration. Missing keys raise `KeyError` on lookup and deletion.
- The package is now licensed under Zero-Clause BSD (0BSD).

### lrucache-rs 1.3.0

- **Breaking:** Requires Python 3.9 or later; use 1.2.0 if you need Python 3.8.

### lrucache-rs 1.2.0

- Type checkers now require hashable cache keys.

### lrucache-rs 1.1.0

- `cache.get()` retrieves the cached value even if it is the cache object itself.

### lrucache-rs 1.0.0

- Initial release: store Python objects in a fixed-capacity, dictionary-style cache that evicts the least recently used entry, without wrapping a function.

## osm-shortlink

### osm-shortlink 3.0.4

- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### osm-shortlink 3.0.3

- Type checkers now accept `zoom` values that implement `__index__` in `encode()`.

### osm-shortlink 3.0.1

- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### osm-shortlink 3.0.0

- **Breaking:** Replace `shortlink_encode(lon, lat, zoom)` with `encode(lon, lat, zoom=zoom)` and `shortlink_decode(code)` with `decode(code)`. The encoder now defaults to zoom 16.
- `decode()` returns a tuple-compatible `ShortlinkLocation` with `.lon`, `.lat`, and `.zoom` attributes; tuple unpacking still works.

### osm-shortlink 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- **Check codes at the North Pole.** At exactly +90°, encoding now shifts longitude by 180°, so the same coordinates can produce a different shortlink.
- Finite latitudes outside ±90° now wrap and reflect across the poles instead of raising an error. Validate latitude before encoding if your application must reject them. Nonfinite coordinates raise `ValueError`.
- The decoder ignores characters outside the shortlink alphabet and counts `-` and legacy `=` offsets modulo three. If you need strict validation, check the input before decoding.
- Large finite coordinates now wrap to the correct map cells. A negative zoom such as `-1` now raises `OverflowError` rather than `ValueError`.

### osm-shortlink 1.4.1

- Maintenance release. The Python API and shortlink format are unchanged.

### osm-shortlink 1.4.0

- Added wheels for CPython 3.14 and 3.14t on Linux and macOS, and PyPy 3.11 wheels. The new wheels target x86-64 and Arm64 only; 32-bit Windows and 32-bit Linux users need a source build.

### osm-shortlink 1.3.0

- Longitudes west of −180° now wrap to the corresponding location instead of being clamped to the western edge.
- Added wheels for 32-bit Windows and more Linux architectures, including Armv7, ppc64le and s390x.

### osm-shortlink 1.2.0

- The extension supports free-threaded CPython 3.13 without re-enabling the GIL on import.
- The package is now licensed under Zero-Clause BSD (0BSD).

### osm-shortlink 1.1.0

- **Breaking:** Requires Python 3.9 or later; use 1.0.0 if you need Python 3.8.

### osm-shortlink 1.0.0

- Initial release: encode longitude, latitude, and zoom as OpenStreetMap shortlink codes and decode codes back into map locations.

## polyline-rs

### polyline-rs 3.0.3

- `encode()` no longer panics when an iterable reports a huge length but yields only a few coordinates.
- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### polyline-rs 3.0.2

- Decoding a long malformed polyline no longer requires a large up-front allocation. Valid results can still grow as needed.

### polyline-rs 3.0.1

- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### polyline-rs 3.0.0

- **Breaking:** Replace `encode_lonlat()` and `decode_lonlat()` with `encode()` and `decode()`. For `encode_latlon()` and `decode_latlon()`, use the same new names with `order="latlon"`. Pass `precision` by keyword.
- `encode()` propagates errors from an input's `__len__` instead of silently ignoring them.

### polyline-rs 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- Encoding rounds scaled coordinates halfway away from zero instead of truncating toward zero. Encoded strings may change for the same coordinates.
- Encoding raises `ValueError` for non-finite coordinates or scaled coordinates or deltas outside signed 32-bit range. Encoding and decoding reject precision values that cannot produce usable scales.

### polyline-rs 1.5.0

- Maintenance release. The public API, polyline format and precision options are unchanged.

### polyline-rs 1.4.0

- Decoding ignores surrounding whitespace and raises `ValueError` for invalid characters, truncated coordinate pairs and overflow instead of returning partial results or wrapping coordinates.
- Added Windows x86-64 wheels for standard and free-threaded CPython 3.14.

### polyline-rs 1.3.0

- Both encoders accept iterables of coordinate rows, including generators. Rows with fewer than two values raise `ValueError`.
- Added wheels for standard and free-threaded CPython 3.14 on Linux and macOS. Version-specific CPython wheels replace the stable-ABI wheels.

### polyline-rs 1.2.0

- Added free-threaded CPython 3.13 wheels on Linux and macOS.
- Changed the license from the Unlicense to 0BSD.

### polyline-rs 1.1.0

- The encoders no longer check geographic latitude and longitude bounds. If you relied on `ValueError` for out-of-range geographic points, validate the axes before encoding.

### polyline-rs 1.0.0

- Encode and decode Google Encoded Polyline strings in Python, with separate functions for latitude-first and longitude-first coordinate pairs and adjustable precision.

## rjai

### rjai 1.0.0

- Initial release of RJAI, an unofficial Jai 0.2 compiler and standard library. Build native programs for Linux, Windows and macOS, or target Wasm64.
- [Install the compiler](rjai/README.md#install-a-release) and run your first program with `jai run hello.jai`.

## sizestr

### sizestr 2.0.3

- Fixed a `pip` error when unpacking source distributions. Wheel installs were unaffected.

### sizestr 2.0.2

- `from sizestr import *` now imports only `sizestr`. Formatting is unchanged.

### sizestr 2.0.1

- Fixed a regression introduced in 1.2.0: byte counts just below a unit boundary keep the lower unit even if the displayed number rounds to `1024.0`. Counts just below the ZiB limit no longer report `(too large to display)`.

### sizestr 2.0.0

- **Breaking:** Requires Python 3.11 or later. Keep sizestr 1.2.1 on Python 3.9 or 3.10.
- Very large integers return `(too large to display)` instead of raising `OverflowError` during conversion to float.

### sizestr 1.2.1

- **Breaking:** If you read the version from the module, use `sizestr.__version__` instead of `sizestr.VERSION`.

### sizestr 1.2.0

- sizestr no longer needs a platform-specific wheel or Rust compiler to install.
- Fractional byte counts below 1 KiB now truncate toward zero instead of rounding to the nearest byte.
- Changed the license from the Unlicense to Zero-Clause BSD (0BSD).

### sizestr 1.1.0

- **Breaking:** Requires Python 3.9 or later. Keep sizestr 1.0.0 on Python 3.8.

### sizestr 1.0.0

- Format byte counts as readable binary sizes with `sizestr()`, such as `9.77 KiB` for `10000` bytes.

## starlette-compress

### starlette-compress 3.0.4

- Fixed a `pip` error when unpacking source distributions. Wheel installs were unaffected.

### starlette-compress 3.0.3

- Responses carrying `Content-Digest` stay uncompressed so the digest still matches the body.

### starlette-compress 3.0.2

- Responses stay uncompressed for `206 Partial Content`, `Cache-Control: no-transform` on the request or response, and responses with `Content-MD5`, `Digest`, or `Repr-Digest` headers.
- Requests with `Cache-Control: no-transform` retain `Accept-Encoding` downstream even when `remove_accept_encoding=True`.
- Compression weakens strong `ETag` validators because the encoded bytes differ. `Vary: *` stays unchanged, and an existing `Accept-Encoding` entry is not duplicated.
- Zstandard responses use a window of at most 8 MiB, so HTTP clients with that decoder limit can read them even at high compression levels.
- Responses with tuple or iterator headers no longer fail during compression. Responses that omit headers pass through uncompressed.
- One-shot Gzip responses no longer embed the compression time.

### starlette-compress 3.0.1

- Clarified the default for `content_types` in the `CompressMiddleware` reference. Compression behavior is unchanged.

### starlette-compress 3.0.0

- **Breaking:** Replace `add_compress_type()` and `remove_compress_type()` with `content_types` and `streaming_content_types` on each `CompressMiddleware` instance. Changes no longer affect other apps.
- To stop compressing server-sent events, set `content_types=DEFAULT_CONTENT_TYPES - {"text/event-stream"}` and leave `streaming_content_types` unset. Explicit streaming types also become compressible.
- Invalid `minimum_size` and enabled Zstandard levels now raise an error during middleware setup, rather than allowing a negative threshold or deferring an invalid level to the codec.
- One-shot Zstandard responses on Python 3.14 no longer share a compressor across requests.

### starlette-compress 2.0.0

- **Breaking:** Python 3.11 or later is required. The middleware now uses `brotli` on all interpreters and no longer falls back to `brotlicffi`.
- Enabled Brotli and Gzip settings are checked at setup. Use `brotli_quality` from 0 to 11 and `gzip_level` from 0 to 9.
- On Python 3.11–3.13, concurrent requests using the same middleware no longer share a Zstandard compressor for one-shot responses.

### starlette-compress 1.8.0

- Server-sent events (`text/event-stream`) are compressed by default without waiting for `minimum_size`. The middleware flushes each nonempty chunk so small events reach clients promptly.
- Use `remove_compress_type("text/event-stream")` to opt out or `add_compress_type(..., streaming=True)` to opt in other types such as NDJSON.
- Responses with `Content-Range` and informational, `204`, `205`, or `304` responses bypass compression. ASGI file sends stay uncompressed, and the compressed path no longer advertises `http.response.zerocopysend` to applications.

### starlette-compress 1.7.1

- `Accept-Encoding` matching is case-insensitive, honors `q=0`, and treats `*` as accepting supported encodings that the client did not explicitly exclude.
- ASGI file sends (`http.response.pathsend`) now receive their response headers before the file message instead of leaving them buffered.

### starlette-compress 1.7.0

- Set `remove_accept_encoding=True` to hide the request's `Accept-Encoding` header from downstream middleware and applications while still negotiating compression here.
- Responses marked `Content-Encoding: identity` can now be compressed. The default compressible types include more Protobuf and Connect media types, such as `application/protobuf` and `application/connect+proto`.

### starlette-compress 1.6.1

- Added an issue tracker link to the PyPI listing. No compression changes.

### starlette-compress 1.6.0

- On Python 3.14 and newer, Zstandard compression uses the standard library's `compression.zstd` without installing the third-party `zstandard` package.

### starlette-compress 1.5.1

- Restored the `py.typed` marker in built distributions so type checkers recognize the package's annotations again.

### starlette-compress 1.5.0

- Eligible uncompressed responses now also send `Vary: Accept-Encoding`. Caches can distinguish those responses from compressed variants even if the first request did not accept a supported encoding.
- This release omitted the `py.typed` marker. Use 1.5.1 or later if your type checker cannot see the annotations.

### starlette-compress 1.4.0

- The package license changed from the Unlicense to Zero-Clause BSD (`0BSD`).

### starlette-compress 1.3.0

- `from starlette_compress import *` now imports only `CompressMiddleware`, `add_compress_type` and `remove_compress_type`.

### starlette-compress 1.2.1

- Shipped a `py.typed` marker so type checkers can use the package's inline annotations.

### starlette-compress 1.2.0

- **Breaking:** Python 3.9 or later is required.
- The default compressible types now include GraphQL JSON, JSON:API, `application/x-protobuf`, and more font formats.

### starlette-compress 1.1.0

- Added support for Python 3.13.

### starlette-compress 1.0.1

- Fixed overlapping Zstandard streaming responses sharing a compression context, which could interfere with each other's output.

### starlette-compress 1.0.0

- `CompressMiddleware` negotiates Zstandard, Brotli, or Gzip for Starlette and FastAPI responses on Python 3.8 and newer, including streaming responses. Use `minimum_size` to tune compression for small responses and `add_compress_type()` or `remove_compress_type()` to adjust eligible media types.

## totp-rs

### totp-rs 3.0.3

- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### totp-rs 3.0.2

- `counter()`, `generate()` and `verify()` preserve exact integer timestamps even above 2⁵³ seconds.

### totp-rs 3.0.1

- `generate()` and `verify()` preserve the original `TypeError` if an object providing the secret as a buffer raises one.
- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### totp-rs 3.0.0

- **Breaking:** Replace `totp_time_window()`, `totp_generate()`, and `totp_verify()` with `counter()`, `generate()`, and `verify()`. Rename the `time_window=` keyword to `counter=`; `window=` still controls verification drift.
- `generate()` and `verify()` accept bytes-like buffers as secrets, including `bytearray` and byte-format `memoryview` objects, as well as Base32 strings.

### totp-rs 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- **Check input validation.** `totp_verify()` now considers only ASCII digits in text codes. Validate the original format separately if you require digits only. Unsupported code types raise `TypeError` instead of returning `False`.
- Base32 input is more permissive about whitespace, padding and incomplete final groups. Validate configuration separately if you require canonical Base32.
- Counters may be negative, including those derived from times before `t0`. Timestamps outside the signed 64-bit seconds range raise `ValueError` instead of saturating at the upper boundary.
- `totp_verify()` checks time and counter options before rejecting a malformed candidate code, so invalid time settings raise an error even when the code would not match.

### totp-rs 1.0.0

- Generate and verify RFC 6238 one-time passwords with SHA-1, SHA-256, or SHA-512 and raw-byte or Base32 secrets. Verification can allow clock drift across adjacent time steps.

## zid

### zid 3.0.3

- Fixed source installations failing when GitHub was inaccessible because of an unused Rust dependency.

### zid 3.0.2

- `generate_many()` preserves exceptions raised by `__index__` and reports the batch limit even for integers too large to format.

### zid 3.0.1

- Source distributions now include a package-specific `Cargo.lock`, so you can build with `--locked` outside the repository.

### zid 3.0.0

- **Breaking:** Replace `zid()`, `zids(n)`, and `parse_zid_timestamp(zid)` with `generate()`, `generate_many(n)`, and `timestamp_ms(zid)`. Pass the ID to `timestamp_ms()` positionally. The ID format is unchanged.
- `generate_many()` raises `ValueError` for all integer counts outside 0–65,536, including negatives and integers too large for the platform. Update handlers that caught `OverflowError` for invalid batch sizes.

### zid 2.0.0

- **Breaking:** Requires CPython 3.11 or later. Wheels now cover Windows on Arm64 and CPython 3.15. For free-threaded wheels, use 3.14t or later. PyPy wheels are no longer available.
- IDs increase in reservation order within one process, even if the system clock moves backward. `zids(n)` reserves a contiguous batch; if it would wrap the sequence, the generator advances the logical timestamp instead, so decoded timestamps can lead wall time.
- IDs can still collide across processes. Use `spawn` or `exec` to start a fresh generator in a child process.

### zid 1.5.0

- A backward wall-clock adjustment no longer moves the timestamp in generated IDs backward. The sequence can still wrap within one timestamp.
- Added CPython 3.14 and 3.14t wheels for Linux and macOS. Version-specific wheels replace stable-ABI wheels, and 32-bit Windows and Linux wheels are no longer available.

### zid 1.4.1

- Concurrent calls sample the clock after acquiring the generator lock, preventing a caller delayed at a millisecond boundary from applying an older timestamp after a newer reservation.

### zid 1.4.0

- **Breaking:** Remove calls to `set_random_buffer_size()`; the generator no longer exposes this setting.
- Added free-threaded CPython 3.13 wheels and changed the license from the Unlicense to 0BSD.

### zid 1.3.0

- **Breaking:** Requires Python 3.9 or later. Keep `zid` below 1.3 on Python 3.8.

### zid 1.2.0

- `zids(n)` generates up to 65,536 IDs with a single millisecond timestamp and returns them as a list. A count of zero returns an empty list.

### zid 1.1.0

- The installed package now uses a Rust extension instead of pure Python. `zid()` and `parse_zid_timestamp()` keep the same ID format; use the standalone Python example if you need to run without the extension.
- Replace direct assignments to `RANDOM_BUFFER_SIZE` with `set_random_buffer_size(size)`.

### zid 1.0.1

- Maintenance release. The installed Python code is unchanged.

### zid 1.0.0

- Generate sortable signed-64-bit-compatible IDs in Python and recover their Unix timestamp in milliseconds with `parse_zid_timestamp()`.
