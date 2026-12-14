"""Single presentation manifest for the generated API reference.

The public inventory still belongs to :mod:`gometry`: this file only assigns
each exported symbol to one user-facing page.  ``gen_api_pages`` checks that the
resolved manifest is an exact, non-overlapping partition of ``gometry.__all__``.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Section:
    """One optional subsection of a reference page."""

    title: str | None
    symbols: tuple[str, ...] = ()
    prefixes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Page:
    """One generated reference page."""

    path: str
    title: str
    description: str
    sections: tuple[Section, ...]
    related: tuple[tuple[str, str], ...] = ()


def section(
    *symbols: str,
    title: str | None = None,
    prefixes: tuple[str, ...] = (),
) -> Section:
    return Section(title, symbols, prefixes)


GEOMETRY_LEAVES = (
    'Point',
    'MultiPoint',
    'LineString',
    'MultiLineString',
    'Polygon',
    'MultiPolygon',
    'GeometryCollection',
)

# PostGIS and ISO SQL/MM curve and surface kinds, documented beside the simple features.
CURVE_LEAVES = (
    'CircularString',
    'CompoundCurve',
    'CurvePolygon',
    'MultiCurve',
    'MultiSurface',
    'PolyhedralSurface',
    'TIN',
    'Triangle',
)

ERRORS = (
    'GeometryError',
    'InvalidGeometryError',
    'GeometryTypeError',
    'CRSError',
    'CRSMismatchError',
    'TransformError',
    'ParseError',
    'RepresentabilityError',
    'ResourceLimitError',
)


PAGES: tuple[Page, ...] = (
    Page(
        'constructors',
        'Constructors & bulk factories',
        'Construct geometry values and packed coordinate columns.',
        (
            section(
                'box',
                'boxes',
                'points',
                'line_strings',
                'polygons',
                'multi_points',
                'multi_line_strings',
                'multi_polygons',
            ),
        ),
        (('Geometry types', 'geometry-types.md'),),
    ),
    Page(
        'predicates',
        'Predicates',
        'Binary spatial relationships, coordinate probes, and DE-9IM predicates.',
        (
            section(
                'contains',
                'contains_properly',
                'covered_by',
                'covers',
                'crosses',
                'disjoint',
                'dwithin',
                'equals',
                'equals_exact',
                'equals_identical',
                'intersects',
                'overlaps',
                'relate',
                'relate_pattern',
                'touches',
                'within',
            ),
        ),
        (('Predicates & relationships', '../guide/predicates.md'),),
    ),
    Page(
        'measurement',
        'Measurement',
        'Area, length, distance, nearest points, and similarity measures.',
        (
            section(
                'area',
                'distance',
                'distance_3d',
                'frechet_distance',
                'hausdorff_distance',
                'length',
                'length_3d',
                'nearest_points',
                'shortest_line',
            ),
        ),
        (('CRS, units & measurement', '../guide/crs.md'),),
    ),
    Page(
        'overlay',
        'Overlay & dissolve',
        'Binary set operations and reductions over geometry collections.',
        (
            section(
                'difference',
                'intersection',
                'intersection_all',
                'symmetric_difference',
                'symmetric_difference_all',
                'union',
                'union_all',
            ),
        ),
        (('Constructive operations', '../guide/constructive.md'),),
    ),
    Page(
        'constructive',
        'Constructive & validation',
        'Split, snap, polygonize, and validate geometry.',
        (
            section(
                'polygonize_all',
                'require',
                'shared_paths',
                'snap',
                'split',
            ),
        ),
        (('Validation & repair', '../guide/validation.md'),),
    ),
    Page(
        'coverage',
        'Coverage (polygonal)',
        'Validate, clean, simplify, and union edge-sharing polygon coverages.',
        (
            section(
                'coverage_clean',
                'coverage_invalid_edges',
                'coverage_is_valid',
                'coverage_simplify',
                'coverage_union_all',
            ),
        ),
        (('Validation & repair', '../guide/validation.md'),),
    ),
    Page(
        'geodesy',
        'Geodesy & navigation',
        'Bearings, destinations, route interpolation, and cross-track distance.',
        (
            section(
                'bearing',
                'cross_track_distance',
                'point_between',
            ),
        ),
        (('CRS, units & measurement', '../guide/crs.md'),),
    ),
    Page(
        'join',
        'Index & join',
        'Spatial joins and nearest-neighbor queries over geometry columns.',
        (section('join', 'nearest'),),
        (('Spatial indexing & joins', '../guide/indexing.md'),),
    ),
    Page(
        'io',
        'I/O & interop',
        'Parse external representations and exchange Arrow or text/binary geometry data.',
        (
            section(
                'from_arrow',
                'from_arrow_batches',
                'from_geo_interface',
                'from_geojson',
                'from_polyline',
                'from_wkb',
                'from_wkt',
                'to_geojson',
            ),
        ),
        (
            (
                'Choose an interchange format',
                '../ecosystem/text-formats.md#choose-an-interchange-format',
            ),
        ),
    ),
    Page(
        'geometry',
        'Geometry',
        'Methods and properties shared by all geometry types.',
        (section('Geometry'),),
        (
            ('Geometry & dimensions', '../guide/geometry.md'),
            ('Removing empty parts', '../guide/validation.md#removing-empty-parts'),
        ),
    ),
    Page(
        'geometry-types',
        'Geometry types',
        'The seven simple-feature classes, the eight curve and surface classes, and the members unique to each type. Shared operations live on Geometry.',
        (
            section(*GEOMETRY_LEAVES, title='Simple features'),
            section(*CURVE_LEAVES, title='Curves and surfaces'),
        ),
        (('Geometry', 'geometry.md'), ('Curves & surfaces', '../guide/curves.md')),
    ),
    Page(
        'geometry-array',
        'GeometryArray',
        'The immutable columnar geometry container, with NumPy-native results and the same operation names as Geometry.',
        (section('GeometryArray'),),
        (('Arrays & performance', '../guide/arrays.md'),),
    ),
    Page(
        'coordinates',
        'Coordinates, parts & list arrays',
        'Coordinate views, multipart views, and ragged list-array results.',
        (section('Coordinates', 'GeometryParts', 'ListArray'),),
        (('Arrays & performance', '../guide/arrays.md'),),
    ),
    Page(
        'features',
        'Features & attributes',
        'Immutable geometry, property and ID snapshots, aligned selections, and exact Arrow values.',
        (section('Feature', 'Features', 'ArrowValue'),),
        (
            ('Features & attributes', '../guide/features.md'),
            (
                'Choose an interchange format',
                '../ecosystem/text-formats.md#choose-an-interchange-format',
            ),
        ),
    ),
    Page(
        'crs',
        'CRS',
        'Coordinate reference systems, transformations, catalogs, and grid resources.',
        (
            section('CRS', 'Space', 'Sphere', title='CRS and space types'),
            section(title='CRS functions', prefixes=('crs_',)),
        ),
        (('CRS, units & measurement', '../guide/crs.md'),),
    ),
    Page(
        'grids',
        'Grids & cells',
        'Grid-generic cells and the shared columnar CellArray container.',
        (section('Cell', 'CellArray', title='Types'),),
        (('Grids & geocodes', '../guide/grids.md'),),
    ),
    Page(
        'h3',
        'H3',
        'H3 hexagonal cells, area covers, neighbors, directed edges, and vertices.',
        (
            section(
                'H3Cell',
                'H3Vertex',
                'H3VertexArray',
                'H3Edge',
                'H3EdgeArray',
                title='Types',
            ),
            section(title='Functions', prefixes=('h3_',)),
        ),
        (('Grid-generic API', 'grids.md'),),
    ),
    Page(
        's2',
        'S2',
        'S2 spherical cells, fixed-level and adaptive covers, and hierarchical cell sets.',
        (
            section('S2Cell', title='Types'),
            section(title='Functions', prefixes=('s2_',)),
        ),
        (('Grid-generic API', 'grids.md'),),
    ),
    Page(
        'geohash',
        'Geohash',
        'Geohash tokens, rectangular cells, neighbors, and area covers.',
        (
            section('GeohashCell', title='Types'),
            section(title='Functions', prefixes=('geohash_',)),
        ),
        (('Grid-generic API', 'grids.md'),),
    ),
    Page(
        'tiles',
        'XYZ tiles',
        'Web Mercator XYZ tiles, quadkeys, tile hierarchies, and area covers.',
        (
            section('Tile', title='Types'),
            section(title='Functions', prefixes=('tile_',)),
        ),
        (('Grid-generic API', 'grids.md'),),
    ),
    Page(
        'vector-tiles',
        'Vector tiles: MVT and MLT',
        'Prepare, encode and decode vector tiles, reuse indexed sources, and generate addressed tiles.',
        (
            section('TileBounds', 'MVTLayer', 'MVTSource', 'MLTLayer', title='Types'),
            section(
                'mvt_prepare',
                'to_mvt',
                'from_mvt',
                'to_mlt',
                'from_mlt',
                'mvt_query_regions',
                'mvt_tiles',
                title='Functions',
            ),
        ),
        (('Vector-tile guide', '../ecosystem/vector-tiles.md'),),
    ),
    Page(
        'geocode',
        'Point codes',
        'Plus-code and OSM-shortlink codecs using explicit longitude/latitude order.',
        (section(title=None, prefixes=('pluscode_', 'osm_shortlink_')),),
        (('Grids & geocodes', '../guide/grids.md'),),
    ),
    Page(
        'spatial-index',
        'Spatial index',
        'Bulk spatial indexing for repeated relationship queries.',
        (section('SpatialIndex'),),
        (('Spatial indexing & joins', '../guide/indexing.md'),),
    ),
    Page(
        'results',
        'Result types',
        'Named result values returned by multi-output geometry operations.',
        (
            section(
                'Circle',
                'CircleArray',
                'ValidationReport',
                'Extremes',
                'PolygonizeResult',
                'TriangleMesh',
            ),
        ),
        (('Constructive operations', '../guide/constructive.md'),),
    ),
    Page(
        'errors',
        'Errors',
        'Warnings and exceptions for geometry, CRS, transformation, and parsing failures.',
        (
            section('AccuracyWarning', title='Warnings'),
            section(*ERRORS, title='Exceptions'),
        ),
        (('Errors & exceptions', '../guide/errors.md'),),
    ),
    Page(
        'interop',
        'Optional interoperability',
        'Convert dataframe columns, read and write GeoParquet, and display maps.',
        (
            section(
                'explore',
                'from_geopandas',
                'from_geoparquet',
                'from_pandas',
                'from_polars',
                'to_geopandas',
            ),
        ),
        (('Interoperability guide', '../ecosystem/index.md'),),
    ),
)


def resolved_symbols(page: Page, exports: set[str]) -> tuple[str, ...]:
    """Resolve explicit members and semantic-prefix families in page order."""
    out: list[str] = []
    for item in page.sections:
        out.extend(item.symbols)
        out.extend(
            name
            for name in sorted(exports)
            if item.prefixes and name.startswith(item.prefixes)
        )
    return tuple(out)


def generated_api_nav_paths() -> frozenset[str]:
    return frozenset({
        'api/index.md',
        'api/types.md',
        *(f'api/{page.path}.md' for page in PAGES),
    })
