use pyo3::prelude::*;
use pyo3::types::PyAny;

use crate::{
    BufferCapStyle, BufferJoinStyle, BufferSide, DefaultedF64Input, DistanceUnit, F64Param,
    GeometryArrayStorage, GridOrigin, NavigationPath, OriginSpec, PyGeometry, PyGeometryArray,
    SimplifyMethod, SmoothMethod, angle_radians, finite_f64_required, parse_affine_matrix,
    parse_snap_grid, validate_buffer_miter_limit, validate_densify_fraction,
    validate_max_segment_length,
};

method_doc! {
    doc_buffer;
    pre: r"Construct an XY buffer region while preserving the complete input Space.

The ordinary positive round buffer is the closed metric neighborhood, including
selected source interiors. Negative distances erode areal support; a point or
line has an empty buffer at nonpositive distance. Empty remains empty, and a
full geographic surface remains full for every finite distance.

Geographic construction follows the retained Chart or Spherical source curves
on the selected measuring surface. Physical Planar geographic results stay on their
original longitude sheet; a pole-enclosing or full-period result requires
``to_space()`` with a geographic Space. Cartesian construction requires Planar
Space. Every buffer synthesizes XY and preserves CRS and coordinate epoch.

Parameters
----------";
    scalar: (r"
distance : float
    Buffer radius; negative shrinks areal geometries. CRS-aware: geodesic
    meters on a geographic CRS, native linear units on a projected CRS, raw
    coordinate units when CRS-free. Must be finite.
", r"

Returns
-------
Polygon or MultiPolygon
    The selected buffer region. Point buffers are Polygon-valued, including
    Empty and geographic Full.

");
    array: (r"
distance : float or sequence of float
    Buffer radius; negative shrinks areal geometries. CRS-aware: geodesic
    meters on a geographic CRS, native linear units on a projected CRS, raw
    coordinate units when CRS-free — a scalar applies to every geometry, or pass one value
    per geometry. Every distance must be finite.
", r"

Returns
-------
GeometryArray
    One buffer region per row, preserving missing rows. Each row has its own
    generated-work allowance.

");
    post: concat!(r"cap_style : {'round', 'flat', 'square'}, default 'round'
    End-cap shape at the original first and last vertices of open lines. Closed lines have no end caps.
    Point inputs always buffer to round discs, and MultiPoint buffers are
    unions of round discs; `cap_style` does not affect either. Sided buffers
    always use flat ends, so this parameter applies to ``side='both'`` only.

join_style : {'round', 'miter', 'bevel'}, default 'round'
    Interior corner style for both two-sided and sided line buffers, including
    180-degree reversals.

tolerance : float or None, default None
    Scalar nonnegative finite positional target in the active construction
    units. Automatic quality uses the sagitta of a 32-chord circle at
    ``abs(distance)``. Zero requests highest practical fidelity. This changes
    boundary approximation, not the requested radius or source topology.

miter_limit : float, default 5.0
    With ``join_style='miter'``: how far a mitered corner may reach, in
    multiples of ``distance``; sharper corners are clipped flat at that reach.
    Applies to both two-sided and sided buffers; must be positive and finite.

side : {'both', 'left', 'right'}, default 'both'
    Which side(s) of lineal input to buffer. ``'left'``/``'right'`` build
    the one-sided strip between the line and its offset curve, with flat ends.
    These sides honor ``join_style``, ``tolerance``, and ``miter_limit``.
    Their input must be lineal and the distance must be
    non-negative.

metric : {'cartesian'}, Sphere, or None, default None
    Measuring surface, independent of the retained source curves. The default
    uses the CRS-natural metric. ``'cartesian'`` uses the Planar coordinate
    plane without geographic clipping or wrapping; ``Sphere`` requires a geographic CRS. Geographic carried styles
    require their supported local construction domain.

", unit_parameter_doc!());
    tail: r"
Raises
------
InvalidGeometryError
    If coordinates are non-finite or buffer arithmetic produces a non-finite
    derived coordinate.
GeometryError
    If distance, tolerance, styles, metric or units are invalid, or the result
    cannot be represented in its input Space. Geographic Planar branch errors
    name ``to_space()``.
ResourceLimitError
    If required output or generated construction work exceeds its budget.
GeometryTypeError
    If ``side`` is ``'left'``/``'right'`` and the geometry is not lineal.

See Also
--------
offset_curve : Visible or raw signed source-corresponding line offsets.

Examples
--------
>>> import gometry as gm
>>> disc = gm.Point(0, 0).buffer(10)
>>> assert gm.covers(disc, gm.Point(0, 0))";
}

method_doc! {
    doc_offset_curve;
    pre: r"Construct a signed line offset, keeping its visible boundary pieces by default.

Positive distance selects the source's left side; negative distance selects its
right side. Clean visibility uses the whole supplied lineal geometry's
two-sided styled buffer at ``abs(distance)``, with the same joins and miter
limit and round line-end caps. GeometryCollection member structure, including
emptied members, is retained. Array rows remain independent.

Both modes preserve Space, CRS, epoch and original-source Z/M. New cuts use
original source parameters; artificial subdivisions add no attribute weight.
Geographic source fields use the original CRS ellipsoid independently of a
selected Sphere. A zero offset preserves the admitted source value.
Available Z records are averaged at coalesced locations. M is retained only
when eligible measures numerically agree; conflicts drop M from the output
component independently of Z.

Parameters
----------";
    scalar: (r"
distance : float
    Offset; sign selects the side. CRS-aware: geodesic meters on a geographic
    CRS, native linear units on a projected CRS, raw coordinate units when
    CRS-free. Must be finite.
", r"

Returns
-------
Geometry
    Visible offset support, possibly multipart, mixed-dimensional or empty.
    A single raw LineString yields a continuous LineString or a collapsed Point.

");
    array: (r"
distance : float or sequence of float
    Offset; sign selects the side. CRS-aware: geodesic meters on a geographic
    CRS, native linear units on a projected CRS, raw coordinate units when
    CRS-free. A scalar applies to every geometry, or pass one value per geometry.
    Every distance must be finite.
", r"

Returns
-------
GeometryArray
    One offset result per row, preserving missing rows and independent visibility.

");
    post: concat!(r"join_style : {'round', 'miter', 'bevel'}, default 'round'
    Corner treatment at outside turns: ``'round'`` inscribes fillet arcs,
    ``'miter'`` extends the carriers to their crossing (clipped at
    ``miter_limit``), ``'bevel'`` connects the offsets directly.

tolerance : float or None, default None
    Scalar nonnegative finite positional target in the active construction
    units. Automatic quality uses the sagitta of a 32-chord circle at
    ``abs(distance)``; zero requests highest practical fidelity.

miter_limit : float, default 5.0
    With ``join_style='miter'``: how far a mitered corner may reach, in
    multiples of ``abs(distance)``, before it is clipped flat.

mode : {'clean', 'raw'}
    Omission selects ``'clean'``.
    ``'clean'`` retains requested pieces on the owning geometry's styled buffer
    boundary; close approaches can split or hide them. ``'raw'`` retains the
    untrimmed construction, including reversals, excursions and self-intersections.
    Visible collapsed support is returned as points rather than zero-length lines.

metric : {'cartesian'}, Sphere, or None, default None
    Measuring surface. Cartesian offsets require Planar Space. Physical offsets
    preserve the original Chart, Spherical or Planar geographic interpretation
    and require the supported local carried-style domain. Global focal or
    repeated-wrap continuation is not supported. An unrepresentable Planar
    geographic branch names ``to_space()``.

", unit_parameter_doc!());
    tail: r"
Raises
------
GeometryError
    If distance, tolerance, styles, metric or units are invalid, or the requested
    construction is outside its supported domain or cannot preserve its Space.
ResourceLimitError
    If required output or generated construction work exceeds its budget.

See Also
--------
buffer : Offset region (optionally one-sided via ``side``).

Examples
--------
>>> import gometry as gm
>>> path = gm.LineString([(0, 0), (4, 0)])
>>> shifted = path.offset_curve(1)
>>> assert shifted.space == path.space";
}

method_doc! {
    doc_simplify;
    pre: r"Simplify a geometry, dropping vertices below a tolerance. Two
algorithms, selected by ``method``, both reading ``tolerance`` on the
same distance scale:

- ``'vw'`` (Visvalingam-Whyatt, the default) removes the least visually
  significant vertices first — the smallest effective triangle spanned
  with its two neighbors — for a smoother, more natural cartographic
  result. The effective-area threshold is ``tolerance**2 / 2``.
- ``'dp'`` (Douglas-Peucker) uses distance to a retained shortcut. In spherical
  Space, each removal bounds the complete original normal-arc window,
  including arcs whose intermediate vertices were removed earlier.

Geographic VW measures the smaller physical filling of each deviation cycle
on the selected surface, retaining literal Planar, periodic Chart, or spherical
normal-arc edges. Geographic Planar and Chart DP use conservative chart-unit
tolerance conversion. Conservative retention can keep extra vertices, especially
near the poles. VW is an effective-area criterion, not a maximum-displacement guarantee.
Retained vertices keep their qualified Z/M fields. Simplified spherical curves
use canonical native XY.

Parameters
----------";
    scalar: (r"
tolerance : float
    Distance scale of removable detail in the selected metric's units. The
    default uses meters for geographic CRSs, native linear units for projected
    CRSs, and raw coordinate units when CRS-free.
", r"

Returns
-------
Geometry
    The simplified geometry (same kind as the input).

");
    array: (r"
tolerance : float or sequence of float
    Distance scale of removable detail in the selected metric's units. The
    default uses meters for geographic CRSs, native linear units for projected
    CRSs, and raw coordinate units when CRS-free. A scalar applies to every
    geometry, or pass one value per geometry.
", r"

Returns
-------
GeometryArray
    One simplified geometry per row (kinds preserved).

");
    post: r"method : {'vw', 'dp'}, default 'vw'
    ``'vw'`` is area-based (Visvalingam-Whyatt); ``'dp'`` is distance-
    based (Douglas-Peucker).

preserve_topology : bool, default True
    Preserve valid, non-collapsed components and their contacts, connectivity
    and containment within each geometry, including nested collection and
    point members. Extra vertices may be retained to preserve these relationships.
    Separate array rows are simplified independently.
    ``False`` permits topology changes.

metric : {'cartesian'} or Sphere or None, default None
    Select the measuring surface without changing stored coordinates or Space.
    Geographic CRSs use their ellipsoid by default; ``Sphere`` selects a
    sphere. ``'cartesian'`` is available only in planar Space.

unit : {'meters'} or None, default None
    Override the resolved metric's tolerance scale. ``'meters'`` requires
    a CRS and expresses the tolerance in meters.";
    tail: r"
Raises
------
GeometryError
    If ``tolerance`` is negative or non-finite.
CRSError
    If a physical metric cannot be resolved, or geographic coordinates are
    outside their native latitude domain.

See Also
--------
coverage_simplify : Topology-preserving simplification across a polygonal coverage.

Examples
--------
>>> import gometry as gm
>>> wiggly = gm.LineString([(0, 0), (1, 0.1), (2, -0.1), (3, 0)])
>>> (wiggly.simplify(1.0)).to_wkt()
'LINESTRING (0 0, 3 0)'";
}

method_doc! {
    doc_round_corners;
    pre: r"Round line and polygon boundary corners in a planar Space.

Every point of the emitted linework is within ``max_displacement`` of
its input chain and vice versa, in Euclidean XY distance. This includes
chord interiors, not just vertices. The bound does not transfer through
later edits such as grid snapping. Topology and validity are not guaranteed.

Open endpoints, repeated vertices, straight runs and exact reversals stay
fixed. Each other unpinned corner uses a quadratic Bézier trim consuming
at most half of either incident edge. A trim that cannot be certified at
coordinate precision leaves the vertex intact. Z/M follow source edges,
with the corner's original values at the curve midpoint. Closed lines and
rings are cyclic unless the seam records differ or either copy is pinned.

Parameters
----------";
    scalar: (r"
max_displacement : float
    Finite non-negative bound in native XY units. Zero keeps the input.
", r"

Returns
-------
Geometry
    Same kind and Space. Points and empty geometries are unchanged.

");
    array: (r"
max_displacement : float or sequence of float
    Finite non-negative bound in native XY units, shared or one per row
    including missing rows. Zero keeps the input row.
", r"

Returns
-------
GeometryArray
    Same row kinds, missingness and Space. Points and empties are unchanged.

");
    post: r"tolerance : float, optional
    Finite non-negative target for approximating each quadratic in native
    XY units, independent of the displacement bound. ``None`` uses local
    automatic sampling; zero requests best-effort refinement. The midpoint
    is always sampled, even for a coarse target.

fixed_vertices : sequence of bool, optional
    One flag per record in ``.coords`` order, including closure copies.
    True preserves that exact vertex. Empty and missing values consume no
    flags. This flat mask does not broadcast.";
    tail: r"
Raises
------
GeometryError
    For nonplanar Space, a negative or nonfinite distance, or mask length
    different from the coordinate count.
TypeError
    If the mask is not one-dimensional and boolean.

Examples
--------
>>> import gometry as gm
>>> road = gm.LineString([(0, 0), (4, 0), (4, 4), (8, 4)])
>>> pinned = [False, True, False, False]
>>> rounded = road.round_corners(0.5, tolerance=0.1, fixed_vertices=pinned)
>>> (4, 0) in rounded.coords and (4, 4) not in rounded.coords
True";
}

method_doc! {
    doc_smooth;
    pre: r"Smooth line and polygon boundary linework (planar).
Two algorithms, selected by ``method``:

- ``'chaikin'`` (the default) samples quadratic spans between neighboring
  edge midpoints. Open lines honor ``keep_endpoints``; polygon rings are
  always treated as cyclic.
- ``'catmull_rom'`` samples a centripetal cubic through every original
  vertex, regardless of ``keep_endpoints``.

Parameters
----------";
    scalar: (r"
tolerance : float, optional
    Finite non-negative XY positional target in native coordinate units.
    ``None`` selects an automatic local target; zero requests best-effort
    refinement at the available numerical and work limits.
", r"

Returns
-------
Geometry
    The smoothed geometry (same kind as the input).

");
    array: (r"
tolerance : float, optional
    One finite non-negative XY positional target in native coordinate units.
    ``None`` selects an automatic target independently for each curve; zero
    requests best-effort refinement.
", r"

Returns
-------
GeometryArray
    One smoothed geometry per row (kinds preserved).

");
    post: r"method : {'chaikin', 'catmull_rom'}, default 'chaikin'
    ``'chaikin'`` uses quadratic spans; ``'catmull_rom'`` uses a
    centripetal interpolating cubic.

keep_endpoints : bool, default True
    For open lines under ``'chaikin'``, hold the first and last vertices
    fixed. Rings are cyclic; Catmull-Rom always retains its control points.";
    tail: r"
Raises
------
GeometryError
    If ``tolerance`` is negative or non-finite, or the Space is nonplanar.

Examples
--------
>>> import gometry as gm
>>> square = gm.box(0, 0, 1, 1)
>>> square.smooth().area < square.area
True";
}

method_doc! {
    doc_snap_to_grid;
    body: r"Snap every coordinate onto a regular grid and clean the result. X/Y move to
the nearest ``origin + k * grid_size`` grid node; consecutive duplicate vertices
collapse, and parts that degenerate below their minimum become empty (the
PostGIS ``ST_SnapToGrid`` shape — output may be non-simple). Z/M ride on
surviving vertices. quantize is the decimal-rounding, vertex-preserving
sibling.

Parameters
----------
grid_size : float or tuple of float
    Positive finite coordinate-space grid spacing — native angular units for
    geographic CRSs, native linear units for projected CRSs, and raw
    coordinate units when CRS-free. Pass one value for a square grid or
    ``(sx, sy)``.
    Zero is invalid here; ``coverage_clean(grid_size=0)`` instead disables
    snapping.

origin : tuple of float, default (0.0, 0.0)
    A grid node anchoring the lattice.

repair : bool
    If ``True``, return a valid result or raise. Repair snapped linework
    and snap again until the result is valid. If this stalls on a valid
    planar XY polygon, also try routing its original edges through nearby
    grid nodes to separate pinches. Both attempts are bounded. The kind
    may change: a pinched ``Polygon`` can split into a ``MultiPolygon``.
    Chart and Spherical geometries are validated in their own topology.";
    scalar: r"

Returns
-------
Geometry
    The snapped geometry; parts below their minimum degenerate to empty.

";
    array: r"

Returns
-------
GeometryArray
    One snapped geometry per row.

";
    tail: r"
Raises
------
GeometryError
    If ``grid_size`` or ``origin`` is invalid, or a nearest grid coordinate
    cannot be represented as a finite float.
InvalidGeometryError
    If ``repair=True`` and repair would have to invent Z/M ordinates, or
    repair cannot establish a valid grid-aligned result.

Examples
--------
>>> import gometry as gm
>>> jittery = gm.LineString([(0.12, 0.88), (2.49, 1.51)])
>>> jittery.snap_to_grid(grid_size=0.5).to_wkt()
'LINESTRING (0 1, 2.5 1.5)'";
}

method_doc! {
    doc_remove_repeated_points;
    pre: r"Drop consecutive nearby coordinates while retaining the source path.

Candidates are measured from the last retained vertex. Deletion also checks the
complete original span against its retained shortcut, including removed detail.
Unresolved spans retain their distinct vertices. Zero uses exact model positions;
necessary longitude laps, directed half-turn records and pole departures survive.
Rings lose extra copies of the closing position but keep the original closing
vertex. Survivors keep their own Z/M. Polygon interiors are not reselected.

Parameters
----------";
    scalar: (r"
tolerance : float, default 0.0
    Finite non-negative distance scale in the selected metric. Geographic CRSs
    default to meters even for Planar values; projected CRSs use native linear
    units and CRS-free values use raw coordinate units.
", r"

Returns
-------
Geometry
    The deduplicated geometry (same kind as the input).

");
    array: (r"
tolerance : float or sequence of float, default 0.0
    Finite non-negative distance scale in the selected metric. Geographic CRSs
    default to meters even for Planar values; projected CRSs use native linear
    units and CRS-free values use raw coordinate units. A scalar applies to every
    geometry, or pass one value per geometry.
", r"

Returns
-------
GeometryArray
    One deduplicated geometry per row (kinds preserved).

");
    post: r"
metric : None, 'cartesian', or Sphere, optional
    Measuring surface, independently of the curve model. Cartesian requires
    Planar values.
unit : None or 'meters', optional
    Override the tolerance's distance units.
";
    tail: r"
Raises
------
GeometryError
    If ``tolerance`` is negative or non-finite.

Examples
--------
>>> import gometry as gm
>>> stuttery = gm.LineString([(0, 0), (0, 0), (1, 1)])
>>> stuttery.remove_repeated_points().to_wkt()
'LINESTRING (0 0, 1 1)'";
}

method_doc! {
    doc_segmentize;
    pre: r"Insert vertices along stored edges or explicitly selected routes.

By default, subdivision follows the source Space's edges, measured under
``metric``. ``path='geodesic'`` or ``path='rhumb'`` instead samples a route
between each pair of original vertices. The result reconnects those samples
using the source Space's edge model.

Projected geometries use native linear units, and
CRS-free geometries use raw coordinate units.

Every original vertex survives
unchanged — this operation only inserts. Consecutive equal-X/Y vertices with
distinct active Z/M ordinates remain in their stored order; their zero-length
segments are not subdivided.

Parameters
----------";
    scalar: (r"
max_length : float, optional
    Positive maximum segment length, interpreted for the CRS (see ``unit``).
    Pass this
    positional argument or use ``fraction``, but not both.

fraction : float, optional
    Fraction in ``(0, 1]`` of each source segment. Keyword-only; use when
    the subdivision is naturally relative rather than expressed in units.
path : {'geodesic', 'rhumb'}, optional
    Route for inserted geographic vertices. ``None`` keeps each stored edge;
    ``'geodesic'`` follows the shortest route on the measuring surface and is planar for
    projected or CRS-free inputs; ``'rhumb'`` follows a constant-bearing route
    and requires a geographic CRS. ``fraction`` is measured along the selected
    route.
", r"

Returns
-------
Geometry
    The segmentized geometry (same kind as the input).

");
    array: (r"
max_length : float or sequence of float, optional
    Positive maximum segment length, interpreted for the CRS (see ``unit``) —
    a scalar applies to every geometry, or pass one value per geometry. Pass this
    positional argument or use ``fraction``, but not both.

fraction : float or sequence of float, optional
    Fraction in ``(0, 1]`` of each source segment. Keyword-only; a scalar
    applies to every geometry, or pass one value per geometry.
path : {'geodesic', 'rhumb'}, optional
    Route for inserted geographic vertices. ``None`` keeps each stored edge;
    ``'geodesic'`` follows the shortest route on the measuring surface and is planar for
    projected or CRS-free inputs; ``'rhumb'`` follows a constant-bearing route
    and requires a geographic CRS. ``fraction`` is measured along the selected
    route.
", r"

Returns
-------
GeometryArray
    One segmentized geometry per row (kinds preserved).

");
    post: concat!(
        r"
metric : {'cartesian'} or Sphere, optional
    Measuring surface. ``None`` uses the CRS metric; ``'cartesian'`` requires
    Planar Space. ``Sphere()`` selects the CRS authalic sphere and
    ``Sphere(radius)`` selects a positive finite radius in meters. An explicit
    route cannot be combined with ``'cartesian'``.
",
        unit_parameter_doc!(),
        r"    The override applies only to ``max_length``; ``fraction`` has no unit
    and cannot be combined with ``unit``. Physical route distances are meters."
    );
    tail: r"
Raises
------
CRSError
    If ``unit='meters'`` is requested and the CRS lacks linear axis units, or
    ``path='rhumb'`` is requested without a geographic CRS.
GeometryError
    If neither or both constraints are supplied, ``max_length`` is not a
    positive finite number, ``fraction`` is outside ``(0, 1]``, ``unit`` is
    combined with ``fraction``, an explicit route uses ``metric='cartesian'``,
    or ``unit='meters'`` is requested for a CRS-free geometry.
OverflowError
    If endpoint-preserving binary64 output cannot satisfy ``max_length``.
ResourceLimitError
    If generated coordinates exceed the output budget.

Examples
--------
>>> import gometry as gm
>>> gm.LineString([(0, 0), (4, 0)]).segmentize(2).to_wkt()
'LINESTRING (0 0, 2 0, 4 0)'
>>> # On a geographic CRS the bound is meters along the ellipsoid.
>>> line = gm.LineString([(0, 0), (1, 0)], space=gm.Space(crs=4326))
>>> len(list(line.segmentize(20_000).coords))
7";
}

method_doc! {
    doc_normalize;
    body: r"Return a geometry in canonical (normalized) form. The canonical form is the
lexicographically smallest equivalent presentation: parts sort ascending,
lines take their smaller direction (closed lines the smallest rotation), and
polygon rings lead with their minimum vertex under RFC 7946 winding
(exterior counter-clockwise, holes clockwise).";
    scalar: r"

Returns
-------
Geometry
    The canonical form (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    The canonical form of every element (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> messy = gm.from_wkt('MULTIPOINT ((1 1), (0 0))')
>>> messy.normalize().to_wkt()
'MULTIPOINT ((0 0), (1 1))'";
}

method_doc! {
    doc_linearize;
    body: r"Replace curves and surfaces with simple features.

Each circular arc becomes equal-angle chords through both of its stored
endpoints, as PostGIS ``ST_CurveToLine`` produces, and Z and M vary linearly
along the arc through its middle control point. ``CircularString`` and
``CompoundCurve`` become ``LineString``; ``CurvePolygon`` and ``Triangle``
become ``Polygon``; ``MultiCurve`` becomes ``MultiLineString``; and
``MultiSurface``, ``PolyhedralSurface`` and ``TIN`` become ``MultiPolygon``.
Straight-edged surfaces convert exactly, and simple features return
unchanged. The Space and coordinate axes are preserved.

Parameters
----------
quadrant_segments : int, optional
    Chords per quarter circle, at least 1. The default is 32, as in PostGIS.
max_deviation : float, optional
    Largest distance between an arc and its chords, in coordinate units. Pass
    at most one of ``quadrant_segments`` and ``max_deviation``.";
    scalar: r"

Returns
-------
Geometry
    The geometry with every arc replaced by chords.

Raises
------
GeometryError
    If both parameters are given, or either is not positive.
ResourceLimitError
    If the chords would exceed the generated-vertex limit.

";
    array: r"

Returns
-------
GeometryArray
    One geometry per row with every arc replaced by chords.

Raises
------
GeometryError
    If both parameters are given, or either is not positive.
ResourceLimitError
    If the chords for a row would exceed the generated-vertex limit.

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> arc = gm.CircularString([(0, 0), (1, 1), (2, 0)])
>>> arc.linearize(quadrant_segments=1).to_wkt()
'LINESTRING (0 0, 1 1, 2 0)'
>>> len(arc.linearize().coords)
65";
}

method_doc! {
    doc_reverse;
    body: r"Reverse the vertex order of a geometry. Linework retains every stored
vertex and its active Z/M ordinates, including equal-X/Y vertices, in reverse
order.";
    scalar: r"

Returns
-------
Geometry
    The geometry with vertex order reversed (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One reversed geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> line = gm.LineString([(0, 0), (1, 1), (2, 2)])
>>> line.reverse().to_wkt()
'LINESTRING (2 2, 1 1, 0 0)'";
}

method_doc! {
    doc_orient_polygons;
    body: r"Orient polygon rings to a consistent winding.

Parameters
----------
ccw : bool, default True
    ``True`` (default): exterior CCW, holes CW; ``False`` flips.";
    scalar: r"

Returns
-------
Geometry
    The geometry with ring winding normalized (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One reoriented geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> cw = gm.Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])
>>> cw.orient_polygons().exterior.is_ccw
True";
}

method_doc! {
    doc_swap_xy;
    body: r"Swap the X and Y ordinate of every coordinate (Z/M untouched). The axis-
order repair for data delivered latitude-first: gometry is always ``(x, y)``
= ``(lon, lat)``, so latitude-ordered input swaps once on ingest.";
    scalar: r"

Returns
-------
Geometry
    The geometry with X and Y swapped (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One swapped geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> latitude_first = gm.Point(52.5, 13.4)
>>> latitude_first.swap_xy().to_wkt()
'POINT (13.4 52.5)'";
}

method_doc! {
    doc_quantize;
    body: r"Round coordinates to a fixed number of decimal places.

Parameters
----------
precision : int
    Decimal places to keep. Negative values round to tens, hundreds, and so
    on. Every present X/Y/Z/M ordinate is rounded independently, with ties to
    even, as with Python's ``round``. The decimal result is rounded once to
    binary64.";
    scalar: r"

Returns
-------
Geometry
    The rounded geometry (same kind as the input; vertices preserved).

";
    array: r"

Returns
-------
GeometryArray
    One rounded geometry per row (kinds preserved).

";
    tail: r"
Raises
------
GeometryError
    If a rounded coordinate is outside the finite binary64 range.

Examples
--------
>>> import gometry as gm
>>> gm.Point(2.3479218, 48.8589321).quantize(3).to_wkt()
'POINT (2.348 48.859)'";
}

method_doc! {
    doc_subdivide;
    body: r"Split geometry into parts of bounded complexity. Recursively clips
across the longer axis until every part has at most ``max_vertices``
coordinates (the PostGIS ``ST_Subdivide`` shape). Spherical linework and Chart
linework whose admitted longitude branch cannot use a literal rectangular cut
are divided at source vertices, as is linework with no representable cut. Parts cover
the input up to binary64 rounding at constructed cut vertices. Source
ordinates are carried where meaningful; synthesized clip vertices use the
operation's natural XY result. On geographic input, recursively generated cut
vertices remain traced to their original source edges, including across seam
pieces; they are not re-interpolated from an edge fragment created by an earlier
cut.

Parameters
----------
max_vertices : int, default 256
    Maximum coordinates per part (at least ``8``).";
    scalar: r"

Returns
-------
GeometryArray
    The parts of the input geometry, in input order.

";
    array: r"

Returns
-------
ListArray of GeometryArray
    One ragged group of parts per input geometry, in input order (row ``i``
    is ``self[i].subdivide(...)``).

";
    tail: r"
Raises
------
GeometryError
    If ``max_vertices`` is below ``8``.
OverflowError
    If exact partitioning cannot produce parts within the requested bound.
ResourceLimitError
    If generated output exceeds its budget.

Examples
--------
>>> import gometry as gm
>>> parts = gm.LineString([(i, 0) for i in range(20)]).subdivide(max_vertices=8)
>>> len(parts)
4";
}

method_doc! {
    doc_affine_transform;
    body: r"Apply a 2D affine transform ``(a, b, d, e, xoff, yoff)`` to a geometry.

Parameters
----------
matrix : sequence of float
    The six affine coefficients (a, b, d, e, xoff, yoff).";
    scalar: r"

Returns
-------
Geometry
    The transformed geometry (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One transformed geometry per row (kinds preserved).

";
    tail: r"
Raises
------
GeometryError
    If ``matrix`` is not 6 finite numbers.

Examples
--------
>>> import gometry as gm
>>> gm.LineString([(0, 0), (1, 1)]).affine_transform([2, 0, 0, 2, 1, 1]).to_wkt()
'LINESTRING (1 1, 3 3)'";
}

method_doc! {
    doc_translate;
    body: r"Translate a geometry by ``(x_offset, y_offset)``.

Parameters
----------
x_offset, y_offset : float
    Offsets along the X and Y axes.";
    scalar: r"

Returns
-------
Geometry
    The transformed geometry (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One transformed geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.Point(1, 2).translate(10, 20).to_wkt()
'POINT (11 22)'";
}

method_doc! {
    doc_rotate;
    body: r"Rotate a geometry about an origin.

Parameters
----------
angle : float
    Rotation angle (degrees by default; radians if ``radians=True``).

origin : str or sequence of float, optional
    Transform origin: ``'centroid'`` (default), ``'center'``, or an ``(x,
    y)`` point.

radians : bool, optional
    Interpret ``angle`` in radians instead of degrees.";
    scalar: r"

Returns
-------
Geometry
    The transformed geometry (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One transformed geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.Point(1, 0).rotate(90, origin=(0, 0)).quantize(6).to_wkt()
'POINT (0 1)'";
}

method_doc! {
    doc_scale;
    body: r"Scale a geometry about an origin.

Parameters
----------
x_factor, y_factor : float
    Scale factors along the X and Y axes; ``y_factor`` defaults to ``x_factor``.

origin : str or sequence of float, optional
    Transform origin: ``'centroid'`` (default), ``'center'``, or an ``(x,
    y)`` point.";
    scalar: r"

Returns
-------
Geometry
    The transformed geometry (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One transformed geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.box(0, 0, 1, 1).scale(2, 2, origin=(0, 0)).bounds
(0.0, 0.0, 2.0, 2.0)";
}

method_doc! {
    doc_skew;
    body: r"Skew (shear) a geometry about an origin.

Parameters
----------
x_angle, y_angle : float, default 0.0
    Shear angles along the X and Y axes (degrees by default; radians if
    ``radians=True``).

origin : str or sequence of float, optional
    Transform origin: ``'centroid'`` (default), ``'center'``, or an ``(x,
    y)`` point.

radians : bool, optional
    Interpret ``x_angle``/``y_angle`` in radians instead of degrees.";
    scalar: r"

Returns
-------
Geometry
    The transformed geometry (same kind as the input).

";
    array: r"

Returns
-------
GeometryArray
    One transformed geometry per row (kinds preserved).

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.Point(0, 2).skew(x_angle=45, origin=(0, 0)).quantize(6).to_wkt()
'POINT (2 2)'";
}

#[path = "unary_transform_affine.rs"]
mod unary_transform_affine;
#[path = "unary_transform_offset.rs"]
mod unary_transform_offset;
