use pyo3::prelude::*;
use pyo3::types::PyAny;

use crate::{DefaultedF64Input, DistanceUnit, F64Param, PyGeometry, PyGeometryArray};

// Numpydoc text lives in `doc_<op>!()` string macros; methods attach it via `#[doc = ...]`.

method_doc! {
    doc_boundary;
    body: r"Return the topological boundary of the geometry's occupied support.";
    scalar: r"

Returns
-------
MultiPoint, LineString, MultiLineString, or GeometryCollection
    Boundary-location cells, one dimension below the effective dimension of
    the occupied support. A Polygon or MultiPolygon is evaluated as one union
    of polygonal support, so internal edges, collapsed interior spans, and
    ring edges outside that support are omitted. A GeometryCollection is
    processed member by member; non-empty member occurrences are retained.

Notes
-----
In a geographic CRS, seam aliases and all longitudes at a pole identify the
same vertex. Edges introduced only by a chart cut or pole closure are not
boundaries, although a seam vertex may appear where the geographic line
emitter splits a run. The CRS and coordinate epoch are preserved; coordinates
are not transformed. Source Z/M values are kept where emitted vertices have
unambiguous ordinates; an axis is dropped when an emitted vertex has no value.
Typed empty inputs keep their dimension-appropriate empty boundary.

Raises
------
CRSError
    If the declared CRS cannot be resolved to a topology frame.
InvalidGeometryError
    If a geographic coordinate read by boundary is outside its CRS domain.
ResourceLimitError
    If exact work exceeds the generated-item or embedding-search budget.
OverflowError
    If emitted cells cannot preserve the exact topology in binary64.

";
    array: r"

Returns
-------
GeometryArray
    One boundary per row, retaining missing rows.

Notes
-----
Each row is processed independently. Non-missing outputs retain their row's
CRS and coordinate epoch. Output coordinate axes reflect ordinates available
at every emitted vertex.

Raises
------
CRSError
    If the declared CRS cannot be resolved to a topology frame.
InvalidGeometryError
    If a geographic coordinate read by boundary is outside its CRS domain.
ResourceLimitError
    If exact work exceeds the generated-item or embedding-search budget.
OverflowError
    If emitted cells cannot preserve the exact topology in binary64.

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.box(0, 0, 2, 2).boundary().to_wkt()
'LINESTRING (0 0, 2 0, 2 2, 0 2, 0 0)'";
}

method_doc! {
    doc_build_area;
    body: r"Assemble linework into one areal geometry. Input ordinates are carried
where vertices can be sourced; otherwise the mathematically planar result is XY.
When returned polygons retain different coordinate axes, they remain separate
members of a GeometryCollection rather than being promoted or flattened. The
GeometryArray method processes rows independently; to assemble linework from
several geometries as one area, combine them into one GeometryCollection first.";
    scalar: r"

Returns
-------
Polygon, MultiPolygon, or GeometryCollection
    The maximal areal geometry covered by the input. A GeometryCollection is
    returned only when multiple output polygons retain different coordinate axes;
    each polygon member preserves its own ordinates.

";
    array: r"

Returns
-------
GeometryArray
    One areal geometry per input row; missing rows remain missing.

";
    tail: r"
Raises
------
InvalidGeometryError
    If the area cannot be assembled from the input linework.

Examples
--------
>>> import gometry as gm
>>> edges = [[(0,0),(2,0)],[(2,0),(0,2)],[(0,2),(0,0)]]
>>> gm.MultiLineString(edges).build_area().to_wkt()
'POLYGON ((0 0, 2 0, 0 2, 0 0))'";
}

method_doc! {
    doc_centroid;
    body: r"Center of mass on the selected measuring surface. Geographic input uses
the CRS ellipsoid by default; ``metric=Sphere()`` selects a sphere, with an
optional radius in meters. Regions contribute area, curves contribute length,
and points contribute equal mass; only the highest-dimensional mass contributes.
The result is projected radially onto that surface and returned as an XY point in
the source Space. Z and M do not contribute to mass. Empty input returns
``POINT EMPTY``; a nonempty input with no net direction returns ``POINT (0 0)``.
``metric='cartesian'`` selects coordinate-plane measurement and requires a
Planar Space. Geographic input crossing the antimeridian is handled in its
declared Space.

Parameters
----------
metric : {'cartesian'} or Sphere, optional
    ``None`` uses the CRS metric; ``'cartesian'`` requires Planar Space.
    ``Sphere()`` or ``Sphere(radius)`` selects a sphere for a geographic CRS.
    ``Sphere()`` uses the CRS authalic radius; an explicit positive finite
    radius is in meters. The selection changes measurement, not the source
    Space.
";
    scalar: r"

Returns
-------
Point
    Area/length-weighted center; may lie outside the geometry.

";
    array: r"

Returns
-------
GeometryArray[Point]
    One centroid per row; missing rows remain missing. Empty geometries produce
    ``POINT EMPTY``.

";
    tail: r"See Also
--------
point_on_surface : A representative point guaranteed on the geometry.
polylabel : Pole of inaccessibility (best label anchor).

Raises
------
CRSError
    If the selected metric is incompatible with the source CRS.
InvalidGeometryError
    If geographic measurement encounters a latitude outside the source CRS's
    pole limits.

Examples
--------
>>> import gometry as gm
>>> (gm.box(0, 0, 2, 4).centroid()).to_wkt()
'POINT (1 2)'";
}

method_doc! {
    doc_concave_hull;
    pre: r"Return one source-conforming concave hull of the complete represented
geometry, including retained linework and selected filled regions. Planar and
Spherical Spaces are supported; Chart Space must be converted with ``to_space``.
The selected metric scores complete retained edges without changing their source
model. Original source locations supply scores and ordinates; scaffold-only
corners are never treated as input sites. Z and M come from retained source
correspondences; an ordinate axis is omitted when any published boundary site
lacks it.

Parameters
----------";
    scalar: (r#"
concavity : float, default 2.0
    Controls the distance guards on a candidate boundary edge of length ``L``.
    For positive values, a source location must be no farther than
    ``L / concavity`` from the complete edge and strictly closer than that
    limit to at least one endpoint. ``0`` disables both ratio guards. Must be
    finite and non-negative. The greedy result is not monotone in this value.
length_threshold : float, default 0.0
    Keep candidate edges at or below this selected-metric length. Must be finite
    and non-negative, in the selected metric's units. For fixed input and
    ``concavity``, increasing the threshold cannot shrink the published hull.
    Planar geographic edges retain their literal source paths; Spherical edges
    retain their spherical paths.
metric : {"cartesian"} or Sphere or None, default None
    Select Cartesian measurement for Planar Space or a spherical measuring
    surface for geographic Space. Omission uses the CRS-based default.
unit : {"meters"} or None, default None
    Interpret ``length_threshold`` in meters. Without this option, Planar
    measurements use the metric's native linear or coordinate units; geographic
    physical measurements are in meters.
allow_holes : bool, default False
    By default the hull has one connected complement component: bounded planar
    gaps and all but the selected spherical exterior are filled. ``True``
    permits holes but does not require them.
"#, r"

Returns
-------
Point, LineString, or Polygon
    One hull enclosing the complete source support. Empty inputs return an empty
    Polygon; lower-dimensional support may return a Point or LineString.

");
    array: (r#"
concavity : float or sequence of float, default 2.0
    Controls the distance guards on candidate boundary edges. For positive
    values, a source location must be no farther than ``L / concavity`` from
    the complete edge of length ``L`` and strictly closer than that limit to at
    least one endpoint. ``0`` disables both guards. A scalar applies to every
    geometry, or pass one value per row. Values must be finite and non-negative.
length_threshold : float or sequence of float, default 0.0
    Keep edges at or below this selected-metric length. A scalar applies to
    every row, or pass one value per geometry. Values must be finite and
    non-negative, in the selected metric's units. For fixed input and concavity,
    a larger threshold cannot shrink the published hull.
metric : {"cartesian"} or Sphere or None, default None
    Select Cartesian measurement for Planar Space or a spherical measuring
    surface for geographic Space. Omission uses the CRS-based default.
unit : {"meters"} or None, default None
    Interpret length thresholds in meters. Without this option, Planar
    measurements use the metric's native linear or coordinate units; geographic
    physical measurements use meters.
allow_holes : bool, default False
    Whether the hull may retain holes. ``True`` permits but does not require
    them; the scalar choice applies to every present row.
"#, r"

Returns
-------
GeometryArray
    One hull per row, retaining missing rows. Each nonempty result encloses the
    complete source support and is a Point, LineString, or Polygon.

");
    post: "";
    tail: r"
Raises
------
GeometryError
    If a parameter is non-finite or negative, Chart Space is used, or the
    source-conforming hull cannot be represented as one connected Polygon.
CRSError
    If the CRS cannot provide the selected metric or a physical geographic
    coordinate is outside its longitude/latitude domain.

See Also
--------
convex_hull : Smallest convex set containing the geometry (planar).

Examples
--------
>>> import gometry as gm
>>> mp = gm.MultiPoint([(0, 0), (2, 0), (2, 2), (0, 2), (1, 0.2)])
>>> hull = mp.concave_hull(concavity=1.0)
>>> hull.geometry_type
'Polygon'";
}

method_doc! {
    doc_convex_hull;
    body: r"Compute the convex hull of the geometry in a Planar or Spherical Space.
Convert geographic input to a Planar Space with ``to_space`` when a cut chart is
needed. Source vertices retained by the hull keep their
ordinates. Geographic hull construction can add chart-support vertices on
producer root edges; see the geometry guide's ``Z/M under operations`` section
for how their ordinates are carried. When several input vertices share an XY
position, the first in storage order is the copied survivor.";
    scalar: r"

Returns
-------
Point, LineString, or Polygon
    The convex hull; degenerate inputs reduce dimension.

";
    array: r"

Returns
-------
GeometryArray
    One convex hull per row.

";
    tail: r"Raises
------
GeometryError
    If selected hull vertices have different coordinate axis layouts.

See Also
--------
concave_hull : Concave hull that can follow non-convex outlines.

Examples
--------
>>> import gometry as gm
>>> pts = gm.MultiPoint([(0, 0), (2, 0), (1, 1), (0, 2), (2, 2)])
>>> pts.convex_hull().to_wkt()
'POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))'";
}

method_doc! {
    doc_envelope;
    body: r"Return an XY enclosure in the input's complete Space. Planar and Chart
values keep their coordinate-aligned envelope. Spherical values use selected
support bounds and conservatively approximated spherical rectangle edges, so
curved source arcs and selected poles remain enclosed. Latitude-degenerate
point sets retain every source point on their parallel. Empty input returns a
typed empty Polygon; nonempty degenerate bounds keep their Point or LineString
dimension; Full remains Full.

Parameters
----------
tolerance : float or sequence of float, optional
    Non-negative positional accuracy target. A scalar applies to every row.
    Omission selects a scale-aware target for Spherical approximation; exact
    Planar and Chart envelopes need no refinement.
unit : {'meters'} or None, default None
    Unit for the Spherical approximation tolerance. The output always preserves
    the input's Space and epoch.";
    scalar: r"

Returns
-------
Point, LineString, Polygon, or MultiPolygon
    The XY envelope, retaining the input's Space and its degenerate dimension.

";
    array: r"

Returns
-------
GeometryArray
    One XY envelope per row; missing rows remain missing.

";
    tail: r"
Raises
------
InvalidGeometryError
    If coordinates are non-finite or outside the spherical coordinate domain.
ResourceLimitError
    If spherical boundary refinement exceeds its per-row generated-output budget.

Examples
--------
>>> import gometry as gm
>>> gm.LineString([(0, 0), (3, 1)]).envelope().to_wkt()
'POLYGON ((0 0, 3 0, 3 1, 0 1, 0 0))'";
}

method_doc! {
    doc_extremes;
    body: r"Return the west, south, east, and north extreme vertices of the
geometry (numeric X/Y; ties keep the first vertex in storage order).";
    scalar: r"

Returns
-------
Extremes or None
    The ``(west, south, east, north)`` named tuple, or ``None`` for an empty
    geometry — the same contract as ``bounds`` and the other extent
    accessors.

";
    array: r"

Returns
-------
Extremes
    Four row-aligned ``Point`` arrays as ``(west, south, east, north)``.
    Missing rows stay missing in every column; empty rows degrade to an
    empty point per column.

";
    tail: r"
Examples
--------
>>> import gometry as gm
>>> extremes = gm.box(0, 0, 2, 4).extremes()
>>> assert extremes is not None  # None only for an empty geometry
>>> (extremes.west.to_wkt(), extremes.north.to_wkt())
('POINT (0 0)', 'POINT (2 4)')";
}

method_doc! {
    doc_line_merge;
    body: r"Merge connected LineString parts into longer LineStrings.

Joins occur only at degree-two endpoints, never across branching junctions.
With ``directed=True``, join only a source end to a source start: no component's
coordinate order is reversed.
Directed merging keeps active-distinct endpoint occurrences at a join, so
different Z/M values at the same X/Y are retained as consecutive vertices.
Chart and Spherical endpoints join by physical site, including seam and pole
aliases. Chart publication can insert vertices to preserve authored longitude
travel. Spherical merging retains the original minor great-circle arcs.

Parameters
----------
directed : bool, default False
    Preserve the direction of every source coordinate sequence.";
    scalar: r"

Returns
-------
LineString or MultiLineString
    The merged linework.

";
    array: r"

Returns
-------
GeometryArray
    One merged linework per row.

";
    tail: r"
Raises
------
GeometryTypeError
    If the geometry is not lineal.

Examples
--------
>>> import gometry as gm
>>> a, b = [(0, 0), (1, 1)], [(1, 1), (2, 2)]
>>> (gm.MultiLineString([a, b]).line_merge()).to_wkt()
'LINESTRING (0 0, 1 1, 2 2)'";
}

method_doc! {
    doc_maximum_inscribed_circle;
    pre: r"Solve an inscribed circle of a polygonal geometry.
The selected metric measures boundary clearance within the filled source
support, including holes. The result retains the complete source Space.
Empty support has an empty center and NaN radius. Full geographic support
has an infinite radius and a deterministic center.

Parameters
----------";
    scalar: (r"
tolerance : float, optional
    Nonnegative finite absolute optimization target in the selected units.
    Zero requests the highest useful fidelity; None selects a scale-aware target.
", r"

Returns
-------
Circle
    Retained circle solution; polygon construction is deferred until requested.

");
    array: (r"
tolerance : float, optional
    Nonnegative finite absolute optimization target shared by all rows.
    Zero requests the highest useful fidelity; None resolves per row.
", r"

Returns
-------
CircleArray
    Retained circle solutions with vectorized center and radius projections.
    Missing rows remain missing; empty and missing radii are NaN.

");
    post: concat!(r#"
metric : {"cartesian"} or Sphere, optional
    ``None`` uses the CRS metric. ``"cartesian"`` requires Planar Space;
    ``Sphere()`` or ``Sphere(radius)`` selects a physical sphere for geographic
    coordinates. The optional radius is in meters.
"#, unit_parameter_doc!());
    tail: r"
Raises
------
GeometryTypeError
    If the input is not polygonal.
InvalidGeometryError
    If invalid polygonal topology prevents the circle calculation.
GeometryError
    If tolerance is not finite and nonnegative or the metric is not admitted.

See Also
--------
minimum_bounding_circle : Smallest enclosing circle solution.
polylabel : Approximate label anchor from a distinct floating-point search.

Examples
--------
>>> import gometry as gm
>>> circle = gm.box(0, 0, 2, 2).maximum_inscribed_circle()
>>> (circle.center.to_wkt(), circle.radius)
('POINT (1 1)', 1.0)
>>> circle.to_geometry().geometry_type
'Polygon'";
}

method_doc! {
    doc_minimum_bounding_circle;
    body: concat!(r#"Solve a circle enclosing the complete represented geometry.
The selected metric measures distances to source points, curves and filled
regions. The retained center and realization preserve the complete source
Space. Empty support has an empty center and NaN radius.

Parameters
----------
tolerance : float, optional
    Nonnegative finite absolute optimization target in the selected units,
    shared by all rows. Zero requests the highest useful fidelity.
metric : {"cartesian"} or Sphere, optional
    ``None`` uses the CRS metric. ``"cartesian"`` requires Planar Space;
    ``Sphere()`` or ``Sphere(radius)`` selects a geographic measuring sphere.
"#, unit_parameter_doc!());
    scalar: r"

Returns
-------
Circle
    Retained circle solution. Empty input has an empty center and NaN radius.

";
    array: r"

Returns
-------
CircleArray
    Retained circle solutions. Missing rows remain missing; numeric projections
    use NaN for empty and missing rows.

";
    tail: r"
Raises
------
GeometryError
    If the tolerance or measuring surface is invalid, or the physical disk
    cannot be represented on a Planar geographic source branch.

Examples
--------
>>> import gometry as gm
>>> circle = gm.MultiPoint([(0, 0), (4, 0)]).minimum_bounding_circle()
>>> (circle.center.to_wkt(), circle.radius)
('POINT (2 0)', 2.0)";
}

method_doc! {
    doc_minimum_width;
    body: r"Width of the narrowest parallel strip enclosing the geometry.
Uses the complete convex hull, including all disconnected components. Holes
do not reduce the width. This is distinct from minimum clearance and from
the shorter side of the minimum-area rotated rectangle. A point or collinear
support has width zero; empty input has width NaN.

Requires a planar Space and measures XY in its coordinate plane.

Parameters
----------
metric : {'cartesian'} or None, default None
    Use ``'cartesian'`` explicitly when the planar Space has a geographic CRS.
unit : {'meters'} or None, default None
    ``None`` returns native coordinate units. ``'meters'`` requires compatible
    linear axes in the CRS.";
    scalar: r"

Returns
-------
float
    Minimum strip width in the selected units.

";
    array: r"

Returns
-------
numpy.ndarray of float
    Minimum strip widths; NaN for empty and missing rows.

";
    tail: r"
Raises
------
GeometryError
    If the Space is not planar, the measurement metric is not Cartesian,
    or meters are requested without a compatible CRS.
CRSError
    If CRS resolution fails.
OverflowError
    If non-finite coordinates prevent the support calculation.

Examples
--------
>>> import gometry as gm
>>> gm.box(0, 0, 4, 2).minimum_width()
2.0";
}

method_doc! {
    doc_minimum_clearance;
    body: concat!(r"Minimum separation of original logical vertex sites and nonincident retained edges.
Original sites belong to the input's closed support, including its interior.
Duplicate model positions and an original edge's endpoint sites are excluded.
A vertex touching an edge interior has zero clearance. Refinement introduces
no sites. This feature separation is not a universal safe-edit radius.

The selected metric measures the input Space's original curves. Geographic
physical distances default to meters on the CRS ellipsoid. Cartesian projected
distances use native linear units; CRS-free distances use raw units. Explicit
Cartesian measurement of geographic Planar input uses native angular units.
No eligible pair gives infinity, including Empty, a bare Point, a duplicate-only
MultiPoint and boundary-free Full. One surviving original site can still pair
with nonincident retained edges whose endpoints are constructed.

Parameters
----------
metric : None, ``cartesian``, or Sphere, optional
    Measuring metric, independent of the input Space. Cartesian requires a
    planar Space; Sphere requires a geographic CRS. Omitted follows the CRS.
", unit_parameter_doc!());
    scalar: r"

Returns
-------
float
    The minimum clearance distance.

";
    array: r"

Returns
-------
numpy.ndarray
    One clearance distance per row; missing rows give NaN.

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> gm.box(0, 0, 3, 2).minimum_clearance()
2.0";
}

method_doc! {
    doc_minimum_clearance_line;
    body: concat!(r"Return the shortest connector that realizes ``minimum_clearance``.
Clearance is measured on the original curves, without treating any vertices
added during refinement as new clearance sites. As with ``shortest_line``, the
connector preserves the input Space. A physical connector may contain more than
two coordinates when the model's edges differ from the metric geodesic.

No eligible pair gives an empty LineString; actual zero separation gives a
nonempty zero-length line. Missing rows remain missing. Endpoint ordinates come
from the original geometry. For Chart and Spherical geometries, the positions
used to interpolate those ordinates are measured along the curves on the CRS
ellipsoid, regardless of the metric selected for clearance.

A physical connector with a genuine planar longitude-branch, wrapping or pole
conflict raises GeometryError and requires explicit geographic conversion.
Numerical ``minimum_clearance`` remains available in that case.

Parameters
----------
metric : None, ``cartesian``, or Sphere, optional
    Measuring metric; omitted follows the CRS. Cartesian requires planar input.
", unit_parameter_doc!());
    scalar: r"

Returns
-------
LineString
    The realizing connector, preserving the input Space and eligible fields.

";
    array: r"

Returns
-------
GeometryArray
    One realizing line per row.

";
    tail: r"See Also
--------
minimum_clearance : The clearance distance itself.

Examples
--------
>>> import gometry as gm
>>> (gm.box(0, 0, 3, 2).minimum_clearance_line()).to_wkt()
'LINESTRING (0 0, 0 2)'";
}

method_doc! {
    doc_minimum_rotated_rectangle;
    body: r"Minimum-area rotated bounding rectangle. A computed areal rectangle is
returned in XY. A degenerate geographic result that follows source-edge support
can retain resolvable Z/M by the original edge's ellipsoidal arclength; see the
geometry guide's ``Z/M under operations`` section.";
    scalar: r"

Returns
-------
Point, LineString, or Polygon
    The minimum rotated rectangle (degenerate inputs reduce dimension).

";
    array: r"

Returns
-------
GeometryArray
    One rotated rectangle per row.

";
    tail: r"
Raises
------
InvalidGeometryError
    If the rotated rectangle cannot be computed.

Examples
--------
>>> import gometry as gm
>>> rect = gm.box(0, 0, 2, 2).minimum_rotated_rectangle()
>>> gm.equals(rect, gm.box(0, 0, 2, 2))
True";
}

method_doc! {
    doc_node;
    body: r"Node linework by splitting every edge at all intersections. Input
ordinates are carried where possible; unsourceable seam vertices yield XY.";
    scalar: r"

Returns
-------
MultiLineString
    The noded linework.

";
    array: r"

Returns
-------
GeometryArray
    Noded linework per row.

";
    tail: r"
Raises
------
InvalidGeometryError
    If noding fails on the input linework.

Examples
--------
>>> import gometry as gm
>>> lines = gm.MultiLineString([[(0,0),(2,0)],[(1,-1),(1,1)]])
>>> noded = lines.node()
>>> (noded.num_geometries, noded.length)
(4, 4.0)";
}

method_doc! {
    doc_point_on_surface;
    body: r"Representative point guaranteed to lie on the geometry. Geographic input
crossing the antimeridian is interpreted in its declared Space. The point lies inside or on the geometry,
unlike centroid. Planar and Chart polygonal scanline candidates are checked
after rounding, with a source boundary point used when no candidate is covered.
Spherical Space uses spherical geometry rather than treating longitude and
latitude as planar coordinates. The representative is computed in XY and does
not imply source Z/M. On planar polygonal input, the first polygon component
wins when representative chords have equal width. A GeometryCollection uses
its highest-dimensional nonempty support.

See Also
--------
centroid : Area/length-weighted center (may fall outside).
polylabel : Pole of inaccessibility (best label anchor).
";
    scalar: r"

Returns
-------
Point
    A point guaranteed to lie on the geometry.

";
    array: r"

Returns
-------
GeometryArray[Point]
    One point inside or on each row's geometry.

";
    tail: r"
Raises
------
InvalidGeometryError
    If a finite representative point cannot be computed.

Examples
--------
>>> import gometry as gm
>>> square = gm.box(0, 0, 2, 2)
>>> gm.within(square.point_on_surface(), square)
True";
}

method_doc! {
    doc_polygonize;
    body: r"Build polygons from a geometry's own linework, automatically noding
crossings and overlaps. Each geometry is polygonized in isolation; to reconstruct
polygons from a pile of edges pooled across many geometries, use free function
``polygonize_all`` on an iterable of
values. Input ordinates are carried where possible; unsourceable noding seams
yield XY.";
    scalar: r"

Returns
-------
GeometryArray
    The polygons built from the input linework.

";
    array: r"

Returns
-------
ListArray of GeometryArray
    One ragged group of polygons per input geometry, in input order; missing
    rows yield ``None`` groups and present empty rows yield empty groups. Each
    input's OWN linework is polygonized independently (row ``i`` is
    ``self[i].polygonize()``). To pool ALL rows' edges into one graph so a
    ring can close across inputs, use the free function ``polygonize_all``.

";
    tail: r"
See Also
--------
polygonize_all : Pool linework across all supplied geometries.

Raises
------
InvalidGeometryError
    If polygons cannot be assembled from the linework.

Examples
--------
>>> import gometry as gm
>>> a, b = [(0, 0), (1, 0)], [(1, 0), (1, 1)]
>>> edges = gm.MultiLineString([a, b, [(1, 1), (0, 0)]])
>>> edges.polygonize().to_wkt()[0]
'POLYGON ((0 0, 1 0, 1 1, 0 0))'";
}

method_doc! {
    doc_polylabel;
pre: r"Return an approximate most-distant point in a polygon for label placement.
The selected metric measures distance to the boundary of the filled support,
including holes. Geographic inputs retain their Space and use their source
curves rather than a local projected optimum.
Empty geometries return ``POINT EMPTY``.

See Also
--------
maximum_inscribed_circle : Retained inscribed circle with direct center access.
centroid : Area/length-weighted center (may fall outside).
point_on_surface : A representative point guaranteed on the geometry.

Parameters
----------";
    scalar: (r"
tolerance : float, optional
    Nonnegative finite absolute stopping target for the approximate label search,
    interpreted for the CRS (see ``unit``). Zero requests the highest useful
    fidelity.
    Omitted selects a scale-aware tolerance for the geometry.
", r"

Returns
-------
Point
    The pole of inaccessibility.

");
    array: (r"
tolerance : float or sequence of float, optional
    Nonnegative finite absolute stopping target for the approximate label search,
    interpreted for the CRS (see ``unit``) — a scalar applies to every geometry, or pass
    one value per geometry. Zero requests the highest useful fidelity.
    Omitted selects a scale-aware tolerance independently for each geometry.
", r"

Returns
-------
GeometryArray[Point]
    One point per row.

");
    post: concat!(r#"
metric : {"cartesian"} or Sphere, optional
    ``None`` uses the CRS metric. ``"cartesian"`` requires Planar Space;
    ``Sphere()`` or ``Sphere(radius)`` selects a physical sphere for geographic
    coordinates. The optional radius is in meters.
"#, unit_parameter_doc!());
    tail: r"
Raises
------
GeometryError
    If an explicit ``tolerance`` is not nonnegative and finite.
InvalidGeometryError
    If the pole of inaccessibility cannot be computed.

Examples
--------
>>> import gometry as gm
>>> gm.box(0, 0, 2, 2).polylabel().to_wkt()
'POINT (1 1)'";
}

macro_rules! doc_sample_points {
    (scalar) => {
        concat!(doc_sample_points!(@pre), r#"
count : int
    Number of points to draw (``>= 0``).
seed : int, numpy.random.Generator, or None, default None
    An integer reproduces the sample stream. A Generator advances once to
    seed the native stream. ``None`` uses fresh entropy.
metric : {"cartesian"} or Sphere, optional
    ``None`` uses the CRS metric. ``"cartesian"`` requires Planar Space;
    ``Sphere()`` or ``Sphere(radius)`` selects a physical sphere for geographic
    coordinates. ``Sphere()`` uses the CRS authalic radius; an explicit
    positive finite radius is in meters.
"#, r"

Returns
-------
GeometryArray
    The ``count`` sampled points.

", doc_sample_points!(@tail))
    };
    (array) => {
        concat!(doc_sample_points!(@pre), r#"
count : int or iterable of int
    Number of points to draw per row (``>= 0``). A scalar broadcasts;
    otherwise pass one count per row.
seed : int, iterable of int, numpy.random.Generator, or None, default None
    Seed for the deterministic sample stream. A scalar derives a distinct
    stream for every row; otherwise pass one explicit seed per row. A Generator
    advances once per call. ``None`` uses fresh entropy.
metric : {"cartesian"} or Sphere, optional
    ``None`` uses the CRS metric. ``"cartesian"`` requires Planar Space;
    ``Sphere()`` or ``Sphere(radius)`` selects a physical sphere for geographic
    coordinates. ``Sphere()`` uses the CRS authalic radius; an explicit
    positive finite radius is in meters.
"#, r"

Returns
-------
ListArray
    One ``GeometryArray`` of ``count`` sampled points per row.

", doc_sample_points!(@tail))
    };
    (@pre) => {
        r"Random points on the geometry. The sample space is its highest
dimension: area weighted for areal input, length
weighted for lineal input, and equal weight across point atoms.

Physical sampling is uniform in surface area or along the retained curve's
physical arclength. Planar keeps literal coordinate-plane paths and longitude
sheets, Chart keeps its lifted coordinate paths, and Spherical keeps its
great-circle arcs. Geographic coordinates default to the CRS ellipsoid.

An explicit ``metric`` selects another measurement surface without changing
the source Space or its stored paths.
Sampling has no ``unit`` option: it has no distance-valued output or threshold,
so a constant unit rescaling cancels from its weights.

``metric='cartesian'`` requires Planar Space and uses literal coordinate-plane
measure. For example, a horizontal Planar line from 170° to -170° contributes
340 coordinate units, not the 20° seam crossing of a Chart line.

Each logical
member contributes separately, so overlapping members retain their sampling
multiplicity. A zero-area polygon falls back to its linework, and zero-length
linework falls back to vertices, like centroid.

An integer ``seed`` reproduces the same points for the same input and measure.
A broadcast seed derives distinct streams by logical row index; row zero agrees
with a scalar call. An explicit seed for a row uses the scalar stream for that
seed.

An empty geometry has nothing to sample and yields no points. Results retain
the input Space. Sampled points are new XY locations, so
they have no source Z/M.

Parameters
----------"
    };
    (@tail) => {
        r"
Raises
------
GeometryError
    If ``count`` or ``seed`` is invalid.
ResourceLimitError
    If ``count`` exceeds the generated-output budget.

Examples
--------
>>> import gometry as gm
>>> square = gm.box(0, 0, 10, 10)
>>> pts = square.sample_points(5, seed=42)
>>> (len(pts), all(p is not None and gm.within(p, square) for p in pts))
(5, True)"
    };
}

method_doc! {
    doc_self_intersections;
    body: r"Return points where the geometry coincides with itself. Reports proper linework
self-crossings, non-adjacent touches, the endpoints of collinear overlaps
(spikes and backtracks), contact between distinct parts, and duplicate point
coordinates; legal adjacent shared vertices, ring closures, and removable
repeated consecutive vertices are not nodes. For point/lineal input the
result is non-empty exactly when is_simple is ``False``; areal input
diagnoses its rings' linework, and collections are diagnosed recursively.
Geographic diagnostics follow the CRS longitude quotient; projected and
CRS-free geometry remains planar. Points are XY only.";
    scalar: r"

Returns
-------
GeometryArray
    The distinct self-intersection points.

";
    array: r"

Returns
-------
ListArray
    One ``GeometryArray`` of distinct self-intersection points per
    element; missing rows yield ``None`` groups.

";
    tail: r"Examples
--------
>>> import gometry as gm
>>> cross = gm.from_wkt('LINESTRING (0 0, 1 1, 1 0, 0 1)')
>>> cross.self_intersections().to_wkt()
['POINT (0.5 0.5)']";
}

method_doc! {
    doc_unique_points;
    body: r"Distinct vertices in first-occurrence order. Vertices compare by exact
structural identity (every active ordinate by bit pattern, the
``equals_identical`` notion), so XYZ points that differ only in Z stay
distinct.";
    scalar: r"

Returns
-------
MultiPoint or GeometryCollection
    The distinct vertices. Homogeneous surviving vertices use a ``MultiPoint``;
    when surviving vertices carry different axis layouts, a ``GeometryCollection``
    of ordered ``Point`` members preserves each layout without promotion or loss.
    An empty input returns a typed ``MULTIPOINT EMPTY``.

";
    array: r"

Returns
-------
GeometryArray
    One distinct-vertex result per row: a ``MultiPoint`` for homogeneous rows or
    a ``GeometryCollection`` of ordered ``Point`` members for heterogeneous rows.

";
    tail: r"Notes
-----
A heterogeneous result follows ordinary ``GeometryCollection`` semantics:
``is_simple`` is false by convention and structural equality remains type-sensitive.
Mixed-axis and collection exports use WKB for Arrow interchange; see
[Arrow & storage](../ecosystem/arrow.md).

See Also
--------
remove_repeated_points : Collapse consecutive duplicate vertices in place, keeping the geometry kind.

Examples
--------
>>> import gometry as gm
>>> loop = gm.LineString([(0, 0), (1, 1), (0, 0), (2, 2)])
>>> loop.unique_points().to_wkt()
'MULTIPOINT ((0 0), (1 1), (2 2))'";
}

method_doc! {
    doc_voronoi;
    body: r"Construct a Voronoi diagram from the geometry's vertices.

Planar sites use Cartesian distance in their coordinate plane, including when
they have a geographic CRS. Spherical sites use great-circle distance over the
whole surface. Chart sites require conversion to a Planar or Spherical Space.
Outputs retain the sites' complete Space.

Distinct sites retain first-occurrence order. A clipped cell with no area
remains a typed empty cell in that position. One spherical site owns Full or
the supplied clip. Shared cell boundaries are published once and reused by
both adjacent cells.

Parameters
----------
output : {'polygons', 'edges'}
    Return clipped Voronoi cells or the internal Voronoi edges. The polygon
    form omits ``output``; edge output requires ``output='edges'`` and excludes
    the clip polygon's exterior boundary.
tolerance : float or None, optional
    Finite nonnegative publication target in meters for Spherical sites.
    None selects the automatic target of 0.1 meters; zero requests the highest
    useful accuracy. The target guides refinement, not site snapping or
    merging, and is not a guaranteed error bound. Planar diagrams already use
    their fixed construction precision and do not require refinement.
metric : {'cartesian'} or Sphere, optional
    ``None`` selects the model-defined distance. ``'cartesian'`` requires
    Planar Space; a Sphere requires Spherical Space. The sphere radius affects
    meter-valued accuracy, not the ideal diagram.
clip : Polygon or MultiPolygon, optional
    Restrict the diagram to this region in the same complete Space.
    ``None`` selects the padded coordinate domain for Planar sites or the
    complete surface for Spherical sites. A clip can disconnect or remove a
    cell; its vertices do not become sites or source-field contributors.";
    scalar: r"

Returns
-------
GeometryArray[Polygon | MultiPolygon] or GeometryArray[LineString]
    The selected output for the scalar geometry's vertices.
";
    array: r"

Returns
-------
ListArray[GeometryArray[Polygon | MultiPolygon]] or ListArray[GeometryArray[LineString]]
    One ragged group of the selected output per input geometry, in input order.
";
    tail: r"
Raises
------
OverflowError
    If the output cannot be represented in binary64.
ResourceLimitError
    If generated output or the embedding search exceeds its budget.
InvalidGeometryError
    If the clip or constructed diagram cannot be admitted for publication.
GeometryError
    If the input is in Chart Space or the selected metric does not match the model.

Examples
--------
>>> import gometry as gm
>>> sites = gm.MultiPoint([(0, 0), (2, 0), (1, 2)])
>>> len(sites.voronoi())
3
>>> len(sites.voronoi(output='edges'))
3";
}

macro_rules! doc_triangulation_output {
    () => {
        r"This returns triangle geometries. For vertex indices and source rings from
Planar polygons, use ``triangle_mesh()`` instead.

Point-site Delaunay uses the Planar coordinate plane or Spherical
great-circle model; Chart point sites must be converted to Planar or Spherical
Space. Region Earcut and constrained triangulation retain the source Space and
edge model. Selecting a Sphere for a geographic region does not reinterpret its
source edges or source ordinates.

"
    };
}

macro_rules! doc_triangulate {
    (scalar) => {
        concat!(
            r"Triangulate geometry with an explicit algorithm.

",
            doc_triangulation_output!(),
            r#"Parameters
----------
method : {'earcut', 'delaunay', 'constrained'}
    Required algorithm choice: ``earcut`` triangulates polygon interiors,
    ``delaunay`` triangulates input vertices, and ``constrained`` preserves
    polygon boundaries. Delaunay methods resolve exact cocircular ties with
    a canonical rule keyed by lexicographic XY coordinates, independent of
    insertion order.
metric : {"cartesian"} or Sphere, optional
    For point-site Delaunay, ``None`` follows the Space model: Planar uses
    Cartesian and Spherical uses great-circle distance; Chart point sites are
    unsupported. For region operations, ``None`` uses the CRS-native metric
    while retaining the source model, including geographic-CRS Planar regions.
    ``"cartesian"`` requires Planar Space. ``Sphere()`` or ``Sphere(radius)``
    requires a geographic CRS and selects spherical physical measurements
    without changing source edges or ordinates; point-site Delaunay also
    requires Spherical Space. The default radius is authalic; an explicit radius
    is in meters. Delaunay adjacency is radius-independent.
tolerance : float, optional
    Nonnegative point-site accuracy target, in coordinate units for Planar
    Space or meters for Spherical Space. Valid with ``method='delaunay'``.
    Direct site triangles retain their original corners and use the source
    predicates' full numerical precision for every target. Zero requests the
    highest useful accuracy; a target never permits site snapping.
min_angle : float, optional
    Minimum triangle angle in degrees, finite from 0 through 180. Zero disables
    the angle target. Valid with ``method='constrained'``.

max_area : float, optional
    Positive finite maximum area in the selected metric. Cartesian uses squared
    coordinate units; physical geographic metrics use square meters. Valid with
    ``method='constrained'``.

    Setting either option enables
    refinement;
    without either option, duplicate XY sites use their first source
    occurrence and triangle corners preserve the selected source ordinates.
    Refinement inserts Steiner vertices and therefore returns uniform XY.

    Area refinement makes progress independently of an unattainable angle
    target. Targets are best effort: constrained boundaries and a complete
    valid mesh remain mandatory. Boundary samples follow the retained source
    curves, with shared edges using the same samples.

Returns
-------
GeometryArray[Polygon]
    The generated triangles. Delaunay methods return counter-clockwise
    triangles starting at their smallest XY corner, sorted by corner coordinates.

Raises
------
GeometryError
    If a quality constraint is invalid or method-specific options are used
    with the wrong algorithm, or the selected construction cannot be produced.
CRSError
    If the Space model and selected construction metric are incompatible.
OverflowError
    If a boundary Steiner point cannot be represented at float resolution;
    ``operation`` is ``'triangulate'``.
ResourceLimitError
    If refinement exceeds the generated-output budget.
InvalidGeometryError
    If the input polygon is invalid or the triangulation cannot be constructed.

Examples
--------
>>> import gometry as gm
>>> sites = gm.MultiPoint([(0, 0), (2, 0), (1, 2), (1, 0.5)])
>>> tris = sites.triangulate(method='delaunay')
>>> (len(tris), tris.geometry_type[0])
(3, 'Polygon')"#
        )
    };
    (array) => {
        concat!(
            r"Triangulate each geometry with an explicit algorithm.

",
            doc_triangulation_output!(),
            r#"Parameters
----------
method : {'earcut', 'delaunay', 'constrained'}
    Required triangulation algorithm. Delaunay methods resolve exact
    cocircular ties with a canonical rule keyed by lexicographic XY
    coordinates, independent of insertion order.
metric : {"cartesian"} or Sphere, optional
    One selection applies to every row. For point-site Delaunay, ``None``
    follows the Space model: Planar uses Cartesian and Spherical uses
    great-circle distance; Chart point sites are unsupported. For region
    operations, ``None`` uses the CRS-native metric while retaining the source
    model, including geographic-CRS Planar regions. ``"cartesian"`` requires
    Planar Space. ``Sphere()`` or ``Sphere(radius)`` requires a geographic CRS
    and selects spherical physical measurements without changing source edges
    or ordinates; point-site Delaunay also requires Spherical Space. The default
    radius is authalic; an explicit radius is in meters. Delaunay adjacency is
    radius-independent.
tolerance : float, optional
    One nonnegative point-site accuracy target for every row, in coordinate
    units for Planar Space or meters for Spherical Space. Valid with
    ``method='delaunay'``. Original corners and the source predicates' full
    numerical precision are retained for every target. Zero requests the
    highest useful accuracy; distinct sites are never snapped.
min_angle : float or sequence of float, optional
    Minimum triangle angle in degrees; each value must be finite and in
    ``[0, 180]``. Zero disables the angle target. Valid only with
    ``method='constrained'``.

max_area : float or sequence of float, optional
    Maximum area in the selected metric; each value must be positive and finite.
    Cartesian uses squared coordinate units; physical geographic metrics use
    square meters. Valid only with ``method='constrained'``.

    Setting
    either option enables refinement;
    inserted Steiner vertices return uniform XY.

    Each row makes area progress independently of an unattainable angle
    target, retaining a complete valid mesh and its constrained boundaries.
    Targets are best effort. Boundary samples follow retained source curves;
    shared edges use the same samples. Scalar and array rows use the same
    first-occurrence source-site and ordinate policy.

Returns
-------
ListArray of GeometryArray[Polygon]
    One ragged triangle group per input geometry. Delaunay methods return
    counter-clockwise triangles starting at their smallest XY corner,
    sorted by corner coordinates within each group.

Raises
------
GeometryError
    If a quality constraint is invalid or method-specific options are used
    with the wrong algorithm.
CRSError
    If a row's Space model and selected construction metric are incompatible.
OverflowError
    If a boundary Steiner point cannot be represented at float resolution;
    ``operation`` is ``'triangulate'``.
ResourceLimitError
    If refinement exceeds the generated-output budget.
InvalidGeometryError
    If an input polygon is invalid or its triangulation cannot be constructed.

Examples
--------
>>> import gometry as gm
>>> groups = gm.GeometryArray([gm.box(0, 0, 2, 2)]).triangulate(method='earcut')
>>> groups[0].to_wkt()
['POLYGON ((0 2, 0 0, 2 0, 0 2))', 'POLYGON ((2 2, 0 2, 2 0, 2 2))']"#
        )
    };
}

#[path = "unary_constructive_hulls.rs"]
mod unary_constructive_hulls;
#[path = "unary_constructive_mesh.rs"]
mod unary_constructive_mesh;
#[path = "unary_constructive_noding.rs"]
mod unary_constructive_noding;
