---
description: Spatial predicates in gometry — contains, covers, within, intersects, boundary semantics, equality variants, DE-9IM, and vectorized probing.
---

# Spatial predicates

Spatial predicates evaluate exact X/Y topology between two geometries using
adaptive-precision arithmetic, without transforming coordinates or measuring
distance. Both operands must share CRS and epoch metadata; mismatches raise
[`CRSMismatchError`][gometry.CRSMismatchError]. Scalar, array, prepared, and
index queries share identical semantics.

## Predicate vocabulary

All binary predicates are vectorized free functions (`gm.<predicate>(left, right)`).
A geometry probed repeatedly builds an internal edge index automatically after
its first few probes — no `prepare()` step is needed.

| Predicate | True when… | Symmetric |
| --- | --- | --- |
| [`contains`][gometry.contains] | No point of `right` lies outside `left`, and interiors share a point (boundary-only contact fails) | No |
| [`contains_properly`][gometry.contains_properly] | `contains` with no boundary contact at all (`T**FF*FF*`) | No |
| [`covers`][gometry.covers] | Every point of `right` lies in `left` (boundary-inclusive) | No |
| [`within`][gometry.within] / [`covered_by`][gometry.covered_by] | Inverses of `contains` / `covers` | No |
| [`intersects`][gometry.intersects] / [`disjoint`][gometry.disjoint] | Share any point / share no point | Yes |
| [`touches`][gometry.touches] | Meet on boundaries only; interiors disjoint | Yes |
| [`crosses`][gometry.crosses] | Dimension-dependent interior crossing | Yes |
| [`overlaps`][gometry.overlaps] | Same-dimension interior overlap; neither contains the other | Yes |
| [`equals`][gometry.equals] | Topologically identical point sets | Yes |

## Boundary points are not contained

Under OGC Simple Features, a point on a polygon edge fails `contains` and
satisfies `covers` and `touches`. Use [`covers`][gometry.covers] for
boundary-inclusive membership (tile edges, snapped grids, shared borders), and
[`contains_properly`][gometry.contains_properly] to exclude shared boundaries
altogether:

```python exec="on" source="block" result="text"
import gometry as gm

region = gm.box(0, 0, 10, 10)
on_edge = gm.Point(0, 5)
flush = gm.box(0, 0, 5, 5)
inner = gm.box(2, 2, 8, 8)

print("edge point — contains:", gm.contains(region, on_edge), "| covers:", gm.covers(region, on_edge))
print("flush box  — contains:", gm.contains(region, flush), "| contains_properly:", gm.contains_properly(region, flush))
print("inner box  — contains_properly:", gm.contains_properly(region, inner))
```

```python exec="on" html="true"
from _figures import panels
import gometry as gm

region = gm.box(0, 0, 10, 10)
print(panels(
    [
        ("edge point: covers only", {'source': region, 'anchor': gm.Point(0, 5)},
         "The point sits on the polygon's left edge, so covers and touches are true while contains is false."),
        ("interior point: contains & covers", {'source': region, 'result': gm.Point(5, 5)},
         "The point lies strictly inside the polygon interior."),
        ("flush box: contains, not properly", {'source': region, 'query': gm.box(0, 0, 5, 5)},
         "The smaller box shares the lower-left boundary, so contains is true while contains_properly is false."),
        ("interior box: contains_properly", {'source': region, 'result': gm.box(2, 2, 8, 8)},
         "The inner box stays away from the container boundary, satisfying contains_properly."),
    ],
    caption="How boundary contact separates covers, contains, and contains_properly.",
    alt="Four panels compare an edge point, an interior point, a flush box sharing two edges, and a strictly interior box.",
    labels={
        'source': 'container polygon',
        'anchor': 'boundary point (covers)',
        'query': 'shared-boundary box (contains)',
        'result': 'interior target (contains_properly)',
    },
))
```

## Vectorized and coordinate-only probes

Passing a [`GeometryArray`][gometry.GeometryArray] (or sequence of `Geometry | None`)
evaluates in Rust and returns a read-only `bool_` NumPy mask (`False` for
missing rows). Broadcasting follows strict equal-length / scalar-vs-array rules;
for many-to-many matching use [`SpatialIndex`][gometry.SpatialIndex] or
[`gm.join`][gometry.join].

To probe raw coordinates without constructing `Point` objects, pass keyword-only
`x=` and `y=` (interpreted in the left geometry's CRS, including geographic seam
and pole topology):

```python exec="on" source="block" result="text"
import gometry as gm

region = gm.box(0, 0, 10, 10)
probes = gm.GeometryArray([gm.Point(5, 5), gm.Point(20, 20), gm.Point(4, 4)])
print("array mask:", repr(gm.contains(region, probes)))
print("raw x/y:", repr(gm.intersects(region, x=[5, 30], y=[5, 5])))
```

## Geographic coordinates and empty geometries

In a geographic CRS, predicates resolve the CRS-native longitude period, seams,
poles, and prime meridian over straight chart edges (not geodesics); see
[Geographic topology & antimeridian](geographic.md#polar-rings-and-full-turn-edges).

Empty geometries have total DE-9IM semantics: [`equals(empty, empty)`][gometry.equals]
and [`disjoint(empty, anything)`][gometry.disjoint] (including empty–empty) are
`True`, while `contains`, `within`, `intersects`, `touches`, `covers`, and
`overlaps` are `False`.

## Equality semantics and Z/M

Planar predicates ignore Z and M when deciding truth values. Choose the equality
function that matches your contract:

| Question | API | Vertex order | Z/M | CRS/epoch mismatch |
| --- | --- | --- | --- | --- |
| Same XY point set | [`gm.equals(a, b)`][gometry.equals] | Ignored | Ignored | Raises |
| Same coordinate sequence within `tolerance` | [`gm.equals_exact(a, b, tolerance=0.0)`][gometry.equals_exact] | Compared | `include_z` / `include_m` | Raises |
| Exact Python value (hashable) | [`gm.equals_identical(a, b)`][gometry.equals_identical] / scalar `a == b` | Bit-for-bit | Compared | Returns `False` |

```python exec="on" source="block" result="text"
import gometry as gm

a = gm.Point(1.0, 2.0, z=10.0)
b = gm.Point(1.0, 2.0, z=99.0)
print("equals:", gm.equals(a, b), "| equals_exact(include_z=True):", gm.equals_exact(a, b, include_z=True), "| ==:", a == b)
```

## DE-9IM and `MultiLineString` boundaries

Use [`gm.relate(a, b)`][gometry.relate] to compute the 9-character DE-9IM matrix
once and [`gm.relate_pattern(a, b, pattern)`][gometry.relate_pattern] to match
custom masks (`T`, `F`, `0`, `1`, `2`, `*`):

```python exec="on" source="block" result="text"
import gometry as gm

region, probe = gm.box(0, 0, 10, 10), gm.Point(5, 5)
print("DE-9IM:", gm.relate(region, probe), "| contains mask:", gm.relate_pattern(region, probe, "T*****FF*"))
```

`MultiLineString` follows the OGC **mod-2 boundary rule**: an endpoint is on the
boundary only when it appears in an odd number of member `LineString`
boundaries. For two connected segments meeting at `(4, 0)` with outer ends
`(0, 0)` and `(4, 4)`:

| Point | `relate(point, lines)` | `relate(lines, point)` | Role |
| --- | --- | --- | --- |
| `(0, 0)` | `F0FFFF102` | `FF10F0FF2` | Boundary (`covers`, `touches`; not `contains`) |
| `(4, 0)` | `0FFFFF102` | `0F1FF0FF2` | Shared interior node (`contains`, `contains_properly`, `covers`) |
| `(7, 9)` | `FF0FFF102` | `FF1FF00F2` | Exterior (`disjoint`) |
