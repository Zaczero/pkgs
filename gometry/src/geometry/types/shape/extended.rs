//! PostGIS curve and surface values: circular arcs, compound curves, curve polygons, their
//! collections, polyhedral surfaces, TINs and triangles (ISO SQL/MM Part 3 and OGC 06-103r4).
//!
//! These kinds round-trip exactly and are measured in raw coordinate space. Simple-feature
//! operations reject them at their boundary; `linearize` converts them explicitly, so no
//! operation discretizes an arc behind the caller's back.

use super::{
    CoordSeq, CoordinateAxes, GeometryErrorKind, GeometryKind, Result, Shape, SharedSlice,
};
use crate::geometry::circular_arc::{
    circular_string_bounds, circular_string_length, curve_is_closed, curve_polygon_area,
    path_length, sections_are_closed, sections_are_contiguous,
};
use crate::geometry::{Bounds, SharedShapeOwners};

/// A non-empty curve or surface value. Typed empties use [`Shape::Empty`] with the kind.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ExtendedShape {
    /// Consecutive arcs through each `(start, mid, end)` triple: an odd number of at least
    /// three points, where adjacent arcs share an endpoint.
    CircularString(CoordSeq),
    /// Contiguous `LineString` and `CircularString` sections.
    CompoundCurve(Members),
    /// Closed `LineString`, `CircularString` or `CompoundCurve` rings; the first is the
    /// exterior.
    CurvePolygon(Members),
    /// `LineString`, `CircularString` and `CompoundCurve` members.
    MultiCurve(Members),
    /// `Polygon` and `CurvePolygon` members.
    MultiSurface(Members),
    /// `Polygon` patches.
    PolyhedralSurface(Members),
    /// `Triangle` patches.
    Tin(Members),
    /// A closed ring of four points.
    Triangle(CoordSeq),
}

/// The stored contents of a curve or surface: control points or member values.
#[derive(Clone, Copy)]
pub(crate) enum ExtendedParts<'a> {
    /// `CircularString` control points or a `Triangle` ring.
    Coords(&'a CoordSeq),
    /// The members of every composite kind.
    Members(&'a [Shape]),
}

/// Member shapes sharing the container's coordinate axes; never empty.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Members {
    axes: CoordinateAxes,
    members: SharedSlice<Shape>,
}

impl Members {
    pub(crate) const fn axes(&self) -> CoordinateAxes {
        self.axes
    }

    pub(crate) fn as_slice(&self) -> &[Shape] {
        &self.members
    }

    pub(crate) fn shallow_heap_bytes(&self) -> usize {
        self.members.shallow_heap_bytes()
    }
}

impl ExtendedShape {
    pub(crate) const fn kind(&self) -> GeometryKind {
        match self {
            Self::CircularString(_) => GeometryKind::CircularString,
            Self::CompoundCurve(_) => GeometryKind::CompoundCurve,
            Self::CurvePolygon(_) => GeometryKind::CurvePolygon,
            Self::MultiCurve(_) => GeometryKind::MultiCurve,
            Self::MultiSurface(_) => GeometryKind::MultiSurface,
            Self::PolyhedralSurface(_) => GeometryKind::PolyhedralSurface,
            Self::Tin(_) => GeometryKind::Tin,
            Self::Triangle(_) => GeometryKind::Triangle,
        }
    }

    pub(crate) const fn axes(&self) -> CoordinateAxes {
        match self {
            Self::CircularString(coords) | Self::Triangle(coords) => coords.axes(),
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => members.axes(),
        }
    }

    pub(crate) fn parts(&self) -> ExtendedParts<'_> {
        match self {
            Self::CircularString(coords) | Self::Triangle(coords) => ExtendedParts::Coords(coords),
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => ExtendedParts::Members(members.as_slice()),
        }
    }

    /// The members of a multipart kind (`MultiCurve`, `MultiSurface`, `PolyhedralSurface`,
    /// `TIN`), each one part; `None` for single-part kinds.
    pub(crate) fn multipart_members(&self) -> Option<&[Shape]> {
        match self {
            Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => Some(members.as_slice()),
            Self::CircularString(_)
            | Self::CompoundCurve(_)
            | Self::CurvePolygon(_)
            | Self::Triangle(_) => None,
        }
    }

    /// XY extent in raw coordinates, including the bulge of every arc.
    pub(crate) fn bounds(&self) -> Option<Bounds> {
        match self {
            Self::CircularString(coords) => circular_string_bounds(coords),
            Self::Triangle(coords) => Bounds::from_coords(coords),
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => {
                let mut members = members.as_slice().iter().filter_map(Shape::bounds);
                let mut bounds = members.next()?;
                for member in members {
                    bounds.include_bounds(member);
                }
                Some(bounds)
            },
        }
    }

    /// Planar XY length in raw coordinate units; the perimeter for surfaces.
    pub(crate) fn length(&self) -> f64 {
        match self {
            Self::CircularString(coords) => circular_string_length(coords),
            Self::Triangle(coords) => path_length(coords),
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => members.as_slice().iter().map(Shape::length).sum(),
        }
    }

    /// Planar XY area in raw coordinate units: a curve polygon's exterior minus its holes,
    /// summed over surface members. Curves enclose no area.
    pub(crate) fn area(&self) -> f64 {
        match self {
            Self::CircularString(_) | Self::CompoundCurve(_) | Self::MultiCurve(_) => 0.0,
            Self::Triangle(coords) => crate::geometry::polygon_area_measure_with(|visit| {
                visit(coords.xs(), coords.ys(), false);
            }),
            Self::CurvePolygon(rings) => curve_polygon_area(rings.as_slice()),
            Self::MultiSurface(members) | Self::PolyhedralSurface(members) | Self::Tin(members) => {
                members.as_slice().iter().map(Shape::area).sum()
            },
        }
    }

    /// Whether the curve ends where it starts (every member, for `MultiCurve`), or whether a
    /// polyhedral surface or TIN is closed: every patch edge is shared by exactly two patches.
    pub(crate) fn is_closed(&self) -> bool {
        match self {
            Self::CircularString(coords) => coords
                .first()
                .zip(coords.last())
                .is_some_and(|(first, last)| (first.x, first.y) == (last.x, last.y)),
            Self::CompoundCurve(sections) => sections_are_closed(sections.as_slice()),
            Self::MultiCurve(members) => members.as_slice().iter().all(curve_is_closed),
            Self::PolyhedralSurface(patches) | Self::Tin(patches) => {
                surface_is_closed(patches.as_slice())
            },
            Self::CurvePolygon(_) | Self::MultiSurface(_) | Self::Triangle(_) => false,
        }
    }

    /// Stored ordinate payload in bytes across every member.
    pub(crate) fn coordinate_bytes(&self) -> usize {
        match self.parts() {
            ExtendedParts::Coords(coords) => coords.coordinate_bytes(),
            ExtendedParts::Members(members) => members.iter().map(Shape::coordinate_bytes).sum(),
        }
    }

    /// Admit a circular string: an odd number of at least three points.
    pub(crate) fn circular_string(coords: CoordSeq) -> Result<Shape> {
        let n = coords.len();
        if n < 3 || n % 2 == 0 {
            return Err(GeometryErrorKind::message(format!(
                "CircularString requires an odd number of at least 3 points, got {n}"
            )));
        }
        Ok(Shape::Extended(std::sync::Arc::new(Self::CircularString(
            coords,
        ))))
    }

    /// Admit a triangle: one closed ring of exactly four points.
    pub(crate) fn triangle(coords: CoordSeq) -> Result<Shape> {
        if coords
            .first()
            .zip(coords.last())
            .is_some_and(|(a, b)| !crate::geometry::same_active_position(a, b))
        {
            return Err(GeometryErrorKind::message(
                "Triangle ring must end where it starts",
            ));
        }
        if coords.len() != 4 {
            // A closed ring repeats its first vertex; count the vertices a caller wrote.
            return Err(GeometryErrorKind::message(format!(
                "Triangle requires 3 vertices, got {}",
                coords.len().saturating_sub(1)
            )));
        }
        Ok(Shape::Extended(std::sync::Arc::new(Self::Triangle(coords))))
    }

    /// Admit a composite kind from its members. No members is the typed empty value.
    pub(crate) fn composite(
        kind: GeometryKind,
        axes: CoordinateAxes,
        members: Vec<Shape>,
    ) -> Result<Shape> {
        if members.is_empty() {
            return Ok(Shape::Empty(kind, axes));
        }
        for member in &members {
            if member.axes() != axes {
                return Err(GeometryErrorKind::message(format!(
                    "{} members must share its coordinate axes",
                    kind.geometry_type()
                )));
            }
            let member_kind = GeometryKind::of(member);
            if !admits_member(kind, member_kind) {
                return Err(GeometryErrorKind::message(format!(
                    "{} cannot contain {}",
                    kind.geometry_type(),
                    member_kind.geometry_type()
                )));
            }
        }
        if kind == GeometryKind::CurvePolygon && !members.iter().all(curve_is_closed) {
            return Err(GeometryErrorKind::message(
                "CurvePolygon rings must be closed",
            ));
        }
        if kind == GeometryKind::CompoundCurve && !sections_are_contiguous(&members) {
            return Err(GeometryErrorKind::message(
                "CompoundCurve sections must each start where the previous one ends",
            ));
        }
        let members = Members {
            axes,
            members: SharedSlice::from_vec(members),
        };
        let value = match kind {
            GeometryKind::CompoundCurve => Self::CompoundCurve(members),
            GeometryKind::CurvePolygon => Self::CurvePolygon(members),
            GeometryKind::MultiCurve => Self::MultiCurve(members),
            GeometryKind::MultiSurface => Self::MultiSurface(members),
            GeometryKind::PolyhedralSurface => Self::PolyhedralSurface(members),
            GeometryKind::Tin => Self::Tin(members),
            GeometryKind::Point
            | GeometryKind::MultiPoint
            | GeometryKind::LineString
            | GeometryKind::MultiLineString
            | GeometryKind::Polygon
            | GeometryKind::MultiPolygon
            | GeometryKind::GeometryCollection
            | GeometryKind::CircularString
            | GeometryKind::Triangle => {
                unreachable!(
                    "{} is not a composite curve or surface kind",
                    kind.geometry_type()
                )
            },
        };
        Ok(Shape::Extended(std::sync::Arc::new(value)))
    }

    /// Re-admit a `CircularString` or `Triangle` from replacement control points.
    pub(crate) fn from_coords(kind: GeometryKind, coords: CoordSeq) -> Result<Shape> {
        match kind {
            GeometryKind::CircularString => Self::circular_string(coords),
            GeometryKind::Triangle => Self::triangle(coords),
            GeometryKind::Point
            | GeometryKind::MultiPoint
            | GeometryKind::LineString
            | GeometryKind::MultiLineString
            | GeometryKind::Polygon
            | GeometryKind::MultiPolygon
            | GeometryKind::GeometryCollection
            | GeometryKind::CompoundCurve
            | GeometryKind::CurvePolygon
            | GeometryKind::MultiCurve
            | GeometryKind::MultiSurface
            | GeometryKind::PolyhedralSurface
            | GeometryKind::Tin => {
                unreachable!("{} is not stored as control points", kind.geometry_type())
            },
        }
    }

    /// Re-admit a composite kind from replacement members. The axes follow the members, so
    /// an edit that adds or drops an ordinate carries through; `axes` covers no members.
    pub(crate) fn from_members(
        kind: GeometryKind,
        axes: CoordinateAxes,
        members: Vec<Shape>,
    ) -> Result<Shape> {
        let axes = members.first().map_or(axes, Shape::axes);
        Self::composite(kind, axes, members)
    }

    /// Whether any stored section is a circular arc, which only similarity transforms keep
    /// circular. Triangles and polyhedral patches have straight edges.
    fn has_circular_arcs(&self) -> bool {
        match self {
            Self::CircularString(_) => true,
            Self::Triangle(_) | Self::PolyhedralSurface(_) | Self::Tin(_) => false,
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members) => members
                .as_slice()
                .iter()
                .any(|member| member.circular_arc_kind().is_some()),
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::CircularString(coords) | Self::Triangle(coords) => coords.heap_bytes_saturating(),
            Self::CompoundCurve(members)
            | Self::CurvePolygon(members)
            | Self::MultiCurve(members)
            | Self::MultiSurface(members)
            | Self::PolyhedralSurface(members)
            | Self::Tin(members) => members.shallow_heap_bytes().saturating_add(
                members
                    .as_slice()
                    .iter()
                    .map(crate::HeapSize::heap_bytes)
                    .fold(0, usize::saturating_add),
            ),
        }
    }
}

/// The member kinds each composite admits, as PostGIS's WKB grammar defines them.
const fn admits_member(container: GeometryKind, member: GeometryKind) -> bool {
    use GeometryKind as K;
    matches!(
        (container, member),
        (K::CompoundCurve, K::LineString | K::CircularString)
            | (
                K::CurvePolygon | K::MultiCurve,
                K::LineString | K::CircularString | K::CompoundCurve
            )
            | (K::MultiSurface, K::Polygon | K::CurvePolygon)
            | (K::PolyhedralSurface, K::Polygon)
            | (K::Tin, K::Triangle)
    )
}

/// A surface is watertight only when every boundary edge, including the edges
/// of holes, belongs to exactly two patches. Measures are not spatial axes.
fn surface_is_closed(patches: &[Shape]) -> bool {
    use crate::collections::{HashMap, HashMapExt as _};
    use crate::geometry::util::topology_coordinate_bits as key;
    type Vertex = [u64; 3];
    let mut edges: HashMap<(Vertex, Vertex), Option<usize>> = HashMap::new();
    let mut add_ring = |coords: &CoordSeq, patch_id| {
        let mut previous = None;
        for p in coords {
            let b = [key(p.x), key(p.y), key(p.z().unwrap_or(0.0))];
            if let Some(a) = previous.replace(b)
                && a != b
            {
                let paired = edges.entry(if a < b { (a, b) } else { (b, a) });
                match paired {
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert(Some(patch_id));
                    },
                    std::collections::hash_map::Entry::Occupied(mut slot) => {
                        if slot.get_mut().take().is_none_or(|first| first == patch_id) {
                            return false;
                        }
                    },
                }
            }
        }
        true
    };
    for (patch_id, patch) in patches.iter().enumerate() {
        let paired = match patch {
            Shape::Polygon(polygon) => polygon
                .rings()
                .all(|ring| add_ring(ring.coords(), patch_id)),
            Shape::Extended(ext) if let ExtendedShape::Triangle(coords) = ext.as_ref() => {
                add_ring(coords, patch_id)
            },
            Shape::Empty(..) => true,
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Extended(_) => unreachable!("admitted surface patch"),
        };
        if !paired {
            return false;
        }
    }
    !edges.is_empty() && edges.values().all(Option::is_none)
}

impl Shape {
    /// The kind of the outermost value holding a circular arc; `None` when every edge is
    /// straight. Only rotation, reflection, translation and uniform scaling keep arcs circular.
    pub(crate) fn circular_arc_kind(&self) -> Option<GeometryKind> {
        match self {
            Self::Extended(extended) => extended.has_circular_arcs().then(|| extended.kind()),
            Self::GeometryCollection(collection) => {
                collection.iter().find_map(Self::circular_arc_kind)
            },
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::Polygon(_)
            | Self::MultiPolygon(_)
            | Self::Empty(..) => None,
        }
    }
}

impl Shape {
    /// The first PostGIS curve or surface kind in this value, including typed empties and
    /// collection members; `None` when it holds only simple features. Each shared collection
    /// owner is visited once.
    pub(crate) fn extended_kind(&self) -> Option<GeometryKind> {
        fn visit(shape: &Shape, owners: &mut SharedShapeOwners) -> Option<GeometryKind> {
            match shape {
                Shape::Extended(extended) => Some(extended.kind()),
                Shape::Empty(kind, _) => kind.is_extended().then_some(*kind),
                Shape::GeometryCollection(collection) => {
                    if !owners
                        .first_collection(collection.as_slice(), collection.members_are_shared())
                    {
                        return None;
                    }
                    collection.iter().find_map(|member| visit(member, owners))
                },
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::Polygon(_)
                | Shape::MultiPolygon(_) => None,
            }
        }
        match self {
            Self::Extended(extended) => Some(extended.kind()),
            Self::Empty(kind, _) => kind.is_extended().then_some(*kind),
            Self::GeometryCollection(_) => visit(self, &mut SharedShapeOwners::for_collections()),
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::Polygon(_)
            | Self::MultiPolygon(_) => None,
        }
    }
}
