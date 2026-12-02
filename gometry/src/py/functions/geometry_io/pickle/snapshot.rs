//! Owning geometry snapshots, independent of coordinate interchange formats.
//!
//! A postorder node table retains collection sharing without expanding repeated
//! owners or recursing through Python containers. Coordinates use the pickle
//! owner's little-endian columns. Polygon records retain stored order and sides;
//! a present boundary-free Full record differs from a typed Empty node.
//! The table contains stored value structure, not original-curve provenance.

use std::collections::BTreeMap;

use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyTuple};

use super::{EncodedPointColumns, encode_points_selection, pickle_error, pickled_coordseq};
use crate::geometry::storage::RowSelectionRef;
use crate::geometry::storage::admission::CheckedRingWindow;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, CoordinateAxes, ExtendedParts, ExtendedShape, GeometryKind, HasM, HasZ, LineSeq,
    MOrdinate, MultiLineString, MultiMember, MultiPoint, MultiPolygon, Point, Polygon, Ring, Shape,
    ShapeOwnerKey, ZOrdinate,
};

const EMPTY: u8 = 0;

pub(super) const fn side_tag(side: SurfaceSide) -> u8 {
    match side {
        SurfaceSide::Left => 0,
        SurfaceSide::Right => 1,
    }
}

pub(super) fn tag_side(tag: u8) -> crate::error::Result<SurfaceSide> {
    match tag {
        0 => Ok(SurfaceSide::Left),
        1 => Ok(SurfaceSide::Right),
        _ => Err(pickle_error("unknown surface side in geometry snapshot")),
    }
}

/// Keep the snapshot's assigned kind tags and their inverse in one declaration.
macro_rules! snapshot_kinds {
    ($($kind:ident => $tag:ident = $value:literal;)+) => {
        $(const $tag: u8 = $value;)+

        const fn kind_tag(kind: GeometryKind) -> u8 {
            match kind {
                $(GeometryKind::$kind => $tag,)+
            }
        }

        fn tag_kind(tag: u8) -> crate::error::Result<GeometryKind> {
            match tag {
                $($tag => Ok(GeometryKind::$kind),)+
                _ => Err(pickle_error("unknown geometry snapshot kind")),
            }
        }
    };
}

snapshot_kinds! {
    Point => POINT = 1;
    LineString => LINE = 2;
    Polygon => POLYGON = 3;
    MultiPoint => MULTIPOINT = 4;
    MultiLineString => MULTILINE = 5;
    MultiPolygon => MULTIPOLYGON = 6;
    GeometryCollection => COLLECTION = 7;
    CircularString => CIRCULARSTRING = 8;
    CompoundCurve => COMPOUNDCURVE = 9;
    CurvePolygon => CURVEPOLYGON = 10;
    MultiCurve => MULTICURVE = 11;
    MultiSurface => MULTISURFACE = 12;
    PolyhedralSurface => POLYHEDRALSURFACE = 15;
    Tin => TIN = 16;
    Triangle => TRIANGLE = 17;
}

/// The last node is the root; collection children always precede their parent.
pub(super) struct Snapshot<B = Vec<u8>> {
    nodes: Vec<Node<B>>,
}

enum Node<B> {
    Empty(GeometryKind, CoordinateAxes),
    Point(Point),
    Line(EncodedPointColumns<B>),
    Polygon(PolygonSnapshot<B>),
    MultiPoint {
        coordinates: EncodedPointColumns<B>,
        missing: Option<Vec<u8>>,
    },
    MultiLine(CoordinateAxes, Vec<Option<EncodedPointColumns<B>>>),
    MultiPolygon(CoordinateAxes, Vec<Option<PolygonSnapshot<B>>>),
    Collection(Vec<usize>),
    /// `CircularString` control points or a `Triangle` ring.
    Curve(GeometryKind, EncodedPointColumns<B>),
    /// A curve or surface kind with member children, as for a collection.
    Composite(GeometryKind, CoordinateAxes, Vec<usize>),
}

/// None selects Planar; nonempty sides select Surface in stored ring order.
/// Some(empty) with zero rings is coordinate-free Full, never typed Empty.
struct PolygonSnapshot<B> {
    sides: Option<Vec<u8>>,
    rings: Vec<EncodedPointColumns<B>>,
}

const fn axes_tuple(axes: CoordinateAxes) -> (bool, bool) {
    (axes.has_z(), axes.has_m())
}

const fn axes_from_tuple((z, m): (bool, bool)) -> CoordinateAxes {
    CoordinateAxes::new(HasZ(z), HasM(m))
}

fn capture_polygon(polygon: &Polygon) -> crate::error::Result<PolygonSnapshot<Vec<u8>>> {
    let sides = polygon.is_surface().then(|| {
        (0..polygon.rings().len())
            .map(|index| {
                side_tag(
                    polygon
                        .ring_interior(index)
                        .expect("surface ring has a selected side"),
                )
            })
            .collect()
    });
    let rings = polygon
        .rings()
        .map(|ring| encode_points_selection(ring.coords(), RowSelectionRef::Identity))
        .collect::<crate::error::Result<_>>()?;
    Ok(PolygonSnapshot { sides, rings })
}

impl Snapshot {
    pub(super) fn capture(shape: &Shape) -> crate::error::Result<Self> {
        enum Visit<'a> {
            Shape(&'a Shape),
            Collection(ShapeOwnerKey, usize),
            Composite(GeometryKind, CoordinateAxes, usize),
        }
        let mut nodes = Vec::new();
        let mut results = Vec::new();
        let mut owners = BTreeMap::new();
        let mut visits = vec![Visit::Shape(shape)];
        while let Some(visit) = visits.pop() {
            let node = match visit {
                Visit::Collection(key, children) => {
                    let children = results.split_off(results.len().wrapping_sub(children));
                    owners.insert(key, nodes.len());
                    Node::Collection(children)
                },
                Visit::Composite(kind, axes, children) => {
                    let children = results.split_off(results.len().wrapping_sub(children));
                    Node::Composite(kind, axes, children)
                },
                Visit::Shape(shape) => match shape {
                    Shape::GeometryCollection(parts) => {
                        let key = ShapeOwnerKey::new(parts.as_slice());
                        if let Some(&node) = owners.get(&key) {
                            results.push(node);
                        } else {
                            visits.push(Visit::Collection(key, parts.len()));
                            visits.extend(parts.iter().rev().map(Visit::Shape));
                        }
                        continue;
                    },
                    Shape::Empty(kind, axes) => Node::Empty(*kind, *axes),
                    Shape::Point(point) => Node::Point(*point),
                    Shape::LineString(line) => Node::Line(encode_points_selection(
                        line.as_coords(),
                        RowSelectionRef::Identity,
                    )?),
                    Shape::Polygon(polygon) => Node::Polygon(capture_polygon(polygon)?),
                    Shape::MultiPoint(points) => Node::MultiPoint {
                        coordinates: encode_points_selection(points, RowSelectionRef::Identity)?,
                        missing: points.has_empty_members().then(|| {
                            points
                                .members()
                                .map(|member| u8::from(matches!(member, MultiMember::Empty)))
                                .collect()
                        }),
                    },
                    Shape::MultiLineString(lines) => Node::MultiLine(
                        lines.axes(),
                        lines
                            .members()
                            .map(|member| match member {
                                MultiMember::Empty => Ok(None),
                                MultiMember::Value(index) => {
                                    let line =
                                        lines.get(index).expect("stored line member was admitted");
                                    encode_points_selection(
                                        line.as_coords(),
                                        RowSelectionRef::Identity,
                                    )
                                    .map(Some)
                                },
                            })
                            .collect::<crate::error::Result<_>>()?,
                    ),
                    Shape::MultiPolygon(polygons) => Node::MultiPolygon(
                        polygons.axes(),
                        polygons
                            .members()
                            .map(|member| match member {
                                MultiMember::Empty => Ok(None),
                                MultiMember::Value(index) => capture_polygon(
                                    polygons
                                        .get(index)
                                        .expect("stored polygon member was admitted"),
                                )
                                .map(Some),
                            })
                            .collect::<crate::error::Result<_>>()?,
                    ),
                    Shape::Extended(extended) => match extended.parts() {
                        ExtendedParts::Coords(coords) => Node::Curve(
                            extended.kind(),
                            encode_points_selection(coords, RowSelectionRef::Identity)?,
                        ),
                        ExtendedParts::Members(members) => {
                            visits.push(Visit::Composite(
                                extended.kind(),
                                extended.axes(),
                                members.len(),
                            ));
                            visits.extend(members.iter().rev().map(Visit::Shape));
                            continue;
                        },
                    },
                },
            };
            results.push(nodes.len());
            nodes.push(node);
        }
        debug_assert_eq!(results, [nodes.len().wrapping_sub(1)]);
        Ok(Self { nodes })
    }

    /// Materialize the flat state using the enclosing reducer's buffer policy.
    pub(super) fn into_python(
        self,
        py: Python<'_>,
        bytes: &impl Fn(Vec<u8>) -> PyResult<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let mut output = Vec::with_capacity(self.nodes.len());
        for node in self.nodes {
            let (tag, body) = match node {
                Node::Empty(kind, axes) => {
                    (EMPTY, (kind_tag(kind), axes_tuple(axes)).into_py_any(py)?)
                },
                Node::Point(point) => (
                    POINT,
                    (point.x, point.y, point.z(), point.m()).into_py_any(py)?,
                ),
                Node::Line(columns) => (LINE, columns_into_python(py, columns, bytes)?),
                Node::Polygon(polygon) => (POLYGON, polygon_into_python(py, polygon, bytes)?),
                Node::MultiPoint {
                    coordinates,
                    missing,
                } => (
                    MULTIPOINT,
                    (
                        columns_into_python(py, coordinates, bytes)?,
                        missing.map(bytes).transpose()?,
                    )
                        .into_py_any(py)?,
                ),
                Node::MultiLine(axes, members) => {
                    let members = members
                        .into_iter()
                        .map(|member| {
                            member
                                .map(|columns| columns_into_python(py, columns, bytes))
                                .transpose()
                        })
                        .collect::<PyResult<Vec<_>>>()?;
                    (MULTILINE, (axes_tuple(axes), members).into_py_any(py)?)
                },
                Node::MultiPolygon(axes, members) => {
                    let members = members
                        .into_iter()
                        .map(|member| {
                            member
                                .map(|polygon| polygon_into_python(py, polygon, bytes))
                                .transpose()
                        })
                        .collect::<PyResult<Vec<_>>>()?;
                    (MULTIPOLYGON, (axes_tuple(axes), members).into_py_any(py)?)
                },
                Node::Collection(children) => (COLLECTION, children.into_py_any(py)?),
                Node::Curve(kind, columns) => {
                    (kind_tag(kind), columns_into_python(py, columns, bytes)?)
                },
                Node::Composite(kind, axes, children) => (
                    kind_tag(kind),
                    (axes_tuple(axes), children).into_py_any(py)?,
                ),
            };
            output.push((tag, body).into_py_any(py)?);
        }
        Ok(PyTuple::new(py, output)?.unbind().into_any())
    }
}

fn columns_into_python(
    py: Python<'_>,
    (xs, ys, zs, ms): EncodedPointColumns,
    bytes: &impl Fn(Vec<u8>) -> PyResult<Py<PyAny>>,
) -> PyResult<Py<PyAny>> {
    (
        bytes(xs)?,
        bytes(ys)?,
        zs.map(bytes).transpose()?,
        ms.map(bytes).transpose()?,
    )
        .into_py_any(py)
}

fn polygon_into_python(
    py: Python<'_>,
    polygon: PolygonSnapshot<Vec<u8>>,
    bytes: &impl Fn(Vec<u8>) -> PyResult<Py<PyAny>>,
) -> PyResult<Py<PyAny>> {
    let sides = polygon.sides.map(|sides| PyBytes::new(py, &sides).unbind());
    let rings = polygon
        .rings
        .into_iter()
        .map(|columns| columns_into_python(py, columns, bytes))
        .collect::<PyResult<Vec<_>>>()?;
    (sides, rings).into_py_any(py)
}

fn snapshot_bytes(value: &Bound<'_, PyAny>) -> PyResult<PyBackedBytes> {
    Ok(super::pickle_bytes_like(value.py(), value)?.into())
}

fn extract_columns(value: &Bound<'_, PyAny>) -> PyResult<EncodedPointColumns<PyBackedBytes>> {
    let (xs, ys, zs, ms): EncodedPointColumns<Bound<'_, PyAny>> = value.extract()?;
    Ok((
        snapshot_bytes(&xs)?,
        snapshot_bytes(&ys)?,
        zs.as_ref().map(snapshot_bytes).transpose()?,
        ms.as_ref().map(snapshot_bytes).transpose()?,
    ))
}

fn extract_polygon(value: &Bound<'_, PyAny>) -> PyResult<PolygonSnapshot<PyBackedBytes>> {
    let (sides, rings): (Option<Bound<'_, PyAny>>, Bound<'_, PyAny>) = value.extract()?;
    let sides = sides
        .as_ref()
        .map(|sides| snapshot_bytes(sides).map(|bytes| bytes.as_ref().to_vec()))
        .transpose()?;
    let rings = rings
        .try_iter()?
        .map(|ring| extract_columns(&ring?))
        .collect::<PyResult<_>>()?;
    Ok(PolygonSnapshot { sides, rings })
}

impl Snapshot<PyBackedBytes> {
    pub(super) fn extract(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let records = value.cast::<PyTuple>()?;
        let mut nodes = Vec::with_capacity(records.len());
        for record in records.iter_borrowed() {
            let (tag, body): (u8, Bound<'_, PyAny>) = record.extract()?;
            let node = match tag {
                EMPTY => {
                    let (kind, axes): (u8, (bool, bool)) = body.extract()?;
                    Node::Empty(tag_kind(kind)?, axes_from_tuple(axes))
                },
                POINT => {
                    let (x, y, z, m): (f64, f64, Option<f64>, Option<f64>) = body.extract()?;
                    Node::Point(Point::new_raw_axes(x, y, ZOrdinate(z), MOrdinate(m)))
                },
                LINE => Node::Line(extract_columns(&body)?),
                POLYGON => Node::Polygon(extract_polygon(&body)?),
                MULTIPOINT => {
                    let (coordinates, missing): (Bound<'_, PyAny>, Option<Bound<'_, PyAny>>) =
                        body.extract()?;
                    Node::MultiPoint {
                        coordinates: extract_columns(&coordinates)?,
                        missing: missing
                            .as_ref()
                            .map(|missing| {
                                snapshot_bytes(missing).map(|bytes| bytes.as_ref().to_vec())
                            })
                            .transpose()?,
                    }
                },
                MULTILINE => {
                    let (axes, members): ((bool, bool), Bound<'_, PyAny>) = body.extract()?;
                    let members = members
                        .try_iter()?
                        .map(|member| {
                            let member = member?;
                            if member.is_none() {
                                Ok(None)
                            } else {
                                extract_columns(&member).map(Some)
                            }
                        })
                        .collect::<PyResult<_>>()?;
                    Node::MultiLine(axes_from_tuple(axes), members)
                },
                MULTIPOLYGON => {
                    let (axes, members): ((bool, bool), Bound<'_, PyAny>) = body.extract()?;
                    let members = members
                        .try_iter()?
                        .map(|member| {
                            let member = member?;
                            if member.is_none() {
                                Ok(None)
                            } else {
                                extract_polygon(&member).map(Some)
                            }
                        })
                        .collect::<PyResult<_>>()?;
                    Node::MultiPolygon(axes_from_tuple(axes), members)
                },
                COLLECTION => Node::Collection(body.extract()?),
                CIRCULARSTRING | TRIANGLE => Node::Curve(tag_kind(tag)?, extract_columns(&body)?),
                COMPOUNDCURVE | CURVEPOLYGON | MULTICURVE | MULTISURFACE | POLYHEDRALSURFACE
                | TIN => {
                    let (axes, children): ((bool, bool), Vec<usize>) = body.extract()?;
                    Node::Composite(tag_kind(tag)?, axes_from_tuple(axes), children)
                },
                _ => return Err(pickle_error("unknown geometry snapshot kind").into()),
            };
            nodes.push(node);
        }
        Ok(Self { nodes })
    }
}

impl<B: AsRef<[u8]>> Snapshot<B> {
    pub(super) fn restore(self) -> crate::error::Result<Shape> {
        let mut shapes: Vec<Shape> = Vec::with_capacity(self.nodes.len());
        for node in self.nodes {
            let shape = match node {
                Node::Empty(kind, axes) => Shape::typed_empty(kind, axes),
                Node::Point(point) => Shape::Point(point),
                Node::Line(columns) => {
                    Shape::LineString(LineSeq::try_new(restore_columns(columns)?)?)
                },
                Node::Polygon(polygon) => Shape::Polygon(restore_polygon(polygon)?),
                Node::MultiPoint {
                    coordinates,
                    missing,
                } => {
                    let coordinates = restore_columns(coordinates)?;
                    let points = match missing {
                        None if !coordinates.is_empty() => MultiPoint::from_coordseq(coordinates)?,
                        missing => {
                            let mut points = coordinates.iter();
                            let members = missing
                                .unwrap_or_default()
                                .into_iter()
                                .map(|missing| {
                                    if missing != 0 {
                                        Ok(MultiMember::Empty)
                                    } else {
                                        points.next().map(MultiMember::Value).ok_or_else(|| {
                                            pickle_error(
                                                "multipoint snapshot has too few coordinates",
                                            )
                                        })
                                    }
                                })
                                .collect::<crate::error::Result<Vec<_>>>()?;
                            if points.next().is_some() {
                                return Err(pickle_error(
                                    "multipoint snapshot has surplus coordinates",
                                ));
                            }
                            MultiPoint::try_new(coordinates.axes(), members)?
                        },
                    };
                    Shape::MultiPoint(points)
                },
                Node::MultiLine(axes, members) => Shape::MultiLineString(MultiLineString::try_new(
                    axes,
                    members
                        .into_iter()
                        .map(|member| {
                            member
                                .map(|columns| LineSeq::try_new(restore_columns(columns)?))
                                .transpose()
                                .map(|member| member.map_or(MultiMember::Empty, MultiMember::Value))
                        })
                        .collect::<crate::error::Result<_>>()?,
                )?),
                Node::MultiPolygon(axes, members) => Shape::MultiPolygon(MultiPolygon::try_new(
                    axes,
                    members
                        .into_iter()
                        .map(|member| {
                            member
                                .map(restore_polygon)
                                .transpose()
                                .map(|member| member.map_or(MultiMember::Empty, MultiMember::Value))
                        })
                        .collect::<crate::error::Result<_>>()?,
                )?),
                Node::Collection(children) => {
                    let children = children
                        .into_iter()
                        .map(|child| {
                            shapes.get(child).cloned().ok_or_else(|| {
                                pickle_error(
                                    "collection snapshot child does not precede its parent",
                                )
                            })
                        })
                        .collect::<crate::error::Result<_>>()?;
                    Shape::geometry_collection(children)?
                },
                // Restoration re-runs admission, so a snapshot cannot carry an invalid curve.
                Node::Curve(kind, columns) => {
                    let coordinates = restore_columns(columns)?;
                    if kind == GeometryKind::Triangle {
                        ExtendedShape::triangle(coordinates)?
                    } else {
                        ExtendedShape::circular_string(coordinates)?
                    }
                },
                Node::Composite(kind, axes, children) => {
                    let children = children
                        .into_iter()
                        .map(|child| {
                            shapes.get(child).cloned().ok_or_else(|| {
                                pickle_error("curve snapshot child does not precede its parent")
                            })
                        })
                        .collect::<crate::error::Result<_>>()?;
                    ExtendedShape::composite(kind, axes, children)?
                },
            };
            shapes.push(shape);
        }
        shapes
            .pop()
            .ok_or_else(|| pickle_error("geometry snapshot has no root"))
    }
}

fn restore_columns<B: AsRef<[u8]>>(
    (xs, ys, zs, ms): EncodedPointColumns<B>,
) -> crate::error::Result<CoordSeq> {
    pickled_coordseq(
        xs.as_ref(),
        ys.as_ref(),
        zs.as_ref().map(AsRef::as_ref),
        ms.as_ref().map(AsRef::as_ref),
    )
}

fn restore_polygon<B: AsRef<[u8]>>(polygon: PolygonSnapshot<B>) -> crate::error::Result<Polygon> {
    if polygon.sides.as_ref().is_some_and(Vec::is_empty) && polygon.rings.is_empty() {
        return Ok(Polygon::full());
    }
    let mut rings = polygon.rings.into_iter().map(|columns| {
        let coordinates = restore_columns(columns)?;
        CheckedRingWindow::checked(&coordinates, 0..coordinates.len())
            .map_err(|error| pickle_error(format!("polygon snapshot {error}")))?;
        Ok(Ring::from_closed(coordinates).expect("snapshot ring length was admitted"))
    });
    let shell = rings
        .next()
        .ok_or_else(|| pickle_error("polygon snapshot has no shell"))??;
    match polygon.sides {
        None => Ok(Polygon::new(
            shell,
            rings.collect::<crate::error::Result<_>>()?,
        )),
        Some(sides) => {
            let (shell_side, holes) = sides
                .split_first()
                .ok_or_else(|| pickle_error("surface snapshot has no shell side"))?;
            if holes.len() != rings.len() {
                return Err(pickle_error(
                    "surface snapshot sides do not match its rings",
                ));
            }
            let shell = SurfaceRing::new(shell, tag_side(*shell_side)?);
            let holes = rings
                .zip(holes)
                .map(|(ring, &value)| Ok(SurfaceRing::new(ring?, tag_side(value)?)))
                .collect::<crate::error::Result<_>>()?;
            Ok(Polygon::surface(shell, holes))
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::types::PolygonRegion;

    #[test]
    fn snapshot_rejects_forward_children_and_open_rings_before_publication() {
        let forward: Snapshot = Snapshot {
            nodes: vec![Node::Collection(vec![0])],
        };
        forward.restore().unwrap_err();
        let coordinates = CoordSeq::try_from_xy(&[
            crate::geometry::XY::new(0.0, 0.0),
            crate::geometry::XY::new(2.0, 0.0),
            crate::geometry::XY::new(0.0, 2.0),
            crate::geometry::XY::new(1.0, 1.0),
        ])
        .unwrap();
        let open = Snapshot {
            nodes: vec![Node::Polygon(PolygonSnapshot {
                sides: None,
                rings: vec![
                    encode_points_selection(&coordinates, RowSelectionRef::Identity).unwrap(),
                ],
            })],
        };
        open.restore().unwrap_err();
    }

    #[test]
    fn native_snapshot_restores_stored_surface_records_without_python() {
        let ring = Ring::closed(vec![
            Point::new_raw_axes(-0.0, 0.0, ZOrdinate(Some(5.0)), MOrdinate(Some(7.0))),
            Point::new_raw_axes(2.0, 0.0, ZOrdinate(Some(11.0)), MOrdinate(Some(13.0))),
            Point::new_raw_axes(0.0, 2.0, ZOrdinate(Some(17.0)), MOrdinate(Some(19.0))),
        ])
        .unwrap();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Right),
            Vec::new(),
        ));
        let restored = Snapshot::capture(&source).unwrap().restore().unwrap();
        assert_eq!(restored, source);
        let Shape::Polygon(polygon) = restored else {
            panic!("surface polygon")
        };
        let PolygonRegion::Surface { shell, .. } = polygon.region else {
            panic!("surface selection")
        };
        assert_eq!(shell.interior, SurfaceSide::Right);
        assert_eq!(
            shell.ring.coords().point_at(0).x.to_bits(),
            (-0.0_f64).to_bits()
        );
    }

    fn into_state(py: Python<'_>, snapshot: Snapshot) -> Py<PyAny> {
        snapshot
            .into_python(py, &|bytes| {
                Ok(PyBytes::new(py, &bytes).unbind().into_any())
            })
            .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn scalar_snapshot_retains_full_empty_and_opposite_stored_sides() {
        use crate::geometry::space::{GeometryModel, Space};
        use crate::py::space::PySpace;
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let ring = Ring::closed(vec![
                Point::new_raw_axes(-0.0, 0.0, ZOrdinate(Some(7.0)), MOrdinate(Some(11.0))),
                Point::new_raw_axes(3.0, 0.0, ZOrdinate(Some(13.0)), MOrdinate(Some(17.0))),
                Point::new_raw_axes(0.0, 3.0, ZOrdinate(Some(19.0)), MOrdinate(Some(23.0))),
            ])
            .unwrap();
            let left = Polygon::surface(
                SurfaceRing::new(ring.clone(), SurfaceSide::Left),
                Vec::new(),
            );
            let right = Polygon::surface(SurfaceRing::new(ring, SurfaceSide::Right), Vec::new());
            let original = Shape::geometry_collection(vec![
                Shape::Polygon(Polygon::full()),
                Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
                Shape::Polygon(left),
                Shape::Polygon(right),
            ])
            .unwrap();
            let state = into_state(py, Snapshot::capture(&original).unwrap());
            let space = PySpace {
                value: Space::restored(
                    crate::Frame::CrsEpoch(
                        "urn:gometry:test:retired-geographic-frame".into(),
                        2020.25,
                    ),
                    GeometryModel::Spherical,
                ),
            };
            let crate::Typed(restored) =
                super::super::_unpickle_geometry_v2(py, state.bind(py), &space).unwrap();
            assert_eq!(restored.frame, space.value);
            let restored_state = into_state(py, Snapshot::capture(restored.shape.shape()).unwrap());
            assert!(state.bind(py).eq(restored_state.bind(py)).unwrap());
            let Shape::GeometryCollection(parts) = restored.shape.shape() else {
                panic!("collection")
            };
            assert!(matches!(parts.first(), Some(Shape::Polygon(polygon)) if polygon.is_full()));
            assert!(matches!(
                parts.get(1),
                Some(Shape::Empty(GeometryKind::Polygon, _))
            ));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn snapshot_retains_sparse_members_and_visible_coordinate_windows() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let coordinates = CoordSeq::try_from_vecs(
                vec![99.0, 1.0, 2.0, 3.0, 98.0],
                vec![97.0, 4.0, 5.0, 6.0, 96.0],
                None,
                Some(vec![95.0, 7.0, 8.0, 9.0, 94.0]),
            )
            .unwrap();
            let line = LineSeq::try_new(coordinates.view(
                crate::geometry::CoordWindow::from_range(1..4, coordinates.len()),
            ))
            .unwrap();
            let axes = line.axes();
            let lines = MultiLineString::try_new(axes, vec![
                MultiMember::Empty,
                MultiMember::Value(line),
                MultiMember::Empty,
            ])
            .unwrap();
            let points = MultiPoint::try_new(CoordinateAxes::XY, vec![
                MultiMember::Empty,
                MultiMember::Value(Point::new_raw_xy(-0.0, 12.0)),
                MultiMember::Empty,
            ])
            .unwrap();
            let polygons = MultiPolygon::try_new(CoordinateAxes::XY, vec![
                MultiMember::Empty,
                MultiMember::Value(Polygon::full()),
                MultiMember::Empty,
            ])
            .unwrap();
            let original = Shape::geometry_collection(vec![
                Shape::MultiPoint(points),
                Shape::MultiLineString(lines),
                Shape::MultiPolygon(polygons),
            ])
            .unwrap();
            let state = into_state(py, Snapshot::capture(&original).unwrap());
            let restored = Snapshot::<PyBackedBytes>::extract(state.bind(py))
                .unwrap()
                .restore()
                .unwrap();
            let output = into_state(py, Snapshot::capture(&restored).unwrap());
            assert!(state.bind(py).eq(output.bind(py)).unwrap());
            let Shape::GeometryCollection(parts) = restored else {
                panic!("collection")
            };
            let Shape::MultiPoint(points) = parts.first().unwrap() else {
                panic!("multipoint")
            };
            assert_eq!(points.member_count(), 3);
            assert_eq!(points.point_at(0).x.to_bits(), (-0.0_f64).to_bits());
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn snapshot_work_follows_shared_collection_owners() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            for depth in [4_usize, 8, 16] {
                let mut shape = Shape::Point(Point::new_raw_xy(1.0, 2.0));
                for _ in 0..depth {
                    shape = Shape::geometry_collection(vec![shape.clone(), shape]).unwrap();
                }
                let captured = Snapshot::capture(&shape).unwrap();
                assert!(captured.nodes.len() <= depth.wrapping_mul(2).wrapping_add(1));
                let state = into_state(py, captured);
                let restored = Snapshot::<PyBackedBytes>::extract(state.bind(py))
                    .unwrap()
                    .restore()
                    .unwrap();
                assert_eq!(restored.nesting_depth(), depth);
                let output = Snapshot::capture(&restored).unwrap();
                assert!(output.nodes.len() <= depth.wrapping_mul(2).wrapping_add(1));
                let output = into_state(py, output);
                assert!(state.bind(py).eq(output.bind(py)).unwrap());
            }
        });
    }
}
