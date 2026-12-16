//! Decode WKB/EWKB structure and retain wire identifiers for frame admission.
//!
//! Ordinary parsing enforces numeric parent/member SRID consistency. Readers
//! with a database namespace instead collect each distinct identifier in source
//! order and compare their resolved CRS frames after structural decoding.

use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroUsize};

use ::wkb::{ByteOrder as WkbByteOrder, HeaderError, Kind, Prefix};

use crate::geometry::{
    CoordinateAxes, ExtendedShape, HasM, HasZ, MOrdinate, MultiLineString, MultiMember, MultiPoint,
    MultiPolygon, ZOrdinate,
};
use crate::io::wkb::{
    CoordSeq, GeometryErrorKind, GeometryKind, IoError, LineSeq, MAX_NESTING, ParseFormat, Point,
    Polygon, Result, Ring, Shape, WKB_COUNT, WKB_HEADER_BASE, WireGeometry, parse_content,
    wkb_dimension,
};

pub(crate) fn parse_wkb(value: &[u8]) -> Result<WireGeometry> {
    parse_wkb_mode(value, false)
}

pub(crate) fn parse_wkb_with_namespace(value: &[u8]) -> Result<WireGeometry> {
    parse_wkb_mode(value, true)
}

fn parse_wkb_mode(value: &[u8], collect_namespace_ids: bool) -> Result<WireGeometry> {
    parse_wkb_inner(value, collect_namespace_ids)
        .map_err(|error| parse_content(ParseFormat::Wkb, error))
        .map_err(|error| error.with_parse_position(value.len()))
}

fn parse_wkb_inner(value: &[u8], collect_namespace_ids: bool) -> Result<WireGeometry> {
    let mut reader = WkbReader {
        value,
        offset: 0,
        namespace_srids: collect_namespace_ids.then(Vec::new),
        seen_namespace_srids: collect_namespace_ids.then(BTreeSet::new),
    };
    let (shape, srid) = reader
        .read_shape()
        .map_err(|error| error.with_parse_position(reader.offset))?;
    if reader.offset != value.len() {
        return Err(IoError::wkb_at(
            reader.offset,
            format!(
                "trailing bytes after WKB geometry ({} bytes remain)",
                value.len().saturating_sub(reader.offset)
            ),
        ));
    }
    Ok(WireGeometry {
        shape,
        srid,
        namespace_srids: reader.namespace_srids,
    })
}
/// OGC empty-point sentinel: every ordinate present in the WKB type is `NaN`.
fn wkb_point_is_empty(
    x: f64,
    y: f64,
    z: Option<f64>,
    m: Option<f64>,
    axes: CoordinateAxes,
) -> bool {
    if !x.is_nan() || !y.is_nan() {
        return false;
    }
    if axes.has_z() && !z.is_some_and(f64::is_nan) {
        return false;
    }
    if axes.has_m() && !m.is_some_and(f64::is_nan) {
        return false;
    }
    true
}

struct WkbReader<'a> {
    value: &'a [u8],
    offset: usize,
    /// Unique wire identifiers in first-seen order, used only by namespaced
    /// admission to compare resolved frames without losing error precedence.
    namespace_srids: Option<crate::io::WkbNamespaceSrids>,
    /// Keeps collection proportional to distinct identifiers in a nested value.
    seen_namespace_srids: Option<BTreeSet<NonZeroU32>>,
}

impl WkbReader<'_> {
    fn error<T>(&self, detail: impl Into<Box<str>>) -> Result<T> {
        Err(IoError::wkb_at(self.offset, detail))
    }

    const fn remaining_bytes(&self) -> usize {
        self.value.len().saturating_sub(self.offset)
    }

    /// Homogeneous multi members must carry the same axes as the outer type.
    fn require_member_axes(outer: CoordinateAxes, member: CoordinateAxes) -> Result<()> {
        if outer == member {
            Ok(())
        } else {
            Err(IoError::wkb(
                "WKB multi geometry member axes must match the outer type",
            ))
        }
    }

    fn validate_element_count(&self, count: usize) -> Result<()> {
        // Nested members: each costs at least a WKB header (byte order + type).
        self.validate_count_bytes(
            count,
            NonZeroUsize::new(WKB_HEADER_BASE).expect("WKB header is nonempty"),
            "element",
        )
    }

    fn validate_ring_count(&self, ring_count: usize) -> Result<()> {
        // Encoding-true bound: each ring starts with a 4-byte vertex count.
        // Empty / short rings fail in `read_ring` via `Ring::MIN_VERTICES_CLOSED`
        // before materializing the ring set (first ring fails immediately).
        self.validate_count_bytes(
            ring_count,
            NonZeroUsize::new(WKB_COUNT).expect("WKB count is nonempty"),
            "ring",
        )
    }

    /// Encoding-true bound: `count * minimum_bytes` must fit in remaining input.
    fn validate_count_bytes(
        &self,
        count: usize,
        minimum_bytes: NonZeroUsize,
        kind: &str,
    ) -> Result<()> {
        if count > self.remaining_bytes() / minimum_bytes {
            return Err(IoError::wkb(format!(
                "WKB {kind} count exceeds remaining input"
            )));
        }
        Ok(())
    }
}

/// Resolve runtime axes to the const-generic decoder instantiations.
fn decode_coordseq_axes<const BIG: bool>(bytes: &[u8], axes: CoordinateAxes) -> Result<CoordSeq> {
    if BIG {
        decode_coordseq_order::<zerocopy::BigEndian>(bytes, axes)
    } else {
        decode_coordseq_order::<zerocopy::LittleEndian>(bytes, axes)
    }
}

/// Decode one coordinate run into separated columns, monomorphized over
/// byte order AND axes so the hot loop carries no per-vertex branch,
/// `Option`, or checked slice split — eight straight-line loop bodies,
/// dispatched once.
///
/// Vertex **count is derived from the byte span length** (no external
/// `size_hint` / trusted-count parameter). Each final column reserves that
/// proven count once. Every WKB caller shares this decoder.
fn decode_coordseq_order<O: zerocopy::ByteOrder>(
    bytes: &[u8],
    axes: CoordinateAxes,
) -> Result<CoordSeq> {
    use zerocopy::FromBytes as _;
    use zerocopy::byteorder::F64;

    let mut all_finite = true;
    let (xs, ys, zs, ms) = match axes {
        CoordinateAxes::XY => {
            let vertices = <[[F64<O>; 2]]>::ref_from_bytes(bytes)
                .expect("WKB XY coordinate bytes are a multiple of 16");
            let count = vertices.len();
            let mut xs = Vec::with_capacity(count);
            let mut ys = Vec::with_capacity(count);
            // SAFETY: `Vec::with_capacity(count)` guarantees `spare_capacity_mut().len() >= count`.
            let (x_out, y_out) = unsafe {
                (
                    xs.spare_capacity_mut().get_unchecked_mut(..count),
                    ys.spare_capacity_mut().get_unchecked_mut(..count),
                )
            };
            for ((&[x, y], x_slot), y_slot) in
                std::iter::zip(std::iter::zip(vertices, x_out), y_out)
            {
                let x = x.get();
                let y = y.get();
                all_finite &= x.is_finite() & y.is_finite();
                x_slot.write(x);
                y_slot.write(y);
            }
            // SAFETY: Every zipped slice has length `count`, so all `count` slots of `xs` and `ys` were initialized.
            unsafe {
                xs.set_len(count);
                ys.set_len(count);
            }
            (xs, ys, None, None)
        },
        CoordinateAxes::XYZ => {
            let vertices = <[[F64<O>; 3]]>::ref_from_bytes(bytes)
                .expect("WKB XYZ coordinate bytes are a multiple of 24");
            let count = vertices.len();
            let mut xs = Vec::with_capacity(count);
            let mut ys = Vec::with_capacity(count);
            let mut zs = Vec::with_capacity(count);
            // SAFETY: `Vec::with_capacity(count)` guarantees `spare_capacity_mut().len() >= count`.
            let (x_out, y_out, z_out) = unsafe {
                (
                    xs.spare_capacity_mut().get_unchecked_mut(..count),
                    ys.spare_capacity_mut().get_unchecked_mut(..count),
                    zs.spare_capacity_mut().get_unchecked_mut(..count),
                )
            };
            for (((&[x, y, z], x_slot), y_slot), z_slot) in std::iter::zip(
                std::iter::zip(std::iter::zip(vertices, x_out), y_out),
                z_out,
            ) {
                let x = x.get();
                let y = y.get();
                let z = z.get();
                all_finite &= x.is_finite() & y.is_finite() & z.is_finite();
                x_slot.write(x);
                y_slot.write(y);
                z_slot.write(z);
            }
            // SAFETY: Every zipped slice has length `count`, so all `count` slots were initialized.
            unsafe {
                xs.set_len(count);
                ys.set_len(count);
                zs.set_len(count);
            }
            (xs, ys, Some(zs), None)
        },
        CoordinateAxes::XYM => {
            let vertices = <[[F64<O>; 3]]>::ref_from_bytes(bytes)
                .expect("WKB XYM coordinate bytes are a multiple of 24");
            let count = vertices.len();
            let mut xs = Vec::with_capacity(count);
            let mut ys = Vec::with_capacity(count);
            let mut ms = Vec::with_capacity(count);
            // SAFETY: `Vec::with_capacity(count)` guarantees `spare_capacity_mut().len() >= count`.
            let (x_out, y_out, m_out) = unsafe {
                (
                    xs.spare_capacity_mut().get_unchecked_mut(..count),
                    ys.spare_capacity_mut().get_unchecked_mut(..count),
                    ms.spare_capacity_mut().get_unchecked_mut(..count),
                )
            };
            for (((&[x, y, m], x_slot), y_slot), m_slot) in std::iter::zip(
                std::iter::zip(std::iter::zip(vertices, x_out), y_out),
                m_out,
            ) {
                let x = x.get();
                let y = y.get();
                let m = m.get();
                all_finite &= x.is_finite() & y.is_finite() & m.is_finite();
                x_slot.write(x);
                y_slot.write(y);
                m_slot.write(m);
            }
            // SAFETY: Every zipped slice has length `count`, so all `count` slots were initialized.
            unsafe {
                xs.set_len(count);
                ys.set_len(count);
                ms.set_len(count);
            }
            (xs, ys, None, Some(ms))
        },
        CoordinateAxes::XYZM => {
            let vertices = <[[F64<O>; 4]]>::ref_from_bytes(bytes)
                .expect("WKB XYZM coordinate bytes are a multiple of 32");
            let count = vertices.len();
            let mut xs = Vec::with_capacity(count);
            let mut ys = Vec::with_capacity(count);
            let mut zs = Vec::with_capacity(count);
            let mut ms = Vec::with_capacity(count);
            // SAFETY: `Vec::with_capacity(count)` guarantees `spare_capacity_mut().len() >= count`.
            let (x_out, y_out, z_out, m_out) = unsafe {
                (
                    xs.spare_capacity_mut().get_unchecked_mut(..count),
                    ys.spare_capacity_mut().get_unchecked_mut(..count),
                    zs.spare_capacity_mut().get_unchecked_mut(..count),
                    ms.spare_capacity_mut().get_unchecked_mut(..count),
                )
            };
            for ((((&[x, y, z, m], x_slot), y_slot), z_slot), m_slot) in std::iter::zip(
                std::iter::zip(
                    std::iter::zip(std::iter::zip(vertices, x_out), y_out),
                    z_out,
                ),
                m_out,
            ) {
                let x = x.get();
                let y = y.get();
                let z = z.get();
                let m = m.get();
                all_finite &= x.is_finite() & y.is_finite() & z.is_finite() & m.is_finite();
                x_slot.write(x);
                y_slot.write(y);
                z_slot.write(z);
                m_slot.write(m);
            }
            // SAFETY: Every zipped slice has length `count`, so all `count` slots were initialized.
            unsafe {
                xs.set_len(count);
                ys.set_len(count);
                zs.set_len(count);
                ms.set_len(count);
            }
            (xs, ys, Some(zs), Some(ms))
        },
    };
    if !all_finite {
        return Err(GeometryErrorKind::NonFiniteCoordinate.into());
    }
    CoordSeq::try_from_vecs(xs, ys, zs, ms)
}

/// A member's position inside a nested WKB container. Threaded only so a
/// nested-SRID conflict can name the offending path; the string is built
/// lazily, on error, from this parent-linked stack (no per-element alloc).
#[derive(Clone, Copy)]
struct WkbMemberPath<'a> {
    parent: Option<&'a Self>,
    container: u32,
    index: usize,
}

impl WkbMemberPath<'_> {
    fn render(&self) -> String {
        let mut segments = Vec::new();
        let mut node = Some(self);
        while let Some(current) = node {
            segments.push(format!(
                "{} member {}",
                super::wkb_container_name(current.container),
                current.index
            ));
            node = current.parent;
        }
        segments.reverse();
        segments.join(" > ")
    }
}

/// Reconcile an element's own EWKB SRID with the SRID inherited from an
/// enclosing element. PostGIS may stamp the SRID flag on nested members, so a
/// nested SRID equal to (or absent against) the parent's is accepted; only a
/// genuine parent/child disagreement is rejected, naming both codes and the
/// member path. Wire SRID 0 is normalized to `None` before this comparison.
fn resolve_nested_srid(
    inherited: Option<NonZeroU32>,
    local: Option<NonZeroU32>,
    path: Option<&WkbMemberPath<'_>>,
) -> Result<Option<NonZeroU32>> {
    match (inherited, local) {
        (Some(parent), Some(child)) if parent != child => {
            let location = path.map_or_else(|| "nested geometry".to_owned(), WkbMemberPath::render);
            Err(IoError::wkb(format!(
                "nested WKB SRID {} conflicts with enclosing SRID {} at {location}",
                child.get(),
                parent.get(),
            )))
        },
        (_, Some(child)) => Ok(Some(child)),
        (inherited, None) => Ok(inherited),
    }
}

impl WkbReader<'_> {
    /// Decode one top-level geometry and its normalized embedded SRID.
    ///
    /// SRID resolution is deferred to the caller ([`crate::io::crs_from_srid`])
    /// until a fallback check or final frame resolution needs the definition.
    /// Nested SRID conflicts are still checked here.
    fn read_shape(&mut self) -> Result<(Shape, Option<NonZeroU32>)> {
        self.read_geometry(None, None, 0)
    }

    /// Read one geometry, possibly a nested member. `inherited` is the SRID
    /// declared by an enclosing element and `path` its position; a nested SRID
    /// is reconciled against them by [`resolve_nested_srid`]. Returns the
    /// resolved SRID so it flows down to this geometry's own members.
    fn read_geometry(
        &mut self,
        inherited: Option<NonZeroU32>,
        path: Option<&WkbMemberPath<'_>>,
        depth: usize,
    ) -> Result<(Shape, Option<NonZeroU32>)> {
        if depth > MAX_NESTING {
            return Err(IoError::wkb(format!(
                "WKB geometry nesting exceeds the limit of {MAX_NESTING}"
            )));
        }
        let mut input = self.value.get(self.offset..).expect("reader within input");
        let prefix = Prefix::read(&mut input).map_err(|err| {
            IoError::wkb_at(self.value.len().wrapping_sub(input.len()), match err {
                HeaderError::InvalidOrder => "invalid WKB byte order",
                HeaderError::MissingOrder | HeaderError::TruncatedWord => "unexpected end of WKB",
            })
        })?;
        self.offset = self.value.len().wrapping_sub(input.len());
        let byte_order = prefix.order;
        let word = prefix.ty;
        if word.mixed_dimensions() {
            return self.error("WKB geometry type mixes ISO and EWKB dimensional encodings");
        }
        let (raw_geometry_type, geometry_type) = (word.raw(), word.base());
        let axes = CoordinateAxes::new(HasZ(word.has_z()), HasM(word.has_m()));
        let local_srid = prefix
            .read_srid(&mut input)
            .map_err(|_| IoError::wkb_at(self.offset, "unexpected end of WKB"))?;
        self.offset = self.value.len().wrapping_sub(input.len());
        let local_srid = crate::io::normalize_wire_srid(local_srid);
        if let (Some(ids), Some(seen), Some(code)) = (
            &mut self.namespace_srids,
            &mut self.seen_namespace_srids,
            local_srid,
        ) && seen.insert(code)
        {
            ids.push((
                code,
                path.map_or_else(|| "root".to_owned(), WkbMemberPath::render),
            ));
        }
        let mut srid = if self.namespace_srids.is_some() {
            local_srid.or(inherited)
        } else {
            resolve_nested_srid(inherited, local_srid, path)?
        };
        let Some(kind) = super::wkb_geometry_kind(geometry_type) else {
            return Err(IoError::wkb(unsupported_wkb_geometry_type_message(
                raw_geometry_type,
                geometry_type,
            )));
        };
        let shape = match kind {
            GeometryKind::Point => self.read_point_shape(byte_order, axes)?,
            GeometryKind::MultiPoint => {
                let (members, effective) = self.read_nested_typed(
                    byte_order,
                    geometry_type,
                    srid,
                    path,
                    |shape| match shape {
                        Shape::Point(point) => {
                            Self::require_member_axes(axes, CoordinateAxes::from_point(point))?;
                            Ok(MultiMember::Value(point))
                        },
                        Shape::Empty(GeometryKind::Point, empty_axes) => {
                            Self::require_member_axes(axes, empty_axes)?;
                            Ok(MultiMember::Empty)
                        },
                        Shape::MultiPoint(_)
                        | Shape::LineString(_)
                        | Shape::MultiLineString(_)
                        | Shape::Polygon(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Extended(_)
                        | Shape::Empty(..) => Err(IoError::wkb("MULTIPOINT member must be Point")),
                    },
                    depth,
                )?;
                srid = effective;
                if members.is_empty() {
                    Shape::typed_empty(GeometryKind::MultiPoint, axes)
                } else {
                    Shape::MultiPoint(MultiPoint::try_new(axes, members)?)
                }
            },
            GeometryKind::LineString => {
                let count = self.read_u32(byte_order)? as usize;
                if count == 0 {
                    return Ok((Shape::typed_empty(GeometryKind::LineString, axes), srid));
                }
                let points = self.read_coordseq(byte_order, axes, count)?;
                Shape::LineString(LineSeq::try_new(points)?)
            },
            GeometryKind::MultiLineString => {
                let (members, effective) = self.read_nested_typed(
                    byte_order,
                    geometry_type,
                    srid,
                    path,
                    |shape| match shape {
                        Shape::LineString(points) => {
                            Self::require_member_axes(axes, points.axes())?;
                            Ok(MultiMember::Value(points))
                        },
                        Shape::Empty(GeometryKind::LineString, empty_axes) => {
                            Self::require_member_axes(axes, empty_axes)?;
                            Ok(MultiMember::Empty)
                        },
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::MultiLineString(_)
                        | Shape::Polygon(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Extended(_)
                        | Shape::Empty(..) => {
                            Err(IoError::wkb("MULTILINESTRING member must be LineString"))
                        },
                    },
                    depth,
                )?;
                srid = effective;
                if members.is_empty() {
                    Shape::typed_empty(GeometryKind::MultiLineString, axes)
                } else {
                    Shape::MultiLineString(MultiLineString::try_new(axes, members)?)
                }
            },
            GeometryKind::Polygon => self.read_polygon_shape(byte_order, axes)?,
            GeometryKind::MultiPolygon => {
                let (members, effective) = self.read_nested_typed(
                    byte_order,
                    geometry_type,
                    srid,
                    path,
                    |shape| match shape {
                        Shape::Polygon(polygon) => {
                            Self::require_member_axes(axes, polygon.axes())?;
                            Ok(MultiMember::Value(polygon))
                        },
                        // Matching typed empty Polygon members remain explicit;
                        // validate their axes against the outer type.
                        Shape::Empty(GeometryKind::Polygon, empty_axes) => {
                            Self::require_member_axes(axes, empty_axes)?;
                            Ok(MultiMember::Empty)
                        },
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::LineString(_)
                        | Shape::MultiLineString(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Extended(_)
                        | Shape::Empty(..) => {
                            Err(IoError::wkb("MULTIPOLYGON member must be Polygon"))
                        },
                    },
                    depth,
                )?;
                srid = effective;
                if members.is_empty() {
                    Shape::typed_empty(GeometryKind::MultiPolygon, axes)
                } else {
                    Shape::MultiPolygon(MultiPolygon::try_new(axes, members)?)
                }
            },
            GeometryKind::GeometryCollection => {
                let (members, effective) =
                    self.read_nested_shapes(byte_order, geometry_type, srid, path, depth)?;
                srid = effective;
                if members.is_empty() {
                    Shape::typed_empty(GeometryKind::GeometryCollection, axes)
                } else {
                    Shape::geometry_collection(members)?
                }
            },
            GeometryKind::CircularString => {
                let count = self.read_u32(byte_order)? as usize;
                if count == 0 {
                    return Ok((Shape::typed_empty(GeometryKind::CircularString, axes), srid));
                }
                ExtendedShape::circular_string(self.read_coordseq(byte_order, axes, count)?)?
            },
            GeometryKind::Triangle => {
                match self.read_u32(byte_order)? {
                    0 => return Ok((Shape::typed_empty(GeometryKind::Triangle, axes), srid)),
                    1 => {},
                    _ => return Err(IoError::wkb("TRIANGLE must have exactly one ring")),
                }
                let ring = crate::io::admit_closed_ring(self.read_ring(byte_order, axes)?)?;
                ExtendedShape::triangle(ring.coords().clone())?
            },
            kind @ (GeometryKind::CompoundCurve
            | GeometryKind::CurvePolygon
            | GeometryKind::MultiCurve
            | GeometryKind::MultiSurface
            | GeometryKind::PolyhedralSurface
            | GeometryKind::Tin) => {
                let (members, effective) =
                    self.read_nested_shapes(byte_order, geometry_type, srid, path, depth)?;
                srid = effective;
                ExtendedShape::composite(kind, axes, members)?
            },
        };
        Ok((shape, srid))
    }

    fn read_u32(&mut self, byte_order: WkbByteOrder) -> Result<u32> {
        let bytes = self.read_array::<4>()?;
        Ok(match byte_order {
            WkbByteOrder::BigEndian => u32::from_be_bytes(bytes),
            WkbByteOrder::LittleEndian => u32::from_le_bytes(bytes),
        })
    }

    fn read_f64(&mut self, byte_order: WkbByteOrder) -> Result<f64> {
        let bytes = self.read_array::<8>()?;
        Ok(match byte_order {
            WkbByteOrder::BigEndian => f64::from_be_bytes(bytes),
            WkbByteOrder::LittleEndian => f64::from_le_bytes(bytes),
        })
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N]> {
        // `first_chunk` borrows `[u8; N]` directly (no `offset + N` that could
        // overflow, no intermediate copy); the success proves `offset + N <= len`
        // so the advance below cannot overflow.
        let out = *self
            .value
            .get(self.offset..)
            .and_then(<[u8]>::first_chunk::<N>)
            .ok_or_else(|| IoError::wkb_at(self.offset, "unexpected end of WKB"))?;
        self.offset = self.offset.wrapping_add(N);
        Ok(out)
    }

    /// Read a WKB point, decoding the OGC empty-point convention (every present
    /// ordinate `NaN`) to the typed empty carrying the header's axes. Raw
    /// ordinates are read first so the all-`NaN` sentinel is detected before
    /// `Point::new_axes` rejects non-finite coordinates.
    fn read_point_shape(
        &mut self,
        byte_order: WkbByteOrder,
        axes: CoordinateAxes,
    ) -> Result<Shape> {
        let x = self.read_f64(byte_order)?;
        let y = self.read_f64(byte_order)?;
        let z = axes
            .has_z()
            .then(|| self.read_f64(byte_order))
            .transpose()?;
        let m = axes
            .has_m()
            .then(|| self.read_f64(byte_order))
            .transpose()?;
        if wkb_point_is_empty(x, y, z, m, axes) {
            return Ok(Shape::typed_empty(GeometryKind::Point, axes));
        }
        Ok(Shape::Point(Point::new_axes(
            x,
            y,
            ZOrdinate(z),
            MOrdinate(m),
        )?))
    }

    /// Read a `count`-vertex coordinate run straight into separated `CoordSeq`
    /// columns. WKB stores interleaved `x, y, (z), (m)` per vertex, so a copy
    /// to deinterleave is unavoidable, but this skips any per-vertex `Point`
    /// build and `Vec<Point>` re-gather. (A `bytemuck` whole-run cast is not
    /// used here: WKB byte buffers are rarely `f64`-aligned, so the guarded
    /// cast would fall back to this scalar decode anyway.)
    fn read_coordseq(
        &mut self,
        byte_order: WkbByteOrder,
        axes: CoordinateAxes,
        count: usize,
    ) -> Result<CoordSeq> {
        let stride = NonZeroUsize::new(wkb_dimension(axes).wrapping_mul(size_of::<f64>()))
            .expect("WKB vertices contain XY");
        if count > self.remaining_bytes() / stride {
            return Err(IoError::wkb("WKB coordinate count exceeds remaining input"));
        }
        let byte_len = count.wrapping_mul(stride.get());
        let bytes = self
            .value
            .get(self.offset..)
            .and_then(|remaining| remaining.get(..byte_len))
            .expect("WKB coordinate span was admitted against remaining input");
        self.offset = self.offset.wrapping_add(byte_len);
        // Dispatch ONCE on (byte order, axes) — the loop body is fully
        // monomorphized, so the hot loop re-tests neither.
        match byte_order {
            WkbByteOrder::BigEndian => decode_coordseq_axes::<true>(bytes, axes),
            WkbByteOrder::LittleEndian => decode_coordseq_axes::<false>(bytes, axes),
        }
    }

    fn read_ring(&mut self, byte_order: WkbByteOrder, axes: CoordinateAxes) -> Result<CoordSeq> {
        let count = self.read_u32(byte_order)? as usize;
        // Floor only: ≥ MIN_VERTICES_OPEN corners. Shared `admit_closed_ring`
        // then silent-closes XY-open rings or rejects Z/M-open / too-short
        // closed rings — same policy as WKT (A1 uniformity).
        if count < Ring::MIN_VERTICES_OPEN {
            return Err(IoError::wkb(format!(
                "WKB polygon ring requires at least {} coordinates, got {count}",
                Ring::MIN_VERTICES_OPEN
            )));
        }
        self.read_coordseq(byte_order, axes, count)
    }

    /// Read a WKB polygon, decoding a zero-ring body to the typed empty
    /// polygon carrying the header's axes (the OGC empty-polygon convention)
    /// rather than erroring.
    fn read_polygon_shape(
        &mut self,
        byte_order: WkbByteOrder,
        axes: CoordinateAxes,
    ) -> Result<Shape> {
        let ring_count = self.read_u32(byte_order)? as usize;
        self.validate_ring_count(ring_count)?;
        if ring_count == 0 {
            return Ok(Shape::typed_empty(GeometryKind::Polygon, axes));
        }
        // Shared untrusted ring admission (same policy as WKT): silent-close
        // XY-open rings; reject Z/M-open; then pack. Winding/simplicity stay
        // for `Geometry.validate()`. Shell first, holes into final Vec.
        let shell = crate::io::admit_closed_ring(self.read_ring(byte_order, axes)?)?;
        let mut holes = Vec::with_capacity(ring_count.wrapping_sub(1));
        for _ in 1..ring_count {
            holes.push(crate::io::admit_closed_ring(
                self.read_ring(byte_order, axes)?,
            )?);
        }
        Ok(Shape::Polygon(Polygon::new(shell, holes)))
    }

    /// Read a container's members, threading the effective SRID across
    /// siblings: the first member that declares an EWKB SRID under an
    /// SRID-less container ESTABLISHES it (PostGIS payloads may stamp members
    /// only), and every later member reconciles against it, so sibling
    /// disagreement rejects with the member path. The established SRID is
    /// returned so the container adopts it.
    fn read_nested_shapes(
        &mut self,
        byte_order: WkbByteOrder,
        container: u32,
        inherited: Option<NonZeroU32>,
        parent: Option<&WkbMemberPath<'_>>,
        depth: usize,
    ) -> Result<(Vec<Shape>, Option<NonZeroU32>)> {
        let count = self.read_u32(byte_order)? as usize;
        self.validate_element_count(count)?;
        let mut shapes = Vec::with_capacity(count);
        let mut effective = inherited;
        for index in 0..count {
            let node = WkbMemberPath {
                parent,
                container,
                index,
            };
            let (shape, member_srid) =
                self.read_geometry(effective, Some(&node), depth.wrapping_add(1))?;
            effective = effective.or(member_srid);
            shapes.push(shape);
        }
        Ok((shapes, effective))
    }

    /// Decode a homogeneous nested container one member at a time, moving
    /// each concrete payload straight into the final typed vector. `extract`
    /// returns a typed member, including `MultiMember::Empty` for a matching
    /// typed empty, or `Err` for wrong kind / axes. A
    /// malformed or wrong-kind member is still fully decoded before the same
    /// container error is raised, preserving the generic reader's error
    /// precedence.
    fn read_nested_typed<T>(
        &mut self,
        byte_order: WkbByteOrder,
        container: u32,
        inherited: Option<NonZeroU32>,
        parent: Option<&WkbMemberPath<'_>>,
        mut extract: impl FnMut(Shape) -> Result<MultiMember<T>>,
        depth: usize,
    ) -> Result<(Vec<MultiMember<T>>, Option<NonZeroU32>)> {
        let count = self.read_u32(byte_order)? as usize;
        self.validate_element_count(count)?;
        let mut items = Vec::with_capacity(count);
        let mut effective = inherited;
        let mut member_error = None;
        for index in 0..count {
            let node = WkbMemberPath {
                parent,
                container,
                index,
            };
            let (shape, member_srid) =
                self.read_geometry(effective, Some(&node), depth.wrapping_add(1))?;
            effective = effective.or(member_srid);
            match extract(shape) {
                Ok(item) => items.push(item),
                Err(error) => {
                    // The old generic staging lane decoded every sibling
                    // before validating container member kinds. Retain that
                    // boundary error precedence without retaining each Shape.
                    member_error.get_or_insert(error);
                },
            }
        }
        if let Some(error) = member_error {
            return Err(error);
        }
        Ok((items, effective))
    }
}

fn unsupported_wkb_geometry_type_message(raw: u32, base: u32) -> String {
    let name = Kind::from_code(base).map(Kind::name);
    match name {
        Some(name) if raw == base => format!("unsupported WKB geometry type {name} ({base})"),
        Some(name) => format!("unsupported WKB geometry type {name} ({base}; raw {raw})"),
        None if raw == base => format!("unsupported WKB geometry type {base}"),
        None => format!("unsupported WKB geometry type {base} (raw {raw})"),
    }
}
