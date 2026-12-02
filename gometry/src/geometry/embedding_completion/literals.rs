//! Literal-to-output bindings and structural readback for published geometry.
//!
//! A Full polygon has a polygon row but no ring rows or coordinate images.
//! These maps describe stored records; selected-support decisions belong to
//! the producing topology.

use super::{ResourceError, Result, Work};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::storage::ShapeRow;
use crate::geometry::storage::areal::PolygonRegionRow;
use crate::geometry::types::{PolygonRegion, SurfaceSide};
use crate::geometry::{CoordinateAxes, GeometryErrorKind, GeometryKind, Shape};

mod flat;
mod structures;

pub(in crate::geometry) use flat::{FlatLiteralLayout, FlatRowBinding, FlatRowLayout};

#[derive(Debug, Eq, PartialEq)]
pub(in crate::geometry) struct LiteralPoint<I> {
    pub(in crate::geometry) output: u32,
    pub(in crate::geometry) axes: CoordinateAxes,
    pub(in crate::geometry) image: I,
}

#[derive(Debug, Eq, PartialEq)]
#[cfg(test)]
pub(in crate::geometry) struct LiteralSequence<I> {
    pub(in crate::geometry) output: u32,
    pub(in crate::geometry) axes: CoordinateAxes,
    pub(in crate::geometry) images: Vec<I>,
}

#[derive(Debug, Eq, PartialEq)]
#[cfg(test)]
pub(in crate::geometry) struct LiteralPolygon<I> {
    pub(in crate::geometry) output: u32,
    pub(in crate::geometry) axes: CoordinateAxes,
    /// Absent only for coordinate-free Full; its hole rows are also empty.
    pub(in crate::geometry) shell: Option<LiteralSequence<I>>,
    pub(in crate::geometry) holes: Vec<LiteralSequence<I>>,
}

#[cfg(test)]
impl<I> LiteralPolygon<I> {
    fn validate_ring_rows(&self) -> Result<()> {
        if self.shell.is_none() && (self.axes != CoordinateAxes::XY || !self.holes.is_empty()) {
            return Err(GeometryErrorKind::Invalid(
                "coordinate-free polygon literal maps require XY axes and no ring rows".into(),
            )
            .into());
        }
        if self
            .shell
            .as_ref()
            .is_some_and(|shell| shell.output != self.output)
            || self.holes.iter().any(|hole| hole.output != self.output)
        {
            return Err(GeometryErrorKind::Invalid(
                "polygon ring rows lost their logical output identity".into(),
            )
            .into());
        }
        Ok(())
    }
}

#[cfg(test)]
pub(in crate::geometry) struct ShapeLiteralLayout<I> {
    pub(in crate::geometry) structure: Option<ShapeStructure>,
    pub(in crate::geometry) points: Vec<LiteralPoint<I>>,
    pub(in crate::geometry) lines: Vec<LiteralSequence<I>>,
    pub(in crate::geometry) polygons: Vec<LiteralPolygon<I>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::geometry) struct ShapeStructure {
    kind: crate::geometry::GeometryKind,
    axes: CoordinateAxes,
    empty: bool,
    members: ShapeMembers,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ShapeMembers {
    Primitive,
    #[cfg(test)]
    Multipart {
        count: usize,
        empty: Vec<usize>,
    },
    SurfacePolygon(SurfaceStructure),
    #[cfg(test)]
    SurfacePolygons {
        count: usize,
        empty: Vec<usize>,
        polygons: Vec<Option<SurfaceStructure>>,
    },
    #[cfg(test)]
    Collection(Vec<ShapeStructure>),
}

/// Finite selected-region metadata that coordinate image records cannot express.
///
/// Full is already distinguished by nonempty headers and zero-ring literal maps.
#[derive(Clone, Debug, Eq, PartialEq)]
struct SurfaceStructure(std::borrow::Cow<'static, [SurfaceSide]>);

impl SurfaceStructure {
    /// Retain a single selected side without allocating a side column.
    const fn single(side: SurfaceSide) -> Self {
        Self(std::borrow::Cow::Borrowed(match side {
            SurfaceSide::Left => &[SurfaceSide::Left],
            SurfaceSide::Right => &[SurfaceSide::Right],
        }))
    }

    const fn required(polygon: &crate::geometry::Polygon) -> bool {
        matches!(polygon.region, PolygonRegion::Surface { .. })
    }

    fn capture(polygon: &crate::geometry::Polygon) -> Option<Self> {
        match &polygon.region {
            PolygonRegion::Planar { .. } | PolygonRegion::Full => None,
            PolygonRegion::Surface { shell, holes } if holes.is_empty() => {
                Some(Self::single(shell.interior))
            },
            PolygonRegion::Surface { shell, holes } => Some(Self(
                std::iter::once(shell.interior)
                    .chain(holes.iter().map(|hole| hole.interior))
                    .collect::<Vec<_>>()
                    .into(),
            )),
        }
    }

    fn matches_polygon(&self, polygon: &crate::geometry::Polygon) -> bool {
        match &polygon.region {
            PolygonRegion::Surface { shell, holes } => self
                .0
                .iter()
                .copied()
                .eq(std::iter::once(shell.interior).chain(holes.iter().map(|hole| hole.interior))),
            PolygonRegion::Planar { .. } | PolygonRegion::Full => false,
        }
    }

    fn matches_packed(&self, region: Option<PolygonRegionRow<'_>>) -> bool {
        match region {
            Some(PolygonRegionRow::Surface(actual)) => self.0.iter().eq(actual.iter()),
            None
            | Some(PolygonRegionRow::Empty | PolygonRegionRow::Planar | PolygonRegionRow::Full) => {
                false
            },
        }
    }
}

fn primitive_region_matches(row: ShapeRow<'_>) -> bool {
    match row {
        ShapeRow::Handle(handle) => primitive_region_matches(ShapeRow::Shape(handle.shape())),
        ShapeRow::Shape(Shape::Polygon(polygon)) => !SurfaceStructure::required(polygon),
        ShapeRow::Packed(packed) => {
            !matches!(packed.polygon_region(), Some(PolygonRegionRow::Surface(_)))
        },
        ShapeRow::Point(_) | ShapeRow::Shape(_) => true,
    }
}

#[cfg(test)]
impl ShapeMembers {
    fn member_positions(
        members: impl ExactSizeIterator<Item = crate::geometry::MultiMember<usize>>,
    ) -> (usize, Vec<usize>) {
        (
            members.len(),
            members
                .enumerate()
                .filter_map(|(index, member)| {
                    matches!(member, crate::geometry::MultiMember::Empty).then_some(index)
                })
                .collect(),
        )
    }
}

impl ShapeStructure {
    #[cfg(test)]
    pub(in crate::geometry) fn capture(shape: &Shape) -> Self {
        let row = ShapeRow::Shape(shape);
        let mut header = Self::primitive(row.kind(), row.axes(), row.is_empty());
        match shape {
            Shape::GeometryCollection(parts) => {
                header.members =
                    ShapeMembers::Collection(parts.iter().map(Self::capture).collect());
            },
            Shape::MultiPoint(parts) => {
                let (count, empty) = ShapeMembers::member_positions(parts.members());
                header.members = ShapeMembers::Multipart { count, empty };
            },
            Shape::MultiLineString(parts) => {
                let (count, empty) = ShapeMembers::member_positions(parts.members());
                header.members = ShapeMembers::Multipart { count, empty };
            },
            Shape::MultiPolygon(parts) => {
                let (count, empty) = ShapeMembers::member_positions(parts.members());
                header.members = if parts.iter().any(SurfaceStructure::required) {
                    ShapeMembers::SurfacePolygons {
                        count,
                        empty,
                        polygons: parts.iter().map(SurfaceStructure::capture).collect(),
                    }
                } else {
                    ShapeMembers::Multipart { count, empty }
                };
            },
            Shape::Polygon(polygon) => {
                if let Some(surface) = SurfaceStructure::capture(polygon) {
                    header.members = ShapeMembers::SurfacePolygon(surface);
                }
            },
            Shape::Point(_) | Shape::LineString(_) | Shape::Empty(..) => {},
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
        header
    }

    pub(in crate::geometry) const fn primitive(
        kind: crate::geometry::GeometryKind,
        axes: CoordinateAxes,
        empty: bool,
    ) -> Self {
        Self {
            kind,
            axes,
            empty,
            members: ShapeMembers::Primitive,
        }
    }

    /// Capture a single-ring polygon's producer-selected region without rebuilding it.
    pub(in crate::geometry) fn polygon_ring(
        axes: CoordinateAxes,
        empty: bool,
        side: Option<SurfaceSide>,
    ) -> Self {
        let mut structure = Self::primitive(GeometryKind::Polygon, axes, empty);
        if let Some(side) = side {
            structure.members = ShapeMembers::SurfacePolygon(SurfaceStructure::single(side));
        }
        structure
    }
}

fn matches_shape_header(
    kind: crate::geometry::GeometryKind,
    axes: CoordinateAxes,
    empty: bool,
    row: ShapeRow<'_>,
) -> bool {
    kind == row.kind() && axes == row.axes() && empty == row.is_empty()
}

fn matches_multipart_members(
    count: usize,
    empty: impl Iterator<Item = usize>,
    members: impl ExactSizeIterator<Item = crate::geometry::MultiMember<usize>>,
) -> bool {
    count == members.len()
        && empty.eq(members.enumerate().filter_map(|(index, member)| {
            matches!(member, crate::geometry::MultiMember::Empty).then_some(index)
        }))
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry) struct LiteralAddress {
    pub(in crate::geometry) operation: u32,
    pub(in crate::geometry) logical_row: usize,
    pub(in crate::geometry) group_row: Option<usize>,
    pub(in crate::geometry) value_row: Option<usize>,
    pub(in crate::geometry) output: u32,
}

#[cfg(test)]
pub(in crate::geometry) struct LiteralRowLayout<I> {
    pub(in crate::geometry) operation: u32,
    pub(in crate::geometry) logical_row: usize,
    pub(in crate::geometry) group_row: Option<usize>,
    pub(in crate::geometry) value_row: Option<usize>,
    pub(in crate::geometry) layout: ShapeLiteralLayout<I>,
}

#[cfg(test)]
impl<I> ShapeLiteralLayout<I> {
    pub(in crate::geometry) fn with_structure(mut self, shape: &Shape) -> Self {
        self.structure = Some(ShapeStructure::capture(shape));
        self
    }
}

pub(super) fn validate_dense_output_ids(
    values: impl ExactSizeIterator<Item = u32>,
    count: usize,
    work: &mut impl Work,
) -> Result<()> {
    work.charge_into_error(u64::try_from(count).map_err(|_| ResourceError::SizeOverflow)?)?;
    if values.len() != count {
        return Err(GeometryErrorKind::Invalid(
            "literal logical output IDs do not cover their rows".into(),
        )
        .into());
    }

    let mut unordered_ids: Option<Vec<u32>> = None;
    for (index, id) in values.enumerate() {
        if let Some(ids) = &mut unordered_ids {
            ids.push(id);
        } else if usize::try_from(id).ok() != Some(index) {
            let mut ids = Vec::with_capacity(count);
            ids.extend(
                (0..index)
                    .map(|value| u32::try_from(value).expect("the ordered ID prefix fits in u32")),
            );
            ids.push(id);
            unordered_ids = Some(ids);
        }
    }

    let Some(mut ids) = unordered_ids else {
        return Ok(());
    };
    validate_unordered_output_ids(&mut ids, work)
}

fn validate_unordered_output_ids(ids: &mut [u32], work: &mut impl Work) -> Result<()> {
    try_sort_by_with_work(ids, work, |left, right, work| {
        work.charge_into_error(1)?;
        Ok(left.cmp(right))
    })?;
    if ids
        .iter()
        .enumerate()
        .any(|(index, &id)| usize::try_from(id).ok() != Some(index))
    {
        return Err(GeometryErrorKind::Invalid(
            "literal logical output IDs are missing or repeated".into(),
        )
        .into());
    }
    Ok(())
}
