//! Structural and selected-region receipts for scalar and packed readback.

use std::num::NonZeroUsize;
use std::ops::Range;

use super::{
    ShapeMembers, ShapeStructure, SurfaceStructure, matches_multipart_members,
    matches_shape_header, primitive_region_matches,
};
use crate::geometry::storage::ShapeRow;
use crate::geometry::{CoordinateAxes, GeometryKind, MultiMember, Shape};

#[derive(Default)]
pub(in crate::geometry) struct StructureHeaders {
    nodes: Vec<StructureHeader>,
    empty_members: Vec<usize>,
    surfaces: Vec<Option<SurfaceStructure>>,
}

pub(super) struct CapturedStructure {
    kind: GeometryKind,
    axes: CoordinateAxes,
    empty: bool,
    node: Option<NonZeroUsize>,
}

struct StructureHeader {
    kind: GeometryKind,
    axes: CoordinateAxes,
    empty: bool,
    members: Members,
    end: usize,
}

enum Members {
    Primitive,
    Multipart {
        count: usize,
        empty: Range<usize>,
    },
    SurfacePolygon(SurfaceStructure),
    SurfacePolygons {
        count: usize,
        empty: Range<usize>,
        polygons: Range<usize>,
    },
    Collection {
        count: usize,
    },
}

impl StructureHeaders {
    /// Move another receipt's headers into this store, rebasing its root.
    pub(super) fn append(&mut self, mut other: Self, root: &mut CapturedStructure) {
        let node_base = self.nodes.len();
        let empty_base = self.empty_members.len();
        let surface_base = self.surfaces.len();
        self.nodes.reserve(other.nodes.len());
        self.empty_members.reserve(other.empty_members.len());
        self.surfaces.reserve(other.surfaces.len());

        // Captured indices and ranges belong to the corresponding source
        // arrays, whose combined lengths have just been reserved.
        if let Some(node) = root.node {
            root.node = Some(node_id(node.get().wrapping_sub(1).wrapping_add(node_base)));
        }
        for node in &mut other.nodes {
            node.end = node.end.wrapping_add(node_base);
            match &mut node.members {
                Members::Multipart { empty, .. } => {
                    empty.start = empty.start.wrapping_add(empty_base);
                    empty.end = empty.end.wrapping_add(empty_base);
                },
                Members::SurfacePolygons {
                    empty, polygons, ..
                } => {
                    empty.start = empty.start.wrapping_add(empty_base);
                    empty.end = empty.end.wrapping_add(empty_base);
                    polygons.start = polygons.start.wrapping_add(surface_base);
                    polygons.end = polygons.end.wrapping_add(surface_base);
                },
                Members::Primitive | Members::SurfacePolygon(_) | Members::Collection { .. } => {},
            }
        }
        self.nodes.extend(other.nodes);
        self.empty_members.extend(other.empty_members);
        self.surfaces.extend(other.surfaces);
    }

    /// Replace a scalar's sole captured structure, reusing its header storage.
    pub(super) fn replace(&mut self, shape: &Shape) -> CapturedStructure {
        self.nodes.clear();
        self.empty_members.clear();
        self.surfaces.clear();
        self.capture(shape)
    }

    pub(super) fn capture(&mut self, shape: &Shape) -> CapturedStructure {
        let row = ShapeRow::Shape(shape);
        let node = match shape {
            Shape::Polygon(polygon) if SurfaceStructure::required(polygon) => {
                Some(node_id(self.capture_node(shape)))
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::Polygon(_)
            | Shape::Extended(_)
            | Shape::Empty(..) => None,
            Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_) => Some(node_id(self.capture_node(shape))),
        };
        CapturedStructure {
            kind: row.kind(),
            axes: row.axes(),
            empty: row.is_empty(),
            node,
        }
    }

    fn capture_node(&mut self, shape: &Shape) -> usize {
        let row = ShapeRow::Shape(shape);
        let root = self.nodes.len();
        self.nodes.push(StructureHeader {
            kind: row.kind(),
            axes: row.axes(),
            empty: row.is_empty(),
            members: Members::Primitive,
            end: root,
        });
        let members = match shape {
            Shape::GeometryCollection(parts) => {
                for part in parts {
                    self.capture_node(part);
                }
                Members::Collection { count: parts.len() }
            },
            Shape::MultiPoint(parts) => {
                let (count, empty) = self.capture_member_positions(parts.members());
                Members::Multipart { count, empty }
            },
            Shape::MultiLineString(parts) => {
                let (count, empty) = self.capture_member_positions(parts.members());
                Members::Multipart { count, empty }
            },
            Shape::MultiPolygon(parts) => {
                let (count, empty) = self.capture_member_positions(parts.members());
                if parts.iter().any(SurfaceStructure::required) {
                    let start = self.surfaces.len();
                    self.surfaces
                        .extend(parts.iter().map(SurfaceStructure::capture));
                    Members::SurfacePolygons {
                        count,
                        empty,
                        polygons: start..self.surfaces.len(),
                    }
                } else {
                    Members::Multipart { count, empty }
                }
            },
            Shape::Polygon(polygon) => SurfaceStructure::capture(polygon)
                .map_or(Members::Primitive, Members::SurfacePolygon),
            Shape::Point(_) | Shape::LineString(_) | Shape::Extended(_) | Shape::Empty(..) => {
                Members::Primitive
            },
        };
        let end = self.nodes.len();
        let node = self.nodes.get_mut(root).expect("the root was appended");
        node.members = members;
        node.end = end;
        root
    }

    fn capture_member_positions(
        &mut self,
        members: impl ExactSizeIterator<Item = MultiMember<usize>>,
    ) -> (usize, Range<usize>) {
        let count = members.len();
        let start = self.empty_members.len();
        self.empty_members.extend(
            members.enumerate().filter_map(|(index, member)| {
                matches!(member, MultiMember::Empty).then_some(index)
            }),
        );
        (count, start..self.empty_members.len())
    }

    pub(super) fn adopt(&mut self, structure: ShapeStructure) -> CapturedStructure {
        let mut header = CapturedStructure {
            kind: structure.kind,
            axes: structure.axes,
            empty: structure.empty,
            node: None,
        };
        if !matches!(&structure.members, ShapeMembers::Primitive) {
            header.node = Some(node_id(self.adopt_node(structure)));
        }
        header
    }

    fn adopt_node(&mut self, structure: ShapeStructure) -> usize {
        let root = self.nodes.len();
        self.nodes.push(StructureHeader {
            kind: structure.kind,
            axes: structure.axes,
            empty: structure.empty,
            members: Members::Primitive,
            end: root,
        });
        let members = match structure.members {
            ShapeMembers::Primitive => Members::Primitive,
            #[cfg(test)]
            ShapeMembers::Multipart { count, empty } => {
                let start = self.empty_members.len();
                self.empty_members.extend(empty);
                Members::Multipart {
                    count,
                    empty: start..self.empty_members.len(),
                }
            },
            ShapeMembers::SurfacePolygon(surface) => Members::SurfacePolygon(surface),
            #[cfg(test)]
            ShapeMembers::SurfacePolygons {
                count,
                empty,
                polygons,
            } => {
                let start = self.empty_members.len();
                self.empty_members.extend(empty);
                let polygon_start = self.surfaces.len();
                self.surfaces.extend(polygons);
                Members::SurfacePolygons {
                    count,
                    empty: start..self.empty_members.len(),
                    polygons: polygon_start..self.surfaces.len(),
                }
            },
            #[cfg(test)]
            ShapeMembers::Collection(parts) => {
                let count = parts.len();
                for part in parts {
                    self.adopt_node(part);
                }
                Members::Collection { count }
            },
        };
        let end = self.nodes.len();
        let node = self.nodes.get_mut(root).expect("the root was appended");
        node.members = members;
        node.end = end;
        root
    }

    pub(super) fn matches(&self, header: &CapturedStructure, row: ShapeRow<'_>) -> bool {
        if !matches_shape_header(header.kind, header.axes, header.empty, row) {
            return false;
        }
        if let Some(node) = header.node {
            return self.matches_node(node.get().wrapping_sub(1), row);
        }
        let shape = match row {
            ShapeRow::Handle(handle) => handle.shape(),
            ShapeRow::Shape(shape) => shape,
            ShapeRow::Point(_) | ShapeRow::Packed(_) => return primitive_region_matches(row),
        };
        primitive_region_matches(row)
            && matches!(
                shape,
                Shape::Point(_) | Shape::LineString(_) | Shape::Polygon(_) | Shape::Empty(..)
            )
    }

    fn matches_node(&self, root: usize, row: ShapeRow<'_>) -> bool {
        let Some(header) = self.nodes.get(root) else {
            return false;
        };
        if !matches_shape_header(header.kind, header.axes, header.empty, row) {
            return false;
        }
        let shape = match row {
            ShapeRow::Handle(handle) => handle.shape(),
            ShapeRow::Shape(shape) => shape,
            ShapeRow::Point(_) | ShapeRow::Packed(_) => {
                return match &header.members {
                    Members::Primitive => primitive_region_matches(row),
                    Members::SurfacePolygon(surface) => match row {
                        ShapeRow::Packed(packed) => surface.matches_packed(packed.polygon_region()),
                        ShapeRow::Handle(_) | ShapeRow::Shape(_) | ShapeRow::Point(_) => false,
                    },
                    Members::Multipart { .. }
                    | Members::SurfacePolygons { .. }
                    | Members::Collection { .. } => false,
                };
            },
        };
        match shape {
            Shape::GeometryCollection(parts) => {
                let Members::Collection { count } = header.members else {
                    return false;
                };
                if count != parts.len() {
                    return false;
                }
                let mut next = root
                    .checked_add(1)
                    .expect("the root indexes a stored header");
                for part in parts {
                    if !self.matches_node(next, ShapeRow::Shape(part)) {
                        return false;
                    }
                    let Some(child) = self.nodes.get(next) else {
                        return false;
                    };
                    next = child.end;
                }
                next == header.end
            },
            Shape::MultiPoint(parts) => self.matches_members(&header.members, parts.members()),
            Shape::MultiLineString(parts) => self.matches_members(&header.members, parts.members()),
            Shape::MultiPolygon(parts) => {
                if !self.matches_members(&header.members, parts.members()) {
                    return false;
                }
                match &header.members {
                    Members::SurfacePolygons { polygons, .. } => {
                        self.surfaces.get(polygons.clone()).is_some_and(|expected| {
                            expected.len() == parts.len()
                                && expected.iter().zip(parts.iter()).all(|(expected, actual)| {
                                    expected.as_ref().map_or_else(
                                        || !SurfaceStructure::required(actual),
                                        |surface| surface.matches_polygon(actual),
                                    )
                                })
                        })
                    },
                    Members::Multipart { .. } => parts
                        .iter()
                        .all(|polygon| !SurfaceStructure::required(polygon)),
                    Members::Primitive
                    | Members::SurfacePolygon(_)
                    | Members::Collection { .. } => false,
                }
            },
            Shape::Polygon(polygon) => match &header.members {
                Members::Primitive => !SurfaceStructure::required(polygon),
                Members::SurfacePolygon(surface) => surface.matches_polygon(polygon),
                Members::Multipart { .. }
                | Members::SurfacePolygons { .. }
                | Members::Collection { .. } => false,
            },
            Shape::Point(_) | Shape::LineString(_) | Shape::Extended(_) | Shape::Empty(..) => {
                matches!(header.members, Members::Primitive)
            },
        }
    }

    fn matches_members(
        &self,
        expected: &Members,
        members: impl ExactSizeIterator<Item = MultiMember<usize>>,
    ) -> bool {
        let (count, empty) = match expected {
            Members::Multipart { count, empty } | Members::SurfacePolygons { count, empty, .. } => {
                (count, empty)
            },
            Members::Primitive | Members::SurfacePolygon(_) | Members::Collection { .. } => {
                return false;
            },
        };
        self.empty_members
            .get(empty.clone())
            .is_some_and(|empty| matches_multipart_members(*count, empty.iter().copied(), members))
    }
}

const fn node_id(index: usize) -> NonZeroUsize {
    NonZeroUsize::new(
        index
            .checked_add(1)
            .expect("an allocated node index has a successor"),
    )
    .expect("a node index plus one is nonzero")
}
