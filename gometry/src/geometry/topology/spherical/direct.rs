//! Constant support, original point sets and exterior-face shortcuts for spherical location.
//! No rounded Cartesian direction identifies an authored site or great-circle edge.

use super::support::RowSupport;
use super::{OriginalCells, SpanNominations};
use crate::HeapSize as _;
use crate::collections::{HashSet, HashSetExt as _};
use crate::error::Result;
use crate::geographic::{GeographicFrame, admit_coordinates};
use crate::geometry::sources::{SourceCatalog, SourcePolygon};
use crate::geometry::{Bounds, GeometryErrorKind, Loc, Point, PointKey, Shape};

pub(super) struct DirectSphericalPointOperand {
    frame: GeographicFrame,
    support: PointSupport,
}

enum PointSupport {
    Constant(Loc),
    Sites(HashSet<PointKey>),
}

pub(super) fn admit_point(frame: GeographicFrame, point: Point) -> Result<()> {
    admit_coordinates(frame, &Shape::Point(point))
        .map_err(|error| GeometryErrorKind::message(error.to_string()))
}

impl DirectSphericalPointOperand {
    pub(super) fn from_sites(sources: &SourceCatalog) -> Result<Option<Self>> {
        if !sources.paths.is_empty() {
            return Ok(None);
        }
        let frame = sources.spherical_frame();
        let full = sources
            .polygons
            .iter()
            .any(SourcePolygon::full_without_rims);
        let mut sites = HashSet::with_capacity(if full { 0 } else { sources.points.len() });
        for p in &sources.points {
            admit_point(frame, p.point)?;
            if !full {
                sites.insert(frame.original_spherical_site_key(p.point));
            }
        }
        let support = if full {
            PointSupport::Constant(Loc::Interior)
        } else if sites.is_empty() {
            PointSupport::Constant(Loc::Exterior)
        } else {
            PointSupport::Sites(sites)
        };
        Ok(Some(Self { frame, support }))
    }

    pub(super) const fn frame(&self) -> GeographicFrame {
        self.frame
    }

    pub(super) fn location(&self, point: Point) -> Result<Loc> {
        admit_point(self.frame, point)?;
        Ok(match &self.support {
            PointSupport::Constant(loc) => *loc,
            PointSupport::Sites(sites)
                if sites.contains(&self.frame.original_spherical_site_key(point)) =>
            {
                Loc::Interior
            },
            PointSupport::Sites(_) => Loc::Exterior,
        })
    }

    pub(super) fn locations(&self, points: &[Point]) -> Result<Vec<Loc>> {
        points.iter().map(|&point| self.location(point)).collect()
    }

    pub(super) fn heap_bytes(&self) -> usize {
        match &self.support {
            PointSupport::Sites(sites) => sites.heap_bytes(),
            PointSupport::Constant(_) => 0,
        }
    }
}

/// In a longitude wedge narrower than a half-turn, the horizontal projection of
/// a minor arc is a positive combination of its endpoints' projections: it cannot
/// reach a pole or leave the wedge. The complement is one connected open face.
/// The same positive combination keeps an all-northern or all-southern rim on
/// its own side of the equator. No bound on intermediate arc latitude is assumed.
#[derive(Clone, Copy)]
pub(super) struct MeridianWedge(Bounds);

impl MeridianWedge {
    pub(super) fn from_shape(frame: GeographicFrame, shape: &Shape) -> Option<Self> {
        if frame != GeographicFrame::crs84() {
            return None;
        }
        shape
            .bounds()
            .filter(|b| frame.bounds_certify_ordinary_support(*b))
            .map(Self)
    }

    pub(super) fn outside(self, point: Point) -> bool {
        let b = self.0;
        // These checks admit the query as well as ruling out aliases. Other
        // sheets, invalid coordinates and corrected pole spellings take the locator.
        point.x.abs() <= 180.0
            && point.y.abs() <= 90.0
            && (point.x < b.minx()
                || point.x > b.maxx()
                || GeographicFrame::crs84().is_pole_latitude(point.y)
                || (point.y >= 0.0 && b.maxy() < 0.0)
                || (point.y <= 0.0 && b.miny() > 0.0))
    }
}

/// The outside label is *not* necessarily Exterior: a directed shell can select
/// the globe outside a small cavity. Read the label from the composed atlas.
#[derive(Clone, Copy)]
pub(super) struct OutsideWedge {
    wedge: MeridianWedge,
    background: Loc,
}

impl OutsideWedge {
    pub(super) fn build(
        shape: &Shape,
        cells: &OriginalCells,
        rows: &RowSupport,
    ) -> Result<Option<Self>> {
        let Some(wedge) = MeridianWedge::from_shape(cells.sources.spherical_frame(), shape) else {
            return Ok(None);
        };
        let background = cells.locate_row_point(
            rows,
            0,
            Point::new_raw_xy(0.0, 90.0),
            &mut SpanNominations::default(),
        )?;
        Ok(Some(Self { wedge, background }))
    }

    pub(super) fn location(self, point: Point) -> Option<Loc> {
        self.wedge.outside(point).then_some(self.background)
    }

    pub(super) fn locations(
        self,
        cells: &OriginalCells,
        rows: &RowSupport,
        points: &[Point],
        spans: &mut SpanNominations,
    ) -> Result<Vec<Loc>> {
        let mut pending = Vec::new();
        let mut indices = Vec::new();
        for (i, &point) in points.iter().enumerate() {
            if self.location(point).is_none() {
                pending.push(point);
                indices.push(i);
            }
        }
        let mut result = vec![self.background; points.len()];
        if !pending.is_empty() {
            let locations = cells.locate_row_points(rows, 0, &pending, spans)?;
            for (i, loc) in indices.into_iter().zip(locations) {
                *result
                    .get_mut(i)
                    .expect("index belongs to the source point group") = loc;
            }
        }
        Ok(result)
    }
}
