//! Bounded coordinate-plane polygon indexes and their source-query fallbacks.

use super::{
    Bounds, ControlFlow, HeapSize, Point, PointQuery, Polygon, Result, RingPointIndex, Shape,
    SourcePointLocation, StreamingLocation, YStabbingIndex, checked_index_count, point_in_bounds,
};

/// One bounded winding polygon: shell minus holes, with Y-stabbing on both levels.
pub(crate) struct PolygonPointIndex {
    pub(super) bounds: Option<Bounds>,
    pub(super) shell: RingPointIndex,
    pub(super) holes: YStabbingIndex<RingPointIndex>,
}

impl PolygonPointIndex {
    pub(crate) fn build_areal(polygon: &Polygon) -> Result<Option<Self>> {
        let Some(shell) = polygon.shell() else {
            return Ok(None);
        };
        let Some(shell) = RingPointIndex::build_winding(shell)? else {
            return Ok(None);
        };
        let hole_count = checked_index_count(polygon.holes().len())?;
        let mut holes = Vec::with_capacity(hole_count as usize);
        for hole in polygon.holes() {
            let Some(ring) = RingPointIndex::build_winding(hole)? else {
                return Ok(None);
            };
            holes.push(ring);
        }
        let holes = YStabbingIndex::build(holes, |ring| {
            (
                ring.bounds.minx(),
                ring.bounds.maxx(),
                ring.bounds.miny(),
                ring.bounds.maxy(),
            )
        })?;
        Ok(Some(Self {
            bounds: Some(shell.bounds),
            shell,
            holes,
        }))
    }

    /// Whether a probe that avoids every ring edge is interior; an edge contact
    /// remains for the exact source scan.
    pub(super) fn occupied_off_boundary(&self, x: f64, y: f64) -> Option<bool> {
        if !self.in_bounds_xy(x, y) {
            return Some(false);
        }
        let shell = self.shell.winding_off_boundary(x, y)?;
        if self.holes.items().is_empty() {
            return Some(shell != 0);
        }
        self.holes_occupied_off_boundary(x, y)
            .map(|hole_occupied| shell != 0 && !hole_occupied)
    }

    fn holes_occupied_off_boundary(&self, x: f64, y: f64) -> Option<bool> {
        let mut hole_occupied = false;
        let touched = self.holes.for_each_at_point(x, y, |hole| {
            hole.winding_off_boundary(x, y)
                .map_or(ControlFlow::Break(()), |winding| {
                    hole_occupied |= winding != 0;
                    ControlFlow::Continue(())
                })
        });
        touched.is_none().then_some(hole_occupied)
    }

    pub(super) fn occupied_off_boundary_query(
        &self,
        query: impl PointQuery,
    ) -> Result<Option<bool>> {
        if let Some(bounds) = self.bounds
            && !point_in_bounds(query, bounds)?
        {
            return Ok(Some(false));
        }
        let Some(shell) = self.shell.winding_off_boundary_query(query)? else {
            return Ok(None);
        };
        if shell == 0 {
            return Ok(Some(false));
        }
        let xy = query.index_xy();
        let mut hole_occupied = false;
        let mut error = None;
        let touched = self.holes.for_each_at_point(xy.x, xy.y, |hole| {
            match hole.winding_off_boundary_query(query) {
                Ok(Some(winding)) => {
                    hole_occupied |= winding != 0;
                    ControlFlow::Continue(())
                },
                Ok(None) => ControlFlow::Break(()),
                Err(failure) => {
                    error = Some(failure);
                    ControlFlow::Break(())
                },
            }
        });
        if let Some(error) = error {
            return Err(error);
        }
        Ok(touched.is_none().then_some(!hole_occupied))
    }

    pub(super) fn visit_indexed_into<Q: PointQuery>(
        &self,
        location: &mut StreamingLocation<Q>,
    ) -> Result<()> {
        let rings = std::iter::once(&self.shell).chain(self.holes.items().iter());
        location.visit_indexed_polygon_views(rings)
    }

    pub(super) fn location_from_indexed_edges(&self, point: Point) -> SourcePointLocation {
        let mut location = StreamingLocation::for_stored_point(point);
        self.visit_indexed_into(&mut location)
            .expect("stored point location does not construct exact values");
        location
            .finish()
            .expect("stored point location does not construct exact values")
    }

    fn in_bounds_xy(&self, x: f64, y: f64) -> bool {
        self.bounds.is_some_and(|bounds| {
            x >= bounds.minx() && x <= bounds.maxx() && y >= bounds.miny() && y <= bounds.maxy()
        })
    }
}

impl HeapSize for PolygonPointIndex {
    fn heap_bytes(&self) -> usize {
        self.shell
            .heap_bytes()
            .saturating_add(self.holes.heap_bytes())
    }
}

/// Source fallback for shapes without an indexed winding-ring plan.
pub(crate) struct ExactPointTester {
    pub(super) shape: Shape,
}

impl ExactPointTester {
    pub(super) fn covers_point(&self, point: Point) -> bool {
        crate::geometry::cartesian_point_covers(&self.shape, point)
    }
}

pub(super) fn location_from_indexed_parts<Q: PointQuery>(
    parts: &YStabbingIndex<PolygonPointIndex>,
    x: f64,
    y: f64,
    mut location: StreamingLocation<Q>,
) -> Result<SourcePointLocation> {
    let mut error = None;
    let _ = parts.for_each_at_point(x, y, |part| match part.visit_indexed_into(&mut location) {
        Ok(()) => ControlFlow::Continue(()),
        Err(failure) => {
            error = Some(failure);
            ControlFlow::Break(())
        },
    });
    if let Some(error) = error {
        return Err(error);
    }
    location.finish()
}

pub(super) fn indexed_parts_occupied_query(
    parts: &YStabbingIndex<PolygonPointIndex>,
    query: impl PointQuery,
) -> Result<Option<bool>> {
    let xy = query.index_xy();
    let mut occupied = false;
    let mut unresolved = false;
    let mut error = None;
    let _ = parts.for_each_at_point(xy.x, xy.y, |part| {
        let result = part.occupied_off_boundary_query(query);
        match result {
            Ok(Some(inside)) => {
                occupied |= inside;
                ControlFlow::Continue(())
            },
            Ok(None) => {
                unresolved = true;
                ControlFlow::Break(())
            },
            Err(failure) => {
                error = Some(failure);
                ControlFlow::Break(())
            },
        }
    });
    if let Some(error) = error {
        return Err(error);
    }
    Ok((!unresolved).then_some(occupied))
}
