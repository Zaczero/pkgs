//! Collect original chart sources and derive their seam/pole chart pieces.
//! Source edges retain original attribute records before chart construction.

use super::{
    ChartPieceId, ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory,
    ExactLineBoundary, ExactSourceEdge, ExactSourceLine, ExactSourcePolygon, ExactSourceRange,
    ExactSourceRing, SourceEdgeId, SourceEdgeKind, SourceLineId, SourcePolygonId, SourceRingId,
    SourceRowId, local_longitude_edge,
};
use crate::error::{ResourceError, Result};
#[cfg(test)]
use crate::geographic::GeographicInputs;
use crate::geographic::{GeographicFrame, Latitude, RingDomain, RingSummary, ScalarGeographicView};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::ordinates::{RootCatalog, RootId, RootSourceData};
use crate::geometry::sources::{OriginalSourcePathKind, SourceCatalog};
use crate::geometry::tessellation::exact::{ExactDyadic, ExactRational};
use crate::geometry::{
    Component, Coordinates as _, GeometryErrorKind, Point, Polygon, RingKind, Shape,
    same_topological_coordinate,
};
#[cfg(test)]
use crate::work::Unmetered;
use crate::work::Work;

impl ExactGeographicChartInventory {
    #[cfg(test)]
    pub(in crate::geometry::topology) fn collect(inputs: &GeographicInputs<'_>) -> Result<Self> {
        Self::collect_views(inputs.frame(), inputs.views().iter().copied())
    }

    #[cfg(test)]
    pub(in crate::geometry::topology) fn collect_views<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = ScalarGeographicView<'a>>,
    ) -> Result<Self> {
        let mut work = Unmetered;
        Self::collect_views_with_work(frame, views, &mut work)
    }

    pub(in crate::geometry::topology) fn collect_views_with_work<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = ScalarGeographicView<'a>>,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::collect_views_inner(frame, views, false, None, work)
    }

    pub(in crate::geometry::topology) fn collect_views_as_set_with_work<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = ScalarGeographicView<'a>>,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::collect_views_inner(frame, views, true, None, work)
    }

    /// Omit provably vanished members before they can add a mark or
    /// donor. Their original row ordinals still participate in selection.
    pub(in crate::geometry::topology) fn collect_grid_nonareal_views<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = ScalarGeographicView<'a>>,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::collect_views_inner(frame, views, true, Some(grid), work)
    }

    fn collect_views_inner<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = ScalarGeographicView<'a>>,
        as_set: bool,
        grid: Option<PlanarGrid>,
        work: &mut impl Work,
    ) -> Result<Self> {
        work.charge_into_error(
            u64::try_from(views.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut inventory = Self::new(frame, views.len());
        for (row, view) in views.enumerate() {
            work.charge_into_error(1)?;
            if view.frame() != frame {
                return Err(GeometryErrorKind::Invalid(
                    "exact geographic source views do not share one frame".into(),
                )
                .into());
            }
            let row = SourceRowId(u32::try_from(row).map_err(|_| ResourceError::SizeOverflow)?);
            if as_set {
                inventory.append_shape_as_set(view.shape(), row, grid, work)?;
            } else {
                inventory.append_shape(view.shape(), row, work)?;
            }
        }
        Ok(inventory)
    }

    /// Reject only an unpublishable terminal latitude on a line segment
    /// forced to retain positive extent. An admissible opposite latitude
    /// and an inadmissible terminal one are necessarily distinct. A
    /// potentially retiring segment, derived cut or alias supplies no proof.
    pub(in crate::geometry::topology) fn admits_grid_line_boundary_latitudes(
        &self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<bool> {
        let mut previous = None;
        for boundary in &self.line_boundaries {
            work.charge_into_error(1)?;
            if previous == Some(boundary.edge) {
                continue;
            }
            let points = self.source_edge_points(boundary.edge);
            if points.iter().any(|p| {
                !same_topological_coordinate(Latitude::from_admitted(self.frame, p.y).get(), p.y)
            }) {
                continue;
            }
            let [terminal, other] = if boundary.at_end {
                [points[1], points[0]]
            } else {
                points
            };
            if same_topological_coordinate(terminal.y, other.y) {
                continue;
            }
            let terminal_ok = grid
                .geographic_stored_latitude_with_work(self.frame, terminal.y, work)?
                .is_some();
            // If both boundaries use this edge, either one can prove the
            // obstruction. Consume the pair once rather than snap it twice.
            let shared_terminal = self.active_line(boundary.line).source_edges.len() == 1;
            if (!terminal_ok || shared_terminal)
                && grid
                    .geographic_stored_latitude_with_work(self.frame, other.y, work)?
                    .is_some()
                    != terminal_ok
            {
                return Ok(false);
            }
            previous = shared_terminal.then_some(boundary.edge);
        }
        Ok(true)
    }

    /// Prepare independent point pins once for all candidate drawings.
    /// False is a proved point-domain incompatibility, not a route refusal.
    pub(in crate::geometry::topology) fn prepare_grid_point_pins(
        &mut self,
        grid: PlanarGrid,
        work: &mut impl Work,
    ) -> Result<bool> {
        let Some(latitudes) = self
            .source_catalog
            .grid_point_latitudes(self.frame, grid, work)?
        else {
            return Ok(false);
        };
        self.grid_point_latitudes = latitudes;
        Ok(true)
    }

    pub(super) const fn new(frame: GeographicFrame, row_count: usize) -> Self {
        Self {
            frame,
            row_count,
            source_catalog: SourceCatalog::empty(
                crate::geometry::TopologyDomain::Chart(frame),
                row_count,
            ),
            grid_point_latitudes: Vec::new(),
            edges: Vec::new(),
            retained_grid_edges: None,
            grid_return_projection: None,
            pieces: Vec::new(),
            lines: Vec::new(),
            rings: Vec::new(),
            polygons: Vec::new(),
            line_boundaries: Vec::new(),
        }
    }

    fn append_shape(
        &mut self,
        shape: &Shape,
        row: SourceRowId,
        work: &mut impl Work,
    ) -> Result<()> {
        shape.try_for_each_component(&mut |source| {
            work.charge_into_error(1)?;
            self.append_component(source, row, None, None, work)
        })
    }

    fn append_shape_as_set(
        &mut self,
        shape: &Shape,
        row: SourceRowId,
        grid: Option<PlanarGrid>,
        work: &mut impl Work,
    ) -> Result<()> {
        let axes = shape
            .axes_with_work(work)
            .map_err(|error| -> crate::error::Error { error.into() })?;
        if !axes.has_z() && !axes.has_m() {
            return shape.try_for_each_first_component(&mut |source| {
                work.charge_into_error(1)?;
                self.append_component(source, row, None, grid, work)
            });
        }
        // Repeated owners have identical occupied support, but each logical
        // occurrence still contributes to the final attribute mean.
        crate::geometry::for_each_weighted_leaf_with_work(shape, work, |leaf, weight, work| {
            leaf.try_for_each_component(&mut |source| {
                work.charge_into_error(1)?;
                self.append_component(source, row, Some(weight), grid, work)
            })
        })
    }

    fn append_component(
        &mut self,
        source: Component<'_>,
        row: SourceRowId,
        weight: Option<&ExactDyadic>,
        grid: Option<PlanarGrid>,
        work: &mut impl Work,
    ) -> Result<()> {
        if let Some(grid) = grid {
            let withdrawn = match source {
                Component::LineString(line) => {
                    forced_closed_grid_line_collapse(self.frame, line, grid, work)?
                },
                Component::Polygon(polygon) => {
                    forced_closed_grid_polygon_collapse(self.frame, polygon, grid, work)?
                },
                Component::Point(_) => false,
            };
            if withdrawn {
                return Ok(());
            }
        }
        self.source_catalog
            .append_component(source, row.0 as usize, weight, true)?;
        match source {
            Component::Point(_) => {
                work.charge_into_error(1)?;
                Ok(())
            },
            Component::LineString(line) => self.push_line(line.as_coords(), row, work),
            Component::Polygon(polygon) => self.push_polygon_with_work(polygon, row, work),
        }
    }

    fn push_line(
        &mut self,
        coordinates: &crate::geometry::CoordSeq,
        row: SourceRowId,
        work: &mut impl Work,
    ) -> Result<()> {
        let segment_count = coordinates.coord_count().saturating_sub(1);
        work.charge_into_error(
            u64::try_from(segment_count).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        self.reserve_source_edges(segment_count, work)?;
        let line =
            SourceLineId(u32::try_from(self.lines.len()).map_err(|_| ResourceError::SizeOverflow)?);
        let edge_start = self.edges.len();
        let piece_start = self.pieces.len();
        let mut first_edge = None;
        let mut last_edge = None;
        for pair in coordinates.segment_pairs() {
            work.charge_into_error(1)?;
            let [start, end] = pair;
            let before = self.pieces.len();
            let (source, _) = self.append_source_edge_with_work(
                start,
                end,
                row,
                SourceEdgeKind::Line { line },
                0,
                work,
            )?;
            if self.pieces.len() != before {
                first_edge.get_or_insert(source);
                last_edge = Some(source);
            }
        }
        if self.pieces.len() == piece_start {
            work.charge_into_error(
                u64::try_from(coordinates.coord_count())
                    .map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            let record = self
                .source_catalog
                .paths
                .last()
                .expect("line component was captured in the source catalog")
                .record;
            for (vertex, point) in coordinates.iter_coords().enumerate() {
                self.source_catalog
                    .append_point_alias(point, vertex, row.0 as usize, record);
            }
        } else if let (Some(first), Some(last)) = (first_edge, last_edge) {
            work.charge_into_error(2)?;
            self.line_boundaries.reserve(2);
            self.line_boundaries.push(ExactLineBoundary {
                row,
                line,
                edge: first,
                at_end: false,
            });
            self.line_boundaries.push(ExactLineBoundary {
                row,
                line,
                edge: last,
                at_end: true,
            });
        }
        work.charge_into_error(1)?;
        self.lines.push(ExactSourceLine {
            id: line,
            row,
            source_edges: edge_start..self.edges.len(),
        });
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn push_polygon(&mut self, polygon: &Polygon, row: SourceRowId) -> Result<()> {
        self.source_catalog.append_component(
            Component::Polygon(polygon),
            row.0 as usize,
            None,
            true,
        )?;
        let mut work = Unmetered;
        self.push_polygon_with_work(polygon, row, &mut work)
    }

    fn push_polygon_with_work(
        &mut self,
        polygon: &Polygon,
        row: SourceRowId,
        work: &mut impl Work,
    ) -> Result<()> {
        let polygon_id = SourcePolygonId(
            u32::try_from(self.polygons.len()).map_err(|_| ResourceError::SizeOverflow)?,
        );
        let ring_count = polygon.rings().len();
        work.charge_into_error(
            u64::try_from(ring_count).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let edge_count = polygon.rings().try_fold(0_usize, |count, ring| {
            count
                .checked_add(ring.coord_count().saturating_sub(1))
                .ok_or(ResourceError::SizeOverflow)
        })?;
        work.charge_into_error(
            u64::try_from(edge_count).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        self.reserve_source_edges(edge_count, work)?;
        work.charge_into_error(1)?;
        self.polygons.reserve(1);
        self.rings.reserve(ring_count);
        let first_ring = self.rings.len();
        self.polygons.push(ExactSourcePolygon {
            row,
            axes: polygon.axes(),
            rings: first_ring..first_ring,
        });
        for (ring_index, ring) in polygon.rings().enumerate() {
            work.charge_into_error(1)?;
            work.charge_into_error(
                u64::try_from(ring.coord_count()).map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            let ring_id = SourceRingId(
                u32::try_from(self.rings.len()).map_err(|_| ResourceError::SizeOverflow)?,
            );
            let stored_kind =
                crate::geometry::ring_kind_columns(ring.coords().xs(), ring.coords().ys());
            let summary = RingSummary::try_new(
                self.frame,
                &crate::geographic::GeographicRing::from_ring(ring),
            )
            .expect("the source ring was admitted in this frame");
            let kind = if summary.domain == RingDomain::SeamOnly {
                RingKind::Collapsed
            } else {
                stored_kind
            };
            let first_edge = self.edges.len();
            let mut lift = 0_i64;
            let vertices = ring.coord_count().saturating_sub(1);
            let layout = OriginalSourcePathKind::Ring {
                first_source: first_edge,
                vertices,
            };
            let first = ring.coords().point_at(0);
            for (offset, [start, end]) in ring.segment_pairs().enumerate() {
                work.charge_into_error(1)?;
                let [start, end] = layout.edge_points(
                    first_edge.wrapping_add(offset),
                    [start, end],
                    (offset.wrapping_add(1) == vertices).then_some(first),
                );
                let (_, transit) = self.append_source_edge_with_work(
                    start,
                    end,
                    row,
                    SourceEdgeKind::Ring {
                        polygon: polygon_id,
                        ring: ring_id,
                        hole: ring_index != 0,
                        kind,
                    },
                    lift,
                    work,
                )?;
                lift = lift
                    .checked_add(i64::from(transit))
                    .ok_or(ResourceError::SizeOverflow)?;
            }
            debug_assert_eq!(lift, summary.chart_turn);
            self.rings.push(ExactSourceRing {
                id: ring_id,
                polygon: polygon_id,
                hole: ring_index != 0,
                interior: polygon.ring_interior(ring_index),
                kind,
                summary,
                source_edges: first_edge..self.edges.len(),
            });
        }
        let target = self
            .polygons
            .get_mut(polygon_id.0 as usize)
            .expect("the polygon record was reserved and appended");
        target.rings = first_ring..self.rings.len();
        Ok(())
    }

    fn reserve_source_edges(&mut self, count: usize, work: &mut impl Work) -> Result<()> {
        let edge_total = self
            .edges
            .len()
            .checked_add(count)
            .ok_or(ResourceError::SizeOverflow)?;
        u32::try_from(edge_total).map_err(|_| ResourceError::SizeOverflow)?;
        let piece_capacity = count
            .checked_mul(2)
            .and_then(|additional| self.pieces.len().checked_add(additional))
            .ok_or(ResourceError::SizeOverflow)?;
        let additional_pieces = piece_capacity
            .checked_sub(self.pieces.len())
            .expect("piece capacity includes the existing chart pieces");
        let reservation_work = count
            .checked_add(additional_pieces)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_into_error(
            u64::try_from(reservation_work).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        self.edges.reserve(count);
        self.pieces.reserve(additional_pieces);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn append_source_edge(
        &mut self,
        start: Point,
        end: Point,
        row: SourceRowId,
        kind: SourceEdgeKind,
        ring_lift: i64,
    ) -> Result<(SourceEdgeId, i8)> {
        use crate::geometry::sources::SourcePathKind;

        let coordinates = crate::geometry::CoordSeq::try_from_points(&[start, end])?;
        self.source_catalog.append_path(
            &coordinates,
            SourcePathKind::Line {
                row: row.0 as usize,
                endpoint_odd: true,
            },
            None,
        )?;
        let mut work = Unmetered;
        self.append_source_edge_with_work(start, end, row, kind, ring_lift, &mut work)
    }

    fn append_source_edge_with_work(
        &mut self,
        start: Point,
        end: Point,
        row: SourceRowId,
        kind: SourceEdgeKind,
        ring_lift: i64,
        work: &mut impl Work,
    ) -> Result<(SourceEdgeId, i8)> {
        work.charge_into_error(1)?;
        let id =
            SourceEdgeId(u32::try_from(self.edges.len()).map_err(|_| ResourceError::SizeOverflow)?);
        let connection = self
            .frame
            .longitude()
            .chart_connection(start.x, end.x)
            .expect("source longitude was admitted");
        let (path, _) = self
            .source_catalog
            .original_edge_path(id.0 as usize)
            .expect("source edge was appended to its catalog path");
        self.edges.push(ExactSourceEdge {
            id,
            path,
            longitude: connection.retained(),
            row,
            kind,
        });
        self.push_chart_pieces_with_work(id, [start, end], ring_lift, work)?;
        Ok((id, connection.seam_transit()))
    }

    fn push_chart_pieces_with_work(
        &mut self,
        source: SourceEdgeId,
        [start, end]: [Point; 2],
        ring_lift: i64,
        work: &mut impl Work,
    ) -> Result<()> {
        work.charge_into_error(1)?;
        let edge = self.active_edge(source);
        let local_edge = local_longitude_edge(self.frame, start.x, edge.retained_longitude());
        let start_x = local_edge.start_x;
        let delta_x = local_edge.delta_x(self.frame.longitude().period())?;
        let start_alias = local_edge.start_turn_adjust;
        let piece_lift = ring_lift
            .checked_sub(start_alias)
            .ok_or(ResourceError::SizeOverflow)?;
        let start_y = ExactDyadic::from_f64(Latitude::from_admitted(self.frame, start.y).get());
        let end_y = ExactDyadic::from_f64(Latitude::from_admitted(self.frame, end.y).get());
        let start_y_rational = ExactRational::from_dyadic(start_y.clone());
        let delta_y = ExactRational::from_dyadic(end_y.clone()).try_subtract(&start_y_rational)?;
        let start_x = ExactDyadic::from_f64(start_x);
        let end_x = start_x.clone().try_add(delta_x.clone())?;
        let half = ExactDyadic::from_f64(self.frame.longitude().half_period());
        let negative_half = half.clone().neg();
        let zero = ExactRational::zero();
        let one = ExactRational::one();

        if end_x.cmp(&half).is_gt() {
            let parameter =
                ExactRational::new(ExactDyadic::try_subtract_refs(&half, &start_x)?, delta_x)?;
            let seam_y = interpolate_rational(&start_y_rational, &delta_y, &parameter)?;
            let seam =
                ExactChartPoint::from_rationals(ExactRational::from_dyadic(half), seam_y.clone());
            self.push_chart_piece_with_work(
                source,
                ExactChartPoint::from_dyadics(start_x, start_y),
                seam,
                zero,
                parameter.clone(),
                piece_lift,
                work,
            )?;
            let end_x =
                end_x.try_subtract(ExactDyadic::from_f64(self.frame.longitude().period()))?;
            self.push_chart_piece_with_work(
                source,
                ExactChartPoint::from_rationals(ExactRational::from_dyadic(negative_half), seam_y),
                ExactChartPoint::from_dyadics(end_x, end_y),
                parameter,
                one,
                piece_lift
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?,
                work,
            )?;
        } else if end_x.cmp(&negative_half).is_lt() {
            let parameter = ExactRational::new(
                ExactDyadic::try_subtract_refs(&negative_half, &start_x)?,
                delta_x,
            )?;
            let seam_y = interpolate_rational(&start_y_rational, &delta_y, &parameter)?;
            let seam = ExactChartPoint::from_rationals(
                ExactRational::from_dyadic(negative_half),
                seam_y.clone(),
            );
            self.push_chart_piece_with_work(
                source,
                ExactChartPoint::from_dyadics(start_x, start_y),
                seam,
                zero,
                parameter.clone(),
                piece_lift,
                work,
            )?;
            let end_x = end_x.try_add(ExactDyadic::from_f64(self.frame.longitude().period()))?;
            self.push_chart_piece_with_work(
                source,
                ExactChartPoint::from_rationals(ExactRational::from_dyadic(half), seam_y),
                ExactChartPoint::from_dyadics(end_x, end_y),
                parameter,
                one,
                piece_lift
                    .checked_sub(1)
                    .ok_or(ResourceError::SizeOverflow)?,
                work,
            )?;
        } else {
            self.push_chart_piece_with_work(
                source,
                ExactChartPoint::from_dyadics(start_x, start_y),
                ExactChartPoint::from_dyadics(end_x, end_y),
                zero,
                one,
                piece_lift,
                work,
            )?;
        }
        Ok(())
    }

    fn push_chart_piece_with_work(
        &mut self,
        source_edge: SourceEdgeId,
        start: ExactChartPoint,
        end: ExactChartPoint,
        source_start: ExactRational,
        source_end: ExactRational,
        lift: i64,
        work: &mut impl Work,
    ) -> Result<()> {
        work.charge_into_error(1)?;
        if start.same_position(&end)? {
            return Ok(());
        }
        let id = ChartPieceId(
            u32::try_from(self.pieces.len()).map_err(|_| ResourceError::SizeOverflow)?,
        );
        self.pieces.push(ExactChartPiece {
            id,
            source_edge,
            start,
            end,
            source_range: ExactSourceRange {
                start: source_start,
                end: source_end,
            },
            lift,
        });
        Ok(())
    }
}

/// Source and literal must both be in the strict native strip, where
/// neither a signed seam alias nor a pole gauge can change the route.
fn strict_grid_site(
    frame: GeographicFrame,
    grid: PlanarGrid,
    point: Point,
    work: &mut impl Work,
) -> Result<Option<Point>> {
    work.charge_into_error(1)?;
    let half = frame.longitude().half_period();
    let pole = frame.pole();
    let inside = |p: Point| p.x.abs() < half && p.y.abs() < pole;
    if !inside(point) {
        return Ok(None);
    }
    let site = grid.stored_site_with_work(point.into(), work)?.point();
    Ok(inside(site).then_some(site))
}

/// Every original edge stays in the signed lift, with both endpoints
/// quantizing to one site. Monotone axis quantization confines the entire
/// affine span to that site, not just the mandatory endpoint visits.
fn forced_closed_grid_line_collapse(
    frame: GeographicFrame,
    line: &crate::geometry::LineSeq,
    grid: PlanarGrid,
    work: &mut impl Work,
) -> Result<bool> {
    let first = line.first().expect("nonempty original line");
    let last = line.last().expect("nonempty original line");
    let (Some(site), Some(end)) = (
        strict_grid_site(frame, grid, first, work)?,
        strict_grid_site(frame, grid, last, work)?,
    ) else {
        return Ok(false);
    };
    if !crate::geometry::same_point(site, end) {
        return Ok(false);
    }
    let ordinary = |a: Point, b: Point| frame.longitude().ordinary_chart_edge(a.x, b.x);
    let mut previous = first;
    for point in line.points().skip(1).take(line.len().wrapping_sub(2)) {
        if !ordinary(previous, point)
            || !strict_grid_site(frame, grid, point, work)?
                .is_some_and(|next| crate::geometry::same_point(site, next))
        {
            return Ok(false);
        }
        previous = point;
    }
    Ok(ordinary(previous, last))
}

/// Certify withdrawal of an implicit bounded polygon member as a unit.
/// All original boundaries and their literals stay within one ordinary
/// longitude lift. Each source span is affine there; monotone latitude
/// quantization confines every admissible visit and hence every routed
/// segment to the common literal parallel. The bounded shell cannot
/// enclose an open cell, and its holes cannot add one or donate marks.
fn forced_closed_grid_polygon_collapse(
    frame: GeographicFrame,
    polygon: &Polygon,
    grid: PlanarGrid,
    work: &mut impl Work,
) -> Result<bool> {
    work.charge_into_error(1)?;
    let Some(shell) = polygon.shell() else {
        return Ok(false);
    };
    if polygon.ring_interior(0).is_some() {
        return Ok(false);
    }
    let first = shell.coords().point_at(0);
    let Some(site) = strict_grid_site(frame, grid, first, work)? else {
        return Ok(false);
    };
    let mut west = first.x.min(site.x);
    let mut east = first.x.max(site.x);
    for ring in polygon.rings() {
        for point in ring.iter_coords() {
            let Some(next) = strict_grid_site(frame, grid, point, work)? else {
                return Ok(false);
            };
            if !same_topological_coordinate(next.y, site.y) {
                return Ok(false);
            }
            west = west.min(point.x).min(next.x);
            east = east.max(point.x).max(next.x);
            if !frame.longitude().ordinary_chart_edge(west, east) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

impl ExactGeographicChartInventory {
    fn original_grid_root(&self, root: RootId) -> RootId {
        self.original_root_if_representable(root)
            .expect("active root has an admitted original ordinal")
    }

    fn original_root_if_representable(&self, root: RootId) -> Option<RootId> {
        RootId::try_from(self.original_grid_root_index(root.index())?).ok()
    }
}

impl RootCatalog for ExactGeographicChartInventory {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        let original = self.original_root_if_representable(root)?;
        RootCatalog::source_root(&self.source_catalog, original)
    }

    fn source_record(&self, root: RootId) -> usize {
        let original = self.original_grid_root(root);
        RootCatalog::source_record(&self.source_catalog, original)
    }

    fn source_edge(&self, root: RootId) -> usize {
        let original = self.original_grid_root(root);
        RootCatalog::source_edge(&self.source_catalog, original)
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        let original = self.original_grid_root(root);
        RootCatalog::source_vertex(&self.source_catalog, original, end)
    }

    fn source_weight(&self, record: usize) -> Option<&crate::geometry::ExactDyadic> {
        RootCatalog::source_weight(&self.source_catalog, record)
    }
}

fn interpolate_rational(
    start: &ExactRational,
    delta: &ExactRational,
    parameter: &ExactRational,
) -> Result<ExactRational> {
    start.try_add(&delta.try_product(parameter)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::CoordinateAxes;
    use crate::geometry::ordinates::{SourceValue, resolve_original_values};

    #[test]
    fn set_capture_preserves_shared_owner_attribute_multiplicity() {
        let repeated =
            Shape::geometry_collection(vec![crate::io::parse_wkt("POINT Z (0 0 0)").unwrap()])
                .unwrap();
        let input = Shape::geometry_collection(vec![
            repeated.clone(),
            repeated.clone(),
            repeated,
            crate::io::parse_wkt("POINT Z (0 0 16)").unwrap(),
        ])
        .unwrap();
        let mut inventory = ExactGeographicChartInventory::new(GeographicFrame::crs84(), 1);
        inventory
            .append_shape_as_set(&input, SourceRowId(0), None, &mut Unmetered)
            .unwrap();
        let mut values = inventory
            .source_catalog
            .points
            .iter()
            .map(|point| SourceValue::vertex(point.record, point.vertex, point.point))
            .collect();
        let (z, _) = resolve_original_values(&mut values, CoordinateAxes::XYZ, |record| {
            inventory.source_catalog.original_record_weight(record)
        })
        .unwrap();
        assert_eq!(z.0, Some(4.0));
    }
}
