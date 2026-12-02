//! Prepared native predicates over the existing selected spherical complex.
//!
//! Rust owns closed support and dimensional absorption. Native preparation
//! retains directed endpoint identities and borrows this construction's rays;
//! it neither builds another source graph nor republishes coordinates.

#[cfg(test)]
use gometry_spherical_sys::Ray;
use gometry_spherical_sys::{Edge, SelectedQuery};

use super::cells::SphericalCells;
use crate::error::Result;
#[cfg(test)]
use crate::geographic::GeographicFrame;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, SelectedLayout, selected_layout,
};
use crate::geometry::{GeometryErrorKind, OverlayOp};
#[cfg(test)]
use crate::geometry::{Point, same_topological_coordinate};

/// Prescribed-cut queries on all original spans, with no occupancy capability.
///
/// Unselected semantic spans participate, but transparent computational walls
/// and ports do not. Returning the generic selected-support query would wrongly
/// permit using this index as membership authority; occupancy remains with the
/// original selected complex.
#[cfg(test)]
pub(in crate::geometry) struct SphericalWindowQuery<'source> {
    query: SelectedQuery<'source>,
}

/// Coordinate and side nominations of an encoded atlas contact.
///
/// Implementations retain their own identity/location payload; frame conversion
/// changes only these nominations and cannot grant endpoint identity.
#[cfg(test)]
pub(super) trait WindowContactFrame {
    fn frame_values(&mut self) -> (&mut [f64; 2], &mut u8, &mut u8, &mut bool);
}

#[cfg(test)]
impl SphericalWindowQuery<'_> {
    /// Conservative semantic carrier nominations for exact computational refinement.
    ///
    /// Returned endpoint pairs belong to this query's unchanged native source
    /// drawing. The native cell cover does not classify their actual contacts.
    pub(super) fn candidate_edges(
        &mut self,
        bounds: [f64; 4],
        directions: &[Ray; 4],
    ) -> Result<Vec<[u32; 2]>> {
        self.query
            .window_candidate_edges(bounds, directions)
            .map(|edges| edges.into_iter().map(|edge| edge.endpoints).collect())
            .map_err(GeometryErrorKind::native_message)
    }

    /// Complete normal-sphere bounds of the indexed native spans, without fill.
    #[cfg(test)]
    pub(in crate::geometry) fn bounds_radians(&self) -> Option<[f64; 4]> {
        self.query.bounds_radians()
    }

    /// Own contacts with a finite closed rectangle in Greenwich degrees.
    ///
    /// This boundary admits the units and ordering required by the native
    /// parallel/meridian contact owner. It does not admit a coordinate map.
    #[cfg(test)]
    pub(in crate::geometry) fn contacts(
        &mut self,
        bounds: [f64; 4],
    ) -> Result<Vec<gometry_spherical_sys::WindowContact>> {
        let [west, south, east, north] = bounds;
        if !bounds.into_iter().all(f64::is_finite)
            || west < -180.0
            || east > 180.0
            || west >= east
            || south < -90.0
            || north > 90.0
            || south >= north
        {
            return Err(GeometryErrorKind::InvalidRectangle.into());
        }
        // SAFETY: the checks establish the native finite positive-area degree
        // window, including closed polar bounds. The native owner skips
        // degenerate polar latitude roots and retains native endpoint/meridian
        // incidence. This exclusive owner retains its original ray borrow,
        // and native scratch is copied before another mutable call.
        unsafe { self.query.window_contacts(bounds) }.map_err(GeometryErrorKind::native_message)
    }
}

/// Express encoded atlas contacts in the requesting angular frame and bank.
#[cfg(test)]
pub(super) fn contacts_in_frame<C: WindowContactFrame>(
    frame: GeographicFrame,
    bounds: [f64; 4],
    mut contacts: impl FnMut([f64; 4]) -> Result<Vec<C>>,
) -> Result<Vec<C>> {
    let [west, _, east, _] = bounds;
    let mut output = Vec::new();
    visit_window_bands(frame, bounds, |band| {
        let contacts = contacts(band.bounds)?;
        let normal_seam = band.normal_seam_sides();
        output.reserve(contacts.len());
        for mut contact in contacts {
            let (coordinates, contact_sides, coincident_sides, native_seam) =
                contact.frame_values();
            let [longitude, latitude] = *coordinates;
            let sides = band.source_sides(*contact_sides);
            *native_seam = *contact_sides & normal_seam != 0;
            let mut point = frame
                .point_from_geodesic_in_lifted_chart(
                    Point::new_raw_xy(longitude + band.offset, latitude),
                    west.midpoint(east),
                )
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
            // Keep the issuing rectangle's literal side spelling.
            for (side, value) in bounds.into_iter().enumerate() {
                if sides & (1 << side) != 0 {
                    if side & 1 == 0 {
                        point.x = value;
                    } else {
                        point.y = value;
                    }
                }
            }
            *coordinates = [point.x, point.y];
            *contact_sides = sides;
            *coincident_sides = band.source_sides(*coincident_sides);
            output.push(contact);
        }
        Ok(())
    })?;
    Ok(output)
}

/// A normal-frame window paired with the original side represented by each
/// face. A synthetic split face has no original side (zero bit mask).
#[cfg(test)]
struct NormalWindowBand {
    bounds: [f64; 4],
    offset: f64,
    source_bits: [u8; 4],
}

#[cfg(test)]
impl NormalWindowBand {
    fn source_sides(&self, normal_sides: u8) -> u8 {
        let mut result = 0;
        for (normal, source) in self.source_bits.into_iter().enumerate() {
            if normal_sides & (1 << normal) != 0 {
                result |= source;
            }
        }
        result
    }

    /// The two normal longitude walls have separate signed seam roles.
    fn normal_seam_sides(&self) -> u8 {
        let [west, _, east, _] = self.bounds;
        u8::from(same_topological_coordinate(west, -180.0))
            | (u8::from(same_topological_coordinate(east, 180.0)) << 2)
    }
}

/// Visit the normal-frame bands of a short source window with their side roles.
#[cfg(test)]
fn visit_window_bands(
    frame: GeographicFrame,
    bounds: [f64; 4],
    mut visit: impl FnMut(NormalWindowBand) -> Result<()>,
) -> Result<()> {
    let [west, south, east, north] = bounds;
    debug_assert!(west <= east && east - west < frame.longitude().half_period());
    let convert = |x, y| {
        frame
            .to_geodesic_point(Point::new_raw_xy(x, y))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    };
    let center = convert(west.midpoint(east), south.midpoint(north))?;
    let low = convert(west, south)?;
    let high = convert(east, north)?;
    let longitude = GeographicFrame::crs84().longitude();
    let low_x = longitude
        .nearest_longitude_alias(center.x, low.x)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let high_x = longitude
        .nearest_longitude_alias(center.x, high.x)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    let [normal_west, normal_south, normal_east, normal_north] = [
        low_x.min(high_x),
        low.y.min(high.y),
        low_x.max(high_x),
        low.y.max(high.y),
    ];
    let orientation = frame.orientation();
    let [source_west, source_south, source_east, source_north] = [
        if orientation.longitude_east() { 0 } else { 2 },
        if orientation.latitude_north() { 1 } else { 3 },
        if orientation.longitude_east() { 2 } else { 0 },
        if orientation.latitude_north() { 3 } else { 1 },
    ]
    .map(|side| 1_u8 << side);
    // The center is canonical and this is a short conditioning band. These
    // two shifts cover a possible single normal-seam crossing without an
    // enumeration proportional to the source's original longitude spelling.
    let turns = if normal_west < -180.0 {
        [-1, 0]
    } else if normal_east > 180.0 {
        [0, 1]
    } else {
        [0, 0]
    };
    let [first_turn, _] = turns;
    for (index, turn) in turns.into_iter().enumerate() {
        if index == 1 && first_turn == turn {
            continue;
        }
        let offset = f64::from(turn) * 360.0;
        let left = normal_west.max(offset - 180.0);
        let right = normal_east.min(offset + 180.0);
        // Preserve an actual meridian/singleton restriction. A zero-width
        // remnant of splitting a positive-width window at the normal seam is
        // already represented by the neighbouring closed band.
        if left > right
            || (same_topological_coordinate(left, right)
                && !same_topological_coordinate(west, east))
        {
            continue;
        }
        visit(NormalWindowBand {
            bounds: [left - offset, normal_south, right - offset, normal_north],
            offset,
            source_bits: [
                if same_topological_coordinate(left, normal_west) {
                    source_west
                } else {
                    0
                },
                source_south,
                if same_topological_coordinate(right, normal_east) {
                    source_east
                } else {
                    0
                },
                source_north,
            ],
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{GeographicFrame, visit_window_bands};

    #[test]
    fn split_window_does_not_turn_native_seams_into_source_boundaries() {
        let mut bands = Vec::new();
        visit_window_bands(
            GeographicFrame::crs84(),
            [179.0, -10.0, 181.0, 10.0],
            |band| {
                bands.push(band);
                Ok(())
            },
        )
        .unwrap();
        let [first, second] = bands.as_slice() else {
            panic!("the normal seam splits this short source window into two bands");
        };
        assert_eq!(first.normal_seam_sides(), 0b0100);
        assert_eq!(second.normal_seam_sides(), 0b0001);
        assert_eq!(first.source_sides(0b1111), 0b1011);
        assert_eq!(second.source_sides(0b1111), 0b1110);
    }
}

impl SphericalCells {
    /// Index every existing native span for prescribed source-window contacts.
    ///
    /// This is a query over the original construction, not another construction
    /// or a replacement selected-support owner. Native edge identities are copied;
    /// the returned index borrows these same canonical rays throughout its use.
    #[cfg(test)]
    pub(super) fn all_span_query(&self) -> Result<SphericalWindowQuery<'_>> {
        self.span_query(0..self.span_count())
    }

    #[cfg(test)]
    pub(super) fn span_query(
        &self,
        spans: impl ExactSizeIterator<Item = usize>,
    ) -> Result<SphericalWindowQuery<'_>> {
        let edges = spans
            .map(|span| Edge {
                endpoints: self.span_nodes(span),
            })
            .collect::<Vec<_>>();
        // SAFETY: every supplied pair is an existing non-antipodal native span,
        // in the canonical int32-width namespace. There are no area chains or
        // selected point buffers. Native preparation copies the edge identities
        // and this self borrow keeps the original rays alive for the query.
        let query = unsafe {
            SelectedQuery::build(self.graph.native.rays(), &[], &[0], false, &edges, &[])
        }
        .map_err(GeometryErrorKind::native_message)?;
        Ok(SphericalWindowQuery { query })
    }

    /// Prepare selected union support before any attribute evaluation.
    ///
    /// `rows` belongs to these same cells. Full, absorbed curves and isolated
    /// points use the common selection policy. Recipient rows in a shared
    /// source construction compose here without merging their original records.
    /// Query points and cells must use the same normal frame. The returned
    /// query borrows canonical rays and retains only an operation-local index.
    pub(super) fn selected_query(&self, rows: &RowSupport) -> Result<SelectedQuery<'_>> {
        self.query_rows(rows, false)
    }

    /// Index occupied area alone, excluding unrelated residual curves or points.
    #[cfg(test)]
    pub(super) fn selected_area_query(&self, rows: &RowSupport) -> Result<SelectedQuery<'_>> {
        self.query_rows(rows, true)
    }

    fn query_rows(&self, rows: &RowSupport, area_only: bool) -> Result<SelectedQuery<'_>> {
        let mut selection = CellSelection::overlay(rows, OverlayOp::Union);
        if area_only {
            selection.spans.fill(false);
            selection.nodes.fill(false);
        }
        let layout = selected_layout(self, &selection);
        // SAFETY: selection produced this layout from this receiver's graph;
        // its closed walks and every node/dart ID belong to these cells.
        unsafe { self.query_layout(&layout, area_only) }
    }

    /// Index a same-owner layout. Native preparation copies selected identities;
    /// only this receiver's external canonical rays remain borrowed afterward.
    ///
    /// # Safety
    /// `layout` must be a closed, dimensionally absorbed selection of these
    /// cells, produced by their selection owner. Foreign or fabricated layouts
    /// do not establish native index, minor-side or boundary-orientation validity.
    pub(super) unsafe fn query_layout(
        &self,
        layout: &SelectedLayout,
        area_only: bool,
    ) -> Result<SelectedQuery<'_>> {
        let (full, walks) = match &layout.areal {
            ArealLayout::Full => (true, &[][..]),
            ArealLayout::Empty => (false, &[][..]),
            ArealLayout::Boundaries(walks) => (false, walks.as_slice()),
        };
        let directed = |dart: u32| {
            let mut endpoints = self.span_nodes((dart / 2) as usize);
            if dart & 1 != 0 {
                endpoints.reverse();
            }
            Edge { endpoints }
        };
        let area_count = walks.iter().map(|(_, walk)| walk.darts().len()).sum();
        let mut area = Vec::with_capacity(area_count);
        let mut starts = Vec::with_capacity(walks.len().wrapping_add(1));
        starts.push(0);
        for (_, walk) in walks {
            area.extend(walk.darts().iter().copied().map(directed));
            starts.push(area.len());
        }
        let line_count = if area_only {
            0
        } else {
            layout.lines.iter().map(|walk| walk.darts().len()).sum()
        };
        let mut lines = Vec::with_capacity(line_count);
        for walk in layout.lines.iter().filter(|_| !area_only) {
            lines.extend(walk.darts().iter().copied().map(directed));
        }
        // SAFETY: native construction admits canonical finite unit rays and
        // signed-width indices. Shared selection emits each boundary with its
        // occupied side on the left, splits pinches, and absorbs lower
        // dimensions. Every edge is an existing non-antipodal native atom.
        // CSR offsets delimit those exact closed walks. This self borrow keeps
        // canonical ray storage live for the returned native query.
        unsafe {
            SelectedQuery::build(
                self.graph.native.rays(),
                &area,
                &starts,
                full,
                &lines,
                if area_only { &[] } else { &layout.points },
            )
        }
        .map_err(GeometryErrorKind::native_message)
    }
}

#[cfg(test)]
mod rectangle_tests;
