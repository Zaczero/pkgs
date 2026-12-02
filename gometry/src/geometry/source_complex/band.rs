//! Source-coordinate projections of selected support restricted to a Y band.
//!
//! Span clips and one selected-face cross-section supply the complete X
//! projection. Cartesian queries borrow original cells; Chart queries use their
//! prescribed source opening. Intersections stay rational without constructing a
//! window drawing, resolving fields, or executing a coordinate map.

use std::sync::Arc;

use super::OriginalSource;
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::graph::{CellSelection, CellTopology};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::{ExactChartPoint, SelectedChartCut};

impl OriginalSource {
    /// Closed coordinate intervals occupied somewhere in the supplied closed Y band.
    ///
    /// Coordinates use the original Cartesian sheet or the declared frame's
    /// opened Chart. Spherical arcs and occupied planar infinity return `None`.
    /// Unknown support is never an empty answer or a domain error.
    /// Interval endpoints remain rational so periodic preflight can translate them
    /// before narrowing, including constructed contacts below an absolute XY ULP.
    /// Planar sites use retained original geometric events; Chart sites belong to
    /// the prescribed opened drawing.
    /// The caller supplies finite, ordered band endpoints.
    pub(in crate::geometry) fn candidate_band_intervals(
        &self,
        band: [f64; 2],
    ) -> Result<Option<Vec<[ExactRational; 2]>>> {
        debug_assert!(band.into_iter().all(f64::is_finite) && band[0] <= band[1]);
        match self {
            Self::Planar(source) => {
                let selection = source.conversion_selection();
                if selection.face_selected(0) {
                    return Ok(None);
                }
                let points = (0..source.node_count())
                    .map(|node| {
                        let [x, y] = source.exact_node(node as u32)?;
                        Ok(ExactChartPoint { x, y })
                    })
                    .collect::<Result<Vec<_>>>()?;
                selected_intervals(source.as_ref(), &points, &selection, band).map(Some)
            },
            Self::Chart(source) => {
                let source = match SelectedChartCut::open_complete_chart(Arc::clone(source)) {
                    Ok(source) => source,
                    Err(error)
                        if matches!(
                            error.kind(),
                            crate::error::ErrorKind::Geometry(
                                crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                            )
                        ) =>
                    {
                        return Ok(None);
                    },
                    Err(error) => return Err(error),
                };
                let selection = source.conversion_selection()?;
                let selection = CellSelection {
                    faces: selection
                        .faces
                        .into_iter()
                        .map(|face| face.is_some())
                        .collect(),
                    spans: selection.spans,
                    nodes: selection.nodes,
                };
                let points = (0..source.node_count())
                    .map(|node| {
                        let point = source.node(node as u32);
                        ExactChartPoint {
                            x: ExactRational::from_f64(point.x),
                            y: ExactRational::from_f64(point.y),
                        }
                    })
                    .collect::<Vec<_>>();
                selected_intervals(&source, &points, &selection, band).map(Some)
            },
            Self::Spherical(_) => Ok(None),
        }
    }
}

/// Crossing order at Y plus a positive infinitesimal.
struct Crossing {
    x: ExactRational,
    slope: ExactRational,
    east_selected: bool,
}

fn selected_intervals(
    cells: &impl CellTopology,
    points: &[ExactChartPoint],
    selection: &CellSelection,
    band: [f64; 2],
) -> Result<Vec<[ExactRational; 2]>> {
    let band = band.map(ExactRational::from_f64);
    let mut intervals = Vec::new();
    let mut crossings = Vec::new();
    for span in 0..cells.span_count() {
        #[expect(
            clippy::indexing_slicing,
            reason = "both source adapters materialize one chart point per cell node in node order"
        )]
        let [a, b] = cells.span_nodes(span).map(|node| &points[node as usize]);
        let dart = (span as u32).wrapping_mul(2);
        if !selection.covers_span(cells, span)
            || a.y.try_cmp(&band[0])?.is_lt() && b.y.try_cmp(&band[0])?.is_lt()
            || a.y.try_cmp(&band[1])?.is_gt() && b.y.try_cmp(&band[1])?.is_gt()
        {
            continue;
        }
        let dy = b.y.try_subtract(&a.y)?;
        if dy.is_zero() {
            intervals.push(ordered(a.x.clone(), b.x.clone())?);
            continue;
        }
        let dx = b.x.try_subtract(&a.x)?;
        let interpolate_x = |parameter: &ExactRational| a.x.try_add(&dx.try_product(parameter)?);
        let parameters = [
            band[0].try_subtract(&a.y)?.try_quotient(&dy)?,
            band[1].try_subtract(&a.y)?.try_quotient(&dy)?,
        ];
        let [mut low, mut high] = ordered(parameters[0].clone(), parameters[1].clone())?;
        if low.try_cmp(&ExactRational::zero())?.is_lt() {
            low = ExactRational::zero();
        }
        if high.try_cmp(&ExactRational::one())?.is_gt() {
            high = ExactRational::one();
        }
        intervals.push(ordered(interpolate_x(&low)?, interpolate_x(&high)?)?);
        let upward = a.y.try_cmp(&b.y)?.is_lt();
        let (bottom, top) = if upward { (&a.y, &b.y) } else { (&b.y, &a.y) };
        // Half-open vertical coverage and slope ordering implement the same
        // infinitesimal side at vertices. Horizontal boundaries are already
        // present in the closed span projections above.
        if !band[0].try_cmp(bottom)?.is_lt() && band[0].try_cmp(top)?.is_lt() {
            let east = cells.left_face(dart ^ u32::from(upward));
            crossings.push(Crossing {
                x: interpolate_x(&parameters[0])?,
                slope: dx.try_quotient(&dy)?,
                east_selected: selection.face_selected(east as usize),
            });
        }
    }
    for (&selected, point) in selection.nodes.iter().zip(points) {
        if selected && !point.y.try_cmp(&band[0])?.is_lt() && !point.y.try_cmp(&band[1])?.is_gt() {
            intervals.push([point.x.clone(), point.x.clone()]);
        }
    }
    try_sort_by(&mut crossings, |a, b| {
        let order = a.x.try_cmp(&b.x)?;
        if order.is_eq() {
            a.slope.try_cmp(&b.slope)
        } else {
            Ok(order)
        }
    })?;
    let mut previous = None;
    let mut selected = false;
    for crossing in crossings {
        if selected {
            intervals.push([
                previous.expect("a selected bounded interval has a west crossing"),
                crossing.x.clone(),
            ]);
        }
        previous = Some(crossing.x);
        selected = crossing.east_selected;
    }
    debug_assert!(!selected, "the source planar exterior is unselected");
    // For each X, a selected vertical slice either meets a selected boundary
    // inside the band or crosses its entire height and meets this cross-section.
    // Thus the union preserves gaps without constructing connected clip faces.
    try_sort_by(&mut intervals, |a, b| a[0].try_cmp(&b[0]))?;
    let mut merged: Vec<[ExactRational; 2]> = Vec::new();
    for [low, high] in intervals {
        if let Some(previous) = merged.last_mut()
            && !low.try_cmp(&previous[1])?.is_gt()
        {
            if high.try_cmp(&previous[1])?.is_gt() {
                previous[1] = high;
            }
        } else {
            merged.push([low, high]);
        }
    }
    Ok(merged)
}

fn ordered(a: ExactRational, b: ExactRational) -> Result<[ExactRational; 2]> {
    Ok(if a.try_cmp(&b)?.is_gt() {
        [b, a]
    } else {
        [a, b]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{ExpansionBudget, TopologyDomain};

    fn intervals(text: &str, band: [f64; 2]) -> Vec<[f64; 2]> {
        let shape = crate::io::parse_wkt(text).unwrap();
        let source = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "band query control"),
        )
        .unwrap();
        source
            .candidate_band_intervals(band)
            .unwrap()
            .unwrap()
            .into_iter()
            .map(|interval| interval.map(|value| value.round().unwrap()))
            .collect()
    }

    #[test]
    fn source_band_keeps_separated_legs_without_padding_constant_x() {
        assert_eq!(
            intervals(
                "LINESTRING(0 0,0 10,100000000000000000000 10,\
                  100000000000000000000 0)",
                [0.0, 1.0],
            ),
            [[0.0, 0.0], [1e20, 1e20]],
        );
        assert_eq!(
            intervals(
                "POLYGON((0 0,1 0,1 10,99 10,99 0,100 0,100 11,0 11,0 0))",
                [0.0, 1.0],
            ),
            [[0.0, 1.0], [99.0, 100.0]],
        );
    }

    #[test]
    fn source_band_fills_selected_faces_and_respects_holes() {
        let text = "POLYGON((0 0,10 0,10 10,0 10,0 0),\
                    (3 3,7 3,7 7,3 7,3 3))";
        assert_eq!(intervals(text, [4.0, 6.0]), [[0.0, 3.0], [7.0, 10.0]]);
        assert_eq!(intervals(text, [2.0, 8.0]), [[0.0, 10.0]]);
        assert_eq!(intervals(text, [10.0, 10.0]), [[0.0, 10.0]]);
        assert!(intervals(text, [11.0, 12.0]).is_empty());
    }

    #[test]
    fn source_band_orders_vertex_crossings_and_keeps_closed_tangencies() {
        let diamond = "POLYGON((0 2,2 0,4 2,2 4,0 2))";
        assert_eq!(intervals(diamond, [2.0, 2.0]), [[0.0, 4.0]]);
        assert_eq!(intervals(diamond, [4.0, 4.0]), [[2.0, 2.0]]);
        assert_eq!(
            intervals(
                "GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),\
                  LINESTRING(6 -1,6 5),POINT(8 2),POINT(9 5))",
                [1.0, 3.0],
            ),
            [[0.0, 4.0], [6.0, 6.0], [8.0, 8.0]],
        );
    }

    #[test]
    fn source_band_keeps_rational_intersections_before_periodic_translation() {
        let shape = crate::io::parse_wkt(
            "LINESTRING(1000000000000000 -2000000000000000,\
              1000000000000001 1000000000000000)",
        )
        .unwrap();
        let source = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "rational band control"),
        )
        .unwrap();
        let intervals = source
            .candidate_band_intervals([0.0, 0.0])
            .unwrap()
            .unwrap();
        assert_eq!(intervals.len(), 1);
        let expected = ExactRational::from_f64(2.0)
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        for value in &intervals[0] {
            let relative = value.try_subtract(&ExactRational::from_f64(1e15)).unwrap();
            assert!(relative.try_cmp(&expected).unwrap().is_eq());
        }
    }
}
