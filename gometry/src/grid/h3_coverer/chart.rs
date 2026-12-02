//! H3 membership against one borrowed encoded Chart source.
//!
//! H3 admission supplies CRS84 source coordinates. Descendant windows only
//! nominate candidates; native row labels and selected boundary curves answer
//! center and closed-cell probes.
//! The canonical source outlives the operation-local query and its indexes.

use h3o::LatLng;

use super::{
    GridDegreePoint, H3CoverError, H3CoverPlan, H3CoveredCell, H3LeafClass, H3TraversalRule,
    RectClass, emit_leaf, native_chart_curve_arc, traverse_classified,
};
use crate::geographic::GeographicFrame;
use crate::geometry::{
    Bounds, GeometryErrorKind, Loc, NativeChartQuery, NativeChartSource, Point, Shape,
};
use crate::grid::spherical_arc::contact::classify_h3_arc_contact;
use crate::grid::spherical_arc::h3_fan::h3_cell_plan;
use crate::grid::spherical_arc::{
    AffineSourceArc, ArcContact, Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees,
    DegreeWindowResult, H3FanPlan, H3FanPointClass, h3_center_point,
};

/// Leaf observation needed from the same selected native operand.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ChartRule {
    Center,
    Within,
    Overlap,
}

/// Cover the complete admitted CRS84 Chart value by closed center membership.
pub(crate) fn h3_cover_chart_centers(
    shape: &Shape,
    plan: &H3CoverPlan,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    cover_chart(shape, plan, ChartRule::Center, max_cells)
}

/// Cover closed H3 cells using native selected boundaries and area labels.
pub(crate) fn h3_cover_chart(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: H3TraversalRule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let rule = match rule {
        H3TraversalRule::Within => ChartRule::Within,
        H3TraversalRule::Overlap => ChartRule::Overlap,
    };
    cover_chart(shape, plan, rule, max_cells)
}

fn cover_chart(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: ChartRule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let source =
        NativeChartSource::build(shape, GeographicFrame::crs84()).map_err(H3CoverError::Native)?;
    let query = source.query().map_err(H3CoverError::Native)?;
    if rule == ChartRule::Within && !query.has_area() {
        return Ok(Vec::new());
    }
    let curves = if rule == ChartRule::Center {
        Vec::new()
    } else {
        query
            .curves()
            .iter()
            .map(native_chart_curve_arc)
            .collect::<crate::error::Result<Vec<_>>>()
            .map_err(H3CoverError::Native)?
    };
    traverse_classified(
        plan,
        max_cells,
        rule == ChartRule::Center,
        |window| classify_windows(&query, window),
        |cell, covered| {
            let center = if rule == ChartRule::Center {
                h3_center_point(cell)
            } else {
                let center = LatLng::from(cell);
                Point::new_raw_xy(center.lng(), center.lat())
            };
            match rule {
                ChartRule::Center => {
                    if query.covers(center).map_err(H3CoverError::Native)? {
                        emit_leaf(cell, false, max_cells, covered)?;
                    }
                },
                ChartRule::Within | ChartRule::Overlap => {
                    let relation = classify_cell(&query, &curves, cell, center, rule)?;
                    if relation != H3LeafClass::Outside {
                        emit_leaf(cell, relation == H3LeafClass::Interior, max_cells, covered)?;
                    }
                },
            }
            Ok(())
        },
    )
}

/// Complete coverage requires a resolved relation. Overlap retains uncertain
/// contacts conservatively; uncertainty never establishes a within exclusion.
fn classify_cell(
    query: &NativeChartQuery<'_>,
    curves: &[(AffineSourceArc, GridDegreePoint)],
    cell: h3o::CellIndex,
    center: Point,
    rule: ChartRule,
) -> Result<H3LeafClass, H3CoverError> {
    let area_center = query.area_location(center).map_err(H3CoverError::Native)?;
    if rule == ChartRule::Within && area_center != Loc::Interior {
        return Ok(H3LeafClass::Outside);
    }
    if rule == ChartRule::Overlap && query.covers(center).map_err(H3CoverError::Native)? {
        return Ok(H3LeafClass::Boundary);
    }
    let plan = h3_cell_plan(cell, cell.resolution());
    let fan = plan.fan();
    let Some(arcs) = plan.arcs() else {
        return if rule == ChartRule::Within {
            Err(unresolved_cell(cell))
        } else {
            Ok(H3LeafClass::Boundary)
        };
    };
    if !matches!(fan, H3FanPlan::Certified(_)) {
        return if rule == ChartRule::Within {
            Err(unresolved_cell(cell))
        } else {
            Ok(H3LeafClass::Boundary)
        };
    }
    let mut unresolved = false;
    let cell_window = plan.bbox();
    let latitude_band = match cell_window {
        DegreeWindowResult::Windows(windows) => Some(windows.latitude),
        DegreeWindowResult::Boundary => None,
    };
    for (curve, (arc, midpoint)) in query.curves().iter().zip(curves) {
        if rule == ChartRule::Within && !curve.areal {
            continue;
        }
        if latitude_band.is_some_and(|band| !arc.may_reach_latitudes(band)) {
            continue;
        }
        let [first, last] = curve.points;
        let [first_turn, last_turn] = curve.turns;
        let longitudes = [
            first.x + f64::from(first_turn) * super::FULL_TURN_DEGREES,
            last.x + f64::from(last_turn) * super::FULL_TURN_DEGREES,
        ];
        let span = Bound::new(
            longitudes[0].min(longitudes[1]).next_down(),
            longitudes[0].max(longitudes[1]).next_up(),
        )
        .expect("admitted Chart longitude endpoints");
        let touches_pole = curve
            .points
            .iter()
            .any(|point| point.y.abs().to_bits() == 90.0_f64.to_bits());
        if !may_reach_cell_window(cell_window, span, touches_pole) {
            continue;
        }
        let witnesses = curve.points.map(|point| GridDegreePoint {
            longitude: Bound::exact(point.x).expect("native coordinates are finite"),
            latitude: Bound::exact(point.y).expect("native coordinates are finite"),
        });
        for point in witnesses.into_iter().chain(std::iter::once(*midpoint)) {
            let location = point_class(&fan, cell_window, point);
            if location == H3FanPointClass::Open {
                return Ok(if rule == ChartRule::Within {
                    H3LeafClass::Outside
                } else {
                    H3LeafClass::Boundary
                });
            }
            if location == H3FanPointClass::Uncertain {
                unresolved = true;
            }
        }
        for boundary in arcs.iter() {
            match classify_h3_arc_contact(arc, boundary, &fan) {
                ArcContact::Open => {
                    return Ok(if rule == ChartRule::Within {
                        H3LeafClass::Outside
                    } else {
                        H3LeafClass::Boundary
                    });
                },
                ArcContact::ClosedOnly => {
                    if rule == ChartRule::Overlap {
                        return Ok(H3LeafClass::Boundary);
                    }
                },
                ArcContact::Uncertain => unresolved = true,
                ArcContact::None => {},
            }
        }
    }
    if rule == ChartRule::Within {
        return if unresolved {
            Err(unresolved_cell(cell))
        } else {
            Ok(H3LeafClass::Interior)
        };
    }
    for point in query.isolated_points() {
        let point = GridDegreePoint {
            longitude: Bound::exact(point.x).expect("native coordinates are finite"),
            latitude: Bound::exact(point.y).expect("native coordinates are finite"),
        };
        match point_class(&fan, cell_window, point) {
            H3FanPointClass::Open => return Ok(H3LeafClass::Boundary),
            H3FanPointClass::Uncertain => unresolved = true,
            H3FanPointClass::Outside => {},
        }
    }
    Ok(if unresolved {
        H3LeafClass::Boundary
    } else {
        H3LeafClass::Outside
    })
}

/// Longitude exclusion for a complete encoded affine source branch.
///
/// The source bounds are outward; integer turns are kept implicit. A cell
/// window containing a source pole, or an unavailable window, declines this
/// negative certificate.
fn may_reach_cell_window(window: DegreeWindowResult, source: Bound, touches_pole: bool) -> bool {
    let DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    }) = window
    else {
        return true;
    };
    if touches_pole && (latitude.lo <= -90.0 || latitude.hi >= 90.0) {
        return true;
    }
    let intersects = |target: Bound| {
        let low = (source.lo - target.hi).next_down();
        let high = (source.hi - target.lo).next_up();
        let first = (low / super::FULL_TURN_DEGREES).next_down().ceil();
        let last = (high / super::FULL_TURN_DEGREES).next_up().floor();
        !first.is_finite() || !last.is_finite() || first <= last
    };
    match longitude {
        CertifiedLongitudeDegrees::Full => true,
        CertifiedLongitudeDegrees::One(target) => intersects(target),
        CertifiedLongitudeDegrees::Two([left, right]) => intersects(left) || intersects(right),
    }
}

fn point_class(
    fan: &H3FanPlan,
    window: DegreeWindowResult,
    point: GridDegreePoint,
) -> H3FanPointClass {
    // A source curve's envelope can meet the cell while one of its witnesses
    // does not. Discharge that witness before an inconclusive fan predicate
    // can keep the cell, using the same periodic and polar enclosure rules.
    if let DegreeWindowResult::Windows(windows) = window {
        let touches_pole = point.latitude.lo <= -90.0 || point.latitude.hi >= 90.0;
        if point.latitude.hi < windows.latitude.lo
            || point.latitude.lo > windows.latitude.hi
            || !may_reach_cell_window(window, point.longitude, touches_pole)
        {
            return H3FanPointClass::Outside;
        }
    }
    let kernel = fan.kernel_point_class(point.longitude, point.latitude);
    if kernel == H3FanPointClass::Open {
        kernel
    } else {
        fan.point_class(point.longitude, point.latitude)
    }
}

fn unresolved_cell(cell: h3o::CellIndex) -> H3CoverError {
    H3CoverError::Native(GeometryErrorKind::message(format!(
        "Chart boundary refinement could not resolve H3 cell {cell}",
    )))
}

fn classify_windows(
    query: &NativeChartQuery<'_>,
    window: DegreeWindowResult,
) -> Result<RectClass, H3CoverError> {
    if query.is_full() {
        return Ok(RectClass::Interior);
    }
    let DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    }) = window
    else {
        return classify_window(query, Bounds::new_raw(-180.0, -90.0, 180.0, 90.0));
    };
    let classify = |longitude: Bound| {
        classify_window(
            query,
            Bounds::new_raw(longitude.lo, latitude.lo, longitude.hi, latitude.hi),
        )
    };
    match longitude {
        CertifiedLongitudeDegrees::Full => classify_window(
            query,
            Bounds::new_raw(-180.0, latitude.lo, 180.0, latitude.hi),
        ),
        CertifiedLongitudeDegrees::One(longitude) => classify(longitude),
        CertifiedLongitudeDegrees::Two([left, right]) => {
            let left = classify(left)?;
            let right = classify(right)?;
            Ok(if left == right {
                left
            } else {
                RectClass::Boundary
            })
        },
    }
}

fn classify_window(
    query: &NativeChartQuery<'_>,
    bounds: Bounds,
) -> Result<RectClass, H3CoverError> {
    if query
        .area_covers_bounds(bounds)
        .map_err(H3CoverError::Native)?
    {
        return Ok(RectClass::Interior);
    }
    query
        .support_may_intersect(bounds)
        .map(|candidate| {
            if candidate {
                RectClass::Boundary
            } else {
                RectClass::Outside
            }
        })
        .map_err(H3CoverError::Native)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{CoordSeq, Polygon, Ring};

    #[test]
    fn chart_overlap_rejects_an_outside_seam_witness_but_keeps_a_real_contact() {
        let cover = |south| {
            let shape = crate::io::parse_wkt(&format!(
                "POLYGON ((179 {south}, -179 {south}, -179 5, 179 5, 179 {south}))"
            ))
            .unwrap();
            h3_cover_chart(
                &shape,
                &H3CoverPlan::new(h3o::Resolution::Two),
                H3TraversalRule::Overlap,
                None,
            )
            .unwrap()
        };
        let includes = |cells: Vec<H3CoveredCell>| {
            cells
                .iter()
                .any(|entry| u64::from(entry.cell) == 0x0827_FB7F_FFFF_FFFF)
        };
        // The cell's northwestern edge is south of -5° throughout the
        // source's longitude band, but crosses its east side above -6°.
        assert!(!includes(cover(-5)));
        assert!(includes(cover(-6)));
    }

    #[test]
    fn longitude_window_exclusion_keeps_periodic_poles_and_unknown_windows() {
        let window = DegreeWindowResult::Windows(CertifiedDegreeWindows {
            latitude: Bound::new(-2.0, 2.0).unwrap(),
            longitude: CertifiedLongitudeDegrees::Two([
                Bound::new(-180.0, -179.0).unwrap(),
                Bound::new(179.0, 180.0).unwrap(),
            ]),
        });
        assert!(may_reach_cell_window(
            window,
            Bound::new(179.5, 181.0).unwrap(),
            false
        ));
        assert!(may_reach_cell_window(
            window,
            Bound::new(539.5, 541.0).unwrap(),
            false
        ));
        assert!(!may_reach_cell_window(
            window,
            Bound::new(90.0, 95.0).unwrap(),
            false
        ));
        assert!(may_reach_cell_window(
            DegreeWindowResult::Boundary,
            Bound::new(90.0, 95.0).unwrap(),
            false,
        ));
        let polar = DegreeWindowResult::Windows(CertifiedDegreeWindows {
            latitude: Bound::new(89.0, 90.0).unwrap(),
            longitude: CertifiedLongitudeDegrees::One(Bound::new(-10.0, 10.0).unwrap()),
        });
        assert!(may_reach_cell_window(
            polar,
            Bound::exact(90.0).unwrap(),
            true
        ));
    }

    #[test]
    fn native_selected_hole_vetoes_within_even_when_the_cell_center_is_filled() {
        let cell = LatLng::new(0.0, 0.0)
            .unwrap()
            .to_cell(h3o::Resolution::Zero);
        let center = LatLng::from(cell);
        let center = Point::new_raw_xy(center.lng(), center.lat());
        let rectangle = |left: f64, bottom: f64, right: f64, top: f64| {
            Ring::try_from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(left, bottom),
                    Point::new_raw_xy(right, bottom),
                    Point::new_raw_xy(right, top),
                    Point::new_raw_xy(left, top),
                    Point::new_raw_xy(left, bottom),
                ])
                .unwrap(),
            )
            .unwrap()
        };
        let shape = Shape::Polygon(Polygon::new(
            rectangle(
                center.x - 50.0,
                center.y - 30.0,
                center.x + 50.0,
                center.y + 30.0,
            ),
            vec![rectangle(
                center.x + 1.0,
                center.y + 1.0,
                center.x + 2.0,
                center.y + 2.0,
            )],
        ));
        let source = NativeChartSource::build(&shape, GeographicFrame::crs84()).unwrap();
        let query = source.query().unwrap();
        assert_eq!(query.area_location(center).unwrap(), Loc::Interior);
        let curves = query
            .curves()
            .iter()
            .map(native_chart_curve_arc)
            .collect::<crate::error::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            classify_cell(&query, &curves, cell, center, ChartRule::Within).unwrap(),
            H3LeafClass::Outside
        );
        assert_eq!(
            classify_cell(&query, &curves, cell, center, ChartRule::Overlap).unwrap(),
            H3LeafClass::Boundary
        );
    }
}
