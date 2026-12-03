//! H3 traversal borrowing the periodic image of one literal planar selection.
//!
//! Native Cartesian membership composes the complete original input before
//! alias union. Candidate windows and leaf probes use that same operation-local
//! source; longitude turns are never enumerated as input copies.

use h3o::LatLng;

use super::{
    H3CoverError, H3CoverPlan, H3CoveredCell, H3LeafClass, H3TraversalRule, RectClass, emit_leaf,
    traverse_classified,
};
use crate::geographic::GeographicFrame;
use crate::geometry::{
    Bounds, ExactRational, GeometryErrorKind, Loc, PlanarImageActivity, PlanarImageCurve,
    PlanarImageQuery, PlanarImageSource, Point, Shape,
};
use crate::grid::spherical_arc::contact::{
    classify_h3_arc_contact_bracket, classify_planar_image_contact, degree_bound_to_radians,
};
use crate::grid::spherical_arc::h3_fan::h3_cell_plan;
use crate::grid::spherical_arc::{
    AffineEndpointIdentity, AffineParentMap, AffineSourceArc, AffineStructure, ArcContact,
    AxisLatitude, AxisMeridian, Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees,
    DegreeWindowResult, H3FanPlan, H3FanPointClass, OrderedMinorArc, PhysicalEndpointKey,
    SourceEndpointRole, h3_center_point,
};

mod ordinary_centers;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rule {
    Center,
    Within,
    Overlap,
}

/// Complete closed source-image membership at actual decoded H3 centers.
pub(crate) fn h3_cover_planar_centers(
    shape: &Shape,
    plan: &H3CoverPlan,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    if matches!(shape, Shape::Polygon(_) | Shape::MultiPolygon(_))
        && !shape.has_full_polygon()
        && let Some(bounds) = shape.bounds()
        && GeographicFrame::crs84().bounds_certify_ordinary_support(bounds)
    {
        return ordinary_centers::cover(shape, bounds, plan, max_cells);
    }
    cover(shape, plan, Rule::Center, max_cells)
}

pub(super) fn h3_cover_planar(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: H3TraversalRule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    cover(
        shape,
        plan,
        match rule {
            H3TraversalRule::Within => Rule::Within,
            H3TraversalRule::Overlap => Rule::Overlap,
        },
        max_cells,
    )
}

fn cover(
    shape: &Shape,
    plan: &H3CoverPlan,
    rule: Rule,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let source =
        PlanarImageSource::build(shape, GeographicFrame::crs84()).map_err(H3CoverError::Native)?;
    let query = source.query().map_err(H3CoverError::Native)?;
    if rule == Rule::Within && !query.has_area() {
        return Ok(Vec::new());
    }
    traverse_classified(
        plan,
        max_cells,
        rule == Rule::Center,
        |window| classify_windows(window, |bounds| classify_window(&query, bounds)),
        |cell, covered| {
            let center = if rule == Rule::Center {
                h3_center_point(cell)
            } else {
                let center = LatLng::from(cell);
                Point::new_raw_xy(center.lng(), center.lat())
            };
            if rule == Rule::Center {
                if query.covers(center).map_err(H3CoverError::Native)? {
                    emit_leaf(cell, false, max_cells, covered)?;
                }
            } else {
                let relation =
                    classify_cell(&query, cell, center, rule).map_err(H3CoverError::Native)?;
                if relation != H3LeafClass::Outside {
                    emit_leaf(cell, relation == H3LeafClass::Interior, max_cells, covered)?;
                }
            }
            Ok(())
        },
    )
}

fn classify_cell(
    query: &PlanarImageQuery<'_>,
    cell: h3o::CellIndex,
    center: Point,
    rule: Rule,
) -> crate::error::Result<H3LeafClass> {
    if rule == Rule::Within && query.area_location(center)? != Loc::Interior {
        return Ok(H3LeafClass::Outside);
    }
    if rule == Rule::Overlap && query.covers(center)? {
        return Ok(H3LeafClass::Boundary);
    }
    let plan = h3_cell_plan(cell, cell.resolution());
    let fan = plan.fan();
    let Some(arcs) = plan.arcs() else {
        return unresolved(cell, rule);
    };
    if !matches!(fan, H3FanPlan::Certified(_)) {
        return unresolved(cell, rule);
    }
    let mut midpoint_windows = arcs.midpoint_windows();
    let mut uncertain = false;
    let bounds = plan.bbox();
    for curve in query.curves() {
        if rule == Rule::Within && !curve.is_areal() {
            continue;
        }
        if !window_may_intersect(bounds, |bounds| {
            query.curve_may_intersect_bounds(&curve, bounds)
        })? {
            continue;
        }
        let domain = curve.contact_domain(360.0)?;
        if rule == Rule::Within
            && query.activity(&curve, &domain)? == PlanarImageActivity::AllAbsorbed
        {
            continue;
        }
        let midpoint = domain[0]
            .try_add(&domain[1])?
            .try_quotient(&ExactRational::from_f64(2.0))?;
        let [a, b] = curve.points()?;
        let dx = b[0].try_subtract(&a[0])?;
        let dy = b[1].try_subtract(&a[1])?;
        let middle_latitude = if dy.is_zero() {
            midpoint.clone()
        } else {
            clamp(
                &ExactRational::from_f64(center.y)
                    .try_subtract(&a[1])?
                    .try_quotient(&dy)?,
                &domain,
            )?
        };
        let phase = query.phase_near(&curve, &middle_latitude, center.x)?;
        let aligned = if dx.is_zero() {
            middle_latitude
        } else {
            clamp(
                &ExactRational::from_f64(center.x)
                    .try_add(&phase)?
                    .try_subtract(&a[0])?
                    .try_quotient(&dx)?,
                &domain,
            )?
        };
        for t in [&domain[0], &midpoint, &domain[1], &aligned] {
            let point = curve.at(t)?;
            if !window_may_intersect(bounds, |bounds| {
                query.position_intersects_bounds(&point, bounds)
            })? {
                continue;
            }
            let point = query.physical_point(&point)?;
            let point = degree_point(&point)?;
            let location = point_class(&fan, point);
            let active = rule != Rule::Within
                || query.activity(&curve, &[t.clone(), t.clone()])?
                    != PlanarImageActivity::AllAbsorbed;
            if active && location == H3FanPointClass::Open {
                return Ok(if rule == Rule::Within {
                    H3LeafClass::Outside
                } else {
                    H3LeafClass::Boundary
                });
            }
            uncertain |= active && location == H3FanPointClass::Uncertain;
        }
        for arc in arcs.iter() {
            let active_only = rule == Rule::Within;
            let contact = if let Some(contact) =
                bounded_curve_contact(query, &curve, &domain, arc, &fan, active_only)?
            {
                contact
            } else {
                if active_only {
                    // A side running very close to a source chord can require
                    // expensive contact subdivision. First try to disprove
                    // containment on *any* side, once per candidate cell.
                    for window in midpoint_windows.by_ref() {
                        if !query.may_intersect_bounds(window)? {
                            return Ok(H3LeafClass::Outside);
                        }
                    }
                }
                classify_planar_image_contact(query, &curve, arc, &fan, active_only)?
            };
            match contact {
                ArcContact::Open => {
                    return Ok(if rule == Rule::Within {
                        H3LeafClass::Outside
                    } else {
                        H3LeafClass::Boundary
                    });
                },
                ArcContact::ClosedOnly if rule == Rule::Overlap => {
                    return Ok(H3LeafClass::Boundary);
                },
                ArcContact::Uncertain => uncertain = true,
                ArcContact::ClosedOnly | ArcContact::None => {},
            }
        }
    }
    if rule == Rule::Within {
        return if uncertain {
            unresolved(cell, rule)
        } else {
            Ok(H3LeafClass::Interior)
        };
    }
    for point in query.isolated_points() {
        let point = point?;
        if !window_may_intersect(bounds, |bounds| {
            query.position_intersects_bounds(&point, bounds)
        })? {
            continue;
        }
        let point = query.physical_point(&point)?;
        match point_class(&fan, degree_point(&point)?) {
            H3FanPointClass::Open => return Ok(H3LeafClass::Boundary),
            H3FanPointClass::Uncertain => uncertain = true,
            H3FanPointClass::Outside => {},
        }
    }
    Ok(if uncertain {
        H3LeafClass::Boundary
    } else {
        H3LeafClass::Outside
    })
}

/// Apply a negative certificate only when the complete native cell has a
/// certified geographic window. Both antimeridian pieces remain candidates.
fn window_may_intersect(
    window: DegreeWindowResult,
    mut intersects: impl FnMut(Bounds) -> crate::error::Result<bool>,
) -> crate::error::Result<bool> {
    let DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    }) = window
    else {
        return Ok(true);
    };
    let mut test = |longitude: Bound| {
        intersects(Bounds::new_raw(
            longitude.lo,
            latitude.lo,
            longitude.hi,
            latitude.hi,
        ))
    };
    match longitude {
        CertifiedLongitudeDegrees::Full => test(Bound::new(-180.0, 180.0).expect("finite world")),
        CertifiedLongitudeDegrees::One(longitude) => test(longitude),
        CertifiedLongitudeDegrees::Two([left, right]) => Ok(test(left)? || test(right)?),
    }
}

/// Return a conclusive relation on a single longitude turn when available;
/// otherwise the caller may reject `within` before refining native parameters.
fn bounded_curve_contact(
    query: &PlanarImageQuery<'_>,
    curve: &PlanarImageCurve<'_>,
    domain: &[ExactRational; 2],
    arc: &OrderedMinorArc,
    fan: &H3FanPlan,
    active_only: bool,
) -> crate::error::Result<Option<ArcContact>> {
    let [a, b] = [curve.at(&domain[0])?, curve.at(&domain[1])?];
    let dx = b[0].try_subtract(&a[0])?;
    let period = ExactRational::from_f64(360.0);
    let negative_period = ExactRational::from_f64(-360.0);
    if !dx.try_cmp(&period)?.is_gt() && !dx.try_cmp(&negative_period)?.is_lt() {
        let midpoint = domain[0]
            .try_add(&domain[1])?
            .try_quotient(&ExactRational::from_f64(2.0))?;
        let phase = query.phase_near(curve, &midpoint, 0.0)?;
        let points = [[a[0].try_subtract(&phase)?, a[1].clone()], [
            b[0].try_subtract(&phase)?,
            b[1].clone(),
        ]];
        let source = affine_arc(curve, &points, domain)?;
        let (contact, bracket) = classify_h3_arc_contact_bracket(&source, arc, fan);
        if contact == ArcContact::None
            || contact == ArcContact::ClosedOnly
            || !active_only && contact == ArcContact::Open
        {
            return Ok(Some(contact));
        }
        if active_only {
            let scale = domain[1].try_subtract(&domain[0])?;
            let parameter = [
                domain[0].try_add(&scale.try_product(&ExactRational::from_f64(bracket.lo))?)?,
                domain[0].try_add(&scale.try_product(&ExactRational::from_f64(bracket.hi))?)?,
            ];
            match query.activity(curve, &parameter)? {
                PlanarImageActivity::AllAbsorbed => return Ok(Some(ArcContact::None)),
                PlanarImageActivity::AllActive if contact == ArcContact::Open => {
                    return Ok(Some(contact));
                },
                PlanarImageActivity::AllActive | PlanarImageActivity::Mixed => {},
            }
        }
    }
    Ok(None)
}

fn affine_arc(
    curve: &PlanarImageCurve<'_>,
    points: &[[ExactRational; 2]; 2],
    domain: &[ExactRational; 2],
) -> crate::error::Result<AffineSourceArc> {
    let [a, b] = points;
    let dx = b[0].try_subtract(&a[0])?;
    let dy = b[1].try_subtract(&a[1])?;
    let structure = if dx.is_zero() && dy.is_zero() {
        AffineStructure::Point
    } else if dx.is_zero() {
        AffineStructure::ConstantLongitude {
            axis: longitude_axis(&a[0])?,
        }
    } else if a[1].is_zero() && dy.is_zero() {
        AffineStructure::Equator
    } else {
        AffineStructure::General
    };
    let radians = |value: &ExactRational| -> crate::error::Result<Bound> {
        let (lo, hi) = value.outward_bounds()?;
        if let Some(value) = Bound::new(lo, hi).and_then(degree_bound_to_radians) {
            return Ok(value);
        }
        let original = [
            curve.original_parameter(&domain[0])?,
            curve.original_parameter(&domain[1])?,
        ];
        Err(GeometryErrorKind::message(format!(
            "Planar H3 affine evaluator could not enclose source span {} at original parameter interval {original:?}",
            curve.native_span(),
        )))
    };
    let map = AffineParentMap {
        lambda0: radians(&a[0])?,
        phi0: radians(&a[1])?,
        dlambda: radians(&dx)?,
        dphi: radians(&dy)?,
        structure,
    };
    let roles = [
        if domain[0].is_zero() {
            SourceEndpointRole::ParentStart
        } else {
            SourceEndpointRole::Partition
        },
        if domain[1].is_one() {
            SourceEndpointRole::ParentEnd
        } else {
            SourceEndpointRole::Partition
        },
    ];
    let mut poles = [None; 2];
    let mut identities = [AffineEndpointIdentity::default(); 2];
    for ((point, role), (pole, identity)) in points
        .iter()
        .zip(roles)
        .zip(poles.iter_mut().zip(&mut identities))
    {
        if role != SourceEndpointRole::Partition {
            *pole = if point[1].try_cmp(&ExactRational::from_f64(90.0))?.is_eq() {
                Some(PhysicalEndpointKey::NorthPole)
            } else if point[1].try_cmp(&ExactRational::from_f64(-90.0))?.is_eq() {
                Some(PhysicalEndpointKey::SouthPole)
            } else {
                None
            };
        }
        identity.longitude = longitude_axis(&point[0])?;
        identity.latitude = point[1].is_zero().then_some(AxisLatitude::Equator);
    }
    AffineSourceArc::from_parent_map(
        &map,
        Bound::new(0.0, 1.0).expect("finite affine parameter"),
        roles,
        poles,
        identities,
    )
    .ok_or_else(|| {
        GeometryErrorKind::message("Planar H3 affine source could not retain its parameter domain")
    })
}

fn longitude_axis(value: &ExactRational) -> crate::error::Result<Option<AxisMeridian>> {
    for (degrees, axis) in [
        (0.0, AxisMeridian::Prime),
        (90.0, AxisMeridian::EastQuarter),
        (-90.0, AxisMeridian::WestQuarter),
        (180.0, AxisMeridian::Antimeridian),
        (-180.0, AxisMeridian::Antimeridian),
    ] {
        if value.try_cmp(&ExactRational::from_f64(degrees))?.is_eq() {
            return Ok(Some(axis));
        }
    }
    Ok(None)
}

fn degree_point(point: &[ExactRational; 2]) -> crate::error::Result<super::GridDegreePoint> {
    let (xlo, xhi) = point[0].outward_bounds()?;
    let (ylo, yhi) = point[1].outward_bounds()?;
    Ok(super::GridDegreePoint {
        longitude: Bound::new(xlo, xhi).expect("admitted physical longitude"),
        latitude: Bound::new(ylo, yhi).expect("admitted physical latitude"),
    })
}

fn clamp(
    value: &ExactRational,
    domain: &[ExactRational; 2],
) -> crate::error::Result<ExactRational> {
    Ok(if value.try_cmp(&domain[0])?.is_lt() {
        domain[0].clone()
    } else if value.try_cmp(&domain[1])?.is_gt() {
        domain[1].clone()
    } else {
        value.clone()
    })
}

fn point_class(fan: &H3FanPlan, point: super::GridDegreePoint) -> H3FanPointClass {
    let kernel = fan.kernel_point_class(point.longitude, point.latitude);
    if kernel == H3FanPointClass::Open {
        kernel
    } else {
        fan.point_class(point.longitude, point.latitude)
    }
}

fn unresolved(cell: h3o::CellIndex, rule: Rule) -> crate::error::Result<H3LeafClass> {
    if rule == Rule::Within {
        Err(GeometryErrorKind::message(format!(
            "Planar image boundary refinement could not resolve H3 cell {cell}"
        )))
    } else {
        Ok(H3LeafClass::Boundary)
    }
}

fn classify_windows(
    window: DegreeWindowResult,
    classify_bounds: impl Fn(Bounds) -> Result<RectClass, H3CoverError>,
) -> Result<RectClass, H3CoverError> {
    let DegreeWindowResult::Windows(CertifiedDegreeWindows {
        latitude,
        longitude,
    }) = window
    else {
        return classify_bounds(Bounds::new_raw(-180.0, -90.0, 180.0, 90.0));
    };
    let classify = |longitude: Bound| {
        classify_bounds(Bounds::new_raw(
            longitude.lo,
            latitude.lo,
            longitude.hi,
            latitude.hi,
        ))
    };
    match longitude {
        CertifiedLongitudeDegrees::Full => {
            classify(Bound::new(-180.0, 180.0).expect("finite world"))
        },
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
    query: &PlanarImageQuery<'_>,
    bounds: Bounds,
) -> Result<RectClass, H3CoverError> {
    if query.covers_bounds(bounds).map_err(H3CoverError::Native)? {
        return Ok(RectClass::Interior);
    }
    Ok(
        if query
            .may_intersect_bounds(bounds)
            .map_err(H3CoverError::Native)?
        {
            RectClass::Boundary
        } else {
            RectClass::Outside
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_centers_preserve_composed_support_and_output_limit() {
        // A cancelled spur, an excluded hole, a collapsed ring and overlapping
        // members distinguish selected support from raw edge envelopes.
        let plan = H3CoverPlan::new(h3o::Resolution::Three);
        for wkt in [
            "POLYGON ((-4 -4,4 -4,4 4,0 4,0 7,0 4,-4 4,-4 -4),(-2 -2,-2 2,2 2,2 -2,-2 -2))",
            "MULTIPOLYGON (((-4 -2,2 -2,2 2,-4 2,-4 -2)),((0 -2,4 -2,4 2,0 2,0 -2)))",
            "POLYGON ((-4 0,0 0,4 0,-4 0))",
        ] {
            let shape = crate::io::parse_wkt(wkt).unwrap();
            let expected = cover(&shape, &plan, Rule::Center, None).unwrap();
            let actual = h3_cover_planar_centers(&shape, &plan, Some(expected.len())).unwrap();
            assert!(
                actual
                    .iter()
                    .map(|row| row.cell)
                    .eq(expected.iter().map(|row| row.cell))
            );
            if let Some(limit) = expected.len().checked_sub(1) {
                assert!(matches!(
                    h3_cover_planar_centers(&shape, &plan, Some(limit)),
                    Err(H3CoverError::Budget(_))
                ));
            }
        }
    }

    #[test]
    fn cell_window_exclusion_keeps_unknown_and_both_seam_pieces() {
        assert!(window_may_intersect(DegreeWindowResult::Boundary, |_| Ok(false)).unwrap());
        let window = DegreeWindowResult::Windows(CertifiedDegreeWindows {
            latitude: Bound::new(-1.0, 1.0).unwrap(),
            longitude: CertifiedLongitudeDegrees::Two([
                Bound::new(-180.0, -179.0).unwrap(),
                Bound::new(179.0, 180.0).unwrap(),
            ]),
        });
        assert!(window_may_intersect(window, |bounds| Ok(bounds.minx() > 0.0)).unwrap());
        assert!(!window_may_intersect(window, |_| Ok(false)).unwrap());
    }
}
