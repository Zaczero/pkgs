//! Native selection and XY publication for distance-field cell contours.
//!
//! Parameter cells contribute geometric side transitions, never original
//! attribute records. Chart cells are composed before mapping their exposed
//! boundary to normal arcs, so unequal neighboring refinements cannot leave
//! cracks along omitted internal interfaces.

use std::collections::BTreeMap;

use super::GeographicCell;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::constructive::metric_disk::DiskPolicy;
use crate::geometry::constructive::metric_disk::intrinsic::IntrinsicBoundary;
use crate::geometry::distance::point_distance_bounds;
use crate::geometry::graph::support::{
    BoundarySeed, BoundarySupportAttempt, BoundaryTransition, RowSupport,
};
use crate::geometry::graph::{ArealLayout, CellSelection, CellTopology, selected_layout};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::space::GeometryModel;
use crate::geometry::topology::{
    DerivedChartTopology, DerivedSphericalDrawing, ExactChartPoint, MappedAttempt,
};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, ExactRational, ExpansionBudget, GeometryErrorKind, OverlayOp, Point, Polygon, Ring,
    Segment, Shape, SourceArcContext, SourceCurve, TopologyDomain, approximate_mapped_interval_xy,
    polygon_parts_to_shape, ring_winding,
};

/// A prescribed parameter-cell side, retaining its actual endpoint images.
#[derive(Clone, Copy)]
struct GridEdge([Point; 2]);

/// A complete native image and its grid-to-target positional allowance.
pub(super) struct Publication {
    pub(super) shape: Shape,
    pub(super) deviation: f64,
}

impl Publication {
    const fn exact(shape: Shape) -> Self {
        Self {
            shape,
            deviation: 0.0,
        }
    }
}

pub(super) fn publish(
    cells: &[GeographicCell],
    center: Point,
    metric: &GeodesicMetric,
    model: GeometryModel,
    proved_full: bool,
    tolerance: f64,
    budget: &ExpansionBudget,
) -> Result<Option<Publication>> {
    if proved_full {
        if matches!(model, GeometryModel::Planar) {
            return Err(GeometryErrorKind::message(
                "a full geographic disk cannot be represented in Planar Space; use to_space()",
            ));
        }
        return Ok(Some(Publication::exact(Shape::Polygon(Polygon::full()))));
    }
    let edges: Vec<_> = cells
        .iter()
        .flat_map(|cell| {
            let [a, b, c, d] = cell.corners();
            [[a, b], [b, c], [c, d], [d, a]].map(GridEdge)
        })
        .collect();
    if matches!(model, GeometryModel::Planar) {
        let shape = planar(&edges)?;
        if let Some(bounds) = shape.as_ref().and_then(Shape::bounds)
            && (bounds.miny() <= -metric.frame.pole()
                || bounds.maxy() >= metric.frame.pole()
                || bounds.maxx() - bounds.minx() >= metric.frame.longitude().period())
        {
            return Ok(None);
        }
        return Ok(shape.map(Publication::exact));
    }
    let inputs = edges
        .iter()
        .map(|edge| {
            (
                edge.0.map(|point| {
                    ExactChartPoint::from_rationals(
                        ExactRational::from_f64(point.x),
                        ExactRational::from_f64(point.y),
                    )
                }),
                *edge,
            )
        })
        .collect();
    let drawing = DerivedChartTopology::build(metric.frame, inputs, budget.operation())?;
    let Some(rows) = support(&drawing, |span, out| {
        out.extend(
            drawing
                .span_uses(span)
                .map(|(_, reversed)| transition(reversed)),
        );
    })?
    else {
        return Ok(None);
    };
    let layout = selected_layout(&drawing, &CellSelection::overlay(&rows, OverlayOp::Union));
    let ArealLayout::Boundaries(walks) = layout.areal else {
        return Ok(None);
    };
    let mut loops = Vec::with_capacity(walks.len());
    for (component, walk) in walks {
        let mut points = Vec::with_capacity(walk.darts().len().saturating_add(1));
        for &dart in walk.darts() {
            let span = (dart / 2) as usize;
            let mut nodes = drawing.span_nodes(span);
            if dart & 1 != 0 {
                nodes.reverse();
            }
            for node in nodes {
                if let Some(point) = chart_image(&drawing, span, node) {
                    push(&mut points, point);
                }
            }
        }
        close(&mut points);
        if points.len() < 4 {
            return Ok(None);
        }
        loops.push((component, points));
    }
    if matches!(model, GeometryModel::Chart) {
        let orientation = metric.frame.orientation();
        let side = if orientation.longitude_east() == orientation.latitude_north() {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        return Ok(assemble_surface(loops, side)?.map(Publication::exact));
    }
    spherical(&loops, center, metric, tolerance, budget)
}

const fn transition(reversed: bool) -> BoundaryTransition {
    BoundaryTransition {
        row: 0,
        inside: [!reversed, reversed],
    }
}

/// A noncancelled original side establishes a complete one-row seed.
fn support(
    topology: &impl CellTopology,
    mut uses: impl FnMut(usize, &mut Vec<BoundaryTransition>),
) -> Result<Option<RowSupport>> {
    let mut scratch = Vec::new();
    let mut seed = None;
    for span in 0..topology.span_count() {
        scratch.clear();
        uses(span, &mut scratch);
        let coefficient = scratch.iter().fold(0_i64, |sum, side| {
            sum.wrapping_add(i64::from(side.inside[0]).wrapping_sub(i64::from(side.inside[1])))
        });
        if coefficient != 0 {
            seed = Some(BoundarySeed {
                face: topology.left_face((span as u32).wrapping_mul(2)),
                rows: if coefficient > 0 { vec![0] } else { Vec::new() },
            });
            break;
        }
    }
    let Some(seed) = seed else {
        return Ok(None);
    };
    Ok(
        match RowSupport::from_boundaries(topology, 1, uses, &[seed])? {
            BoundarySupportAttempt::Admitted(rows) => Some(rows),
            BoundarySupportAttempt::Conflict(_) => None,
        },
    )
}

fn planar(edges: &[GridEdge]) -> Result<Option<Shape>> {
    let drawing = DerivedPlanarDrawing::build(
        edges
            .iter()
            .map(|edge| {
                (
                    Segment {
                        start: edge.0[0].xy(),
                        end: edge.0[1].xy(),
                    },
                    *edge,
                )
            })
            .collect(),
        "metric disk",
    )?;
    let Some(rows) = support(drawing.cells(), |span, out| {
        out.extend(
            drawing
                .span_uses(span)
                .iter()
                .map(|use_| transition(use_.reversed)),
        );
    })?
    else {
        return Ok(None);
    };
    let layout = selected_layout(
        drawing.cells(),
        &CellSelection::overlay(&rows, OverlayOp::Union),
    );
    let ArealLayout::Boundaries(walks) = layout.areal else {
        return Ok(None);
    };
    let mut components = BTreeMap::<usize, Vec<Ring>>::new();
    for (component, walk) in walks {
        let mut points: Vec<_> = walk
            .nodes(drawing.cells())
            .map(|node| {
                let point = drawing.point(node);
                Point::new_raw_xy(point.x, point.y)
            })
            .collect();
        close(&mut points);
        if points.len() < 4 {
            return Ok(None);
        }
        components
            .entry(component)
            .or_default()
            .push(Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?);
    }
    if components.len() != 1 {
        return Ok(None);
    }
    let mut polygons = Vec::with_capacity(components.len());
    for (_, mut rings) in components {
        let Some(shell) = rings
            .iter()
            .position(|ring| ring_winding(ring.coords()).is_ccw())
        else {
            return Ok(None);
        };
        let shell = rings.swap_remove(shell);
        polygons.push(Polygon::new(shell, rings));
    }
    Ok(Some(polygon_parts_to_shape(polygons)))
}

/// Keep genuine grid endpoint images and omit purely computational cut sites.
/// Grid contacts are axis-aligned endpoint/T-junction events; selected turns
/// therefore retain an actual input endpoint. Pole gauges follow each dart.
fn chart_image(drawing: &DerivedChartTopology<GridEdge>, span: usize, node: u32) -> Option<Point> {
    for (input, _) in drawing.span_uses(span) {
        if let Some(use_) = drawing
            .site_uses(node)
            .iter()
            .find(|use_| use_.input == input)
            && let Some(point) = endpoint_image(use_.endpoints, || drawing.binding(input).0)
        {
            return Some(point);
        }
    }
    for use_ in drawing.site_uses(node) {
        if let Some(point) = endpoint_image(use_.endpoints, || drawing.binding(use_.input).0) {
            return Some(point);
        }
    }
    None
}

/// Select the first actual endpoint in the input edge's traversal order.
fn endpoint_image(actual: [bool; 2], points: impl FnOnce() -> [Point; 2]) -> Option<Point> {
    match actual {
        [true, _] => Some(points()[0]),
        [false, true] => Some(points()[1]),
        [false, false] => None,
    }
}

fn spherical(
    loops: &[(usize, Vec<Point>)],
    center: Point,
    metric: &GeodesicMetric,
    tolerance: f64,
    budget: &ExpansionBudget,
) -> Result<Option<Publication>> {
    let mut inputs = Vec::new();
    let mut deviation = 0.0_f64;
    let mut remaining = loops.iter().map(|(_, points)| points.len()).sum::<usize>();
    for (_, points) in loops {
        for pair in points.array_windows::<2>() {
            remaining = remaining.saturating_sub(1);
            let edge = crate::crs::ChartEdge::new(pair[0], pair[1], metric.frame)?;
            let interval = approximate_mapped_interval_xy(
                [0.0, 1.0],
                TopologyDomain::Spherical(metric.frame),
                tolerance,
                budget
                    .remaining()
                    .saturating_sub(inputs.len())
                    .saturating_sub(remaining),
                |parameter| edge.chart_position(parameter),
                |left, right| crate::geometry::GeodesicMetric::segment_length(metric, left, right),
            )?;
            for pair in interval.samples.array_windows::<2>() {
                if metric
                    .frame
                    .quotient_vertex(pair[0].point.x, pair[0].point.y)
                    != metric
                        .frame
                        .quotient_vertex(pair[1].point.x, pair[1].point.y)
                {
                    deviation =
                        deviation.max(parallel_deviation([pair[0].point, pair[1].point], metric)?);
                    inputs.push(([pair[0].point, pair[1].point], false));
                }
            }
        }
    }
    // A transparent, nondegenerate normal probe lends the literal center to the
    // same native location owner. It contributes no area transition or original
    // attribute record; unlike checking a replayed Shape, its node host belongs
    // to the drawing whose selected faces are about to be published.
    let pole = metric.frame.pole().copysign(center.y);
    let latitude = if center.y.abs() < metric.frame.pole() {
        pole
    } else {
        0.0
    };
    inputs.push(([center, Point::new_raw_xy(center.x, latitude)], true));
    let MappedAttempt::Admitted(drawing) =
        DerivedSphericalDrawing::build(metric.frame, inputs, &[])?
    else {
        return Ok(None);
    };
    let orientation = metric.frame.orientation();
    let reversed_axes = orientation.longitude_east() != orientation.latitude_north();
    let Some(rows) = support(&drawing, |span, out| {
        out.extend(
            drawing
                .span_uses(span)
                .filter(|(input, _)| !*drawing.binding(*input))
                .map(|(_, reversed)| transition(reversed ^ reversed_axes)),
        );
    })?
    else {
        return Ok(None);
    };
    let selection = CellSelection::overlay(&rows, OverlayOp::Union);
    let center = (0..drawing.node_count()).find(|&node| {
        drawing
            .site_uses(node as u32)
            .iter()
            .any(|use_| *drawing.binding(use_.input) && use_.endpoints[0])
    });
    if center.is_none_or(|node| !selection.node_selected(node)) {
        return Ok(None);
    }
    let layout = selected_layout(&drawing, &selection);
    let ArealLayout::Boundaries(walks) = layout.areal else {
        return Ok(None);
    };
    let mut loops = Vec::with_capacity(walks.len());
    for (component, walk) in walks {
        let mut points: Vec<_> = walk
            .nodes(&drawing)
            .map(|node| drawing.point(node))
            .collect();
        close(&mut points);
        if points.len() < 4 {
            return Ok(None);
        }
        loops.push((component, points));
    }
    Ok(assemble_surface(loops, SurfaceSide::Left)?.map(|shape| Publication { shape, deviation }))
}

/// Maximum displacement of one axis-aligned grid edge's normal chord.
///
/// Meridians are unchanged. A parallel interval spans at most one longitude
/// quarter; its normal chord has monotone longitude and its latitude extremum
/// at the midpoint. Matching longitudes to the source parallel bounds both
/// directed image distances by that extremal meridian gap. This is evaluated
/// with the selected metric's ordinary point-distance accuracy allowance.
#[expect(clippy::float_cmp, reason = "grid sides have an unchanged stored axis")]
fn parallel_deviation(points: [Point; 2], metric: &GeodesicMetric) -> Result<f64> {
    if points[0].x == points[1].x {
        return Ok(0.0);
    }
    let curve = SourceCurve::<GeodesicMetric>::new(
        points,
        SourceArcContext::new(TopologyDomain::Spherical(metric.frame), None),
    )?;
    let middle = curve.sample_xy(0.5)?;
    let parallel = Point::new_raw_xy(middle.x, points[0].y);
    Ok(point_distance_bounds(metric, middle, parallel)?.upper)
}

fn assemble_surface(loops: Vec<(usize, Vec<Point>)>, side: SurfaceSide) -> Result<Option<Shape>> {
    let mut components = BTreeMap::<usize, Vec<Ring>>::new();
    for (component, points) in loops {
        components
            .entry(component)
            .or_default()
            .push(Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?);
    }
    if components.len() != 1 {
        return Ok(None);
    }
    let mut polygons = Vec::with_capacity(components.len());
    for (_, mut rings) in components {
        let shell = rings.pop().expect("each selected component has a boundary");
        // selected_layout keeps occupied support on the same side of every
        // walk. Surface holes exclude the opposite of their stated side.
        polygons.push(Polygon::surface(
            SurfaceRing::new(shell, side),
            rings
                .into_iter()
                .map(|ring| SurfaceRing::new(ring, side))
                .collect(),
        ));
    }
    Ok(Some(polygon_parts_to_shape(polygons)))
}

pub(super) fn side_violation(
    shape: &Shape,
    center: Point,
    radius: super::DiskRadius,
    metric: &GeodesicMetric,
    model: GeometryModel,
    policy: DiskPolicy,
    tolerance: f64,
    publication: usize,
    budget: &mut ExpansionBudget,
) -> Result<f64> {
    let domain = match model {
        GeometryModel::Planar => TopologyDomain::Cartesian,
        GeometryModel::Chart => TopologyDomain::Chart(metric.frame),
        GeometryModel::Spherical => TopologyDomain::Spherical(metric.frame),
    };
    let exact_radius = radius.temporary_dyadic();
    let displayed = radius.scaled(1.0);
    let displayed_radius = crate::geometry::ExactDyadic::from_f64(displayed);
    // Use opposite directed thresholds for proving a violation. The final
    // comparison below still uses the full retained radius.
    let threshold = match policy {
        DiskPolicy::Inscribed if displayed_radius.cmp(&exact_radius).is_lt() => displayed.next_up(),
        DiskPolicy::Enclosing if displayed_radius.cmp(&exact_radius).is_gt() => {
            displayed.next_down()
        },
        DiskPolicy::Inscribed | DiskPolicy::Enclosing => displayed,
    };
    budget.with_reserved(publication, |work| {
        let mut violation = 0.0_f64;
        shape.try_for_each_component(&mut |component| {
            if let crate::geometry::Component::Polygon(polygon) = component {
                for ring in polygon.rings() {
                    let points: Vec<_> = ring.coords().iter().collect();
                    let result = IntrinsicBoundary::new(&points, domain, metric)?.side_distance(
                        center,
                        threshold,
                        policy,
                        Some(tolerance * 0.25),
                        crate::geometry::GeodesicMetric::geodesic_numerical_policy(metric)
                            .backend_floor(),
                        0,
                        work,
                    )?;
                    let attained_violation = result.attained.as_ref().and_then(|attained| {
                        let value = match policy {
                            DiskPolicy::Inscribed => attained.sample.bounds.lower,
                            DiskPolicy::Enclosing => attained.sample.bounds.upper,
                        };
                        if !value.is_finite() {
                            return None;
                        }
                        let distance = crate::geometry::ExactDyadic::from_f64(value);
                        match policy {
                            DiskPolicy::Inscribed if distance.cmp(&exact_radius).is_gt() => {
                                Some(value)
                            },
                            DiskPolicy::Enclosing if distance.cmp(&exact_radius).is_lt() => {
                                Some(value)
                            },
                            DiskPolicy::Inscribed | DiskPolicy::Enclosing => None,
                        }
                    });
                    let bound = attained_violation.unwrap_or(match policy {
                        DiskPolicy::Inscribed => result.bounds.upper,
                        DiskPolicy::Enclosing => result.bounds.lower,
                    });
                    if bound.is_finite() {
                        let bound = crate::geometry::ExactDyadic::from_f64(bound);
                        let difference = match policy {
                            DiskPolicy::Inscribed => bound.try_subtract(exact_radius.clone())?,
                            DiskPolicy::Enclosing => exact_radius.clone().try_subtract(bound)?,
                        };
                        if matches!(difference.sign(), ExactSign::Positive) {
                            violation = violation.max(
                                crate::geometry::round_nonnegative_distance(difference)?.next_up(),
                            );
                        }
                    } else {
                        violation = f64::INFINITY;
                    }
                }
            }
            Ok::<_, crate::error::Error>(())
        })?;
        Ok(violation)
    })
}

fn push(points: &mut Vec<Point>, point: Point) {
    if points.last().is_none_or(|last| last.xy() != point.xy()) {
        points.push(point);
    }
}

fn close(points: &mut Vec<Point>) {
    if let Some(&first) = points.first()
        && points.last().is_some_and(|last| last.xy() != first.xy())
    {
        points.push(first);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::ScalarGeographicView;
    use crate::geometry::distance::SelectedNormalSearch;
    use crate::geometry::topology::{ExactGeographicTopology, SelectedSphericalComplex};

    #[test]
    #[cfg_attr(miri, ignore = "native spherical metric construction")]
    fn side_violation_uses_attained_interior_and_preserves_publication_budget() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let metric = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let points = [
            Point::new_raw_xy(120.0, 0.0),
            Point::new_raw_xy(-120.0, 0.0),
            Point::new_raw_xy(-120.0, 10.0),
            Point::new_raw_xy(120.0, 10.0),
            Point::new_raw_xy(120.0, 0.0),
        ];
        let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap();
        let shape = Shape::Polygon(Polygon::new(ring, Vec::new()));
        let radius = super::super::DiskRadius::from_parts(2.8, 0).unwrap();
        let mut budget = ExpansionBudget::new("buffer", "publication");
        let violation = side_violation(
            &shape,
            Point::new_raw_xy(0.0, 0.0),
            radius,
            &metric,
            GeometryModel::Spherical,
            DiskPolicy::Inscribed,
            1e-5,
            points.len(),
            &mut budget,
        )
        .unwrap();
        assert!(violation > 0.0 && violation < 0.35);
        assert_eq!(
            budget.used(),
            0,
            "temporary refinement is not published output"
        );
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn cell_annulus_preserves_selected_band_and_excludes_both_complements(
        #[case] model: GeometryModel,
    ) {
        let metric =
            GeodesicMetric::from_model(&crate::crs::metric_model(Some("OGC:CRS84")).unwrap())
                .unwrap();
        let mut cells = Vec::with_capacity(8);
        let bands = [[-3.0, -1.0], [-1.0, 1.0], [1.0, 3.0]];
        for (x, longitude) in bands.into_iter().enumerate() {
            for (y, latitude) in bands.into_iter().enumerate() {
                if x != 1 || y != 1 {
                    cells.push(GeographicCell {
                        longitude,
                        latitude,
                    });
                }
            }
        }
        let image = publish(
            &cells,
            Point::new_raw_xy(2.0, 0.0),
            &metric,
            model,
            false,
            1.0,
            &ExpansionBudget::new("metric disk", "tolerance"),
        )
        .unwrap()
        .expect("a rectangular cell annulus has a native image");
        let Shape::Polygon(polygon) = &image.shape else {
            panic!("one connected annulus must retain one Polygon");
        };
        assert_eq!(polygon.rings().len(), 2, "the case must exercise a hole");
        let probes = [
            (Point::new_raw_xy(2.0, 0.0), true),
            (Point::new_raw_xy(0.0, 2.0), true),
            (Point::new_raw_xy(0.0, 0.0), false),
            (Point::new_raw_xy(5.0, 0.0), false),
            (Point::new_raw_xy(1.0, 0.0), true),
            (Point::new_raw_xy(3.0, 0.0), true),
        ];
        match model {
            GeometryModel::Chart => {
                let source = ScalarGeographicView::try_new(metric.frame, &image.shape).unwrap();
                let topology =
                    ExactGeographicTopology::from_views(metric.frame, std::iter::once(source))
                        .unwrap();
                for (point, covered) in probes {
                    assert_eq!(
                        topology.locate_point(point).unwrap().geometry
                            != crate::geometry::Loc::Exterior,
                        covered,
                        "{point:?}",
                    );
                }
            },
            GeometryModel::Spherical => {
                let source = SelectedSphericalComplex::build(&image.shape, metric.frame).unwrap();
                let mut queries =
                    SelectedNormalSearch::new(source.support_view(), &metric).unwrap();
                for (point, covered) in probes {
                    assert_eq!(queries.covers_point(point).unwrap(), covered, "{point:?}");
                }
            },
            GeometryModel::Planar => unreachable!("the parameter cases are geographic"),
        }
    }
}
