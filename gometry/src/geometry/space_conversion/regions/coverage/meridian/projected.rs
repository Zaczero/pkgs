//! Complete original axis borders across an actual fixed Mercator coordinate map.
//!
//! Whole primitive laws own side separation. Genuine original endpoint records
//! are compared in the projected plane; their clocks remain at their independent
//! original owners. The shared axis assembler owns contacts, half-fans and hosts.

use super::*;
use crate::crs::{ProjDirection, SourceCoordinateSheet};
use crate::geometry::Bounds;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::source_complex::SourceEnvelope;

/// Admit ordinary bounded meridians and parallels on both actual ordered maps.
#[expect(
    clippy::float_cmp,
    reason = "original record keys are compared only after complete source primitive qualification"
)]
pub(in crate::geometry::space_conversion::regions::coverage) fn retain<'request>(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    direct: &SpaceCoordinateRequest<'request>,
    reverse: &SpaceCoordinateRequest<'request>,
) -> Result<Option<OriginalPairRelations>> {
    let (chart, plane, forward, inverse, chart_side) = match (&carrier.source, &foreign.source) {
        (OriginalSource::Planar(_), OriginalSource::Chart(_)) => {
            (foreign, carrier, direct, reverse, PairSide::Foreign)
        },
        (OriginalSource::Chart(_), OriginalSource::Planar(_)) => {
            (carrier, foreign, reverse, direct, PairSide::Carrier)
        },
        _ => return Ok(None),
    };
    let frame = GeographicFrame::crs84();
    if !chart.geometry.has_area() || !plane.geometry.has_area() {
        return Ok(None);
    }
    if !matches!(
        forward.source_coordinate_sheet(),
        SourceCoordinateSheet::Geographic(actual) if actual == frame
    ) {
        return Ok(None);
    }
    let Some(ordinates) = forward.fixed_mercator_ordinates()? else {
        return Ok(None);
    };
    if ordinates.direction() != ProjDirection::Forward {
        return Ok(None);
    }
    let latitude_increases_y = ordinates.latitude_increases_y();
    let (Some(mut geographic), Some(planar)) = (boundary(chart, frame)?, plane_boundary(plane))
    else {
        return Ok(None);
    };
    // The shared boundary audit also admits spherical longitude halfspaces.
    // This coordinate hull additionally needs affine latitude on EVERY root.
    if geographic
        .spans
        .iter()
        .flat_map(|span| &span.roots)
        .any(|root| {
            !matches!(
                chart.source.catalog().source_root(root.root),
                Some(RootSourceData::ChartEdge { .. })
            )
        })
    {
        return Ok(None);
    }
    let Some(plane_cover) = cover(plane)? else {
        return Ok(None);
    };
    // Every Chart primitive has an admitted no-turn affine longitude/latitude
    // law, so this hull covers the COMPLETE boundary. It is not yet a cover of
    // selected fill: the actual opposite connected face below must be unselected.
    let geographic_cover = boundary_cover(&geographic);
    if !frame.bounds_certify_ordinary_support(geographic_cover) {
        return Ok(None);
    }
    let Some(regularity) = forward.coordinate_box_regularity(geographic_cover)? else {
        return Ok(None);
    };
    if regularity.reversed()? {
        return Ok(None);
    }
    let [chart_seed, _] = geographic
        .spans
        .first()
        .expect("the admitted geographic boundary has a span")
        .points;
    let chart_observation = forward.observe_sample(chart_seed)?;
    let Some(chart_image) =
        forward.coordinate_box_image_observed(geographic_cover, &chart_observation)?
    else {
        return Ok(None);
    };
    if !matches!(
        chart_image.domain,
        crate::crs::CoordinateBoxDomain::AdmittedXY
    ) {
        return Ok(None);
    }
    let chart_image = Bounds::new_raw(
        chart_image.image[0].lower(),
        chart_image.image[1].lower(),
        chart_image.image[0].upper(),
        chart_image.image[1].upper(),
    );
    let [seed, _] = planar
        .spans
        .first()
        .expect("the admitted planar boundary has a span")
        .points;
    let observed = inverse.observe_sample(seed)?;
    let chart_image_observation = inverse.observe_sample(chart_observation.mapped())?;
    // The original plane and this actual forward image must share ONE inverse
    // bank. A regular box on a different periodic copy is not that relationship.
    let Some(regularity) = inverse.coordinate_geographic_boxes_regularity([
        (plane_cover, &observed),
        (chart_image, &chart_image_observation),
    ])?
    else {
        return Ok(None);
    };
    if regularity.reversed()? {
        return Ok(None);
    }
    for image in regularity.images()? {
        let image = Bounds::new_raw(
            image[0].lower(),
            image[1].lower(),
            image[0].upper(),
            image[1].upper(),
        );
        if !frame.bounds_certify_ordinary_support(image)
            || geographic_cover.minx().min(image.minx()) + frame.longitude().half_period()
                <= geographic_cover.maxx().max(image.maxx())
        {
            return Ok(None);
        }
    }
    for span in &mut geographic.spans {
        let constant = [
            span.points[0].x == span.points[1].x,
            span.points[0].y == span.points[1].y,
        ];
        for point in &mut span.points {
            // These are actual original records, not a box corner or a new CRS
            // selection. Their full primitive's separable map law is independent.
            *point = forward.map_sample_xy(*point)?;
        }
        if (!constant[0] && span.points[0].x == span.points[1].x)
            || (!constant[1] && span.points[0].y == span.points[1].y)
        {
            // A rounded projection collision cannot change a non-axis source
            // primitive into a whole axis.
            return Ok(None);
        }
    }
    geographic.abscissa = range(&geographic, false);
    let (axis, plane_west, separated, clock, probe) =
        if let Some((axis, lower, separated)) = separation(planar.abscissa, geographic.abscissa) {
            // The admitted map preserves XY orientation. Its separable X and
            // Y axes therefore have the same sign, including west/south frames.
            let lower_longitude = lower == latitude_increases_y;
            let lambda = if lower_longitude {
                geographic_cover.minx()
            } else {
                geographic_cover.maxx()
            };
            (
                axis,
                lower,
                separated,
                shared::MercatorAxis::Meridian(ordinates),
                Point::new_raw_xy(
                    lambda
                        + if lower_longitude {
                            -frame.longitude().half_period() / 2.0
                        } else {
                            frame.longitude().half_period() / 2.0
                        },
                    0.0,
                ),
            )
        } else if let Some((axis, lower, separated)) =
            separation(range(&planar, true), range(&geographic, true))
        {
            let (latitude, pole) = if lower == latitude_increases_y {
                (geographic_cover.maxy(), frame.pole())
            } else {
                (geographic_cover.miny(), -frame.pole())
            };
            (
                axis,
                lower,
                separated,
                shared::MercatorAxis::Parallel,
                Point::new_raw_xy(
                    geographic_cover.minx().midpoint(geographic_cover.maxx()),
                    latitude.midpoint(pole),
                ),
            )
        } else {
            return Ok(None);
        };
    let mut planar = planar;
    if matches!(clock, shared::MercatorAxis::Parallel) {
        // (X,Y) -> (-Y,X) preserves orientation. The SAME axis assembler
        // therefore keeps native half-fans and directed host sides unchanged.
        rotate_axis_frame(&mut planar);
        rotate_axis_frame(&mut geographic);
    }
    let Some(chart_outside) = outside_face(chart, probe)? else {
        // A selected opposite region overlaps the bounded plane's nonempty area.
        return Err(GeometryErrorKind::InvalidCoverage {
            operation: "MVTSource",
        }
        .into());
    };
    // All boundaries lie in one ordinary patch, whose exterior is connected.
    // Its actual unselected opposite face now confines selected fill to that
    // same hull. The earlier forward regularity therefore covers selected fill
    // too, without executing a selected complement at a Mercator pole.
    let plane_outside = plane.geometry.face(0);
    let (boundaries, outside, carrier_west) = if matches!(chart_side, PairSide::Foreign) {
        (
            [planar, geographic],
            [plane_outside, chart_outside],
            plane_west,
        )
    } else {
        (
            [geographic, planar],
            [chart_outside, plane_outside],
            !plane_west,
        )
    };
    if separated {
        return Ok(Some(OriginalPairRelations {
            contacts: Vec::new(),
            shared: Vec::new(),
            hosts: boundaries[1]
                .spans
                .iter()
                .map(|span| OriginalHostGerm {
                    foreign: [0, 1].map(|side| OriginalGeometryLocation::NativeSpan {
                        span: span.native,
                        parameter: endpoint(side),
                    }),
                    faces: OriginalHostFaces::Sides([outside[0]; 2]),
                })
                .collect(),
            rotations: Vec::new(),
        }));
    }
    let mut parallel_anchors = shared::RawParallelAnchors::new(forward, chart);
    retain_axis(
        [carrier, foreign],
        boundaries,
        axis,
        carrier_west,
        outside,
        None,
        |side, span, ordinate| {
            let source = match side {
                PairSide::Carrier => carrier,
                PairSide::Foreign => foreign,
            };
            let point = if matches!(&source.source, OriginalSource::Planar(_)) {
                if matches!(clock, shared::MercatorAxis::Parallel) {
                    [
                        ExactRational::from_f64(ordinate),
                        ExactRational::from_f64(-axis),
                    ]
                } else {
                    [
                        ExactRational::from_f64(axis),
                        ExactRational::from_f64(ordinate),
                    ]
                }
            } else {
                let first = source.sample_geometry(span.native, &ExactRational::zero())?;
                match &clock {
                    shared::MercatorAxis::Meridian(ordinates) => [
                        first[0].clone(),
                        ExactRational::from_f64(ordinates.y_to_latitude(ordinate)?),
                    ],
                    shared::MercatorAxis::Parallel => {
                        let last = source.sample_geometry(span.native, &ExactRational::one())?;
                        let fraction = ExactRational::from_f64(ordinate)
                            .try_subtract(&ExactRational::from_f64(span.points[0].y))?
                            .try_quotient(
                                &ExactRational::from_f64(span.points[1].y)
                                    .try_subtract(&ExactRational::from_f64(span.points[0].y))?,
                            )?;
                        interpolate_rational_segment(&[first, last], &fraction)?
                    },
                }
            };
            source.project_geometry(span.native, &point)
        },
        |originals, foreign_native, _| {
            if forward.is_raw_web_mercator_forward()
                && matches!(clock, shared::MercatorAxis::Parallel)
            {
                let carrier = originals
                    .carriers
                    .first()
                    .expect("the overlap proof retains its carrier interval");
                let (chart_interval, plane_interval) = if matches!(chart_side, PairSide::Carrier) {
                    (carrier, &foreign_native)
                } else {
                    (&foreign_native, carrier)
                };
                // The axis assembler uses numerical interpolation for interior
                // overlap limits. It cannot give a plane-only cut original
                // Chart authority merely because that interpolation rounds back.
                if !chart_interval
                    .parameters
                    .iter()
                    .all(|t| t.is_zero() || t.is_one())
                {
                    return Ok(None);
                }
                let ends = |group: &CoverageGroup, interval: &CarrierInterval| -> Result<_> {
                    let [a, b] = interval.parameters.each_ref().map(|parameter| {
                        group.geometry_at(&OriginalGeometryLocation::NativeSpan {
                            span: interval.span,
                            parameter: parameter.clone(),
                        })
                    });
                    Ok([a?, b?])
                };
                if !parallel_anchors
                    .matches(&ends(chart, chart_interval)?, &ends(plane, plane_interval)?)?
                {
                    return Ok(None);
                }
            }
            Ok(Some(shared::RetainedSharedInterval::MercatorAxis(
                Box::new(shared::MercatorAxisInterval::new(
                    originals,
                    [carrier.source.clone(), foreign.source.clone()],
                    foreign_native,
                    chart_side,
                    clock.clone(),
                )),
            )))
        },
    )
}

fn boundary_cover(boundary: &Boundary) -> Bounds {
    let mut lower = [f64::INFINITY; 2];
    let mut upper = [f64::NEG_INFINITY; 2];
    for point in boundary.spans.iter().flat_map(|span| span.points) {
        lower = [lower[0].min(point.x), lower[1].min(point.y)];
        upper = [upper[0].max(point.x), upper[1].max(point.y)];
    }
    Bounds::new_raw(lower[0], lower[1], upper[0], upper[1])
}

/// Complete primitive halfspaces, independent of target sampling or tile bounds.
fn range(boundary: &Boundary, parallel: bool) -> [f64; 2] {
    boundary.spans.iter().flat_map(|span| span.points).fold(
        [f64::INFINITY, f64::NEG_INFINITY],
        |range, point| {
            let value = if parallel { -point.y } else { point.x };
            [range[0].min(value), range[1].max(value)]
        },
    )
}

fn separation(plane: [f64; 2], chart: [f64; 2]) -> Option<(f64, bool, bool)> {
    if plane[1] <= chart[0] {
        Some((plane[1], true, plane[1] < chart[0]))
    } else if chart[1] <= plane[0] {
        Some((chart[1], false, chart[1] < plane[0]))
    } else {
        None
    }
}

/// Every selected Cartesian interface has a whole genuine literal source record.
fn plane_boundary(group: &CoverageGroup) -> Option<Boundary> {
    let OriginalSource::Planar(source) = &group.source else {
        return None;
    };
    if group.geometry.has_full_row()
        || group.source.row_support().any_face(0)
        || group
            .geometry
            .rows
            .iter()
            .any(|row| !row.lines.is_empty() || !row.points.is_empty())
    {
        return None;
    }
    let mut spans = Vec::with_capacity(group.geometry.interfaces.len());
    let mut abscissa = [f64::INFINITY, f64::NEG_INFINITY];
    for interface in &group.geometry.interfaces {
        let nodes = source.span_nodes(interface.span);
        let [first, last] = nodes;
        let mut points: Option<[Point; 2]> = None;
        let mut roots = Vec::new();
        for root in source.span_roots(interface.span) {
            let RootSourceData::PlanarEdge([a, b]) = group.source.catalog().source_root(root)?
            else {
                return None;
            };
            let endpoint_at = |node, end| source.has_retained_endpoint(node, root, end);
            let (values, parameters) = if endpoint_at(first, false) && endpoint_at(last, true) {
                ([a, b], [ExactRational::zero(), ExactRational::one()])
            } else if endpoint_at(first, true) && endpoint_at(last, false) {
                ([b, a], [ExactRational::one(), ExactRational::zero()])
            } else {
                return None;
            };
            if points.is_some_and(|previous| {
                previous
                    .into_iter()
                    .zip(values)
                    .any(|(a, b)| !same_point(a, b))
            }) {
                return None;
            }
            points = Some(values);
            roots.push(OriginalRootInterval { root, parameters });
        }
        let points = points?;
        for point in points {
            abscissa = [abscissa[0].min(point.x), abscissa[1].max(point.x)];
        }
        spans.push(Span {
            native: interface.span,
            nodes,
            records: [true; 2],
            points,
            roots,
            unstationed: None,
        });
    }
    (!spans.is_empty()).then_some(Boundary {
        spans,
        abscissa,
        native_reversed: false,
    })
}

/// Complete selected support, not a raw endpoint box or cancelled-root inventory.
fn cover(group: &CoverageGroup) -> Result<Option<Bounds>> {
    let mut cover: Option<Bounds> = None;
    for envelope in group.source.support_envelopes()? {
        let SourceEnvelope::Coordinates(bounds) = envelope else {
            return Ok(None);
        };
        cover = Some(cover.map_or(bounds, |previous| {
            Bounds::new_raw(
                previous.minx().min(bounds.minx()),
                previous.miny().min(bounds.miny()),
                previous.maxx().max(bounds.maxx()),
                previous.maxy().max(bounds.maxy()),
            )
        }));
    }
    Ok(cover)
}
