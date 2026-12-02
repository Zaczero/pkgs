use super::*;
use crate::crs::LiteralPathStations;
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::retained_exact::sites::retained_delta_scaled;
use crate::geometry::space::ReinterpretationAdmission;
use crate::geometry::tessellation::sampling::sample_weighted_filtered;
use crate::geometry::{ChartMetric as _, SampleDraw};

// The common a²(1-e²)*angular-unit factors cancel from the distribution.
// Pole-referenced cosine retains density on arbitrarily narrow polar slivers.
fn area_density(frame: GeographicFrame, flattening: f64, latitude: f64) -> f64 {
    let cosine = ((frame.pole() - latitude.abs()) * frame.latitude_radians_per_unit()).sin();
    let sine = (latitude * frame.latitude_radians_per_unit()).sin();
    let axis_ratio = 1.0 - flattening;
    // Keep both positive terms: 1-e² loses the polar denominator when e² rounds to 1.
    let denominator = cosine * cosine + axis_ratio * axis_ratio * sine * sine;
    cosine / (denominator * denominator)
}

fn area_density_bound(frame: GeographicFrame, flattening: f64, vertices: &[Point; 3]) -> f64 {
    let south = vertices
        .iter()
        .map(|point| point.y)
        .fold(f64::INFINITY, f64::min);
    let north = vertices
        .iter()
        .map(|point| point.y)
        .fold(f64::NEG_INFINITY, f64::max);
    let closest = if south <= 0.0 && north >= 0.0 {
        0.0
    } else {
        south.abs().min(north.abs())
    };
    let cosine = ((frame.pole() - closest) * frame.latitude_radians_per_unit()).sin();
    // The denominator ranges between 1 and (1-f)^2. Prolate ellipsoids
    // attain its minimum at the equator, rather than at a pole.
    let denominator_min = (1.0 - flattening).powi(2).min(1.0);
    cosine / denominator_min.powi(2) * (1.0 + 16.0 * f64::EPSILON)
}

/// Radius-independent normal-latitude surface-area distribution.
///
/// The oblate antiderivative is Snyder's authalic-latitude `q` (equation 3-12);
/// the prolate branch searches in an angular variable near the equator.
enum SurfaceAreaCdf {
    Sphere,
    Oblate {
        squared: f64,
        eccentricity: f64,
        normalizer: f64,
    },
    Prolate {
        axis_ratio: f64,
        eccentricity: f64,
        normalizer: f64,
        pole_angle: f64,
    },
}

impl SurfaceAreaCdf {
    #[expect(
        clippy::float_cmp,
        reason = "an exactly spherical ellipsoid has a direct uniform-sine distribution"
    )]
    fn new(flattening: f64) -> Self {
        let axis_ratio = 1.0 - flattening;
        if axis_ratio == 1.0 {
            Self::Sphere
        } else if axis_ratio < 1.0 {
            let squared = axis_ratio * axis_ratio;
            let eccentricity = ((1.0 - axis_ratio) * (1.0 + axis_ratio)).sqrt();
            let pole_integral = (eccentricity.ln_1p() - axis_ratio.ln()) / eccentricity;
            Self::Oblate {
                squared,
                eccentricity,
                normalizer: 1.0 + squared * pole_integral,
            }
        } else {
            let inverse = axis_ratio.recip();
            let eccentricity = axis_ratio * ((1.0 - inverse) * (1.0 + inverse)).sqrt();
            let pole_angle = eccentricity.atan();
            Self::Prolate {
                axis_ratio,
                eccentricity,
                normalizer: (eccentricity / axis_ratio) * inverse + pole_angle,
                pole_angle,
            }
        }
    }

    /// Invert one unit-uniform draw to sine of geodetic latitude.
    #[expect(
        clippy::float_cmp,
        reason = "exact endpoints and adjacent bisection bounds terminate the inversion"
    )]
    fn sample_sine(&self, unit: f64) -> f64 {
        let signed = 2.0 * unit - 1.0;
        let target = signed.abs();
        let mut high = match self {
            Self::Sphere => return signed,
            Self::Oblate { .. } => 1.0,
            Self::Prolate { pole_angle, .. } => *pole_angle,
        };
        if target == 0.0 || target == 1.0 {
            return signed;
        }
        let mut low = 0.0;
        // More than the mantissa width permits additional narrowing near an endpoint.
        for _ in 0..f64::MANTISSA_DIGITS + 11 {
            let middle = f64::midpoint(low, high);
            if middle == low || middle == high {
                break;
            }
            if self.fraction(middle) < target {
                low = middle;
            } else {
                high = middle;
            }
        }
        self.sine_latitude(f64::midpoint(low, high))
            .clamp(0.0, 1.0)
            .copysign(signed)
    }

    fn sine_latitude(&self, argument: f64) -> f64 {
        match *self {
            Self::Sphere | Self::Oblate { .. } => argument,
            Self::Prolate { eccentricity, .. } => argument.tan() / eccentricity,
        }
    }

    fn fraction(&self, argument: f64) -> f64 {
        match *self {
            Self::Sphere => argument,
            Self::Oblate {
                squared,
                eccentricity,
                normalizer,
            } => {
                let denominator =
                    (1.0 - argument) * (1.0 + argument) + squared * argument * argument;
                (argument * (squared / denominator)
                    + squared * (eccentricity * argument).atanh() / eccentricity)
                    / normalizer
            },
            Self::Prolate {
                axis_ratio,
                eccentricity,
                normalizer,
                ..
            } => {
                let tangent = argument.tan();
                let sine_latitude = (tangent / eccentricity).min(1.0);
                let horizontal = ((1.0 - sine_latitude) * (1.0 + sine_latitude)).sqrt();
                let denominator = horizontal.hypot(axis_ratio * sine_latitude);
                let inverse = denominator.recip();
                (tangent * inverse * inverse + argument) / normalizer
            },
        }
    }
}

fn sample_full_surface(
    metric: &crate::crs::GeodesicMetric,
    count: usize,
    seed: u64,
    logical_row: usize,
    domain: TopologyDomain,
) -> Result<PreparedSampling> {
    let mut state = seed;
    let distribution = SurfaceAreaCdf::new(metric.geodesic.f);
    let mut draws = Vec::with_capacity(count);
    for ordinal in 0..count {
        let longitude = 360.0 * uniform_f64(&mut state) - 180.0;
        let sine_latitude = distribution.sample_sine(uniform_f64(&mut state));
        let point = metric
            .frame
            .point_from_geodesic(Point::new_raw_xy(
                longitude,
                sine_latitude.asin().to_degrees(),
            ))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        draws.push(SampleDraw {
            draw_ordinal: ordinal,
            selected_element: 0,
            recipe: SampleRecipe::FullSurface {
                longitude,
                sine_latitude,
            },
            point,
        });
    }
    Ok(PreparedSampling::from_draws(
        logical_row,
        seed,
        domain,
        vec![SampleSupport::FullSurface],
        draws,
    ))
}

/// Whether all areal occurrences are Full and at least one is present.
///
/// Repeated Full members have the same normalized distribution. Lower-dimensional
/// members do not participate once an areal source exists.
fn has_only_full_area(shape: &Shape) -> Result<bool> {
    if !shape.has_full_polygon() {
        return Ok(false);
    }
    let mut only_full = true;
    crate::geometry::for_each_weighted_leaf(shape, |leaf, _weight| {
        match leaf {
            Shape::Polygon(polygon) => only_full &= polygon.is_full(),
            Shape::MultiPolygon(polygons) => {
                only_full &= polygons.iter().all(Polygon::is_full);
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => {},
            Shape::GeometryCollection(_) => {
                unreachable!("weighted leaf traversal descends into collections")
            },
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
        Ok(())
    })?;
    Ok(only_full)
}

/// Twice the exact gnomonic area of a seed face, before numeric weight scaling.
fn spherical_triangle_weight(
    vertices: &[[crate::geometry::ExactDyadic; 3]; 3],
    axes: CubeBasis,
    occurrence_weight: &crate::geometry::ExactDyadic,
) -> Result<crate::geometry::ExactRational> {
    use crate::geometry::ExactRational;

    let [[au, av, aw], [bu, bv, bw], [cu, cv, cw]] =
        vertices.each_ref().map(|ray| axes.project_exact(ray));
    let determinant = au
        .try_product(&bv.try_product(&cw)?.try_subtract(bw.try_product(&cv)?)?)?
        .try_subtract(av.try_product(&bu.try_product(&cw)?.try_subtract(bw.try_product(&cu)?)?)?)?
        .try_add(aw.try_product(&bu.try_product(&cv)?.try_subtract(bv.try_product(&cu)?)?)?)?
        .abs()
        .try_product(occurrence_weight)?;
    let denominator = aw.try_product(&bw)?.try_product(&cw)?;
    ExactRational::from_dyadic(determinant).try_quotient(&ExactRational::from_dyadic(denominator))
}

/// Place a gnomonic barycentric sample without rounding seed quotients first.
fn spherical_triangle_position(
    vertices: &[[crate::geometry::ExactDyadic; 3]; 3],
    axes: CubeBasis,
    weights: [f64; 3],
    frame: GeographicFrame,
) -> Result<(Point, [f64; 2])> {
    use crate::geometry::ExactDyadic;

    let [first, second, third] = vertices.each_ref().map(|ray| axes.project_exact(ray));
    let [first_weight, second_weight, third_weight] = weights;
    let [_, _, first_w] = &first;
    let [_, _, second_w] = &second;
    let [_, _, third_w] = &third;
    let first_coefficient = second_w
        .try_product(third_w)?
        .try_product(&ExactDyadic::from_f64(first_weight))?;
    let second_coefficient = third_w
        .try_product(first_w)?
        .try_product(&ExactDyadic::from_f64(second_weight))?;
    let third_coefficient = first_w
        .try_product(second_w)?
        .try_product(&ExactDyadic::from_f64(third_weight))?;
    let coordinate = |axis: usize| -> Result<ExactDyadic> {
        first
            .get(axis)
            .expect("a patch coordinate has three components")
            .try_product(&first_coefficient)?
            .try_add(
                second
                    .get(axis)
                    .expect("a patch coordinate has three components")
                    .try_product(&second_coefficient)?,
            )?
            .try_add(
                third
                    .get(axis)
                    .expect("a patch coordinate has three components")
                    .try_product(&third_coefficient)?,
            )
    };
    let denominator = coordinate(2)?;
    let projected = [
        crate::geometry::round_ratio(&coordinate(0)?, &denominator)?,
        crate::geometry::round_ratio(&coordinate(1)?, &denominator)?,
    ];
    let [u, v] = projected;
    let local = [u, v, 1.0];
    let ray = axes.to_world(local);
    let [x, y, z] = ray;
    let point = frame
        .point_from_geodesic(Point::new_raw_xy(
            y.atan2(x).to_degrees(),
            z.atan2(x.hypot(y)).to_degrees(),
        ))
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    Ok((point, projected))
}

/// One selected face and its occurrence-weighted gnomonic area.
struct SphericalSamplingFace {
    support: SampleSupport,
    weight: crate::geometry::ExactRational,
}

impl SphericalSamplingFace {
    /// Retain the nominated rays; round each placed point after barycentric evaluation.
    fn new(
        axes: CubeBasis,
        vertices: [[crate::geometry::ExactDyadic; 3]; 3],
        occurrence_weight: &crate::geometry::ExactDyadic,
    ) -> Result<Self> {
        let weight = spherical_triangle_weight(&vertices, axes, occurrence_weight)?;
        if weight.is_zero() {
            return Err(GeometryErrorKind::unrepresentable_output("sample_points"));
        }
        Ok(Self {
            support: SampleSupport::SphericalTriangle { axes, vertices },
            weight,
        })
    }
}

fn spherical_face_density(
    [x, y]: [f64; 2],
    axes: CubeBasis,
    axis_ratio: f64,
    denominator_scale: f64,
) -> f64 {
    let norm = (1.0 + x * x + y * y).sqrt();
    let ray = axes.to_world([x, y, 1.0]);
    let [_, _, z] = ray;
    let z = (z / norm).clamp(-1.0, 1.0);
    let horizontal = ((1.0 - z) * (1.0 + z)).sqrt();
    let denominator = horizontal.hypot(axis_ratio * z);
    let ratio = (denominator_scale / denominator).min(1.0);
    ratio.powi(4) / (norm * norm * norm)
}

/// Sample independent polygon occurrences from the existing spherical seed.
fn sample_spherical_regions(
    shape: &Shape,
    metric: &crate::crs::GeodesicMetric,
    count: usize,
    seed: u64,
    logical_row: usize,
) -> Result<Option<PreparedSampling>> {
    use crate::geometry::topology::OriginalCells;
    use crate::geometry::{ExactDyadic, ExactRational};

    let frame = metric.frame;
    let axis_ratio = 1.0 - metric.geodesic.f;
    let denominator_scale = axis_ratio.min(1.0);
    let mut faces = Vec::new();
    let mut append = |polygon: &Polygon, weight: &ExactDyadic| -> Result<()> {
        let source = Shape::Polygon(polygon.clone());
        let complex = OriginalCells::build_xy(&source, frame)?;
        let before = faces.len();
        super::super::delaunay::visit_spherical_region_triangles(&complex, |triangle| {
            faces.push(SphericalSamplingFace::new(
                triangle.axes,
                triangle.vertices,
                weight,
            )?);
            Ok(())
        })?;
        if faces.len() == before {
            let area = crate::geometry::normal_polygon_area(
                metric,
                polygon,
                frame,
                &mut crate::work::Unmetered,
            )?;
            if !area.is_zero() {
                return Err(GeometryErrorKind::unrepresentable_output("sample_points"));
            }
        }
        Ok(())
    };
    crate::geometry::for_each_weighted_leaf(shape, |leaf, weight| {
        match leaf {
            Shape::Polygon(polygon) => append(polygon, weight)?,
            Shape::MultiPolygon(polygons) => {
                for polygon in polygons.iter() {
                    append(polygon, weight)?;
                }
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => {},
            Shape::GeometryCollection(_) => unreachable!("weighted traversal visits leaves"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
        Ok(())
    })?;
    let mut maximum: Option<ExactRational> = None;
    for face in &faces {
        if match &maximum {
            Some(best) => face.weight.try_cmp(best)?.is_gt(),
            None => true,
        } {
            maximum = Some(face.weight.clone());
        }
    }
    let Some(maximum) = maximum else {
        return Ok(None);
    };
    let pieces = faces
        .iter()
        .map(|face| Ok((face, face.weight.try_quotient(&maximum)?.round()?)))
        .collect::<Result<Vec<_>>>()?;
    // Every proposal uses the same density bound, so rejected draws must
    // reselect the face. The omitted physical-radius and shape factors are
    // common to every member and cancel from the distribution.
    let draws = sample_weighted_filtered(
        count,
        seed,
        &pieces,
        |(_, weight)| *weight,
        |(face, _), state| {
            let SampleSupport::SphericalTriangle { axes, vertices, .. } = &face.support else {
                unreachable!("spherical area supports are seed triangles")
            };
            let spread = uniform_f64(state).sqrt();
            let blend = uniform_f64(state);
            let weights = [1.0 - spread, spread * (1.0 - blend), spread * blend];
            let (point, projected) = spherical_triangle_position(vertices, *axes, weights, frame)?;
            Ok((point, SampleRecipe::SphericalTriangle { projected }))
        },
        |(face, _), _, recipe, state| {
            let SampleSupport::SphericalTriangle { axes, .. } = &face.support else {
                unreachable!("spherical area supports are seed triangles")
            };
            let SampleRecipe::SphericalTriangle { projected } = recipe else {
                unreachable!("spherical triangle placement retains its projected position")
            };
            uniform_f64(state)
                < spherical_face_density(projected, *axes, axis_ratio, denominator_scale)
        },
    )?;
    drop(pieces);
    let supports = faces.into_iter().map(|face| face.support).collect();
    Ok(draws.map(|draws| {
        PreparedSampling::from_draws(
            logical_row,
            seed,
            TopologyDomain::Spherical(frame),
            supports,
            draws,
        )
    }))
}

fn physical_line_draws(
    metric: &crate::crs::GeodesicMetric,
    supports: &[SampleSupport],
    count: usize,
    seed: u64,
) -> Result<Option<Vec<SampleDraw>>> {
    let geodesic = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
    let pieces = supports
        .iter()
        .map(|support| {
            let SampleSupport::GeographicSegment { segment } = support else {
                unreachable!("physical line sampling retains geographic source edges")
            };
            let edge = crate::crs::ChartEdge::from_retained(
                segment.start,
                segment.end,
                metric.frame,
                segment.longitude,
            )?;
            let length = edge.unit_length_wide(&geodesic)?;
            Ok((segment, edge, length))
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(maximum) = pieces
        .iter()
        .map(|(_, _, length)| length)
        .max_by(|left, right| crate::geometry::ExactDyadic::cmp(left, right))
    else {
        return Ok(None);
    };
    if maximum.is_zero() {
        return Ok(None);
    }
    let weighted = pieces
        .iter()
        .map(|(segment, edge, length)| {
            let weight = crate::geometry::round_ratio(length, maximum)?;
            let length = crate::geometry::round_nonnegative_distance(length.clone())?;
            Ok((segment, edge, weight, length))
        })
        .collect::<Result<Vec<_>>>()?;
    sample_weighted(
        count,
        seed,
        &weighted,
        |piece| piece.2,
        |(segment, edge, _, length), state| {
            let fraction = uniform_f64(state);
            let distance = fraction * *length;
            let along = if length.is_normal() && distance.is_normal() {
                edge.locate_t(distance, *length, &geodesic)?.parameter()
            } else {
                edge.parameter_at_fraction(fraction, &geodesic)?
            };
            Ok((
                segment.sample(along, metric.frame)?,
                SampleRecipe::Segment { along },
            ))
        },
    )
}

/// Draw from literal coordinate-plane edges with physical arclength weights.
///
/// Radius cancels from the probabilities; a unit-radius measuring spheroid and
/// wide relative weights retain very small or large source extents.
fn physical_literal_line_draws(
    metric: &crate::crs::GeodesicMetric,
    supports: &[SampleSupport],
    count: usize,
    seed: u64,
) -> Result<Option<Vec<SampleDraw>>> {
    let geodesic = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
    let stations = supports
        .iter()
        .map(|support| {
            let SampleSupport::Segment { segment, .. } = support else {
                unreachable!("literal sampling retains coordinate-plane segments")
            };
            crate::crs::LiteralPathStations::new(
                &geodesic,
                metric.frame,
                Point::new_raw_xy(segment.start.x, segment.start.y),
                Point::new_raw_xy(segment.end.x, segment.end.y),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(maximum) = stations
        .iter()
        .map(LiteralPathStations::length)
        .max_by(|left, right| crate::geometry::ExactDyadic::cmp(left, right))
    else {
        return Ok(None);
    };
    if maximum.is_zero() {
        return Ok(None);
    }
    let pieces = stations
        .iter()
        .map(|station| {
            crate::geometry::round_ratio(station.length(), maximum).map(|weight| (station, weight))
        })
        .collect::<Result<Vec<_>>>()?;
    sample_weighted(
        count,
        seed,
        &pieces,
        |(_, weight)| *weight,
        |(station, _), state| {
            let parameter = station.parameter_at_fraction(uniform_f64(state))?;
            Ok((
                station.point_at_parameter(parameter),
                SampleRecipe::Segment { along: parameter },
            ))
        },
    )
}

/// Draw from retained normal arcs using their physical source arclength.
fn physical_normal_line_draws(
    metric: &crate::crs::GeodesicMetric,
    supports: &[SampleSupport],
    count: usize,
    seed: u64,
) -> Result<Option<Vec<SampleDraw>>> {
    let geodesic = geographiclib_rs::Geodesic::new(1.0, metric.geodesic.f);
    let surface = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, metric.frame);
    let arcs = supports
        .iter()
        .map(|support| {
            let SampleSupport::Segment { segment, .. } = support else {
                unreachable!("normal-arc sampling retains source segments")
            };
            let source = [
                Point::new_raw_xy(segment.start.x, segment.start.y),
                Point::new_raw_xy(segment.end.x, segment.end.y),
            ];
            let arc = crate::geographic::NormalArc::from_admitted(metric.frame, &source)?;
            let length = arc.as_ref().map_or_else(
                || Ok(crate::geometry::ExactDyadic::zero()),
                |arc| surface.normal_arc_length(arc),
            )?;
            Ok((arc, segment, length))
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(maximum) = arcs
        .iter()
        .map(|(_, _, length)| length)
        .max_by(|left, right| crate::geometry::ExactDyadic::cmp(left, right))
    else {
        return Ok(None);
    };
    if maximum.is_zero() {
        return Ok(None);
    }
    let pieces = arcs
        .iter()
        .map(|(arc, segment, length)| {
            crate::geometry::round_ratio(length, maximum)
                .map(|weight| (arc.as_ref(), *segment, weight))
        })
        .collect::<Result<Vec<_>>>()?;
    sample_weighted(
        count,
        seed,
        &pieces,
        |(_, _, weight)| *weight,
        |(arc, segment, _), state| {
            let arc = arc.expect("zero-length arcs have zero selection weight");
            let parameter = crate::crs::normal_arc_parameter_at_fraction(
                arc,
                &geodesic,
                metric.frame,
                uniform_f64(state),
            )?;
            Ok((
                arc.point_at_parameter(
                    metric.frame,
                    [
                        Point::new_raw_xy(segment.start.x, segment.start.y),
                        Point::new_raw_xy(segment.end.x, segment.end.y),
                    ],
                    parameter,
                )?,
                SampleRecipe::Segment { along: parameter },
            ))
        },
    )
}

#[expect(
    clippy::float_cmp,
    reason = "raw interpolation requires equal deltas; signed zero remains compatible"
)]
fn raw_delta_matches_retained(raw_delta: f64, retained_delta: f64) -> bool {
    raw_delta == retained_delta
}

fn geographic_sample_segments(
    shape: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> Result<Vec<SampleSupport>> {
    let mut segments = Vec::with_capacity(ShapeCountQuery::default().segments(shape)?);
    let mut component = 0_usize;
    shape.try_for_each_segment_chain(|chain| -> Result<()> {
        let mut points = chain.iter_coords();
        let Some(mut start) = points.next() else {
            return Ok(());
        };
        for (occurrence, end) in points.enumerate() {
            let connection = frame
                .longitude()
                .chart_connection(start.x, end.x)
                .map_err(|error| GeometryErrorKind::antimeridian_split_failed(error.to_string()))?;
            let longitude = connection.retained();
            let raw_delta = end.x - start.x;
            let retained_delta = longitude.delta_native(frame.longitude());
            let raw_compatible = raw_delta_matches_retained(raw_delta, retained_delta);
            segments.push(SampleSupport::GeographicSegment {
                segment: GeographicSampleSegment {
                    occurrence: SampleOccurrenceId {
                        component,
                        occurrence,
                    },
                    start,
                    end,
                    longitude,
                    delta_x: if raw_compatible {
                        raw_delta
                    } else {
                        retained_delta
                    },
                    delta_y: end.y - start.y,
                    raw_compatible,
                },
            });
            start = end;
        }
        component = component
            .checked_add(1)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        Ok(())
    })?;
    Ok(segments)
}

fn geographic_sample_requires_preparation(
    shape: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> Result<bool> {
    let axis = frame.longitude();
    let mut raw_compatible = true;
    shape.try_for_each_segment_chain(|chain| -> Result<()> {
        let mut points = chain.iter_coords();
        let Some(mut start) = points.next() else {
            return Ok(());
        };
        for end in points {
            let connection = axis
                .chart_connection(start.x, end.x)
                .map_err(|error| GeometryErrorKind::antimeridian_split_failed(error.to_string()))?;
            if !raw_delta_matches_retained(
                end.x - start.x,
                connection.retained().delta_native(axis),
            ) {
                raw_compatible = false;
                return Ok(());
            }
            start = end;
        }
        Ok(())
    })?;
    Ok(!raw_compatible || crate::geometry::crosses_antimeridian_in_frame(shape, frame))
}

fn sample_triangle_vertices(support: &SampleSupport) -> &[Point; 3] {
    let SampleSupport::AreaTriangle { vertices, .. } = support else {
        unreachable!("surface support contains only Earcut triangles")
    };
    vertices
}

fn prepare_geographic_sample_leaf(
    shape: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> Result<Shape> {
    if geographic_sample_requires_preparation(shape, frame)? {
        shape.force_2d()?.split_antimeridian_in_frame(frame)
    } else {
        Ok(shape.clone())
    }
}

fn geographic_areal_sample_support(
    shape: &Shape,
    frame: crate::geographic::GeographicFrame,
) -> Result<Shape> {
    match shape {
        Shape::Polygon(_) => prepare_geographic_sample_leaf(shape, frame),
        Shape::MultiPolygon(polygons) => {
            let mut members = Vec::with_capacity(polygons.member_count());
            for member in polygons.members_with_values() {
                match member {
                    MultiMember::Empty => members.push(MultiMember::Empty),
                    MultiMember::Value(polygon) => {
                        let polygon = Shape::Polygon(polygon.clone());
                        match prepare_geographic_sample_leaf(&polygon, frame)?.force_2d()? {
                            Shape::Polygon(polygon) => members.push(MultiMember::Value(polygon)),
                            Shape::MultiPolygon(split) => {
                                members.extend(split.members_with_values().map(
                                    |member| match member {
                                        MultiMember::Empty => MultiMember::Empty,
                                        MultiMember::Value(polygon) => {
                                            MultiMember::Value(polygon.clone())
                                        },
                                    },
                                ));
                            },
                            Shape::Point(_)
                            | Shape::MultiPoint(_)
                            | Shape::LineString(_)
                            | Shape::MultiLineString(_)
                            | Shape::GeometryCollection(_)
                            | Shape::Empty(..) => {
                                unreachable!("splitting areal support preserves surface dimension")
                            },
                            crate::geometry::Shape::Extended(extended) => {
                                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                                    "this operation",
                                    extended.kind(),
                                ));
                            },
                        }
                    },
                }
            }
            Ok(Shape::MultiPolygon(MultiPolygon::try_new(
                CoordinateAxes::XY,
                members,
            )?))
        },
        Shape::GeometryCollection(collection) => Ok(Shape::GeometryCollection(
            collection.try_map_members(|member| geographic_areal_sample_support(member, frame))?,
        )),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Empty(..) => Ok(shape.clone()),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", extended.kind()),
        ),
    }
}

impl Shape {
    /// `count` coordinate-uniform random points on this XY support, deterministic
    /// from `seed` (a splitmix64 stream). The sample space is the
    /// geometry's highest-dimension support — uniform over area (areal
    /// input: triangulate, area-weighted pick, square-root barycentric
    /// warp), along length (lineal input: length-weighted segment pick), or
    /// across point atoms (equal weight) — with the centroid rule's
    /// degenerate fallback: zero-area input samples its linework, zero
    /// length its vertices. Output points are XY (new locations have no
    /// meaningful Z/M); CRS rides at the surface layer. Geographic entry
    /// points prepare retained support before calling this coordinate sampler.
    /// An empty geometry samples nothing.
    pub fn sample_points(&self, count: usize, seed: u64) -> Result<Vec<Point>> {
        ExpansionBudget::check("sample_points", "count", count)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        self.sample_point_receipts_from_support(
            self,
            count,
            seed,
            0,
            TopologyDomain::Cartesian,
            self.topological_dimension(),
            None,
            None,
        )
        .map(PreparedSampling::into_points)
    }

    #[cfg(test)]
    pub(crate) fn sample_points_in_domain(
        &self,
        count: usize,
        seed: u64,
        domain: TopologyDomain,
    ) -> Result<Vec<Point>> {
        self.sample_point_receipts_in_domain(count, seed, 0, domain)
            .map(PreparedSampling::into_points)
    }

    #[cfg(test)]
    pub(crate) fn sample_point_receipts_in_domain(
        &self,
        count: usize,
        seed: u64,
        logical_row: usize,
        domain: TopologyDomain,
    ) -> Result<PreparedSampling> {
        ExpansionBudget::check("sample_points", "count", count)?;
        self.sample_point_receipts_in_metric(count, seed, logical_row, domain, None)
    }

    /// Prepare sampling with a metric resolved only for the first nonempty row.
    ///
    /// The caller retains `metric` for this operation. Geographic source
    /// admission precedes ellipsoid resolution, and zero-count or empty rows
    /// do not require a measuring surface.
    pub(crate) fn sample_point_receipts_in_model(
        &self,
        count: usize,
        seed: u64,
        logical_row: usize,
        domain: TopologyDomain,
        metric: &mut crate::geometry::SamplingMetric<'_>,
    ) -> Result<PreparedSampling> {
        ExpansionBudget::check("sample_points", "count", count)?;
        if count == 0 || self.is_empty() {
            return self.sample_point_receipts_in_metric(count, seed, logical_row, domain, None);
        }
        if let crate::crs::MetricModel::Geodesic { frame, .. } = metric.model() {
            if let TopologyDomain::Spherical(frame) = domain {
                ReinterpretationAdmission::Spherical(frame).row(self.into())?;
            } else {
                crate::crs::ensure_geographic_domain_in_frame(*frame, self)?;
            }
        }
        if self.point_set_only() {
            return self.sample_point_receipts_in_metric(count, seed, logical_row, domain, None);
        }
        let metric = match metric.resolve()? {
            crate::crs::ResolvedMetric::Geodesic(metric) => {
                metric.ensure_measuring_surface()?;
                Some(metric)
            },
            crate::crs::ResolvedMetric::Planar { .. } => None,
        };
        self.sample_point_receipts_in_metric(count, seed, logical_row, domain, metric)
    }

    fn sample_point_receipts_in_metric(
        &self,
        count: usize,
        seed: u64,
        logical_row: usize,
        domain: TopologyDomain,
        metric: Option<&crate::crs::GeodesicMetric>,
    ) -> Result<PreparedSampling> {
        if count == 0 {
            return Ok(PreparedSampling::empty(logical_row, seed, domain));
        }
        if domain.is_geographic()
            && let Some(metric) = metric
            && has_only_full_area(self)?
        {
            return sample_full_surface(metric, count, seed, logical_row, domain);
        }
        if let (TopologyDomain::Spherical(_), Some(metric)) = (domain, metric)
            && self.topological_dimension() >= Dimension::Surface
        {
            if let Some(prepared) =
                sample_spherical_regions(self, metric, count, seed, logical_row)?
            {
                return Ok(prepared);
            }
            // An empty selected area must not be retriangulated as planar area.
            return self.sample_point_receipts_from_support(
                self,
                count,
                seed,
                logical_row,
                domain,
                Dimension::Curve,
                None,
                Some(metric),
            );
        }
        let TopologyDomain::Chart(frame) = domain else {
            return self.sample_point_receipts_from_support(
                self,
                count,
                seed,
                logical_row,
                domain,
                self.topological_dimension(),
                None,
                metric,
            );
        };
        if self.topological_dimension() < Dimension::Curve {
            return self.sample_point_receipts_from_support(
                self,
                count,
                seed,
                logical_row,
                domain,
                self.topological_dimension(),
                None,
                metric,
            );
        }
        crate::geographic::ScalarGeographicView::try_new(frame, self)
            .map_err(|error| GeometryErrorKind::antimeridian_split_failed(error.to_string()))?;
        if metric.is_none() && !geographic_sample_requires_preparation(self, frame)? {
            return self.sample_point_receipts_from_support(
                self,
                count,
                seed,
                logical_row,
                domain,
                self.topological_dimension(),
                None,
                metric,
            );
        }
        let area_support = geographic_areal_sample_support(self, frame)?;
        let segments = geographic_sample_segments(self, frame)?;
        area_support.sample_point_receipts_from_support(
            self,
            count,
            seed,
            logical_row,
            domain,
            area_support.topological_dimension(),
            Some(segments),
            metric,
        )
    }

    fn sample_point_receipts_from_support(
        &self,
        point_source: &Self,
        count: usize,
        seed: u64,
        logical_row: usize,
        domain: TopologyDomain,
        max_dimension: Dimension,
        mut geographic_segments: Option<Vec<SampleSupport>>,
        metric: Option<&crate::crs::GeodesicMetric>,
    ) -> Result<PreparedSampling> {
        if max_dimension >= Dimension::Surface {
            let mut supports = Vec::new();
            collect_sample_triangles(self, &mut supports)?;
            // Every triangle uses one shared *per-axis* frame. Relative areas
            // retain the common `sx*sy` factor, while reciprocal spans remain
            // nonzero instead of collapsing to the lower-dimensional fallback.
            let frame = supports.first().and_then(|support| {
                let origin = *sample_triangle_vertices(support)
                    .first()
                    .expect("an area triangle has a first vertex");
                let extent_x = axis_extent(
                    supports.iter().flat_map(|support| {
                        sample_triangle_vertices(support)
                            .iter()
                            .map(|point| point.x)
                    }),
                    origin.x,
                )?;
                let extent_y = axis_extent(
                    supports.iter().flat_map(|support| {
                        sample_triangle_vertices(support)
                            .iter()
                            .map(|point| point.y)
                    }),
                    origin.y,
                )?;
                AxisFrame::from_origin_extents(origin, extent_x, extent_y)
            });
            let placed = sample_weighted_filtered(
                count,
                seed,
                &supports,
                |support| {
                    let Some(frame) = frame else {
                        return 0.0;
                    };
                    let [a, b, c] = sample_triangle_vertices(support);
                    let a = frame.frame_point(*a);
                    let b = frame.frame_point(*b);
                    let c = frame.frame_point(*c);
                    ((b.x - a.x) * (c.y - a.y) - (b.y - a.y) * (c.x - a.x)).abs()
                        * metric.map_or(1.0, |metric| {
                            area_density_bound(
                                metric.frame,
                                metric.geodesic.f,
                                sample_triangle_vertices(support),
                            )
                        })
                },
                |support, state| {
                    let [base, mid, apex] = sample_triangle_vertices(support);
                    // P = (1 - s) A + s (1 - t) B + s t C with s = sqrt(u):
                    // uniform over the triangle.
                    let spread = uniform_f64(state).sqrt();
                    let blend = uniform_f64(state);
                    let x =
                        (1.0 - spread) * base.x + spread * ((1.0 - blend) * mid.x + blend * apex.x);
                    let y =
                        (1.0 - spread) * base.y + spread * ((1.0 - blend) * mid.y + blend * apex.y);
                    Ok((Point::new(x, y)?, SampleRecipe::Triangle { spread, blend }))
                },
                |support, point, _, state| {
                    metric.is_none_or(|metric| {
                        uniform_f64(state)
                            * area_density_bound(
                                metric.frame,
                                metric.geodesic.f,
                                sample_triangle_vertices(support),
                            )
                            < area_density(metric.frame, metric.geodesic.f, point.y)
                    })
                },
            )?;
            if let Some(draws) = placed {
                return Ok(PreparedSampling::from_draws(
                    logical_row,
                    seed,
                    domain,
                    supports,
                    draws,
                ));
            }
        }
        if max_dimension >= Dimension::Curve {
            let placed = if let Some(supports) = geographic_segments.take() {
                let TopologyDomain::Chart(frame) = domain else {
                    unreachable!("retained sample segments require a geographic domain")
                };
                if let Some(metric) = metric {
                    physical_line_draws(metric, &supports, count, seed)?
                        .map(|draws| (supports, draws))
                } else {
                    let scale = weight_scale(supports.iter().fold(0.0_f64, |largest, support| {
                        let SampleSupport::GeographicSegment { segment } = support else {
                            unreachable!("geographic support contains retained segments")
                        };
                        [segment.start, segment.end]
                            .into_iter()
                            .flat_map(|point| [point.x.abs(), point.y.abs()])
                            .fold(largest, f64::max)
                    }));
                    sample_weighted(
                        count,
                        seed,
                        &supports,
                        |support| {
                            let SampleSupport::GeographicSegment { segment } = support else {
                                unreachable!("geographic support contains retained segments")
                            };
                            let dx = if segment.delta_x.is_finite() {
                                segment.delta_x * scale
                            } else {
                                retained_delta_scaled(
                                    segment.longitude.endpoints()[0].get(),
                                    segment.longitude.endpoints()[1].get(),
                                    frame.longitude().period(),
                                    segment.longitude.periods(),
                                    scale,
                                )
                            };
                            let dy = if segment.delta_y.is_finite() {
                                segment.delta_y * scale
                            } else {
                                segment.end.y * scale - segment.start.y * scale
                            };
                            (dx * dx + dy * dy).sqrt()
                        },
                        |support, state| {
                            let SampleSupport::GeographicSegment { segment } = support else {
                                unreachable!("geographic support contains retained segments")
                            };
                            let along = uniform_f64(state);
                            Ok((segment.sample(along, frame)?, SampleRecipe::Segment {
                                along,
                            }))
                        },
                    )?
                    .map(|draws| (supports, draws))
                }
            } else {
                let segment_count = ShapeCountQuery::default().segments(self)?;
                let mut segments: Vec<SampleSupport> = Vec::with_capacity(segment_count);
                let mut component = 0_usize;
                self.try_for_each_segment_chain(|chain| -> Result<()> {
                    for (occurrence, segment) in line_segments(chain).enumerate() {
                        segments.push(SampleSupport::Segment {
                            occurrence: SampleOccurrenceId {
                                component,
                                occurrence,
                            },
                            segment,
                        });
                    }
                    component = component
                        .checked_add(1)
                        .ok_or(crate::error::ResourceError::SizeOverflow)?;
                    Ok(())
                })?;
                if let Some(metric) = metric {
                    let draws = match domain {
                        TopologyDomain::Cartesian => {
                            physical_literal_line_draws(metric, &segments, count, seed)?
                        },
                        TopologyDomain::Spherical(_) => {
                            physical_normal_line_draws(metric, &segments, count, seed)?
                        },
                        TopologyDomain::Chart(_) => {
                            unreachable!("chart sampling retains geographic segments")
                        },
                    };
                    draws.map(|draws| (segments, draws))
                } else {
                    let scale = weight_scale(
                        segments
                            .iter()
                            .flat_map(|support| {
                                let SampleSupport::Segment { segment, .. } = support else {
                                    unreachable!("Cartesian support contains line segments")
                                };
                                [
                                    segment.start.x.abs(),
                                    segment.start.y.abs(),
                                    segment.end.x.abs(),
                                    segment.end.y.abs(),
                                ]
                            })
                            .fold(0.0_f64, f64::max),
                    );
                    sample_weighted(
                        count,
                        seed,
                        &segments,
                        |support| {
                            let SampleSupport::Segment { segment, .. } = support else {
                                unreachable!("Cartesian support contains line segments")
                            };
                            let delta = |start: f64, end: f64| {
                                let difference = end - start;
                                if difference.is_finite() {
                                    difference * scale
                                } else {
                                    end * scale - start * scale
                                }
                            };
                            let dx = delta(segment.start.x, segment.end.x);
                            let dy = delta(segment.start.y, segment.end.y);
                            (dx * dx + dy * dy).sqrt()
                        },
                        |support, state| {
                            let SampleSupport::Segment { segment, .. } = support else {
                                unreachable!("Cartesian support contains line segments")
                            };
                            let along = uniform_f64(state);
                            let x = (1.0 - along) * segment.start.x + along * segment.end.x;
                            let y = (1.0 - along) * segment.start.y + along * segment.end.y;
                            Ok((Point::new(x, y)?, SampleRecipe::Segment { along }))
                        },
                    )?
                    .map(|draws| (segments, draws))
                }
            };
            if let Some((supports, draws)) = placed {
                return Ok(PreparedSampling::from_draws(
                    logical_row,
                    seed,
                    domain,
                    supports,
                    draws,
                ));
            }
        }
        let atom_count = ShapeCountQuery::default().coordinates(point_source)?;
        let mut supports = Vec::with_capacity(atom_count);
        collect_sample_atoms(point_source, &mut supports)?;
        let draws = sample_weighted(
            count,
            seed,
            &supports,
            |_| 1.0,
            |support, _| {
                let SampleSupport::PointAtom { point, .. } = support else {
                    unreachable!("atomic support contains points")
                };
                Ok((Point::new(point.x, point.y)?, SampleRecipe::Atom))
            },
        )?;
        Ok(draws.map_or_else(
            || PreparedSampling::empty(logical_row, seed, domain),
            |draws| PreparedSampling::from_draws(logical_row, seed, domain, supports, draws),
        ))
    }
}

#[cfg(test)]
#[path = "sample_tests.rs"]
mod geographic_sample_tests;
