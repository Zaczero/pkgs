//! Complete source-coordinate covers for retained original curve intervals.
//!
//! These bounds describe the original sampler, including its native arithmetic
//! and literal endpoint spellings. They do not execute or admit a coordinate map.

use super::{SourceCurve, SourceCurveGeometry};
use crate::error::Result;
use crate::geographic::retained_exact::sites::retained_source_sheet_site;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ChartMetric, ExactRational, Point};

impl<'metric, M: ChartMetric + 'metric> SourceCurve<'_, 'metric, M> {
    /// Cover all source XY samples on one directed parameter interval.
    ///
    /// Chart interiors follow the retained source sheet. Literal endpoint
    /// aliases are separate boxes, so a single alias cannot widen an otherwise
    /// short interval by a whole period. Spherical intervals use the unchanged
    /// NormalArc's complete phase and local/nonlocal source-positioning models.
    #[expect(
        clippy::float_cmp,
        reason = "original endpoints and constant source ordinates have exact identities"
    )]
    pub(crate) fn coordinate_bounds(
        &self,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Vec<Bounds>>> {
        let parameter = parameter_interval(parameters)?;
        let mut latitude = interpolate_range(self.source.map(|point| point.y), parameter);
        let longitude = match &self.curve {
            SourceCurveGeometry::Point => {
                return Ok(Some(vec![point_bounds(self.source[0])]));
            },
            SourceCurveGeometry::Planar => {
                interpolate_range(self.source.map(|point| point.x), parameter)
            },
            SourceCurveGeometry::Chart(edge) => {
                latitude = interpolate_range(
                    self.source.map(|point| {
                        crate::geographic::Latitude::from_admitted(edge.frame(), point.y).get()
                    }),
                    parameter,
                );
                let retained = edge.retained_displacement();
                if self.source[0].x == self.source[1].x && retained.periods() == 0 {
                    Interval::exact(self.source[0].x)
                } else {
                    let at = |parameter| {
                        retained_source_sheet_site(
                            self.source[0].x,
                            retained,
                            edge.frame().longitude(),
                            parameter,
                        )
                    };
                    // This owner evaluates one exact affine retained lift and
                    // rounds once, so its endpoint range covers the interior.
                    let first = at(parameter.lower())?;
                    let last = at(parameter.upper())?;
                    Interval::from_bounds(first.min(last), first.max(last))
                }
            },
            SourceCurveGeometry::Spherical {
                frame,
                arc: Some(arc),
            } => {
                return arc.source_coordinate_cover(*frame, self.source, parameter);
            },
            SourceCurveGeometry::Spherical { arc: None, .. } => {
                let mut points = vec![point_bounds(self.source[0])];
                if parameter.upper() == 1.0 {
                    points.push(point_bounds(self.source[1]));
                }
                return Ok(Some(points));
            },
        };
        let Some(interior) = finite_box([longitude, latitude]) else {
            return Ok(None);
        };
        let mut boxes = Vec::with_capacity(3);
        boxes.push(interior);
        if matches!(&self.curve, SourceCurveGeometry::Chart(_)) {
            if parameter.lower() == 0.0 {
                boxes.push(point_bounds(self.source[0]));
            }
            if parameter.upper() == 1.0 {
                boxes.push(point_bounds(self.source[1]));
            }
        }
        Ok(Some(boxes))
    }
}

/// Outward unit-parameter conversion for owners whose native arithmetic is scalar.
///
/// A small exact subinterval can remain coarse at native resolution; nearest
/// rounding must not make its complete source cover omit a genuine event.
pub(in crate::geometry) fn parameter_interval(parameters: [&ExactRational; 2]) -> Result<Interval> {
    let a = parameters[0].outward_bounds()?;
    let b = parameters[1].outward_bounds()?;
    Ok(Interval::from_bounds(
        a.0.min(b.0).max(0.0),
        a.1.max(b.1).min(1.0),
    ))
}

/// Enclose both the native convex evaluation and its real affine value.
#[expect(
    clippy::float_cmp,
    reason = "a constant original coordinate bypasses interpolation arithmetic"
)]
fn interpolate_range([start, end]: [f64; 2], parameter: Interval) -> Interval {
    if start == end {
        return Interval::exact(start);
    }
    convex_coordinate_range([start, end].map(Interval::exact), parameter)
}

/// Enclose a source convex sampler with correlated complementary weights.
///
/// Endpoint evaluations enclose the real affine interval; a separate native
/// arithmetic allowance retains complement/product/add rounding throughout it.
/// Intersecting with the direct arithmetic and complete convex hull removes
/// fictitious motion from independent complementary weights without narrowing
/// genuine source samples. Callers supply a unit parameter interval.
pub(in crate::geometry) fn convex_coordinate_range(
    [start, end]: [Interval; 2],
    parameter: Interval,
) -> Interval {
    let complement = Interval::exact(1.0).sub(parameter);
    let complement =
        Interval::from_bounds(complement.lower().max(0.0), complement.upper().min(1.0));
    let direct = start.mul(complement).add(end.mul(parameter));
    let magnitude = start.abs_upper().max(end.abs_upper());
    if !magnitude.is_finite() {
        return direct;
    }
    let at = |fraction| {
        let fraction = Interval::exact(fraction);
        let complement = Interval::exact(1.0).sub(fraction);
        let complement =
            Interval::from_bounds(complement.lower().max(0.0), complement.upper().min(1.0));
        start.mul(complement).add(end.mul(fraction))
    };
    let [first, last] = [at(parameter.lower()), at(parameter.upper())];
    // Four native operations have total absolute roundoff below four epsilons
    // of the endpoint magnitude, plus four gradual-underflow quanta. This is
    // sampler arithmetic uncertainty, independent of a caller's quality goal.
    let roundoff = Interval::exact(magnitude)
        .mul(Interval::exact(f64::EPSILON))
        .mul(Interval::exact(4.0))
        .add(Interval::exact(f64::from_bits(4)))
        .upper();
    let affine = Interval::from_bounds(
        first.lower().min(last.lower()),
        first.upper().max(last.upper()),
    )
    .add(Interval::from_bounds(-roundoff, roundoff));
    let mut lower = start.lower().min(end.lower());
    let mut upper = start.upper().max(end.upper());
    for _ in 0..4 {
        lower = lower.next_down();
        upper = upper.next_up();
    }
    Interval::from_bounds(
        direct.lower().max(affine.lower()).max(lower),
        direct.upper().min(affine.upper()).min(upper),
    )
}

const fn point_bounds(point: Point) -> Bounds {
    Bounds::new_raw(point.x, point.y, point.x, point.y)
}

/// Retain a finite coordinate enclosure; unbounded arithmetic stays unavailable.
pub(in crate::geometry) fn finite_box(coordinates: [Interval; 2]) -> Option<Bounds> {
    coordinates
        .iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
        .then(|| {
            Bounds::new_raw(
                coordinates[0].lower(),
                coordinates[1].lower(),
                coordinates[0].upper(),
                coordinates[1].upper(),
            )
        })
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geometry::{SourceArcContext, TopologyDomain};

    #[rstest::rstest]
    #[case::meridian([-86.8, 32.05], [-86.8, 32.2])]
    #[case::parallel([-86.8, 32.05], [-86.6, 32.05])]
    #[case::reversed([-86.6, 32.2], [-86.8, 32.05])]
    fn planar_field_cover_retains_the_whole_local_source_carrier(
        #[case] first: [f64; 2],
        #[case] last: [f64; 2],
    ) {
        let curve = SourceCurve::<GeodesicMetric>::new(
            [first, last].map(|[x, y]| Point::new_raw_xy(x, y)),
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let covers = curve
            .coordinate_bounds([&ExactRational::zero(), &ExactRational::one()])
            .unwrap()
            .unwrap();
        let [cover] = covers.as_slice() else {
            panic!("one Cartesian field carrier needs one complete input box");
        };
        assert!(
            cover.minx() > -87.0 && cover.maxx() < -86.0,
            "complementary weights cannot invent another longitude region"
        );
        assert!(
            cover.miny() > 32.0 && cover.maxy() < 33.0,
            "the actual local field does not visit latitude zero or sixty-four"
        );
        for parameter in [0.0, 0.125, 0.5, 0.875, 1.0] {
            let native = curve.sample_xy(parameter).unwrap();
            let exact = curve
                .sample_exact_xy(&ExactRational::from_f64(parameter))
                .unwrap();
            for point in [
                [native.x, native.y],
                exact.map(|value| value.round().unwrap()),
            ] {
                assert!(cover.minx() <= point[0] && point[0] <= cover.maxx());
                assert!(cover.miny() <= point[1] && point[1] <= cover.maxy());
            }
        }
    }

    #[test]
    fn spherical_subinterval_cover_contains_the_bowed_interior_and_shrinks() {
        let curve = SourceCurve::<GeodesicMetric>::new(
            [
                Point::new_raw_xy(-30.0, 45.0),
                Point::new_raw_xy(30.0, 45.0),
            ],
            SourceArcContext::new(
                TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
                None,
            ),
        )
        .unwrap();
        let cover = |low, high| {
            curve
                .coordinate_bounds([
                    &ExactRational::from_f64(low),
                    &ExactRational::from_f64(high),
                ])
                .unwrap()
                .expect("the retained angular sampler has a complete finite cover")
        };
        let wide = cover(0.25, 0.75);
        let narrow = cover(0.49, 0.51);
        let bounds = |boxes: &[Bounds]| {
            boxes.iter().fold(
                [
                    f64::INFINITY,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::NEG_INFINITY,
                ],
                |[west, south, east, north], bounds| {
                    [
                        west.min(bounds.minx()),
                        south.min(bounds.miny()),
                        east.max(bounds.maxx()),
                        north.max(bounds.maxy()),
                    ]
                },
            )
        };
        let [west, south, east, north] = bounds(&narrow);
        let [wide_west, _, wide_east, _] = bounds(&wide);
        assert!(east - west < (wide_east - wide_west) * 0.1);
        // Equal-latitude endpoints bow north on the minor great circle. An
        // endpoint-only coordinate box misses this independently known vertex.
        let vertex = (45.0_f64.to_radians().tan() / 30.0_f64.to_radians().cos())
            .atan()
            .to_degrees();
        assert!(vertex > 45.0);
        assert!(south <= vertex && vertex <= north);
        for parameter in [0.49, 0.495, 0.5, 0.505, 0.51] {
            let point = curve.sample_xy(parameter).unwrap();
            assert!(west <= point.x && point.x <= east);
            assert!(south <= point.y && point.y <= north);
        }
    }

    #[test]
    fn spherical_cover_keeps_seam_and_literal_endpoint_aliases_separate() {
        let curve = SourceCurve::<GeodesicMetric>::new(
            [
                Point::new_raw_xy(530.0, 10.0),
                Point::new_raw_xy(-170.0, 10.0),
            ],
            SourceArcContext::new(
                TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
                None,
            ),
        )
        .unwrap();
        let boxes = curve
            .coordinate_bounds([&ExactRational::zero(), &ExactRational::one()])
            .unwrap()
            .expect("a complete spherical alias cover");
        let contains = |point: Point| {
            boxes.iter().any(|bounds| {
                bounds.minx() <= point.x
                    && point.x <= bounds.maxx()
                    && bounds.miny() <= point.y
                    && point.y <= bounds.maxy()
            })
        };
        assert!(contains(Point::new_raw_xy(530.0, 10.0)));
        assert!(contains(Point::new_raw_xy(-170.0, 10.0)));
        for parameter in [0.25, 0.5, 0.75] {
            assert!(contains(curve.sample_xy(parameter).unwrap()));
        }
        assert!(
            !contains(Point::new_raw_xy(0.0, 10.0)),
            "a seam or a literal alias does not fill the intervening longitude gap"
        );
    }

    #[rstest::rstest]
    #[case::first_endpoint(false, 0.0, 0.0)]
    #[case::first_tiny_interval(false, 0.0, f64::from_bits(1))]
    #[case::last_endpoint(true, 1.0, 1.0)]
    #[case::last_tiny_interval(true,1.0_f64.next_down(),1.0)]
    fn spherical_endpoint_caps_normalize_aliases_before_seam_splitting(
        #[case] reverse: bool,
        #[case] lower: f64,
        #[case] upper: f64,
    ) {
        let mut points = [
            Point::new_raw_xy(530.0, 10.0),
            Point::new_raw_xy(-170.0, 10.0),
        ];
        if reverse {
            points.reverse();
        }
        let curve = SourceCurve::<GeodesicMetric>::new(
            points,
            SourceArcContext::new(
                TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
                None,
            ),
        )
        .unwrap();
        let boxes = curve
            .coordinate_bounds([
                &ExactRational::from_f64(lower),
                &ExactRational::from_f64(upper),
            ])
            .unwrap()
            .expect("the endpoint and tiny interval have a finite source cover");
        let contains = |point: Point| {
            boxes.iter().any(|bounds| {
                bounds.minx() <= point.x
                    && point.x <= bounds.maxx()
                    && bounds.miny() <= point.y
                    && point.y <= bounds.maxy()
            })
        };
        assert!(
            boxes
                .iter()
                .all(|bounds| { bounds.minx() <= bounds.maxx() && bounds.miny() <= bounds.maxy() }),
            "periodic alias reduction cannot emit reversed cap boxes"
        );
        assert!(
            contains(Point::new_raw_xy(530.0, 10.0)),
            "the genuine endpoint keeps its literal spelling"
        );
        assert!(
            contains(Point::new_raw_xy(170.0, 10.0)),
            "the ordinary interior cap uses the canonical physical endpoint"
        );
        assert!(
            !boxes
                .iter()
                .any(|bounds| bounds.minx() <= 0.0 && 0.0 <= bounds.maxx()),
            "a seam-local endpoint does not occupy the intervening longitude gap"
        );
        for parameter in [lower, upper] {
            assert!(contains(curve.sample_xy(parameter).unwrap()));
        }
    }

    #[rstest::rstest]
    #[case::pole(90.0)]
    #[case::adjacent_pole(90.0_f64.next_up())]
    fn spherical_endpoint_cap_retains_pole_longitude_and_literal_spelling(#[case] latitude: f64) {
        let curve = SourceCurve::<GeodesicMetric>::new(
            [
                Point::new_raw_xy(530.0, latitude),
                Point::new_raw_xy(-170.0, 80.0),
            ],
            SourceArcContext::new(
                TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
                None,
            ),
        )
        .unwrap();
        let boxes = curve
            .coordinate_bounds([
                &ExactRational::zero(),
                &ExactRational::from_f64(f64::from_bits(1)),
            ])
            .unwrap()
            .unwrap();
        assert!(
            boxes
                .iter()
                .all(|bounds| { bounds.minx() <= bounds.maxx() && bounds.miny() <= bounds.maxy() })
        );
        for point in [
            Point::new_raw_xy(530.0, latitude),
            Point::new_raw_xy(0.0, 90.0),
            Point::new_raw_xy(-170.0, 90.0),
        ] {
            assert!(
                boxes.iter().any(|bounds| {
                    bounds.minx() <= point.x
                        && point.x <= bounds.maxx()
                        && bounds.miny() <= point.y
                        && point.y <= bounds.maxy()
                }),
                "a pole retains its full physical longitude support and literal endpoint"
            );
        }
    }

    #[test]
    fn retained_chart_endpoint_alias_does_not_fill_the_longitude_gap() -> Result<()> {
        let curve = SourceCurve::<GeodesicMetric>::new(
            [
                Point::new_raw_xy(170.0, 10.0),
                Point::new_raw_xy(-170.0, 20.0),
            ],
            SourceArcContext::new(
                TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
                None,
            ),
        )
        .unwrap();
        let boxes = curve
            .coordinate_bounds([&ExactRational::from_f64(0.5), &ExactRational::one()])?
            .expect("a retained Chart interval");
        let covers = |x, y| {
            boxes.iter().any(|bounds| {
                bounds.minx() <= x && x <= bounds.maxx() && bounds.miny() <= y && y <= bounds.maxy()
            })
        };
        assert!(covers(185.0, 17.5));
        assert!(covers(-170.0, 20.0));
        assert!(
            !covers(0.0, 17.5),
            "the endpoint alias is not an intervening source path"
        );
        Ok(())
    }
}
