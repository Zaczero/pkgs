use super::{area_density, area_density_bound, geographic_sample_segments};
use crate::geographic::GeographicFrame;
use crate::geographic::cube_basis::{CubeBasis, SignedAxis};
use crate::geometry::tessellation::{
    GeographicSampleSegment, PreparedSampling, SampleRecipe, SampleSupport, sample_weighted,
};
use crate::geometry::{
    CoordSeq, CoordinateAxes, LineSeq, MultiLineString, MultiMember, MultiPolygon, Point, Polygon,
    Ring, Shape, TopologyDomain, row_sample_seed,
};

fn line_seq(points: &[(f64, f64)]) -> LineSeq {
    let points = points
        .iter()
        .map(|&(x, y)| Point::new(x, y).unwrap())
        .collect::<Vec<_>>();
    LineSeq::try_new(CoordSeq::try_from_points(&points).unwrap()).unwrap()
}

fn line(points: &[(f64, f64)]) -> Shape {
    Shape::LineString(line_seq(points))
}

fn polygon(points: &[(f64, f64)]) -> Polygon {
    let (xs, ys): (Vec<_>, Vec<_>) = points.iter().copied().unzip();
    Polygon::new(
        Ring::closed_coordseq(CoordSeq::try_from_vecs(xs, ys, None, None).unwrap()).unwrap(),
        Vec::new(),
    )
}

#[test]
fn exact_sampling_support_does_not_depend_on_rounded_endpoint_area() {
    use crate::geometry::ExactDyadic;

    const BASIS: CubeBasis = CubeBasis::new(SignedAxis::X, SignedAxis::Y, SignedAxis::Z);
    let half = ExactDyadic::from_f64(0.5);
    let narrow = half
        .clone()
        .try_add(ExactDyadic::from_f64(f64::EPSILON / 16.0))
        .unwrap();
    let vertices = [
        [
            half.clone(),
            ExactDyadic::from_f64(-0.5),
            ExactDyadic::one(),
        ],
        [narrow, ExactDyadic::zero(), ExactDyadic::one()],
        [half, ExactDyadic::from_f64(0.5), ExactDyadic::one()],
    ];
    let rounded = vertices.each_ref().map(|[u, v, w]| {
        [
            crate::geometry::round_ratio(u, w).unwrap(),
            crate::geometry::round_ratio(v, w).unwrap(),
            1.0,
        ]
        .map(ExactDyadic::from_f64)
    });
    assert!(
        super::spherical_triangle_weight(&rounded, BASIS, &ExactDyadic::one())
            .unwrap()
            .is_zero(),
        "rounded endpoints are collinear in this control",
    );
    let face = super::SphericalSamplingFace::new(BASIS, vertices, &ExactDyadic::one()).unwrap();
    assert!(!face.weight.is_zero());
    let SampleSupport::SphericalTriangle { axes, vertices } = &face.support else {
        panic!("exact support remains a spherical triangle");
    };
    let (point, projected) = super::spherical_triangle_position(
        vertices,
        *axes,
        [0.25, 0.5, 0.25],
        GeographicFrame::crs84(),
    )
    .unwrap();
    assert_eq!(projected[0], 0.5);
    assert_eq!(projected[1], 0.0);
    assert!(point.x.is_finite() && point.y.is_finite());
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical construction and CRS metrics"
)]
fn spherical_sampling_keeps_exact_support_and_approximates_its_original_triangle() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let source = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            polygon(&[(0.0, 0.0), (10.0, 0.0), (0.0, 80.0), (0.0, 0.0)])
                .shell()
                .unwrap()
                .clone(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ));
    let prepared = super::sample_spherical_regions(&source, &metric, 32, 17, 0)
        .unwrap()
        .unwrap();
    assert_eq!(prepared.draws.len(), 32);
    assert!(!prepared.support_elements.is_empty());
    let (sin_east, cos_east) = 10.0_f64.to_radians().sin_cos();
    let (sin_north, cos_north) = 80.0_f64.to_radians().sin_cos();
    // Unit-direction half-plane residuals allow ordinary point/trigonometric
    // evaluation error. They do not demand exact incidence after publication.
    let tolerance = 32.0 * f64::EPSILON;
    for draw in &prepared.draws {
        let (sin_lon, cos_lon) = draw.point.x.to_radians().sin_cos();
        let (sin_lat, cos_lat) = draw.point.y.to_radians().sin_cos();
        let [x, y, z] = [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat];
        assert!(
            y >= -tolerance,
            "the zero meridian bounds the source triangle"
        );
        assert!(z >= -tolerance, "the equator bounds the source triangle");
        let upper = sin_east * sin_north * x - cos_east * sin_north * y - sin_east * cos_north * z;
        assert!(
            upper >= -tolerance,
            "the authored oblique side bounds the source triangle"
        );
        assert!(matches!(
            draw.recipe,
            SampleRecipe::SphericalTriangle { .. }
        ));
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical construction and CRS metrics"
)]
fn mixed_full_sampling_keeps_the_independent_partial_occurrence() {
    use crate::geometry::ExactDyadic;
    use crate::geometry::space::DirectedRegionAdmission;
    let metric = crate::crs::GeodesicMetric::from_model(
        &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
    )
    .unwrap();
    let partial = Shape::Polygon(polygon(&[
        (12.0, 23.0),
        (14.0, 23.0),
        (13.0, 25.0),
        (12.0, 23.0),
    ]));
    let partial = DirectedRegionAdmission::default().admit(&partial).unwrap();
    let source =
        Shape::geometry_collection(vec![Shape::Polygon(Polygon::full()), partial]).unwrap();
    let prepared = super::sample_spherical_regions(&source, &metric, 8, 29, 0)
        .unwrap()
        .unwrap();
    // Full contributes a square of area four in each of the six cube charts.
    // The independent triangle lies wholly in the positive-X chart. Compare
    // its contribution in projected area, without requiring any particular
    // homogeneous scaling or binary64 spelling of the seed rays.
    let [a, b, c] = [(12.0, 23.0), (14.0, 23.0), (13.0, 25.0)].map(|(lon, lat)| {
        let (sin_lon, cos_lon) = f64::to_radians(lon).sin_cos();
        [sin_lon / cos_lon, f64::to_radians(lat).tan() / cos_lon]
    });
    let expected = (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0]);
    let twice_area: f64 = prepared
        .support_elements
        .iter()
        .map(|support| {
            let SampleSupport::SphericalTriangle { axes, vertices } = support else {
                panic!("spherical area draws use triangle supports");
            };
            super::spherical_triangle_weight(vertices, *axes, &ExactDyadic::from_f64(1.0))
                .unwrap()
                .round()
                .unwrap()
        })
        .sum();
    assert!((twice_area - 48.0 - expected).abs() < 1e-12);
    assert_eq!(prepared.draws.len(), 8);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native angular-unit conversion")]
fn prolate_area_sampling_envelope_dominates_equatorial_density() {
    let frame = GeographicFrame::crs84();
    let flattening = -0.01;
    let triangle = [
        Point::new(0.0, 0.0).unwrap(),
        Point::new(1.0, 0.0).unwrap(),
        Point::new(0.0, 80.0).unwrap(),
    ];
    let bound = area_density_bound(frame, flattening, &triangle);
    assert!(bound >= 1.0);
    for latitude in [0.0, 15.0, 45.0, 80.0] {
        assert!(bound >= area_density(frame, flattening, latitude));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn flattened_ellipsoid_sampling_keeps_the_polar_density_bounded() {
    let model =
        crate::crs::metric_model(Some("+proj=longlat +a=6371000 +rf=50 +type=crs")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    assert_eq!(metric.geodesic.f, 0.02);
    let latitude = 90.0_f64.next_down();
    let triangle = [
        Point::new(0.0, latitude).unwrap(),
        Point::new(1.0, latitude).unwrap(),
        Point::new(0.0, 90.0).unwrap(),
    ];
    let density = area_density(metric.frame, metric.geodesic.f, latitude);
    assert!(density.is_finite());
    assert!(density > 0.0);
    // Reference at colatitude 2^-46 degrees and flattening 1/50.
    approx::assert_relative_eq!(
        density,
        2.689_015_244_225_647e-16,
        max_relative = 8.0 * f64::EPSILON,
    );
    assert!(area_density_bound(metric.frame, metric.geodesic.f, &triangle) >= density);
}

fn xy_bits(points: &[Point]) -> Vec<(u64, u64)> {
    points
        .iter()
        .map(|point| (point.x.to_bits(), point.y.to_bits()))
        .collect()
}

fn retained_segment(support: &SampleSupport) -> GeographicSampleSegment {
    let SampleSupport::GeographicSegment { segment } = support else {
        panic!("retained geographic segment support")
    };
    *segment
}

#[test]
fn retained_line_midpoint_is_the_antimeridian() {
    let frame = GeographicFrame::crs84();
    let source = line(&[(170.0, 0.0), (-170.0, 0.0)]);
    let segments = geographic_sample_segments(&source, frame).unwrap();

    assert_eq!(segments.len(), 1);
    let midpoint = retained_segment(segments.first().expect("one retained segment"))
        .sample(0.5, frame)
        .unwrap();
    assert_eq!(midpoint.x.abs(), 180.0);
    assert_eq!(midpoint.y, 0.0);

    let support = segments;
    let draws = sample_weighted(
        1,
        1,
        &support,
        |_| 1.0,
        |support, _| {
            let segment = retained_segment(support);
            let along = 0.5;
            Ok((segment.sample(along, frame)?, SampleRecipe::Segment {
                along,
            }))
        },
    )
    .unwrap()
    .unwrap();
    let product = PreparedSampling::from_draws(4, 1, TopologyDomain::Chart(frame), support, draws);
    assert_eq!(product.logical_row, 4);
    assert_eq!(product.resolved_seed, 1);
    assert_eq!(product.domain, TopologyDomain::Chart(frame));
    let [draw] = product.draws.as_slice() else {
        panic!("one midpoint draw")
    };
    assert_eq!(draw.draw_ordinal, 0);
    assert_eq!(draw.selected_element, 0);
    let segment = retained_segment(
        product
            .support_elements
            .get(draw.selected_element)
            .expect("draw selects a prepared support element"),
    );
    assert_eq!(segment.occurrence.component, 0);
    assert_eq!(segment.occurrence.occurrence, 0);
    assert_eq!(segment.longitude.delta_native(frame.longitude()), 20.0);
    assert_eq!(draw.recipe, SampleRecipe::Segment { along: 0.5 });
    assert_eq!(draw.point.x.abs(), 180.0);
    assert_eq!(draw.point.y, 0.0);
}

#[test]
fn line_receipt_keeps_selected_segment_and_along_parameter() {
    let source = line(&[(0.0, 0.0), (1.0, 0.0), (2.0, 0.0)]);
    let product = source
        .sample_point_receipts_in_domain(1, 1, 12, TopologyDomain::Cartesian)
        .unwrap();
    let [draw] = product.draws.as_slice() else {
        panic!("one line sample")
    };

    assert_eq!(product.logical_row, 12);
    assert_eq!(product.resolved_seed, 1);
    assert_eq!(draw.draw_ordinal, 0);
    assert_eq!(draw.selected_element, 1);
    let SampleSupport::Segment {
        occurrence,
        segment,
    } = *product
        .support_elements
        .get(draw.selected_element)
        .expect("draw selects a prepared support element")
    else {
        panic!("Cartesian segment receipt")
    };
    assert_eq!(occurrence.component, 0);
    assert_eq!(occurrence.occurrence, 1);
    assert_eq!((segment.start.x, segment.start.y), (1.0, 0.0));
    assert_eq!((segment.end.x, segment.end.y), (2.0, 0.0));
    assert_eq!(draw.recipe, SampleRecipe::Segment {
        along: 0.745_781_757_262_701_1,
    });
    assert_eq!(draw.point.x, 1.745_781_757_262_701);
    assert_eq!(draw.point.y, 0.0);
}

#[test]
fn coincident_atom_draws_keep_each_selected_occurrence() {
    let point = Point::new(3.0, 4.0).unwrap();
    let source = Shape::multi_point(
        CoordinateAxes::XY,
        CoordSeq::try_from_points(&[point, point, point]).unwrap(),
    );
    let product = source
        .sample_point_receipts_in_domain(2, 1, 5, TopologyDomain::Cartesian)
        .unwrap();

    assert_eq!(product.logical_row, 5);
    assert_eq!(product.resolved_seed, 1);
    assert_eq!(product.support_elements.len(), 3);
    assert_eq!(product.draws.len(), 2);
    for (draw_ordinal, draw) in product.draws.iter().enumerate() {
        assert_eq!(draw.draw_ordinal, draw_ordinal);
        assert_eq!(draw.point, point);
        assert_eq!(draw.recipe, SampleRecipe::Atom);
        let SampleSupport::PointAtom {
            occurrence,
            point: support,
        } = *product
            .support_elements
            .get(draw.selected_element)
            .expect("draw selects a prepared support element")
        else {
            panic!("point atom receipt")
        };
        assert_eq!(occurrence.component, 0);
        assert_eq!(occurrence.occurrence, draw.selected_element);
        assert_eq!(support, point);
    }
    assert_eq!(
        product
            .draws
            .iter()
            .map(|draw| draw.selected_element)
            .collect::<Vec<_>>(),
        [1, 2]
    );
}

#[test]
fn area_receipt_keeps_the_selected_earcut_triangle_and_parameters() {
    let source_vertices = [
        Point::new(0.0, 0.0).unwrap(),
        Point::new(10.0, 0.0).unwrap(),
        Point::new(10.0, 10.0).unwrap(),
        Point::new(0.0, 10.0).unwrap(),
    ];
    let source = Shape::Polygon(polygon(&[
        (0.0, 0.0),
        (10.0, 0.0),
        (10.0, 10.0),
        (0.0, 10.0),
    ]));
    let product = source
        .sample_point_receipts_in_domain(1, 1, 9, TopologyDomain::Cartesian)
        .unwrap();

    assert_eq!(product.logical_row, 9);
    assert_eq!(product.resolved_seed, 1);
    assert_eq!(product.support_elements.len(), 2);
    let [draw] = product.draws.as_slice() else {
        panic!("one weighted area draw")
    };
    assert_eq!(draw.draw_ordinal, 0);
    assert_eq!(draw.selected_element, 1);
    let SampleSupport::AreaTriangle {
        occurrence,
        vertices,
        corners,
    } = *product
        .support_elements
        .get(draw.selected_element)
        .expect("draw selects a prepared support element")
    else {
        panic!("area triangle receipt")
    };
    assert_eq!(occurrence.component, 0);
    assert_eq!(occurrence.occurrence, draw.selected_element);
    for (point, corner) in vertices.iter().zip(corners) {
        assert_eq!(corner.site.ring, 0);
        assert_eq!(
            *source_vertices
                .get(corner.site.vertex)
                .expect("Earcut site ID points to a source corner"),
            *point
        );
    }
    assert!(
        corners
            .iter()
            .all(|corner| corner.occurrence.0 < source_vertices.len())
    );
    assert_eq!(draw.recipe, SampleRecipe::Triangle {
        spread: 0.863_586_566_166_184_1,
        blend: 0.971_002_753_586_796_2,
    });
    assert!(draw.point.x.is_finite() && draw.point.y.is_finite());
}

#[rstest::rstest]
#[case::coordinates_180_0_0_0_180_0_0_0([(-180.0, 0.0), (180.0, 0.0)], [-180.0, 180.0])]
#[case::coordinates_0_0_0_0_720_0_0_0([(0.0, 0.0), (720.0, 0.0)], [0.0, 720.0])]
fn periodic_alias_edges_sample_only_their_quotient_vertices(
    #[case] coordinates: [(f64, f64); 2],
    #[case] aliases: [f64; 2],
) {
    let frame = GeographicFrame::crs84();

    let source = line(&coordinates);
    let points = source
        .sample_points_in_domain(32, 5, TopologyDomain::Chart(frame))
        .unwrap();
    assert_eq!(points.len(), 32);
    assert!(
        points
            .iter()
            .all(|point| { point.y == 0.0 && aliases.contains(&point.x) }),
        "input={coordinates:?}, samples={points:?}"
    );
}

#[test]
fn zero_geographic_sample_count_skips_support_admission() {
    let invalid = line(&[(0.0, 100.0), (1.0, 101.0)]);
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());

    assert!(
        invalid
            .sample_points_in_domain(0, 1, domain)
            .unwrap()
            .is_empty()
    );
    invalid.sample_points_in_domain(1, 1, domain).unwrap_err();
}

#[test]
fn retained_line_weight_and_seeded_draw_use_the_twenty_degree_edge() {
    let frame = GeographicFrame::crs84();
    let lines = Shape::MultiLineString(
        MultiLineString::try_new(CoordinateAxes::XY, vec![
            MultiMember::Value(line_seq(&[(170.0, 0.0), (-170.0, 0.0)])),
            MultiMember::Value(line_seq(&[(0.0, 0.0), (100.0, 0.0)])),
        ])
        .unwrap(),
    );
    let segments = geographic_sample_segments(&lines, frame).unwrap();

    let [first, second] = segments.as_slice() else {
        panic!("two retained source segments")
    };
    let first = retained_segment(first);
    let second = retained_segment(second);
    assert_eq!(first.delta_x, 20.0);
    assert_eq!(second.delta_x, 100.0);
    assert_eq!(second.delta_x / first.delta_x, 5.0);

    let resolved_seed = row_sample_seed(1, 0);
    let product = lines
        .sample_point_receipts_in_domain(1, resolved_seed, 0, TopologyDomain::Chart(frame))
        .unwrap();
    assert_eq!(product.logical_row, 0);
    assert_eq!(product.resolved_seed, resolved_seed);
    let [draw] = product.draws.as_slice() else {
        panic!("one retained-line draw")
    };
    assert_eq!(draw.selected_element, 1);
    let segment = retained_segment(
        product
            .support_elements
            .get(draw.selected_element)
            .expect("draw selects a prepared support element"),
    );
    assert_eq!(segment.occurrence.component, 1);
    assert_eq!(segment.occurrence.occurrence, 0);
    assert_eq!(segment.delta_x, 100.0);
    assert_eq!(draw.recipe, SampleRecipe::Segment {
        along: 0.943_564_230_864_854_4,
    });
    assert!((draw.point.x - 94.356_423_086_485_44).abs() <= 1.0e-12);
    assert_eq!(draw.point.y, 0.0);
}

#[test]
fn duplicate_crossing_polygons_keep_their_area_weight_multiplicity() {
    let frame = GeographicFrame::crs84();
    let crossing = polygon(&[
        (170.0, 0.0),
        (-170.0, 0.0),
        (-170.0, 10.0),
        (170.0, 10.0),
        (170.0, 0.0),
    ]);
    let ordinary = polygon(&[
        (0.0, 0.0),
        (20.0, 0.0),
        (20.0, 10.0),
        (0.0, 10.0),
        (0.0, 0.0),
    ]);
    let source = Shape::MultiPolygon(
        MultiPolygon::try_new(CoordinateAxes::XY, vec![
            MultiMember::Value(crossing.clone()),
            MultiMember::Value(crossing),
            MultiMember::Value(ordinary),
        ])
        .unwrap(),
    );
    let sample = source
        .sample_points_in_domain(1, 1, TopologyDomain::Chart(frame))
        .unwrap();

    assert_eq!(sample.len(), 1);
    assert!(sample[0].x.abs() > 170.0, "sample was {sample:?}");
    assert!((0.0..=10.0).contains(&sample[0].y));
}

#[test]
fn raw_compatible_geographic_and_cartesian_samples_keep_the_base_bits() {
    let ordinary_geographic = [
        line(&[(190.0, 10.0), (200.0, 20.0)]),
        Shape::Polygon(polygon(&[
            (0.0, 0.0),
            (10.0, 0.0),
            (10.0, 10.0),
            (0.0, 10.0),
            (0.0, 0.0),
        ])),
    ];
    let frame = GeographicFrame::crs84();
    for source in ordinary_geographic {
        let base = source.sample_points(5, 7).unwrap();
        let geographic = source
            .sample_points_in_domain(5, 7, TopologyDomain::Chart(frame))
            .unwrap();
        assert_eq!(xy_bits(&geographic), xy_bits(&base));
    }

    let cartesian = line(&[(0.0, 0.0), (1.0, 1.0)]);
    assert_eq!(
        xy_bits(
            &cartesian
                .sample_points_in_domain(5, 7, TopologyDomain::Cartesian)
                .unwrap()
        ),
        xy_bits(&cartesian.sample_points(5, 7).unwrap())
    );
}
