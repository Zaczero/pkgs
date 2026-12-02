use super::*;
use crate::crs::{self, GeodesicMetric};
use crate::geometry::overlay::{partition_calls, reset_partition_calls};
use crate::geometry::topology::ExactGeographicTopology;
use crate::geometry::types::SurfaceRing;
use crate::geometry::{CoordSeq, Point, Polygon, Ring, ordinates, overlay};

fn ring_shape(points: &[Point]) -> Shape {
    Shape::Polygon(Polygon::new(
        Ring::from_closed(CoordSeq::try_from_points(points).unwrap()).unwrap(),
        Vec::new(),
    ))
}

fn line_shape(points: &[Point]) -> Shape {
    Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_points(points).unwrap(),
    ))
}

#[test]
fn chart_collection_subdivision_preserves_wrapped_line_support() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Chart(frame);
    let context: SourceArcContext<'_, '_, GeodesicMetric> = SourceArcContext::new(domain, None);
    let shape = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION (POINT (0 0), LINESTRING ZM \
         (179 0 0 10,-179 15 1 11,-178 17 2 12,-175 18 3 13,-172 19 4 14,\
         -170 19.5 5 15,-160 20 6 16,-153 24 7 17,-150 25 8 18))",
    )
    .unwrap();
    let mut out = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");
    split(shape.clone(), 8, false, &context, &mut out, &mut budget).unwrap();
    let mut counts = ShapeCountQuery::default();
    assert!(out.iter().all(|part| counts.coordinates_at_most(part, 8)));
    let [point, first, second] = out.as_slice() else {
        panic!("expected the source point and two line windows");
    };
    let mut members = shape.parts();
    assert_eq!(Some(point.clone()), members.next());
    let source = members.next().unwrap();
    let records = all_points(&source);
    assert_eq!(all_points(first), records[..8]);
    assert_eq!(all_points(second), records[7..]);
}

#[test]
fn chart_collection_subdivision_preserves_wrapped_region_and_residuals() {
    let frame = GeographicFrame::crs84();
    let context: SourceArcContext<'_, '_, GeodesicMetric> =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), None);
    let shape = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION (POLYGON ((170 0,175 -1,179 -2,-179 -1,-174 -2,\
         -170 0,-170 10,-175 11,-179 12,179 11,174 12,170 10,170 0)),\
         POLYGON ((30 0,32 0,32 2,30 2,30 0)), LINESTRING (40 0,41 0), POINT (0 40))",
    )
    .unwrap();
    let drawing = shape.subdivide_with_context(8, false, &context).unwrap();
    assert!(
        drawing
            .iter()
            .all(|part| ShapeCountQuery::default().coordinates_at_most(part, 8))
    );
    let combined = Shape::geometry_collection(drawing).unwrap();
    let topology = ExactGeographicTopology::from_views(
        frame,
        [&shape, &combined].into_iter().map(|shape| {
            crate::geographic::ScalarGeographicView::previously_admitted(frame, shape)
        }),
    )
    .unwrap();
    assert!(topology.relate_pair().unwrap().is_equal_topo());
}

#[test]
fn chart_subdivision_duplicate_carriers_do_not_credit_growth_twice() -> Result<()> {
    let frame = GeographicFrame::crs84();
    let context: SourceArcContext<'_, '_, GeodesicMetric> =
        SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), None);
    let polygon = crate::io::parse_wkt(
        "POLYGON ((170 0,175 -1,179 -2,-179 -1,-174 -2,-170 0,\
         -170 10,-175 11,-179 12,179 11,174 12,170 10,170 0))",
    )?;
    let repeated = Shape::geometry_collection(vec![polygon.clone(), polygon.clone()])?;
    let run = |shape, budget: &mut ExpansionBudget| {
        let mut drawing = Vec::new();
        split(shape, 8, false, &context, &mut drawing, budget)?;
        Ok::<_, crate::error::Error>(drawing)
    };
    let mut baseline = ExpansionBudget::new("subdivide", "max_vertices");
    let mut duplicate = baseline.clone();
    let before = baseline.remaining();
    assert!(run(polygon, &mut baseline)?.len() > 1);
    assert!(run(repeated.clone(), &mut duplicate)?.len() > 1);
    let growth = before.checked_sub(baseline.remaining()).unwrap();
    assert!(growth > 0);
    assert_eq!(baseline.remaining(), duplicate.remaining());

    let mut insufficient = ExpansionBudget::new("subdivide", "max_vertices");
    insufficient.add(baseline.remaining().checked_add(1).unwrap())?;
    let remaining = insufficient.remaining();
    let mut drawing = Vec::new();
    assert!(matches!(
        split(
            repeated,
            8,
            false,
            &context,
            &mut drawing,
            &mut insufficient
        )
        .unwrap_err()
        .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge { .. })
    ));
    assert!(drawing.is_empty());
    assert_eq!(insufficient.remaining(), remaining);
    Ok(())
}

fn wgs84_geodesic_metric() -> Result<(GeographicFrame, GeodesicMetric)> {
    let model = crs::metric_model(Some("EPSG:4326"))?;
    let crs::MetricModel::Geodesic { frame, .. } = &model else {
        return Err(crs::CrsError::invalid("WGS84 test CRS is not geographic"));
    };
    Ok((*frame, crs::GeodesicMetric::from_model(&model)?))
}

fn subdivision_output_vertices(parts: &[Shape]) -> usize {
    let mut counts = ShapeCountQuery::default();
    parts
        .iter()
        .map(|part| {
            counts
                .coordinate_count(part)
                .expect("subdivision output has a coordinate count")
        })
        .sum()
}

#[expect(
    clippy::float_cmp,
    reason = "these local Chart fixtures use literal parallels and meridians"
)]
fn evaluated_metric_setup_counts(
    observations: &[ordinates::SourceArcObservation],
) -> (usize, usize) {
    let mut roots = std::collections::BTreeSet::new();
    for observation in observations {
        if observation.parameter <= 0.0
            || observation.parameter >= 1.0
            || (observation.z.is_none() && observation.m.is_none())
        {
            continue;
        }
        roots.insert(observation.source.map(|point| {
            (
                point.x.to_bits(),
                point.y.to_bits(),
                point.z().map(f64::to_bits),
                point.m().map(f64::to_bits),
            )
        }));
    }
    let length_roots = roots
        .iter()
        .filter(|source| {
            // Parallels have constant speed; the meridian kernel computes
            // its normalized length directly.
            f64::from_bits(source[0].0) != f64::from_bits(source[1].0)
                && f64::from_bits(source[0].1) != f64::from_bits(source[1].1)
        })
        .count();
    (roots.len(), length_roots)
}

#[derive(Default)]
struct CountingWork {
    charged: u64,
}

impl Work for CountingWork {
    type Error = crate::error::Error;

    fn charge(&mut self, units: u64) -> Result<()> {
        self.charged = self
            .charged
            .checked_add(units)
            .ok_or(ResourceError::SizeOverflow)?;
        Ok(())
    }

    fn charge_product(&mut self, count: usize, ticks_per_item: usize) -> Result<()> {
        self.charge(crate::work::work_product_ticks(count, ticks_per_item)?)
    }
}

struct RemainingWork {
    remaining: u64,
    refused: Option<u64>,
}

impl Work for RemainingWork {
    type Error = crate::error::Error;

    fn charge(&mut self, units: u64) -> Result<()> {
        if units > self.remaining {
            self.refused = Some(units);
            self.remaining = 0;
            return Err(GeometryErrorKind::Invalid("test work allowance exhausted".into()).into());
        }
        self.remaining = self.remaining.wrapping_sub(units);
        Ok(())
    }

    fn charge_product(&mut self, count: usize, ticks_per_item: usize) -> Result<()> {
        self.charge(crate::work::work_product_ticks(count, ticks_per_item)?)
    }
}

fn all_points(shape: &Shape) -> Vec<Point> {
    let mut points = Vec::new();
    shape.for_each_point(|point| points.push(point));
    points
}

#[test]
fn one_exact_partition_emits_both_children() {
    let shape = ring_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 0.0),
        Point::new_raw_xy(2.0, 0.0),
        Point::new_raw_xy(2.0, 1.0),
        Point::new_raw_xy(2.0, 2.0),
        Point::new_raw_xy(1.0, 2.0),
        Point::new_raw_xy(0.0, 2.0),
        Point::new_raw_xy(0.0, 1.0),
        Point::new_raw_xy(0.0, 0.0),
    ]);
    reset_partition_calls();
    reset_subdivision_work();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(partition_calls(), 1);
    assert_eq!(subdivision_work(), (3, 1));
    let mut counts = ShapeCountQuery::default();
    assert!(
        parts
            .iter()
            .all(|part| { counts.coordinates(part).is_ok_and(|count| count <= 8) })
    );
}

#[test]
fn geographic_subdivide_splits_a_wide_computed_cut_edge() {
    let shape = ring_shape(&[
        Point::new_raw_xy(-150.0, -500.0),
        Point::new_raw_xy(-50.0, -500.0),
        Point::new_raw_xy(50.0, -500.0),
        Point::new_raw_xy(150.0, -500.0),
        Point::new_raw_xy(150.0, 0.0),
        Point::new_raw_xy(150.0, 500.0),
        Point::new_raw_xy(50.0, 500.0),
        Point::new_raw_xy(-50.0, 500.0),
        Point::new_raw_xy(-150.0, 500.0),
        Point::new_raw_xy(-150.0, 0.0),
        Point::new_raw_xy(-150.0, -500.0),
    ]);
    let longitude =
        crate::geographic::AngularFactor::try_new("longitude", std::f64::consts::PI / 180.0)
            .unwrap();
    let latitude =
        crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 2000.0)
            .unwrap();
    let frame = crate::geographic::GeographicFrame::try_new(longitude, latitude, 0.0).unwrap();
    let no_metric = || -> Result<&crs::GeodesicMetric> {
        Err(crs::CrsError::invalid(
            "unexpected source-arc metric access",
        ))
    };
    let parts = shape
        .subdivide_with_context(
            8,
            false,
            &crate::geometry::SourceArcContext::new(
                crate::geometry::TopologyDomain::Chart(frame),
                Some(&no_metric),
            ),
        )
        .unwrap();
    assert!(parts.len() >= 2);
    let mut counts = ShapeCountQuery::default();
    assert!(
        parts
            .iter()
            .all(|part| counts.coordinates(part).is_ok_and(|count| count <= 8))
    );
    assert!(
        parts
            .iter()
            .flat_map(all_points)
            .any(|point| point == Point::new_raw_xy(0.0, -250.0)),
        "the 300-degree generated cut edge needs its canonical midpoint: {parts:?}"
    );
    for point in all_points(&shape) {
        assert!(
            parts
                .iter()
                .flat_map(all_points)
                .any(|output| output == point),
            "subdivision lost source vertex {point:?}: {parts:?}"
        );
    }
}

#[test]
fn geographic_adjacent_binary64_line_keeps_the_no_cut_fallback() {
    let adjacent = f64::from_bits(1.0_f64.to_bits() + 1);
    let points = (0..9)
        .map(|index| Point::new_raw_xy(if index % 2 == 0 { 1.0 } else { adjacent }, 0.0))
        .collect::<Vec<_>>();
    let shape = line_shape(&points);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        None,
    );

    reset_partition_calls();
    let parts = shape
        .subdivide_with_context(8, false, &context)
        .expect("adjacent binary64 coordinates use the source-vertex fallback");

    assert_eq!(parts.len(), 2);
    assert_eq!(partition_calls(), 0);
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
}

#[rstest::rstest]
#[case::single(false)]
#[case::opposed_member_fields(true)]
fn spherical_line_subdivision_preserves_original_edge_records(#[case] multipart: bool) {
    let records = [
        [170.0, -0.0, 7.0, 10.0],
        [-175.0, 25.0, 11.0, 30.0],
        [-135.0, 55.0, 13.0, 50.0],
        [-40.0, 90.0, -0.0, 70.0],
        [75.0, 50.0, 17.0, 90.0],
        [90.0, 10.0, 19.0, 110.0],
        [130.0, -20.0, 23.0, 130.0],
        [175.0, -45.0, 29.0, 150.0],
        [-140.0, -70.0, 31.0, 170.0],
    ];
    let points = records.map(|[x, y, z, m]| {
        Point::new_raw_axes(
            x,
            y,
            crate::geometry::ZOrdinate(Some(z)),
            crate::geometry::MOrdinate(Some(m)),
        )
    });
    let line = LineSeq::from_proven(CoordSeq::try_from_points(&points).unwrap());
    let key = |point: Point| {
        [
            point.x.to_bits(),
            point.y.to_bits(),
            point.z().unwrap().to_bits(),
            point.m().unwrap().to_bits(),
        ]
    };
    let mut expected = points
        .array_windows()
        .map(|&[start, end]| [key(start), key(end)])
        .collect::<Vec<_>>();
    let shape = if multipart {
        let opposite = records.map(|[x, y, z, m]| {
            Point::new_raw_axes(
                x,
                y,
                crate::geometry::ZOrdinate(Some(-z)),
                crate::geometry::MOrdinate(Some(-m)),
            )
        });
        expected.extend(
            opposite
                .array_windows()
                .map(|&[start, end]| [key(start), key(end)]),
        );
        Shape::multi_line_string(line.axes(), vec![
            line,
            LineSeq::from_proven(CoordSeq::try_from_points(&opposite).unwrap()),
        ])
    } else {
        Shape::LineString(line)
    };
    let context: SourceArcContext<'_, '_, GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
        None,
    );
    let unchanged = shape.subdivide_with_context(64, false, &context).unwrap();
    assert_eq!(unchanged, vec![shape.clone()]);
    drop(unchanged);
    let parts = shape.subdivide_with_context(5, false, &context).unwrap();
    drop(shape);
    assert!(parts.len() > 1);
    let mut actual = Vec::new();
    for part in &parts {
        let Shape::LineString(line) = part else {
            panic!("a split source line must remain lineal");
        };
        assert!((2..=5).contains(&line.len()));
        actual.extend(
            all_points(part)
                .array_windows()
                .map(|&[start, end]| [key(start), key(end)]),
        );
    }
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn spherical_subdivision_keeps_coordinate_free_full_and_literal_small_rows() {
    let context: SourceArcContext<'_, '_, GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
        None,
    );
    let full = Shape::Polygon(Polygon::full());
    assert_eq!(
        full.subdivide_with_context(5, false, &context).unwrap(),
        vec![full],
    );
    let empty = Shape::typed_empty(
        crate::geometry::GeometryKind::Polygon,
        crate::geometry::CoordinateAxes::XY,
    );
    assert!(
        empty
            .subdivide_with_context(5, false, &context)
            .unwrap()
            .is_empty()
    );
    let ring = Ring::from_closed(
        CoordSeq::try_from_points(&[
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(90.0, 0.0),
            Point::new_raw_xy(0.0, 90.0),
            Point::new_raw_xy(0.0, 0.0),
        ])
        .unwrap(),
    )
    .unwrap();
    let triangle = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring, SurfaceSide::Right),
        Vec::new(),
    ));
    assert_eq!(
        triangle.subdivide_with_context(5, false, &context).unwrap(),
        vec![triangle],
    );
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn ordinary_geographic_xy_polygon_skips_unneeded_root_catalog() -> Result<()> {
    let mut points = (0..127)
        .map(|index| {
            let angle = 2.0 * std::f64::consts::PI * f64::from(index) / 127.0;
            Point::new_raw_xy(8.0 * angle.cos(), 8.0 * angle.sin())
        })
        .collect::<Vec<_>>();
    points.push(points[0]);
    let shape = ring_shape(&points);
    let context: SourceArcContext<'_, '_, crs::GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        None,
    );
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(shape, 16, false, &context, &mut parts, &mut budget)?;

    assert_eq!(parts.len(), 16);
    assert_eq!(ordinary_root_catalog_builds(), 0);
    assert_eq!(ordinates::root_range_mapping_counts(), (0, 0));
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 16)
    }));
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn ordinary_geographic_xy_line_without_chart_transit_skips_root_catalog() -> Result<()> {
    let points = (0..128)
        .map(|index| {
            let fraction = f64::from(index) / 127.0;
            Point::new_raw_xy(
                -9.0 + 18.0 * fraction,
                2.0 * (3.0 * std::f64::consts::PI * fraction).sin(),
            )
        })
        .collect::<Vec<_>>();
    let shape = line_shape(&points);
    let context: SourceArcContext<'_, '_, crs::GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        None,
    );
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(shape, 16, false, &context, &mut parts, &mut budget)?;

    assert_eq!(parts.len(), 16);
    assert_eq!(ordinary_root_catalog_builds(), 0);
    assert_eq!(ordinates::root_range_mapping_counts(), (0, 0));
    assert!(parts.iter().all(|part| {
        ShapeCountQuery::default()
            .coordinate_count(part)
            .is_some_and(|count| count <= 16)
    }));

    let wide_points = (0..128)
        .map(|index| {
            let fraction = f64::from(index) / 127.0;
            Point::new_raw_xy(
                -170.0 + 340.0 * fraction,
                2.0 * (3.0 * std::f64::consts::PI * fraction).sin(),
            )
        })
        .collect::<Vec<_>>();
    let mut wide_parts = Vec::new();
    let mut wide_budget = ExpansionBudget::new("subdivide", "max_vertices");
    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(
        line_shape(&wide_points),
        16,
        false,
        &context,
        &mut wide_parts,
        &mut wide_budget,
    )?;
    assert_eq!(wide_parts.len(), 16);
    assert_eq!(ordinary_root_catalog_builds(), 0);
    assert_eq!(ordinates::root_range_mapping_counts(), (0, 0));
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn seam_chart_xy_line_reuses_source_records_without_a_cut_catalog() -> Result<()> {
    let mut points = vec![
        Point::new_raw_xy(179.0, 0.0),
        Point::new_raw_xy(-179.0, 30.0),
    ];
    points.extend((0..126).map(|index| {
        let fraction = f64::from(index) / 125.0;
        Point::new_raw_xy(-178.0 + 28.0 * fraction, 31.0 + 4.0 * fraction)
    }));
    let shape = line_shape(&points);
    let context: SourceArcContext<'_, '_, crs::GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        None,
    );
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    reset_subdivision_work();
    split(shape, 16, false, &context, &mut parts, &mut budget)?;

    assert_eq!(ordinary_root_catalog_builds(), 0);
    assert_eq!(subdivision_work().1, 0);
    assert!(parts.len() > 2);
    assert!(parts.iter().all(|part| {
        ShapeCountQuery::default()
            .coordinate_count(part)
            .is_some_and(|count| count <= 16)
    }));
    assert_eq!(ordinates::root_range_mapping_counts(), (0, 0));
    let mut next = 0;
    for (index, part) in parts.iter().enumerate() {
        let mut written = Vec::new();
        part.for_each_point(|point| written.push(point));
        if index != 0 {
            assert_eq!(written.first(), points.get(next - 1));
        }
        for point in written.into_iter().skip(usize::from(index != 0)) {
            assert_eq!(Some(&point), points.get(next));
            next += 1;
        }
    }
    assert_eq!(next, points.len());
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn chart_xy_polygon_subdivision_preserves_seam_support_without_field_work() -> Result<()> {
    let points = [
        (179.0, -2.0),
        (-179.0, -2.0),
        (-179.0, -1.0),
        (-179.0, 0.0),
        (-179.0, 1.0),
        (-179.0, 2.0),
        (179.0, 2.0),
        (179.0, 1.0),
        (179.0, 0.0),
        (179.0, -1.0),
        (179.0, -2.0),
    ]
    .map(|(x, y)| Point::new_raw_xy(x, y));
    let shape = ring_shape(&points);
    let context: SourceArcContext<'_, '_, crs::GeodesicMetric> = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        None,
    );
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(shape.clone(), 8, false, &context, &mut parts, &mut budget)?;

    assert!(parts.len() > 1);
    assert_eq!(ordinary_root_catalog_builds(), 0);
    assert_eq!(ordinates::root_range_mapping_counts(), (0, 0));
    assert!(parts.iter().all(|part| {
        ShapeCountQuery::default()
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    let combined = Shape::geometry_collection(parts)?;
    let frame = GeographicFrame::crs84();
    let topology = ExactGeographicTopology::from_views(
        frame,
        [&shape, &combined].into_iter().map(|shape| {
            crate::geographic::ScalarGeographicView::previously_admitted(frame, shape)
        }),
    )?;
    assert!(topology.relate_pair()?.is_equal_topo());
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_zm_polygon_builds_one_root_catalog_and_maps_cut_vertices() -> Result<()> {
    let (frame, metric) = wgs84_geodesic_metric()?;
    let metric_access = || -> Result<&crs::GeodesicMetric> { Ok(&metric) };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(frame),
        Some(&metric_access),
    );
    let mut points = (0..127)
        .map(|index| {
            let angle = 2.0 * std::f64::consts::PI * f64::from(index) / 127.0;
            Point::new_raw_axes(
                8.0 * angle.cos(),
                8.0 * angle.sin(),
                crate::geometry::ZOrdinate(Some(f64::from(index) + 1.0)),
                crate::geometry::MOrdinate(Some(1000.0 + f64::from(index))),
            )
        })
        .collect::<Vec<_>>();
    points.push(points[0]);
    let shape = ring_shape(&points);
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(shape, 16, false, &context, &mut parts, &mut budget)?;

    assert_eq!(parts.len(), 16);
    assert_eq!(ordinary_root_catalog_builds(), 1);
    let (endpoint_requests, interior_mappings) = ordinates::root_range_mapping_counts();
    assert!(endpoint_requests > 0);
    assert!(
        interior_mappings <= subdivision_output_vertices(&parts).saturating_mul(4),
        "interior original-root mappings should track inserted output vertices"
    );
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_zm_line_builds_one_root_catalog_and_maps_cut_vertices() -> Result<()> {
    let (frame, metric) = wgs84_geodesic_metric()?;
    let metric_access = || -> Result<&crs::GeodesicMetric> { Ok(&metric) };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(frame),
        Some(&metric_access),
    );
    let points = (0..128)
        .map(|index| {
            let fraction = f64::from(index) / 127.0;
            Point::new_raw_axes(
                -9.0 + 18.0 * fraction,
                2.0 * (3.0 * std::f64::consts::PI * fraction).sin(),
                crate::geometry::ZOrdinate(Some(f64::from(index) + 1.0)),
                crate::geometry::MOrdinate(Some(1000.0 + f64::from(index))),
            )
        })
        .collect::<Vec<_>>();
    let shape = line_shape(&points);
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    reset_ordinary_root_catalog_builds();
    ordinates::reset_root_range_mapping_counts();
    split(shape, 16, false, &context, &mut parts, &mut budget)?;

    assert_eq!(parts.len(), 16);
    assert_eq!(ordinary_root_catalog_builds(), 1);
    let (endpoint_requests, interior_mappings) = ordinates::root_range_mapping_counts();
    assert!(endpoint_requests > 0);
    assert!(
        interior_mappings <= subdivision_output_vertices(&parts).saturating_mul(4),
        "interior original-root mappings should track inserted output vertices"
    );
    Ok(())
}

#[rstest::rstest]
#[case::line("line")]
#[case::polygon("polygon")]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_zm_subdivision_uses_one_request_table_per_cut(
    #[case] kind: &str,
) -> Result<()> {
    let (frame, metric) = wgs84_geodesic_metric()?;
    let metric_access = || -> Result<&crs::GeodesicMetric> { Ok(&metric) };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(frame),
        Some(&metric_access),
    );
    for input_vertices in [32_i32, 64, 128, 256] {
        let mut points = (0..input_vertices)
            .map(|index| {
                let fraction = f64::from(index) / f64::from(input_vertices.wrapping_sub(1));
                let (x, y) = if kind == "polygon" {
                    let angle =
                        std::f64::consts::TAU * f64::from(index) / f64::from(input_vertices);
                    (8.0 * angle.cos(), 8.0 * angle.sin())
                } else {
                    (
                        -9.0 + 18.0 * fraction,
                        2.0 * (3.0 * std::f64::consts::PI * fraction).sin(),
                    )
                };
                Point::new_raw_axes(
                    x,
                    y,
                    crate::geometry::ZOrdinate(Some(f64::from(index) + 1.0)),
                    crate::geometry::MOrdinate(Some(f64::from(index) + 1000.0)),
                )
            })
            .collect::<Vec<_>>();
        let shape = if kind == "polygon" {
            points.push(points[0]);
            ring_shape(&points)
        } else {
            line_shape(&points)
        };
        let mut parts = Vec::new();
        let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

        ordinates::reset_root_range_mapping_counts();
        ordinates::reset_root_work_counters();
        overlay::reset_source_span_view_order_counts();
        drop(ordinates::take_source_arc_observations());
        split(shape, 16, false, &context, &mut parts, &mut budget)?;

        let table_builds = ordinates::root_request_table_builds();
        let (
            source_span_sorts,
            ordered_source_span_views,
            source_span_endpoint_parameters,
            source_span_interior_parameters,
        ) = overlay::source_span_view_order_counts();
        let root_observations = ordinates::take_source_arc_observations();
        if kind == "line" {
            assert!(
                parts
                    .iter()
                    .all(|part| part.axes() == crate::geometry::CoordinateAxes::XYZM)
            );
        } else if input_vertices == 32 {
            assert_chart_subdivision_interfaces(&parts);
        }
        let cuts = parts.len().saturating_sub(1);
        assert_eq!(table_builds, cuts);
        assert!(ordered_source_span_views > 0);
        assert!(source_span_sorts <= cuts.saturating_mul(4));
        assert!(source_span_sorts > 0);
        assert!(source_span_endpoint_parameters > 0);
        assert!(source_span_interior_parameters <= cuts.saturating_mul(8));
        let evaluations = ordinates::root_work_counters().source_fraction_evaluations;
        assert!(
            evaluations <= cuts.saturating_add(1).saturating_mul(2),
            "{kind}, {input_vertices} source vertices: {evaluations} fractions for {cuts} cuts"
        );
        if kind == "line" {
            assert_eq!(evaluations, cuts);
            assert!(
                root_observations.len() > evaluations,
                "the fixture revisits cut stations"
            );
        }
    }
    Ok(())
}

fn assert_chart_subdivision_interfaces(parts: &[Shape]) {
    let bounds = |part: &Shape| part.bounds().unwrap();
    let mut parts = parts.iter().collect::<Vec<_>>();
    parts.sort_unstable_by(|a, b| {
        bounds(a)
            .maxx()
            .is_sign_positive()
            .cmp(&bounds(b).maxx().is_sign_positive())
            .then_with(|| bounds(a).miny().total_cmp(&bounds(b).miny()))
    });
    let [west_south, west_north, east_south, east_north] = parts.as_slice() else {
        panic!("the 32-vertex fixture must produce four parts");
    };
    let meridian = bounds(west_south).maxx().to_bits();
    assert_eq!(bounds(west_north).maxx().to_bits(), meridian);
    assert_eq!(bounds(east_south).minx().to_bits(), meridian);
    assert_eq!(bounds(east_north).minx().to_bits(), meridian);

    let interval = |part: &Shape, vertical: bool, cut: u64| {
        assert_eq!(part.axes(), crate::geometry::CoordinateAxes::XY);
        let Shape::Polygon(polygon) = part else {
            panic!("each part must be a polygon");
        };
        let coords = polygon.shell().unwrap().coords();
        assert!(coords.len() <= 16);
        let project = |point: Point| {
            if vertical {
                (point.x.to_bits(), point.y)
            } else {
                (point.y.to_bits(), point.x)
            }
        };
        let mut edges = coords
            .iter()
            .zip(coords.iter().skip(1))
            .filter_map(|(a, b)| {
                let (a_cut, a) = project(a);
                let (b_cut, b) = project(b);
                (a_cut == cut && b_cut == cut).then(|| {
                    let [low, high] = if a.total_cmp(&b).is_lt() {
                        [a, b]
                    } else {
                        [b, a]
                    };
                    [low.to_bits(), high.to_bits()]
                })
            });
        let span = edges.next().expect("each part publishes its cut edge");
        assert!(edges.next().is_none());
        span
    };
    let bank = |south: &Shape, north: &Shape| {
        // Each child chooses its own median latitude. Each cut still belongs
        // to both of its siblings, and the first cut spans both whole banks.
        let parallel = bounds(south).maxy().to_bits();
        assert_eq!(bounds(north).miny().to_bits(), parallel);
        assert_eq!(
            interval(south, false, parallel),
            interval(north, false, parallel)
        );
        let [low, south_join] = interval(south, true, meridian);
        let [north_join, high] = interval(north, true, meridian);
        assert_eq!(south_join, parallel);
        assert_eq!(north_join, parallel);
        [low, high]
    };
    assert_eq!(bank(west_south, west_north), bank(east_south, east_north));
}

#[test]
#[expect(
    clippy::float_cmp,
    reason = "these coordinates assert exact source-root identity; a tolerance could accept a displaced cut"
)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_subdivision_resolves_two_cuts_on_the_original_root() -> Result<()> {
    let crs = concat!(
        "GEOGCS[\"Custom grad\",DATUM[\"Custom datum\",",
        "SPHEROID[\"Custom\",7000000,150]],PRIMEM[\"Greenwich\",0],",
        "UNIT[\"grad\",0.015707963267948967],",
        "AXIS[\"Longitude\",EAST],AXIS[\"Latitude\",NORTH]]"
    );
    let model = crs::metric_model(Some(crs))?;
    let crs::MetricModel::Geodesic { frame, .. } = &model else {
        return Err(crs::CrsError::invalid("custom test CRS is not geographic"));
    };
    let metric = crs::GeodesicMetric::from_model(&model)?;
    let metric_access_calls = std::cell::Cell::new(0_usize);
    let metric_access = || -> Result<&crs::GeodesicMetric> {
        metric_access_calls.set(metric_access_calls.get().saturating_add(1));
        Ok(&metric)
    };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(*frame),
        Some(&metric_access),
    );
    let degrees = [
        (2.0, 0.0),
        (4.0, 1.0),
        (0.0, 0.0),
        (12.0, 6.0),
        (10.0, 6.1),
        (8.0, 6.2),
        (6.0, 6.3),
        (8.0, 6.4),
        (10.0, 6.5),
        (12.0, 6.6),
        (10.0, 6.7),
        (8.0, 6.8),
    ];
    let points = degrees
        .iter()
        .enumerate()
        .map(|(index, &(longitude, latitude))| {
            let z = match index {
                0 => 20.0,
                1 => 30.0,
                2 => 10.0,
                3 => 210.0,
                _ => 310.0 + 100.0 * (index - 4) as f64,
            };
            let m = match index {
                0 => 200.0,
                1 => 300.0,
                2 => 100.0,
                3 => 1100.0,
                _ => 2100.0 + 1000.0 * (index - 4) as f64,
            };
            Point::new_raw_axes(
                longitude * (10.0 / 9.0),
                latitude * (10.0 / 9.0),
                crate::geometry::ZOrdinate(Some(z)),
                crate::geometry::MOrdinate(Some(m)),
            )
        })
        .collect::<Vec<_>>();
    let shape = line_shape(&points);
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    drop(ordinates::take_source_arc_observations());
    ordinates::reset_root_work_counters();
    split(shape, 8, false, &context, &mut parts, &mut budget)?;
    let observations = ordinates::take_source_arc_observations();
    let root_work = ordinates::root_work_counters();
    assert_eq!(metric_access_calls.get(), observations.len());
    let output_points = parts.iter().flat_map(all_points).collect::<Vec<_>>();
    let scale = 10.0 / 9.0;
    assert!(
        output_points
            .iter()
            .any(|point| point.x == 5.0 * scale && point.y == 2.5 * scale)
    );
    assert!(
        output_points
            .iter()
            .any(|point| point.x == 7.0 * scale && point.y == 3.5 * scale)
    );
    let second_cut = output_points
        .iter()
        .find(|point| point.x == 7.0 * scale && point.y == 3.5 * scale)
        .expect("the right child is cut a second time at the original-root site");
    let root_request = observations
        .iter()
        .find(|observation| {
            observation.source[0].x == 0.0
                && observation.source[0].y == 0.0
                && observation.source[1].x == 12.0 * scale
                && observation.source[1].y == 6.0 * scale
                && (observation.parameter - 7.0 / 12.0).abs() <= 1e-15
        })
        .expect("the second cut resolves against the original grad-frame edge");
    assert!(observations.iter().any(|observation| {
        observation.source[0].x == 0.0
            && observation.source[0].y == 0.0
            && observation.source[1].x == 12.0 * scale
            && observation.source[1].y == 6.0 * scale
            && (observation.parameter - 5.0 / 12.0).abs() <= 1e-15
    }));
    assert_eq!(second_cut.z(), root_request.z);
    // The observation records interpolation for Z before Z transport. M uses
    // its own evaluation and is checked against the physical value below.
    assert!(
        (second_cut.z().unwrap() - 126.777_239_929_426_68).abs() <= 2e-5,
        "the original ellipsoidal arc gives the second cut Z"
    );
    assert!(
        (second_cut.m().unwrap() - 683.886_199_647_133_4).abs() <= 1e-4,
        "the original ellipsoidal arc gives the second cut M"
    );
    let (edge_roots, length_roots) = evaluated_metric_setup_counts(&observations);
    assert!(edge_roots > 0);
    assert_eq!(root_work.root_metric_edge_setups, edge_roots);
    assert_eq!(root_work.root_metric_length_setups, length_roots);
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    Ok(())
}

#[test]
#[expect(
    clippy::float_cmp,
    reason = "these coordinates assert exact source-root identity; a tolerance could accept a displaced cut"
)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_geographic_polygon_subdivision_carries_shell_roots_across_cuts() -> Result<()> {
    let crs = concat!(
        "GEOGCS[\"Custom grad\",DATUM[\"Custom datum\",",
        "SPHEROID[\"Custom\",7000000,150]],PRIMEM[\"Greenwich\",0],",
        "UNIT[\"grad\",0.015707963267948967],",
        "AXIS[\"Longitude\",EAST],AXIS[\"Latitude\",NORTH]]"
    );
    let model = crs::metric_model(Some(crs))?;
    let crs::MetricModel::Geodesic { frame, .. } = &model else {
        return Err(crs::CrsError::invalid("custom test CRS is not geographic"));
    };
    let metric = crs::GeodesicMetric::from_model(&model)?;
    let metric_access_calls = std::cell::Cell::new(0_usize);
    let metric_access = || -> Result<&crs::GeodesicMetric> {
        metric_access_calls.set(metric_access_calls.get().saturating_add(1));
        Ok(&metric)
    };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(*frame),
        Some(&metric_access),
    );
    let scale = 10.0 / 9.0;
    let xy = [
        (0.0, 0.0),
        (12.0, 6.0),
        (12.0, 6.3),
        (12.0, 6.6),
        (12.0, 7.0),
        (12.0, 7.5),
        (10.0, 7.5),
        (8.0, 7.5),
        (6.0, 7.5),
        (4.0, 7.5),
        (2.0, 7.5),
        (0.0, 7.5),
        (0.0, 0.0),
    ];
    let z = [
        10.0, 210.0, 310.0, 410.0, 510.0, 610.0, 710.0, 810.0, 910.0, 1010.0, 1110.0, 1210.0, 10.0,
    ];
    let m = [
        100.0, 1100.0, 2100.0, 3100.0, 4100.0, 5100.0, 6100.0, 7100.0, 8100.0, 9100.0, 10100.0,
        11100.0, 100.0,
    ];
    let points = xy
        .iter()
        .zip(z)
        .zip(m)
        .map(|((&(x, y), z), m)| {
            Point::new_raw_axes(
                x * scale,
                y * scale,
                crate::geometry::ZOrdinate(Some(z)),
                crate::geometry::MOrdinate(Some(m)),
            )
        })
        .collect::<Vec<_>>();
    let shape = ring_shape(&points);
    let mut parts = Vec::new();
    let mut budget = ExpansionBudget::new("subdivide", "max_vertices");

    drop(ordinates::take_source_arc_observations());
    ordinates::reset_root_work_counters();
    split(shape, 8, false, &context, &mut parts, &mut budget)?;
    let observations = ordinates::take_source_arc_observations();
    let root_work = ordinates::root_work_counters();
    let output_points = parts.iter().flat_map(all_points).collect::<Vec<_>>();
    assert!(
        output_points
            .iter()
            .any(|point| point.x == 5.0 * scale && point.y == 2.5 * scale)
    );
    let second_cut = output_points
        .iter()
        .find(|point| point.x == 7.0 * scale && point.y == 3.5 * scale)
        .expect("the right polygon child is cut at the second source-root site");
    assert!(observations.iter().any(|observation| {
        observation.source[0].x == 0.0
            && observation.source[0].y == 0.0
            && observation.source[1].x == 12.0 * scale
            && observation.source[1].y == 6.0 * scale
            && (observation.parameter - 5.0 / 12.0).abs() <= 1e-15
    }));
    assert!(observations.iter().any(|observation| {
        observation.source[0].x == 0.0
            && observation.source[0].y == 0.0
            && observation.source[1].x == 12.0 * scale
            && observation.source[1].y == 6.0 * scale
            && (observation.parameter - 7.0 / 12.0).abs() <= 1e-15
    }));
    assert!(metric_access_calls.get() > 0);
    assert!((second_cut.z().unwrap() - 126.777_239_929_426_68).abs() <= 2e-5);
    assert!((second_cut.m().unwrap() - 683.886_199_647_133_4).abs() <= 1e-4);
    let (edge_roots, length_roots) = evaluated_metric_setup_counts(&observations);
    assert!(edge_roots > 0);
    assert_eq!(root_work.root_metric_edge_setups, edge_roots);
    assert_eq!(root_work.root_metric_length_setups, length_roots);
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    Ok(())
}

#[test]
fn preferred_axis_cut_scans_only_the_preferred_axis_and_keeps_x_ties() {
    let x_wide = line_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(10.0, 1.0),
        Point::new_raw_xy(20.0, 2.0),
        Point::new_raw_xy(30.0, 3.0),
    ]);
    reset_source_ordinate_axis_scans();
    let mut work = Unmetered;
    assert!(
        preferred_source_cut(&x_wide, x_wide.bounds().unwrap(), 4, false, &mut work)
            .unwrap()
            .is_some_and(|(split_x, cut)| split_x && (0.0..30.0).contains(&cut))
    );
    assert_eq!(source_ordinate_axis_scans(), 1);

    let y_wide = line_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(1.0, 10.0),
        Point::new_raw_xy(2.0, 20.0),
        Point::new_raw_xy(3.0, 30.0),
    ]);
    reset_source_ordinate_axis_scans();
    let mut work = Unmetered;
    assert!(
        preferred_source_cut(&y_wide, y_wide.bounds().unwrap(), 4, false, &mut work)
            .unwrap()
            .is_some_and(|(split_x, cut)| !split_x && (0.0..30.0).contains(&cut))
    );
    assert_eq!(source_ordinate_axis_scans(), 1);

    let equal_extents = line_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(10.0, 1.0),
        Point::new_raw_xy(1.0, 10.0),
        Point::new_raw_xy(9.0, 9.0),
    ]);
    reset_source_ordinate_axis_scans();
    let mut work = Unmetered;
    assert!(
        preferred_source_cut(
            &equal_extents,
            equal_extents.bounds().unwrap(),
            4,
            false,
            &mut work,
        )
        .unwrap()
        .is_some_and(|(split_x, _)| split_x)
    );
    assert_eq!(source_ordinate_axis_scans(), 1);
}

#[test]
fn preferred_axis_falls_back_only_when_it_has_no_representable_cut() {
    let adjacent = f64::from_bits(1.0_f64.to_bits() + 1);
    let alternate_only = line_shape(&[
        Point::new_raw_xy(1.0, 0.0),
        Point::new_raw_xy(adjacent, 2.5e-17),
        Point::new_raw_xy(1.0, 5.0e-17),
        Point::new_raw_xy(adjacent, 1.0e-16),
    ]);
    reset_source_ordinate_axis_scans();
    let mut work = Unmetered;
    assert!(
        preferred_source_cut(
            &alternate_only,
            alternate_only.bounds().unwrap(),
            4,
            false,
            &mut work,
        )
        .unwrap()
        .is_some_and(|(split_x, cut)| !split_x && cut > 0.0 && cut < 1.0e-16)
    );
    assert_eq!(source_ordinate_axis_scans(), 2);

    let neither_axis = line_shape(&[
        Point::new_raw_xy(1.0, 1.0),
        Point::new_raw_xy(adjacent, adjacent),
        Point::new_raw_xy(1.0, 1.0),
        Point::new_raw_xy(adjacent, adjacent),
    ]);
    reset_source_ordinate_axis_scans();
    let mut work = Unmetered;
    assert_eq!(
        preferred_source_cut(
            &neither_axis,
            neither_axis.bounds().unwrap(),
            4,
            false,
            &mut work,
        )
        .unwrap(),
        None
    );
    assert_eq!(source_ordinate_axis_scans(), 2);
}

#[test]
fn preferred_axis_refusal_precedes_the_alternate_axis_scan() {
    let adjacent = f64::from_bits(1.0_f64.to_bits() + 1);
    let shape = line_shape(&[
        Point::new_raw_xy(1.0, 0.0),
        Point::new_raw_xy(adjacent, 2.5e-17),
        Point::new_raw_xy(1.0, 5.0e-17),
        Point::new_raw_xy(adjacent, 1.0e-16),
    ]);
    let bounds = shape.bounds().unwrap();
    reset_source_ordinate_axis_scans();
    let mut counting = CountingWork::default();
    assert_eq!(
        source_cut(&shape, true, bounds, 4, false, &mut counting).unwrap(),
        None
    );
    assert_eq!(source_ordinate_axis_scans(), 1);

    reset_source_ordinate_axis_scans();
    let mut work = RemainingWork {
        remaining: counting.charged,
        refused: None,
    };
    assert!(
        preferred_source_cut(&shape, bounds, 4, false, &mut work).is_err(),
        "the preferred axis account cannot refuse and then enter the alternate scan"
    );
    assert_eq!(source_ordinate_axis_scans(), 1);
    assert_eq!(work.refused, Some(4));
}

#[test]
fn preferred_axis_vertex_retry_keeps_the_bounds_midpoint_first() {
    let shape = line_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(10.0, 1.0),
        Point::new_raw_xy(20.0, 2.0),
        Point::new_raw_xy(30.0, 3.0),
    ]);
    reset_source_ordinate_axis_scans();
    let bounds = shape.bounds().unwrap();
    let mut work = Unmetered;
    assert_eq!(
        preferred_source_cut(&shape, bounds, 4, true, &mut work).unwrap(),
        Some((true, f64::midpoint(bounds.minx(), bounds.maxx())))
    );
    assert_eq!(source_ordinate_axis_scans(), 0);
}

#[test]
fn recursive_subdivision_keeps_each_child_count_with_its_shape() {
    let mut points = (0..32)
        .map(|index| {
            let angle = f64::from(index) * std::f64::consts::TAU / 32.0;
            Point::new_raw_xy(angle.cos(), angle.sin())
        })
        .collect::<Vec<_>>();
    points.push(points[0]);
    let shape = ring_shape(&points);

    reset_subdivision_work();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();

    let (work_items, splits) = subdivision_work();
    assert!(work_items > 3);
    assert!(splits > 1);
    let mut counts = ShapeCountQuery::default();
    assert!(
        parts
            .iter()
            .all(|part| counts.coordinates(part).is_ok_and(|count| count <= 8))
    );
}

#[test]
fn source_gap_search_skips_an_unrepresentable_cluster_gap() {
    let mut points = Vec::new();
    for index in 0..8 {
        points.push(Point::new_raw_xy(
            f64::from_bits(1.0_f64.to_bits() + index),
            0.0,
        ));
    }
    points.push(Point::new_raw_xy(1_000_000.0, 0.0));
    let shape = Shape::multi_point(
        crate::geometry::CoordinateAxes::XY,
        CoordSeq::try_from_points(&points).unwrap(),
    );
    reset_partition_calls();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(partition_calls(), 1);
    assert!(parts.iter().all(|part| !part.is_empty()));
}

#[test]
fn adjacent_sub_ulp_line_uses_coordinate_sequence_cuts() {
    let adjacent = f64::from_bits(1.0_f64.to_bits() + 1);
    let points = (0..9)
        .map(|index| Point::new_raw_xy(if index % 2 == 0 { 1.0 } else { adjacent }, 0.0))
        .collect::<Vec<_>>();
    let shape = line_shape(&points);
    reset_partition_calls();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert_eq!(parts.len(), 2);
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    assert_eq!(partition_calls(), 0);
}

#[test]
fn source_ordinate_dedup_merges_signed_zero_and_keeps_adjacent_values() {
    let adjacent = f64::from_bits(1.0_f64.to_bits() + 1);
    let shape = line_shape(&[
        Point::new_raw_xy(-0.0, 0.0),
        Point::new_raw_xy(-30.0, 0.0),
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(-10.0, 0.0),
        Point::new_raw_xy(1.0, 0.0),
        Point::new_raw_xy(adjacent, 0.0),
    ]);

    let ordinates = source_ordinates(&shape, true, 6, &mut Unmetered).unwrap();

    assert_eq!(ordinates.len(), 5);
    assert_eq!(ordinates[0].to_bits(), (-30.0_f64).to_bits());
    assert_eq!(ordinates[1].to_bits(), (-10.0_f64).to_bits());
    assert_eq!(ordinates[2].abs().to_bits(), 0.0_f64.to_bits());
    assert_eq!(ordinates[3].to_bits(), 1.0_f64.to_bits());
    assert_eq!(ordinates[4].to_bits(), adjacent.to_bits());
}

fn geographic_member_line(identity: f64) -> Shape {
    let coordinates = CoordSeq::try_from_vecs(
        vec![0.0, 0.0],
        vec![0.0, 0.0],
        Some(vec![identity, identity]),
        None,
    )
    .unwrap();
    Shape::LineString(LineSeq::from_proven(coordinates))
}

fn shared_repeated_lines(depth: usize) -> Shape {
    let first = geographic_member_line(10.0);
    let second = geographic_member_line(20.0);
    let mut branch = Shape::geometry_collection(vec![first, second]).unwrap();
    for _ in 0..depth {
        branch = Shape::geometry_collection(vec![branch]).unwrap();
    }
    Shape::geometry_collection(vec![branch.clone(), branch]).unwrap()
}

fn expand_collection_owners(shape: &Shape) -> Shape {
    match shape {
        Shape::GeometryCollection(collection) => Shape::geometry_collection(
            collection
                .as_slice()
                .iter()
                .map(expand_collection_owners)
                .collect(),
        )
        .unwrap(),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::Empty(..) => shape.clone(),
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    }
}

#[rstest::rstest]
#[case::depth_4(4)]
#[case::depth_8(8)]
#[case::depth_16(16)]
fn geographic_shared_line_subdivision_matches_expanded_occurrences(#[case] depth: usize) {
    let longitude =
        crate::geographic::AngularFactor::try_new("longitude", std::f64::consts::PI / 180.0)
            .unwrap();
    let latitude =
        crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 180.0)
            .unwrap();
    let frame = GeographicFrame::try_new(longitude, latitude, 0.0).unwrap();
    let no_metric = || -> Result<&crs::GeodesicMetric> {
        Err(crs::CrsError::invalid(
            "unexpected source-arc metric access",
        ))
    };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(frame),
        Some(&no_metric),
    );

    let shared = shared_repeated_lines(depth);
    let expanded = expand_collection_owners(&shared);
    let shared_parts = shared
        .subdivide_with_context(2, false, &context)
        .expect("geographic-frame shared subdivision succeeds");
    let expanded_parts = expanded
        .subdivide_with_context(2, false, &context)
        .expect("expanded geographic-frame subdivision succeeds");
    let wkb = |parts: &[Shape]| {
        parts
            .iter()
            .map(|part| crate::io::to_wkb(part, None, false).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(shared_parts.len(), 4, "shared depth {depth}");
    assert_eq!(wkb(&shared_parts), wkb(&expanded_parts), "depth {depth}");
}

#[rstest::rstest]
#[case::depth_40(40)]
#[case::depth_128(128)]
fn geographic_deep_shared_polygon_subdivision_keeps_support(#[case] depth: usize) {
    let base = crate::io::parse_wkt("POLYGON ((0 0,1 0,1 1,0 1,0 0))").unwrap();
    let longitude =
        crate::geographic::AngularFactor::try_new("longitude", std::f64::consts::PI / 180.0)
            .unwrap();
    let latitude =
        crate::geographic::AngularFactor::try_new("latitude", std::f64::consts::PI / 2000.0)
            .unwrap();
    let frame = GeographicFrame::try_new(longitude, latitude, 0.0).unwrap();
    let no_metric = || -> Result<&crs::GeodesicMetric> {
        Err(crs::CrsError::invalid(
            "unexpected source-arc metric access",
        ))
    };
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(frame),
        Some(&no_metric),
    );

    let mut shared = base;
    for _ in 0..depth {
        shared = Shape::geometry_collection(vec![shared.clone(), shared])
            .expect("shared collection depth is admitted");
    }
    let parts = shared
        .subdivide_with_context(8, false, &context)
        .expect("deep geographic subdivision succeeds");
    assert!(!parts.is_empty(), "depth {depth}");
    let parts_union = Shape::union_all_topo(
        &parts,
        crate::geometry::TopologyDomain::Chart(frame),
        crate::geometry::Strictness::Lenient,
    )
    .expect("deep geographic subdivision parts union");
    approx::assert_relative_eq!(parts_union.area(), 1.0, max_relative = 64.0 * f64::EPSILON);

    let source_union = Shape::union_all_topo(
        &[&shared],
        crate::geometry::TopologyDomain::Chart(frame),
        crate::geometry::Strictness::Lenient,
    )
    .expect("deep geographic source union");
    approx::assert_relative_eq!(source_union.area(), 1.0, max_relative = 64.0 * f64::EPSILON);
}

#[test]
fn over_budget_clipped_multipart_children_are_revisited_by_member() {
    let shape =
        crate::io::parse_wkt("POLYGON((0 0,20 0,20 20,0 20,0 0),(0 0,5 2,2 5,0 0))").unwrap();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    let mut counts = ShapeCountQuery::default();
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
}

#[test]
fn over_budget_multipolygon_is_separated_before_spatial_partitioning() {
    let shape = crate::io::parse_wkt(
        "MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 10,20 10,20 20,10 20,10 10)))",
    )
    .unwrap();
    reset_partition_calls();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert_eq!(parts.len(), 2);
    assert!(parts.iter().all(|part| matches!(part, Shape::Polygon(_))));
    assert_eq!(partition_calls(), 0);
}

#[test]
fn mixed_dimension_subdivision_keeps_each_selected_dimension() {
    let polygon = ring_shape(&[
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(2.0, 0.0),
        Point::new_raw_xy(2.0, 2.0),
        Point::new_raw_xy(0.0, 2.0),
        Point::new_raw_xy(0.0, 0.0),
    ]);
    let line = line_shape(&[Point::new_raw_xy(-1.0, 1.0), Point::new_raw_xy(3.0, 1.0)]);
    let shape = Shape::geometry_collection(vec![
        Shape::Point(Point::new_raw_xy(1.0, 1.0)),
        line,
        polygon,
    ])
    .unwrap();
    let parts = shape
        .subdivide_with_context(7, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert!(parts.len() >= 2);
    assert!(parts.iter().all(|part| !part.is_empty()));
    assert!(parts.iter().any(|part| {
        matches!(part, Shape::GeometryCollection(_))
            || matches!(part, Shape::Polygon(_))
            || matches!(part, Shape::LineString(_))
    }));
}

#[test]
fn exact_seam_rounding_and_zm_resolution_are_shared() {
    let coordinates = CoordSeq::try_from_vecs(
        vec![0.0, 1.0, 2.0, 2.0, 2.0, 1.0, 0.0, 0.0, 0.0],
        vec![0.0, 0.0, 0.0, 1.0, 2.0, 2.0, 2.0, 1.0, 0.0],
        Some(vec![0.0, 10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 0.0]),
        Some(vec![
            100.0, 110.0, 120.0, 130.0, 140.0, 150.0, 160.0, 170.0, 100.0,
        ]),
    )
    .unwrap();
    let shape = Shape::Polygon(Polygon::new(
        Ring::from_closed(coordinates).unwrap(),
        Vec::new(),
    ));
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert_eq!(parts.len(), 2);
    let source = all_points(&shape);
    let mut new_shared = 0;
    for left in all_points(&parts[0]) {
        for right in all_points(&parts[1]) {
            if left.x.to_bits() != right.x.to_bits() || left.y.to_bits() != right.y.to_bits() {
                continue;
            }
            assert_eq!(left.z().map(f64::to_bits), right.z().map(f64::to_bits));
            assert_eq!(left.m().map(f64::to_bits), right.m().map(f64::to_bits));
            if !source.iter().any(|point| {
                point.x.to_bits() == left.x.to_bits() && point.y.to_bits() == left.y.to_bits()
            }) {
                new_shared += 1;
            }
        }
    }
    assert!(new_shared > 0);
}

#[rstest::rstest]
#[case::polygon_0_0_1_0_2_0_3_0_4_0_4_4_0_4_0_0_2_1_3_1_3_2_2_2_2_1(
    "POLYGON ((0 0,1 0,2 0,3 0,4 0,4 4,0 4,0 0),(2 1,3 1,3 2,2 2,2 1))"
)]
#[case::polygon_0_0_4_0_2_0_0_0_1_1_3_1_3_3_1_3_1_1(
    "POLYGON ((0 0,4 0,2 0,0 0),(1 1,3 1,3 3,1 3,1 1))"
)]
fn tangent_holes_and_collapsed_support_follow_exact_selection(#[case] wkt: &'static str) {
    let shape = crate::io::parse_wkt(wkt).unwrap();
    let parts = shape
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    assert!(!parts.is_empty(), "{wkt}");
    assert!(parts.iter().all(|part| !part.is_empty()), "{wkt}");
}

#[test]
fn subdivision_uses_distinct_ordinates_for_mixed_shared_multiplicity() {
    let rectangle = |min_x, max_x| {
        ring_shape(&[
            Point::new_raw_xy(min_x, 0.0),
            Point::new_raw_xy(max_x, 0.0),
            Point::new_raw_xy(max_x, 1.0),
            Point::new_raw_xy(min_x, 1.0),
            Point::new_raw_xy(min_x, 0.0),
        ])
    };
    let first = Shape::geometry_collection(vec![rectangle(0.0, 2.0)]).unwrap();
    let nested = Shape::geometry_collection(vec![first.clone(), rectangle(10.0, 12.0)]).unwrap();
    let shared = Shape::geometry_collection(vec![first, nested]).unwrap();
    let expanded = crate::io::parse_wkb(
        &crate::io::to_wkb(&shared, None, false).expect("shared input serializes"),
    )
    .expect("unshared expansion parses")
    .shape;

    let shared_parts = shared
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    let expanded_parts = expanded
        .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
        .unwrap();
    let wkb = |parts: &[Shape]| {
        parts
            .iter()
            .map(|part| crate::io::to_wkb(part, None, false).unwrap())
            .collect::<Vec<_>>()
    };
    let shared_parts_wkb = wkb(&shared_parts);
    assert_eq!(shared_parts_wkb, wkb(&expanded_parts));
    assert_eq!(
        shared_parts_wkb,
        wkb(&shared
            .subdivide_with_context(8, false, &crate::geometry::SourceArcContext::cartesian())
            .unwrap())
    );

    let mut counts = ShapeCountQuery::default();
    assert!(shared_parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    let source_union = Shape::union_all_topo(
        &[&shared],
        crate::geometry::TopologyDomain::Cartesian,
        crate::geometry::Strictness::Lenient,
    )
    .unwrap();
    let parts_union = Shape::union_all_topo(
        &shared_parts,
        crate::geometry::TopologyDomain::Cartesian,
        crate::geometry::Strictness::Lenient,
    )
    .unwrap();
    assert_eq!(
        crate::io::to_wkb(&source_union, None, false).unwrap(),
        crate::io::to_wkb(&parts_union, None, false).unwrap()
    );
}
