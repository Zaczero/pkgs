//! Same-owner selection, native-query lifetime and original-row controls.

use gometry_spherical_sys::{Ray, SelectedQuery};

use super::super::SelectedSphericalComplex;
use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::space::DirectedRegionAdmission;
use crate::geometry::{SelectedNormalSearch, Shape, TopologyDomain};

fn shape(wkt: &str) -> crate::geometry::Shape {
    crate::io::parse_wkt(wkt).unwrap()
}

/// The fixtures use identically directed shell and hole records that cancel.
fn cancelled_polygon(wkt: &str) -> Shape {
    use crate::geometry::Polygon;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let Shape::Polygon(polygon) = shape(wkt) else {
        unreachable!("the cancellation fixture is a polygon");
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
        polygon
            .holes()
            .map(|ring| SurfaceRing::new(ring.clone(), SurfaceSide::Right))
            .collect(),
    ))
}

fn source_metric() -> crate::crs::GeodesicMetric {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    crate::crs::GeodesicMetric::from_model(&model).unwrap()
}

/// Build general original rows using the same selected-source owner as consumers.
struct SupportSource(SelectedSphericalComplex);

impl SupportSource {
    fn build(shapes: &[Shape], domain: TopologyDomain) -> crate::error::Result<Self> {
        let TopologyDomain::Spherical(frame) = domain else {
            unreachable!("these controls use a spherical source");
        };
        let admitted = DirectedRegionAdmission::default().admit_shapes(shapes, |_| true);
        SelectedSphericalComplex::build_rows(admitted.as_deref().unwrap_or(shapes), frame).map(Self)
    }

    fn union_support(&self) -> SelectedSphericalSupport<'_> {
        self.0.support_view()
    }

    fn partition_supports(
        &self,
        owners: &[Option<usize>],
        count: usize,
    ) -> crate::error::Result<Vec<SelectedSphericalSupport<'_>>> {
        let source = self.0.support_view();
        SelectedSphericalSupport::partition(source.cells, source.rows, owners, count)
    }
}

fn covers(query: &mut SelectedQuery<'_>, ray: [f64; 3]) -> bool {
    // SAFETY: callers provide exact finite coordinate-axis unit directions.
    unsafe { query.covers_point(Ray { coordinates: ray }) }.unwrap()
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn original_site_fields_exclude_other_positions_at_the_same_encoded_node() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape(
            "MULTIPOINT ZM ((0 0 10 7),(1e-322 0 90 8),(0 0 30 7))",
        )],
        domain,
    )
    .unwrap();
    let support = coverage.union_support();
    let layout = support.layout();
    let [node] = layout.points.as_slice() else {
        panic!("the input directions collapse to one native node");
    };
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let first = support
        .resolve_original_site(
            *node,
            Point::new_raw_xy(0.0, 0.0),
            CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    assert_eq!(first.z(), Some(20.0));
    assert_eq!(first.m(), Some(7.0));
    let other = support
        .resolve_original_site(
            *node,
            Point::new_raw_xy(1e-322, 0.0),
            CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    assert_eq!(other.z(), Some(90.0));
    assert_eq!(other.m(), Some(8.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn original_point_sites_survive_native_line_absorption() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape(
            "GEOMETRYCOLLECTION(POINT(0 1e-322),LINESTRING(0 0,1 0))",
        )],
        domain,
    )
    .unwrap();
    let support = coverage.union_support();
    assert!(support.layout().points.is_empty());
    let sites = support.original_sites().expect("original union view");
    assert_eq!(sites.len(), 1);
    assert_eq!([sites[0].1.x, sites[0].1.y], [0.0, 1e-322]);
    assert!(!support.has_native_point(sites[0].0));
    assert!(support.area_boundary().original_sites().is_none());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_source_intervals_follow_selected_isolated_nodes() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(&[shape("LINESTRING(0 0,1e-322 0)")], domain).unwrap();
    let support = coverage.union_support();
    let collapsed = support.collapsed_sources();
    assert_eq!(collapsed.len(), 1);
    let selected = &collapsed[0];
    let binding = selected.binding();
    assert_eq!(binding.input_images(), [selected.node(); 2]);
    assert_eq!(binding.interval(), Some([0.0, 1.0]));
    let (_, path) = support
        .sources()
        .original_edge_path(binding.root().index())
        .unwrap();
    let [first, last] = path.edge_points(binding.root().index());
    assert_ne!(first.x.to_bits(), last.x.to_bits());
    assert!(support.spans().next().is_none());
    assert!(
        coverage
            .union_support()
            .area_boundary()
            .collapsed_sources()
            .is_empty()
    );
    let owners = vec![None; support.cells.face_count()];
    for partition in coverage.partition_supports(&owners, 1).unwrap() {
        assert!(partition.collapsed_sources().is_empty());
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn incident_noncollapsed_arcs_do_not_become_collapsed_candidates() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape("GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(0 0,1 0))")],
        domain,
    )
    .unwrap();
    assert!(coverage.union_support().collapsed_sources().is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn selected_point_does_not_revive_cancelled_same_row_ring_fragments() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[Shape::geometry_collection(vec![
            shape("POINT(0 0)"),
            cancelled_polygon("POLYGON((0 0,1e-322 0,0 1e-322,0 0),(0 0,1e-322 0,0 1e-322,0 0))"),
        ])
        .unwrap()],
        domain,
    )
    .unwrap();
    let support = coverage.union_support();
    assert_eq!(support.layout().points.len(), 1);
    assert!(support.collapsed_sources().is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_line_attached_to_continuation_is_not_lost_by_point_absorption() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(&[shape("LINESTRING(0 0,1e-322 0,1 0)")], domain).unwrap();
    let union = coverage.union_support();
    assert!(union.layout().points.is_empty());
    assert_eq!(union.collapsed_sources().len(), 1);
    let spans = union
        .spans()
        .map(|span| (span.world_dart() / 2) as usize)
        .collect::<Vec<_>>();
    assert!(!spans.is_empty());
    let linework = SelectedSphericalSupport::linework(union.cells, union.rows, Some(0), &spans);
    assert!(linework.collapsed_sources().is_empty());
    assert!(
        coverage
            .union_support()
            .area_boundary()
            .collapsed_sources()
            .is_empty()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn another_rows_selected_point_does_not_admit_cancelled_ring_intervals() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[
            cancelled_polygon("POLYGON((0 0,1e-322 0,0 1e-322,0 0),(0 0,1e-322 0,0 1e-322,0 0))"),
            shape("POINT(0 0)"),
        ],
        domain,
    )
    .unwrap();
    assert!(coverage.union_support().collapsed_sources().is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_sample_fields_follow_original_arcs_not_shared_ray_nodes() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape(
            "GEOMETRYCOLLECTION Z(LINESTRING Z(0 0 0,1e-322 0 20),LINESTRING Z(1e-322 0 60,0 0 40),POINT Z(0 1e-322 1000))",
        )],
        domain,
    ).unwrap();
    let view = coverage.union_support();
    let original = view
        .collapsed_sources()
        .into_iter()
        .find(|source| source.binding().root().index() == 0)
        .unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &original,
            &crate::geometry::ExactRational::from_f64(0.5),
            Point::new_raw_xy(1e-322 * 0.5, 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZ,
            &context,
        )
        .unwrap();
    assert_eq!(resolved.x, 1e-322 * 0.5);
    assert_eq!(resolved.y, 0.0);
    assert_eq!(resolved.z(), Some(30.0));
}

#[rstest::rstest]
#[case::retained_start(crate::geometry::PointEdgeSampleOrigin::Start, 141.5, Some(7.0))]
#[case::rounded_interior(crate::geometry::PointEdgeSampleOrigin::Interior, 84.0, None)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_control_fields_keep_actual_sample_origin(
    #[case] origin: crate::geometry::PointEdgeSampleOrigin,
    #[case] expected_z: f64,
    #[case] expected_m: Option<f64>,
) {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape(
            "GEOMETRYCOLLECTION ZM(LINESTRING ZM(0 0 0 7,1e-322 0 20 27),LINESTRING ZM(1e-322 0 60 47,0 0 40 7),LINESTRING ZM(0 0 80 7,0 1e-322 100 17),LINESTRING ZM(0 0 120 7,0 0 160 7),POINT ZM(0 0 200 7),LINESTRING ZM(-1e-322 0 200 7,1e-322 0 224 7),LINESTRING ZM(0 -1e-322 300 7,0 1e-322 340 7))",
        )],
        domain,
    ).unwrap();
    let view = coverage.union_support();
    let original = view
        .collapsed_sources()
        .into_iter()
        .find(|source| source.binding().root().index() == 0)
        .unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &original,
            &crate::geometry::ExactRational::zero(),
            Point::new_raw_xy(0.0, 0.0),
            origin,
            CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    assert_eq!(resolved.z(), Some(expected_z));
    assert_eq!(resolved.m(), expected_m);
}

#[rstest::rstest]
#[case::inside_overlap(0.75, 12, 70.0)]
#[case::outside_overlap(0.25, 4, 10.0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_sample_fields_follow_different_endpoint_overlap(
    #[case] parameter: f64,
    #[case] native_bits: u64,
    #[case] expected_z: f64,
) {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let first_end = f64::from_bits(16);
    let overlap_start = f64::from_bits(8);
    let overlap_end = f64::from_bits(24);
    let frame = GeographicFrame::crs84();
    let ray = |x| {
        super::super::publication::site(frame, Point::new_raw_xy(x, 0.0))
            .unwrap()
            .ray
    };
    assert_eq!(ray(0.0), ray(first_end));
    assert_eq!(ray(0.0), ray(overlap_end));
    let input = shape(&format!(
        "GEOMETRYCOLLECTION Z(LINESTRING Z(0 0 0,{first_end:e} 0 40),LINESTRING Z({overlap_start:e} 0 100,{overlap_end:e} 0 140))"
    ));
    let coverage = SupportSource::build(&[input], domain).unwrap();
    let view = coverage.union_support();
    let selected = view.collapsed_sources();
    let original = selected
        .iter()
        .find(|source| source.binding().root().index() == 0)
        .unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            original,
            &crate::geometry::ExactRational::from_f64(parameter),
            Point::new_raw_xy(f64::from_bits(native_bits), 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZ,
            &context,
        )
        .unwrap();
    assert_eq!(resolved.z(), Some(expected_z));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn exact_axis_interior_includes_an_original_control_before_publication() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let width = f64::from_bits(16);
    let middle = width * 0.5;
    let frame = GeographicFrame::crs84();
    assert_eq!(
        super::super::publication::site(frame, Point::new_raw_xy(0.0, 0.0))
            .unwrap()
            .ray,
        super::super::publication::site(frame, Point::new_raw_xy(width, 0.0))
            .unwrap()
            .ray
    );
    let input = shape(&format!(
        "GEOMETRYCOLLECTION ZM(LINESTRING ZM(0 0 0 5,{width:e} 0 100 5),POINT ZM({middle:e} 0 200 5))"
    ));
    let coverage = SupportSource::build(&[input], domain).unwrap();
    let view = coverage.union_support();
    let original = view.collapsed_sources().into_iter().next().unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &original,
            &crate::geometry::ExactRational::from_f64(0.5),
            Point::new_raw_xy(middle, 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    assert_eq!(resolved.z(), Some(125.0));
    assert_eq!(resolved.m(), Some(5.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn collapsed_nonaxis_midpoint_recovers_intersecting_original_contributors() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let width = f64::from_bits(16);
    let distractor = f64::from_bits(8);
    let frame = GeographicFrame::crs84();
    assert_eq!(
        super::super::publication::site(frame, Point::new_raw_xy(-width, -width))
            .unwrap()
            .ray,
        super::super::publication::site(frame, Point::new_raw_xy(width, width))
            .unwrap()
            .ray
    );
    assert_eq!(
        super::super::publication::site(frame, Point::new_raw_xy(0.0, 0.0))
            .unwrap()
            .ray,
        super::super::publication::site(frame, Point::new_raw_xy(distractor, 0.0))
            .unwrap()
            .ray
    );
    let input = shape(&format!(
        "GEOMETRYCOLLECTION Z(LINESTRING Z(-{width:e} -{width:e} 0,{width:e} {width:e} 20),LINESTRING Z(-{width:e} {width:e} 100,{width:e} -{width:e} 120),POINT Z(0 0 200),POINT Z({distractor:e} 0 1000))"
    ));
    let coverage = SupportSource::build(&[input], domain).unwrap();
    let view = coverage.union_support();
    let original = view
        .collapsed_sources()
        .into_iter()
        .find(|source| source.binding().root().index() == 0)
        .unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &original,
            &crate::geometry::ExactRational::from_f64(0.5),
            Point::new_raw_xy(0.0, 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZ,
            &context,
        )
        .unwrap();
    let expected = 320.0 / 3.0;
    assert!((resolved.z().unwrap() - expected).abs() <= 4.0 * f64::EPSILON * expected);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn constant_original_interval_keeps_both_vertex_records_at_an_interior_sample() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage =
        SupportSource::build(&[shape("LINESTRING ZM(0 0 0 0,0 0 100 100)")], domain).unwrap();
    let view = coverage.union_support();
    let original = view.collapsed_sources().into_iter().next().unwrap();
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &original,
            &crate::geometry::ExactRational::from_f64(0.3),
            Point::new_raw_xy(0.0, 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    assert_eq!(resolved.z(), Some(50.0));
    assert_eq!(resolved.m(), None);
}

#[rstest::rstest]
#[case::same_row(true)]
#[case::separate_rows(false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn cancelled_arcs_remain_field_contributors_at_a_selected_sample(#[case] same_row: bool) {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let line = "LINESTRING Z(0 0 0,1e-322 0 0)";
    let polygon = "POLYGON Z((0 0 1000,1e-322 0 1000,0 0 1000,0 0 1000),(0 0 1000,1e-322 0 1000,0 0 1000,0 0 1000))";
    let inputs = if same_row {
        vec![Shape::geometry_collection(vec![shape(line), cancelled_polygon(polygon)]).unwrap()]
    } else {
        vec![shape(line), cancelled_polygon(polygon)]
    };
    let coverage = SupportSource::build(&inputs, domain).unwrap();
    let view = coverage.union_support();
    let selected = view.collapsed_sources();
    assert_eq!(selected.len(), 1, "cancelled rings are not metric curves");
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let resolved = view
        .resolve_collapsed_sample(
            &selected[0],
            &crate::geometry::ExactRational::from_f64(0.5),
            Point::new_raw_xy(1e-322 * 0.5, 0.0),
            crate::geometry::PointEdgeSampleOrigin::Interior,
            CoordinateAxes::XYZ,
            &context,
        )
        .unwrap();
    let z = resolved.z().unwrap();
    assert!(
        z > 0.0 && z < 1000.0,
        "both the line and incident cancelled records contribute"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn native_field_locations_include_cancelled_nonaxis_incidents_across_rows() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(&[
        shape("LINESTRING Z(0 0 0,2 1 0)"),
        cancelled_polygon("POLYGON Z((0 0 1000,2 1 1000,1 2 1000,0 0 1000),(0 0 1000,2 1 1000,1 2 1000,0 0 1000))"),
    ], domain).unwrap();
    let view = coverage.union_support();
    let span = view
        .spans()
        .find(|span| {
            span.source_bindings()
                .any(|(binding, _)| binding.row() == 0)
        })
        .unwrap();
    assert!(
        span.source_bindings()
            .all(|(binding, _)| binding.row() == 0)
    );
    assert!(
        span.attribute_bindings()
            .any(|(binding, _)| binding.row() == 1)
    );
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let weights = [
        crate::geometry::ExactDyadic::one(),
        crate::geometry::ExactDyadic::one(),
    ];
    let location = span.interior_location(span.nodes(), &weights).unwrap();
    let resolved = view
        .resolve_source_location(&location, CoordinateAxes::XYZ, &context)
        .unwrap();
    let expected = 2000.0 / 3.0;
    // Three original edge occurrences contribute equal-weight constant fields.
    assert!((resolved.z().unwrap() - expected).abs() <= 4.0 * f64::EPSILON * expected);
    let node = view
        .original_bindings()
        .find(|binding| binding.root().index() == 0)
        .unwrap()
        .input_images()[0];
    let aggregate = view
        .resolve_sites(&[node], CoordinateAxes::XYZ, None, &context)
        .unwrap();
    assert!(aggregate[0].z().unwrap() > 0.0);
    let recipient = view
        .resolve_sites(&[node], CoordinateAxes::XYZ, Some(0), &context)
        .unwrap();
    assert_eq!(recipient[0].z(), Some(0.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn native_carrier_fields_survive_a_weight_below_published_xy() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape(
            "MULTILINESTRING ZM ((0 0 0 0,90 0 1e308 1),(0 0 0 0,45 0 5e307 1))",
        )],
        domain,
    )
    .unwrap();
    let view = coverage.union_support();
    let start = view.original_bindings().next().unwrap().input_images()[0];
    let span = view
        .spans()
        .find(|span| span.nodes().contains(&start))
        .unwrap();
    let nodes = span.nodes();
    let tiny = crate::geometry::ExactDyadic::from_f64(f64::from_bits(1))
        .try_product(&crate::geometry::ExactDyadic::from_f64(1e-50))
        .unwrap();
    let weights = if nodes[0] == start {
        [crate::geometry::ExactDyadic::one(), tiny]
    } else {
        [tiny, crate::geometry::ExactDyadic::one()]
    };
    let location = span.interior_location(nodes, &weights).unwrap();
    assert!(location.node().is_none());
    let published = location.point_xy().unwrap();
    assert_eq!([published.x, published.y], [0.0; 2]);

    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let resolved = metric
        .with_original_source_context(domain, |context| {
            view.resolve_source_location(&location, CoordinateAxes::XYZM, context)
        })
        .unwrap();
    let other = nodes[usize::from(nodes[0] == start)];
    let expected = (f64::from_bits(1) * 1e308) * 1e-50 * view.cells.node(other).1[1]
        / std::f64::consts::FRAC_PI_2;
    assert!((resolved.z().unwrap() / expected - 1.0).abs() < 1e-10);
    assert!(
        resolved.m().is_none(),
        "distinct unqualified M functions do not agree merely because both round to endpoint zero"
    );

    let walks = view.source_walks().unwrap();
    let mut visits = Vec::new();
    walks.visits(&location, &mut visits).unwrap();
    let requests = visits
        .iter()
        .map(|visit| location.field_request(visit))
        .collect::<crate::error::Result<Vec<_>>>()
        .unwrap();
    let walked = metric
        .with_original_source_context(domain, |context| {
            view.resolve_original_requests(published, CoordinateAxes::XYZM, requests, context)
        })
        .unwrap();
    assert!((walked.z().unwrap() / expected - 1.0).abs() < 1e-10);
    assert!(
        walked.m().is_none(),
        "original-walk field requests retain the same unqualified inverse obligation"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn partition_queries_outlive_temporary_views_and_keep_distinct_regions() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[
            shape("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))"),
            shape("POLYGON((80 -10,100 -10,100 10,80 10,80 -10))"),
        ],
        domain,
    )
    .unwrap();
    let union = coverage.union_support();
    let labels = (0..union.cells.face_count())
        .map(|face| (0..2).find(|&row| union.rows.face(row, face as u32)))
        .collect::<Vec<_>>();
    let (mut left, mut right) = {
        let views = coverage.partition_supports(&labels, 2).unwrap();
        (
            views[0].selected_query().unwrap(),
            views[1].selected_query().unwrap(),
        )
    };
    // The views and their selected endpoint vectors are gone. Both native
    // indexes still borrow the coverage's one unchanged canonical ray table.
    assert!(covers(&mut left, [1.0, 0.0, 0.0]));
    assert!(!covers(&mut left, [0.0, 1.0, 0.0]));
    assert!(covers(&mut right, [0.0, 1.0, 0.0]));
    assert!(!covers(&mut right, [1.0, 0.0, 0.0]));
    let mut query = { coverage.union_support().selected_query().unwrap() };
    assert!(covers(&mut query, [1.0, 0.0, 0.0]));
    assert!(covers(&mut query, [0.0, 1.0, 0.0]));
    assert!(!covers(&mut query, [-1.0, 0.0, 0.0]));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn area_boundary_view_keeps_original_edges_without_filled_membership() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[shape("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))")],
        domain,
    )
    .unwrap();
    let mut filled = coverage.union_support().selected_query().unwrap();
    let boundary = coverage.union_support().area_boundary();
    let source = boundary
        .spans()
        .next()
        .unwrap()
        .eligible_sources()
        .next()
        .unwrap()
        .0;
    let node = boundary
        .original_images(RootId::from_index(u32::try_from(source).unwrap()))
        .unwrap()[0];
    let mut query = boundary.selected_query().unwrap();
    let endpoint = boundary.node(node).1;
    // Native queries retain only the external cell rays, not even the layout
    // subsequently returned to its canonical publication owner.
    drop(boundary.into_layout());
    assert!(covers(&mut filled, [1.0, 0.0, 0.0]));
    assert!(!covers(&mut query, [1.0, 0.0, 0.0]));
    assert!(
        // SAFETY: this endpoint is an existing admitted canonical near-unit ray.
        unsafe {
            query.covers_point(Ray {
                coordinates: endpoint,
            })
        }
        .unwrap()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
fn union_nearest_search_includes_the_second_original_coverage_row() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(
        &[
            shape("POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))"),
            shape("POLYGON((80 -10,100 -10,100 10,80 10,80 -10))"),
        ],
        domain,
    )
    .unwrap();
    let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("geographic metric")
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(7.0).unwrap(),
    ));
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let mut search = SelectedNormalSearch::new(coverage.union_support(), &metric).unwrap();
    assert_eq!(
        search.search(Point::new_raw_xy(90.0, 0.0), None).unwrap().0,
        Some(0.0)
    );
    // The nearest point is the interior of row 1's meridian at longitude 80,
    // not any boundary of row 0 near longitude 0.
    let expected = 7.0 * 5.0_f64.to_radians();
    let bounds = search
        .search_bounds(Point::new_raw_xy(75.0, 0.0), 1e-5)
        .unwrap();
    assert!((bounds.estimate - expected).abs() <= 1e-5);
    assert!(bounds.lower <= expected && bounds.upper >= expected);
    assert_eq!(search.support().sources().row_count, 2);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn contributors_and_attribute_recipients_keep_original_rows_after_cancellation() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let coverage = SupportSource::build(&[
        cancelled_polygon("POLYGON M((-10 -10 90,10 -10 90,10 10 90,-10 10 90,-10 -10 90),(-10 -10 90,10 -10 90,10 10 90,-10 10 90,-10 -10 90))"),
        shape("POLYGON M((-10 -10 10,10 -10 10,10 10 10,-10 10 10,-10 -10 10))"),
        shape("POLYGON M((-10 -10 20,10 -10 20,10 10 20,-10 10 20,-10 -10 20))"),
    ], domain).unwrap();
    let view = coverage.union_support();
    let source = view
        .spans()
        .next()
        .unwrap()
        .eligible_sources()
        .next()
        .unwrap()
        .0;
    let root = RootId::from_index(u32::try_from(source).unwrap());
    assert_ne!(view.source_row(root), 0);
    let node = view.original_images(root).unwrap()[0];
    let mut scratch = Vec::new();
    let mut rows = view
        .node_bindings(node, &mut scratch)
        .map(|binding| binding.row())
        .collect::<Vec<_>>();
    rows.sort_unstable();
    rows.dedup();
    assert_eq!(rows, [1, 2], "cancelled row 0 must not contribute");
    let metric = source_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for (recipient, expected_m) in [(1, 10.0), (2, 20.0)] {
        let resolved = view
            .resolve_sites(&[node], CoordinateAxes::XYM, Some(recipient), &context)
            .unwrap();
        assert_eq!(resolved[0].m(), Some(expected_m));
    }
}
