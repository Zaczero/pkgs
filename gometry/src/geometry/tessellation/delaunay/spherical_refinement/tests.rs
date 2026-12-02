//! Constrained spherical refinement and shared scaffold tests.

use std::collections::HashSet;

use super::*;
use crate::geographic::NormalArc;

fn hull_sites(rays: [[f64; 3]; 4]) -> [HullSite; 4] {
    rays.map(|ray| HullSite {
        point: Point::new_raw_xy(ray[0], ray[1]),
        ray,
        exact_ray: ray.map(ExactDyadic::from_f64),
        source_node: None,
        source_requests: Vec::new(),
        required: false,
        eligible: false,
    })
}

fn constrained_face_triangles(rays: [[f64; 3]; 4]) -> Vec<usize> {
    let sites = hull_sites(rays);
    let [_, _, _, intersection] = &sites;
    let faces = [[0, 1, 2]];
    let face_sources = [ScaffoldFaceSources {
        chords: Vec::new(),
        crossings: [vec![3], Vec::new(), Vec::new()],
    }];
    let mut edge_sources = Vec::new();
    triangulate_scaffold_faces(
        &faces,
        &face_sources,
        &sites,
        &mut edge_sources,
        &intersection.exact_ray,
    )
    .unwrap()
    .0
}

fn undirected_edges(triangles: &[usize]) -> HashSet<(usize, usize)> {
    let mut edges = HashSet::new();
    let (triangles, remainder) = triangles.as_chunks::<3>();
    assert!(remainder.is_empty(), "a mesh has complete triangles");
    for [a, b, c] in triangles {
        for (start, end) in [(*a, *b), (*b, *c), (*c, *a)] {
            edges.insert(ordered_sites(start, end));
        }
    }
    edges
}

#[test]
fn projective_face_chart_preserves_positive_ray_scaling_at_a_constrained_crossing() {
    let base = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0], [
        2.0, 3.0, 0.0,
    ]];
    let scaled = [[7.0, 0.0, 0.0], [0.0, 11.0, 0.0], [0.0, 0.0, 5.0], [
        26.0, 39.0, 0.0,
    ]];
    let sites = hull_sites(base);
    let barycentric =
        face_barycentric([0, 1, 2], &base[3].map(ExactDyadic::from_f64), &sites).unwrap();
    let [x, y] = face_chart_coordinates([0, 1, 2], &barycentric, &sites).unwrap();
    let expected_x =
        ExactRational::new(ExactDyadic::from_f64(3.0), ExactDyadic::from_f64(5.0)).unwrap();
    assert!(x.try_cmp(&expected_x).unwrap().is_eq());
    assert!(y.try_cmp(&ExactRational::zero()).unwrap().is_eq());

    let base_triangles = constrained_face_triangles(base);
    let scaled_triangles = constrained_face_triangles(scaled);
    assert_eq!(base_triangles, scaled_triangles);
    let edges = undirected_edges(&base_triangles);
    assert!(edges.contains(&(0, 3)));
    assert!(edges.contains(&(1, 3)));
}

fn normal_arc_length_fraction(
    metric: &crate::crs::GeodesicMetric,
    frame: GeographicFrame,
    start: Point,
    end: Point,
    point: Point,
) -> f64 {
    let whole = NormalArc::from_admitted(frame, &[start, end])
        .unwrap()
        .unwrap();
    let prefix = NormalArc::from_admitted(frame, &[start, point])
        .unwrap()
        .unwrap();
    let whole = ExactRational::from_dyadic(metric.normal_arc_length(&whole).unwrap());
    let prefix = ExactRational::from_dyadic(metric.normal_arc_length(&prefix).unwrap());
    prefix.try_quotient(&whole).unwrap().round().unwrap()
}

#[test]
fn generated_mesh_site_uses_original_root_parameter_on_a_noded_partial_arc() {
    let frame = GeographicFrame::crs84();
    let original_model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let original_metric = crate::crs::GeodesicMetric::from_model(&original_model).unwrap();
    let source_metric_access = || Ok(&original_metric);
    let source_context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&source_metric_access),
    );
    let start = Point::new_axes(
        0.0,
        10.0,
        crate::geometry::ZOrdinate(Some(10.0)),
        crate::geometry::MOrdinate(Some(100.0)),
    )
    .unwrap();
    let end = Point::new_axes(
        0.0,
        80.0,
        crate::geometry::ZOrdinate(Some(90.0)),
        crate::geometry::MOrdinate(Some(220.0)),
    )
    .unwrap();
    let original_curve = SourceCurve::new([start, end], source_context).unwrap();
    let noded_point = Point::new_raw_xy(0.0, 45.0);
    let line = crate::geometry::LineSeq::try_new(
        crate::geometry::CoordSeq::try_from_points(&[start, end]).unwrap(),
    )
    .unwrap();
    let source = crate::geometry::Shape::geometry_collection(vec![
        crate::geometry::Shape::LineString(line),
        crate::geometry::Shape::Point(noded_point),
    ])
    .unwrap();
    let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
    let support = complex.support_view();
    let mut best_span = None;
    let mut span_count = 0;
    for candidate in support.spans() {
        let Some((source_id, ..)) = candidate.eligible_sources().next() else {
            continue;
        };
        // The source binding names a whole input fragment. Read the
        // noded span's actual endpoints to obtain its restricted interval.
        let from = original_curve
            .projection_parameter(candidate.sample_xy(0.0).unwrap())
            .unwrap();
        let to = original_curve
            .projection_parameter(candidate.sample_xy(1.0).unwrap())
            .unwrap();
        let width = (to - from).abs();
        span_count += 1;
        if best_span
            .as_ref()
            .is_none_or(|(_, _, _, best_width)| width > *best_width)
        {
            best_span = Some((candidate, source_id, [from, to], width));
        }
    }
    let (span, source_id, [from, to], width) = best_span.unwrap();
    assert_eq!(span_count, 2);
    assert!(
        width < 1.0,
        "the control must use a noded partial source edge"
    );
    let local_fraction = 0.25;
    let on_source_point = span.sample_xy(local_fraction).unwrap();
    let (published_point, requests) =
        root_requests_for_span(&complex, &span, on_source_point, &source_context, true).unwrap();
    let root = RootId::from_index(u32::try_from(source_id).unwrap());
    let request = requests
        .iter()
        .find(|request| request.root() == root)
        .unwrap();
    let original_parameter = request.parameter().round().unwrap();
    let root_source = complex.sources().source_root(root).unwrap();
    let root_curve = SourceCurve::from_root(root_source, source_context.metric_access()).unwrap();
    assert!(
        (original_parameter - root_curve.projection_parameter(on_source_point).unwrap()).abs()
            < 1e-14
    );
    let native_parameter = span.projection_parameter(on_source_point).unwrap();
    let old_affine_parameter = from + native_parameter * (to - from);
    assert!(
        (original_parameter - old_affine_parameter).abs() > 1e-4,
        "the control must distinguish native span fraction from original root parameter"
    );

    let mut selected_model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut selected_model else {
        panic!("CRS84 supplies a geographic metric");
    };
    *sphere = Some(crate::crs::SelectedSphere::Radius(
        crate::crs::SphereRadius::new(1.0).unwrap(),
    ));
    let selected_metric = crate::crs::GeodesicMetric::from_model(&selected_model).unwrap();
    let original_fraction = normal_arc_length_fraction(
        &original_metric,
        frame,
        start.to_xy(),
        end.to_xy(),
        published_point,
    );
    let selected_fraction = normal_arc_length_fraction(
        &selected_metric,
        frame,
        start.to_xy(),
        end.to_xy(),
        published_point,
    );
    assert!((original_fraction - selected_fraction).abs() > 1e-5);

    let resolved = complex
        .resolve_hull_mesh_sites(
            &[published_point],
            &[None],
            &[requests],
            crate::geometry::CoordinateAxes::XYZM,
            &source_context,
        )
        .unwrap();
    let resolved = resolved.first().unwrap();
    assert!((resolved.z().unwrap() - (10.0 + 80.0 * original_fraction)).abs() < 1e-8);
    assert!((resolved.m().unwrap() - (100.0 + 120.0 * original_fraction)).abs() < 1e-8);
}

#[test]
fn antipodal_auxiliary_vertex_on_a_retained_equator_span_is_source_bound() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};

    let frame = GeographicFrame::crs84();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let original_metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let metric_access = || Ok(&original_metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric_access),
    );
    let ring_points = [
        Point::new_axes(
            -120.0,
            0.0,
            crate::geometry::ZOrdinate(Some(-120.0)),
            crate::geometry::MOrdinate(Some(-120.0)),
        )
        .unwrap(),
        Point::new_axes(
            0.0,
            0.0,
            crate::geometry::ZOrdinate(Some(0.0)),
            crate::geometry::MOrdinate(Some(0.0)),
        )
        .unwrap(),
        Point::new_axes(
            100.0,
            0.0,
            crate::geometry::ZOrdinate(Some(100.0)),
            crate::geometry::MOrdinate(Some(100.0)),
        )
        .unwrap(),
        Point::new_axes(
            -120.0,
            0.0,
            crate::geometry::ZOrdinate(Some(-120.0)),
            crate::geometry::MOrdinate(Some(-120.0)),
        )
        .unwrap(),
    ];
    let complex = SelectedSphericalComplex::build(
        &crate::geometry::Shape::geometry_collection(vec![
            crate::geometry::Shape::Polygon(crate::geometry::Polygon::surface(
                SurfaceRing::new(
                    crate::geometry::Ring::try_from_closed(
                        crate::geometry::CoordSeq::try_from_points(&ring_points).unwrap(),
                    )
                    .unwrap(),
                    SurfaceSide::Right,
                ),
                Vec::new(),
            )),
            crate::geometry::Shape::Point(
                Point::new_axes(
                    0.0,
                    90.0,
                    crate::geometry::ZOrdinate(Some(500.0)),
                    crate::geometry::MOrdinate(Some(700.0)),
                )
                .unwrap(),
            ),
        ])
        .unwrap(),
        frame,
    )
    .unwrap();
    let support = complex.support_view();
    let mut seen = vec![false; support.node_count()];
    let mut source_nodes = Vec::new();
    for node in support
        .spans()
        .flat_map(|span| span.nodes())
        .chain(support.layout().points.iter().copied())
    {
        let slot = &mut seen[node as usize];
        if !*slot {
            *slot = true;
            source_nodes.push(node);
        }
    }
    let mut exterior = None;
    for (longitude, latitude) in [(30.0, 45.0), (180.0, 45.0), (30.0, -45.0), (180.0, -45.0)] {
        let candidate = Point::new_raw_xy(longitude, latitude);
        if complex.unoccupied_face_at(candidate).unwrap().is_some() {
            exterior = Some(candidate);
            break;
        }
    }
    let exterior = exterior.expect("the proper hemispherical source has an exterior point");
    let mesh = spherical_conforming_hull_mesh(
        &complex,
        &support,
        &source_nodes,
        exterior,
        SphericalSiteScaffold::ClosedHull,
        &context,
    )
    .unwrap();
    let target = frame.quotient_vertex(60.0, 0.0);
    let auxiliary = mesh
        .points
        .iter()
        .position(|point| frame.quotient_vertex(point.x, point.y) == target)
        .expect("the source-derived antipode lies on the retained equator span");
    assert_eq!(mesh.source_nodes[auxiliary], None);
    assert!(mesh.eligible_sites[auxiliary]);
    assert!(!mesh.source_requests[auxiliary].is_empty());
    let auxiliary_has_source_edge = mesh.ancestry.iter().enumerate().any(|(edge, source_span)| {
        if source_span.is_none() {
            return false;
        }
        let face_start = (edge / 3) * 3;
        let side = edge % 3;
        let next = face_start + (side.wrapping_add(1) % 3);
        mesh.topology.triangles.get(edge).copied() == Some(auxiliary)
            || mesh.topology.triangles.get(next).copied() == Some(auxiliary)
    });
    assert!(auxiliary_has_source_edge);
    let resolved = complex
        .resolve_hull_mesh_sites(
            &[mesh.points[auxiliary]],
            &[None],
            &[mesh.source_requests[auxiliary].clone()],
            crate::geometry::CoordinateAxes::XYZM,
            &context,
        )
        .unwrap();
    let resolved = resolved.first().unwrap();
    assert!((resolved.z().unwrap() - 60.0).abs() < 1e-7);
    assert!((resolved.m().unwrap() - 60.0).abs() < 1e-7);
}
