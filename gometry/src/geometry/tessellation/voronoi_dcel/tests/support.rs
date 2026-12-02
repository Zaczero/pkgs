fn cycle(points: &[(f64, f64)]) -> Vec<exact::ExactPoint> {
    points
        .iter()
        .map(|&(x, y)| exact::ExactPoint::from_xy(XY::new(x, y)))
        .collect()
}

type RingCoordinateKey = Vec<(u64, u64)>;

type PolygonRingKey = (RingCoordinateKey, Vec<RingCoordinateKey>);

fn assert_exact_contacts_equal(actual: &[ExactCycleContact], expected: &[ExactCycleContact]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.segments, expected.segments);
        assert!(actual.point.same_position(&expected.point).unwrap());
    }
}

fn grafted_clip_subdivision(sites: &[Site], clip_polygon: &Polygon) -> ExactSubdivision {
    let clip = normalize_clip(sites, VoronoiBoundary::Polygon(clip_polygon), false).unwrap();
    let mesh = certified_delaunay(sites).unwrap();
    let complex = delaunay_complex(&mesh, sites).unwrap();
    let primal_edges = mesh.primal_edges();
    let adjacency = certified_site_adjacency(&primal_edges, sites.len()).unwrap();
    let rect = clip_rectangle(&clip).unwrap();
    let scaffold = build_scaffold(&rect, &clip).unwrap();
    let separators = emit_clipped_separators(sites, &primal_edges, &complex, &rect).unwrap();
    let atoms = node_scaffold_and_separators(scaffold, separators, sites, &adjacency, &clip, &rect)
        .unwrap();
    let mut subdivision = build_exact_subdivision(atoms).unwrap();
    graft_components(&mut subdivision, sites, &adjacency).unwrap();
    subdivision
}

fn rectangle(min_x: f64, min_y: f64, max_x: f64, max_y: f64) -> Ring {
    Ring::closed(
        [
            (min_x, min_y),
            (max_x, min_y),
            (max_x, max_y),
            (min_x, max_y),
            (min_x, min_y),
        ]
        .into_iter()
        .map(|(x, y)| Point::new_raw_xy(x, y))
        .collect(),
    )
    .unwrap()
}

fn sites_xy(points: &[(f64, f64)]) -> Vec<Site> {
    points
        .iter()
        .enumerate()
        .map(|(id, &(x, y))| Site::raw(id, Point::new_raw_xy(x, y), id))
        .collect()
}

fn separator_fixture() -> (Vec<Site>, Polygon) {
    (
        sites_xy(&[
            (-4.0, -3.0),
            (4.0, -2.0),
            (3.0, 4.0),
            (-3.0, 3.0),
            (0.0, 0.0),
        ]),
        Polygon::new(rectangle(-6.0, -6.0, 6.0, 6.0), Vec::new()),
    )
}

fn node_polygon(sites: &[Site], polygon: &Polygon) -> NodedAtoms {
    let clip = normalize_clip(sites, VoronoiBoundary::Polygon(polygon), false).unwrap();
    let rect = clip_rectangle(&clip).unwrap();
    let mesh = certified_delaunay(sites).unwrap();
    let complex = delaunay_complex(&mesh, sites).unwrap();
    let primal_edges = mesh.primal_edges();
    let adjacency = certified_site_adjacency(&primal_edges, sites.len()).unwrap();
    let scaffold = build_scaffold(&rect, &clip).unwrap();
    let separators = emit_clipped_separators(sites, &primal_edges, &complex, &rect).unwrap();
    node_scaffold_and_separators(scaffold, separators, sites, &adjacency, &clip, &rect).unwrap()
}

fn closed_ring(points: &[(f64, f64)]) -> Ring {
    Ring::closed(
        points
            .iter()
            .chain(points.first())
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect(),
    )
    .unwrap()
}

fn site_shape(points: &[(f64, f64)]) -> Shape {
    Shape::MultiPoint(
        points
            .iter()
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect::<Vec<_>>()
            .into(),
    )
}

fn tangent_hole_clip(ordinals: &[u16]) -> Polygon {
    let holes = ordinals
        .iter()
        .map(|&ordinal| {
            let x = 1.0 + f64::from(ordinal) * 1.4;
            closed_ring(&[(x, 10.0), (x + 0.25, 9.5), (x - 0.25, 9.5)])
        })
        .collect();
    Polygon::new(rectangle(0.0, 0.0, 2000.0, 10.0), holes)
}

#[expect(
    clippy::arithmetic_side_effects,
    reason = "Ring constructors admit an explicit repeated closing coordinate"
)]
fn ring_coordinate_key(ring: &Ring) -> RingCoordinateKey {
    let mut coordinates: Vec<_> = ring
        .iter()
        .take(ring.len() - 1)
        .map(|point| (point.x.to_bits(), point.y.to_bits()))
        .collect();
    coordinates.sort_unstable();
    coordinates
}

fn polygon_ring_keys(polygon: &Polygon) -> PolygonRingKey {
    let shell = ring_coordinate_key(polygon.shell().expect("fixture polygon has a stored shell"));
    let mut holes: Vec<_> = polygon.holes().map(ring_coordinate_key).collect();
    holes.sort_unstable();
    (shell, holes)
}
