//! Diagram publication through the production shared-network entry point.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::{MOrdinate, ZOrdinate};

fn hemispheres() -> (Vec<Point>, Vec<SphericalDiagramPiece>, Vec<Point>) {
    let vertices = [(0.0, 0.0), (90.0, 0.0), (180.0, 0.0), (-90.0, 0.0)]
        .map(|(x, y)| Point::new_raw_xy(x, y))
        .to_vec();
    let pieces = [[0, 1], [1, 2], [2, 3], [3, 0]]
        .into_iter()
        .map(|vertices| SphericalDiagramPiece {
            vertices,
            recipients: [0, 1],
        })
        .collect();
    let sites = vec![Point::new_raw_xy(0.0, 90.0), Point::new_raw_xy(0.0, -90.0)];
    (vertices, pieces, sites)
}

fn publish(
    vertices: &[Point],
    pieces: &[SphericalDiagramPiece],
    sites: &[Point],
    clip: Option<&Shape>,
) -> Result<Vec<Shape>> {
    let model = crate::crs::metric_model(Some("OGC:CRS84"))?;
    let metric = crate::crs::GeodesicMetric::from_model(&model)?;
    metric.with_original_source_context(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        |context| {
            SphericalDiagram::cells(
                SphericalDiagram::build(vertices, pieces, sites, clip, context.domain())?,
                context,
            )
        },
    )
}

fn edges(
    vertices: &[Point],
    pieces: &[SphericalDiagramPiece],
    sites: &[Point],
    clip: Option<&Shape>,
) -> Result<Shape> {
    let model = crate::crs::metric_model(Some("OGC:CRS84"))?;
    let metric = crate::crs::GeodesicMetric::from_model(&model)?;
    metric.with_original_source_context(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        |context| {
            SphericalDiagram::edges(
                SphericalDiagram::build(vertices, pieces, sites, clip, context.domain())?,
                context,
            )
        },
    )
}

fn assert_unique_edges(shape: &Shape) {
    let mut seen = std::collections::BTreeSet::new();
    let mut count = 0_usize;
    shape
        .try_for_each_segment_chain(|chain| {
            for segment in crate::geometry::line_segments(chain) {
                let key = |point: crate::geometry::XY| (point.x.to_bits(), point.y.to_bits());
                let a = key(segment.start);
                let b = key(segment.end);
                assert!(
                    seen.insert((a.min(b), a.max(b))),
                    "an internal arc was repeated"
                );
                count = count.wrapping_add(1);
            }
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap();
    assert!(count != 0, "the fixture exercises actual internal edges");
}

fn left_polygon(points: &[(f64, f64)]) -> Shape {
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::closed(
                points
                    .iter()
                    .map(|&(x, y)| Point::new_raw_xy(x, y))
                    .collect(),
            )
            .unwrap(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ))
}

fn covers(shape: &Shape, x: f64, y: f64) -> bool {
    !super::super::spherical_relate(
        shape,
        &Shape::Point(Point::new_raw_xy(x, y)),
        GeographicFrame::crs84(),
    )
    .unwrap()
    .is_disjoint()
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_preserves_empty_single_full_and_recipient_order() {
    assert!(publish(&[], &[], &[], None).unwrap().is_empty());
    let full = publish(&[], &[], &[Point::new_raw_xy(30.0, 20.0)], None).unwrap();
    assert!(matches!(&full[0], Shape::Polygon(polygon) if polygon.is_full()));

    let (vertices, mut pieces, mut sites) = hemispheres();
    let output = publish(&vertices, &pieces, &sites, None).unwrap();
    assert!(covers(&output[0], 0.0, 45.0));
    assert!(!covers(&output[0], 0.0, -45.0));
    assert!(covers(&output[1], 0.0, -45.0));
    sites.reverse();
    for piece in &mut pieces {
        piece.recipients.reverse();
    }
    let reordered = publish(&vertices, &pieces, &sites, None).unwrap();
    assert!(covers(&reordered[0], 0.0, -45.0));
    assert!(covers(&reordered[1], 0.0, 45.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_clips_all_recipients_without_requiring_sites_inside_clip() {
    let (vertices, pieces, sites) = hemispheres();
    let clip = left_polygon(&[(-20.0, -10.0), (20.0, -10.0), (20.0, 10.0), (-20.0, 10.0)]);
    let output = publish(&vertices, &pieces, &sites, Some(&clip)).unwrap();
    let [north, south] = output.as_slice() else {
        panic!("expected two recipient rows, got {}", output.len());
    };
    assert!(covers(north, 0.0, 5.0));
    assert!(!covers(north, 0.0, -5.0));
    assert!(covers(south, 0.0, -5.0));
    assert!(!covers(south, 0.0, 5.0));
    assert!(output.iter().all(|row| covers(row, 0.0, 0.0)));
    assert!(output.iter().all(|row| !covers(row, 60.0, 0.0)));

    let empty = Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XYZM);
    let empty_rows = publish(&vertices, &pieces, &sites, Some(&empty)).unwrap();
    assert_eq!(empty_rows.len(), 2);
    assert!(empty_rows.iter().all(Shape::is_empty));
    assert!(
        empty_rows
            .iter()
            .all(|shape| shape.axes() == CoordinateAxes::XY)
    );

    let full = Shape::Polygon(Polygon::full());
    let uncut = publish(&vertices, &pieces, &sites, Some(&full)).unwrap();
    assert!(covers(&uncut[0], 0.0, 45.0));
    assert!(covers(&uncut[1], 0.0, -45.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_retains_boundary_only_clip_intersections() {
    let (vertices, pieces, sites) = hemispheres();
    let north = candidate_rows(&vertices, &pieces, sites.len())
        .unwrap()
        .0
        .remove(0);
    let output = publish(&vertices, &pieces, &sites, Some(&north)).unwrap();
    assert!(covers(&output[0], 0.0, 45.0));
    assert!(matches!(
        &output[1],
        Shape::LineString(_) | Shape::MultiLineString(_)
    ));
    assert!(covers(&output[1], 0.0, 0.0));
    assert!(!covers(&output[1], 0.0, -5.0));

    let triangle = left_polygon(&[(0.0, 0.0), (10.0, 10.0), (-10.0, 10.0)]);
    let touch = publish(&vertices, &pieces, &sites, Some(&triangle)).unwrap();
    assert!(matches!(&touch[1], Shape::Point(point) if point.x == 0.0 && point.y == 0.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_clips_multipart_regions_in_one_recipient_partition() {
    let (vertices, pieces, sites) = hemispheres();
    let rectangles = [
        [(-30.0, 5.0), (-20.0, 5.0), (-20.0, 15.0), (-30.0, 15.0)],
        [(20.0, 5.0), (30.0, 5.0), (30.0, 15.0), (20.0, 15.0)],
        [(-5.0, -15.0), (5.0, -15.0), (5.0, -5.0), (-5.0, -5.0)],
    ];
    let polygons = rectangles
        .iter()
        .map(|points| {
            let Shape::Polygon(polygon) = left_polygon(points) else {
                unreachable!("surface polygon fixture");
            };
            polygon
        })
        .collect();
    let clip = Shape::narrow_polygons(CoordinateAxes::XY, polygons);
    let output = publish(&vertices, &pieces, &sites, Some(&clip)).unwrap();
    assert!(matches!(&output[0], Shape::MultiPolygon(polygons) if polygons.len() == 2));
    assert!(covers(&output[0], -25.0, 10.0));
    assert!(covers(&output[0], 25.0, 10.0));
    assert!(covers(&output[1], 0.0, -10.0));
    assert!(!covers(&output[1], 0.0, 10.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_fields_exclude_clip_and_site_probe_records() {
    let (vertices, pieces, sites) = hemispheres();
    let vertices = vertices
        .into_iter()
        .map(|point| Point::new_raw_axes(point.x, point.y, ZOrdinate(Some(7.0)), MOrdinate(None)))
        .collect::<Vec<_>>();
    let clip_points = vertices
        .iter()
        .map(|point| Point::new_raw_axes(point.x, point.y, ZOrdinate(Some(99.0)), MOrdinate(None)))
        .collect::<Vec<_>>();
    let clip = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(Ring::closed(clip_points).unwrap(), SurfaceSide::Left),
        Vec::new(),
    ));
    let sites = sites
        .into_iter()
        .map(|point| Point::new_raw_axes(point.x, point.y, ZOrdinate(Some(123.0)), MOrdinate(None)))
        .collect::<Vec<_>>();
    let output = publish(&vertices, &pieces, &sites, Some(&clip)).unwrap();
    for row in output {
        assert_eq!(row.axes(), CoordinateAxes::XYZ);
        let points = row.points_vec().unwrap();
        assert!(!points.is_empty());
        assert!(points.iter().all(|point| point.z() == Some(7.0)));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_edges_emit_internal_interfaces_once_and_never_a_single_cell_boundary() {
    assert!(edges(&[], &[], &[], None).unwrap().is_empty());
    let clip = left_polygon(&[(-20.0, -10.0), (20.0, -10.0), (20.0, 10.0), (-20.0, 10.0)]);
    for clip in [None, Some(&clip)] {
        assert!(
            edges(&[], &[], &[Point::new_raw_xy(30.0, 20.0)], clip)
                .unwrap()
                .is_empty()
        );
    }
    let (vertices, pieces, sites) = hemispheres();
    let full = Shape::Polygon(Polygon::full());
    for clip in [None, Some(&full)] {
        let output = edges(&vertices, &pieces, &sites, clip).unwrap();
        assert_unique_edges(&output);
        assert!(covers(&output, 45.0, 0.0));
        assert!(!covers(&output, 45.0, 10.0));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_edges_clip_internal_arcs_and_exclude_the_clip_exterior() {
    let (vertices, pieces, sites) = hemispheres();
    let clip = left_polygon(&[(-20.0, -10.0), (20.0, -10.0), (20.0, 10.0), (-20.0, 10.0)]);
    let output = edges(&vertices, &pieces, &sites, Some(&clip)).unwrap();
    assert_unique_edges(&output);
    assert!(covers(&output, 0.0, 0.0));
    assert!(!covers(&output, 60.0, 0.0));
    assert!(!covers(&output, 20.0, 5.0));

    let north = candidate_rows(&vertices, &pieces, sites.len())
        .unwrap()
        .0
        .remove(0);
    assert!(
        edges(&vertices, &pieces, &sites, Some(&north))
            .unwrap()
            .is_empty()
    );
    let empty = Shape::empty_polygon();
    assert!(
        edges(&vertices, &pieces, &sites, Some(&empty))
            .unwrap()
            .is_empty()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_edges_keep_disconnected_clip_parts_and_candidate_only_fields() {
    let (vertices, pieces, sites) = hemispheres();
    let vertices = vertices
        .into_iter()
        .map(|point| Point::new_raw_axes(point.x, point.y, ZOrdinate(Some(7.0)), MOrdinate(None)))
        .collect::<Vec<_>>();
    let polygons = [
        [(-40.0, -10.0), (-20.0, -10.0), (-20.0, 10.0), (-40.0, 10.0)],
        [(20.0, -10.0), (40.0, -10.0), (40.0, 10.0), (20.0, 10.0)],
    ]
    .into_iter()
    .map(|points| {
        Polygon::surface(
            SurfaceRing::new(
                Ring::closed(
                    points
                        .into_iter()
                        .map(|(x, y)| {
                            Point::new_raw_axes(x, y, ZOrdinate(Some(99.0)), MOrdinate(None))
                        })
                        .collect(),
                )
                .unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        )
    })
    .collect();
    let clip = Shape::narrow_polygons(CoordinateAxes::XYZ, polygons);
    let output = edges(&vertices, &pieces, &sites, Some(&clip)).unwrap();
    assert_unique_edges(&output);
    assert!(covers(&output, -30.0, 0.0));
    assert!(covers(&output, 30.0, 0.0));
    assert!(!covers(&output, 0.0, 0.0));
    assert_eq!(output.axes(), CoordinateAxes::XYZ);
    assert!(
        output
            .points_vec()
            .unwrap()
            .iter()
            .all(|point| point.z() == Some(7.0))
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_edges_preserve_a_three_recipient_junction() {
    let vertices = [
        (0.0, 90.0),
        (0.0, -90.0),
        (60.0, 0.0),
        (180.0, 0.0),
        (-60.0, 0.0),
    ]
    .map(|(x, y)| Point::new_raw_xy(x, y));
    let mut pieces = Vec::new();
    for (middle, recipients) in [(2, [1, 0]), (3, [2, 1]), (4, [0, 2])] {
        pieces.push(SphericalDiagramPiece {
            vertices: [0, middle],
            recipients,
        });
        pieces.push(SphericalDiagramPiece {
            vertices: [middle, 1],
            recipients,
        });
    }
    let sites = [(0.0, 0.0), (120.0, 0.0), (-120.0, 0.0)].map(|(x, y)| Point::new_raw_xy(x, y));
    let output = edges(&vertices, &pieces, &sites, None).unwrap();
    assert_unique_edges(&output);
    for longitude in [60.0, 180.0, -60.0] {
        assert!(covers(&output, longitude, 0.0));
    }
    for site in sites {
        assert!(!covers(&output, site.x, site.y));
    }
    assert!(covers(&output, 0.0, 90.0));
    assert!(covers(&output, 0.0, -90.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_accepts_the_true_bisector_of_distinct_equatorial_sites() {
    let (_, pieces, _) = hemispheres();
    let vertices = [(45.0, 0.0), (45.0, 90.0), (-135.0, 0.0), (45.0, -90.0)]
        .map(|(x, y)| Point::new_raw_xy(x, y));
    let sites = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
    let output = publish(&vertices, &pieces, &sites, None).unwrap();
    let [west, east] = output.as_slice() else {
        panic!("expected two recipient rows, got {}", output.len());
    };
    assert!(covers(west, 0.0, 0.0));
    assert!(!covers(west, 90.0, 0.0));
    assert!(covers(east, 90.0, 0.0));
    assert!(!covers(east, 0.0, 0.0));
    let boundary = edges(&vertices, &pieces, &sites, None).unwrap();
    assert!(covers(&boundary, 45.0, 0.0));
    assert!(!covers(&boundary, 0.0, 0.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_rejects_generators_on_a_declared_common_interface() {
    let (_, pieces, _) = hemispheres();
    let vertices =
        [(0.0, 0.0), (0.0, 90.0), (180.0, 0.0), (0.0, -90.0)].map(|(x, y)| Point::new_raw_xy(x, y));
    let empty = Shape::empty_polygon();
    for sites in [
        [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, 0.0)],
        [Point::new_raw_xy(-90.0, 0.0), Point::new_raw_xy(180.0, 0.0)],
        [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)],
    ] {
        for clip in [None, Some(&empty)] {
            for result in [
                publish(&vertices, &pieces, &sites, clip).map(|_| ()),
                edges(&vertices, &pieces, &sites, clip).map(|_| ()),
            ] {
                assert!(matches!(
                    result.unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
                ));
            }
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn shared_diagram_rejects_wrong_site_ownership_and_undeclared_crossings() {
    let (vertices, pieces, mut sites) = hemispheres();
    publish(&vertices, &pieces, &sites, None).unwrap();
    sites.reverse();
    let empty = Shape::empty_polygon();
    for clip in [None, Some(&empty)] {
        assert!(matches!(
            publish(&vertices, &pieces, &sites, clip)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
        ));
    }

    let crossed = [(-20.0, -10.0), (20.0, 10.0), (-20.0, 10.0), (20.0, -10.0)]
        .map(|(x, y)| Point::new_raw_xy(x, y));
    let sites = [Point::new_raw_xy(0.0, 15.0), Point::new_raw_xy(0.0, -15.0)];
    assert!(matches!(
        publish(&crossed, &pieces, &sites, None).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
    ));
}
