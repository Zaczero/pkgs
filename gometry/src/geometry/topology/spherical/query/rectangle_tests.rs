//! Closed parallel/meridian rectangle predicates over actual selected sources.

use super::super::*;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{GeometryKind, Point, Polygon};

fn surface(wkt: &str, interior: SurfaceSide) -> Shape {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        panic!("polygon fixture");
    };
    Shape::Polygon(Polygon::surface(
        SurfaceRing::new(polygon.shell().unwrap().clone(), interior),
        Vec::new(),
    ))
}

fn with_selected_query(
    source: &Shape,
    inspect: impl FnOnce(&mut gometry_spherical_sys::SelectedQuery<'_>),
) {
    let cells = cells::SphericalCells::build(
        SourceCatalog::collect(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            std::iter::once(source),
            source.axes(),
        )
        .unwrap(),
    )
    .unwrap();
    let rows = cells.row_support(false).unwrap();
    let mut query = cells.selected_query(&rows).unwrap();
    inspect(&mut query);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_overlap_refines_parallels_and_closed_degenerate_contacts() {
    let source = crate::io::parse_wkt("LINESTRING(-45 30,45 30)").unwrap();
    with_selected_query(&source, |query| {
        // SAFETY: these ordered canonical degree bounds are admitted native
        // targets. The arc bows north; its Chart parallel is not support.
        unsafe {
            assert!(
                query
                    .intersects_rectangle([-45.0, 38.0, 45.0, 40.0])
                    .unwrap()
            );
            assert!(
                !query
                    .intersects_rectangle([-10.0, 29.5, 10.0, 30.5])
                    .unwrap()
            );
        }
    });
    let source = crate::io::parse_wkt("LINESTRING(-45 0,45 0)").unwrap();
    with_selected_query(&source, |query| {
        for bounds in [
            [-10.0, 0.0, 10.0, 10.0],
            [-10.0, 0.0, 10.0, 0.0],
            [0.0, -10.0, 0.0, 10.0],
            [0.0, 0.0, 0.0, 0.0],
        ] {
            // SAFETY: each fixture is finite, ordered and inside the canonical
            // longitude/latitude strip; zero extents are admitted rectangles.
            assert!(unsafe { query.intersects_rectangle(bounds) }.unwrap());
        }
        // SAFETY: an admitted rectangle strictly north of the equatorial line.
        assert!(!unsafe { query.intersects_rectangle([-10.0, 1.0, 10.0, 10.0]) }.unwrap());
    });
    let seam = Shape::Point(Point::new_raw_xy(180.0, 0.0));
    with_selected_query(&seam, |query| {
        // SAFETY: both admitted point rectangles name the same physical seam.
        unsafe {
            assert!(
                query
                    .intersects_rectangle([-180.0, 0.0, -180.0, 0.0])
                    .unwrap()
            );
            assert!(
                query
                    .intersects_rectangle([180.0, 0.0, 180.0, 0.0])
                    .unwrap()
            );
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_overlap_closes_the_physical_pole_without_widening_the_wedge() {
    let source = Shape::Point(Point::new_raw_xy(160.0, 85.0));
    with_selected_query(&source, |query| {
        // SAFETY: this admitted polar wedge excludes longitude 160 at latitude
        // 85. Its conservative PolarClosure bound alone would include it.
        unsafe {
            assert_eq!(
                query.rectangle_candidate([0.0, 80.0, 10.0, 90.0]).unwrap(),
                gometry_spherical_sys::RectangleCandidateClass::Unresolved,
            );
            assert!(!query.intersects_rectangle([0.0, 80.0, 10.0, 90.0]).unwrap());
            assert!(!query.intersects_rectangle([0.0, 90.0, 10.0, 90.0]).unwrap());
        }
    });
    let pole = Shape::Point(Point::new_raw_xy(160.0, 90.0));
    with_selected_query(&pole, |query| {
        // SAFETY: both canonical targets contain the one physical north pole.
        unsafe {
            assert!(query.intersects_rectangle([0.0, 80.0, 10.0, 90.0]).unwrap());
            assert!(
                query
                    .intersects_rectangle([-120.0, 90.0, -100.0, 90.0])
                    .unwrap()
            );
        }
    });
    let meridian = crate::io::parse_wkt("LINESTRING(-90 30,90 30)").unwrap();
    with_selected_query(&meridian, |query| {
        // SAFETY: the target is the physical pole in the normal arc's interior,
        // not merely an alias of an original endpoint record.
        assert!(unsafe { query.intersects_rectangle([-120.0, 90.0, -100.0, 90.0]) }.unwrap());
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_overlap_includes_enclosed_support_and_distinguishes_full_empty() {
    let patch = surface(
        "POLYGON((15 15,16 15,16 16,15 16,15 15))",
        SurfaceSide::Left,
    );
    with_selected_query(&patch, |query| {
        // SAFETY: a canonical rectangle enclosing this off-center small patch.
        assert!(unsafe { query.intersects_rectangle([0.0, 0.0, 20.0, 20.0]) }.unwrap());
    });
    let north = surface("POLYGON((0 0,90 0,180 0,-90 0,0 0))", SurfaceSide::Left);
    with_selected_query(&north, |query| {
        // SAFETY: all three targets are admitted canonical degree rectangles.
        unsafe {
            assert!(
                query
                    .intersects_rectangle([-10.0, 10.0, 10.0, 20.0])
                    .unwrap()
            );
            assert!(
                query
                    .intersects_rectangle([-10.0, -10.0, 10.0, 0.0])
                    .unwrap()
            );
            assert!(
                !query
                    .intersects_rectangle([-10.0, -20.0, 10.0, -10.0])
                    .unwrap()
            );
        }
    });
    for (source, expected) in [
        (Shape::Polygon(Polygon::full()), true),
        (
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
            false,
        ),
    ] {
        with_selected_query(&source, |query| {
            // SAFETY: an admitted ordinary rectangle and a degenerate point.
            unsafe {
                assert_eq!(
                    query
                        .intersects_rectangle([10.0, 10.0, 20.0, 20.0])
                        .unwrap(),
                    expected
                );
                assert_eq!(
                    query.intersects_rectangle([0.0, 0.0, 0.0, 0.0]).unwrap(),
                    expected
                );
            }
        });
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_coverage_retains_coincident_sides_and_rejects_crossings() {
    let north = surface("POLYGON((0 0,90 0,180 0,-90 0,0 0))", SurfaceSide::Left);
    with_selected_query(&north, |query| {
        // SAFETY: these canonical rectangles have positive latitude/longitude extents.
        unsafe {
            assert!(query.covers_rectangle([-10.0, 10.0, 10.0, 20.0]).unwrap());
            assert!(query.covers_rectangle([-10.0, 0.0, 10.0, 10.0]).unwrap());
            assert!(!query.covers_rectangle([-10.0, -1.0, 10.0, 10.0]).unwrap());
            assert!(
                !query
                    .covers_rectangle([-180.0, -90.0, 180.0, 90.0])
                    .unwrap()
            );
        }
    });
    let east = surface("POLYGON((0 0,90 0,180 0,0 90,0 0))", SurfaceSide::Left);
    with_selected_query(&east, |query| {
        // SAFETY: positive-area canonical rectangles, including physical pole closure.
        unsafe {
            assert!(query.covers_rectangle([0.0, 0.0, 90.0, 45.0]).unwrap());
            assert!(query.covers_rectangle([45.0, 80.0, 135.0, 90.0]).unwrap());
            assert!(!query.covers_rectangle([-1.0, 0.0, 90.0, 45.0]).unwrap());
        }
    });
    let bowed = surface("POLYGON((-45 30,45 30,0 90,-45 30))", SurfaceSide::Left);
    with_selected_query(&bowed, |query| {
        // SAFETY: both canonical rectangles have positive area. The lower
        // boundary enters the first away from its original endpoints and arc
        // midpoint, while the center of that rectangle lies inside the region.
        unsafe {
            assert!(!query.covers_rectangle([10.0, 35.0, 20.0, 45.0]).unwrap());
            assert!(query.covers_rectangle([10.0, 41.0, 20.0, 45.0]).unwrap());
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_coverage_detects_an_enclosed_hole_not_seen_by_center_or_corners() {
    let outside_patch = surface(
        "POLYGON((15 15,16 15,16 16,15 16,15 15))",
        SurfaceSide::Right,
    );
    with_selected_query(&outside_patch, |query| {
        // SAFETY: admitted positive-area rectangles; the first contains an
        // excluded patch away from its center and every corner.
        unsafe {
            assert!(!query.covers_rectangle([0.0, 0.0, 20.0, 20.0]).unwrap());
            assert!(
                query
                    .covers_rectangle([-20.0, -20.0, -10.0, -10.0])
                    .unwrap()
            );
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical queries")]
fn rectangle_area_coverage_distinguishes_full_empty_and_lower_dimensions() {
    for (source, expected) in [
        (Shape::Polygon(Polygon::full()), true),
        (
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
            false,
        ),
        (Shape::Point(Point::new_raw_xy(0.0, 0.0)), false),
        (
            crate::io::parse_wkt("LINESTRING(-45 0,45 0)").unwrap(),
            false,
        ),
    ] {
        with_selected_query(&source, |query| {
            assert_eq!(
                // SAFETY: this canonical rectangle has positive area.
                unsafe { query.covers_rectangle([-10.0, -10.0, 10.0, 10.0]) }.unwrap(),
                expected,
            );
        });
    }
}
