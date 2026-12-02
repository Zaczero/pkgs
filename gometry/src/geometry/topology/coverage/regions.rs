//! Readback controls for disconnected, holed and polar coverage recipients.

use super::super::q::ExactGeographicTopology;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::coverage::{CoverageOverlapRule, coverage_clean};
use crate::geometry::{Loc, Point, Shape, SourceArcContext, TopologyDomain};

fn cleaned(row: Shape) -> Shape {
    coverage_clean(
        &[row],
        0.0,
        0.0,
        CoverageOverlapRule::MinIndex,
        &SourceArcContext::new(TopologyDomain::Chart(GeographicFrame::crs84()), None),
    )
    .unwrap()
    .pop()
    .unwrap()
}

fn locations(shape: &Shape, queries: &[(f64, f64)]) -> Vec<Loc> {
    let frame = GeographicFrame::crs84();
    let topology = ExactGeographicTopology::from_views(
        frame,
        [ScalarGeographicView::try_new(frame, shape).unwrap()].into_iter(),
    )
    .unwrap();
    queries
        .iter()
        .map(|&(x, y)| topology.locate_point(Point::new_raw_xy(x, y)).unwrap().area)
        .collect()
}

#[test]
fn cleaned_rows_keep_disconnected_regions_and_holes() {
    let disconnected = cleaned(
        crate::io::parse_wkt(
            "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 1, 0 0)), ((3 0, 4 0, 4 1, 3 1, 3 0)))",
        )
        .unwrap(),
    );
    assert!(matches!(&disconnected, Shape::MultiPolygon(polygons) if polygons.len() == 2));
    assert_eq!(
        locations(&disconnected, &[(0.5, 0.5), (3.5, 0.5), (2.0, 0.5)]),
        [Loc::Interior, Loc::Interior, Loc::Exterior]
    );

    let holed = cleaned(
        crate::io::parse_wkt("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 2 8, 8 8, 8 2, 2 2))")
            .unwrap(),
    );
    assert_eq!(locations(&holed, &[(1.0, 1.0), (5.0, 5.0), (11.0, 5.0)]), [
        Loc::Interior,
        Loc::Exterior,
        Loc::Exterior
    ]);
}

#[test]
fn cleaned_rows_keep_polar_caps_bands_and_full_support() {
    let cap =
        cleaned(crate::io::parse_wkt("POLYGON ((0 80, 90 80, 180 80, 270 80, 0 80))").unwrap());
    assert_eq!(locations(&cap, &[(0.0, 89.0), (0.0, 70.0)]), [
        Loc::Interior,
        Loc::Exterior
    ]);
    let band = cleaned(crate::io::parse_wkt(
        "POLYGON ((-180 20, -90 20, 0 20, 90 20, 180 20, 180 30, 90 30, 0 30, -90 30, -180 30, -180 20))",
    ).unwrap());
    assert_eq!(
        locations(&band, &[(179.0, 25.0), (-179.0, 25.0), (0.0, 40.0)]),
        [Loc::Interior, Loc::Interior, Loc::Exterior]
    );
    let full = cleaned(crate::io::parse_wkt(
        "POLYGON ((-180 -90, -90 -90, 0 -90, 90 -90, 180 -90, 180 90, 90 90, 0 90, -90 90, -180 90, -180 0, -180 -90))",
    ).unwrap());
    assert!(matches!(full, Shape::Polygon(polygon) if polygon.is_full()));
}
