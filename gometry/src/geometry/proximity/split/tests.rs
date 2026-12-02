//! Structural sparse-query controls through the production split owners.

use super::*;
use crate::geometry::facet_bvh::{FACET_SEGMENTS, NEAREST_WORK};

#[test]
fn sparse_cartesian_split_uses_indexed_nearest_and_original_visit_candidates() {
    let metric = ResolvedMetric::COORDINATE;
    let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Cartesian, None);
    for segments in [128_usize, 1024, 4096] {
        let points = (0..=segments)
            .map(|index| Point::new_raw_xy(index as f64 * 4.0, 0.0))
            .collect::<Vec<_>>();
        let source = Shape::LineString(
            LineSeq::try_new(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
        );
        let cutters = [segments / 4, segments / 2, segments * 3 / 4]
            .map(|index| Point::new_raw_xy(index as f64 * 4.0 + 1.0, 0.125));
        NEAREST_WORK.with(|work| work.set(0));
        let pieces = source
            .split_proximity(&cutters, 0.25, &metric, &context)
            .unwrap();
        let work = NEAREST_WORK.with(std::cell::Cell::get);
        assert_eq!(pieces.len(), 4);
        assert!(work > 0, "production splitting bypassed indexed nearest");
        assert!(
            work < cutters.len() * segments / 2,
            "sparse cutters visited the edge population instead of nearby branches",
        );
        for (piece, cutter) in pieces.iter().zip(cutters) {
            let Shape::LineString(line) = piece else {
                panic!("split retains lineal pieces")
            };
            let end = line.point_at(line.len() - 1);
            assert_eq!(end.x, cutter.x);
            assert_eq!(end.y, 0.0);
        }

        let route = Route::new(&source, TopologyDomain::Cartesian, &metric).unwrap();
        let mut search = SearchScratch::default();
        let mut nearest = PointEdgeScratch::new();
        let mut candidates = Vec::new();
        for cutter in cutters {
            let (chosen, position) = route
                .locate(
                    cutter,
                    0.25,
                    &metric,
                    &mut nearest,
                    &mut search,
                    &mut candidates,
                )
                .unwrap()
                .unwrap();
            route
                .search
                .visit_candidates(
                    &route.edges[chosen],
                    &position,
                    route.edges.len(),
                    &mut search,
                    &mut candidates,
                )
                .unwrap();
            assert!(candidates.contains(&chosen));
            assert!(
                candidates.len() <= 2 * FACET_SEGMENTS,
                "all-visit nomination scanned the original edge population",
            );
        }
    }
}
