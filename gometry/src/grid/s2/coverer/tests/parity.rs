use super::*;
use crate::grid::s2::cell::LatLngRect;

// The envelopes below are fixture facts: the listed finite boxes are bounded
// interiors, holes only remove area, and each line is a literal short Chart
// segment. Seam pieces and the authored complete-turn band use world-wide
// longitude envelopes; the pole fixture explicitly includes its pole alias.

#[test]
fn bowtie_polygon_keeps_both_filled_lobes_in_s2_cover() {
    let shell = [
        Point::new_raw_xy(0.0, 0.0),
        Point::new_raw_xy(2.0, 2.0),
        Point::new_raw_xy(0.0, 2.0),
        Point::new_raw_xy(2.0, 0.0),
        Point::new_raw_xy(0.0, 0.0),
    ];
    let source = Shape::Polygon(Polygon::new(
        Ring::from_closed(CoordSeq::try_from_points(&shell).unwrap()).unwrap(),
        Vec::new(),
    ));
    let left_lobe = Point::new_raw_xy(0.5, 1.5);
    let right_lobe = Point::new_raw_xy(1.5, 0.5);
    assert!(source.covers_point(left_lobe));
    assert!(source.covers_point(right_lobe));

    let covering = fixed(8).cover_identity(&source).expect("bowtie cover");
    let outer = covering.outer();
    assert!(
        outer.contains(
            &CellId::from_lonlat(left_lobe.x, left_lobe.y)
                .parent(8)
                .unwrap()
        )
    );
    assert!(
        outer.contains(
            &CellId::from_lonlat(right_lobe.x, right_lobe.y)
                .parent(8)
                .unwrap()
        )
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_box() {
    assert_relate_oracle_bounds(
        "box",
        &box_shape(13.0, 52.0, 14.0, 53.0),
        &[6, 8, 10],
        &[[13.5, 52.5], [13.0, 52.0], [14.0, 53.0]],
        [13.0, 52.0, 14.0, 53.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_holed_polygon() {
    assert_relate_oracle_bounds(
        "hole",
        &polygon_with_hole(),
        &[5, 6],
        &[[11.0, 11.0], [18.0, 18.0], [13.0, 15.0]],
        [10.0, 10.0, 20.0, 20.0],
    );
}

#[test]
fn chart_cover_excludes_the_hole_and_certifies_selected_area() {
    let source = polygon_with_hole();
    let covering = fixed(8).cover_identity(&source).unwrap();
    let in_hole = CellId::from_lonlat(15.0, 15.0).parent(8).unwrap();
    let in_area = CellId::from_lonlat(11.0, 11.0).parent(8).unwrap();
    assert!(!has(&covering.outer(), in_hole));
    assert!(has(&covering.interior(), in_area));
    assert_eq!(
        classify_relate(&RelateCoverContext::new(&source), in_area),
        CellClass::Interior
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_line() {
    let source = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(-3.0, -2.0),
                Point::new_raw_xy(4.0, 3.0),
            ])
            .unwrap(),
        )
        .expect("test line is valid"),
    );
    assert_relate_oracle_bounds(
        "line",
        &source,
        &[5, 7],
        &[[-3.0, -2.0], [0.5, 0.5], [4.0, 3.0]],
        [-3.0, -2.0, 4.0, 3.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_mixed_dimension_collection() {
    assert_relate_oracle_bounds(
        "mixed",
        &mixed_dimension_collection(),
        &[5, 7],
        &[[0.0, 0.0], [3.0, -1.0], [6.0, 1.0], [-4.0, 0.0], [0.0, 4.0]],
        [-4.0, -2.0, 6.0, 4.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_an_adjacent_areal_collection() {
    assert_relate_oracle_bounds(
        "adjacent-areal",
        &adjacent_areal_collection(),
        &[6, 8],
        &[[-0.5, 0.0], [0.03, 0.0], [0.5, 0.0]],
        [-1.0, -1.0, 1.0, 1.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_an_overlapping_areal_collection() {
    assert_relate_oracle_bounds(
        "overlapping-areal",
        &overlapping_areal_collection(),
        &[6, 8],
        &[[-0.5, 0.0], [0.0, 0.0], [0.5, 0.0]],
        [-1.0, -1.0, 1.0, 1.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_nested_areal_collection() {
    assert_relate_oracle_bounds(
        "nested-areal",
        &nested_areal_collection(),
        &[8, 10],
        &[[2.1, 2.1], [2.53, 2.5], [2.9, 2.9]],
        [2.0, 2.0, 3.0, 3.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_a_thin_boundary() {
    assert_relate_oracle_bounds(
        "thin-boundary",
        &box_shape(-0.25, -0.05, 0.25, 0.05),
        &[6, 8, 10],
        &[[-0.2, 0.0], [0.0, 0.0], [0.2, 0.0]],
        [-0.25, -0.05, 0.25, 0.05],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_across_the_antimeridian() {
    assert_relate_oracle_bounds(
        "antimeridian",
        &antimeridian_seam_source(),
        &[4, 6],
        &[[179.75, 0.0], [-179.75, 0.0], [180.0, 0.0], [-180.0, 0.0]],
        [-180.0, -1.0, 180.0, 1.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_pole_touching_line() {
    let source = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(-60.0, 80.0),
                Point::new_raw_xy(-60.0, 90.0),
            ])
            .unwrap(),
        )
        .expect("pole line is valid"),
    );
    assert_relate_oracle_bounds(
        "pole-line",
        &source,
        &[2, 4, 6],
        &[[-60.0, 80.0], [-60.0, 85.0], [-60.0, 90.0], [120.0, 90.0]],
        [-60.0, 80.0, -60.0, 90.0],
    );
}

#[test]
fn chart_oracle_retains_closed_seam_and_pole_contacts() {
    let line = |a, b| {
        Shape::LineString(LineSeq::segment(a, b).expect("two finite points form a fixture line"))
    };
    for (source, hit, miss) in [
        (
            line(
                Point::new_raw_xy(-180.0, -1.0),
                Point::new_raw_xy(-180.0, 1.0),
            ),
            Face::F3,
            Face::F0,
        ),
        (
            line(
                Point::new_raw_xy(-60.0, 80.0),
                Point::new_raw_xy(-60.0, 90.0),
            ),
            Face::F2,
            Face::F5,
        ),
    ] {
        let context = RelateCoverContext::new(&source);
        let hit = CellId::from_face(hit);
        let miss = CellId::from_face(miss);
        assert_eq!(classify_relate(&context, hit), CellClass::Boundary);
        assert_eq!(classify_relate(&context, miss), CellClass::Outside);
        let actual = fixed(0).cover_identity(&source).unwrap().outer();
        assert!(has(&actual, hit));
        assert!(!has(&actual, miss));
    }
}

#[test]
fn chart_proxy_does_not_treat_a_partly_covered_seam_as_covered() {
    let source = Shape::LineString(
        LineSeq::segment(
            Point::new_raw_xy(-180.0, -0.5),
            Point::new_raw_xy(-180.0, 0.5),
        )
        .unwrap(),
    );
    let seam = LatLngRect {
        lat_lo: -1.0,
        lat_hi: 1.0,
        lng_lo: 180.0,
        lng_hi: -180.0,
    };
    assert_eq!(
        classify_chart_rect(&RelateCoverContext::new(&source), seam),
        CellClass::Boundary
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_full_world_band() {
    // A single -180 -> 180 edge is one seam location in Chart topology.
    // Construct the full turn explicitly with intermediate chart vertices.
    let source = crate::geometry::geographic_bounds_chart(
        crate::geometry::Bounds::new_raw(-180.0, -80.0, 180.0, 80.0),
        crate::geographic::GeographicFrame::crs84(),
    )
    .unwrap();
    assert_relate_oracle_bounds(
        "full-world-band",
        &source,
        &[1, 2, 3],
        &[[-170.0, 0.0], [0.0, 0.0], [170.0, 0.0], [45.0, 70.0]],
        [-180.0, -80.0, 180.0, 80.0],
    );
}

#[test]
fn native_coverer_matches_relate_oracle_on_retraced_and_collapsed_support() {
    let retraced = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(-3.0, -2.0),
                Point::new_raw_xy(4.0, 3.0),
                Point::new_raw_xy(-3.0, -2.0),
                Point::new_raw_xy(4.0, 3.0),
            ])
            .unwrap(),
        )
        .expect("retraced line is valid"),
    );
    assert_relate_oracle_bounds(
        "retraced-line",
        &retraced,
        &[4, 6],
        &[[-3.0, -2.0], [0.5, 0.5], [4.0, 3.0]],
        [-3.0, -2.0, 4.0, 3.0],
    );

    let collapsed = Shape::LineString(
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(12.0, 13.0),
                Point::new_raw_xy(12.0, 13.0),
                Point::new_raw_xy(12.0, 13.0),
            ])
            .unwrap(),
        )
        .expect("collapsed line is valid"),
    );
    assert_relate_oracle_bounds("collapsed-line", &collapsed, &[4, 6, 8], &[[12.0, 13.0]], [
        12.0, 13.0, 12.0, 13.0,
    ]);
}

fn assert_source_permutations_are_deterministic(level: u8, rule: CoverRule) {
    let left = box_shape(-1.0, -1.0, 0.03, 1.0);
    let right = box_shape(0.03, -1.0, 1.0, 1.0);
    let first = Shape::geometry_collection(vec![left.clone(), right.clone()])
        .expect("first collection is valid");
    let second =
        Shape::geometry_collection(vec![right, left]).expect("permuted collection is valid");

    let first_cover = fixed(level)
        .cover_identity_for_rule(&first, rule)
        .expect("first permutation covers");
    let second_cover = fixed(level)
        .cover_identity_for_rule(&second, rule)
        .expect("second permutation covers");
    assert_eq!(
        first_cover.into_cells(),
        second_cover.into_cells(),
        "level {level} rule {rule:?}"
    );
}

#[rstest::rstest]
#[case::source_permutations_level_four_overlap(4, CoverRule::Overlap)]
#[case::source_permutations_level_four_within(4, CoverRule::Within)]
#[case::source_permutations_level_four_center(4, CoverRule::Center)]
#[case::source_permutations_level_six_overlap(6, CoverRule::Overlap)]
#[case::source_permutations_level_six_within(6, CoverRule::Within)]
#[case::source_permutations_level_six_center(6, CoverRule::Center)]
#[case::source_permutations_level_eight_overlap(8, CoverRule::Overlap)]
#[case::source_permutations_level_eight_within(8, CoverRule::Within)]
#[case::source_permutations_level_eight_center(8, CoverRule::Center)]
fn source_permutations_are_deterministic(#[case] level: u8, #[case] rule: CoverRule) {
    assert_source_permutations_are_deterministic(level, rule);
}
