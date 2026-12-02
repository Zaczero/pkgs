use super::*;

#[test]
fn full_turn_parallel_lrs_round_trips_across_the_circle() {
    use geographiclib_rs::Geodesic;

    use crate::crs::EllipsoidMetric;
    use crate::geographic::GeographicFrame;

    let shape = crate::io::parse_wkt("LINESTRING (10 60, 130 60, 250 60, 370 60)")
        .expect("one explicit full turn");
    let geodesic = Geodesic::wgs84();
    let metric = EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, GeographicFrame::crs84());
    let index = ChartLineIndex::build_chart(&shape, &metric).expect("chart-edge line index");
    let cases = [28.0, 100.0, -170.0, -80.0, -8.0];
    let start_ulp = 10.0_f64.next_up() - 10.0;
    let latitude_ulp = 60.0_f64.next_up() - 60.0;
    let mut first_station = None;
    let mut previous_station = f64::NEG_INFINITY;

    for longitude in cases {
        let query = Point::new_raw_xy(longitude, 60.0);
        let station = index
            .locate_chart_point(query, true, &metric)
            .expect("full-turn chart locate");
        assert!(
            station > previous_station,
            "full-turn stations must increase: {previous_station} then {station}"
        );
        if first_station.is_none() {
            first_station = Some(station);
        }
        let interpolated = index
            .interpolate_route_position(station, true, &metric)
            .expect("full-turn chart interpolate");
        let longitude_ulp = longitude.abs().next_up() - longitude.abs();
        let longitude_budget = 4.0 * start_ulp.max(longitude_ulp) + 360.0 * 4.0 * f64::EPSILON;
        let latitude_budget = 4.0 * latitude_ulp;
        assert!(
            (interpolated.x - longitude).abs() <= longitude_budget,
            "round-trip longitude {} differs from {longitude} by more than {longitude_budget}",
            interpolated.x
        );
        assert!(
            (interpolated.y - 60.0).abs() <= latitude_budget,
            "round-trip latitude {} differs from 60 by more than {latitude_budget}",
            interpolated.y
        );
        previous_station = station;
    }
    assert!(first_station.is_some_and(|station| station < 0.1));
    assert!(previous_station > 0.9);
}

#[test]
fn distance_substring_keeps_disconnected_source_components() {
    let shape = crate::io::parse_wkt("MULTILINESTRING ((0 0, 1 0), (10 0, 11 0))").unwrap();
    let index = LineIndex::build(&shape, &PlanarMetric).unwrap();
    let range = MeasureRange::substring_distance(0.5, 1.5).unwrap();
    let Shape::MultiLineString(lines) = index.substring(range, false, &PlanarMetric).unwrap()
    else {
        panic!("two disconnected selected pieces must remain separate");
    };
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].first().unwrap().x, 0.5);
    assert_eq!(lines[0].last().unwrap().x, 1.0);
    assert_eq!(lines[1].first().unwrap().x, 10.0);
    assert_eq!(lines[1].last().unwrap().x, 10.5);

    let boundary = MeasureRange::substring_distance(1.0, 1.5).unwrap();
    let Shape::GeometryCollection(pieces) =
        index.substring(boundary, false, &PlanarMetric).unwrap()
    else {
        panic!("the selected endpoint and later line remain separate");
    };
    assert!(matches!(pieces.as_slice(), [
        Shape::Point(_),
        Shape::LineString(_),
        ..
    ]));
}

#[test]
fn wide_distance_substring_keeps_disconnected_source_components() {
    let shape = crate::io::parse_wkt("MULTILINESTRING ((0 0, 1e308 0), (1e308 10, 0 10))").unwrap();
    let index = LineIndex::build(&shape, &PlanarMetric).unwrap();
    let range = MeasureRange::substring_distance(0.25, 0.75).unwrap();
    let Shape::MultiLineString(lines) = index.substring_planar(range, true, 1.0).unwrap() else {
        panic!("wide stationing must retain both source components");
    };
    assert_eq!(lines.len(), 2);
    approx::assert_relative_eq!(lines[0].first().unwrap().x, 5e307, max_relative = 1e-15);
    approx::assert_relative_eq!(lines[1].last().unwrap().x, 5e307, max_relative = 1e-15);
}

#[test]
fn distance_substring_keeps_only_the_selected_terminal_station() {
    for source in [
        "MULTILINESTRING ((0 0, 2 0), (3 0, 3 0), (4 0, 4 0))",
        "MULTILINESTRING ((0 0, 1e308 0), (1e308 10, 0 10), (3 0, 3 0), (4 0, 4 0))",
    ] {
        let shape = crate::io::parse_wkt(source).unwrap();
        let index = LineIndex::build(&shape, &PlanarMetric).unwrap();
        let range = MeasureRange::substring_distance(0.25, 1.0).unwrap();
        let Shape::GeometryCollection(pieces) = index.substring_planar(range, true, 1.0).unwrap()
        else {
            panic!("selected lines and terminal point remain separate");
        };
        assert_eq!(pieces.len(), if source.contains("1e308") { 3 } else { 2 });
        let Shape::Point(point) = pieces.last().unwrap() else {
            panic!("the selected terminal station must be a point");
        };
        assert_eq!(point.x, 4.0);
        assert!(
            pieces[..pieces.len() - 1]
                .iter()
                .all(|piece| matches!(piece, Shape::LineString(_)))
        );

        let terminal = MeasureRange::substring_distance(1.0, 1.0).unwrap();
        let Shape::Point(point) = index.substring_planar(terminal, true, 1.0).unwrap() else {
            panic!("a zero-width terminal interval resolves to one point");
        };
        assert_eq!(point.x, 4.0);
    }
}
