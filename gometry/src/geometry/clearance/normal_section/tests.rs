//! Complete curved-window decisions through the production section adapter.

use geographiclib_rs::Geodesic;

use super::sections_deviation;
use crate::crs::{
    GeodesicMetric, MetricModel, NormalDistanceCurve, NormalDistanceSection, SelectedSphere,
    SphereRadius,
};
use crate::geographic::GeographicFrame;
use crate::geometry::{ExpansionBudget, Point};

#[rstest::rstest]
#[case::interior_exceeds_vertex_tolerance(7.0, 15.0, false)]
#[case::complete_window_below_tolerance(14.0, 40.0, false)]
#[case::unfinished_window_keeps_its_upper(14.0, 40.0, true)]
#[cfg_attr(
    miri,
    ignore = "the selected metric resolves CRS metadata through PROJ"
)]
fn deviation_bounds_original_arc_interiors(
    #[case] radius: f64,
    #[case] degrees: f64,
    #[case] exhausted: bool,
) {
    let frame = GeographicFrame::crs84();
    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("the measuring CRS is geographic")
    };
    *sphere = Some(SelectedSphere::Radius(SphereRadius::new(radius).unwrap()));
    let metric = GeodesicMetric::from_model(&model).unwrap();
    let points = [
        Point::new_raw_xy(-80.0, 0.0),
        Point::new_raw_xy(-60.0, 10.0),
        Point::new_raw_xy(60.0, 10.0),
        Point::new_raw_xy(80.0, 0.0),
    ];
    let curves: Vec<_> = points
        .array_windows()
        .map(|&pair| NormalDistanceCurve::new(frame, pair).unwrap().unwrap())
        .collect();
    let unit = Geodesic::new(1.0, 0.0);
    let sections: Vec<_> = curves
        .iter()
        .map(|curve| NormalDistanceSection::original(curve, &unit).unwrap())
        .collect();
    let shortcut = NormalDistanceCurve::new(frame, [points[0], points[3]])
        .unwrap()
        .unwrap();
    let shortcut = NormalDistanceSection::original(&shortcut, &unit).unwrap();
    let mut work = ExpansionBudget::new("simplify", "tolerance");
    if exhausted {
        work.add(work.remaining()).unwrap();
    }
    let limit = radius * degrees.to_radians();
    let result = sections_deviation(&metric, sections.iter(), &shortcut, limit, &mut work).unwrap();
    // All stored vertices are within ten degrees of the equatorial shortcut.
    // The middle original arc instead bows to atan(tan(10°)/cos(60°)), between
    // nineteen and twenty degrees. Vertex-only or local-turn tests miss it.
    assert!(points.iter().all(|point| point.y.abs() <= 10.0));
    if degrees < 20.0 {
        assert!(result.bounds.lower > limit);
        assert!(result.attained.unwrap().source.point.y > 15.0);
    } else if exhausted {
        assert!(result.bounds.lower < limit && result.bounds.upper > limit);
    } else {
        assert!(result.bounds.upper <= limit);
    }
}
