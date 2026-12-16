//! Source placement, retained carrier and exact station tests.

use super::*;
use crate::geometry::ordinates::RootId;
use crate::geometry::{CoordinateAxes, ExpansionBudget};

#[rstest::rstest]
#[case::seam("LINESTRING(170 10,-170 20)")]
#[case::polar("LINESTRING(0 80,180 80)")]
#[cfg_attr(miri, ignore = "Miri cannot build the native spherical construction")]
fn unchanged_spherical_covers_keep_the_native_principal_publication(#[case] wkt: &str) {
    let frame = crate::geographic::GeographicFrame::crs84();
    let original = crate::geometry::OriginalSource::build_rows(
        TopologyDomain::Spherical(frame),
        &[crate::io::parse_wkt(wkt).unwrap()],
        &mut ExpansionBudget::for_input("native input cover", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    assert!(
        source.span_count() > 0,
        "the principal-decoder cover must exercise actual native source spans"
    );
    let limits = [
        SourceSampleParameter::endpoint(false, ExactRational::zero()),
        SourceSampleParameter::endpoint(true, ExactRational::one()),
    ];
    for span in 0..source.span_count() {
        let dart = (span as u32).wrapping_mul(2);
        let cover = source
            .source_interval_coordinate_cover(dart, SpanSampling::Native, limits.each_ref())
            .unwrap()
            .unwrap();
        assert!(
            cover.minx() >= -180.0 && cover.maxx() <= 180.0,
            "a conservative normal cap cannot change the actual native decoder's sheet"
        );
        assert!(cover.miny() >= -90.0 && cover.maxy() <= 90.0);
        for fraction in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let point = source.sample_native(dart, fraction).unwrap();
            assert!(cover.minx() <= point.x && point.x <= cover.maxx());
            assert!(cover.miny() <= point.y && point.y <= cover.maxy());
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot build the native spherical construction")]
fn native_principal_interiors_do_not_erase_literal_endpoint_inputs() {
    let original = crate::geometry::OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[crate::io::parse_wkt("LINESTRING(710 -10,730 10)").unwrap()],
        &mut ExpansionBudget::for_input("native input cover", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    let limits = [
        SourceSampleParameter::endpoint(false, ExactRational::zero()),
        SourceSampleParameter::endpoint(true, ExactRational::one()),
    ];
    let mut seen = [false; 2];
    for span in 0..source.span_count() {
        let dart = (span as u32).wrapping_mul(2);
        let cover = source
            .source_interval_coordinate_cover(dart, SpanSampling::Native, limits.each_ref())
            .unwrap()
            .unwrap();
        for fraction in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let point = source.sample_native(dart, fraction).unwrap();
            assert!(cover.minx() <= point.x && point.x <= cover.maxx());
            assert!(cover.miny() <= point.y && point.y <= cover.maxy());
            seen[0] |= matches!((point.x, point.y), (-10.0, -10.0));
            seen[1] |= matches!((point.x, point.y), (10.0, 10.0));
        }
    }
    assert_eq!(seen, [true; 2], "geometry uses the point executor's sheet");

    // The geometry sampler does not issue original record inputs. Ask the
    // same field visitor used to execute each retained endpoint, not just
    // the catalog (which would miss a lost or reprojected request).
    let root = RootId::try_from(0_usize).unwrap();
    let nodes = source.original_images(root).unwrap();
    let rows = source.request_nodes(&nodes, CoordinateAxes::XY).unwrap();
    let mut inputs = Vec::new();
    for (node, row) in nodes.into_iter().zip(rows) {
        source
            .visit_node_field_sources(node, &row.requests, |request, point| {
                assert_eq!(request.root(), root);
                inputs.push((point.x, point.y));
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(inputs, [(710.0, -10.0), (730.0, 10.0)]);
}

#[test]
fn complete_longitude_cover_tracks_the_actual_input_sheet() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let anchor = [360.0, 0.0].map(ExactRational::from_f64);
    let mut cover = None;
    include_anchored_cover(
        TopologyDomain::Chart(frame),
        &anchor,
        &mut cover,
        Bounds::new_raw(-180.0, -1.0, 180.0, 1.0),
    )
    .unwrap();
    let cover = cover.unwrap();
    assert_eq!([cover.minx(), cover.maxx()], [180.0, 540.0]);
    for longitude in [-180.0, -90.0, 0.0, 90.0, 180.0] {
        let actual = super::super::source_view::original_point_near_anchor(
            frame,
            &anchor,
            [longitude, 0.0].map(ExactRational::from_f64),
        )
        .unwrap();
        let actual = actual[0].round().unwrap();
        assert!(cover.minx() <= actual && actual <= cover.maxx());
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical source construction"
)]
fn shared_angular_station_reparameterizes_native_and_chart_inputs_without_sharing_fields() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let mut work = ExpansionBudget::for_input("source stations", "original records");
    let spherical = OriginalSource::build_rows(
        TopologyDomain::Spherical(frame),
        &[crate::io::parse_wkt("LINESTRING ZM(0 0 11 0,30 0 29 3000)").unwrap()],
        &mut work,
    )
    .unwrap();
    let chart = OriginalSource::build_rows(
        TopologyDomain::Chart(frame),
        &[crate::io::parse_wkt("LINESTRING ZM(0 0 31 0,30 0 49 6000)").unwrap()],
        &mut work,
    )
    .unwrap();
    let OriginalSource::Spherical(spherical) = spherical else {
        unreachable!()
    };
    let OriginalSource::Chart(chart) = chart else {
        unreachable!()
    };
    let root = RootId::try_from(0_usize).unwrap();
    let dart = u32::try_from(
        (0..spherical.span_count())
            .find(|span| {
                spherical
                    .source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .unwrap(),
    )
    .unwrap()
    .wrapping_mul(2);
    let third = SourceSampleParameter::numerical(
        ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap(),
    );
    let station = angular_source_station(
        spherical.as_ref(),
        dart,
        SpanSampling::Original(root),
        &third,
    )
    .unwrap()
    .unwrap();
    let limits = [
        SourceSampleParameter::endpoint(false, ExactRational::zero()),
        SourceSampleParameter::endpoint(true, ExactRational::one()),
    ];
    let SourceInterior::Station(native) = locate_angular_source_station(
        spherical.as_ref(),
        dart,
        SpanSampling::Native,
        limits.each_ref(),
        &station,
    )
    .unwrap() else {
        panic!("ten degrees is interior to the spherical carrier")
    };
    let native_point = spherical
        .parameter_sampler((dart / 2) as usize, SpanSampling::Native, &native)
        .sample_xy()
        .unwrap();
    let copied_fraction = spherical
        .parameter_sampler((dart / 2) as usize, SpanSampling::Native, &third)
        .sample_xy()
        .unwrap();
    // Angular evaluation in degrees; this is far below the 0.1-degree
    // displacement caused by copying the ray-blend fraction.
    approx::assert_abs_diff_eq!(native_point.x, 10.0, epsilon = 1e-12);
    assert!((copied_fraction.x - native_point.x).abs() > 0.05);
    assert!(native.event().is_none());
    let chart_dart = u32::try_from(
        (0..chart.span_count())
            .find(|span| {
                chart
                    .source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .unwrap(),
    )
    .unwrap()
    .wrapping_mul(2);
    let SourceInterior::Station(chart_parameter) = locate_angular_source_station(
        chart.as_ref(),
        chart_dart,
        SpanSampling::Native,
        limits.each_ref(),
        &station,
    )
    .unwrap() else {
        panic!("the same physical point is interior to the Chart source")
    };
    let chart_point = chart
        .parameter_sampler(
            (chart_dart / 2) as usize,
            SpanSampling::Native,
            &chart_parameter,
        )
        .sample_xy()
        .unwrap();
    approx::assert_abs_diff_eq!(chart_point.x, 10.0, epsilon = 1e-12);
    let geodesic = geographiclib_rs::Geodesic::wgs84();
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let access = || Ok(&metric);
    for (catalog, requests, expected_z, expected_m) in [
        (
            spherical.source_catalog(),
            spherical
                .request_span_point(
                    dart,
                    &[native_point.x, native_point.y].map(ExactRational::from_f64),
                    CoordinateAxes::XYZM,
                )
                .unwrap(),
            17.0,
            1000.0,
        ),
        (
            chart.source_catalog(),
            chart
                .request_span_point(
                    chart_dart,
                    &[chart_point.x, chart_point.y].map(ExactRational::from_f64),
                    CoordinateAxes::XYZM,
                )
                .unwrap(),
            37.0,
            2000.0,
        ),
    ] {
        let request = &requests.requests[0];
        let mut curve = SourceCurve::<crate::crs::EllipsoidMetric>::from_root(
            catalog.source_root(request.root()).unwrap(),
            Some(&access),
        )
        .unwrap();
        let (z, m) = curve
            .sample_ordinates(request.parameter().round().unwrap())
            .unwrap();
        approx::assert_abs_diff_eq!(z.0.unwrap(), expected_z, epsilon = 1e-10);
        approx::assert_abs_diff_eq!(m.0.unwrap(), expected_m, epsilon = 1e-9);
    }
}
