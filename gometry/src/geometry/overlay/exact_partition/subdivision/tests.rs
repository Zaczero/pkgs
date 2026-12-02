use super::*;
use crate::geometry::ordinates::take_source_arc_observations;
use crate::geometry::overlay::rect::rect_polygon;

#[test]
fn traced_line_ranges_reject_clip_rectangle_segments_as_line_provenance() {
    let source = crate::io::parse_wkt("LINESTRING (0 0, 1 1)").unwrap();
    let left = Shape::Polygon(rect_polygon(Bounds::new_raw(-1.0, -1.0, 0.5, 2.0)).unwrap());
    let right = Shape::Polygon(rect_polygon(Bounds::new_raw(0.5, -1.0, 2.0, 2.0)).unwrap());
    let inventory = ExactSourceInventory::from_shapes(&[&source, &left, &right]).unwrap();
    let mut budget = ExpansionBudget::new("subdivide", "traced line range control");
    let partition = inventory.partition(&mut budget).unwrap();
    let ranges =
        source_line_ranges(LineSource::from_shape(&source).expect("source is lineal")).unwrap();
    let mut work = Unmetered;
    let source_ids = (0..inventory.source_segments.len()).collect::<Vec<_>>();
    let views = partition
        .source_span_trace_views(&inventory.source_segments, &source_ids, &mut work)
        .unwrap();
    let views = SourceLineTraceViews { source_ids, views };
    let drawing =
        super::super::retained::RetainedDrawing::build(&partition, "subdivide", &mut budget)
            .unwrap();
    let rows = drawing
        .row_support(&inventory, &partition, false, &mut work)
        .unwrap();
    let selected = CellSelection::intersection_pair(&rows, [0, 1]);
    let embedding = embedding::Embedding::from_retained(&partition, drawing);

    assert!(
        ranges.iter().map(Range::len).sum::<usize>() < views.views.len(),
        "the partition inventory includes clip-rectangle segments"
    );
    reset_source_line_runs_calls();
    let Err(error) = inventory.source_line_runs(
        &partition, &embedding, &ranges, &views, &selected, true, &mut work,
    ) else {
        panic!("clip-rectangle segments have no source-line trace");
    };
    assert_eq!(source_line_runs_calls(), 1);
    assert!(
        error
            .to_string()
            .contains("line member source ranges omit partition source segments"),
        "{error}"
    );

    let source_views = inventory
        .source_line_trace_views(&partition, &mut work)
        .unwrap();
    assert_eq!(
        source_views.source_ids,
        vec![0],
        "the line view remaps only operand-0 source rows"
    );
    let mut omitted_source = source_views;
    omitted_source.source_ids.pop();
    omitted_source.views.pop();
    reset_source_line_runs_calls();
    let Err(error) = inventory.source_line_runs(
        &partition,
        &embedding,
        &ranges,
        &omitted_source,
        &selected,
        true,
        &mut work,
    ) else {
        panic!("an omitted operand-0 source row cannot be admitted");
    };
    assert_eq!(source_line_runs_calls(), 1);
    assert!(
        error
            .to_string()
            .contains("line member source ranges omit partition source segments"),
        "{error}"
    );
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "the fallible geometry setup propagates with `?`; assertions are the test oracle"
)]
#[expect(
    clippy::float_cmp,
    reason = "these exact coordinates identify original source roots; a tolerance could admit the wrong edge"
)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn ordinary_traced_subdivision_resolves_reversed_and_partial_root_coowners() -> Result<()> {
    let crs = concat!(
        "GEOGCS[\"Custom grad\",DATUM[\"Custom datum\",",
        "SPHEROID[\"Custom\",7000000,150]],PRIMEM[\"Greenwich\",0],",
        "UNIT[\"grad\",0.015707963267948967],",
        "AXIS[\"Longitude\",EAST],AXIS[\"Latitude\",NORTH]]"
    );
    let model = crate::crs::metric_model(Some(crs))?;
    let crate::crs::MetricModel::Geodesic { frame, .. } = &model else {
        return Err(crate::crs::CrsError::invalid(
            "custom test CRS is not geographic",
        ));
    };
    let frame = *frame;
    let axes = CoordinateAxes::new(crate::geometry::HasZ(true), crate::geometry::HasM(true));
    let scale = 10.0 / 9.0;
    let line = |coordinates: &[(f64, f64)], ordinates: &[(f64, f64)]| -> Result<LineSeq> {
        let points = coordinates
            .iter()
            .zip(ordinates)
            .map(|(&(x, y), &(z, m))| {
                Point::new_raw_axes(x * scale, y * scale, ZOrdinate(Some(z)), MOrdinate(Some(m)))
            })
            .collect::<Vec<_>>();
        Ok(LineSeq::from_proven(CoordSeq::try_from_points(&points)?))
    };

    for (partial_z, complete_ordinates) in [(7.0, true), (9.0, false)] {
        let original = Shape::multi_line_string(axes, vec![
            line(&[(0.0, 0.0), (12.0, 6.0)], &[(7.0, 70.0), (7.0, 70.0)])?,
            line(&[(12.0, 6.0), (0.0, 0.0)], &[(7.0, 70.0), (7.0, 70.0)])?,
            line(&[(4.0, 2.0), (10.0, 5.0)], &[
                (partial_z, 70.0),
                (partial_z, 70.0),
            ])?,
        ]);
        let (roots, initial_traces) = SubdivisionRootCatalog::from_line_shape(&original, frame)?;
        drop(initial_traces);

        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let root0_start = ExactRational::from_f64(5.0 / 12.0);
        let root1_start = ExactRational::from_f64(7.0 / 12.0);
        let partial_start = ExactRational::from_f64(1.0 / 6.0);
        let partial_end = ExactRational::one();
        let partial_producer_end = ExactRational::from_f64(5.0 / 7.0);
        let mut trace_work = Unmetered;
        let trace = SourceTrace::from_edge_rows(
            [vec![
                RootRange::from_mapped_with_work(
                    RootId::from_index(0),
                    root0_start,
                    one.clone(),
                    zero.clone(),
                    one.clone(),
                    &mut trace_work,
                )?,
                RootRange::from_mapped_with_work(
                    RootId::from_index(1),
                    root1_start,
                    zero.clone(),
                    zero.clone(),
                    one,
                    &mut trace_work,
                )?,
                RootRange::from_mapped_with_work(
                    RootId::from_index(2),
                    partial_start,
                    partial_end,
                    zero,
                    partial_producer_end,
                    &mut trace_work,
                )?,
            ]],
            &mut trace_work,
        )?;
        let traces = [trace];
        let child = Shape::LineString(line(&[(5.0, 2.5), (12.0, 6.0)], &[
            (7.0, 70.0),
            (7.0, 70.0),
        ])?);
        let left = Shape::Polygon(
            rect_polygon(Bounds::new_raw(
                5.0 * scale,
                2.5 * scale,
                7.0 * scale,
                6.0 * scale,
            ))
            .unwrap(),
        );
        let right = Shape::Polygon(
            rect_polygon(Bounds::new_raw(
                7.0 * scale,
                2.5 * scale,
                12.0 * scale,
                6.0 * scale,
            ))
            .unwrap(),
        );
        let inventory = ExactSourceInventory::from_shapes(&[&child, &left, &right])?;
        let mut budget = ExpansionBudget::new("subdivide", "coowner trace control");
        let mut partition = inventory.partition(&mut budget)?;
        partition.set_geographic_frame(frame);
        let metric = crate::crs::GeodesicMetric::from_model(&model)?;
        let metric_calls = std::cell::Cell::new(0_usize);
        let metric_access = || -> Result<&crate::crs::GeodesicMetric> {
            metric_calls.set(metric_calls.get().saturating_add(1));
            Ok(&metric)
        };
        let context = SourceArcContext::new(
            crate::geometry::TopologyDomain::Chart(frame),
            Some(&metric_access),
        );

        drop(take_source_arc_observations());
        let mut evaluation_states = RootEvaluationStates::default();
        let parts = inventory.subdivision_parts_with_roots(
            &partition,
            &SubdivisionTraceRequest {
                source_shape: &child,
                source_traces: Some(&traces),
                roots: &roots,
                declared_axes: axes,
                strict: false,
                clip_operands: [1, 2],
                context: &context,
            },
            &mut evaluation_states,
            &mut budget,
            &mut trace_work,
        )?;
        let observations = take_source_arc_observations();
        let cut_points = parts
            .iter()
            .flat_map(|part| {
                let mut points = Vec::new();
                part.shape.for_each_point(|point| {
                    if (point.x - 7.0 * scale).abs() <= 1e-12
                        && (point.y - 3.5 * scale).abs() <= 1e-12
                    {
                        points.push(point);
                    }
                });
                points
            })
            .collect::<Vec<_>>();
        assert!(!cut_points.is_empty());
        assert!(metric_calls.get() > 0);
        assert!(observations.iter().any(|observation| {
            observation.source[0].x == 0.0
                && observation.source[1].x == 12.0 * scale
                && (observation.parameter - 7.0 / 12.0).abs() <= 1e-15
        }));
        assert!(observations.iter().any(|observation| {
            observation.source[0].x == 12.0 * scale
                && observation.source[1].x == 0.0
                && (observation.parameter - 5.0 / 12.0).abs() <= 1e-15
        }));
        assert!(observations.iter().any(|observation| {
            observation.source[0].x == 4.0 * scale
                && observation.source[1].x == 10.0 * scale
                && (observation.parameter - 0.5).abs() <= 1e-15
        }));
        if complete_ordinates {
            assert!(cut_points.iter().all(|point| point.axes == axes));
            assert!(cut_points.iter().all(|point| point.z() == Some(7.0)));
            assert!(cut_points.iter().all(|point| point.m() == Some(70.0)));
        } else {
            // Constant source fields make the independent mean 23/3 regardless
            // of the physical metric's unequal endpoint-relative fractions.
            assert!(cut_points.iter().all(|point| point.axes == axes));
            assert!(cut_points.iter().all(|point| {
                point
                    .z()
                    .is_some_and(|z| (z - 23.0 / 3.0).abs() <= 2.0 * f64::EPSILON * z.abs())
            }));
            assert!(cut_points.iter().all(|point| point.m() == Some(70.0)));
        }
    }
    Ok(())
}

#[test]
fn public_chart_subdivision_uses_ordinary_source_line_runs() {
    let shape = crate::io::parse_wkt(
        "LINESTRING (30 0, -30 30, -29 31, -28 32, -27 33, -26 34, -25 35, -24 36, -23 37)",
    )
    .unwrap();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        None,
    );

    reset_source_line_runs_calls();
    let result = shape.subdivide_with_context(8, false, &context);

    assert!(
        source_line_runs_calls() > 0,
        "ordinary geographic subdivision carries original line roots through exact cuts"
    );
    let parts = result.expect("ordinary Chart subdivision preserves the retained branch");
    let mut counts = crate::geometry::ShapeCountQuery::default();
    assert!(!parts.is_empty());
    assert!(parts.iter().all(|part| {
        counts
            .coordinate_count(part)
            .is_some_and(|count| count <= 8)
    }));
    let points = parts.iter().flat_map(|part| {
        let mut points = Vec::new();
        part.for_each_point(|point| points.push(point));
        points
    });
    let points = points.collect::<Vec<_>>();
    for (x, y) in [(30.0, 0.0), (-30.0, 30.0)] {
        assert!(
            points
                .iter()
                .any(|&point| crate::geometry::same_point(point, crate::geometry::XY::new(x, y))),
            "subdivision retains the source edge endpoint ({x}, {y})"
        );
    }
    let mut cuts = points
        .iter()
        .filter(|point| 0.0 < point.y && point.y < 30.0)
        .peekable();
    assert!(
        cuts.peek().is_some(),
        "the first source edge must actually be cut"
    );
    for point in cuts {
        assert!(
            (point.x - (30.0 - 2.0 * point.y)).abs() <= 2e-12,
            "output point {point:?} is off the authored Chart branch"
        );
    }
}

#[rstest::rstest]
#[case::wrapped(-179.0)]
#[case::lifted(181.0)]
fn chart_subdivision_retains_literal_seam_edge_and_fields(#[case] end: f64) {
    let shape = crate::io::parse_wkt(&format!(
        "LINESTRING ZM (179 0 1 11, {end} 30 2 12, -178 31 3 13, -177 32 4 14, \
         -176 33 5 15, -175 34 6 16, -174 35 7 17, -173 36 8 18, -172 37 9 19)"
    ))
    .unwrap();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let parts = shape.subdivide_with_context(8, false, &context).unwrap();
    let points = |shape: &crate::geometry::Shape| {
        let mut points = Vec::new();
        shape.for_each_point(|point| points.push(point));
        points
    };
    let original = points(&shape);
    assert_eq!(parts.len(), 2);
    assert_eq!(points(&parts[0]), original[..8]);
    assert_eq!(points(&parts[1]), original[7..]);
}

#[test]
fn line_source_ranges_reserve_only_stored_multiline_values() {
    let line = LineSeq::from_proven(
        CoordSeq::try_from_xy(&[XY::new(0.0, 0.0), XY::new(1.0, 0.0)]).unwrap(),
    );
    let mut members = Vec::with_capacity(65);
    for _ in 0..64 {
        members.push(crate::geometry::MultiMember::Empty);
    }
    members.push(crate::geometry::MultiMember::Value(line));
    let lines = MultiLineString::try_new(crate::geometry::CoordinateAxes::XY, members).unwrap();
    let member_count = lines.member_count();
    assert_eq!(lines.len(), 1);

    let shape = Shape::MultiLineString(lines);
    let source = LineSource::from_shape(&shape).expect("multiline source");
    let ranges = source_line_ranges(source).unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0], 0..1);
    assert!(ranges.capacity() < member_count);
}
