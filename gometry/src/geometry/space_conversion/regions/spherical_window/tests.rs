//! Spherical source-window restriction and geometry publication tests.

use super::super::source_view::WindowClosure;
use super::*;
use crate::crs::TransformOptions;
use crate::crs::frame::{Frame, crs_arc_static};
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::ordinates::RequestProvenance;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::space_conversion::SpaceShapeTransform;

#[test]
fn window_ancestry_admits_directed_faces_without_an_exterior_parent() {
    let points = [[0., 0.], [2., 0.], [2., 2.], [0., 2.]].map(|[x, y]| XY::new(x, y));
    let edges = [[0, 1], [2, 1], [2, 3], [3, 0]];
    let ControlFlow::Continue(cells) =
        RoundedCells::from_literal(points.to_vec(), &edges, &mut Unmetered).unwrap()
    else {
        panic!("the four distinct edges form an admitted literal square");
    };
    let mut inputs = edges.map(|nodes| StagedInput {
        nodes,
        native: None,
        faces: [None; 2],
        selected: false,
    });
    inputs[0].faces = [Some(7), Some(11)];
    inputs[1].faces = [Some(12), Some(7)];
    inputs[1].selected = true;
    let Ok(WindowLabels { parents, spans }) = WindowLabels::inherit(&cells, &inputs, true) else {
        panic!("opposite uses agree in the bounded face and cannot label the exterior");
    };
    assert_eq!(parents, [None, Some(7)]);
    let mut selected = spans
        .iter()
        .enumerate()
        .filter_map(|(span, selected)| selected.then_some(span));
    let span = selected.next().expect("the reversed use selects its span");
    assert!(selected.next().is_none());
    assert!(cells.span_inputs(span).iter().any(|input| input.input == 1));

    inputs[1].faces[1] = Some(8);
    assert!(matches!(
        WindowLabels::inherit(&cells, &inputs, true),
        Err(WindowAncestryIssue::Conflicting)
    ));
    inputs[0].faces[0] = None;
    inputs[1].faces[1] = None;
    assert!(matches!(
        WindowLabels::inherit(&cells, &inputs, true),
        Err(WindowAncestryIssue::Missing)
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn current_window_union_keeps_disjoint_runs_without_internal_guard_cuts() {
    let input = crate::io::parse_wkt("LINESTRING (10 0, 40 0)").unwrap();
    let original =
        Arc::new(RetainedSphericalSource::build(&[input], GeographicFrame::crs84(), None).unwrap());
    let band = |west, east| Bounds::new_raw(west, -5.0, east, 5.0);
    let view = SphericalWindowSource::build(
        original,
        &[band(8.0, 42.0)],
        CoordinateAxes::XY,
        &SourceArcContext::<GeodesicMetric>::cartesian(),
        &ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        },
        &mut ExpansionBudget::new("window union", "native window"),
    )
    .unwrap();
    let replacement = view
        .prepare_current_windows(&[
            band(12.0, 17.0),
            band(16.0, 23.0),
            band(25.0, 26.0),
            band(32.0, 35.0),
        ])
        .unwrap()
        .expect("ordinary equatorial current has an exact window restriction");
    let (view, _) = view.restrict_current(replacement);
    let layout = view.selected_layout();
    let mut runs = layout
        .lines
        .iter()
        .map(|walk| {
            let mut longitudes = walk
                .nodes(&view)
                .map(|node| view.site(node).point.x.to_bits())
                .collect::<Vec<_>>();
            longitudes.sort_unstable();
            longitudes
        })
        .collect::<Vec<_>>();
    runs.sort_unstable();
    assert_eq!(
        runs,
        [[12.0_f64, 23.0], [25.0, 26.0], [32.0, 35.0]].map(|ends| ends.map(f64::to_bits))
    );
    assert!(
        layout.points.is_empty(),
        "window contacts inside surviving runs are not isolated output"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn polar_closure_uses_only_the_sector_between_native_legs() {
    use crate::geometry::Shape;
    use crate::geometry::types::SurfaceSide;

    let Shape::Polygon(polygon) =
        crate::io::parse_wkt("POLYGON ((-60 80,60 80,150 90,-60 80))").unwrap()
    else {
        unreachable!("the polar sector is a polygon");
    };
    let input = Shape::Polygon(polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap());
    let original =
        Arc::new(RetainedSphericalSource::build(&[input], GeographicFrame::crs84(), None).unwrap());
    let view = SphericalWindowSource::build(
        original,
        &[Bounds::new_raw(-180.0, -90.0, 180.0, 90.0)],
        CoordinateAxes::XY,
        &SourceArcContext::<GeodesicMetric>::cartesian(),
        &ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        },
        &mut ExpansionBudget::new("polar sector", "native window"),
    )
    .unwrap();
    let layout = view.selected_layout();
    assert!(layout.points.is_empty() && layout.lines.is_empty());
    let ArealLayout::Boundaries(walks) = layout.areal else {
        panic!("a bounded sector retains its directed boundary");
    };
    let mut polar = walks
        .iter()
        .flat_map(|(_, walk)| walk.nodes(&view))
        .map(|node| view.site(node).point)
        .filter(|point| same_topological_coordinate(point.y, 90.0))
        .map(|point| point.x)
        .collect::<Vec<_>>();
    polar.sort_unstable_by(f64::total_cmp);
    assert_eq!(polar.first(), Some(&-60.0));
    assert_eq!(polar.last(), Some(&60.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn an_interior_pole_is_a_transparent_cut_with_its_actual_semantic_carrier() {
    let input = crate::io::parse_wkt("LINESTRING(0 70,180 80)").unwrap();
    let original =
        Arc::new(RetainedSphericalSource::build(&[input], GeographicFrame::crs84(), None).unwrap());
    assert!((0..original.node_count()).all(|node| {
        !same_topological_coordinate(original.source_site(node as u32).unwrap().y, 90.0)
    }));
    let view = SphericalWindowSource::build(
        Arc::clone(&original),
        &[Bounds::new_raw(-180.0, -90.0, 180.0, 90.0)],
        CoordinateAxes::XY,
        &SourceArcContext::<GeodesicMetric>::cartesian(),
        &ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        },
        &mut ExpansionBudget::new("source pole", "native window"),
    )
    .unwrap();
    let mut poles = 0;
    for node in (0..view.node_count()).map(|node| node as u32) {
        if !same_topological_coordinate(view.site(node).point.y, 90.0) {
            continue;
        }
        let mut found = false;
        view.visit_spherical_node_stations(node, &original, |station| {
            let span = station.span();
            for end in [ExactRational::zero(), ExactRational::one()] {
                let endpoint = original.rational_station(span, end);
                assert!(!original.compare_stations(&station, &endpoint)?.is_eq());
            }
            let mut bindings = original.span_bindings((span as u32).wrapping_mul(2));
            assert_eq!(bindings.next().unwrap().0.root().index(), 0);
            assert!(bindings.all(|(binding, _)| binding.root().index() == 0));
            found = true;
            Ok(())
        })
        .unwrap();
        poles += usize::from(found);
    }
    assert!(
        poles > 0,
        "the physical pole retains its interior carrier station"
    );
    assert!(!view.selected_layout().lines.is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn outward_zero_corner_keeps_its_actual_native_contact_and_original_fields() {
    use crate::geometry::space::DirectedRegionAdmission;

    let frame = GeographicFrame::crs84();
    let input = crate::io::parse_wkt(
        "POLYGON ZM((0 0 11 101,1 0 13 103,1 15 17 107,0 15 19 109,0 0 11 101))",
    )
    .unwrap();
    let input = DirectedRegionAdmission::default()
        .admit(&input)
        .expect("the counterclockwise corner ring admits its occupied left side");
    let original = crate::geometry::OriginalSource::build_rows(
        crate::geometry::TopologyDomain::Spherical(frame),
        std::slice::from_ref(&input),
        &mut ExpansionBudget::new("source corner", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(original) = original else {
        unreachable!()
    };
    let window = Bounds::new_raw(
        0.0_f64.next_down(),
        0.0_f64.next_down(),
        2.0_f64.next_up(),
        15.0_f64.next_up(),
    );
    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric as &_),
    );
    let view = SphericalWindowSource::build_observed(
        Arc::clone(&original),
        &[window],
        input.axes(),
        &context,
        transform.precision().unwrap(),
        &mut ExpansionBudget::new("source corner", "restricted drawing"),
        |source, mapped, assignment, first_guard_port| {
            let corner = Point::new_raw_xy(window.minx(), window.miny());
            let ports = [0, 1].map(|side| {
                source.guard_sides(0)[side]
                    .iter()
                    .find(|port| crate::geometry::same_point(port.point, corner))
                    .expect("both walls retain the complete producer-declared corner")
            });
            assert_eq!(ports[0].node, ports[1].node);
            let corner_node = ports[0].node;
            assert!(source.semantic_node(corner_node).is_none());
            assert!(crate::geometry::same_point(
                source.source_site(corner_node).unwrap(),
                corner
            ));
            for port in &source.guard_sides(0)[1] {
                assert!(source.semantic_node(port.node).is_none());
            }
            let schedule = guard_ports(source, mapped, window, 0).unwrap();
            for side in [0, 1] {
                let ports = schedule[side]
                    .iter()
                    .filter(|&&(port, _)| {
                        mapped.image.field_row(port)
                            == mapped.image.field_row(mapped.node(corner_node))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    ports.len(),
                    1,
                    "both walls use the same source-free guard corner"
                );
                assert!(crate::geometry::same_point(ports[0].1, corner));
            }
            assert!(
                source.guard_sides(0)[0]
                    .iter()
                    .all(|port| source.semantic_node(port.node).is_none())
            );
            assert!(
                assignment.ports.len() > first_guard_port,
                "the source drawing needs actual source-free guard intervals",
            );
            for port in &assignment.ports[first_guard_port..] {
                let existing = mapped
                    .image
                    .field_rows()
                    .iter()
                    .position(|&physical| physical == port.node as usize)
                    .expect("every guard port is issued by an existing mapped source site");
                let point = *mapped.image.point(existing);
                assert!(
                    frame.same_spherical_site(port.point, point).unwrap(),
                    "literal side aliases cannot split a known physical node in the proof",
                );
            }
        },
    )
    .unwrap();
    assert!(std::ptr::eq(
        view.source_catalog(),
        original.source_catalog()
    ));
    let mut seen = false;
    let mut upper_seen = false;
    for node in 0..view.node_count() {
        let node = node as u32;
        let requests = view
            .request_nodes(&[node], input.axes())
            .unwrap()
            .pop()
            .unwrap();
        view.visit_node_field_sources(node, &requests.requests, |request, point| {
            if request.provenance() == RequestProvenance::Retained
                && (request.parameter().is_zero() || request.parameter().is_one())
                && crate::geometry::same_point(point, Point::new_raw_xy(0.0, 0.0))
            {
                seen = true;
            }
            if request.provenance() == RequestProvenance::Retained
                && (request.parameter().is_zero() || request.parameter().is_one())
                && crate::geometry::same_point(point, Point::new_raw_xy(0.0, 15.0))
            {
                upper_seen = true;
                assert_eq!(
                    view.site(node).point.x,
                    0.0,
                    "the outward guard does not move the authored upper endpoint",
                );
            }
            Ok(())
        })
        .unwrap();
    }
    assert!(
        seen,
        "the genuine corner's original field duty survives opening"
    );
    assert!(
        upper_seen,
        "the upper contact keeps its original record despite side nomination",
    );
    let restrict_meridian = |longitude| {
        SphericalWindowSource::build(
            Arc::clone(&original),
            &[Bounds::new_raw(
                longitude,
                window.miny(),
                longitude,
                window.maxy(),
            )],
            input.axes(),
            &context,
            transform.precision().unwrap(),
            &mut ExpansionBudget::new("source corner", "degenerate restricted drawing"),
        )
        .unwrap()
    };
    let meridian = restrict_meridian(0.0);
    assert!(
        meridian.selection().spans.iter().any(|&selected| selected),
        "the literal zero-width window keeps its actual original meridian",
    );
    assert!(
        meridian.sites.iter().all(|site| site.point.x == 0.0),
        "native endpoints and guards use the same degenerate literal side",
    );
    let exterior = restrict_meridian(window.minx());
    assert!(!exterior.selection().spans.iter().any(|&selected| selected));
    assert!(!exterior.selection().nodes.iter().any(|&selected| selected));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn closed_native_window_membership_uses_seam_and_pole_identity() {
    let frame = GeographicFrame::crs84();
    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let original = crate::geometry::OriginalSource::build_rows(
        crate::geometry::TopologyDomain::Spherical(frame),
        &[crate::geometry::Shape::Polygon(
            crate::geometry::Polygon::full(),
        )],
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(original) = original else {
        unreachable!()
    };
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric as &_),
    );
    for (window, included, excluded) in [
        (
            Bounds::new_raw(-180.0, -10.0, -170.0, 10.0),
            [[-180.0, 0.0], [180.0, 0.0], [540.0, 0.0]],
            [[-169.0, 0.0], [170.0, 0.0], [-180.0, 11.0]],
        ),
        (
            Bounds::new_raw(170.0, -10.0, 180.0, 10.0),
            [[-180.0, 0.0], [180.0, 0.0], [-540.0, 0.0]],
            [[169.0, 0.0], [-170.0, 0.0], [180.0, 11.0]],
        ),
        (
            Bounds::new_raw(-170.0, -10.0, 170.0, 10.0),
            [[-170.0, 0.0], [170.0, 0.0], [360.0, 5.0]],
            [[-180.0, 0.0], [180.0, 0.0], [0.0, 17.0]],
        ),
        (
            Bounds::new_raw(10.0, 80.0, 20.0, 90.0),
            [[10.0, 85.0], [0.0, 90.0], [180.0, 90.0]],
            [[0.0, 89.0], [25.0, 85.0], [15.0, 79.0]],
        ),
        (
            Bounds::new_raw(-20.0, -90.0, -10.0, -80.0),
            [[-15.0, -85.0], [0.0, -90.0], [180.0, -90.0]],
            [[0.0, -89.0], [-25.0, -85.0], [-15.0, -79.0]],
        ),
    ] {
        let view = SphericalWindowSource::build(
            Arc::clone(&original),
            &[window],
            CoordinateAxes::XY,
            &context,
            transform.precision().unwrap(),
            &mut ExpansionBudget::new("to_space", "closed window membership"),
        )
        .unwrap();
        for [x, y] in included {
            assert_eq!(
                view.native_point_is_unselected(Point::new_raw_xy(x, y))
                    .unwrap(),
                Some(false),
                "the closed selected window includes the physical site ({x}, {y})"
            );
        }
        for [x, y] in excluded {
            assert_eq!(
                view.native_point_is_unselected(Point::new_raw_xy(x, y))
                    .unwrap(),
                Some(true),
                "the closed selected window excludes the physical site ({x}, {y})"
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn source_chart_window_refinement_preserves_accounts_until_actual_output() {
    use super::super::SourceView;
    use super::super::source_location::{OriginalGeometryLocation, SourceCutAdmission};
    use crate::geometry::embedding_completion::mapped::ChordFraction;
    use crate::geometry::{OriginalSource, TileGrid, TopologyDomain};

    let frame = GeographicFrame::crs84();
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(frame),
        &[crate::io::parse_wkt("LINESTRING(-10 10,10 20)").unwrap()],
        &mut ExpansionBudget::new("source chart", "original construction"),
    )
    .unwrap();
    let OriginalSource::Spherical(owner) = &original else {
        unreachable!()
    };
    let bounds = Bounds::new_raw(-8.0, 8.0, 8.0, 22.0);
    let context = SourceArcContext::<GeodesicMetric>::new(TopologyDomain::Spherical(frame), None);
    let precision = ConversionPrecision::Metric {
        tolerance: 0.1,
        metric: crate::crs::ResolvedMetric::COORDINATE,
    };
    let mut budget = ExpansionBudget::new("to_space", "actual output");
    budget.add(3).unwrap();
    let before = budget.used();
    // This is the production window constructor: its computational drawing
    // borrows these same output accounts without establishing their span map.
    let restricted = SphericalWindowSource::build(
        Arc::clone(owner),
        &[bounds],
        CoordinateAxes::XY,
        &context,
        &precision,
        &mut budget,
    )
    .unwrap();
    assert_eq!(
        budget.used(),
        before,
        "constructing a source window publishes no final records"
    );
    let layout = restricted.selected_layout();
    assert!(
        !layout.lines.is_empty(),
        "the real curve survives the source window"
    );
    let span = (layout.lines[0].darts()[0] / 2) as usize;
    let source = SourceView::Native(Arc::new(restricted));
    let selected = source.closed_geometry_selection().unwrap();
    let reference =
        RegionReference::regional(&source, &layout, selected.faces.into_iter(), false).unwrap();
    let mut mapped = MappedRegion::native_source_chart(
        &source,
        frame,
        CoordinateAxes::XY,
        &context,
        &precision,
        &mut budget,
    )
    .unwrap();
    let assignment = mapped.assignment(&reference).unwrap();
    let edge = assignment
        .intervals
        .iter()
        .position(|interval| interval.span == span)
        .expect("the surviving curved carrier has a current chart interval");
    let near = *mapped
        .image
        .point(assignment.intervals[edge].samples[0].port);
    let progress = mapped
        .refine(
            vec![MappedSampleRequest::Curve { edge, near }],
            &assignment.intervals,
            RefinementGoal::Topology,
        )
        .unwrap();
    assert!(
        progress.geometry_changed(),
        "the actual curved chart drawing must refine"
    );
    assert_eq!(
        mapped.budget.used(),
        before,
        "computational refinement must not charge an output recipient"
    );
    let progress = mapped
        .insert_original_geometry(&original, &[OriginalGeometryLocation::Root {
            root: RootId::try_from(0_usize).unwrap(),
            parameter: ExactRational::from_f64(0.4),
        }])
        .unwrap();
    assert!(
        progress.advanced(),
        "a genuine original station is placed on this chart"
    );
    assert!(!mapped.has_pending_original_geometry());
    assert_eq!(
        mapped.budget.used(),
        before,
        "computational original-station insertion has no publication cost"
    );
    drop(mapped);

    let mut exhausted = ExpansionBudget::new("to_space", "exhausted output");
    exhausted.add(exhausted.remaining()).unwrap();
    let spent = exhausted.used();
    let fine = ConversionPrecision::Metric {
        tolerance: 1e-4,
        metric: crate::crs::ResolvedMetric::COORDINATE,
    };
    let drawing = WindowDrawing::build_windows(Arc::clone(owner), &[bounds]).unwrap();
    let mut mapped = MappedRegion::native_source_chart(
        &drawing,
        frame,
        CoordinateAxes::XY,
        &context,
        &fine,
        &mut exhausted,
    )
    .unwrap();
    let drawing_reference = RegionReference::closed(
        &drawing,
        &SelectedLayout {
            areal: ArealLayout::Empty,
            lines: Vec::new(),
            points: mapped.image.live.clone(),
        },
        false,
        |dart| (drawing.proof_roles(dart).0, true),
    )
    .unwrap();
    let assignment = mapped.assignment(&drawing_reference).unwrap();
    let edge = assignment
        .intervals
        .iter()
        .position(|interval| {
            drawing.semantic_dart(interval.span).is_some()
                && !drawing
                    .proof_roles((interval.span as u32).wrapping_mul(2))
                    .0
        })
        .expect("the original curved carrier participates in the computational drawing");
    let near = *mapped
        .image
        .point(assignment.intervals[edge].samples[0].port);
    let progress = mapped
        .refine(
            vec![MappedSampleRequest::Curve { edge, near }],
            &assignment.intervals,
            RefinementGoal::Position,
        )
        .unwrap();
    assert!(
        progress.geometry_changed(),
        "output exhaustion cannot suppress useful computational chart refinement"
    );
    drop(mapped);
    assert_eq!(exhausted.used(), spent);
    assert_eq!(exhausted.remaining(), 0);

    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let operation =
        crate::crs::SpaceCoordinateTransform::new(&space, target, TransformOptions::default())
            .unwrap();
    let tile_precision = ConversionPrecision::Tile(Box::new(
        TileGrid::custom([-12.0, 5.0, 12.0, 25.0], 64).unwrap(),
    ));
    let requested = super::super::super::RequestedImage::Whole;
    operation.with_request(|held| held.with_stable_selection(|| {
            let selected = super::super::select_window_sources(
                super::super::CanonicalRegion::Spherical(Arc::clone(owner)),
                &[bounds], CoordinateAxes::XY, held, &context, &tile_precision,
                super::super::FieldDemand::GridEligibility, &mut budget,
            )?;
            let stage = selected.prepare_tile(
                &context, &tile_precision, &requested, &mut budget,
            )?;
            assert!(matches!(stage.image_admission(), super::super::RequiredAdmission::Admitted(_)),
                "the real restricted output image admits before further correction");
            let interval = stage.coordinate_intervals().into_iter().next()
                .expect("the actual curved output has a refinable source interval");
            let output_before = budget.used();
            let (stage, admission) = stage.refine_source_intervals(
                &context, &mut budget,
                vec![(interval, ChordFraction { parameter: ExactRational::from_f64(0.4) })],
            )?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if progress.geometry_changed()),
                "the final coordinate operation retains a genuine new output sample");
            assert!(budget.used() > output_before,
                "actual output refinement charges the same publication accounts");
            assert!(budget.used() > before);
            drop(stage);
            Ok(())
        })).unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn window_proof_guards_follow_current_native_ports_and_physical_ids() {
    let frame = GeographicFrame::crs84();
    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let original = crate::geometry::OriginalSource::build_rows(
        crate::geometry::TopologyDomain::Spherical(frame),
        &[
            crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
            crate::io::parse_wkt("LINESTRING(0 0,20 0)").unwrap(),
        ],
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(original) = original else {
        unreachable!()
    };
    let bounds = Bounds::new_raw(0.0, 0.0, 10.0, 10.0);
    let windows = [bounds, Bounds::new_raw(10.0, -5.0, 20.0, 15.0)];
    let source = WindowDrawing::build_windows(original, &windows).unwrap();
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric as &_),
    );
    let mut budget = ExpansionBudget::new("to_space", "generated output");
    let mut mapped = MappedRegion::<_, _>::native_source_chart(
        &source,
        frame,
        CoordinateAxes::XY,
        &context,
        transform.precision().unwrap(),
        &mut budget,
    )
    .unwrap();
    let reference = RegionReference::closed(
        &source,
        &SelectedLayout {
            areal: ArealLayout::Empty,
            lines: Vec::new(),
            points: mapped.image.live.clone(),
        },
        false,
        |dart| (source.proof_roles(dart).0, true),
    )
    .unwrap();
    let assignment = mapped.assignment(&reference).unwrap();
    let edge = assignment
        .intervals
        .iter()
        .position(|interval| {
            source.coincident_sides(interval.span, 0) & 2 != 0
                && interval.samples.iter().all(|sample| {
                    inside(
                        window_point(frame, *mapped.image.point(sample.port), bounds).unwrap(),
                        bounds,
                    )
                })
        })
        .expect("the native contact producer declares the equatorial side");
    let interval = &assignment.intervals[edge];
    let span = interval.span;
    let image = mapped.image.span(span).unwrap();
    let old_count = image.samples.len();
    let sampling = image.sampling;
    let super::super::source_placement::SourceInterior::Station(station) = source
        .source_interval_station(
            (span as u32).wrapping_mul(2),
            sampling,
            interval.samples.each_ref().map(|sample| &sample.parameter),
            &ExactRational::from_f64(0.5),
        )
        .unwrap()
    else {
        panic!("the equatorial source interval has an intervening native station");
    };
    let mut carrier = None;
    assert!(
        source
            .parameter_sampler(span, sampling, &station)
            .visit_geometry_uses(&mut |input| {
                carrier = Some(input.geometry_use_identity().carrier_key());
                ControlFlow::Break(())
            })
            .unwrap()
            .is_break()
    );
    let progress = mapped
        .insert_source_station(
            span,
            sampling,
            carrier.expect("the issued station retains its actual input carrier"),
            &station,
        )
        .unwrap();
    assert!(progress.geometry_changed());
    assert!(mapped.image.span(span).unwrap().samples.len() > old_count);
    let mut assignment = mapped.assignment(&reference).unwrap();
    let first_guard_port = assignment.ports.len();
    let first_guard_edge = assignment.edges.len();
    let sides = guard_schedules(&source, &mapped, &windows).unwrap();
    append_guard_edges(&source, &mapped, &mut assignment, &reference, &windows).unwrap();
    assert!(assignment.edges.len() > first_guard_edge);
    for port in &assignment.ports[first_guard_port..] {
        assert!(sides.iter().flatten().flatten().any(|&(input, point)| {
            port.node as usize == mapped.image.field_row(input)
                && crate::geometry::same_point(port.point, point)
        }));
    }
    assert!(
        assignment.edges[first_guard_edge..].iter().all(|edge| {
            let [a, b] = edge.ports.map(|port| assignment.ports[port as usize].point);
            !same_topological_coordinate(a.y, bounds.miny())
                || !same_topological_coordinate(b.y, bounds.miny())
        }),
        "refining native coincidence cannot recreate a guard chord over its new ports"
    );
    let shared = assignment.edges[first_guard_edge..]
        .iter()
        .filter(|edge| {
            edge.ports.iter().all(|&port| {
                same_topological_coordinate(assignment.ports[port as usize].point.x, 10.0)
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        shared.len(),
        3,
        "the longer adjacent side is split at -5, 0, 10 and 15, with one owner of the shared interval",
    );
    assert_eq!(
        shared
            .iter()
            .filter(|edge| {
                edge.ports.iter().all(|&port| {
                    let y = assignment.ports[port as usize].point.y;
                    (0.0..=10.0).contains(&y)
                })
            })
            .count(),
        1,
        "a shared proof guard cannot survive as two non-refinable inputs",
    );
    let view = SphericalWindowSource::build(
        Arc::clone(&source.original),
        &windows,
        CoordinateAxes::XY,
        &context,
        transform.precision().unwrap(),
        &mut ExpansionBudget::new("to_space", "adjacent source closure"),
    )
    .unwrap();
    assert!(
        matches!(
            view.selected_layout().areal,
            ArealLayout::Boundaries(boundaries)
                if boundaries.len() == 1
        ),
        "adjacent windows own one joined source region, including the shared guard's two face sides"
    );
}

#[test]
fn proof_guard_identity_preserves_parallel_travel_and_meridian_aliases() {
    let frame = GeographicFrame::crs84();
    let west = GuardCurve::new(frame, [7, 8], [
        Point::new_raw_xy(-180.0, -2.0),
        Point::new_raw_xy(-180.0, 3.0),
    ])
    .unwrap();
    let east = GuardCurve::new(frame, [8, 7], [
        Point::new_raw_xy(180.0, 3.0),
        Point::new_raw_xy(180.0, -2.0),
    ])
    .unwrap();
    assert!(west == east);
    let first = GuardCurve::new(frame, [7, 8], [
        Point::new_raw_xy(-180.0, 10.0),
        Point::new_raw_xy(0.0, 10.0),
    ])
    .unwrap();
    let other = GuardCurve::new(frame, [8, 7], [
        Point::new_raw_xy(0.0, 10.0),
        Point::new_raw_xy(180.0, 10.0),
    ])
    .unwrap();
    assert!(
        first != other,
        "physical endpoint identity does not erase a parallel's travel"
    );
}

#[rstest::rstest]
#[case::separate(WindowClosure::SeparateBanks, 2, None)]
#[case::continuous(WindowClosure::CommonBank, 1, None)]
#[case::north_pole(WindowClosure::CommonBank, 1, Some([-180.0, 80.0, 180.0, 90.0]))]
#[case::south_pole(WindowClosure::CommonBank, 1, Some([-180.0, -90.0, 180.0, -80.0]))]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn source_seam_closure_requires_the_issued_continuity(
    #[case] closure: WindowClosure,
    #[case] boundaries: usize,
    #[case] polar: Option<[f64; 4]>,
) {
    use super::super::source_view::SourceRestrictionDrawing;

    let frame = GeographicFrame::crs84();
    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let original = crate::geometry::OriginalSource::build_rows(
        crate::geometry::TopologyDomain::Spherical(frame),
        &[crate::geometry::Shape::Polygon(
            crate::geometry::Polygon::full(),
        )],
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(original) = original else {
        unreachable!()
    };
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric as &_),
    );
    let windows = match polar {
        Some([west, south, east, north]) => vec![Bounds::new_raw(west, south, east, north)],
        None => vec![
            Bounds::new_raw(-180.0, -8.0, -170.0, 8.0),
            Bounds::new_raw(170.0, -10.0, 180.0, 10.0),
        ],
    };
    let view = SphericalWindowSource::build(
        Arc::clone(&original),
        &windows,
        CoordinateAxes::XY,
        &context,
        transform.precision().unwrap(),
        &mut ExpansionBudget::new("to_space", "seam closure"),
    )
    .unwrap();
    let ArealLayout::Boundaries(before) = view.selected_layout().areal else {
        panic!("the literal source banks have bounded selected faces");
    };
    assert_eq!(before.len(), if polar.is_some() { 1 } else { 2 });
    assert!(!view.common_bank_seam_pairs().unwrap().is_empty());
    if polar.is_some() {
        assert!(
            !view.common_bank_pole_fibers().1.is_empty(),
            "the control must retain a whole coordinate-pole guard before physical closure"
        );
    }
    let sewn = SourceRestrictionDrawing::Spherical(view)
        .into_banks(Arc::clone(&original), closure)
        .unwrap();
    assert!(std::ptr::eq(
        sewn.source_catalog(),
        original.source_catalog()
    ));
    let selected = sewn.geometry_selection().unwrap();
    if polar.is_some() {
        assert!(
            (0..sewn.span_count()).all(|span| {
                let ends = sewn
                    .span_nodes(span)
                    .map(|node| sewn.source_site(node).unwrap());
                !ends
                    .iter()
                    .all(|point| same_topological_coordinate(point.y.abs(), frame.pole()))
            }),
            "a physical pole fiber is not a positive known wall"
        );
        RegionReference::regional(
            &sewn,
            &sewn.selected_layout(),
            selected.faces.iter().copied(),
            false,
        )
        .expect("the opened polar cap retains a valid wall/face tree");
    }
    let ArealLayout::Boundaries(after) = selected_layout(&sewn, &selected).areal else {
        panic!("the joined source still owns selected area");
    };
    assert_eq!(
        after.len(),
        boundaries,
        "only an issued continuous seam removes the shared exterior wall",
    );
    if polar.is_some() {
        let current = super::super::source_view::SourceView::Banked(sewn);
        assert!(
            matches!(
                current.current_input_restriction(&windows).unwrap(),
                Some(super::super::source_view::CurrentInputRestriction::Unchanged)
            ),
            "input inspection must retain an already sewn polar cap"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn full_window_proof_keeps_hosted_original_points_without_reference_markers() {
    let frame = GeographicFrame::crs84();
    let space = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let point = crate::io::parse_wkt("POINT ZM(0.25 0.125 37 53)").unwrap();
    let original = crate::geometry::OriginalSource::build_rows(
        crate::geometry::TopologyDomain::Spherical(frame),
        &[
            crate::geometry::Shape::Polygon(crate::geometry::Polygon::full()),
            point,
        ],
        &mut ExpansionBudget::new("to_space", "original"),
    )
    .unwrap();
    let crate::geometry::OriginalSource::Spherical(source) = original else {
        unreachable!()
    };
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Spherical(frame),
        Some(&metric as &_),
    );
    let view = SphericalWindowSource::build(
        source,
        &[Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)],
        CoordinateAxes::XYZM,
        &context,
        transform.precision().unwrap(),
        &mut ExpansionBudget::new("to_space", "generated output"),
    )
    .unwrap();
    assert!(matches!(
        view.selected_layout().areal,
        ArealLayout::Boundaries(_)
    ));
    let row = selected_layout(&view, &view.row_selection(1).unwrap());
    assert_eq!(
        row.points.len(),
        1,
        "the original isolated point retains its actual host"
    );
    let node = row.points[0];
    let rows = view.request_nodes(&[node], CoordinateAxes::XYZM).unwrap();
    assert!(!rows[0].requests.is_empty());
    view.visit_node_field_sources(node, &rows[0].requests, |_, actual| {
        assert_eq!([actual.x, actual.y], [0.25, 0.125]);
        Ok(())
    })
    .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native source or CRS metadata")]
fn native_window_contacts_retain_paris_grad_source_coordinates_and_curved_limits() {
    let space = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4807")),
        GeometryModel::Spherical,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(0.01),
        false,
    )
    .unwrap();
    let domain = transform.coordinates.source_domain();
    let crate::geometry::TopologyDomain::Spherical(frame) = domain else {
        panic!("this source uses its declared spherical frame");
    };
    assert!(frame.longitude().half_period() > 190.0);
    let input = crate::io::parse_wkt("LINESTRING(0 -20,0 20)").unwrap();
    let source = Arc::new(
        RetainedSphericalSource::build(std::slice::from_ref(&input), frame, None).unwrap(),
    );
    let metric = || transform.source_metric();
    let context = SourceArcContext::new(domain, Some(&metric as &_));
    let bounds = Bounds::new_raw(-5.0, -5.0, 5.0, 5.0);
    let mut work = ExpansionBudget::new("to_space", "source-window frame control");
    let view = SphericalWindowSource::build(
        source,
        &[bounds],
        input.axes(),
        &context,
        transform.precision().unwrap(),
        &mut work,
    )
    .unwrap();
    let layout = view.selected_layout();
    assert_eq!(layout.lines.len(), 1);
    let points = layout.lines[0]
        .nodes(&view)
        .map(|node| view.source_site(node).unwrap())
        .collect::<Vec<_>>();
    let low = points
        .iter()
        .map(|point| point.y)
        .fold(f64::INFINITY, f64::min);
    let high = points
        .iter()
        .map(|point| point.y)
        .fold(f64::NEG_INFINITY, f64::max);
    // Frame conversion and native angular sampling have binary64 noise,
    // not the half-grad displacement of interpreting grads as degrees.
    let native_angle_noise = 1e-9;
    assert!((low + 5.0).abs() < native_angle_noise);
    assert!((high - 5.0).abs() < native_angle_noise);
    for &dart in layout.lines[0].darts() {
        for parameter in [0.001, 0.5, 0.999] {
            let point = view.sample_native(dart, parameter).unwrap();
            assert!(
                point.x >= bounds.minx() - native_angle_noise
                    && point.x <= bounds.maxx() + native_angle_noise
                    && point.y >= bounds.miny() - native_angle_noise
                    && point.y <= bounds.maxy() + native_angle_noise,
                "both endpoint limits and the same curved source sampler stay in native grads",
            );
        }
    }
}
