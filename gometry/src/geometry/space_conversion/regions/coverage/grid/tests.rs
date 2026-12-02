//! Coverage-grid regressions for chart and spherical region publication.

use std::sync::Arc;

use super::super::input::CoverageBatch;
use super::super::projection::OriginalPointLocations;
use super::*;
use crate::crs::TransformOptions;
use crate::crs::frame::{Frame, crs_arc_static};
use crate::geometry::space::Space;
use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout, ValidityMask};
use crate::geometry::util::geographic_bounds_to_shape;
use crate::geometry::{
    CoordinateAxes, Coordinates as _, GeometryErrorKind, GeometryKind,
    same_topological_coordinate as same_coordinate,
};

fn bounded_rows(finish: JointGridFinish<'_, '_, '_, '_>) -> Option<Vec<(Option<Shape>, bool)>> {
    match finish {
        JointGridFinish::Finished(rows) => Some(rows),
        JointGridFinish::NeedsBackground { .. } => None,
    }
}

fn rows(shapes: Vec<Shape>, missing: &[usize]) -> ArrayRows {
    let mask = ValidityMask::from_sparse(shapes.len(), missing);
    ArrayRows::admit(
        Arc::new(GeometryArrayStorage::Mixed(shapes)),
        mask,
        StorageLayout::LogicalRows,
    )
    .unwrap()
}

/// Require complete equatorial original coverage in both pair directions.
fn assert_complete_unit_equator(retained: &super::super::RetainedCoverageSource) {
    use super::super::shared::RetainedSharedInterval;

    let mut ranges = [Vec::new(), Vec::new()];
    for (groups, interval) in retained.interfaces.shared_intervals() {
        assert!(matches!(interval, RetainedSharedInterval::Equator(_, _)));
        let direction = match groups {
            [0, 1] => 0,
            [1, 0] => 1,
            _ => panic!("the two originals have exactly two directed comparisons"),
        };
        for carrier in &interval.originals().carriers {
            let endpoints = carrier.parameters.each_ref().map(|parameter| {
                retained.originals.groups[groups[0]]
                    .sample_geometry(carrier.span, parameter)
                    .unwrap()
            });
            assert!(
                endpoints
                    .iter()
                    .all(|point| point[1].round().unwrap().abs() <= 1e-12)
            );
            let [first, last] = endpoints.map(|point| point[0].round().unwrap());
            let range = if first <= last {
                [first, last]
            } else {
                [last, first]
            };
            assert!(range[0] < range[1]);
            assert!(range[0] >= -1e-12 && range[1] <= 1.0 + 1e-12);
            ranges[direction].push(range);
        }
    }
    for mut direction in ranges {
        assert!(
            !direction.is_empty(),
            "each pair direction retains its equator"
        );
        direction.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        let mut covered = 0.0_f64;
        for [first, last] in direction {
            assert!(
                first <= covered + 1e-12,
                "the retained equator has a missing original interval"
            );
            covered = covered.max(last);
        }
        assert!((covered - 1.0).abs() <= 1e-12);
    }
}

/// Name the actual pending owner when a complete-grid control fails.
fn pending_reason(attempt: &JointTileAttempt<'_, '_, '_, '_, '_>) -> &'static str {
    match attempt {
        JointTileAttempt::Finished(_) => "finished",
        JointTileAttempt::NeedsProjection(_) => "source projection",
        JointTileAttempt::NeedsConstruction(_) => "point construction",
        JointTileAttempt::SourceFeedback { .. } => "source feedback",
        JointTileAttempt::IncidenceFeedback(_) => "mixed incidence",
        JointTileAttempt::NeedsHosts { check, .. } => match check {
            RenderHostCheck::Consistent => "consistent hosts",
            RenderHostCheck::Unresolved(_) => "unresolved original hosts",
            RenderHostCheck::Conflict { .. } => "original host conflict",
            RenderHostCheck::FaceConflict { .. } => "original face conflict",
        },
        JointTileAttempt::NeedsInterfaces { .. } => "original interface realization",
        JointTileAttempt::NeedsBackground(_) => "Full background",
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn mixed_identity_conflict_names_both_current_source_ports() {
    use super::super::interface_cuts::OriginalInterfaceDirectory;

    let crs = crs_arc_static("EPSG:3857");
    let first = Space::planar(Frame::Crs(crs.clone()));
    let second = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
    let polygon = crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap();
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(vec![polygon.clone()], &[]),
                space: first.clone(),
            },
            CoverageBatch {
                rows: rows(vec![polygon], &[]),
                space: second,
            },
        ],
        first,
    )
    .unwrap();
    // Isolate mixed-incidence feedback; overlapping originals are not an
    // admitted coverage and no original relationship is fabricated here.
    let directory = OriginalInterfaceDirectory::new(&captured, Vec::new()).unwrap();
    let grid = TileGrid::custom([-1.0, -1.0, 2.0, 2.0], 128).unwrap();
    captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |initial| {
            let JointSourceSampling::Synchronized(stages) = initial else {
                panic!("each independent source has an admitted tile image");
            };
            let JointPointConstruction::SourceChecked(checked) =
                stages.check_point_construction(directory.samples())?
            else {
                panic!("each source preserves its own candidate coordinates");
            };
            let JointDrawingConstruction::SourceFeedback {
                source,
                problem,
                inputs,
            } = checked.rebuild_incidence()?
            else {
                panic!("distinct source identities at the same coordinates must conflict");
            };
            let pending = PendingMixedIncidence {
                source,
                problem,
                inputs,
            };
            let (problem, source, inputs) = pending.witness();
            let MixedIncidenceProblem::Identity([first, second]) = problem else {
                panic!("the conflict must identify the two coincident source ports");
            };
            assert_ne!(first.group, second.group);
            assert_eq!(
                source.coordinates(first.group, first.port),
                source.coordinates(second.group, second.port)
            );
            let refinements = source.incidence_refinements(problem, inputs)?;
            assert!(
                [first.group, second.group]
                    .into_iter()
                    .all(|group| { refinements.iter().any(|request| request.group == group) }),
                "each source's incident intervals retain a target-chord hint"
            );
            assert!(refinements.iter().all(|request| {
                request.interval.samples.iter().all(|sample| {
                    sample.port
                        < source.stages.groups[request.group]
                            .stage
                            .coordinate_positions()
                            .len()
                })
            }));
            let collision_identities =
                [first, second].map(|port| source.identities[port.group][port.port]);
            for request in &refinements {
                let [start, end] = &request.interval.samples;
                let start_identity = source.identities[request.group][start.port];
                let end_identity = source.identities[request.group][end.port];
                let expected = if collision_identities.contains(&start_identity) {
                    ExactRational::zero()
                } else {
                    assert!(collision_identities.contains(&end_identity));
                    ExactRational::one()
                };
                assert_eq!(
                    request.near.parameter, expected,
                    "the hint follows this source use's directed chord"
                );
            }
            assert!(refinements.iter().all(|request| {
                !request
                    .near
                    .parameter
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_lt()
                    && !request
                        .near
                        .parameter
                        .try_cmp(&ExactRational::one())
                        .unwrap()
                        .is_gt()
            }));
            let before = source
                .stages
                .groups
                .iter()
                .map(|group| {
                    (
                        group
                            .stage
                            .coordinate_positions()
                            .iter()
                            .map(|point| point.tile_coordinates().clone())
                            .collect::<Vec<_>>(),
                        group.stage.coordinate_identities().to_vec(),
                    )
                })
                .collect::<Vec<_>>();
            let accounts = source.stages.budgets.as_ptr();
            let used = source
                .stages
                .budgets
                .iter()
                .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                .collect::<Vec<_>>();
            let JointTileAttempt::IncidenceFeedback(pending) = JointTileAttempt::IncidenceFeedback(
                pending,
            )
            .continue_ready(&ExactRational::zero(), true, true)?
            else {
                panic!("collinear affine proposals do not change this mixed drawing");
            };
            let (problem, source, _) = pending.witness();
            let MixedIncidenceProblem::Identity(after) = problem else {
                panic!("the stationary source retains the original identity conflict");
            };
            assert_eq!(after, [first, second]);
            assert!(std::ptr::eq(source.stages.originals, captured.as_ref()));
            assert!(std::ptr::eq(
                source.samples.directory(),
                &raw const directory
            ));
            assert_eq!(source.stages.budgets.as_ptr(), accounts);
            for (before, after) in used.iter().zip(source.stages.budgets.iter()) {
                match (before, after) {
                    (Some(before), Some(after)) => assert!(after.used() >= *before),
                    (None, None) => {},
                    _ => panic!("the original row accounts must remain aligned"),
                }
            }
            let after = source
                .stages
                .groups
                .iter()
                .map(|group| {
                    (
                        group
                            .stage
                            .coordinate_positions()
                            .iter()
                            .map(|point| point.tile_coordinates().clone())
                            .collect::<Vec<_>>(),
                        group.stage.coordinate_identities().to_vec(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(after, before);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn mixed_edge_conflict_routes_each_actual_source_interval() {
    use super::super::interface_cuts::OriginalInterfaceDirectory;

    let crs = crs_arc_static("EPSG:3857");
    let first = Space::planar(Frame::Crs(crs.clone()));
    let second = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((0 0,2 0,2 2,0 2,0 0))").unwrap()],
                    &[],
                ),
                space: first.clone(),
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt("POLYGON((1 -0.5,2.5 1,1 2.5,-0.5 1,1 -0.5))")
                            .unwrap(),
                    ],
                    &[],
                ),
                space: second,
            },
        ],
        first,
    )
    .unwrap();
    // The originals cross and are intentionally not admitted as coverage;
    // this isolates the actual held mixed-incidence continuation.
    let directory = OriginalInterfaceDirectory::new(&captured, Vec::new()).unwrap();
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 3.0], 128).unwrap();
    captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |initial| {
            let JointSourceSampling::Synchronized(stages) = initial else {
                panic!("each independent source has an admitted tile image");
            };
            let JointPointConstruction::SourceChecked(checked) =
                stages.check_point_construction(directory.samples())?
            else {
                panic!("each source preserves its own candidate coordinates");
            };
            let JointDrawingConstruction::SourceFeedback {
                source,
                problem,
                inputs,
            } = checked.rebuild_incidence()?
            else {
                panic!("the distinct source edges must expose their crossing");
            };
            let pending = PendingMixedIncidence {
                source,
                problem,
                inputs,
            };
            let (problem, source, inputs) = pending.witness();
            let MixedIncidenceProblem::Edges([first, second]) = problem else {
                panic!("the conflict must identify its actual mixed input edges");
            };
            assert_ne!(first, second);
            let refinements = source.incidence_refinements(problem, inputs)?;
            assert!(
                [0, 1]
                    .into_iter()
                    .all(|group| refinements.iter().any(|request| request.group == group)),
                "both original source intervals must receive geometric hints"
            );
            let JointTileAttempt::IncidenceFeedback(pending) = JointTileAttempt::IncidenceFeedback(
                pending,
            )
            .continue_ready(&ExactRational::zero(), true, true)?
            else {
                panic!("straight source refinement cannot repair the original crossing");
            };
            assert!(matches!(
                pending.witness().0,
                MixedIncidenceProblem::Edges(_)
            ));
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn full_background_retains_then_restricts_the_complete_joint_source_set() {
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::Polygon;
    use crate::geometry::space::GeometryModel;

    let crs = crs_arc_static("OGC:CRS84");
    let source = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
    let target = Space::planar(Frame::Crs(crs));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(vec![Shape::Polygon(Polygon::full())], &[]),
                space: source,
            },
            CoverageBatch {
                rows: rows(
                    vec![Shape::typed_empty(
                        GeometryKind::Polygon,
                        CoordinateAxes::XY,
                    )],
                    &[],
                ),
                space: Space::new(
                    Frame::Crs(crs_arc_static("OGC:CRS84")),
                    GeometryModel::Spherical,
                )
                .unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    assert_eq!(captured.groups.len(), 2);
    let mut work = ExpansionBudget::for_input("coverage", "original interface");
    let interfaces = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("the only nonempty source has no cross-group pair");
    let grid = TileGrid::custom([-1.0, -1.0, 1.0, 1.0], 256).unwrap();
    interfaces
        .with_grid_stages(&grid, &RequestedImage::Whole, |initial, samples| {
            let JointSourceSampling::Synchronized(stages) = initial else {
                panic!("this Full fixture requires an admitted source image");
            };
            let JointPointConstruction::SourceChecked(checked) =
                stages.check_point_construction(samples)?
            else {
                panic!("the boundaryless Full image has an admitted point assignment");
            };
            let identities = checked.identities.clone();
            let changes = checked
                .candidates
                .iter()
                .map(|candidate| candidate.coordinates().clone())
                .collect::<Vec<_>>();
            let JointDrawingConstruction::IncidenceChecked(drawing) =
                checked.rebuild_incidence()?
            else {
                panic!("the boundaryless Full image has no conflicting incidence");
            };
            let CheckedGridFinish::NeedsBackground(drawing) =
                drawing.finish_bounded(&ExactRational::zero(), true, true)?
            else {
                panic!("an undivided Full member requires background continuation");
            };
            assert_eq!(drawing.group, 0, "the actual Full source owns this duty");
            let drawing = drawing.drawing;
            assert_eq!(drawing.source.identities, identities);
            assert_eq!(
                drawing
                    .source
                    .candidates
                    .iter()
                    .map(|candidate| candidate.coordinates().clone())
                    .collect::<Vec<_>>(),
                changes
            );
            let stages = drawing.source.stages;
            assert_eq!(stages.groups.len(), 2);
            assert_eq!(stages.budgets.len(), 2);
            assert!(std::ptr::eq(stages.originals, captured.as_ref()));
            Ok(())
        })
        .unwrap();
    for buffer in [0.0, 32.0] {
        let buffer = ExactRational::from_f64(buffer);
        let rows = interfaces
            .with_grid_attempt(
                &grid,
                &RequestedImage::Whole,
                &buffer,
                true,
                true,
                |attempt| {
                    let JointTileAttempt::Finished(rows) = attempt else {
                        panic!("ordinary Full must acquire a genuine finite source closure");
                    };
                    Ok(rows)
                },
            )
            .unwrap();
        assert_eq!(rows.len(), 2);
        let full = rows[0]
            .0
            .as_ref()
            .expect("the original Full recipient remains present");
        let bounds = full.bounds().unwrap();
        let buffer = buffer.round().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [-buffer, -buffer, 256.0 + buffer, 256.0 + buffer]
        );
        assert_eq!(full.area(), (256.0 + 2.0 * buffer).powi(2));
        assert!(
            matches!(rows[1], (None, false)),
            "the empty sibling produces no tile geometry and is not collapsed"
        );
    }
    interfaces
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            false,
            true,
            |attempt| {
                let JointTileAttempt::NeedsBackground(pending) = attempt else {
                    panic!("unclipped Full retains its actual unbounded source duty");
                };
                assert_eq!(pending.group, 0);
                Ok(())
            },
        )
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical or CRS admission")]
fn bounded_full_uses_its_held_source_restriction_before_common_grid() {
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::Polygon;
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs("+proj=longlat +R=1 +type=crs".into());
    let source = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let empty_space = Space::new(frame, GeometryModel::Chart).unwrap();
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(vec![Shape::Polygon(Polygon::full())], &[]),
                space: source,
            },
            CoverageBatch {
                rows: rows(
                    vec![Shape::typed_empty(
                        GeometryKind::Polygon,
                        CoordinateAxes::XY,
                    )],
                    &[],
                ),
                space: empty_space,
            },
        ],
        target,
    )
    .unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "original interface");
    let admitted = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("one original Full group has no cross-group comparison");
    let grid = TileGrid::custom([-0.1, -0.1, 0.1, 0.1], 256).unwrap();
    let buffer = ExactRational::zero();
    let requested =
        RequestedImage::Bounded(vec![grid.projection_bounds(&buffer).unwrap()].into_boxed_slice());
    let rows = admitted
        .with_grid_attempt(&grid, &requested, &buffer, true, true, |attempt| {
            let JointTileAttempt::Finished(rows) = attempt else {
                panic!("the bounded Full source must finish through its actual restriction");
            };
            Ok(rows)
        })
        .unwrap();
    let [(Some(shape), collapsed), (None, _)] = rows.as_slice() else {
        panic!("the selected Full face covers the bounded tile");
    };
    assert!(!*collapsed);
    let bounds = shape.bounds().expect("the clipped Full tile is nonempty");
    assert_eq!(
        [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
        [0.0, 0.0, 256.0, 256.0]
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn fresh_grids_reuse_originals_without_reusing_tile_coordinates() {
    use super::super::admission::OriginalCoverageComparisons;

    let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let polygon = crate::io::parse_wkt(
        "POLYGON Z ((0.25 0.25 3,0.75 0.25 4,0.75 0.75 5,0.25 0.75 6,0.25 0.25 3))",
    )
    .unwrap();
    let captured = CapturedCoverage::capture(
        vec![CoverageBatch {
            rows: rows(
                vec![
                    polygon,
                    Shape::typed_empty(GeometryKind::MultiPolygon, CoordinateAxes::XYZ),
                    Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
                ],
                &[2],
            ),
            space: space.clone(),
        }],
        space,
    )
    .unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "original interface");
    let interfaces = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("one original group needs no cross-group comparison");
    drop(captured);
    assert!(matches!(
        &interfaces.originals.features[1],
        CoverageFeature::Present {
            axes: CoordinateAxes::XYZ,
            ..
        }
    ));
    assert!(matches!(
        &interfaces.originals.features[2],
        CoverageFeature::Missing
    ));
    let mut observations = Vec::new();
    for extent in [256, 128, 256] {
        let grid = TileGrid::custom([0.0, 0.0, 1.0, 1.0], extent).unwrap();
        let (rows, started) = interfaces
            .with_grid_stages(&grid, &RequestedImage::Whole, |initial, samples| {
                let JointSourceSampling::Synchronized(stages) = initial else {
                    panic!("the whole Cartesian source must admit");
                };
                let started = stages
                    .budgets
                    .iter()
                    .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                    .collect::<Vec<_>>();
                let JointPointConstruction::SourceChecked(checked) =
                    stages.check_point_construction(samples)?
                else {
                    panic!("the original polygon admits its actual tile positions");
                };
                let JointDrawingConstruction::IncidenceChecked(drawing) =
                    checked.rebuild_incidence()?
                else {
                    panic!("the original polygon has no new joint incidence");
                };
                let CheckedGridFinish::Finished(rows) =
                    drawing.finish_bounded(&ExactRational::zero(), true, true)?
                else {
                    panic!("the original polygon has bounded tile support");
                };
                Ok((rows, started))
            })
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows[1].0.is_none());
        assert!(rows[2].0.is_none());
        let bounds = rows[0].0.as_ref().unwrap().bounds().unwrap();
        observations.push((
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            started,
        ));
    }
    assert_eq!(observations[0].0, [64.0, 64.0, 192.0, 192.0]);
    assert_eq!(observations[1].0, [32.0, 32.0, 96.0, 96.0]);
    assert_eq!(observations[2], observations[0]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic restriction")]
fn chart_lap_with_original_endpoint_events_does_not_invent_interior_stations() {
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let originals = CapturedCoverage::capture(
        vec![CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(
                        "POLYGON ZM((0 0 1 11,90 0 2 12,180 0 3 13,270 0 4 14,\
                         360 0 5 15,360 10 6 16,270 10 7 17,180 10 8 18,\
                         90 10 9 19,0 10 10 20,0 0 1 11))",
                    )
                    .unwrap(),
                ],
                &[],
            )
            .with_directed_regions(),
            space: chart,
        }],
        Space::planar(frame),
    )
    .unwrap();
    let retained = OriginalCoverageComparisons::new(&originals)
        .unwrap()
        .exact_relations(&mut ExpansionBudget::for_input("coverage", "Chart lap"))
        .unwrap()
        .expect("a single original group has no cross-group relationship");
    let grid = TileGrid::custom([0.0, 0.0, 360.0, 10.0], 256).unwrap();
    retained
        .with_grid_stages(&grid, &RequestedImage::Whole, |initial, _| {
            let stages = match initial {
                JointSourceSampling::Synchronized(stages) => stages,
                JointSourceSampling::NeedsProjection(pending)
                | JointSourceSampling::NeedsConstruction(pending) => pending.stages,
            };
            let source = &stages.groups[0];
            let intervals = source.stage.coordinate_intervals();
            assert!(
                !intervals.is_empty(),
                "the original lap has active intervals"
            );
            assert!(
                intervals.iter().all(|interval| interval
                    .samples
                    .iter()
                    .all(|sample| sample.parameter.event().is_some())),
                "each active interval already terminates at an actual source event"
            );
            let domains = stages.original_domains()?;
            assert!(
                domains[0].is_complete(),
                "the original domain must be complete"
            );
            assert!(!source.group.geometry.interfaces.is_empty());
            let mut qualified = 0;
            for original in &source.group.geometry.interfaces {
                let mut station = None;
                if axis_inputs::literal_current(source, &domains[0], original.span, &mut station)?
                    .is_some()
                {
                    qualified += 1;
                }
                assert!(
                    station.is_none(),
                    "an original endpoint is not a new interior station"
                );
            }
            assert!(qualified > 0, "at least one actual input law must qualify");
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::meridian_plane_first(false, false, false, false)]
#[case::meridian_chart_first(true, false, false, false)]
#[case::meridian_restricted_middle(false, true, false, false)]
#[case::meridian_restricted_middle_reversed(true, true, false, false)]
#[case::parallel_plane_first(false, false, true, false)]
#[case::parallel_chart_first(true, false, true, false)]
#[case::parallel_restricted_middle(false, true, true, false)]
#[case::parallel_restricted_middle_reversed(true, true, true, false)]
#[case::epsg4326_cell_box(false, false, false, true)]
#[case::epsg4326_cell_box_reversed(true, false, false, true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native original comparisons or raw Mercator"
)]
fn projected_original_axes_keep_source_clocks_and_row_slots(
    #[case] reverse: bool,
    #[case] bounded: bool,
    #[case] horizontal: bool,
    #[case] cell_box: bool,
) {
    use super::super::relation::PairSide;
    use super::super::shared::RetainedSharedInterval;
    use crate::geometry::space::GeometryModel;

    let chart = Space::new(
        Frame::Crs(crs_arc_static(if cell_box {
            "EPSG:4326"
        } else {
            "OGC:CRS84"
        })),
        GeometryModel::Chart,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let operation =
        SpaceCoordinateTransform::new(&chart, target.clone(), TransformOptions::default()).unwrap();
    let (corner, middle, seam) = operation
        .with_request(|coordinates| {
            Ok((
                coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(
                    1.0,
                    if cell_box { 1.0 } else { 60.0 },
                ))?,
                [20.0, 40.0].map(|latitude| {
                    coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(0.0, latitude))
                }),
                coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(0.0, 30.0))?,
            ))
        })
        .unwrap();
    let [lower, upper] = middle.map(Result::unwrap);
    let empty = Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY);
    let plane = if horizontal {
        let bottom = 2.0 * seam.y - corner.y;
        format!(
            "POLYGON Z ((0 {bottom} 2,{} {bottom} 3,{} {} 5,0 {} 7,0 {bottom} 2))",
            corner.x, corner.x, seam.y, seam.y,
        )
    } else {
        format!(
            "POLYGON Z (({} 0 2,0 0 3,0 {} 5,{} {} 7,{} 0 2))",
            -corner.x, corner.y, -corner.x, corner.y, -corner.x,
        )
    };
    let plane = crate::io::parse_wkt(&plane).unwrap();
    let chart_shape = if cell_box {
        let crate::geometry::TopologyDomain::Chart(frame) = operation.source_domain() else {
            panic!("the actual EPSG:4326 Chart frame is available");
        };
        geographic_bounds_to_shape(
            crate::geometry::Bounds::new_geographic(frame, 0.0, 0.0, 1.0, 1.0).unwrap(),
            frame,
        )
        .unwrap()
    } else {
        crate::io::parse_wkt(if horizontal {
            "POLYGON Z ((0 30 11,1 30 13,1 60 17,0 60 19,0 30 11))"
        } else {
            "POLYGON Z ((0 0 11,1 0 13,1 60 17,0 60 19,0 0 11))"
        })
        .unwrap()
    };
    let mut batches = vec![
        CoverageBatch {
            rows: rows(vec![empty.clone(), plane, empty.clone()], &[0]),
            space: target.clone(),
        },
        CoverageBatch {
            rows: rows(vec![empty.clone(), chart_shape, empty], &[2]).with_directed_regions(),
            space: chart,
        },
    ];
    if reverse {
        batches.reverse();
    }
    let preparation = super::super::CoveragePreparation::capture(batches, target).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "projected original meridian");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("both actual original maps must retain the projected shared meridian");
    drop(preparation);
    let one_third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    assert!(retained.interfaces.shared_intervals().count() >= 2);
    if cell_box {
        use crate::geometry::graph::CellTopology as _;
        let group = retained
            .originals
            .groups
            .iter()
            .find(|group| matches!(&group.source, crate::geometry::OriginalSource::Chart(_)))
            .unwrap();
        let crate::geometry::OriginalSource::Chart(source) = &group.source else {
            unreachable!()
        };
        assert!(
            group.geometry.interfaces.iter().any(|interface| {
                let nodes = source.span_nodes(interface.span);
                group
                    .native_span_roots(interface.span)
                    .unwrap()
                    .into_iter()
                    .any(|root| {
                        source
                            .conversion_original_images(root)
                            .is_some_and(|images| images != nodes && images != [nodes[1], nodes[0]])
                    })
            }),
            "the actual cell-box capture must exercise conditioned native carrier fragments"
        );
    }
    if !horizontal && !cell_box {
        assert!(
            (lower.y / corner.y - 1.0 / 3.0).abs() > 0.01,
            "the actual whole 0..60-degree latitude/Y relation is meaningfully nonlinear"
        );
    }
    let mut root_endpoint_aliases = 0_usize;
    for (groups, original) in retained.interfaces.shared_intervals() {
        assert!(matches!(original, RetainedSharedInterval::MercatorAxis(_)));
        let RetainedSharedInterval::MercatorAxis(interval) = original else {
            unreachable!()
        };
        for fraction in [ExactRational::zero(), ExactRational::one()] {
            let mut endpoint = original.sample(&fraction).unwrap();
            assert!(interval.anchors(&endpoint).unwrap());
            for side in PairSide::ALL {
                let (span, parameter) = endpoint
                    .original_locations(side)
                    .find_map(|address| match address {
                        OriginalGeometryLocation::NativeSpan { span, parameter } => {
                            Some((span, parameter))
                        },
                        OriginalGeometryLocation::Root { .. }
                        | OriginalGeometryLocation::CoordinateCircleWall { .. } => None,
                    })
                    .expect("each projected axis endpoint has an original native address");
                assert_eq!(
                    interval
                        .native_fraction(side, span, &parameter)
                        .unwrap()
                        .as_ref(),
                    Some(&fraction),
                );
            }
            for location in &mut endpoint.foreign {
                location.originals.clear();
                location
                    .roots
                    .retain(|root| root.parameter.is_zero() || root.parameter.is_one());
            }
            if endpoint
                .foreign
                .iter()
                .all(|location| location.roots.is_empty())
            {
                continue;
            }
            assert!(
                interval.anchors(&endpoint).unwrap(),
                "a genuine Root endpoint image retains its native interface anchor"
            );
            root_endpoint_aliases = root_endpoint_aliases.wrapping_add(1);
            for location in &mut endpoint.foreign {
                for root in &mut location.roots {
                    root.parameter = ExactRational::from_f64(0.375);
                }
            }
            assert!(
                !interval.anchors(&endpoint).unwrap(),
                "an interior Root fraction cannot acquire endpoint identity"
            );
        }
        let event = original.sample(&one_third).unwrap();
        let a = &event.carrier[0].parameter;
        let inputs = PairSide::ALL.map(|side| {
            let OriginalGeometryLocation::NativeSpan { span, parameter } =
                event.original_locations(side).next().unwrap()
            else {
                panic!("qualified projected axes retain actual native geometry clocks");
            };
            let group = groups[usize::from(matches!(side, PairSide::Foreign))];
            retained.originals.groups[group]
                .sample_geometry(span, &parameter)
                .unwrap()
        });
        let chart_side = usize::from(matches!(
            &retained.originals.groups[groups[1]].source,
            crate::geometry::OriginalSource::Chart(_),
        ));
        let expected = operation
            .with_request(|coordinates| {
                coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(
                    inputs[chart_side][0].round()?,
                    inputs[chart_side][1].round()?,
                ))
            })
            .unwrap();
        let plane_side = chart_side ^ 1;
        // One micrometre is far below a pixel here, but rejects copied
        // latitude/Y fractions. The oracle executes the actual public map.
        assert!((inputs[plane_side][0].round().unwrap() - expected.x).abs() < 1e-6);
        assert!((inputs[plane_side][1].round().unwrap() - expected.y).abs() < 1e-6);
        let recovered = original
            .fraction(PairSide::Carrier, 0, a)
            .unwrap()
            .round()
            .unwrap();
        // Scalar native placement may round. This fraction bound is below
        // 6e-11 degrees on either fixture, far below the requested pixel size.
        assert!((recovered - one_third.round().unwrap()).abs() < 1e-12);
    }
    assert!(
        root_endpoint_aliases > 0,
        "the actual captured originals must exercise Root-only endpoint anchors"
    );
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    let bounds = if horizontal && bounded {
        [
            corner.x / 3.0,
            seam.y - lower.y,
            2.0 * corner.x / 3.0,
            seam.y + lower.y,
        ]
    } else if horizontal {
        [0.0, 2.0 * seam.y - corner.y, corner.x, corner.y]
    } else if bounded {
        [-corner.x / 2.0, lower.y, corner.x / 2.0, upper.y]
    } else {
        [-corner.x, 0.0, corner.x, corner.y]
    };
    let requested = if bounded {
        RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        )
    } else {
        RequestedImage::Whole
    };
    if cell_box {
        let grid = TileGrid::custom(bounds, 256).unwrap();
        let buffer = ExactRational::zero();
        retained
            .originals
            .with_grid_stages_observed(&grid, &requested, Some(&buffer), |stages| {
                let samples = retained.interfaces.samples();
                let point = match stages {
                    JointSourceSampling::Synchronized(stages) => {
                        stages.check_point_construction(samples)?
                    },
                    JointSourceSampling::NeedsProjection(stages)
                    | JointSourceSampling::NeedsConstruction(stages) => {
                        stages.check_point_construction(samples)?
                    },
                };
                let JointPointConstruction::SourceChecked(checked) = point else {
                    panic!("the cell-box source points must admit before interval readback");
                };
                let mut has_native_use = false;
                for source in &checked.stages.groups {
                    if !matches!(
                        &source.group.source,
                        crate::geometry::OriginalSource::Chart(_)
                    ) {
                        continue;
                    }
                    for interval in source.stage.coordinate_intervals() {
                        let uses = source
                            .stage
                            .original_interval_uses(&source.group.source, &interval)?
                            .unwrap_or_else(|| {
                                panic!(
                                    "current Chart span {} needs complete directed original \
                                         ancestry, including its event endpoints",
                                    interval.span
                                )
                            });
                        has_native_use |= uses.iter().any(|use_| {
                            matches!(&use_[0], OriginalGeometryLocation::NativeSpan { .. })
                        });
                        let reversed = super::super::super::RefinementInterval {
                            span: interval.span,
                            samples: [interval.samples[1].clone(), interval.samples[0].clone()],
                        };
                        let reversed = source
                            .stage
                            .original_interval_uses(&source.group.source, &reversed)?
                            .expect("reversing traversal retains the same original uses");
                        assert_eq!(uses.len(), reversed.len());
                        assert!(uses.iter().all(|forward| {
                            reversed.iter().any(|backward| {
                                backward[0] == forward[1] && backward[1] == forward[0]
                            })
                        }));
                    }
                }
                assert!(
                    has_native_use,
                    "Root-only readback cannot check native rotations"
                );
                Ok(())
            })
            .result
            .unwrap();
    }
    for extent in [256_i32, 128, 256] {
        let grid = TileGrid::custom(bounds, i64::from(extent)).unwrap();
        let output = retained
            .with_grid_attempt(
                &grid,
                &requested,
                &ExactRational::zero(),
                true,
                true,
                |attempt| {
                    let rows = match attempt {
                        JointTileAttempt::Finished(rows) => rows,
                        pending @ (JointTileAttempt::NeedsProjection(_)
                        | JointTileAttempt::NeedsConstruction(_)
                        | JointTileAttempt::SourceFeedback { .. }
                        | JointTileAttempt::IncidenceFeedback(_)
                        | JointTileAttempt::NeedsHosts { .. }
                        | JointTileAttempt::NeedsInterfaces { .. }
                        | JointTileAttempt::NeedsBackground(_)) => panic!(
                            "the retained nonlinear originals must finish on one common grid; \
                                 pending {}",
                            pending_reason(&pending)
                        ),
                    };
                    Ok(rows)
                },
            )
            .unwrap();
        assert_eq!(output.len(), 6);
        assert!(output.iter().all(|(_, collapsed)| !collapsed));
        if bounded && !horizontal {
            let expected_area = f64::from(extent).powi(2) / 2.0;
            for index in [1, 4] {
                let shape = output[index].0.as_ref().unwrap();
                assert_eq!(shape.axes(), CoordinateAxes::XY);
                assert_eq!(shape.area(), expected_area);
            }
        }
        assert!(output[if reverse { 2 } else { 0 }].0.is_none());
        assert!(output[if reverse { 3 } else { 5 }].0.is_none());
        for index in [if reverse { 0 } else { 2 }, if reverse { 5 } else { 3 }] {
            assert!(
                output[index].0.is_none(),
                "typed-empty recipients keep their slots"
            );
        }
        let plane = output[if reverse { 4 } else { 1 }]
            .0
            .as_ref()
            .unwrap()
            .bounds()
            .unwrap();
        let chart = output[if reverse { 1 } else { 4 }]
            .0
            .as_ref()
            .unwrap()
            .bounds()
            .unwrap();
        let size = f64::from(extent);
        if horizontal {
            assert_eq!([plane.minx(), plane.maxx(), chart.minx(), chart.maxx()], [
                0.0, size, 0.0, size
            ]);
            assert_eq!([plane.miny(), plane.maxy(), chart.miny(), chart.maxy()], [
                size / 2.0,
                size,
                0.0,
                size / 2.0
            ]);
        } else {
            assert_eq!([plane.minx(), plane.maxx(), chart.minx(), chart.maxx()], [
                0.0,
                size / 2.0,
                size / 2.0,
                size
            ]);
            assert_eq!([plane.miny(), plane.maxy(), chart.miny(), chart.maxy()], [
                0.0, size, 0.0, size
            ]);
        }
    }
}

fn adjacent_angular_meridian_batches(frame: &Frame, reverse: bool) -> Vec<CoverageBatch> {
    use crate::geometry::space::GeometryModel;
    let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let mut batches = vec![
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt("POLYGON Z ((0 0 1,1 0 2,1 30 3,0 30 4,0 0 1))").unwrap(),
                ],
                &[],
            )
            .with_directed_regions(),
            space: spherical,
        },
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt("POLYGON Z ((1 0 10,2 0 20,2 30 30,1 30 40,1 0 10))")
                        .unwrap(),
                ],
                &[],
            )
            .with_directed_regions(),
            space: chart,
        },
    ];
    if reverse {
        batches.reverse();
    }
    batches
}

/// Two real projected coordinate systems with a held false-easting change.
fn translated_cartesian_batches(
    exact_radius: bool,
    reverse: bool,
) -> (Vec<CoverageBatch>, Space, Space) {
    let target = Space::planar(Frame::Crs(crs_arc_static(if exact_radius {
        "+proj=eqc +R=16777216 +units=m +type=crs"
    } else {
        "+proj=eqc +R=6378137 +units=m +type=crs"
    })));
    let translated = Space::planar(Frame::Crs(crs_arc_static(if exact_radius {
        "+proj=eqc +R=16777216 +x_0=1000 +units=m +type=crs"
    } else {
        "+proj=eqc +R=6378137 +x_0=1000 +units=m +type=crs"
    })));
    let mut batches = vec![
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(if exact_radius {
                        "POLYGON ZM((0 0 11 101,2 0 11 101,2 2 11 101,\
                             0 2 11 101,0 0 11 101))"
                    } else {
                        "POLYGON((0 0,2 0,2 2,0 2,0 0))"
                    })
                    .unwrap(),
                ],
                &[],
            ),
            space: target.clone(),
        },
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(if exact_radius {
                        "POLYGON ZM((1002 0 22 202,1004 0 22 202,1004 2 22 202,\
                             1002 2 22 202,1002 0 22 202))"
                    } else {
                        "POLYGON((1002 0,1004 0,1004 2,1002 2,1002 0))"
                    })
                    .unwrap(),
                ],
                &[],
            ),
            space: translated.clone(),
        },
    ];
    if reverse {
        batches.reverse();
    }
    (batches, target, translated)
}

/// Exact geometric images from a held operation between these original Spaces.
fn translated_cartesian_edge(target: &Space, translated: &Space) -> [[ExactRational; 2]; 2] {
    use crate::geometry::Bounds;

    let operation =
        SpaceCoordinateTransform::new(translated, target.clone(), TransformOptions::default())
            .unwrap();
    operation
        .with_request(|request| {
            assert!(!request.is_coordinate_identity());
            let affine = request
                .fixed_affine_coordinates(Bounds::new_raw(1002.0, 0.0, 1004.0, 2.0))?
                .expect("the actual held operation admits the complete affine source box");
            let mut image = Vec::new();
            for point in [[1002.0, 0.0], [1002.0, 2.0]] {
                let point = point.map(ExactRational::from_f64);
                let (lower, upper) = affine
                    .image_xy_box_exact(&point, &point)?
                    .expect("the original endpoint lies inside the held affine box");
                assert_eq!(lower, upper);
                image.push(lower);
            }
            Ok(image
                .try_into()
                .expect("two original endpoints were evaluated"))
        })
        .unwrap()
}

#[rstest::rstest]
#[case::carrier_first(false)]
#[case::translated_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
fn translated_cartesian_contacts_retain_their_original_fans_and_shared_grid(#[case] reverse: bool) {
    use super::super::admission::OriginalCoverageComparisons;

    let (batches, target, translated) = translated_cartesian_batches(true, reverse);
    let expected = [[2.0, 0.0], [2.0, 2.0]].map(|point| point.map(ExactRational::from_f64));
    assert_eq!(translated_cartesian_edge(&target, &translated), expected);
    let captured = CapturedCoverage::capture(batches, target).unwrap();
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut ExpansionBudget::for_input(
            "coverage",
            "translated original fans",
        ))
        .unwrap()
        .expect("the two original rectangles share their complete boundary");
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    assert!(
        retained
            .interfaces
            .contact_rotations()
            .all(|(_, _, _, rotation)| rotation.slots.iter().any(|slot| slot.len() > 1))
    );
    assert!(retained.originals.features.iter().all(|row| matches!(
        row,
        CoverageFeature::Present {
            axes: CoordinateAxes::XYZM,
            ..
        }
    )));
    drop(captured);

    let grid = TileGrid::custom([0.0, 0.0, 4.0, 2.0], 256).unwrap();
    let output = retained
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(output) = attempt else {
                    panic!("translated original fans must reach the common grid");
                };
                Ok(output)
            },
        )
        .unwrap();
    assert_eq!(output.len(), 2);
    let bounds = output
        .iter()
        .map(|(shape, _)| shape.as_ref().unwrap().bounds().unwrap())
        .collect::<Vec<_>>();
    let (left, right) = if reverse {
        (&bounds[1], &bounds[0])
    } else {
        (&bounds[0], &bounds[1])
    };
    assert_eq!([left.minx(), left.maxx(), right.minx(), right.maxx()], [
        0.0, 128.0, 128.0, 256.0
    ]);
    assert!(
        output
            .iter()
            .all(|(shape, _)| shape.as_ref().unwrap().area().to_bits() == 32768.0_f64.to_bits())
    );
    let mut boundaries = Vec::new();
    for (shape, _) in &output {
        let Some(Shape::Polygon(polygon)) = shape else {
            panic!("each original recipient retains its polygon");
        };
        assert_eq!(shape.as_ref().unwrap().axes(), CoordinateAxes::XY);
        let points = polygon
            .shell()
            .unwrap()
            .coords()
            .iter_coords()
            .collect::<Vec<_>>();
        for point in &points {
            assert_eq!([point.z(), point.m()], [None, None]);
        }
        boundaries.push(
            points
                .iter()
                .map(|point| {
                    [point.x, point.y].map(|value| if value == 0.0 { 0 } else { value.to_bits() })
                })
                .collect::<Vec<_>>(),
        );
    }
    let [first, second] = boundaries.as_slice() else {
        unreachable!("both output polygons supplied their boundaries");
    };
    assert!(
        first.array_windows::<2>().any(|[a, b]| {
            a != b
                && second
                    .array_windows::<2>()
                    .any(|[other_a, other_b]| a == other_b && b == other_a)
        }),
        "the recipients share the same oppositely directed grid edge"
    );
}

#[rstest::rstest]
#[case::carrier_first(false)]
#[case::translated_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
fn translated_cartesian_overlap_is_rejected_in_both_original_directions(#[case] reverse: bool) {
    use super::super::admission::OriginalCoverageComparisons;

    let (batches, target, translated) = translated_cartesian_batches(false, reverse);
    let [bottom, top] = translated_cartesian_edge(&target, &translated);
    let zero = ExactRational::zero();
    let two = ExactRational::from_f64(2.0);
    assert!(bottom[0].try_cmp(&zero).unwrap().is_gt());
    assert!(bottom[0].try_cmp(&two).unwrap().is_lt());
    assert_eq!(top[0], bottom[0]);
    assert!(bottom[1].is_zero());
    assert!(top[1].try_cmp(&zero).unwrap().is_gt());
    assert!(top[1].try_cmp(&two).unwrap().is_lt());

    let captured = CapturedCoverage::capture(batches, target).unwrap();
    let error = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut ExpansionBudget::for_input(
            "coverage",
            "translated original overlap",
        ))
        .err()
        .expect("the actual held affine image overlaps the other original");
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::InvalidCoverage {
            operation: "MVTSource",
        })
    ));
}

/// Build the same derived projection with an explicit authored angular unit.
fn reflected_utm_space(degree_factor: &str) -> Space {
    // A derived projected CRS has a real invertible reflection as its
    // deriving conversion. This is an actual CRS-to-CRS operation, not an
    // injected replacement for either original render plan.
    Space::planar(Frame::Crs(
            format!(
                r#"DERIVEDPROJCRS["Reflected UTM 31N",
                BASEPROJCRS["WGS 84 / UTM zone 31N",
                    BASEGEOGCRS["WGS 84",
                        DATUM["World Geodetic System 1984",
                            ELLIPSOID["WGS 84",6378137,298.257223563,
                                LENGTHUNIT["metre",1]]],
                        PRIMEM["Greenwich",0,
                            ANGLEUNIT["degree",{degree_factor}]]],
                    CONVERSION["UTM zone 31N",
                        METHOD["Transverse Mercator",ID["EPSG",9807]],
                        PARAMETER["Latitude of natural origin",0,
                            ANGLEUNIT["degree",{degree_factor}],ID["EPSG",8801]],
                        PARAMETER["Longitude of natural origin",3,
                            ANGLEUNIT["degree",{degree_factor}],ID["EPSG",8802]],
                        PARAMETER["Scale factor at natural origin",0.9996,
                            SCALEUNIT["unity",1],ID["EPSG",8805]],
                        PARAMETER["False easting",500000,
                            LENGTHUNIT["metre",1],ID["EPSG",8806]],
                        PARAMETER["False northing",0,
                            LENGTHUNIT["metre",1],ID["EPSG",8807]]],
                    ID["EPSG",32631]],
                DERIVINGCONVERSION["Reflect easting",
                    METHOD["PROJ-based operation method: +proj=pipeline +step +proj=affine +s11=-1"]],
                CS[Cartesian,2],
                    AXIS["easting",east,ORDER[1],LENGTHUNIT["metre",1]],
                    AXIS["northing",north,ORDER[2],LENGTHUNIT["metre",1]]]"#,
            )
            .into(),
        ))
}

#[rstest::rstest]
#[case::ordinary_first(false)]
#[case::reflected_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
fn reflected_cartesian_contacts_keep_original_fans_in_the_common_grid(#[case] reverse: bool) {
    use crate::geometry::segments::ordering::try_sort_by;

    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:32631")));
    let reflected = reflected_utm_space("0.017453292519943295");
    let operation =
        SpaceCoordinateTransform::new(&reflected, target.clone(), TransformOptions::default())
            .unwrap();
    operation
        .with_request(|coordinates| {
            let affine = coordinates
                .fixed_affine_coordinates(crate::geometry::Bounds::new_raw(
                    -500_004.0, 10_000.0, -500_002.0, 10_002.0,
                ))?
                .expect(
                    "the actual reflected-to-authority operation must retain a whole affine law",
                );
            assert_eq!(
                affine.sample_exact(
                    &[-500_002.0, 10_000.0].map(ExactRational::from_f64),
                    crate::geometry::ZOrdinate(None),
                )?,
                Some([500_002.0, 10_000.0].map(ExactRational::from_f64)),
                "the shared original endpoint follows that held affine law"
            );
            let first = coordinates
                .map_sample_xy(crate::geometry::Point::new_raw_xy(-500_004.0, 10_000.0))?;
            let second = coordinates
                .map_sample_xy(crate::geometry::Point::new_raw_xy(-500_002.0, 10_000.0))?;
            let north = coordinates
                .map_sample_xy(crate::geometry::Point::new_raw_xy(-500_004.0, 10_002.0))?;
            assert!(
                first.x > second.x,
                "the actual held operation reflects easting"
            );
            assert!(
                north.y > first.y,
                "the actual held operation preserves northing"
            );
            Ok(())
        })
        .unwrap();
    SpaceCoordinateTransform::new(&target, reflected.clone(), TransformOptions::default())
        .unwrap()
        .with_request(|coordinates| {
            let affine = coordinates
                .fixed_affine_coordinates(crate::geometry::Bounds::new_raw(
                    500_000.0, 10_000.0, 500_004.0, 10_002.0,
                ))?
                .expect(
                    "the actual authority-to-reflected operation must retain a whole affine law",
                );
            assert_eq!(
                affine.sample_exact(
                    &[500_002.0, 10_000.0].map(ExactRational::from_f64),
                    crate::geometry::ZOrdinate(None),
                )?,
                Some([-500_002.0, 10_000.0].map(ExactRational::from_f64)),
                "the reverse held affine law retains the same shared endpoint"
            );
            Ok(())
        })
        .unwrap();

    let mut batches = vec![
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(
                        "POLYGON((500000 10000,500002 10000,500002 10002,\
                             500000 10002,500000 10000))",
                    )
                    .unwrap(),
                ],
                &[],
            ),
            space: target.clone(),
        },
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(
                        "POLYGON((-500004 10000,-500002 10000,-500002 10002,\
                             -500004 10002,-500004 10000))",
                    )
                    .unwrap(),
                ],
                &[],
            ),
            space: reflected,
        },
    ];
    if reverse {
        batches.reverse();
    }
    let preparation = super::super::CoveragePreparation::capture(batches, target).unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "reflected original fans",
        ))
        .unwrap()
        .expect("the two actual original rectangles share one reflected edge");
    let mut shared_ranges = [Vec::new(), Vec::new()];
    for (groups, interval) in retained.interfaces.shared_intervals() {
        let direction = match groups {
            [0, 1] => 0,
            [1, 0] => 1,
            _ => panic!("the two originals have exactly two directed comparisons"),
        };
        for original in &interval.originals().carriers {
            let ends = original.parameters.each_ref().map(|parameter| {
                retained.originals.groups[groups[0]]
                    .sample_geometry(original.span, parameter)
                    .unwrap()
            });
            let x = [
                ExactRational::from_f64(-500_002.0),
                ExactRational::from_f64(500_002.0),
            ];
            assert!(
                ends.iter().all(|point| x.contains(&point[0])),
                "the retained original lies on the authored shared edge"
            );
            let [first, last] = ends.map(|point| point[1].clone());
            shared_ranges[direction].push(if first.try_cmp(&last).unwrap().is_le() {
                [first, last]
            } else {
                [last, first]
            });
        }
    }
    for mut ranges in shared_ranges {
        assert!(
            !ranges.is_empty(),
            "each original direction retains the edge"
        );
        try_sort_by(&mut ranges, |a, b| a[0].try_cmp(&b[0])).unwrap();
        let lower = ExactRational::from_f64(10_000.0);
        let upper = ExactRational::from_f64(10_002.0);
        let mut covered = lower.clone();
        for [first, last] in ranges {
            assert!(!first.try_cmp(&lower).unwrap().is_lt());
            assert!(!first.try_cmp(&covered).unwrap().is_gt());
            assert!(!last.try_cmp(&upper).unwrap().is_gt());
            if last.try_cmp(&covered).unwrap().is_gt() {
                covered = last;
            }
        }
        assert_eq!(covered, upper);
    }
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    assert!(
        retained
            .interfaces
            .contact_rotations()
            .all(
                |(_, _, _, rotation)| rotation.native_reversed == [false, true]
                    && rotation.slots.iter().any(|slot| slot.len() > 1)
            )
    );
    drop(preparation);

    let grid = TileGrid::custom([500_000.0, 10_000.0, 500_004.0, 10_002.0], 256).unwrap();
    let output = retained
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(output) = attempt else {
                    panic!("both original reflected fans must reach the common grid");
                };
                Ok(output)
            },
        )
        .unwrap();
    assert_eq!(output.len(), 2);
    let bounds = output
        .iter()
        .map(|(shape, _)| shape.as_ref().unwrap().bounds().unwrap())
        .collect::<Vec<_>>();
    let (left, right) = if reverse {
        (&bounds[1], &bounds[0])
    } else {
        (&bounds[0], &bounds[1])
    };
    assert_eq!([left.minx(), left.maxx(), right.minx(), right.maxx()], [
        0.0, 128.0, 128.0, 256.0
    ]);
    assert!(
        output
            .iter()
            .all(|(shape, _)| shape.as_ref().unwrap().area().to_bits() == 32768.0_f64.to_bits())
    );
}

#[rstest::rstest]
#[case::reflected_to_authority(false)]
#[case::authority_to_reflected(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
fn reflected_utm_preserves_noncanonical_authored_degree_factor(#[case] reverse: bool) {
    use crate::crs::{InspectionOutcome, ProjDirection, StageEvent, StageFamily};

    let reflected = reflected_utm_space("0.0174532925199433");
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:32631")));
    let (source, destination, bounds, sample) = if reverse {
        (
            &target,
            reflected.clone(),
            [500_002.0, 10_000.0, 500_004.0, 10_002.0],
            500_004.0,
        )
    } else {
        (
            &reflected,
            target.clone(),
            [-500_004.0, 10_000.0, -500_002.0, 10_002.0],
            -500_004.0,
        )
    };
    let operation =
        SpaceCoordinateTransform::new(source, destination, TransformOptions::default()).unwrap();
    operation
        .with_request(|coordinates| {
            let mut projection_centres = Vec::new();
            let inspection = coordinates.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Kernel && stage.family() == StageFamily::Projection
                {
                    projection_centres.push(stage.frame().central_meridian);
                }
                Ok(())
            })?;
            assert_eq!(inspection, InspectionOutcome::Complete);
            assert_eq!(
                projection_centres.len(),
                2,
                "the authored and authority bases retain their actual projection kernels"
            );
            assert_ne!(
                projection_centres[0].to_bits(),
                projection_centres[1].to_bits(),
                "the authored degree factor changes the native central meridian"
            );
            let point =
                coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(sample, 10_000.0))?;
            assert!(point.x.is_finite() && point.y.is_finite());
            assert!(
                coordinates
                    .fixed_affine_coordinates(crate::geometry::Bounds::new_raw(
                        bounds[0], bounds[1], bounds[2], bounds[3],
                    ))?
                    .is_none(),
                "the retained nonlinear projection pair is not a whole affine law"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn distinct_meridian_origins_cannot_share_one_chart_recipient() {
    use super::super::relation::PairSide;
    use crate::geometry::OriginalSource;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let preparation = super::super::CoveragePreparation::capture(
        adjacent_angular_meridian_batches(&frame, false),
        Space::planar(frame),
    )
    .unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "coincident nominees",
        ))
        .unwrap()
        .unwrap();
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap();
    retained
        .with_grid_stages(&grid, &RequestedImage::Whole, |stage, mut samples| {
            let mut stages = match stage {
                JointSourceSampling::Synchronized(stages) => stages,
                JointSourceSampling::NeedsProjection(pending)
                | JointSourceSampling::NeedsConstruction(pending) => pending.stages,
            };
            let (index, groups, law) = samples
                .directory()
                .shared_intervals()
                .enumerate()
                .filter(|(_, (groups, _))| {
                    matches!(
                        stages.groups[groups[0]].group.source,
                        OriginalSource::Spherical(_)
                    )
                })
                .find_map(
                    |(index, (groups, interval))| match interval.exact_meridian() {
                        Ok(Some(law)) => Some(Ok((index, groups, law))),
                        Ok(None) => None,
                        Err(error) => Some(Err(error)),
                    },
                )
                .transpose()?
                .expect("the sphere issues a qualified directed report");
            let [sphere, chart] = groups;
            let half = ExactRational::from_f64(0.5);
            let close = half.try_add(&ExactRational::from_f64(2.0_f64.powi(-80)))?;
            let requested = [half, close].map(|parameter| OriginalGeometryLocation::NativeSpan {
                span: law.spans()[0],
                parameter,
            });
            let source = stages.groups.remove(sphere);
            let (source, _) = source.insert(stages.budgets, &requested)?;
            stages.groups.insert(sphere, source);
            let stages = match stages.synchronize_source_samples(&mut samples)? {
                JointSourceSampling::Synchronized(stages) => stages,
                JointSourceSampling::NeedsConstruction(pending) => pending.stages,
                JointSourceSampling::NeedsProjection(_) => {
                    panic!("both original sites must remain observable")
                },
            };
            let events = samples.shared_events(index)?;
            let recipient = |address: &OriginalGeometryLocation| {
                let mut events = events.iter().filter(|event| {
                    event
                        .original_locations(PairSide::Carrier)
                        .any(|issued| &issued == address)
                });
                let recipient = events
                    .next()
                    .expect("retain this specific original station")
                    .original_locations(PairSide::Foreign)
                    .next()
                    .unwrap();
                assert!(events.next().is_none());
                recipient
            };
            let a = recipient(&requested[0]);
            let b = recipient(&requested[1]);
            assert_eq!(a, b, "the two stations nominate the same Chart address");
            let readbacks = stages.original_readbacks();
            let carrier_a = readbacks[sphere].original_observations(&requested[0])?;
            let carrier_b = readbacks[sphere].original_observations(&requested[1])?;
            assert_eq!(carrier_a.ports.len(), 1);
            assert_eq!(carrier_b.ports.len(), 1);
            assert_ne!(carrier_a.ports[0].0, carrier_b.ports[0].0);
            assert_eq!(
                carrier_a.ports[0].1.tile_coordinates(),
                carrier_b.ports[0].1.tile_coordinates()
            );
            let peer_a = readbacks[chart].original_observations(&a)?;
            let peer_b = readbacks[chart].original_observations(&b)?;
            assert_eq!(peer_a.ports.len(), 1);
            assert_eq!(peer_a.ports[0].0, peer_b.ports[0].0);
            assert!(
                stages.construction_candidate(&samples)?.has_unresolved(),
                "one common port cannot acknowledge two distinct original stations"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn clipped_meridian_tail_requires_its_own_endpoint_field_use() {
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let preparation = super::super::CoveragePreparation::capture(
        adjacent_angular_meridian_batches(&frame, false),
        Space::planar(frame),
    )
    .unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "bounded route endpoint",
        ))
        .unwrap()
        .unwrap();
    let grid = TileGrid::custom([0.5, 10.0, 1.5, 20.0], 256).unwrap();
    let requested = RequestedImage::Bounded(
        vec![crate::geometry::Bounds::new_raw(0.5, 10.0, 1.5, 20.0)].into_boxed_slice(),
    );
    retained
            .with_grid_stages(&grid, &requested, |stage, samples| {
                let checked = match stage {
                    JointSourceSampling::Synchronized(stage) => {
                        stage.check_point_construction(samples)?
                    },
                    JointSourceSampling::NeedsProjection(stage)
                    | JointSourceSampling::NeedsConstruction(stage) => {
                        stage.check_point_construction(samples)?
                    },
                };
                let JointPointConstruction::SourceChecked(checked) = checked else {
                    panic!("the retained source points must admit")
                };
                let JointDrawingConstruction::IncidenceChecked(mut drawing) =
                    checked.rebuild_incidence()?
                else {
                    panic!("the current mixed graph must admit")
                };
                assert!(matches!(
                    drawing.check_hosts()?,
                    RenderHostCheck::Unresolved(_)
                ));
                let state = &mut drawing.source;
                let mut prepared = state
                    .stages
                    .prepare_bounded(&state.candidates, &ExactRational::zero(), true, true, true)?.expect("bounded geometry gets an actual route");
                assert!(matches!(
                    drawing.check_hosts_with_route(Some(&mut prepared))?,
                    RenderHostCheck::Consistent
                ));
                assert!(!prepared.excluded_event_ports.is_empty(), "the original off-tile Event, unlike the generated boundary endpoint, needs its own clipping proof");
                let visit_index = *prepared
                    .endpoint_visits
                    .iter()
                    .find(|&&index| prepared.routed.visits[index].endpoints == [true, false])
                    .expect("the lower tail must keep its own boundary endpoint");
                prepared.endpoint_visits.clear();
                let visit = prepared.routed.visits.remove(visit_index);
                assert!(
                    matches!(
                        drawing.check_hosts_with_route(Some(&mut prepared))?,
                        RenderHostCheck::Unresolved(_)
                    ),
                    "another edge at the same pixel cannot replace the missing receipt"
                );
                prepared.routed.visits.insert(visit_index, visit);
                let endpoints = prepared.routed.visits[visit_index].endpoints;
                prepared.routed.visits[visit_index].endpoints = [false; 2];
                assert!(
                    matches!(
                        drawing.check_hosts_with_route(Some(&mut prepared))?,
                        RenderHostCheck::Unresolved(_)
                    ),
                    "an interior field nominee cannot replace the required endpoint"
                );
                prepared.routed.visits[visit_index].endpoints = endpoints;
                assert!(matches!(
                    drawing.check_hosts_with_route(Some(&mut prepared))?,
                    RenderHostCheck::Consistent
                ));
                prepared.routed.visits[visit_index].endpoints = [false; 2];
                assert!(
                    drawing.source.stages.publish_bounded(prepared).is_err(),
                    "publication still needs an individual original endpoint field use"
                );
                Ok(())
            })
            .unwrap();
}

#[rstest::rstest]
#[case::spherical_first(false, false, false)]
#[case::chart_first(true, false, false)]
#[case::bounded_middle(false, true, false)]
#[case::bounded_middle_reversed(true, true, false)]
#[case::raw_mercator(false, false, true)]
#[case::raw_mercator_reversed(true, false, true)]
#[case::raw_mercator_bounded_middle(false, true, true)]
#[case::raw_mercator_bounded_middle_reversed(true, true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn original_shared_meridian_reaches_one_grid_in_both_batch_orders(
    #[case] reverse: bool,
    #[case] bounded: bool,
    #[case] raw_mercator: bool,
) {
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let batches = adjacent_angular_meridian_batches(&frame, reverse);
    let target = if raw_mercator {
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")))
    } else {
        Space::planar(frame.clone())
    };
    let preparation = super::super::CoveragePreparation::capture(batches, target.clone()).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "original comparison");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("valid original shared meridians must produce retained coverage");
    assert!(
        retained.interfaces.contact_rotations().count() >= 2,
        "both original shared-edge endpoints retain their anchored source half-fans"
    );
    assert!(
        retained.interfaces.host_germs().count() >= 8,
        "each ordered original pair retains all four actual boundary hosts"
    );
    assert!(retained.originals.features.iter().all(|row| matches!(
        row,
        CoverageFeature::Present {
            axes: CoordinateAxes::XYZ,
            ..
        }
    )));
    drop(preparation);

    let mut bounds = if bounded {
        [0.5, 10.0, 1.5, 20.0]
    } else {
        [-1.0, -1.0, 3.0, 31.0]
    };
    if raw_mercator {
        let operation = SpaceCoordinateTransform::new(
            &Space::new(frame, GeometryModel::Chart).unwrap(),
            target,
            crate::crs::TransformOptions::default(),
        )
        .unwrap();
        bounds = operation
            .with_request(|coordinates| {
                assert!(coordinates.is_raw_web_mercator_forward());
                let lower = coordinates
                    .map_sample_xy(crate::geometry::Point::new_raw_xy(bounds[0], bounds[1]))?;
                let upper = coordinates
                    .map_sample_xy(crate::geometry::Point::new_raw_xy(bounds[2], bounds[3]))?;
                Ok([lower.x, lower.y, upper.x, upper.y])
            })
            .unwrap();
    }
    let grid = TileGrid::custom(bounds, 256).unwrap();
    let requested = if bounded {
        RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        )
    } else {
        RequestedImage::Whole
    };
    let rows = retained
        .with_grid_attempt(
            &grid,
            &requested,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(rows) = attempt else {
                    panic!("original admission must render through the shared grid");
                };
                Ok(rows)
            },
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|(shape, _)| {
        shape
            .as_ref()
            .is_some_and(|shape| shape.axes() == CoordinateAxes::XY)
    }));
    let first = rows[0].0.as_ref().unwrap().bounds().unwrap();
    let second = rows[1].0.as_ref().unwrap().bounds().unwrap();
    let (left, right) = if reverse {
        (second, first)
    } else {
        (first, second)
    };
    assert_eq!([left.maxx(), right.minx()], [128.0, 128.0]);
    let expected_bounds = if bounded {
        [0.0, 0.0, 256.0, 256.0, 0.0, 256.0]
    } else if raw_mercator {
        [64.0, 9.0, 248.0, 192.0, 9.0, 248.0]
    } else {
        [64.0, 8.0, 248.0, 192.0, 8.0, 248.0]
    };
    assert_eq!(
        [
            left.minx(),
            left.miny(),
            left.maxy(),
            right.maxx(),
            right.miny(),
            right.maxy()
        ],
        expected_bounds,
    );
    let area = if bounded {
        32_768.0
    } else if raw_mercator {
        // The nonlinear latitude map puts the 30-degree border on row 9.
        15_296.0
    } else {
        15_360.0
    };
    assert_eq!(
        [
            rows[0].0.as_ref().unwrap().area(),
            rows[1].0.as_ref().unwrap().area()
        ],
        [area, area],
        "the two valid grid polygons fill their disjoint bounding rectangles without a sliver or hole",
    );
}

#[rstest::rstest]
#[case::whole_spherical_first(false, false, false)]
#[case::whole_chart_first(true, false, false)]
#[case::restricted_spherical_first(false, true, false)]
#[case::restricted_chart_first(true, true, false)]
#[case::changed_chart_map(false, true, true)]
#[case::changed_chart_map_reversed(true, true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual held native LAEA maps")]
fn retained_meridian_uses_the_same_native_map_and_current_input_bank(
    #[case] reverse: bool,
    #[case] bounded: bool,
    #[case] changed_map: bool,
) {
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::{Coordinates as _, OriginalSource};

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs",
    )));
    let mut captured =
        CapturedCoverage::capture(adjacent_angular_meridian_batches(&frame, reverse), target)
            .unwrap();
    if changed_map {
        // A countercandidate with a genuinely different held operation.
        // Query the map law before point nomination can reject its cells.
        let captured = Arc::get_mut(&mut captured).unwrap();
        let runtime = std::sync::Arc::clone(&captured.runtime);
        let chart = captured
            .groups
            .iter_mut()
            .find(|group| matches!(&group.source, OriginalSource::Chart(_)))
            .unwrap();
        chart.render = SpaceShapeTransform::new_at(
            &chart.space,
            Space::planar(Frame::Crs(crs_arc_static(
                "+proj=laea +lat_0=10 +lon_0=10.1 +datum=WGS84 +units=m +type=crs",
            ))),
            TransformOptions::default(),
            None,
            false,
            runtime,
        )
        .unwrap();
    }
    let mut work = ExpansionBudget::for_input("coverage", "native shared meridian");
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("original adjacency is independent of the eventual rendering maps");
    drop(captured);
    // This target rectangle lies inside the union's geographic 0..2 by
    // 0..30 interior. Its curved shared meridian separates two visible rows.
    let bounds = [-1_000_000.0, 0.0, -950_000.0, 500_000.0];
    let grid = TileGrid::custom(bounds, 256).unwrap();
    let requested = if bounded {
        RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        )
    } else {
        RequestedImage::Whole
    };
    retained
        .with_grid_stages(&grid, &requested, |initial, mut samples| {
            use super::super::relation::PairSide;
            let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
            let (groups, original) = samples.directory().shared_intervals().next().unwrap();
            let event = original.sample(&third)?;
            let first = event
                .original_locations(PairSide::Carrier)
                .find(|address| matches!(address, OriginalGeometryLocation::NativeSpan { .. }))
                .unwrap();
            let last = event
                .original_locations(PairSide::Foreign)
                .find(|address| matches!(address, OriginalGeometryLocation::NativeSpan { .. }))
                .unwrap();
            let [
                OriginalGeometryLocation::NativeSpan { parameter: a, .. },
                OriginalGeometryLocation::NativeSpan { parameter: b, .. },
            ] = [&first, &last]
            else {
                unreachable!("both retained originals provide their native geometry clocks");
            };
            assert_ne!(
                a, b,
                "the common third must not copy one native parameter to its peer"
            );
            let progress =
                samples.union_samples(&retained.originals, [(groups[0], OriginalSampleSet {
                    locations: vec![first],
                    ..Default::default()
                })])?;
            assert!(progress.advanced);
            let synchronized = initial.prepare_stations(samples)?;
            {
                let stages = match &synchronized.stages {
                    JointSourceSampling::Synchronized(stages) => stages,
                    JointSourceSampling::NeedsProjection(pending)
                    | JointSourceSampling::NeedsConstruction(pending) => &pending.stages,
                };
                let samples = &synchronized.samples;
                let [first, second] = stages.groups.as_slice() else {
                    panic!("the two original models retain two independent current groups");
                };
                let requests = [first.request, second.request];
                for request in &requests {
                    request
                        .common_fixed_xy_map(request)?
                        .expect("each actual request must itself qualify as native fixed XY")
                        .check()?;
                    assert!(!request.is_coordinate_identity());
                    assert!(!request.is_raw_web_mercator_forward());
                }
                let point = crate::geometry::Point::new_raw_xy(1.0, 15.0);
                let first = requests[0].map_sample_xy(point)?;
                let second = requests[1].map_sample_xy(point)?;
                assert_eq!(
                    (first.x, first.y) == (second.x, second.y),
                    !changed_map,
                    "the countercandidate must execute a genuinely changed map"
                );
                let common = requests[0].common_fixed_xy_map(requests[1])?;
                assert_eq!(common.is_some(), !changed_map);
                if let Some(common) = common {
                    common.check()?;
                }
                let domains = stages.original_domains()?;
                assert!(domains.iter().all(OriginalNativeDomain::is_complete));
                let readbacks = stages.original_readbacks();
                let geometry = domains
                    .iter()
                    .map(|domain| !domain.excludes_all_geometry())
                    .collect::<Vec<_>>();
                assert!(geometry.iter().all(|&live| live));
                let mut shared = false;
                for (index, _) in samples.directory().shared_intervals().enumerate() {
                    shared = true;
                    assert_eq!(
                        stages.common_axis_render_map(
                            RenderInputs {
                                readbacks: &readbacks,
                                domains: &domains,
                                geometry: &geometry
                            },
                            samples,
                            super::super::rendering::RenderRelationship::SharedInterval(index),
                            &mut None,
                        )?,
                        !changed_map,
                        "a common projection family or matching source labels is insufficient"
                    );
                }
                assert!(shared);
            }
            if changed_map {
                return Ok(());
            }
            let attempt = synchronized
                .check_point_construction()?
                .finish(&ExactRational::zero(), true, true)?
                .continue_ready(&ExactRational::zero(), true, true)?;
            let JointTileAttempt::Finished(rows) = attempt else {
                panic!("the shared native-map law must compose with mixed hosts and one grid");
            };
            assert_eq!(rows.len(), 2);
            let mut interiors = Vec::new();
            let area = rows
                .iter()
                .map(|(shape, _)| shape.as_ref().unwrap().area())
                .sum::<f64>();
            for (shape, _) in &rows {
                let shape = shape
                    .as_ref()
                    .expect("both original recipients remain visible");
                assert_eq!(shape.axes(), CoordinateAxes::XY);
                assert!(shape.area() > 0.0);
                let Shape::Polygon(polygon) = shape else {
                    panic!("each side of this simple separator is one connected polygon");
                };
                assert_eq!(polygon.rings().count(), 1);
                let points = polygon
                    .shell()
                    .unwrap()
                    .coords()
                    .iter_coords()
                    .map(|point| {
                        assert_eq!(point.x.fract(), 0.0);
                        assert_eq!(point.y.fract(), 0.0);
                        assert!((0.0..=256.0).contains(&point.x));
                        assert!((0.0..=256.0).contains(&point.y));
                        // Integer grid positions have one key; signed zero
                        // is the same geometric position on either side.
                        [point.x, point.y]
                            .map(|value| if value == 0.0 { 0 } else { value.to_bits() })
                    })
                    .collect::<Vec<_>>();
                let mut edges = BTreeSet::new();
                for &[first, last] in points.array_windows::<2>() {
                    if first != last
                        && !(0..2).any(|axis| {
                            first[axis] == last[axis]
                                && [0, 256.0_f64.to_bits()].contains(&first[axis])
                        })
                    {
                        edges.insert([first, last]);
                    }
                }
                assert!(!edges.is_empty());
                interiors.push(edges);
            }
            assert_eq!(
                area, 65_536.0,
                "no sliver, overlap or missing side may remain"
            );
            let reversed = interiors[1]
                .iter()
                .map(|&[first, last]| [last, first])
                .collect::<BTreeSet<_>>();
            assert_eq!(
                interiors[0], reversed,
                "one common border has opposite directions"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::spherical_first(false, false, false)]
#[case::chart_first(true, false, false)]
#[case::different_map(false, true, false)]
#[case::different_map_reversed(true, true, false)]
#[case::identity_spherical_first(false, false, true)]
#[case::identity_chart_first(true, false, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual held native LAEA maps")]
fn original_point_contact_uses_its_actual_current_inputs(
    #[case] reverse: bool,
    #[case] changed_map: bool,
    #[case] identity: bool,
) {
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::OriginalSource;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::space_conversion::SpaceShapeTransform;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let target = if identity {
        Space::planar(frame.clone())
    } else {
        Space::planar(Frame::Crs(crs_arc_static(
            "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs",
        )))
    };
    let mut batches = [
        (GeometryModel::Spherical, "POLYGON((0 0,1 1,0 2,0 0))"),
        (GeometryModel::Chart, "POLYGON((1 1,2 0,2 2,1 1))"),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let mut captured = CapturedCoverage::capture(batches, target).unwrap();
    if changed_map {
        let captured = Arc::get_mut(&mut captured).unwrap();
        let runtime = std::sync::Arc::clone(&captured.runtime);
        let chart = captured
            .groups
            .iter_mut()
            .find(|group| matches!(&group.source, OriginalSource::Chart(_)))
            .unwrap();
        chart.render = SpaceShapeTransform::new_at(
            &chart.space,
            Space::planar(Frame::Crs(crs_arc_static(
                "+proj=laea +lat_0=10 +lon_0=10.1 +datum=WGS84 +units=m +type=crs",
            ))),
            TransformOptions::default(),
            None,
            false,
            runtime,
        )
        .unwrap();
    }
    let mut work = ExpansionBudget::for_input("coverage", "point contact");
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("the original triangles meet at exactly one recorded contact");
    drop(captured);
    assert_eq!(retained.interfaces.shared_intervals().count(), 0);
    let bounds = if identity {
        [-1.0, -1.0, 3.0, 3.0]
    } else {
        [-1_500_000.0, -1_500_000.0, 500_000.0, 500_000.0]
    };
    let grid = TileGrid::custom(bounds, 256).unwrap();
    retained
        .with_grid_stages(&grid, &RequestedImage::Whole, |initial, mut samples| {
            let synchronized = match initial {
                JointSourceSampling::Synchronized(stages) => {
                    stages.synchronize_source_samples(&mut samples)?
                },
                JointSourceSampling::NeedsProjection(stages)
                | JointSourceSampling::NeedsConstruction(stages) => {
                    stages.synchronize_source_samples(&mut samples)?
                },
            };
            {
                let stages = match &synchronized {
                    JointSourceSampling::Synchronized(stages) => stages,
                    JointSourceSampling::NeedsProjection(pending)
                    | JointSourceSampling::NeedsConstruction(pending) => &pending.stages,
                };
                let domains = stages.original_domains()?;
                let geometry = domains
                    .iter()
                    .map(|domain| !domain.excludes_all_geometry())
                    .collect::<Vec<_>>();
                let mut checked = false;
                let readbacks = stages.original_readbacks();
                for (pair, event, groups, contact) in samples.directory().contact_events() {
                    let Some(ports) = axis_inputs::literal_contact_ports(
                        groups.map(|group| &stages.groups[group]),
                        groups.map(|group| &readbacks[group]),
                        groups.map(|group| &domains[group]),
                        contact,
                        groups.map(|group| geometry[group]),
                    )?
                    else {
                        panic!("the actual point and each of its source inputs must agree");
                    };
                    assert!(ports.iter().all(|ports| !ports.is_empty()));
                    let carrier = contact
                        .original_locations(super::super::relation::PairSide::Carrier)
                        .next()
                        .unwrap();
                    let expected = stages.groups[groups[0]].group.geometry_at(&carrier)?;
                    let mut root_endpoint = None;
                    for point in &contact.foreign {
                        for root in &point.roots {
                            for parameter in [ExactRational::zero(), ExactRational::one()] {
                                let address = OriginalGeometryLocation::Root {
                                    root: root.root,
                                    parameter: parameter.clone(),
                                };
                                if stages.groups[groups[1]].group.geometry_at(&address)? == expected
                                {
                                    let mut point = point.clone();
                                    let mut root = root.clone();
                                    root.parameter = parameter;
                                    point.roots = vec![root];
                                    point.originals.clear();
                                    root_endpoint = Some(point);
                                    break;
                                }
                            }
                            if root_endpoint.is_some() {
                                break;
                            }
                        }
                        if root_endpoint.is_some() {
                            break;
                        }
                    }
                    let mut root_only = contact.clone();
                    root_only.foreign = vec![
                        root_endpoint.expect("the actual original contact has a Root endpoint"),
                    ];
                    let root_ports = axis_inputs::literal_contact_ports(
                        groups.map(|group| &stages.groups[group]),
                        groups.map(|group| &readbacks[group]),
                        groups.map(|group| &domains[group]),
                        &root_only,
                        groups.map(|group| geometry[group]),
                    )?
                    .expect("actual Root contacts retain their current source ports");
                    assert!(
                        root_ports.iter().all(|ports| !ports.is_empty()),
                        "a Root-only contact cannot be qualified by an empty directory"
                    );
                    let mut conflicting_roots = root_only;
                    let mut other = conflicting_roots.foreign[0].clone();
                    other.roots[0].parameter = if other.roots[0].parameter.is_zero() {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    };
                    conflicting_roots.foreign.push(other);
                    assert!(
                        axis_inputs::literal_contact_ports(
                            groups.map(|group| &stages.groups[group]),
                            groups.map(|group| &readbacks[group]),
                            groups.map(|group| &domains[group]),
                            &conflicting_roots,
                            groups.map(|group| geometry[group]),
                        )?
                        .is_none(),
                        "one matching Root cannot hide a different original Root use"
                    );
                    let mut different = contact.clone();
                    let carrier = different.carrier.first_mut().unwrap();
                    carrier.parameter = if carrier.parameter.is_zero() {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    };
                    assert!(
                        axis_inputs::literal_contact_ports(
                            groups.map(|group| &stages.groups[group]),
                            groups.map(|group| &readbacks[group]),
                            groups.map(|group| &domains[group]),
                            &different,
                            groups.map(|group| geometry[group]),
                        )?
                        .is_none(),
                        "a different original site cannot acquire the point contact",
                    );
                    assert_eq!(
                        stages.common_axis_render_map(
                            RenderInputs {
                                readbacks: &readbacks,
                                domains: &domains,
                                geometry: &geometry
                            },
                            &samples,
                            super::super::rendering::RenderRelationship::Contact { pair, event },
                            &mut None,
                        )?,
                        !changed_map,
                    );
                    checked = true;
                }
                assert!(checked);
            }
            if changed_map {
                return Ok(());
            }
            let attempt = synchronized
                .attempt(samples, &ExactRational::zero(), true, true)?
                .continue_ready(&ExactRational::zero(), true, true)?;
            let JointTileAttempt::Finished(rows) = attempt else {
                panic!("point contact must pass actual rotation and connected-host checks");
            };
            assert_eq!(rows.len(), 2);
            assert!(
                rows.iter()
                    .all(|(shape, _)| { shape.as_ref().is_some_and(|shape| shape.area() > 0.0) })
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::spherical_first(false)]
#[case::chart_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native geographic restriction")]
fn nonaxis_tile_boundary_contact_preserves_its_visible_recipient(#[case] reverse: bool) {
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let mut batches = [
        (
            GeometryModel::Spherical,
            "POLYGON ZM((0 0 11 101,1 1 17 107,0 2 23 113,0 0 11 101))",
        ),
        (
            GeometryModel::Chart,
            "POLYGON ZM((1 1 31 211,2 0 37 217,2 2 41 223,1 1 31 211))",
        ),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let preparation =
        super::super::CoveragePreparation::capture(batches, Space::planar(frame)).unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "restriction-only contact",
        ))
        .unwrap()
        .expect("the original triangles meet only at their stored contact");
    assert_eq!(retained.interfaces.shared_intervals().count(), 0);
    assert!(
        retained.interfaces.contact_rotations().count() >= 2,
        "both original directions must retain their actual point fan"
    );
    drop(preparation);
    let bounds = [1.0, 0.5, 1.5, 1.5];
    let grid = TileGrid::custom(bounds, 256).unwrap();
    let requested = RequestedImage::Bounded(
        vec![crate::geometry::Bounds::new_raw(
            bounds[0], bounds[1], bounds[2], bounds[3],
        )]
        .into_boxed_slice(),
    );
    let spherical = usize::from(reverse);
    let chart = usize::from(!reverse);
    let output = retained
        .with_grid_attempt(
            &grid,
            &requested,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(output) = attempt else {
                    panic!("the surviving source site and its peer must finish together");
                };
                Ok(output)
            },
        )
        .unwrap();
    assert_eq!(output.len(), 2);
    assert!(
        output[spherical].0.is_none(),
        "a boundary point alone publishes no polygon"
    );
    let Some(Shape::Polygon(visible)) = &output[chart].0 else {
        panic!("the visible Chart recipient must publish its clipped polygon");
    };
    let shell = visible.shell().expect("a nonempty clipped shell");
    assert_eq!(output[chart].0.as_ref().unwrap().area(), 32768.0);
    let contact = shell
        .coords()
        .iter_coords()
        .find(|point| same_coordinate(point.x, 0.0) && same_coordinate(point.y, 128.0))
        .expect("the original touch survives on the left tile bank");
    assert_eq!(
        contact.axes,
        CoordinateAxes::XY,
        "the tile publishes XY after executing original field work"
    );
}

#[rstest::rstest]
#[case::spherical_first(false)]
#[case::chart_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original coverage queries")]
fn retained_meridian_is_shared_across_neighboring_tiles_and_scales(#[case] reverse: bool) {
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let preparation = super::super::CoveragePreparation::capture(
        adjacent_angular_meridian_batches(&frame, reverse),
        Space::planar(frame),
    )
    .unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "neighboring shared tiles");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("the original polygons share one genuine meridian");
    drop(preparation);

    for (bounds, extent) in [
        ([0.0, 0.0, 2.0, 15.0], 256_i32),
        ([0.0, 15.0, 2.0, 30.0], 128_i32),
        ([0.0, 0.0, 2.0, 15.0], 256_i32),
    ] {
        let grid = TileGrid::custom(bounds, i64::from(extent)).unwrap();
        let requested = RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        );
        let output = retained
            .with_grid_attempt(
                &grid,
                &requested,
                &ExactRational::zero(),
                true,
                true,
                |attempt| {
                    let JointTileAttempt::Finished(rows) = attempt else {
                        panic!("both original recipients must finish on this shared grid");
                    };
                    Ok(rows)
                },
            )
            .unwrap();
        assert_eq!(output.len(), 2);
        let first = output[0].0.as_ref().unwrap();
        let second = output[1].0.as_ref().unwrap();
        let (left, right) = if reverse {
            (second, first)
        } else {
            (first, second)
        };
        let left_bounds = left.bounds().unwrap();
        let right_bounds = right.bounds().unwrap();
        let size = f64::from(extent);
        assert_eq!(
            [
                left_bounds.minx(),
                left_bounds.maxx(),
                right_bounds.minx(),
                right_bounds.maxx(),
            ],
            [0.0, size / 2.0, size / 2.0, size]
        );
        assert_eq!(
            [
                left_bounds.miny(),
                left_bounds.maxy(),
                right_bounds.miny(),
                right_bounds.maxy(),
            ],
            [0.0, size, 0.0, size]
        );
        assert_eq!(
            [left.area(), right.area()],
            [size * size / 2.0; 2],
            "both sides cover the tile without a gap or overlap"
        );
    }
}

#[rstest::rstest]
#[case::spherical_first(false)]
#[case::chart_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original coverage queries")]
fn an_excluded_peer_does_not_hold_a_visible_original_fan(#[case] reverse: bool) {
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let preparation = super::super::CoveragePreparation::capture(
        adjacent_angular_meridian_batches(&frame, reverse),
        Space::planar(frame),
    )
    .unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "one-sided bounded tiles",
        ))
        .unwrap()
        .expect("both original polygons admit their shared meridian");
    drop(preparation);
    for (bounds, extent, left) in [
        ([0.1, 10.0, 0.9, 20.0], 256_i32, true),
        ([1.1, 10.0, 1.9, 20.0], 128_i32, false),
        ([0.1, 10.0, 0.9, 20.0], 256_i32, true),
    ] {
        let grid = TileGrid::custom(bounds, i64::from(extent)).unwrap();
        let requested = RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        );
        let visible_is_second = left == reverse;
        let visible = usize::from(visible_is_second);
        let hidden = usize::from(!visible_is_second);
        retained
            .with_grid_stages(&grid, &requested, |stages, _| {
                let stages = match stages {
                    JointSourceSampling::Synchronized(stages) => stages,
                    JointSourceSampling::NeedsProjection(pending)
                    | JointSourceSampling::NeedsConstruction(pending) => pending.stages,
                };
                let domains = stages.original_domains()?;
                assert!(!domains[visible].excludes_all_geometry());
                assert!(
                    domains[hidden].excludes_all_geometry(),
                    "the peer must actually exclude all selected geometry"
                );
                Ok(())
            })
            .unwrap();
        let output = retained
            .with_grid_attempt(
                &grid,
                &requested,
                &ExactRational::zero(),
                true,
                true,
                |attempt| {
                    let JointTileAttempt::Finished(output) = attempt else {
                        panic!("a proven-excluded peer cannot hold the visible source");
                    };
                    Ok(output)
                },
            )
            .unwrap();
        assert_eq!(output.len(), 2);
        assert!(output[hidden].0.is_none());
        assert_eq!(
            output[visible].0.as_ref().unwrap().area(),
            f64::from(extent).powi(2)
        );
    }
}

#[rstest::rstest]
#[case::spherical_first(false, false)]
#[case::chart_first(true, false)]
#[case::unmatched_chart_record(false, true)]
#[case::unmatched_chart_record_reversed(true, true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native original equatorial queries"
)]
fn original_equator_uses_the_same_records_rotations_hosts_and_grid(
    #[case] reverse: bool,
    #[case] unmatched_record: bool,
) {
    use crate::geometry::space::GeometryModel;
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let chart_wkt = if unmatched_record {
        "POLYGON Z ((0 -1 11,1 -1 13,1 0 17,0.5 0 19,0 0 23,0 -1 11))"
    } else {
        "POLYGON Z ((0 -1 11,1 -1 13,1 0 17,0 0 23,0 -1 11))"
    };
    let mut batches = [
        (
            GeometryModel::Spherical,
            "POLYGON Z ((0 0 2,1 0 3,1 1 5,0 1 7,0 0 2))",
        ),
        (GeometryModel::Chart, chart_wkt),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let preparation =
        super::super::CoveragePreparation::capture(batches, Space::planar(frame)).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "original equatorial border");
    let result = preparation.try_admit_originals(&mut work);
    if unmatched_record {
        let error = result
            .err()
            .expect("a real unmatched equatorial record rejects coverage");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. },)
        ));
        return;
    }
    let retained = result
        .unwrap()
        .expect("the complete original hemispheres share one equator");
    assert_complete_unit_equator(&retained);
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    drop(preparation);
    let grid = TileGrid::custom([-0.5, -1.5, 1.5, 1.5], 256).unwrap();
    let output = retained
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(output) = attempt else {
                    panic!(
                        "all actual original equatorial rotations and connected hosts must finish"
                    );
                };
                Ok(output)
            },
        )
        .unwrap();
    let north = output[usize::from(reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    let south = output[usize::from(!reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    assert_eq!([north.maxy(), south.miny()], [128.0; 2]);
    assert_eq!([north.minx(), north.maxx(), south.minx(), south.maxx()], [
        64.0, 192.0, 64.0, 192.0
    ]);
    assert!(output.iter().all(
        |(shape, _)| shape.as_ref().unwrap().axes() == CoordinateAxes::XY
            && shape.as_ref().unwrap().area() > 0.0
    ));
}

#[test]
fn original_shared_endpoint_recipes_remain_independent() {
    use crate::geometry::space::GeometryModel;
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let batches = [
        (GeometryModel::Spherical, "POLYGON((0 0,1 0,1 1,0 1,0 0))"),
        (GeometryModel::Chart, "POLYGON((0 -1,1 -1,1 0,0 0,0 -1))"),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    let preparation =
        super::super::CoveragePreparation::capture(batches, Space::planar(frame)).unwrap();
    let retained = preparation
        .try_admit_originals(&mut ExpansionBudget::for_input(
            "coverage",
            "endpoint recipes",
        ))
        .unwrap()
        .unwrap();
    assert_complete_unit_equator(&retained);
    // Original endpoints may be reused only for the same interval and
    // fraction. Mutating an issued event must not change the cached recipe.
    let samples = retained.interfaces.samples();
    for (index, (_, original)) in retained.interfaces.shared_intervals().enumerate() {
        for fraction in [0.0, 0.5, 1.0] {
            let fraction = ExactRational::from_f64(fraction);
            let expected = original.sample(&fraction).unwrap();
            let mut issued = samples.original_sample(index, &fraction).unwrap();
            issued.carrier.clear();
            issued.carrier_originals.clear();
            issued.foreign.clear();
            let actual = samples.sample(index, &fraction).unwrap();
            for side in [
                super::super::relation::PairSide::Carrier,
                super::super::relation::PairSide::Foreign,
            ] {
                assert_eq!(
                    actual.original_locations(side).collect::<Vec<_>>(),
                    expected.original_locations(side).collect::<Vec<_>>()
                );
            }
        }
    }
}

#[rstest::rstest]
#[case::spherical_first(false)]
#[case::chart_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual held native LAEA maps")]
fn original_equator_reaches_one_grid_through_a_common_native_map(#[case] reverse: bool) {
    use crate::geometry::Coordinates as _;
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let mut batches = [
        (
            GeometryModel::Spherical,
            "POLYGON Z ((0 0 2,1 0 3,1 1 5,0 1 7,0 0 2))",
        ),
        (
            GeometryModel::Chart,
            "POLYGON Z ((0 -1 11,1 -1 13,1 0 17,0 0 23,0 -1 11))",
        ),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=laea +lat_0=10 +lon_0=10 +datum=WGS84 +units=m +type=crs",
    )));
    let chart = Space::new(frame, GeometryModel::Chart).unwrap();
    let operation = SpaceCoordinateTransform::new(
        &chart,
        target.clone(),
        crate::crs::TransformOptions::default(),
    )
    .unwrap();
    let points = operation
        .with_request(|coordinates| {
            [(0.0, -1.0), (1.0, -1.0), (0.0, 1.0), (1.0, 1.0), (0.5, 0.0)]
                .into_iter()
                .map(|(x, y)| coordinates.map_sample_xy(crate::geometry::Point::new_raw_xy(x, y)))
                .collect::<Result<Vec<_>>>()
        })
        .unwrap();
    let min_x = points
        .iter()
        .map(|point| point.x)
        .fold(f64::INFINITY, f64::min)
        - 1000.0;
    let max_x = points
        .iter()
        .map(|point| point.x)
        .fold(f64::NEG_INFINITY, f64::max)
        + 1000.0;
    let min_y = points
        .iter()
        .map(|point| point.y)
        .fold(f64::INFINITY, f64::min)
        - 1000.0;
    let max_y = points
        .iter()
        .map(|point| point.y)
        .fold(f64::NEG_INFINITY, f64::max)
        + 1000.0;
    let middle = points[4].x;
    let windows = [
        ([-1_500_000.0, -1_500_000.0, -500_000.0, -500_000.0], false),
        ([min_x, min_y, middle, max_y], true),
        ([middle, min_y, max_x, max_y], true),
    ];
    let preparation = super::super::CoveragePreparation::capture(batches, target).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "mapped original equatorial border");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("the original hemispheres share one complete equator");
    assert_complete_unit_equator(&retained);
    drop(preparation);

    for (bounds, bounded) in windows {
        let requested = if bounded {
            RequestedImage::Bounded(
                vec![crate::geometry::Bounds::new_raw(
                    bounds[0], bounds[1], bounds[2], bounds[3],
                )]
                .into_boxed_slice(),
            )
        } else {
            RequestedImage::Whole
        };
        for extent in [256, 128, 256] {
            let grid = TileGrid::custom(bounds, extent).unwrap();
            let output = retained
                .with_grid_attempt(
                    &grid,
                    &requested,
                    &ExactRational::zero(),
                    true,
                    true,
                    |attempt| {
                        let JointTileAttempt::Finished(output) = attempt else {
                            panic!("the common mapped equator must produce one shared drawing");
                        };
                        Ok(output)
                    },
                )
                .unwrap();
            assert_eq!(output.len(), 2);
            assert!(
                output
                    .iter()
                    .all(|(shape, _)| shape.as_ref().is_some_and(|shape| shape.area() > 0.0))
            );
            let edges = output
                .iter()
                .map(|(shape, _)| {
                    let Some(Shape::Polygon(polygon)) = shape else {
                        panic!("each original hemisphere retains one connected polygon");
                    };
                    let points = polygon
                        .shell()
                        .unwrap()
                        .coords()
                        .iter_coords()
                        .map(|point| {
                            [point.x, point.y]
                                .map(|value| if value == 0.0 { 0 } else { value.to_bits() })
                        })
                        .collect::<Vec<_>>();
                    points.array_windows::<2>().copied().collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            assert!(
                edges[0]
                    .iter()
                    .any(|&[a, b]| a != b && edges[1].contains(&[b, a])),
                "the two published recipients must reuse an oppositely directed grid edge"
            );
        }
    }
}

#[rstest::rstest]
#[case::spherical_first(false)]
#[case::chart_first(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical source queries")]
fn equator_crossing_meridian_keeps_native_and_angular_clocks(#[case] reverse: bool) {
    use super::super::relation::PairSide;
    use crate::geometry::space::GeometryModel;
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let mut batches = [
        (
            GeometryModel::Spherical,
            "POLYGON((0 -20,1 -20,1 20,0 20,0 -20))",
        ),
        (
            GeometryModel::Chart,
            "POLYGON((1 -20,2 -20,2 20,1 20,1 -20))",
        ),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(wkt).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let preparation =
        super::super::CoveragePreparation::capture(batches, Space::planar(frame)).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "equator-crossing original meridian");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("the equator crossing preserves original contributors");
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    // This ordinary 40-degree meridian does not require source
    // conditioning. Verify the two genuine clocks at a nonmidpoint
    // station; the low-level conditioned-arc tests cover actual splits.
    let (_, carrier) = retained.interfaces.shared_intervals().next().unwrap();
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let station = carrier.sample(&third).unwrap();
    let native_parameter = |side| {
        station
            .original_locations(side)
            .find_map(|address| {
                if let OriginalGeometryLocation::NativeSpan { parameter, .. } = address {
                    Some(parameter)
                } else {
                    None
                }
            })
            .expect("each original retains its own native clock")
    };
    assert_ne!(
        native_parameter(PairSide::Carrier),
        native_parameter(PairSide::Foreign)
    );
    drop(preparation);
    let grid = TileGrid::custom([0.0, -20.0, 2.0, 20.0], 256).unwrap();
    let output = retained
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let JointTileAttempt::Finished(rows) = attempt else {
                    panic!("both source clocks and host associations must finish together");
                };
                Ok(rows)
            },
        )
        .unwrap();
    let left = output[usize::from(reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    let right = output[usize::from(!reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    assert_eq!([left.maxx(), right.minx()], [128.0; 2]);
    assert!(
        output
            .iter()
            .all(|(shape, _)| shape.as_ref().unwrap().area() > 0.0)
    );
}

#[rstest::rstest]
#[case::west("west", "north", false)]
#[case::west_reversed("west", "north", true)]
#[case::south("east", "south", false)]
#[case::south_reversed("east", "south", true)]
#[case::west_and_south("west", "south", false)]
#[case::west_and_south_reversed("west", "south", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original basis/CRS queries")]
fn reflected_original_contact_bases_compose_with_the_actual_mixed_frame(
    #[case] longitude: &str,
    #[case] latitude: &str,
    #[case] reverse: bool,
) {
    use crate::geometry::space::GeometryModel;
    let frame = Frame::Crs(
        format!(
            "GEOGCRS[\"Declared axes\",DATUM[\"World Geodetic System 1984\",\
             ELLIPSOID[\"WGS 84\",6378137,298.257223563]],\
             PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],\
             CS[ellipsoidal,2],AXIS[\"longitude\",{longitude},ORDER[1],\
             ANGLEUNIT[\"degree\",0.017453292519943295]],\
             AXIS[\"latitude\",{latitude},ORDER[2],\
             ANGLEUNIT[\"degree\",0.017453292519943295]]]"
        )
        .into(),
    );
    let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let target = Space::planar(frame);
    let operation =
        SpaceCoordinateTransform::new(&chart, target.clone(), TransformOptions::default()).unwrap();
    let crate::geometry::TopologyDomain::Chart(geographic) = operation.source_domain() else {
        panic!("the actual held operation retains the declared geographic frame");
    };
    assert_eq!(
        geographic.orientation().longitude_east(),
        longitude == "east"
    );
    assert_eq!(
        geographic.orientation().latitude_north(),
        latitude == "north"
    );
    let native_basis_reversed = (longitude == "west") != (latitude == "south");
    let mut batches = [
        (spherical, [0.0, 0.0, 1.0, 30.0]),
        (chart, [1.0, 0.0, 2.0, 30.0]),
    ]
    .into_iter()
    .map(|(space, bounds)| CoverageBatch {
        rows: rows(
            vec![
                geographic_bounds_to_shape(
                    crate::geometry::Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3]),
                    geographic,
                )
                .unwrap(),
            ],
            &[],
        ),
        space,
    })
    .collect::<Vec<_>>();
    if reverse {
        batches.reverse();
    }
    let preparation = super::super::CoveragePreparation::capture(batches, target).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "reflected original contacts");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("native basis reversal cannot remove an otherwise qualified shared meridian");
    assert_eq!(retained.interfaces.contact_rotations().count(), 4);
    for (_, groups, _, rotation) in retained.interfaces.contact_rotations() {
        for (side, group) in groups.into_iter().enumerate() {
            assert_eq!(
                rotation.native_reversed[side],
                matches!(
                    retained.originals.groups[group].source,
                    crate::geometry::OriginalSource::Spherical(_)
                ) && native_basis_reversed
            );
        }
    }
    drop(preparation);
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap();
    let output = retained
        .with_grid_attempt(
            &grid,
            &RequestedImage::Whole,
            &ExactRational::zero(),
            true,
            true,
            |attempt| {
                let output = match attempt {
                    JointTileAttempt::Finished(output) => output,
                    pending @ (JointTileAttempt::NeedsProjection(_)
                    | JointTileAttempt::NeedsConstruction(_)
                    | JointTileAttempt::SourceFeedback { .. }
                    | JointTileAttempt::IncidenceFeedback(_)
                    | JointTileAttempt::NeedsHosts { .. }
                    | JointTileAttempt::NeedsInterfaces { .. }
                    | JointTileAttempt::NeedsBackground(_)) => panic!(
                        "the actual reflected contact, rotation and native hosts must all admit; \
                             pending {}",
                        pending_reason(&pending)
                    ),
                };
                Ok(output)
            },
        )
        .unwrap();
    assert_eq!(output.len(), 2);
    let left = output[usize::from(reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    let right = output[usize::from(!reverse)]
        .0
        .as_ref()
        .unwrap()
        .bounds()
        .unwrap();
    assert_eq!([left.maxx(), right.minx()], [128.0; 2]);
    assert!(
        output
            .iter()
            .all(|(shape, _)| shape.as_ref().unwrap().area() > 0.0)
    );
}

#[rstest::rstest]
#[case::both_finite(None)]
#[case::spherical_field_overflow(Some(0))]
#[case::chart_field_overflow(Some(1))]
#[cfg_attr(miri, ignore = "Miri cannot execute native original field conversion")]
fn shared_original_grid_requires_each_participants_height(#[case] overflow: Option<usize>) {
    use crate::geometry::space::GeometryModel;

    let source_frame = Frame::Crs(crs_arc_static(
        "+proj=longlat +datum=WGS84 +vunits=km +type=crs",
    ));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=longlat +datum=WGS84 +vunits=m +type=crs",
    )));
    let batches = [
        (GeometryModel::Spherical, 0.0, 1.0),
        (GeometryModel::Chart, 1.0, 2.0),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, (model, west, east))| {
        let z = if overflow == Some(index) {
            "1e308"
        } else {
            "11"
        };
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(&format!(
                        "POLYGON Z (({west} 0 {z},{east} 0 {z},{east} 30 {z},\
                         {west} 30 {z},{west} 0 {z}))",
                    ))
                    .unwrap(),
                ],
                &[],
            )
            .with_directed_regions(),
            space: Space::new(source_frame.clone(), model).unwrap(),
        }
    })
    .collect();
    let preparation = super::super::CoveragePreparation::capture(batches, target).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "independent original fields");
    let retained = preparation
        .try_admit_originals(&mut work)
        .unwrap()
        .expect("height values do not change original geometric adjacency");
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap();
    let result = retained.with_grid_attempt(
        &grid,
        &RequestedImage::Whole,
        &ExactRational::zero(),
        true,
        true,
        |attempt| {
            let JointTileAttempt::Finished(rows) = attempt else {
                panic!("finite independent fields must finish on one shared grid");
            };
            Ok(rows)
        },
    );
    if overflow.is_some() {
        let error =
            result.expect_err("each visible original height must execute before aggregation");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
    } else {
        let rows = result.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|(shape, _)| {
            shape
                .as_ref()
                .is_some_and(|shape| shape.axes() == CoordinateAxes::XY)
        }));
    }
}

#[rstest::rstest]
#[case::spherical_carrier(0, 1)]
#[case::chart_carrier(1, 0)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn chart_and_spherical_meridian_stations_settle_on_the_same_held_images(
    #[case] carrier_index: usize,
    #[case] foreign_index: usize,
) {
    use super::super::super::RegionSource as _;
    use super::super::shared::{
        CarrierInterval, ObservedSharedInterval, OriginalRootInterval, SharedInterval, qualify,
    };
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::OriginalSource;
    use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
    use crate::geometry::space::GeometryModel;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let target = Space::planar(frame);
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt("POLYGON Z ((0 0 1,1 0 2,1 30 3,0 30 4,0 0 1))")
                            .unwrap(),
                    ],
                    &[],
                )
                .with_directed_regions(),
                space: spherical,
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt("POLYGON Z ((1 0 10,2 0 20,2 30 30,1 30 40,1 0 10))")
                            .unwrap(),
                    ],
                    &[],
                )
                .with_directed_regions(),
                space: chart,
            },
        ],
        target,
    )
    .unwrap();
    let carrier = &captured.groups[carrier_index];
    let foreign = &captured.groups[foreign_index];
    let meridian = |group: &super::super::input::CoverageGroup| {
        group
            .geometry
            .interfaces
            .iter()
            .find(|interface| {
                [ExactRational::zero(), ExactRational::one()]
                    .iter()
                    .all(|parameter| {
                        group.sample_geometry(interface.span, parameter).unwrap()[0]
                            == ExactRational::one()
                    })
            })
            .expect("the original polygon has a whole shared meridian")
            .span
    };
    let carrier_span = meridian(carrier);
    let foreign_span = meridian(foreign);
    let qualify_direction = |carrier: &super::super::input::CoverageGroup,
                             foreign: &super::super::input::CoverageGroup,
                             carrier_span: usize,
                             foreign_span: usize|
     -> (RootId, super::super::shared::RetainedSharedInterval) {
        let dart = u32::try_from(foreign_span).unwrap().wrapping_mul(2);
        let intervals = match &foreign.source {
            OriginalSource::Chart(source) => source.source_intervals(dart),
            OriginalSource::Spherical(source) => source.source_intervals(dart),
            OriginalSource::Planar(_) => unreachable!("the foreign source is angular"),
        };
        let (root, _) = intervals
            .unwrap()
            .into_iter()
            .next()
            .expect("the shared native span retains its original root");
        let points = match foreign.source.catalog().source_root(root).unwrap() {
            RootSourceData::ChartEdge { points, .. }
            | RootSourceData::SphericalEdge { points, .. } => points,
            RootSourceData::Point(_) | RootSourceData::PlanarEdge(_) => {
                panic!("the shared root retains its angular curve");
            },
        };
        let first = carrier
            .sample_geometry(carrier_span, &ExactRational::zero())
            .unwrap();
        let parameters = if first[1] == ExactRational::from_f64(points[0].y) {
            [ExactRational::zero(), ExactRational::one()]
        } else {
            assert_eq!(first[1], ExactRational::from_f64(points[1].y));
            [ExactRational::one(), ExactRational::zero()]
        };
        let observed = ObservedSharedInterval {
            carriers: vec![CarrierInterval {
                span: carrier_span,
                parameters: [ExactRational::zero(), ExactRational::one()],
            }],
            foreign: vec![OriginalRootInterval { root, parameters }],
            foreign_native: Vec::new(),
        };
        let operation = SpaceCoordinateTransform::new(
            &foreign.space,
            carrier.space.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        let shared = operation
            .with_request(|coordinates| {
                let SharedInterval::Meridian(interval) =
                    qualify(observed.clone(), carrier, foreign, coordinates)?
                else {
                    panic!("the two complete source meridians have one original locus");
                };
                Ok(super::super::shared::RetainedSharedInterval::Meridian(
                    interval,
                ))
            })
            .unwrap();
        (root, shared)
    };
    let (root, shared) = qualify_direction(carrier, foreign, carrier_span, foreign_span);
    let (_, reverse) = qualify_direction(foreign, carrier, foreign_span, carrier_span);
    let pair = |shared| super::super::interfaces::OriginalPairRelations {
        contacts: Vec::new(),
        shared: vec![shared],
        hosts: Vec::new(),
        rotations: Vec::new(),
    };
    let directory = super::super::interface_cuts::OriginalInterfaceDirectory::new(&captured, vec![
        ([carrier_index, foreign_index], pair(shared)),
        ([foreign_index, carrier_index], pair(reverse)),
    ])
    .unwrap();
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap();
    captured
            .with_grid_stages(&grid, &RequestedImage::Whole, |initial| {
                let mut stages = match initial {
                    JointSourceSampling::Synchronized(stages) => stages,
                    JointSourceSampling::NeedsProjection(pending)
                    | JointSourceSampling::NeedsConstruction(pending) => pending.stages,
                };
                let source = stages.groups.remove(foreign_index);
                let (source, admission) =
                    source.insert(stages.budgets, &[OriginalGeometryLocation::Root {
                        root,
                        parameter: ExactRational::from_f64(0.25),
                    }])?;
                assert!(matches!(
                    admission,
                    SourceCutAdmission::Admitted(progress) if progress.advanced()
                ));
                stages.groups.insert(foreign_index, source);
                let mut samples = directory.samples();
                let JointSourceSampling::Synchronized(stages) =
                    stages.synchronize_source_samples(&mut samples)?
                else {
                    panic!("the actual source samplers must synchronize their meridian station");
                };
                let counts = [0, 1].map(|index| samples.shared_events(index).unwrap().len());
                assert!(
                    counts.into_iter().all(|count| count > 2),
                    "the non-endpoint source station must reach both directed relationships"
                );
                let JointSourceSampling::Synchronized(stages) =
                    stages.synchronize_source_samples(&mut samples)?
                else {
                    panic!("a settled station union must remain admitted");
                };
                assert_eq!(
                    [0, 1].map(|index| samples.shared_events(index).unwrap().len()),
                    counts,
                    "the reciprocal station union must settle on the same held sources"
                );
                let originals = stages.groups[carrier_index].original_samples()?;
                assert!(
                    originals.locations.iter().any(|location| match location {
                        OriginalGeometryLocation::CoordinateCircleWall { span, .. }
                            if matches!(carrier.source, OriginalSource::Spherical(_)) =>
                            *span == carrier_span,
                        OriginalGeometryLocation::NativeSpan { span, parameter }
                            if matches!(carrier.source, OriginalSource::Chart(_)) =>
                            *span == carrier_span && !parameter.is_zero() && !parameter.is_one(),
                        OriginalGeometryLocation::NativeSpan { .. } | OriginalGeometryLocation::Root { .. } | OriginalGeometryLocation::CoordinateCircleWall { .. } => false,
                    }),
                    "the peer native sampler must retain the actual interior station"
                );
                if let Some(OriginalGeometryLocation::CoordinateCircleWall { span, coordinates }) =
                    originals.locations.iter().find(|location| matches!(location,
                        OriginalGeometryLocation::CoordinateCircleWall { span, .. } if *span == carrier_span))
                {
                    let readbacks = stages.original_readbacks();
                    let wall = OriginalGeometryLocation::CoordinateCircleWall {
                        span: *span,
                        coordinates: coordinates.clone(),
                    };
                    let origin = OriginalGeometryLocation::Root {
                        root,
                        parameter: ExactRational::from_f64(0.25),
                    };
                    let recipient = readbacks[carrier_index].original_observations(&wall)?;
                    let authored = readbacks[foreign_index].original_observations(&origin)?;
                    assert_eq!(recipient.ports.len(), 1);
                    assert_eq!(authored.ports.len(), 1);
                    assert_eq!(recipient.ports[0].1.tile_coordinates(), authored.ports[0].1.tile_coordinates());
                    let wrong = OriginalGeometryLocation::CoordinateCircleWall {
                        span: *span,
                        coordinates: Box::new([coordinates[0].try_add(&ExactRational::one())?, coordinates[1].clone()]),
                    };
                    let observed = stages.original_readbacks()[carrier_index].original_observations(&wrong)?;
                    assert!(matches!(observed.correspondence,
                        super::super::super::source_location::OriginalSampleProjection::Unresolved));
                    assert!(observed.ports.is_empty(), "wrong-longitude attachment has no eligible source occurrence");
                }
                let nomination = stages.construction_candidate(&samples)?;
                assert!(!nomination.has_unresolved());
                assert!(!nomination.has_changes(), "these meridian pins already agree before construction");
                drop(nomination);
                let JointPointConstruction::SourceChecked(checked) =
                    stages.check_point_construction(samples)?
                else {
                    panic!("the nominated assignment must pass the actual source signatures");
                };
                let JointDrawingConstruction::IncidenceChecked(drawing) =
                    checked.rebuild_incidence()?
                else {
                    panic!("the nominated assignment must form one mixed drawing");
                };
                let refinements = drawing.source.relationship_refinements(
                    [super::super::rendering::RenderRelationship::SharedInterval(
                        0,
                    )],
                    &drawing.inputs,
                )?;
                for group in 0..2 {
                    assert!(
                        refinements.iter().any(|request| request.group == group),
                        "a shared-interface correction retains each actual source sampler"
                    );
                }
                for request in &refinements {
                    assert_eq!(request.near.parameter, ExactRational::from_f64(0.5));
                    assert!(
                        drawing.inputs.edges.iter().flatten().any(|use_| {
                            use_.group == request.group
                                && use_.interval.span == request.interval.span
                                && use_.interval.samples.each_ref().map(|sample| sample.port)
                                    == request
                                        .interval
                                        .samples
                                        .each_ref()
                                        .map(|sample| sample.port)
                        }),
                        "the hint must retain a real current interval from this drawing"
                    );
                }
                let CheckedGridFinish::Finished(rows) =
                    drawing.finish_bounded(&ExactRational::zero(), true, true)?
                else {
                    panic!("the same-held identity meridian must finish on one common grid");
                };
                assert_eq!(rows.len(), 2);
                assert!(rows.iter().all(|(shape, _)| {
                    shape
                        .as_ref()
                        .is_some_and(|shape| shape.axes() == CoordinateAxes::XY)
                }));
                let left = rows[0].0.as_ref().unwrap().bounds().unwrap();
                let right = rows[1].0.as_ref().unwrap().bounds().unwrap();
                assert_eq!([left.maxx(), right.minx()], [128.0, 128.0]);
                Ok(())
            })
            .unwrap();
}

#[rstest::rstest]
#[case::finite_height("11", false)]
#[case::overflowing_second_height("1e308", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-Z conversion")]
fn checked_joint_grid_finishes_each_visible_original_field(
    #[case] height: &str,
    #[case] overflow: bool,
) {
    use super::super::admission::OriginalCoverageComparisons;

    let source = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=longlat +datum=WGS84 +vunits=km +type=crs",
    )));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let captured = CapturedCoverage::capture(
        vec![CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt("POLYGON Z ((0 0 11,1 0 11,1 1 11,0 1 11,0 0 11))")
                        .unwrap(),
                    crate::io::parse_wkt(&format!(
                        "POLYGON Z ((2 0 {height},3 0 {height},3 1 {height},\
                             2 1 {height},2 0 {height}))"
                    ))
                    .unwrap(),
                ],
                &[],
            ),
            space: source,
        }],
        target,
    )
    .unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "original interface");
    let interfaces = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("one valid original group needs no cross-group comparison");
    let grid = TileGrid::custom([-10000.0, -10000.0, 400_000.0, 200_000.0], 256).unwrap();
    let result = interfaces.with_grid_attempt(
        &grid,
        &RequestedImage::Whole,
        &ExactRational::zero(),
        true,
        true,
        |attempt| {
            let JointTileAttempt::Finished(rows) = attempt else {
                panic!("the checked source is bounded and has no cross-group obligations");
            };
            Ok(rows)
        },
    );
    if overflow {
        let error = result.expect_err("the second visible original height must execute");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
    } else {
        let rows = result.unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|(shape, _)| shape.is_some()));
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native source restriction and requests"
)]
fn a_valid_polygon_restricted_to_a_point_keeps_pair_contacts_hosts_and_render_intent() {
    use std::ops::ControlFlow;

    use super::super::admission::OriginalCoverageComparisons;
    use super::super::comparison::{PairNative, PairProposal};
    use super::super::interfaces::OriginalHostFaces;
    use super::super::neighborhoods::CarrierNeighborhoods;
    use super::super::position::ProjectionImage;
    use super::super::projection::{self, ComparisonProjection, NativeInputGeometry};
    use crate::geometry::space_conversion::cartesian::WorldPosition;
    use crate::geometry::space_conversion::regions::{PreparedRegion, SpanSampling};

    let crs = crs_arc_static("EPSG:3857");
    let target = Space::planar(Frame::Crs(crs.clone()));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON ZM((0 0 11 1,1 0 13 2,1 1 17 3,0 1 19 4,0 0 11 1))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: target.clone(),
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON ZM((1 1 23 5,2 1 29 6,2 2 31 7,1 2 37 8,1 1 23 5))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    let carrier = &captured.groups[0];
    let foreign = &captured.groups[1];
    let comparison =
        ComparisonProjection::new_cartesian(foreign, &carrier.space, &captured.runtime).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "residual point");
    let mut neighborhoods = CarrierNeighborhoods::new(carrier);
    comparison.coordinates().with_request(|coordinates| {
            coordinates.with_stable_selection(|| {
                let context = SourceArcContext::<GeodesicMetric>::cartesian();
                let precision = foreign.render.precision()?;
                let selected = super::super::super::select_window_sources(
                    foreign.source.clone(),
                    &[crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0)],
                    CoordinateAxes::XYZM,
                    coordinates,
                    &context,
                    precision,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let prepared: ProjectionImage<'_, '_, WorldPosition> = ProjectionImage::prepare(
                    selected, &context, precision, &RequestedImage::Whole, &mut work,
                )?;
                let PreparedRegion::PlanarWindow(plan) = &prepared.region else {
                    panic!("this control must exercise the explicit WindowSource owner");
                };
                assert_eq!(plan.assignment.layout.points.len(), 1);
                let before = (plan.assignment.image.points().len(), plan.assignment.image.request_rows().len(), work.used());
                let chords = projection::chords(&prepared.region, coordinates)?;
                assert!(chords.iter().all(|chord| chord.sampling == SpanSampling::Guard),
                    "no current original-bearing span represents the residual point");
                let sites = projection::sites(&prepared.region, &foreign.source, coordinates)?;
                assert!(!sites.is_empty(), "the genuine source point has a native comparison input");
                assert!(sites.iter().all(|site| site.complete() && !site.originals.is_empty()));
                let expected = [ExactRational::one(), ExactRational::one()];
                for site in &sites {
                    let point = match &site.geometry {
                        NativeInputGeometry::Exact(points)
                        | NativeInputGeometry::Conditioned { exact: points, .. } => &points[0],
                        NativeInputGeometry::RationalObserved(_) | NativeInputGeometry::Observed(_) => panic!("the actual Cartesian identity retains exact point geometry"),
                    };
                    assert_eq!(point, &expected);
                }
                assert_eq!(before,
                    (plan.assignment.image.points().len(), plan.assignment.image.request_rows().len(), work.used()),
                    "point input collection reuses its existing observations and requests");
                comparison.reconstruct_pair(
                    carrier, prepared, coordinates, &RequestedImage::Whole,
                    &mut work, &mut neighborhoods,
                    &mut |proposal: PairProposal<'_, '_, '_, '_, WorldPosition>, _, _| {
                        assert!(!proposal.sites.is_empty());
                        let PairNative::Observed {
                            drawing, contacts, ..
                        } = &proposal.native else {
                            panic!("the exact residual point needs no fabricated curve refinement");
                        };
                        assert!(!contacts.is_empty(),
                            "the carrier corner receives the genuine foreign point contact");
                        let hosts = drawing.foreign_hosts(carrier)?
                            .expect("the native point has a complete carrier-face transport");
                        assert!(hosts.iter().any(|germ| {
                            matches!(&germ.faces, OriginalHostFaces::Point(faces) if !faces.is_empty())
                        }), "the point has a genuine original-carrier host germ");
                        Ok(ControlFlow::Break(()))
                    },
                )
            })
        }).unwrap();
    // The restricted point establishes its own contact and host only.
    // The persistent directory must come from the complete original pair,
    // including the original foreign polygon's departures.
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut ExpansionBudget::for_input(
            "coverage",
            "complete original point contact",
        ))
        .unwrap()
        .expect("the complete original point contact must admit");
    let directory = &retained.interfaces;
    let grid = TileGrid::custom([0.0, 0.0, 2.0, 2.0], 256).unwrap();
    captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
            let JointSourceSampling::Synchronized(stages) = stages else {
                panic!("the original Cartesian tile stages must initially admit");
            };
            let snapshot = |stages: &JointTileStages<'_, '_, '_, '_>| {
                let points = stages
                    .groups
                    .iter()
                    .map(|group| {
                        let image = match &group.stage {
                            PreparedTileRegion::Planar(plan) => &plan.assignment.image,
                            PreparedTileRegion::PlanarView(plan) => &plan.assignment.image,
                            PreparedTileRegion::PlanarWindow(plan) => &plan.assignment.image,
                            PreparedTileRegion::ChartWindow(plan) => &plan.assignment.image,
                            PreparedTileRegion::SphericalWindow(plan) => &plan.assignment.image,
                            PreparedTileRegion::PlanarQuotient(plan) => &plan.assignment.image,
                            PreparedTileRegion::Chart(plan) => &plan.assignment.image,
                            PreparedTileRegion::ChartCut(plan) => &plan.assignment.image,
                            PreparedTileRegion::Spherical(plan) => &plan.assignment.image,
                            PreparedTileRegion::SphericalAtlas(plan) => &plan.assignment.image,
                        };
                        (
                            group.stage.coordinate_positions().len(),
                            image.request_rows().len(),
                            image
                                .request_rows()
                                .iter()
                                .map(|row| row.requests.len())
                                .sum::<usize>(),
                            group.stage.coordinate_identities().to_vec(),
                        )
                    })
                    .collect::<Vec<_>>();
                let used = stages
                    .budgets
                    .iter()
                    .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                    .collect::<Vec<_>>();
                (points, used)
            };
            let mut samples = directory.samples();
            let addresses = samples.addresses(1)?;
            let before = snapshot(&stages);
            let JointSourceSampling::Synchronized(stages) =
                stages.synchronize_source_samples(&mut samples)?
            else {
                panic!("genuine original point attachment must resolve on the fresh render view")
            };
            assert_eq!(
                snapshot(&stages),
                before,
                "existing-port attachment adds no observation, physical request row or sample debit"
            );
            let readback = stages.groups[1].stage.original_samples(&foreign.source)?;
            assert!(
                addresses
                    .iter()
                    .all(|address| readback.locations.contains(address))
            );
            assert!(
                readback.unresolved_locations.is_empty() && readback.unresolved_roots.is_empty(),
                "every actual Cartesian original use is transported, without synthetic alias debt"
            );
            let JointSourceSampling::Synchronized(stages) =
                stages.synchronize_source_samples(&mut samples)?
            else {
                panic!("retained point intent is idempotent")
            };
            assert_eq!(snapshot(&stages), before);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native source admission and requests"
)]
fn mixed_render_hosts_reject_the_other_original_hole_without_inventing_overlap() {
    use std::ops::ControlFlow;

    use super::super::interfaces::OriginalHostFaces;
    use super::super::projection::ComparisonProjection;

    let crs = crs_arc_static("EPSG:3857");
    let target = Space::planar(Frame::Crs(crs.clone()));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON((0 0,20 0,20 10,0 10,0 0),\
                     (1 1,8 1,8 8,1 8,1 1),(11 1,18 1,18 8,11 8,11 1))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: target.clone(),
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "MULTIPOLYGON(((2 2,3 2,3 3,2 3,2 2)),\
                     ((12 2,13 2,13 3,12 3,12 2)))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    let comparison = ComparisonProjection::new_cartesian(
        &captured.groups[1],
        &captured.groups[0].space,
        &captured.runtime,
    )
    .unwrap();
    let retained = || {
        comparison
            .with_pair(
                &captured.groups[0],
                &mut ExpansionBudget::for_input("coverage", "host correspondence"),
                |proposal, _, _| {
                    Ok(ControlFlow::Break(
                        proposal.retain_exact_relations()?.unwrap(),
                    ))
                },
            )
            .unwrap()
    };
    let mut changed = retained();
    let first = changed
        .hosts
        .iter()
        .position(|germ| matches!(&germ.faces, OriginalHostFaces::Sides([a, b]) if a == b))
        .unwrap();
    let OriginalHostFaces::Sides([first_face, _]) = &changed.hosts[first].faces else {
        unreachable!()
    };
    let first_face = *first_face;
    let other = changed.hosts.iter().position(|germ| {
            matches!(&germ.faces, OriginalHostFaces::Sides([a, b]) if a == b && *a != first_face)
        }).expect("the two holes have different connected original faces");
    changed.hosts[first].faces = changed.hosts[other].faces.clone();
    let grid = TileGrid::custom([-1.0, -1.0, 21.0, 11.0], 256).unwrap();
    for (relations, expected) in [(retained(), true), (changed, false)] {
        let directory = super::super::interface_cuts::OriginalInterfaceDirectory::new(
            &captured,
            vec![([0, 1], relations)],
        )
        .unwrap();
        captured
            .with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
                let JointSourceSampling::Synchronized(stages) = stages else {
                    panic!("the original Cartesian tile stages must initially admit");
                };
                let samples = directory.samples();
                let JointPointConstruction::SourceChecked(checked) =
                    stages.check_point_construction(samples)?
                else {
                    panic!("actual identity render preserves each source signature")
                };
                let JointDrawingConstruction::IncidenceChecked(drawing) =
                    checked.rebuild_incidence()?
                else {
                    panic!("separated polygons have their known original incidence")
                };
                let host = drawing.check_hosts()?;
                if expected {
                    assert!(matches!(host, RenderHostCheck::Consistent));
                } else {
                    assert!(
                        matches!(host, RenderHostCheck::Conflict { .. }),
                        "a different unoccupied hole is a different original host"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
fn two_original_stages_share_the_conditioned_171_pixel_interface() {
    let crs = crs_arc_static("EPSG:3857");
    let target = Space::planar(Frame::Crs(crs.clone()));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON((1000000000000000 -2000000000000000,\
                             1000000000000001 1000000000000000,\
                             1000000000000002 -2000000000000000,\
                             1000000000000000 -2000000000000000))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: target.clone(),
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON((1000000000000000 -2000000000000000,\
                             999999999999999 1000000000000000,\
                             1000000000000001 1000000000000000,\
                             1000000000000000 -2000000000000000))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                // The static CRS is equal, but the complete original Spaces
                // differ and must retain distinct original constructions.
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    assert_eq!(captured.groups.len(), 2);
    let grid = TileGrid::custom([1e15, -1.0, 1e15 + 1.0, 1.0], 256).unwrap();
    let output = captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
            let JointSourceSampling::Synchronized(stages) = stages else {
                panic!("the original tile stages must initially admit");
            };
            stages
                .finish_bounded(&ExactRational::zero(), true, true)
                .map(bounded_rows)
        })
        .unwrap()
        .expect("both actual original member views are bounded");
    assert_eq!(output.len(), 2);
    for ((shape, collapsed), [lower, upper]) in output.iter().zip([[171.0, 256.0], [0.0, 171.0]]) {
        assert!(!collapsed);
        let Some(Shape::Polygon(polygon)) = shape else {
            panic!("each original triangle retains one clipped areal component");
        };
        let points = polygon
            .shell()
            .expect("clipped grid polygons retain a finite shell")
            .coords()
            .iter()
            .map(|point| [point.x, point.y])
            .collect::<Vec<_>>();
        assert!(
            points
                .iter()
                .all(|&[x, _]| same_coordinate(x, lower) || same_coordinate(x, upper))
        );
        assert!(points.contains(&[171.0, 0.0]));
        assert!(points.contains(&[171.0, 256.0]));
    }
}

#[rstest::rstest]
#[case::first_recipient_overflow(Some(0))]
#[case::second_recipient_overflow(Some(1))]
#[case::both_recipients_finite(None)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-Z conversion")]
fn pooled_grid_executes_each_original_recipient_field(#[case] overflow: Option<usize>) {
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let source = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=longlat +datum=WGS84 +vunits=km +type=crs",
    )));
    let polygons = [[0, 1], [2, 3]]
        .into_iter()
        .enumerate()
        .map(|(row, [left, right])| {
            let height = if overflow == Some(row) { "1e308" } else { "11" };
            crate::io::parse_wkt(&format!(
                "POLYGON Z(({left} 0 {height},{right} 0 {height},\
                     {right} 1 {height},{left} 1 {height},{left} 0 {height}))",
            ))
            .unwrap()
        })
        .collect();
    let captured = CapturedCoverage::capture(
        vec![CoverageBatch {
            rows: rows(polygons, &[]),
            space: source,
        }],
        target,
    )
    .unwrap();
    assert_eq!(captured.groups.len(), 1);
    assert_eq!(captured.groups[0].rows.len(), 2);
    let grid = TileGrid::custom([0.0, -10000.0, 400_000.0, 200_000.0], 64).unwrap();
    let result = captured.with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
        let JointSourceSampling::Synchronized(stages) = stages else {
            panic!("the original pooled tile stage must initially admit");
        };
        stages
            .finish_bounded(&ExactRational::zero(), true, true)
            .map(bounded_rows)
    });
    if overflow.is_some() {
        let error = result.expect_err("each original recipient's eligible height must execute");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
    } else {
        let rows = result.unwrap().expect("the pooled originals are bounded");
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|(shape, _)| shape.is_some()));
    }
}

#[rstest::rstest]
#[case::finite_height_second("11", false, false)]
#[case::finite_height_first("11", false, true)]
#[case::second_participant_height_overflow("1e308", true, false)]
#[case::first_participant_height_overflow("1e308", true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-Z conversion")]
fn joint_grid_returns_rows_only_after_each_original_stage_finishes_fields(
    #[case] height: &str,
    #[case] overflow: bool,
    #[case] reverse: bool,
) {
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let mut batches = vec![
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt("POLYGON((0 0,100000 0,100000 100000,0 100000,0 0))")
                        .unwrap(),
                    Shape::typed_empty(GeometryKind::Point, CoordinateAxes::XY),
                    Shape::typed_empty(GeometryKind::MultiPolygon, CoordinateAxes::XYZM),
                ],
                &[1],
            ),
            space: target.clone(),
        },
        CoverageBatch {
            rows: rows(
                vec![
                    crate::io::parse_wkt(&format!(
                        "POLYGON Z((2 0 {height},3 0 {height},3 1 {height},\
                             2 1 {height},2 0 {height}))",
                    ))
                    .unwrap(),
                ],
                &[],
            ),
            space: Space::planar(Frame::Crs(crs_arc_static(
                "+proj=longlat +datum=WGS84 +vunits=km +type=crs",
            ))),
        },
    ];
    if reverse {
        batches.reverse();
    }
    let captured = CapturedCoverage::capture(batches, target).unwrap();
    assert_eq!(captured.groups.len(), 2);
    assert_eq!(captured.groups[usize::from(!reverse)].rows, [if reverse {
        0
    } else {
        3
    }],);
    let grid = TileGrid::custom([0.0, -10000.0, 400_000.0, 200_000.0], 64).unwrap();
    let result = captured.with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
        let JointSourceSampling::Synchronized(stages) = stages else {
            panic!("the original tile stages must initially admit");
        };
        stages
            .finish_bounded(&ExactRational::zero(), true, true)
            .map(bounded_rows)
    });
    if overflow {
        let error = result.expect_err("every original's eligible height must execute");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
    } else {
        let rows = result.unwrap().expect("both originals are bounded");
        assert_eq!(rows.len(), 4);
        let present = if reverse {
            [true, true, false, false]
        } else {
            [true, false, false, true]
        };
        for (row, present) in rows.iter().zip(present) {
            assert_eq!(row.0.is_some(), present);
        }
        assert!(
            rows.iter()
                .filter_map(|(shape, _)| shape.as_ref())
                .all(|shape| shape.axes() == CoordinateAxes::XY)
        );
    }
}

#[rstest::rstest]
#[case::same_member_field_site(true)]
#[case::offscreen_field_linework(false)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-Z conversion")]
fn field_column_keeps_its_original_stage_after_all_groups_fill_paths(#[case] common_site: bool) {
    use super::super::super::RegionSource as _;

    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON Z((-10 0 11,0 0 1.8e305,0 1 1.8e305,\
                             -1 1 11,-1 2 11,-10 2 11,-10 0 11))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: Space::planar(Frame::Crs(crs_arc_static(
                    "+proj=longlat +datum=WGS84 +vunits=km +type=crs",
                ))),
            },
            CoverageBatch {
                rows: rows(
                    vec![
                        crate::io::parse_wkt(
                            "POLYGON Z((-900000 330000 11,-800000 330000 11,\
                             -800000 440000 11,-900000 440000 11,-900000 330000 11))",
                        )
                        .unwrap(),
                    ],
                    &[],
                ),
                space: target.clone(),
            },
        ],
        target,
    )
    .unwrap();
    // One valid original member retains area in the left view and its own
    // real x=0 boundary as a tie in the right view. Only the latter carries
    // the height that overflows this actual km-to-m operation.
    let windows = [
        crate::geometry::Bounds::new_raw(-10.5, -0.5, -2.0, 2.5),
        crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
    ];
    let grid = if common_site {
        TileGrid::custom([-1_300_000.0, -100_000.0, 900_000.0, 600_000.0], 2).unwrap()
    } else {
        TileGrid::custom([-1_200_000.0, -100_000.0, -200_000.0, 600_000.0], 16).unwrap()
    };
    let precision = ConversionPrecision::Tile(Box::new(grid.clone()));
    let operations = captured
        .groups
        .iter()
        .map(|group| group.render.coordinates.for_invocation())
        .collect::<Vec<_>>();
    let owners = operations.iter().collect::<Vec<_>>();
    let mut budgets = captured
        .features
        .iter()
        .map(|feature| match feature {
            CoverageFeature::Present { publication, .. } => {
                Some(publication.continue_for("MVT", "generated records"))
            },
            CoverageFeature::Missing => None,
        })
        .collect::<Vec<_>>();
    let mut construction = ExpansionBudget::for_input("MVT", "source correspondence");
    let requested = RequestedImage::Whole;
    let result = SpaceCoordinateTransform::with_requests(&owners, |requests| {
        let mut groups = Vec::with_capacity(2);
        for (index, (group, coordinates)) in captured.groups.iter().zip(requests).enumerate() {
            let metric = || group.render.source_metric();
            let context = SourceArcContext::<GeodesicMetric>::new(
                coordinates.source_domain(),
                Some(&metric as &_),
            );
            let mut accounts = PooledSourceAccounts::new(group);
            let selected = if index == 0 {
                super::super::super::select_window_sources(
                    group.source.clone(),
                    &windows,
                    CoordinateAxes::XYZ,
                    coordinates,
                    &context,
                    &precision,
                    FieldDemand::GridEligibility,
                    &mut construction,
                )?
            } else {
                select_region_source(
                    CoordinateAxes::XYZ,
                    group.source.clone(),
                    coordinates,
                    FieldDemand::GridEligibility,
                    &context,
                    &precision,
                    &requested,
                    &mut accounts.lend(&mut budgets),
                )?
            };
            let stage = selected.prepare_tile(
                &context,
                &precision,
                &requested,
                &mut accounts.lend(&mut budgets),
            )?;
            assert!(
                matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                "the restricted original tile member must admit",
            );
            if index == 0 {
                let PreparedTileRegion::PlanarWindow(plan) = &stage else {
                    panic!("the two source windows retain their Planar view");
                };
                assert!(
                    plan.assignment.complex.polygon_layouts().is_some(),
                    "the actual restricted view must supply its member layouts"
                );
                assert!(
                    !plan.assignment.recipients.fields.is_empty(),
                    "the source preparation retains that same active field demand"
                );
            }
            let source = TileGroup {
                group,
                request: coordinates,
                stage,
                accounts,
            };
            let (source, input) = source.collect(&mut budgets, None)?;
            let input = input.expect("the real restricted original retains bounded area");
            if index == 0 {
                assert!(!input.polygons.is_empty());
                assert!(
                    !input.eligibility.is_empty(),
                    "the right tie remains field linework for the SAME original member",
                );
            }
            groups.push(source);
        }
        JointTileStages {
            originals: &captured,
            grid: &grid,
            groups,
            background: None,
            budgets: &mut budgets,
        }
        .finish_bounded(&ExactRational::zero(), true, true)
        .map(bounded_rows)
    });
    if common_site {
        let error = result.expect_err("the retained member's actual field site must execute");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::Projection(_))
        ));
    } else {
        let rows = result
            .unwrap()
            .expect("both admitted stage views are bounded");
        assert!(rows.iter().all(|(shape, _)| shape.is_some()));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-space admission")]
fn contact_materialization_transports_selected_native_recipe_into_live_readback() {
    use super::super::contacts;
    use super::super::joint::{CarrierCuts, JointBuild, JointDrawing};
    use super::super::projection::{self, ComparisonProjection};
    use crate::geometry::OriginalSource;
    use crate::geometry::graph::CellTopology as _;

    let crs = crs_arc_static("EPSG:3857");
    let space = Space::planar(Frame::Crs(crs.clone()));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((0 0,1 0,1 3,0 3,0 0))").unwrap()],
                    &[],
                ),
                space: space.clone(),
            },
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((1 0,2 0,2 3,1 3,1 0))").unwrap()],
                    &[],
                ),
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        space,
    )
    .unwrap();
    let foreign = &captured.groups[1];
    let OriginalSource::Planar(source) = &foreign.source else {
        panic!("Cartesian originals retain the native planar construction");
    };
    let span = (0..source.span_count())
        .find(|&span| {
            let a = foreign
                .sample_geometry(span, &ExactRational::zero())
                .unwrap();
            let b = foreign
                .sample_geometry(span, &ExactRational::one())
                .unwrap();
            a[0] == ExactRational::one() && b[0] == ExactRational::one() && a[1] != b[1]
        })
        .expect("the original shared vertical carrier");
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let intent = OriginalGeometryLocation::NativeSpan {
        span,
        parameter: third,
    };
    let projection =
        ComparisonProjection::new_cartesian(foreign, &captured.groups[0].space, &captured.runtime)
            .unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "contact intent");
    let addresses = projection.with_image(
            &RequestedImage::Whole, &mut work, |prepared, coordinates, work| {
                let (prepared, admission) = projection.materialize_originals(
                    prepared, std::slice::from_ref(&intent), work,
                )?;
                assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if progress.advanced()));
                let chords = projection::chords(&prepared, coordinates)?;
                let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                    &CarrierCuts::new(&captured.groups[0]), &chords, &[], Vec::new(),
                )? else {
                    panic!("exact Cartesian contacts need no angular subdivision");
                };
                let observed = contacts::observe(
                    &captured.groups[0], foreign, &prepared, coordinates, &chords, &[], &drawing,
                )?;
                assert!(observed.refinement.is_empty());
                assert!(
                    observed.original_intents.iter().any(|point| point.originals.contains(&intent)),
                    "the shared through-site must carry the already attached native recipe"
                );
                let selected = observed.events.iter().flat_map(|event| &event.foreign)
                    .chain(&observed.original_intents)
                    .filter(|point| point.originals.contains(&intent))
                    .collect::<Vec<_>>();
                assert!(!selected.is_empty(), "the real contact locator must retain its attached NativeSpan recipe");
                assert!(observed.events.iter().flat_map(|event| &event.foreign)
                    .any(|point| point.originals.is_empty() && !point.roots.is_empty()),
                    "new root station proposals stay distinct from selected original intent");
                Ok(selected.into_iter().flat_map(OriginalPointLocations::original_locations).collect::<Vec<_>>())
            },
        ).unwrap();
    assert!(
        addresses.iter().all(|address| address == &intent),
        "no inverse-derived Root proposal may replace this transported NativeSpan"
    );
    let grid = TileGrid::custom([0.0, -1.0, 2.0, 4.0], 128).unwrap();
    captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
            let JointSourceSampling::Synchronized(mut stages) = stages else {
                panic!("the original tile stages must initially admit");
            };
            let foreign = stages.groups.remove(1);
            let (foreign, admission) = foreign.insert(stages.budgets, &addresses)?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(_)));
            let samples = foreign.original_samples()?;
            assert!(
                samples.locations.contains(&intent),
                "contact intent must survive actual live-stage insertion and source readback"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-space admission")]
fn retained_affine_interface_does_not_qualify_a_later_nonlinear_render() {
    use std::ops::ControlFlow;

    use super::super::interface_cuts::OriginalInterfaceDirectory;
    use super::super::projection::ComparisonProjection;
    use super::super::rendering::InterfaceGeometry;

    let crs = crs_arc_static("+proj=eqc +datum=WGS84 +units=m +type=crs");
    let original = Space::planar(Frame::Crs(crs.clone()));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs",
    )));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap()],
                    &[],
                ),
                space: original,
            },
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((1 0,2 0,2 1,1 1,1 0))").unwrap()],
                    &[],
                ),
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    let projection = ComparisonProjection::new_cartesian(
        &captured.groups[1],
        &captured.groups[0].space,
        &captured.runtime,
    )
    .unwrap();
    let mut proof = ExpansionBudget::for_input("coverage", "original interface");
    let relations = projection
        .with_pair(&captured.groups[0], &mut proof, |proposal, _, _| {
            Ok(ControlFlow::Break(
                proposal
                    .retain_exact_relations()?
                    .expect("identity comparison qualifies the original straight interface"),
            ))
        })
        .unwrap();
    assert!(
        !relations.shared.is_empty(),
        "the later render must examine a retained interface"
    );
    let interfaces = OriginalInterfaceDirectory::new(&captured, vec![([0, 1], relations)]).unwrap();
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 2.0], 128).unwrap();
    captured
        .with_grid_stages(&grid, &RequestedImage::Whole, |stages| {
            let JointSourceSampling::Synchronized(stages) = stages else {
                panic!("the original tile stages must initially admit");
            };
            let InterfaceGeometry::NeedsConstruction(pending) =
                stages.interface_geometry(&interfaces.samples())?
            else {
                panic!("original affine coincidence cannot supply new nonlinear render evidence");
            };
            assert!(!pending.is_empty());
            let JointPointConstruction::SourceChecked(checked) =
                stages.check_point_construction(interfaces.samples())?
            else {
                panic!("the real source candidates must admit before whole-map inspection");
            };
            let JointDrawingConstruction::IncidenceChecked(drawing) =
                checked.rebuild_incidence()?
            else {
                panic!("the nonlinear fixture still has its source-established mixed graph");
            };
            let CheckedGridFinish::NeedsInterfaces {
                drawing,
                relationships,
            } = drawing.finish_bounded(&ExactRational::zero(), true, true)?
            else {
                panic!("the actual complete drawing still owes nonlinear whole-map authority");
            };
            assert!(
                relationships.iter().all(|relationship| matches!(
                    relationship,
                    super::super::rendering::RenderRelationship::SharedInterval(_)
                )),
                "source-checked finite contacts do not owe a whole-curve map law"
            );
            let before = drawing
                .source
                .stages
                .budgets
                .iter()
                .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                .collect::<Vec<_>>();
            let retained = relationships.clone();
            let attempt = JointTileAttempt::NeedsInterfaces {
                drawing,
                relationships,
            }
            .continue_ready(&ExactRational::zero(), true, true)?;
            let JointTileAttempt::NeedsInterfaces {
                drawing,
                relationships,
            } = attempt
            else {
                panic!("more samples cannot manufacture an unavailable whole-map relation");
            };
            assert_eq!(relationships, retained);
            assert_eq!(
                drawing
                    .source
                    .stages
                    .budgets
                    .iter()
                    .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                    .collect::<Vec<_>>(),
                before,
                "an unqualified map must not spend source-refinement charges",
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::radian_carrier(false, false, false)]
#[case::half_radian_carrier(true, false, false)]
#[case::nonlinear_render(false, true, false)]
#[case::restricted_radian_render(false, false, true)]
#[case::restricted_half_radian_render(true, false, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute held Chart coordinate maps")]
fn retained_scaled_chart_diagonal_uses_its_current_tile_map(
    #[case] reverse: bool,
    #[case] nonlinear: bool,
    #[case] bounded: bool,
) {
    use super::super::admission::OriginalCoverageComparisons;
    use super::super::relation::PairSide;
    use crate::geometry::space::GeometryModel;

    let frame = |unit, factor| {
        Frame::Crs(format!(
            r#"GEOGCRS["{unit}",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["radian",1]],CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1],ANGLEUNIT["{unit}",{factor}]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["{unit}",{factor}]]]"#
        ).into())
    };
    let radians = frame("radian", 1.0);
    let half_radians = frame("half_rad", 0.5);
    let target = if nonlinear {
        Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs",
        )))
    } else if bounded && reverse {
        Space::planar(half_radians.clone())
    } else {
        Space::planar(radians.clone())
    };
    let mut batches: Vec<_> = [
        (
            radians,
            "POLYGON ZM ((0 0 11 2,0.125 0 13 3,0.125 0.125 17 5,0 0 11 2))",
        ),
        (
            half_radians,
            "POLYGON ZM ((0 0 41 7,0.25 0.25 43 11,0 0.25 47 13,0 0 41 7))",
        ),
    ]
    .into_iter()
    .map(|(frame, polygon)| CoverageBatch {
        rows: rows(vec![crate::io::parse_wkt(polygon).unwrap()], &[]).with_directed_regions(),
        space: Space::new(frame, GeometryModel::Chart).unwrap(),
    })
    .collect();
    if reverse {
        batches.reverse();
    }
    let captured = CapturedCoverage::capture(batches, target).unwrap();
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut ExpansionBudget::for_input(
            "coverage",
            "scaled Chart pair",
        ))
        .unwrap()
        .expect("real reciprocal comparisons must retain original adjacency");
    let tile_units = if bounded && reverse { 2.0 } else { 1.0 };
    let bounds = if nonlinear {
        [-500_000.0, -500_000.0, 1_500_000.0, 1_500_000.0]
    } else if bounded {
        // The full source does not fit even with the source controller's
        // target-local collar, so that shortcut cannot replace restriction.
        [0.046_875, 0.046_875, 0.078_125, 0.078_125].map(|value| value * tile_units)
    } else {
        [-0.0625, -0.0625, 0.1875, 0.1875]
    };
    let grid = TileGrid::custom(bounds, 128).unwrap();
    let requested = if bounded {
        RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(
                bounds[0], bounds[1], bounds[2], bounds[3],
            )]
            .into_boxed_slice(),
        )
    } else {
        RequestedImage::Whole
    };
    let result = retained.with_grid_stages(&grid, &requested, |stages, mut samples| {
            let mut stages = match stages {
                JointSourceSampling::Synchronized(stages) => stages,
                JointSourceSampling::NeedsProjection(_) => panic!("ordinary chart rendering still owes initial projection"),
                JointSourceSampling::NeedsConstruction(_) => panic!("ordinary chart rendering still owes initial construction"),
            };
            let exact = ExactRational::from_f64;
            let chart_extent = [exact(0.0), exact(0.0)];
            for (group, source) in stages.groups.iter().enumerate() {
                let half_radian = (group == 0) == reverse;
                let high = [if half_radian { 0.25 } else { 0.125 }; 2].map(exact);
                assert_eq!(source.request.is_coordinate_identity(), !nonlinear && half_radian == (bounded && reverse));
                if bounded {
                    let source_units = if half_radian { 2.0 } else { 1.0 };
                    let first = [0.054_687_5 * source_units; 2].map(exact);
                    let last = [0.070_312_5 * source_units; 2].map(exact);
                    assert_eq!(source.stage.exact_tile_box_image(&first, &last)?,
                        Some(([exact(32.0), exact(32.0)], [exact(96.0), exact(96.0)])),
                        "the actual restricted stage must lend the complete interior map for group {group}");
                    assert!(source.stage.exact_tile_box_image(&chart_extent, &high)?.is_none(),
                        "the retired whole original is outside the current affine extent");
                    continue;
                }
                let image = source.stage.exact_tile_box_image(&chart_extent, &high)?;
                if nonlinear {
                    assert!(image.is_none(), "the actual nonlinear render cannot lend the compared law");
                    assert!(source.request.chart_to_cartesian_affine(|| {
                        panic!("a captured nonlinear kernel must not walk the current source extent")
                    })?.is_none());
                } else {
                    assert_eq!(image, Some(([exact(32.0), exact(32.0)], [exact(96.0), exact(96.0)])));
                    assert!(source.stage.exact_tile_box_image(&chart_extent, &[exact(0.5), exact(0.5)])?.is_none());
                }
            }
            if nonlinear {
                let super::super::rendering::InterfaceGeometry::NeedsConstruction(pending) =
                    stages.interface_geometry(&samples)? else {
                        panic!("coincident retained originals do not establish a nonlinear render law");
                    };
                assert!(pending.iter().any(|relationship| matches!(relationship,
                    super::super::rendering::RenderRelationship::SharedInterval(_))));
                return Ok(None);
            }
            if bounded {
                stages.restrict_chart_interfaces(&mut samples)?;
            }
            let mut cut = None;
            for (index, (groups, interval)) in samples.directory().shared_intervals().enumerate() {
                if groups != [0, 1] {
                    continue;
                }
                if !bounded {
                    cut = Some(interval.sample(&exact(0.25))?);
                    break;
                }
                let Some(super::super::interface_cuts::CurrentChartInterface::Complete(current)) = samples.chart(index) else {
                    panic!("the current restricted Chart must lend selected native interval authority");
                };
                for [a, b] in &current.shared {
                    assert!(!a.is_zero() || !b.is_one(), "restriction must trim the actual retained comparison fragment");
                    let source = stages.groups[0].group;
                    let carrier = &interval.originals().carriers[0];
                    let units = if reverse { 2.0 } else { 1.0 };
                    let station = [exact(0.054_687_5 * units), exact(0.054_687_5 * units)];
                    let parameter = source.project_geometry(carrier.span, &station)?;
                    let fraction = interval.fraction(PairSide::Carrier, 0, &parameter)?;
                    if fraction.try_cmp(a)?.is_gt() && fraction.try_cmp(b)?.is_lt() {
                        cut = Some(samples.sample(index, &fraction)?);
                    }
                }
                if cut.is_some() {
                    break;
                }
            }
            let cut = cut.expect("the restricted diagonal must retain one shared interior station");
            let first = cut.original_locations(PairSide::Carrier).next().unwrap();
            let source = stages.groups.remove(0);
            let (source, progress) = source.insert(stages.budgets, &[first])?;
            match progress {
                SourceCutAdmission::Admitted(progress) => assert!(progress.advanced(), "original cut did not advance"),
                SourceCutAdmission::NeedsConstruction(progress) if bounded => assert!(progress.advanced(), "no current bounded construction progress"),
                SourceCutAdmission::NeedsConstruction(progress) => panic!("whole original cut needs construction; advanced={} changed={}", progress.advanced(), progress.geometry_changed()),
                SourceCutAdmission::NeedsProjection(progress) => panic!("current original cut needs projection; advanced={} changed={}", progress.advanced(), progress.geometry_changed()),
            }
            let union = samples.union_samples(&captured, [(0, source.original_samples()?)])?;
            assert!(union.advanced, "one-sided execution publishes a genuinely new original station");
            stages.groups.insert(0, source);
            let stages = match stages.synchronize_source_samples(&mut samples)? {
                JointSourceSampling::Synchronized(stages) => stages,
                JointSourceSampling::NeedsConstruction(pending) if bounded => pending.stages,
                JointSourceSampling::NeedsConstruction(_) => panic!("whole source must be constructible after the shared cut"),
                JointSourceSampling::NeedsProjection(_) => panic!("the other current Chart source must read back the shared interior cut"),
            };
            if let super::super::rendering::InterfaceGeometry::NeedsConstruction(pending) = stages.interface_geometry(&samples)? {
                assert!(bounded && pending.iter().all(|relation| matches!(relation, super::super::rendering::RenderRelationship::Contact { .. })),
                    "fresh affine proof left shared intervals pending: {pending:?}");
            }
            let JointPointConstruction::SourceChecked(checked) = stages.check_point_construction(samples)? else {
                panic!("this held affine path must share unchanged admitted pins");
            };
            let JointDrawingConstruction::IncidenceChecked(drawing) = checked.rebuild_incidence()? else {
                panic!("the original contact rotations and hosts must survive reconstruction");
            };
            if bounded {
                let index = HostUseIndex::new(&drawing)?;
                let mut tails = BTreeSet::new();
                for (groups, germ) in drawing.source.samples.directory().host_germs() {
                    let Some(clock) = super::super::rendering::hosts::DirectedGerm::from_locations(&germ.foreign) else { continue };
                    let fragments = index.overlapping(groups[1], clock)?;
                    for fragment in fragments {
                        use super::chart_hosts::LocalFaces;
                        if drawing.cells.input_uses(fragment.mixed_span).iter().any(|input| {
                            drawing.inputs.edges[input.input].iter().any(|use_| use_.group == groups[0])
                        }) { continue; }
                        let LocalFaces::Known([left, right]) = drawing.chart_host_faces(groups, fragment, [None; 2])? else { continue };
                        if left != right {
                            tails.insert(fragment.mixed_span);
                            assert!(matches!(drawing.chart_host_faces(groups, fragment, [Some(right), None])?, LocalFaces::Conflict),
                                    "a required local proof must reject a contradictory known side");
                            // Inject both sides to isolate this handoff, not the retained-germ
                            // oracle. The caller still checks the pair against the germ.
                            assert!(matches!(drawing.chart_host_faces(groups, fragment, [Some(right), Some(left)])?,
                                LocalFaces::Known(faces) if faces == [right, left]),
                                "complete connected transport must not invoke the local fallback");
                        }
                    }
                }
                assert_eq!(tails.len(), 2, "both live one-sided diagonal tails need original directional faces");
            }
            let rows = match drawing.finish_bounded(&ExactRational::zero(), true, true)? {
                CheckedGridFinish::Finished(rows) => rows,
                CheckedGridFinish::NeedsHosts { check, .. } => match check {
                    RenderHostCheck::Unresolved(germs) => panic!("bounded host unresolved: {germs:?}"),
                    RenderHostCheck::Conflict { germ } => panic!("bounded host conflict: {germ}"),
                    RenderHostCheck::FaceConflict { edges } => panic!("bounded face conflict: {edges:?}"),
                    RenderHostCheck::Consistent => unreachable!(),
                },
                CheckedGridFinish::NeedsInterfaces { relationships, .. } => panic!("bounded relationships remain: {relationships:?}"),
                CheckedGridFinish::NeedsBackground(_) => panic!("bounded original rows unexpectedly require background"),
            };
            Ok(Some(rows))
        }).unwrap();
    if let Some(output) = result {
        assert_eq!(output.len(), 2);
        assert!(output.iter().all(|(shape, collapsed)| {
            !collapsed
                && shape.as_ref().is_some_and(|shape| {
                    shape.axes() == CoordinateAxes::XY
                        && shape.area().to_bits()
                            == if bounded {
                                8192.0_f64.to_bits()
                            } else {
                                2048.0_f64.to_bits()
                            }
                })
        }));
        if bounded {
            let shared = output
                .iter()
                .map(|(shape, _)| {
                    let Some(Shape::Polygon(polygon)) = shape else {
                        panic!("clipped row must stay a triangle")
                    };
                    let mut ports = polygon
                        .shell()
                        .unwrap()
                        .coords()
                        .iter()
                        .filter_map(|point| {
                            same_coordinate(point.x + point.y, 128.0)
                                .then_some([point.x.to_bits(), point.y.to_bits()])
                        })
                        .collect::<Vec<_>>();
                    ports.sort_unstable();
                    ports.dedup();
                    ports
                })
                .collect::<Vec<_>>();
            assert_eq!(
                shared[0], shared[1],
                "both final recipients must publish the same diagonal stations"
            );
            assert!(shared[0].contains(&[0.0_f64.to_bits(), 128.0_f64.to_bits()]));
            assert!(shared[0].contains(&[128.0_f64.to_bits(), 0.0_f64.to_bits()]));
        }
    } else {
        assert!(nonlinear);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original-space admission")]
fn a_chosen_exact_interface_cut_is_unioned_into_the_peer_original_sampler() {
    use super::super::super::RegionSource as _;
    use super::super::admission::OriginalCoverageComparisons;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};

    let crs = crs_arc_static("+proj=eqc +datum=WGS84 +units=m +type=crs");
    let original_space = Space::planar(Frame::Crs(crs.clone()));
    let target = Space::planar(Frame::Crs(crs_arc_static(
        "+proj=eqc +datum=WGS84 +units=km +type=crs",
    )));
    let captured = CapturedCoverage::capture(
        vec![
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap()],
                    &[],
                ),
                space: original_space,
            },
            CoverageBatch {
                rows: rows(
                    vec![crate::io::parse_wkt("POLYGON((1 0,2 0,2 1,1 1,1 0))").unwrap()],
                    &[],
                ),
                space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
            },
        ],
        target,
    )
    .unwrap();
    assert_eq!(captured.groups.len(), 2);
    let left_root = RootId::try_from(1_usize).unwrap();
    let right_root = RootId::try_from(3_usize).unwrap();
    for (group, root, expected) in [
        (0, left_root, [[1.0, 0.0], [1.0, 1.0]]),
        (1, right_root, [[1.0, 1.0], [1.0, 0.0]]),
    ] {
        let Some(RootSourceData::PlanarEdge(points)) =
            captured.groups[group].source.catalog().source_root(root)
        else {
            panic!("the actual original ring owns this shared edge");
        };
        assert_eq!(points.map(|point| [point.x, point.y]), expected);
    }
    let mut proof = ExpansionBudget::for_input("coverage", "original interface");
    let interfaces = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut proof)
        .unwrap()
        .expect("both actual original directions admit the complete affine pair");
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let later = third
        .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
        .unwrap();
    assert_eq!(third.round().unwrap(), later.round().unwrap());
    let wanted = [third, later];
    let peer = wanted
        .each_ref()
        .map(|parameter| ExactRational::one().try_subtract(parameter).unwrap());
    let grid = TileGrid::custom([0.0, -0.001, 0.002, 0.002], 128).unwrap();
    let output = interfaces.with_grid_stages(
        &grid, &RequestedImage::Whole, |stages, mut samples| {
            let JointSourceSampling::Synchronized(mut stages) = stages else {
                panic!("the original tile stages must initially admit");
            };
            for source in &stages.groups {
                let PreparedTileRegion::Planar(plan) = &source.stage else {
                    panic!("this control prepares the ordinary whole Cartesian owner");
                };
                assert!(matches!(&plan.assignment.complex, super::super::super::source_view::SourceView::Native(_)),
                    "a bank override must not supply this control's correspondence");
                let mut materialized = 0_usize;
                for image in plan.assignment.image.span_images().iter().flatten() {
                    assert!(matches!(image.sampling, super::super::super::SpanSampling::Native));
                    materialized = materialized.wrapping_add(1);
                }
                assert!(materialized > 0, "the ordinary mapper must actually choose Native");
            }
            let TileGroup { group, request, stage, accounts } = stages.groups.remove(0);
            let PreparedTileRegion::Planar(mut plan) = stage else {
                panic!("this control uses the actual Cartesian tile stage");
            };
            let half = ExactRational::from_f64(0.5);
            let work_before = stages.budgets.iter()
                .map(|budget| budget.as_ref().map(ExpansionBudget::used))
                .collect::<Vec<_>>();
            let mut spans = Vec::new();
            for (span, image) in plan.assignment.image.span_images().iter().enumerate() {
                if image.is_none() {
                    continue;
                }
                let dart = u32::try_from(span)
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?
                    .checked_mul(2)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                if plan.assignment.complex.source_ranges(dart)?
                    .iter().any(|(root, _)| *root == left_root)
                {
                    spans.push(span);
                }
            }
            let [span] = spans.as_slice() else {
                panic!("the original shared root has one current use");
            };
            let before = (plan.assignment.image.points().len(), plan.assignment.image.request_rows().len());
            assert!(plan.assignment.image.span_mut(*span)
                .expect("the current source span has an image")
                .add_events([half.clone()])? > 0);
            assert_eq!((plan.assignment.image.points().len(), plan.assignment.image.request_rows().len()), before);
            assert_eq!(
                stages.budgets.iter().map(|budget| budget.as_ref().map(ExpansionBudget::used))
                    .collect::<Vec<_>>(),
                work_before,
                "a logical cut does not debit any original row",
            );
            stages.groups.insert(0, TileGroup {
                group,
                request,
                stage: PreparedTileRegion::Planar(plan),
                accounts,
            });
            let logical_cut = samples.union_samples(
                &captured,
                [(0, stages.groups[0].original_samples()?)],
            )?;
            assert!(logical_cut.advanced, "an unmaterialized logical cut joins the common interface");
            assert!(samples.addresses(1)?.iter().any(|location| matches!(
                location,
                OriginalGeometryLocation::Root { root, parameter }
                    if *root == right_root && parameter == &half
            )), "the logical cut is transported to the actual peer original");
            let addresses = wanted.each_ref().map(|parameter| {
                OriginalGeometryLocation::Root { root: left_root, parameter: parameter.clone() }
            });
            let left = stages.groups.remove(0);
            let (left, admission) = left.insert(stages.budgets, &addresses)?;
            assert!(matches!(admission, SourceCutAdmission::Admitted(progress) if progress.advanced()));
            stages.groups.insert(0, left);
            let union = samples.union_samples(
                &captured,
                [(0, stages.groups[0].original_samples()?)],
            )?;
            assert!(union.advanced, "the exact chosen source stations join the common directory");
            assert!(matches!(
                stages.interface_geometry(&samples)?,
                super::super::rendering::InterfaceGeometry::NeedsConstruction(_)
            ), "ideal affine agreement cannot replace the peer's missing current observations");
            let JointSourceSampling::Synchronized(mut stages) =
                stages.synchronize_source_samples(&mut samples)?
            else {
                panic!("the affine original correspondence needs no numerical inverse");
            };
            let candidate = stages.construction_candidate(&samples)?;
            assert!(!candidate.has_unresolved(), "every actual current use has a common unchanged point");
            assert!(!candidate.has_changes());
            assert_eq!(candidate.pending_relationships().count(), 0);
            for (group, source) in stages.groups.iter().enumerate() {
                assert!(candidate.changes(group).is_empty());
                for (port, point) in source.stage.coordinate_positions().iter().enumerate() {
                    assert_eq!(
                        candidate.coordinates(super::super::rendering::RenderPort { group, port }),
                        point.tile_coordinates(),
                    );
                }
            }
            drop(candidate);
            assert!(matches!(
                stages.interface_geometry(&samples)?,
                super::super::rendering::InterfaceGeometry::CommonAffine
            ), "the SAME rendering maps must admit the COMPLETE original interface");
            let mut groups = Vec::with_capacity(2);
            for (group, source) in stages.groups.into_iter().enumerate() {
                let actual = source.original_samples()?;
                assert!(actual.unresolved_roots.is_empty(),
                    "ordinary affine native samples have complete source-owned ancestry");
                let (root, parameters) = if group == 0 { (left_root, &wanted) } else { (right_root, &peer) };
                assert!(actual.locations.iter().any(|location| matches!(
                    location,
                    OriginalGeometryLocation::Root { root: found, parameter }
                        if *found == root && parameter == &half
                )), "the logical cut survives in each current original sampler");
                for expected in parameters {
                    assert!(actual.locations.iter().any(|location| {
                        matches!(location, OriginalGeometryLocation::Root { root: found, parameter }
                            if *found == root && parameter == expected)
                    }), "both exact stations must survive in each actual original sampler");
                }
                groups.push(source);
            }
            stages.groups = groups;
            let JointPointConstruction::SourceChecked(checked) =
                stages.check_point_construction(samples)?
            else {
                panic!("the SAME all-port affine candidate preserves both original source signatures");
            };
            for (group, source) in checked.stages.groups.iter().enumerate() {
                for (port, point) in source.stage.coordinate_positions().iter().enumerate() {
                    assert_eq!(checked.coordinates(group, port), point.tile_coordinates());
                }
            }
            let JointDrawingConstruction::IncidenceChecked(drawing) = checked.rebuild_incidence()? else {
                panic!("the known common stations and complete source chords have no unrepresented contacts");
            };
            assert!(drawing.cells.node_count() > 0);
            assert!(drawing.inputs.edges.iter().any(|uses| {
                uses.iter().any(|use_| use_.group == 0) && uses.iter().any(|use_| use_.group == 1)
            }), "the mixed drawing retains both originals on the shared atoms");
            for group in 0..2 {
                let super::super::rendering::hosts::FaceOrigins::Consistent(faces) =
                    drawing.original_faces(group)
                else {
                    panic!("the actual affine source views retain consistent original ancestry");
                };
                assert!(faces.iter().any(Option::is_some));
            }
            assert!(matches!(drawing.check_hosts()?, RenderHostCheck::Consistent),
                "the current mixed graph must re-establish every retained affine original host germ");
            let CheckedGridFinish::Finished(rows) =
                drawing.finish_bounded(&ExactRational::zero(), true, true)?
            else {
                panic!("the checked affine drawing has admitted hosts and bounded members");
            };
            Ok(Some(rows))
        },
    ).unwrap().expect("both actual member images are bounded");
    assert_eq!(output.len(), 2);
    assert!(output.iter().all(|(shape, _)| shape.is_some()));
}
