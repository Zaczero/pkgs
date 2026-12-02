//! Original interface rotation and retained-station tests.

use std::sync::Arc;

use super::*;
use crate::crs::TransformOptions;
use crate::crs::frame::{Frame, crs_arc_static};
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::space_conversion::RequestedImage;
use crate::geometry::space_conversion::regions::coverage::admission::OriginalCoverageComparisons;
use crate::geometry::space_conversion::regions::coverage::grid::{
    JointTileAttempt, MixedIncidenceContinuation, MixedIncidenceProblem,
};
use crate::geometry::space_conversion::regions::coverage::input::CoverageBatch;
use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
use crate::geometry::{ExpansionBudget, TileGrid};

/// The actual unfinished owner after the production continuation.
fn pending_reason(attempt: &JointTileAttempt<'_, '_, '_, '_, '_>) -> &'static str {
    match attempt {
        JointTileAttempt::Finished(_) => "finished",
        JointTileAttempt::NeedsProjection(_) => "source projection",
        JointTileAttempt::NeedsConstruction(_) => "point construction",
        JointTileAttempt::SourceFeedback { .. } => "source feedback",
        JointTileAttempt::IncidenceFeedback(_) => "mixed incidence feedback",
        JointTileAttempt::NeedsHosts { .. } => "original hosts",
        JointTileAttempt::NeedsInterfaces { .. } => "original interfaces",
        JointTileAttempt::NeedsBackground(_) => "source background",
    }
}

fn adjacent_meridian_source() -> super::super::RetainedCoverageSource {
    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let batches = [
        (GeometryModel::Spherical, "POLYGON((0 0,1 0,1 30,0 30,0 0))"),
        (GeometryModel::Chart, "POLYGON((1 0,2 0,2 30,1 30,1 0))"),
    ]
    .into_iter()
    .map(|(model, wkt)| CoverageBatch {
        rows: ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(wkt).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions(),
        space: Space::new(frame.clone(), model).unwrap(),
    })
    .collect();
    let captured = CapturedCoverage::capture(batches, Space::planar(frame)).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "source rotation");
    OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("the actual source issuer admits the adjacent meridian")
}

fn adjacent_projected_parallel_source() -> (super::super::RetainedCoverageSource, TileGrid) {
    let chart = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Chart,
    )
    .unwrap();
    let plane = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let operation = crate::crs::SpaceCoordinateTransform::new(
        &chart,
        plane.clone(),
        TransformOptions::default(),
    )
    .unwrap();
    let (corner, seam) = operation
        .with_request(|coordinates| {
            Ok((
                coordinates.map_sample_xy(Point::new_raw_xy(1.0, 60.0))?,
                coordinates.map_sample_xy(Point::new_raw_xy(0.0, 30.0))?,
            ))
        })
        .unwrap();
    let bottom = 2.0 * seam.y - corner.y;
    let batches = [
        (
            plane.clone(),
            format!(
                "POLYGON((0 {bottom},{} {bottom},{} {},0 {},0 {bottom}))",
                corner.x, corner.x, seam.y, seam.y,
            ),
        ),
        (chart, "POLYGON((0 30,1 30,1 60,0 60,0 30))".to_owned()),
    ]
    .into_iter()
    .map(|(space, wkt)| {
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(&wkt).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        CoverageBatch {
            rows: if matches!(space.model(), GeometryModel::Planar) {
                rows
            } else {
                rows.with_directed_regions()
            },
            space,
        }
    })
    .collect();
    let captured = CapturedCoverage::capture(batches, plane).unwrap();
    let mut work = ExpansionBudget::for_input("coverage", "parallel rotation");
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("the actual source issuer admits the non-equatorial parallel");
    let grid = TileGrid::custom([0.0, bottom, corner.x, corner.y], 256).unwrap();
    (retained, grid)
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original source admission")]
fn exact_meridian_order_is_not_a_nomination_or_an_address_alias() {
    let retained = adjacent_meridian_source();
    let laws = retained
        .interfaces
        .shared_intervals()
        .filter_map(|(_, interval)| interval.exact_meridian().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(laws.len(), 2, "both directed mixed reports must qualify");
    let third = ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap();
    let [a, b] = [
        laws[0].directed(&third).unwrap(),
        laws[1].directed(&third).unwrap(),
    ];
    assert_ne!(laws[0].compare(&a, &b).unwrap(), std::cmp::Ordering::Equal);

    let half = ExactRational::from_f64(0.5);
    let close = half
        .try_add(&ExactRational::from_f64(2.0_f64.powi(-80)))
        .unwrap();
    assert_eq!(
        half.round().unwrap().to_bits(),
        close.round().unwrap().to_bits()
    );
    let native = laws
        .iter()
        .find(|law| matches!(law.directed(&half).unwrap(), MeridianStation::Ray { .. }))
        .expect("the spherical carrier owns a ray-clock report");
    let [a, b] = [
        native.directed(&half).unwrap(),
        native.directed(&close).unwrap(),
    ];
    assert_ne!(native.compare(&a, &b).unwrap(), std::cmp::Ordering::Equal);
    let [a, b] = [native.addresses(&a).unwrap(), native.addresses(&b).unwrap()];
    assert_ne!(a[0], b[0], "the two original recipes must survive");
    assert_eq!(a[1], b[1], "the Chart execution nominations collide");

    // Only the proved station may inherit the independently issued latitude.
    let midpoint = MeridianStation::Latitude {
        coordinate: ExactRational::from_f64(15.0),
        request: None,
    };
    let ray = native.directed(&half).unwrap();
    let near = native.directed(&close).unwrap();
    for incoming in [[ray.clone(), midpoint.clone()], [
        midpoint.clone(),
        ray.clone(),
    ]] {
        let mut stations = incoming.to_vec();
        assert!(
            super::merge_meridian_stations(native, &mut stations, 0)
                .unwrap()
                .is_some()
        );
        assert_eq!(stations.len(), 1);
        let [spherical, chart] = native.addresses(&stations[0]).unwrap();
        assert_eq!(spherical, native.addresses(&ray).unwrap()[0]);
        assert!(
            matches!(chart, OriginalGeometryLocation::NativeSpan { parameter, .. } if parameter == half)
        );
    }
    let mut distinct = vec![midpoint, near];
    super::merge_meridian_stations(native, &mut distinct, 0).unwrap();
    assert_eq!(distinct.len(), 2);

    let wrong = OriginalGeometryLocation::NativeSpan {
        span: laws[0].spans()[0].wrapping_add(1),
        parameter: third,
    };
    assert!(laws[0].origin(PairSide::Carrier, &wrong).unwrap().is_none());
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original source admission")]
fn repeated_original_meridian_station_does_not_advance_the_schedule() {
    let retained = adjacent_meridian_source();
    let directory = &retained.interfaces;
    let (owner, law) = directory
        .shared
        .iter()
        .enumerate()
        .find_map(|(index, interface)| {
            let (law, owner) = interface.meridian.as_ref()?;
            owner.owns(index).then_some((index, law))
        })
        .expect("the admitted shared meridian owns an exact schedule");
    let mut samples = directory.samples();
    let [start, middle, end] =
        [0.0, 0.5, 1.0].map(|fraction| law.directed(&ExactRational::from_f64(fraction)).unwrap());
    samples.meridians[owner].extend([start, end]);
    assert!(samples.refresh_meridians().unwrap());
    samples.meridians[owner].push(middle.clone());
    assert!(samples.refresh_meridians().unwrap());
    samples.meridians[owner].push(middle);
    assert!(!samples.refresh_meridians().unwrap());
    assert_eq!(samples.shared_events(owner).unwrap().len(), 3);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native original source admission")]
fn ordinary_chart_meridian_original_evaluation_keeps_colliding_latitudes() {
    use crate::geometry::space_conversion::regions::RegionSource as _;
    let retained = adjacent_meridian_source();
    let (groups, interval) = retained
        .interfaces
        .shared_intervals()
        .find(|(groups, _)| {
            matches!(
                retained.originals.groups[groups[0]].source,
                OriginalSource::Chart(_)
            )
        })
        .expect("Chart issues a directed report");
    let OriginalSource::Chart(chart) = &retained.originals.groups[groups[0]].source else {
        unreachable!();
    };
    let span = interval.exact_meridian().unwrap().unwrap().spans()[0];
    let ends = [ExactRational::zero(), ExactRational::one()].map(|parameter| {
        chart
            .original_geometry(&OriginalGeometryLocation::NativeSpan { span, parameter })
            .unwrap()
    });
    let actual = |latitude: ExactRational| {
        let parameter = latitude
            .try_subtract(&ends[0][1])
            .unwrap()
            .try_quotient(&ends[1][1].try_subtract(&ends[0][1]).unwrap())
            .unwrap();
        chart
            .original_geometry(&OriginalGeometryLocation::NativeSpan { span, parameter })
            .unwrap()[1]
            .clone()
    };
    let expected = [45_035_996_273_711_205_u64, 45_035_996_273_711_208].map(|numerator| {
        ExactRational::from_dyadic(crate::geometry::ExactDyadic::from_i64(
            i64::try_from(numerator).unwrap(),
        ))
        .try_product(&ExactRational::from_f64(2.0_f64.powi(-51)))
        .unwrap()
    });
    assert_eq!(
        expected[0].round().unwrap().to_bits(),
        expected[1].round().unwrap().to_bits()
    );
    assert_eq!(expected.clone().map(actual), expected);
}

#[rstest::rstest]
#[case::issued_native_third(false, false)]
#[case::wrong_retained_rotation(true, false)]
#[case::projected_parallel_third(false, true)]
#[case::projected_parallel_wrong_rotation(true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original and tile queries")]
fn source_station_union_and_mixed_rotation_keep_the_retained_relation(
    #[case] corrupt: bool,
    #[case] projected_parallel: bool,
) {
    let (mut retained, grid) = if projected_parallel {
        adjacent_projected_parallel_source()
    } else {
        (
            adjacent_meridian_source(),
            TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap(),
        )
    };
    if corrupt {
        let rotation = &mut retained.interfaces.pairs[0].rotations[0];
        assert_eq!(rotation.slots.len(), 3);
        rotation.slots.swap(1, 2);
    }
    retained
            .with_grid_stages(&grid, &RequestedImage::Whole, |stages, mut samples| {
                if !corrupt {
                    for fractions in &mut samples.fractions {
                        fractions.insert(1, ExactRational::from_f64(1.0 / 3.0));
                    }
                }
                let attempt = stages.attempt(samples, &ExactRational::zero(), true, true)?;
                if !corrupt {
                    let attempt =
                        attempt.continue_ready(&ExactRational::zero(), true, true)?;
                    let rows = match attempt {
                        JointTileAttempt::Finished(rows) => rows,
                        pending @ (JointTileAttempt::NeedsProjection(_) | JointTileAttempt::NeedsConstruction(_) | JointTileAttempt::SourceFeedback { .. } | JointTileAttempt::IncidenceFeedback(_) | JointTileAttempt::NeedsHosts { .. } | JointTileAttempt::NeedsInterfaces { .. } | JointTileAttempt::NeedsBackground(_)) => panic!(
                            "a chosen native third must settle through actual peer stationing; pending {}",
                            pending_reason(&pending)
                        ),
                    };
                    assert_eq!(rows.len(), 2);
                    assert!(rows.iter().all(|(shape, _)| shape.is_some()));
                    return Ok(());
                }
                let JointTileAttempt::IncidenceFeedback(pending) = attempt else {
                    panic!("a valid planar graph must still reject the wrong original rotation");
                };
                assert!(matches!(
                    pending.witness().0,
                    MixedIncidenceProblem::Rotation { .. }
                ));
                let feedback = pending.refine()?;
                match feedback {
                    MixedIncidenceContinuation::Stalled(pending) => {
                        assert!(matches!(
                            pending.witness().0,
                            MixedIncidenceProblem::Rotation { .. }
                        ));
                    },
                    // A real source action may alter its current drawing. It has not
                    // discharged the wrong retained rotation; the next candidate
                    // must run the same required comparison again.
                    MixedIncidenceContinuation::DrawingChanged(_)
                    | MixedIncidenceContinuation::NeedsProjection(_)
                    | MixedIncidenceContinuation::NeedsConstruction(_) => {},
                }
                Ok(())
            })
            .unwrap();
}

#[rstest::rstest]
#[case::whole_root(false, false, false)]
#[case::reversed_whole_root(true, false, false)]
#[case::wrong_host(false, true, false)]
#[case::partial_meridian(false, false, true)]
#[case::reversed_partial_meridian(true, false, true)]
#[case::partial_meridian_wrong_host(false, true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original and tile queries")]
fn spherical_root_hosts_keep_direction_and_actual_mixed_faces(
    #[case] reverse: bool,
    #[case] wrong_host: bool,
    #[case] partial: bool,
) {
    use super::super::grid::RenderHostCheck;
    use super::super::interfaces::OriginalHostFaces;

    let mut retained = adjacent_meridian_source();
    let mut converted = 0_usize;
    let mut partial_germs = 0_usize;
    let mut corrupted = false;
    for pair in &mut retained.interfaces.pairs {
        let group = &retained.originals.groups[pair.groups[1]];
        let OriginalSource::Spherical(source) = &group.source else {
            continue;
        };
        for germ in &mut pair.hosts {
            let [
                OriginalGeometryLocation::NativeSpan {
                    span: a,
                    parameter: from,
                },
                OriginalGeometryLocation::NativeSpan {
                    span: b,
                    parameter: to,
                },
            ] = &germ.foreign
            else {
                continue;
            };
            if a != b || !from.is_zero() || !to.is_one() {
                continue;
            }
            let nodes = source.span_nodes(*a);
            let dart = u32::try_from(*a).unwrap().wrapping_mul(2);
            let Some((root, backwards)) = source.span_bindings(dart).find_map(|(binding, _)| {
                let root = binding.root();
                let images = source.original_images(root)?;
                if images == nodes {
                    Some((root, false))
                } else if images == [nodes[1], nodes[0]] {
                    Some((root, true))
                } else {
                    None
                }
            }) else {
                continue;
            };
            // Genuine original endpoint images establish which whole root
            // owns this germ. Partial limits stay in its ANGULAR clock;
            // the actual native_germ owner must derive every ray-clock cut.
            let meridian = matches!(source.sources().source_root(root),
                    Some(RootSourceData::SphericalEdge { points, .. })
                        if crate::geometry::same_topological_coordinate(points[0].x, points[1].x));
            let mut parameters = if partial && meridian {
                partial_germs = partial_germs.wrapping_add(1);
                let sixth = ExactRational::one()
                    .try_quotient(&ExactRational::from_f64(6.0))
                    .unwrap();
                [
                    sixth.clone(),
                    ExactRational::one().try_subtract(&sixth).unwrap(),
                ]
            } else {
                [ExactRational::zero(), ExactRational::one()]
            };
            if backwards {
                parameters.reverse();
            }
            germ.foreign =
                parameters.map(|parameter| OriginalGeometryLocation::Root { root, parameter });
            converted = converted.wrapping_add(1);
            if reverse {
                germ.foreign.reverse();
                if let OriginalHostFaces::Sides(faces) = &mut germ.faces {
                    faces.reverse();
                }
            }
            if wrong_host
                && !corrupted
                && (!partial || meridian)
                && let OriginalHostFaces::Sides(faces) = &mut germ.faces
                && faces[0] != faces[1]
            {
                faces.reverse();
                corrupted = true;
            }
        }
    }
    assert!(
        converted > 0,
        "the fixture must actually exercise Root host duties"
    );
    assert_eq!(corrupted, wrong_host);
    assert_eq!(
        partial_germs > 0,
        partial,
        "partial cases must actually replace native germs by angular subinterval duties"
    );
    let grid = TileGrid::custom([-1.0, -1.0, 3.0, 31.0], 256).unwrap();
    retained
            .with_grid_stages(&grid, &RequestedImage::Whole, |stages, samples| {
                let attempt = stages
                    .attempt(samples, &ExactRational::zero(), true, true)?
                    .continue_ready(&ExactRational::zero(), true, true)?;
                if wrong_host {
                    assert!(
                        matches!(&attempt, JointTileAttempt::NeedsHosts {
                            check: RenderHostCheck::Conflict { .. }, ..
                        }) || matches!(&attempt, JointTileAttempt::IncidenceFeedback(pending)
                            if matches!(pending.witness().0, MixedIncidenceProblem::Host { .. })),
                        "a self-consistent mixed graph cannot discharge the wrong original host"
                    );
                } else {
                    let rows = match attempt {
                        JointTileAttempt::Finished(rows) => rows,
                        pending @ (JointTileAttempt::NeedsProjection(_) | JointTileAttempt::NeedsConstruction(_) | JointTileAttempt::SourceFeedback { .. } | JointTileAttempt::IncidenceFeedback(_) | JointTileAttempt::NeedsHosts { .. } | JointTileAttempt::NeedsInterfaces { .. } | JointTileAttempt::NeedsBackground(_)) => panic!(
                            "a whole Spherical Root must consume its actual selected native chain; pending {}",
                            pending_reason(&pending)
                        ),
                    };
                    assert_eq!(rows.len(), 2);
                    assert!(rows.iter().all(|(shape, _)| shape.is_some()));
                }
                Ok(())
            })
            .unwrap();
}

#[rstest::rstest]
#[case::unique_native_sector(false, false)]
#[case::repeated_spherical_face_without_germ_law(true, false)]
#[case::repeated_chart_face_with_affine_germs(true, true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native original and tile queries")]
fn original_point_contact_requires_one_actual_opposite_sector(
    #[case] repeated: bool,
    #[case] repeated_chart: bool,
) {
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::graph::CellTopology;

    let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
    let spherical = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
    let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
    let west = if repeated {
        "MULTIPOLYGON(((0 2,1 1,0 3,0 2)),((0 -1,1 1,0 0,0 -1)))"
    } else {
        "POLYGON((0 0,1 1,0 2,0 0))"
    };
    let (west_space, east_space) = if repeated_chart {
        (chart, spherical)
    } else {
        (spherical, chart)
    };
    let batches = [
        (west_space, west),
        (east_space, "POLYGON((1 1,2 0,2 2,1 1))"),
    ]
    .into_iter()
    .map(|(space, wkt)| CoverageBatch {
        rows: ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(wkt).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions(),
        space,
    })
    .collect();
    let captured = CapturedCoverage::capture(batches, Space::planar(frame)).unwrap();
    let operation = SpaceCoordinateTransform::new(
        &captured.groups[1].space,
        captured.groups[0].space.clone(),
        TransformOptions::default(),
    )
    .unwrap();
    let relations = operation
        .with_request(|coordinates| {
            super::super::meridian::retain(&captured.groups[0], &captured.groups[1], coordinates)
        })
        .unwrap();
    if repeated {
        fn repeats(
            source: &impl CellTopology,
            group: &super::super::input::CoverageGroup,
            outside: super::super::interfaces::OriginalCoverageFace,
        ) -> bool {
            (0..source.node_count()).any(|node| {
                source
                    .incident_darts(u32::try_from(node).unwrap())
                    .filter(|&dart| {
                        group.geometry.interface((dart / 2) as usize).is_some()
                            && group.original_span_faces((dart / 2) as usize)
                                [usize::from(dart & 1 == 0)]
                                == outside
                    })
                    .count()
                    > 1
            })
        }

        let group = &captured.groups[0];
        let outside = match &group.source {
            OriginalSource::Spherical(source) => source
                .unoccupied_face_at(Point::new_raw_xy(91.0, 0.0))
                .unwrap()
                .unwrap(),
            OriginalSource::Chart(source) => source
                .area_query()
                .unwrap()
                .unoccupied_face_at(Point::new_raw_xy(91.0, 0.0))
                .unwrap()
                .unwrap(),
            OriginalSource::Planar(_) => unreachable!("this fixture is angular"),
        };
        let outside = group.geometry.face(outside);
        let repeated_native = match &group.source {
            OriginalSource::Spherical(source) => repeats(source.as_ref(), group, outside),
            OriginalSource::Chart(source) => repeats(source.as_ref(), group, outside),
            OriginalSource::Planar(_) => unreachable!("this fixture is angular"),
        };
        assert!(
            repeated_native,
            "the fixture must retain multiple actual sectors with the same outside face"
        );
        if !repeated_chart {
            assert!(
                relations.is_none(),
                "without a germ law, a repeated face ID cannot choose between native sectors",
            );
            return;
        }
    }
    let relations = relations.expect("the actual sector or affine germ law fixes each half-fan");
    assert!(relations.shared.is_empty());
    assert_eq!(relations.contacts.len(), 1);
    assert_eq!(relations.rotations.len(), 1);
    assert_eq!(
        relations.rotations[0].slots.len(),
        if repeated { 6 } else { 4 }
    );
    assert!(
        relations.rotations[0]
            .slots
            .iter()
            .all(|slot| slot.len() == 1)
    );
    let mut work = ExpansionBudget::for_input("coverage", "point contact");
    let retained = OriginalCoverageComparisons::new(&captured)
        .unwrap()
        .exact_relations(&mut work)
        .unwrap()
        .expect("both point-contact directions need their native sector relation");
    drop(captured);
    let grid = TileGrid::custom([-1.0, -2.0, 3.0, 4.0], 256).unwrap();
    retained
        .with_grid_stages(&grid, &RequestedImage::Whole, |stages, samples| {
            let attempt = stages
                .attempt(samples, &ExactRational::zero(), true, true)?
                .continue_ready(&ExactRational::zero(), true, true)?;
            let rows = match attempt {
                JointTileAttempt::Finished(rows) => rows,
                pending @ (JointTileAttempt::NeedsProjection(_)
                | JointTileAttempt::NeedsConstruction(_)
                | JointTileAttempt::SourceFeedback { .. }
                | JointTileAttempt::IncidenceFeedback(_)
                | JointTileAttempt::NeedsHosts { .. }
                | JointTileAttempt::NeedsInterfaces { .. }
                | JointTileAttempt::NeedsBackground(_)) => panic!(
                    "the actual mixed point rotation and connected hosts must finish; pending {}",
                    pending_reason(&pending)
                ),
            };
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().all(|(shape, _)| shape.is_some()));
            Ok(())
        })
        .unwrap();
}
