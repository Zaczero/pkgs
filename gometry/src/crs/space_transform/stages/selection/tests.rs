//! Actual factory and unmodified NOAA reader qualification in both directions.

use pyo3::prelude::*;

use super::super::Backend;
use super::super::path::{DirectionalImage, DirectionalPath};
use super::super::program::NativePrograms;
use super::StageProgram;
use crate::crs::frame::Frame;
use crate::crs::runtime::{ConfigUpdate, configure_runtime};
use crate::crs::space_transform::stages::Projection;
use crate::crs::{
    CoordinateBoxDomain, DispatcherFallback, GridInverseRule, GridPhase, GridSupportStatus,
    GridView, NativePhaseKind, ProjDirection, RuntimeConfig, SpaceCoordinateTransform, StageEvent,
    StageFamily, StageKernel, TransformOptions,
};
use crate::geometry::interval::Interval;
use crate::geometry::space::Space;
use crate::geometry::{Bounds, Point};

struct RestoreRuntime(RuntimeConfig);

impl Drop for RestoreRuntime {
    fn drop(&mut self) {
        configure_runtime(
            ConfigUpdate::Set(self.0.search_paths.clone()),
            ConfigUpdate::Set(self.0.user_writable_directory.clone()),
        )
        .expect("restore the previous resource search configuration");
    }
}

fn input(bounds: Bounds) -> [Interval; 4] {
    super::super::linear::source_box_input(bounds)
}

#[test]
fn degree_nomination_retains_literal_seam_ties_and_strict_alias_branches() {
    let west = super::CandidateNomination {
        bounds: [[-180.0, -20.0, -170.0, 20.0], [-180.0, -20.0, -170.0, 20.0]],
        flags: 5,
    };
    for direction in [1, -1] {
        for (longitude, expected) in [
            (-180.0, Some(true)),
            ((-180.0_f64).next_down(), Some(false)),
            (180.0, Some(false)),
            (180.0_f64.next_up(), Some(true)),
            (-540.0, Some(true)),
            (540.0, Some(false)),
            ((-540.0_f64).next_down(), None),
        ] {
            assert_eq!(
                west.membership(
                    direction,
                    input(Bounds::new_raw(longitude, 0.0, longitude, 0.0,))
                ),
                expected,
                "native degree longitude {longitude:?}, direction {direction}",
            );
        }
    }
    assert_eq!(
        west.membership(
            1,
            input(Bounds::new_raw(180.0, 0.0, 180.0_f64.next_up(), 0.0,))
        ),
        None,
        "the literal +180 tie and its first alias cannot share a predicate cell",
    );
}

#[test]
fn nomination_latitude_exclusion_survives_closed_longitude_banks() {
    let canada = super::CandidateNomination {
        bounds: [[-141.01, 40.0, -44.0, 83.17], [-141.01, 40.0, -44.0, 83.17]],
        flags: 5,
    };
    let band = input(Bounds::new_raw(
        -180.000_000_000_000_06,
        -10.000_000_000_000_004,
        180.000_000_000_000_06,
        10.000_000_000_000_004,
    ));
    for direction in [1, -1] {
        assert_eq!(canada.membership(direction, band), Some(false));
        assert_eq!(
            canada.membership(
                direction,
                input(Bounds::new_raw(-100.0, 40.0, -100.0, 40.0))
            ),
            Some(true),
            "the closed Canadian latitude edge remains eligible"
        );
        assert_eq!(
            canada.membership(direction, input(Bounds::new_raw(260.0, 50.0, 260.0, 50.0))),
            Some(true),
            "the actual single-turn selector admits the -100-degree alias"
        );
    }
    let lat_lon = super::CandidateNomination {
        bounds: [[40.0, -141.01, 83.17, -44.0], [40.0, -141.01, 83.17, -44.0]],
        flags: 10,
    };
    assert_eq!(
        lat_lon.membership(1, input(Bounds::new_raw(-10.0, -541.0, 10.0, 541.0))),
        Some(false),
        "the actual native flag, not a guessed X longitude, identifies latitude"
    );
    for direction in [1, -1] {
        assert_eq!(
            lat_lon.membership(direction, input(Bounds::new_raw(40.0, 260.0, 40.0, 260.0))),
            Some(true),
            "a one-turn alias in the second lane retains the closed latitude edge"
        );
    }
    let geocentric = super::CandidateNomination {
        bounds: canada.bounds,
        flags: canada.flags | 16,
    };
    assert_eq!(geocentric.membership(1, band), None);
}

#[rstest::rstest]
#[case::native_warning_retry(None)]
#[case::native_only_best(Some(true))]
#[cfg_attr(miri, ignore = "Miri cannot execute native adaptive CRS requests")]
fn actual_nad27_candidates_separate_unreachability_empty_success_and_noop_seed(
    #[case] only_best: Option<bool>,
) {
    let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let directory = py
            .import("tempfile")
            .unwrap()
            .call_method0("TemporaryDirectory")
            .unwrap();
        let path = directory
            .getattr("name")
            .unwrap()
            .extract::<String>()
            .unwrap();
        let restore = RestoreRuntime((*previous.config).clone());
        configure_runtime(ConfigUpdate::Set(Some(vec![path])), ConfigUpdate::Set(None)).unwrap();
        let source = Space::planar(Frame::Crs("EPSG:4267".into()));
        let target = Space::planar(Frame::Crs("EPSG:4326".into()));
        let operation = SpaceCoordinateTransform::new(&source, target, TransformOptions {
            allow_ballpark: Some(true),
            only_best,
            ..Default::default()
        })
        .unwrap();
        operation.with_request(|held| {
            let observation = held.observe_sample(Point::new_raw_xy(180.0, 10.0))?;
            assert!(observation.phases(NativePhaseKind::PreparedInput).iter()
                .any(|phase| phase.mapping.method() == Some("noop")));
            let mut canadian_objects = 0_usize;
            for direction in [ProjDirection::Forward, ProjDirection::Inverse] {
                held.visit_stages(direction, |stage| {
                    if stage.event() == StageEvent::Enter && stage.depth() == 1 && stage.candidate() == 0 {
                        assert!(stage.operation_name().unwrap().to_string_lossy()
                            .contains("NAD27 to WGS 84 (33)"));
                        assert!(stage.method().is_none());
                        assert_eq!(stage.family(), StageFamily::Unclassified);
                        assert!(!stage.has_directional_kernel(),
                            "the retained ISO object has no executable callback, not an unknown identity");
                        canadian_objects = canadian_objects.wrapping_add(1);
                    }
                    Ok(())
                })?;
            }
            assert_eq!(canadian_objects, 2);
            let program = StageProgram::capture(held)?;
            let NativePrograms::Alternatives(programs) = program.native_programs().unwrap() else {
                panic!("the real request must retain its complete adaptive operation");
            };
            let canadian = &programs[0];
            assert_ne!(observation.trace().selected_candidate(), Some(canadian.root.key.candidate));
            let mut band = input(Bounds::new_raw(
                -180.000_000_000_000_06, -10.000_000_000_000_004,
                180.000_000_000_000_06, 10.000_000_000_000_004,
            ));
            band[3] = Interval::exact(f64::INFINITY);
            assert_eq!(band[2].lower(), f64::NEG_INFINITY);
            assert_eq!(band[2].upper(), f64::INFINITY);
            let band_path = program.directional_path(band, Some(&observation))?
                .expect("all executable band alternatives retain conservative finite-success images");
            let DirectionalImage { bounds: band_image, reversed, domain_admitted: admitted } = band_path.image()?.unwrap();
            assert!(!admitted);
            assert!(reversed.is_none());
            assert!(band_image[0].lower() <= 180.0 && 180.0 <= band_image[0].upper());
            assert!(band_image[1].lower() <= 10.0 && 10.0 <= band_image[1].upper());
            let branch = held.observed_coordinate_branch(&observation)?
                .expect("the native noop first success has its own conditional programme");
            let endpoint = Bounds::new_raw(180.0, 10.0, 180.0, 10.0);
            let cells = held.source_nomination_cells(endpoint)?.unwrap();
            assert_eq!(cells.len(), 1);
            let ordinary = branch.ordinary_image(cells[0].input_product())?
                .expect("the actual closed native endpoint product has ordinary XY support");
            assert_eq!(ordinary.domain, CoordinateBoxDomain::AdmittedXY);
            assert_eq!(ordinary.geometric_reversed, Some(false));
            assert!(held.coordinate_box_image_observed(endpoint, &observation)?
                .is_some_and(|image| image.domain == CoordinateBoxDomain::AdmittedXY));
            assert!(held.source_nomination_cells(Bounds::new_raw(
                band[0].lower(), band[1].lower(), band[0].upper(), band[1].upper(),
            ))?.is_some(), "single-turn selector aliases retain their raw input products");
            assert!(canadian.cannot_execute(band, program.fallback));
            assert!(!canadian.cannot_execute(band, None));
            assert!(!canadian.cannot_execute(band,
                Some(DispatcherFallback::Candidate { ordinal: canadian.root.key.candidate })));
            assert!(program.stable_first_nominee(band, &observation, &programs)?.is_none(),
                "the successful noop seed is not the entire original world band");
            if let Some(DispatcherFallback::Candidate { ordinal }) = program.fallback {
                let fallback = programs.iter().find(|candidate| candidate.root.key.candidate == ordinal).unwrap();
                assert!(!fallback.cannot_execute(band, program.fallback),
                    "nomination separation cannot suppress the genuine native fallback");
            } else {
                panic!("this NAD27 request must have its actual grid-free fallback");
            }
            let canada = Bounds::new_raw(-100.1, 49.9, -99.9, 50.1);
            assert!(!canadian.cannot_execute(input(canada), program.fallback));
            let foreign = held.source_nomination_cells(
                Bounds::new_raw(-100.0, 50.0, -100.0, 50.0),
            )?.unwrap();
            assert!(branch.ordinary_image(foreign[0].input_product())?.is_none(),
                "a successful closed-bank noop probe does not admit a Canadian input product");
            let path = program.directional_path(input(canada), Some(&observation))?
                .expect("the unimplemented ISO branch has a complete empty finite-success law");
            let DirectionalPath::Alternatives { branches, .. } = &path else {
                panic!("an unrelated noop observation cannot select the Canadian branch");
            };
            assert!(matches!(branches.first(), Some(DirectionalPath::Empty)));
            assert!(!path.ordinary_success(),
                "failed candidate execution retains native only-best and ancillary obligations");
            assert!(!path.image()?.unwrap().domain_admitted,
                "a finite union plus one successful seed does not admit the source bank");
            assert!(held.coordinate_box_regularity(Bounds::new_raw(
                band[0].lower(), band[1].lower(), band[0].upper(), band[1].upper(),
            ))?.is_none());
            let actual = held.observe_source_execution(Point::new_raw_xy(-100.0, 50.0));
            if only_best == Some(true) {
                assert!(actual?.outcome().is_err(),
                    "native only-best keeps the earlier unavailable-operation error");
            } else {
                let error = actual.err().expect("consuming the warning changes native policy");
                assert!(matches!(error.kind(), crate::error::ErrorKind::SelectionPolicyChanged));
                assert!(matches!(
                    program.directional_path(input(canada), None).err().unwrap().kind(),
                    crate::error::ErrorKind::SelectionPolicyChanged
                ));
                let fresh = StageProgram::capture(held)?;
                assert_ne!(fresh.receipt, program.receipt);
                let retried = held.observe_source_execution(Point::new_raw_xy(-100.0, 50.0))?;
                assert!(retried.outcome().is_ok(), "the real fresh native retry remains available");
            }
            Ok(())
        }).unwrap();
        drop(operation);
        drop(restore);
        directory.call_method0("cleanup").unwrap();
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical rotation")]
fn an_executable_unclassified_kernel_is_not_an_empty_or_identity_law() {
    let source = Space::planar(Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()));
    let target = Space::planar(Frame::Crs(
        "+proj=ob_tran +o_proj=longlat +o_lat_p=35 +o_lon_p=10 +lon_0=20 +R=6371000 +type=crs"
            .into(),
    ));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let seed = Point::new_raw_xy(2.0, 3.0);
            let observation = held.observe_sample(seed)?;
            assert_ne!(observation.mapped(), seed);
            let mut executable = false;
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Enter
                    && stage
                        .method()
                        .is_some_and(|method| method.to_bytes() == b"ob_tran")
                {
                    assert_eq!(stage.family(), StageFamily::Unclassified);
                    assert!(stage.has_directional_kernel());
                    executable = true;
                }
                Ok(())
            })?;
            assert!(executable);
            assert!(
                StageProgram::capture(held)?
                    .directional_path(
                        input(Bounds::new_raw(1.9, 2.9, 2.1, 3.1)),
                        Some(&observation),
                    )?
                    .is_none(),
                "unprovided coordinate-range mathematics remains unknown"
            );
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::real_noaa_readers(true)]
#[case::missing_best_grid_warning(false)]
#[cfg_attr(miri, ignore = "Miri cannot execute actual native adaptive roots")]
fn cached_adaptive_root_without_a_scalar_name_lends_candidates_after_execution(
    #[case] readers_present: bool,
) {
    let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let directory = py
            .import("tempfile")
            .unwrap()
            .call_method0("TemporaryDirectory")
            .unwrap();
        let path = directory
            .getattr("name")
            .unwrap()
            .extract::<std::path::PathBuf>()
            .unwrap();
        // Restore the runtime and close its cached readers before the Python owner
        // removes its directory, including when a native assertion unwinds.
        let restore = RestoreRuntime((*previous.config).clone());
        if readers_present {
            for name in ["us_noaa_conus.tif", "us_noaa_nbhpgn.tif"] {
                std::fs::copy(
                    crate::test_support::package_root()
                        .join("tests/fixtures")
                        .join(name),
                    path.join(name),
                )
                .unwrap();
            }
        }
        configure_runtime(
            ConfigUpdate::Set(Some(vec![path.to_str().unwrap().to_owned()])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let source = Space::planar(Frame::Crs("EPSG:4267".into()));
        let target = Space::planar(Frame::Crs("EPSG:3857".into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let seed = Point::new_raw_xy(-104.0, 40.0);
        let initial = operation
            .with_request(|held| held.map_sample_xy(seed))
            .unwrap();
        let execution = operation.operation.as_ref().unwrap().execution();
        if !readers_present {
            assert!(
                execution.diagnostic_count() > 0,
                "the actual default missing-best-grid warning must precede later capture"
            );
        }
        operation
            .with_request(|held| {
                let receipt = held.selection_policy_receipt();
                let revision = held.grid_revision();
                let warnings = execution.diagnostic_count();
                let mut unnamed_root = false;
                held.visit_stages(ProjDirection::Forward, |stage| {
                    if stage.family() == StageFamily::AdaptiveSelection
                        && stage.event() == StageEvent::Enter
                    {
                        unnamed_root |= stage.method().is_none();
                        assert!(
                            matches!(stage.kernel()?, StageKernel::CommonParameters),
                            "an adaptive dispatcher is not a scalar coordinate kernel"
                        );
                    }
                    Ok(())
                })?;
                assert!(
                    unnamed_root,
                    "the real normalized cached dispatcher exercises the nameless-root path"
                );
                let program = StageProgram::capture(held)?;
                let Some(NativePrograms::Alternatives(alternatives)) = program.native_programs()
                else {
                    panic!("capture must retain the actual complete candidate programs")
                };
                assert!(alternatives.len() >= 2);
                assert_eq!(held.selection_policy_receipt(), receipt);
                assert_eq!(
                    held.grid_revision(),
                    revision,
                    "inspection must not open readers or replace their revision"
                );
                assert_eq!(
                    execution.diagnostic_count(),
                    warnings,
                    "inspection must not consume or invent actual native warnings"
                );
                let observation = held.observe_sample(seed)?;
                assert_eq!(
                    observation.mapped(),
                    initial,
                    "capture must preserve the actual cached operation outcome"
                );
                if readers_present {
                    assert!(
                        observation
                            .phases(NativePhaseKind::PreparedInput)
                            .iter()
                            .any(|phase| {
                                matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                            }),
                        "the actual NOAA reader must execute rather than an invented substitute"
                    );
                }
                Ok(())
            })
            .unwrap();
        drop(operation);
        drop(restore);
        directory.call_method0("cleanup").unwrap();
    });
}

#[rstest::rstest]
#[case::forward("EPSG:4269", "EPSG:4152", false)]
#[case::inverse("EPSG:4152", "EPSG:4269", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
fn real_alabama_parcel_has_a_native_first_success_law_and_a_real_transition(
    #[case] source: &str,
    #[case] target: &str,
    #[case] inverse_grid: bool,
) {
    let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    let previous = crate::crs::runtime_state_snapshot().unwrap();
    let _restore = RestoreRuntime((*previous.config).clone());
    let directory = crate::test_support::package_path("tests/fixtures");
    assert!(
        std::path::Path::new(&directory)
            .join("us_noaa_alhpgn.tif")
            .is_file(),
        "the unmodified NOAA resource must be packaged with this native control",
    );
    configure_runtime(
        ConfigUpdate::Set(Some(vec![directory])),
        ConfigUpdate::Set(None),
    )
    .unwrap();
    let source = Space::planar(Frame::Crs(source.into()));
    let target = Space::planar(Frame::Crs(target.into()));
    let operation = SpaceCoordinateTransform::new(&source, target, TransformOptions {
        allow_ballpark: Some(true),
        only_best: Some(false),
        ..Default::default()
    })
    .unwrap();
    let (west, gap) = operation
        .with_request(|held| {
            let program = StageProgram::capture(held)?;
            let NativePrograms::Alternatives(programs) = program.native_programs().unwrap() else {
                panic!("the ordinary factory must provide a genuine adaptive operation");
            };
            assert!(programs.len() >= 2);
            let Some(DispatcherFallback::Candidate { ordinal: fallback }) = program.fallback else {
                panic!("this control requires the actual grid-free fallback");
            };
            let receipt = held.selection_policy_receipt().unwrap();
            assert!(!receipt.filters_unavailable_candidates());
            let seed = Point::new_raw_xy(-86.85, 32.25);
            // The real NOAA grid has 0.25-degree spacing; this covers multiple
            // complete reader cells rather than just the observed seed stencil.
            let parcel = Bounds::new_raw(-87.1, 31.9, -86.6, 32.6);
            let observation = match held.observe_source_execution(seed)?.into_successful() {
                Ok(observation) => observation,
                Err(failed) => panic!(
                    "the ordinary parcel probe must succeed: {:?}",
                    failed.outcome()
                ),
            };
            let selected = observation.trace().selected_candidate().unwrap();
            assert_ne!(selected, fallback);
            let mapped = observation.mapped();
            assert!(
                (mapped.x - seed.x).abs() + (mapped.y - seed.y).abs() > 1e-10,
                "a zero grid or fallback-only execution cannot satisfy this control",
            );
            assert_eq!(
                program.stable_first_nominee(input(parcel), &observation, &programs)?,
                Some(selected),
            );
            let path = program
                .directional_path(input(parcel), Some(&observation))?
                .expect("whole-reader support and native nomination compose on the parcel");
            let DirectionalPath::Range(_) = &path else {
                panic!("the different fallback must not prevent the admitted parcel law");
            };
            let DirectionalImage {
                reversed,
                domain_admitted: admitted,
                ..
            } = path.image()?.unwrap();
            assert!(admitted);
            assert_eq!(reversed, Some(false));
            assert!(
                !held
                    .coordinate_boxes_regularity_observed(&[(parcel, &observation)])?
                    .expect("the Cartesian-target consumer shares the admitted common bank")
                    .reversed()?,
            );
            let grid_phase = observation
                .phases(NativePhaseKind::PreparedInput)
                .into_iter()
                .find(|phase| matches!(phase.mapping.method(), Some("hgridshift" | "gridshift")))
                .expect("the real reader must execute, not just a grid-free candidate");
            assert_eq!(grid_phase.mapping.direction() < 0, inverse_grid);
            let lookup = [
                parcel.minx().to_radians().next_down(),
                parcel.miny().to_radians().next_down(),
                parcel.maxx().to_radians().next_up(),
                parcel.maxy().to_radians().next_up(),
            ];
            let mut cells = std::collections::BTreeSet::new();
            let mut nonconstant = false;
            let mut inverse_rule = None;
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Enter
                    && stage.identity() == grid_phase.mapping.identity()
                    && stage.direction() == grid_phase.mapping.direction()
                {
                    stage.visit_grid_window(GridPhase::Main, lookup, |view| {
                        if let GridView::Support(support) = view {
                            assert_eq!(support.status(), GridSupportStatus::Present);
                            assert!(support.reader().is_some());
                            cells.insert(*support.indices());
                            let field = super::super::grid::horizontal_field(&support)
                                .expect("the real present reader has a horizontal polynomial");
                            let q = field
                                .derivative
                                .iter()
                                .map(|row| row.iter().map(|value| value.abs_upper()).sum::<f64>())
                                .fold(0.0, f64::max);
                            assert!(q < 1.0);
                            nonconstant |= q > 0.0;
                            let current = support.inverse_rule();
                            if let Some(previous) = inverse_rule {
                                assert_eq!(current, previous);
                            } else {
                                inverse_rule = Some(current);
                            }
                        }
                        Ok(())
                    })?;
                }
                Ok(())
            })?;
            assert!(
                cells.len() > 1,
                "the seed's one stencil cannot qualify the parcel"
            );
            assert!(
                nonconstant,
                "the genuine NOAA field must exercise the nonconstant derivative law"
            );
            if inverse_grid {
                let Some(
                    GridInverseRule::FixedPoint {
                        iterations: budget, ..
                    }
                    | GridInverseRule::CartesianResidual {
                        iterations: budget, ..
                    },
                ) = inverse_rule
                else {
                    panic!("the real bilinear inverse must lend its actual residual budget")
                };
                let last_iteration = observation
                    .trace()
                    .horizontal_stages()
                    .filter(|sample| {
                        sample.identity == grid_phase.mapping.identity() && sample.event == 3
                    })
                    .map(|sample| sample.iteration)
                    .max()
                    .unwrap_or(0);
                assert!(
                    last_iteration > 0 && last_iteration < budget,
                    "the actual full observation must exercise successful native inverse iteration",
                );
            }
            let image = held
                .coordinate_box_image_observed(parcel, &observation)?
                .expect("reuse the authentic real-reader source probe");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            let convenience = held.coordinate_box_image(parcel, seed)?.unwrap();
            assert_eq!(convenience.domain, CoordinateBoxDomain::AdmittedXY);
            for point in [
                seed,
                Point::new_raw_xy(parcel.minx(), parcel.miny()),
                Point::new_raw_xy(parcel.maxx(), parcel.maxy()),
            ] {
                let actual = held.map_sample_xy(point)?;
                for (axis, coordinate) in image.image.iter().zip([actual.x, actual.y]) {
                    assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
                }
                for (axis, coordinate) in convenience.image.iter().zip([actual.x, actual.y]) {
                    assert!(axis.lower() <= coordinate && coordinate <= axis.upper());
                }
            }

            let target_window = Bounds::new_raw(
                mapped.x - 0.03,
                mapped.y - 0.03,
                mapped.x + 0.03,
                mapped.y + 0.03,
            );
            let cover = held
                .coordinate_source_cover_observed(parcel, target_window, &observation)?
                .expect("the retained real-reader probe supplies the conditional preimage")
                .source_bounds()?
                .expect("the actual seed contributes to this requested target window");
            assert!(cover.maxx() - cover.minx() < (parcel.maxx() - parcel.minx()) / 4.0);
            assert!(cover.maxy() - cover.miny() < (parcel.maxy() - parcel.miny()) / 4.0);
            for point in [
                seed,
                Point::new_raw_xy(seed.x - 0.01, seed.y + 0.01),
                Point::new_raw_xy(seed.x + 0.01, seed.y - 0.01),
            ] {
                let actual = held.map_sample_xy(point)?;
                assert!(target_window.minx() <= actual.x && actual.x <= target_window.maxx());
                assert!(target_window.miny() <= actual.y && actual.y <= target_window.maxy());
                assert!(cover.minx() <= point.x && point.x <= cover.maxx());
                assert!(cover.miny() <= point.y && point.y <= cover.maxy());
            }
            // A target point is not its original source record: the genuine
            // nonzero grid displacement above distinguishes a backward cover
            // from reusing target coordinates as a source box.
            let point_cover = held
                .coordinate_source_cover_observed(
                    parcel,
                    Bounds::new_raw(mapped.x, mapped.y, mapped.x, mapped.y),
                    &observation,
                )?
                .expect("the same directional reader owns a target-point preimage")
                .source_bounds()?
                .unwrap();
            assert!(point_cover.minx() <= seed.x && seed.x <= point_cover.maxx());
            assert!(point_cover.miny() <= seed.y && seed.y <= point_cover.maxy());
            assert!(point_cover.maxx() - point_cover.minx() < cover.maxx() - cover.minx());
            assert!(point_cover.maxy() - point_cover.miny() < cover.maxy() - cover.miny());

            let root = programs
                .iter()
                .find(|program| program.root.key.candidate == selected)
                .unwrap()
                .root;
            let nomination = root.nomination.as_ref().unwrap();
            let [forward, reverse] = &nomination.bounds;
            let bounds = if root.key.direction > 0 {
                forward
            } else {
                reverse
            };
            // Cross the actual nominal west edge. Both sides can produce
            // finite native coordinates, so successful endpoints are no proof
            // that the grid branch covers the complete support.
            let edge = bounds[0];
            let crossing = Bounds::new_raw(edge - 0.01, 32.2, edge + 0.01, 32.3);
            let inside = Point::new_raw_xy(edge + 0.005, 32.25);
            let witness = held.observe_sample(inside)?;
            assert_eq!(witness.trace().selected_candidate(), Some(selected));
            let outside = held.observe_sample(Point::new_raw_xy(edge - 0.005, 32.25))?;
            assert_eq!(outside.trace().selected_candidate(), Some(fallback));
            let cells = held
                .source_nomination_cells(crossing)?
                .expect("actual direct nomination rectangles lend complete input products");
            for x in [edge.next_down(), edge, edge.next_up()] {
                let owners = cells
                    .iter()
                    .filter(|cell| cell.input_product().contains(Point::new_raw_xy(x, 32.25)))
                    .collect::<Vec<_>>();
                assert_eq!(
                    owners.len(),
                    1,
                    "a native input tie has exactly one product"
                );
                let product = owners[0].input_product();
                let bounds = product.bounds();
                let source = Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3]);
                let probe = held.observe_sample(Point::new_raw_xy(x, 32.25))?;
                assert_eq!(
                    program.stable_first_nominee(input(source), &probe, &programs)?,
                    probe.trace().selected_candidate(),
                    "a complete product retains actual first-success qualification",
                );
            }
            assert!(
                program
                    .stable_first_nominee(input(crossing), &witness, &programs)?
                    .is_none(),
            );
            assert!(!matches!(
                program.directional_path(input(crossing), Some(&witness))?,
                Some(DirectionalPath::Range(_)),
            ));
            assert_eq!(receipt, held.selection_policy_receipt().unwrap());
            let left = held.map_sample_xy(Point::new_raw_xy(edge.next_down(), 32.25))?;
            let right = held.map_sample_xy(Point::new_raw_xy(edge.next_up(), 32.25))?;
            assert!(
                (left.x - right.x).hypot(left.y - right.y) > 1e-10,
                "the real boundary must exercise a material jump, not merely another nominee"
            );
            Ok((
                edge,
                Point::new_raw_xy(left.x.midpoint(right.x), left.y.midpoint(right.y)),
            ))
        })
        .unwrap();
    // The boundary is read from the actual captured nominee, not a guessed
    // Alabama bounding box. Whole-source conversion must not join the different
    // grid and fallback maps merely because positional quality is coarse.
    let crossing = crate::io::parse_wkt(&format!(
        "LINESTRING({} 32.25,{} 32.25)",
        west - 0.01,
        west + 0.01,
    ))
    .unwrap();
    let shape_operation = crate::geometry::SpaceShapeTransform::new(
        &source,
        operation.target().clone(),
        TransformOptions {
            allow_ballpark: Some(true),
            only_best: Some(false),
            ..Default::default()
        },
        Some(1e30),
        false,
    )
    .unwrap();
    match shape_operation.transform(&crossing) {
        Ok(mapped) => {
            assert!(
                mapped.part_count() >= 2,
                "an admitted material native cut must retain separate image components"
            );
            assert!(
                !mapped.covers(&crate::geometry::Shape::Point(gap)).unwrap(),
                "coarse positional quality cannot manufacture a connector across native selection"
            );
        },
        Err(error) => assert!(
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::Projection(_)
                        | crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                )
            ),
            "the actual dispatcher transition must publish a split or its native coordinate failure: {error:?}"
        ),
    }
}

#[rstest::rstest]
#[case::geographic_forward("EPSG:4269", "EPSG:4152", false)]
#[case::geographic_inverse("EPSG:4152", "EPSG:4269", false)]
#[case::projected_suffix("EPSG:4269", "EPSG:2759", false)]
#[case::projected_prefix("EPSG:2759", "EPSG:4269", true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native CRS selection and readers")]
fn default_policy_lends_first_success_across_real_projected_and_reader_phases(
    #[case] source_crs: &str,
    #[case] target_crs: &str,
    #[case] projected_source: bool,
) {
    let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
    let previous = crate::crs::runtime_state_snapshot().unwrap();
    let _restore = RestoreRuntime((*previous.config).clone());
    configure_runtime(
        ConfigUpdate::Set(Some(vec![crate::test_support::package_path(
            "tests/fixtures",
        )])),
        ConfigUpdate::Set(None),
    )
    .unwrap();
    // This parcel is inside Alabama East's actual extent. The older farther-
    // west geographic-only parcel is not a projected nomination control.
    let geographic_seed = Point::new_raw_xy(-86.5, 32.25);
    let geographic_parcel = Bounds::new_raw(-86.65, 31.9, -86.35, 32.6);
    let (seed, first_record, parcel) = if projected_source {
        let geographic = Space::planar(Frame::Crs("EPSG:4152".into()));
        let projected = Space::planar(Frame::Crs("EPSG:2759".into()));
        let prepare =
            SpaceCoordinateTransform::new(&geographic, projected, TransformOptions::default())
                .unwrap();
        prepare
            .with_request(|held| {
                let seed = held.map_sample_xy(geographic_seed)?;
                let first = held.map_sample_xy(Point::new_raw_xy(-86.6, 32.1))?;
                let image = held
                    .coordinate_box_image(geographic_parcel, geographic_seed)?
                    .unwrap()
                    .image;
                Ok((
                    seed,
                    first,
                    Bounds::new_raw(
                        image[0].lower(),
                        image[1].lower(),
                        image[0].upper(),
                        image[1].upper(),
                    ),
                ))
            })
            .unwrap()
    } else {
        (
            geographic_seed,
            Point::new_raw_xy(-86.6, 32.1),
            geographic_parcel,
        )
    };
    let source = Space::planar(Frame::Crs(source_crs.into()));
    let target = Space::planar(Frame::Crs(target_crs.into()));
    let operation =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    operation
        .with_request(|held| {
            let cold = StageProgram::capture(held)?;
            let Some(NativePrograms::Alternatives(cold_programs)) = cold.native_programs() else {
                panic!("the actual default factory must retain its adaptive alternatives");
            };
            let cold_cache: Vec<_> = cold_programs
                .iter()
                .map(|program| {
                    program
                        .root
                        .nomination
                        .as_ref()
                        .unwrap()
                        .cached_instantiability()
                })
                .collect();
            assert!(
                cold_cache.iter().any(Option::is_none),
                "inspection must not discover every candidate's availability"
            );
            let inspected = StageProgram::capture(held)?;
            let Some(NativePrograms::Alternatives(inspected_programs)) =
                inspected.native_programs()
            else {
                panic!("inspection cannot change the candidate programme");
            };
            let inspected_cache: Vec<_> = inspected_programs
                .iter()
                .map(|program| {
                    program
                        .root
                        .nomination
                        .as_ref()
                        .unwrap()
                        .cached_instantiability()
                })
                .collect();
            assert_eq!(inspected_cache, cold_cache);

            // Two distinct original records follow the real default workflow.
            // Keep the first observation, including any genuine failed prefixes or
            // warning transition; do not replay it merely to obtain a cleaner law.
            let first = held.observe_sample(first_record)?;
            let observation = held.observe_sample(seed)?;
            assert!(first.mapped().x.is_finite() && first.mapped().y.is_finite());
            let receipt = held.selection_policy_receipt().unwrap();
            let program = StageProgram::capture(held)?;
            let Some(NativePrograms::Alternatives(programs)) = program.native_programs() else {
                panic!("the held default operation remains adaptive");
            };
            assert!(programs.len() >= 2);
            let selected = observation.trace().selected_candidate().unwrap();
            let selected_root = programs
                .iter()
                .find(|candidate| candidate.root.key.candidate == selected)
                .unwrap()
                .root;
            let nomination = selected_root.nomination.as_ref().unwrap();
            // An immediately successful native nominee need not consume the
            // missing-best warning or query its instantiability cache.
            if receipt.filters_unavailable_candidates() {
                assert_eq!(nomination.cached_instantiability(), Some(true));
            }
            if projected_source {
                assert_eq!(
                    nomination.flags & 3,
                    0,
                    "the actual source nomination rectangle must use projected coordinates"
                );
            }
            assert_eq!(
                program.stable_first_nominee(input(parcel), &observation, &programs)?,
                Some(selected)
            );
            let path = program
                .directional_path(input(parcel), Some(&observation))?
                .unwrap();
            let DirectionalPath::Range(_) = &path else {
                panic!("the actual first-success witness and whole-reader law must compose");
            };
            assert!(path.ordinary_success());
            let DirectionalImage {
                bounds: image,
                reversed,
                domain_admitted: admitted,
            } = path.image()?.unwrap();
            assert!(admitted);
            assert_eq!(reversed, Some(false));
            let phases = observation.phases(NativePhaseKind::PreparedInput);
            let grid = phases
                .iter()
                .find(|phase| matches!(phase.mapping.method(), Some("hgridshift" | "gridshift")))
                .unwrap();
            let output = observation
                .phases(NativePhaseKind::KernelOutput)
                .into_iter()
                .find(|phase| {
                    phase.mapping.identity() == grid.mapping.identity()
                        && phase.mapping.direction() == grid.mapping.direction()
                })
                .unwrap()
                .point;
            assert!(
                (output.x - grid.point.x).abs() + (output.y - grid.point.y).abs() > 1e-12,
                "a zero field or fallback-only execution is not the real reader path"
            );
            if source_crs == "EPSG:2759" || target_crs == "EPSG:2759" {
                let Backend::Native { table } = &program.backend else {
                    unreachable!();
                };
                assert!(
                    table.stages().iter().any(|stage| matches!(
                        stage.kernel.projection(),
                        Some(Projection::Tmerc(_))
                    )),
                    "the projected control must execute the actual Tmerc prefix or suffix"
                );
            }
            for actual in [observation.mapped(), first.mapped()] {
                for (axis, value) in image[..2].iter().zip([actual.x, actual.y]) {
                    assert!(axis.lower() <= value && value <= axis.upper());
                }
            }
            let image = held
                .coordinate_box_image_observed(parcel, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            assert!(
                held.coordinate_boxes_regularity_observed(&[(parcel, &observation)])?
                    .is_some()
            );
            assert_eq!(held.selection_policy_receipt(), Some(receipt));
            Ok(())
        })
        .unwrap();
}
