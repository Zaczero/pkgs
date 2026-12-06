//! Source-linked grid subdivision nominations from the actual held operation.
//!
//! Reader lattices split line queries before effective native stencil visits.
//! Native strata then nominate cuts in the same original coordinate segment.
//! Neither these cuts nor an empty result admit a source interior or an image.

use super::{AffinePhase, Backend, StageProgram};
use crate::crs::space_transform::SpaceCoordinateRequest;
use crate::crs::{
    CoordinateObservation, GridPhase, GridView, InspectionOutcome, NativeGridNode, NativePhaseKind,
    NativePhaseMap, SelectionPolicyReceipt, StageEvent, StageFamily,
};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Point, interpolate_f64, same_topological_coordinate};

/// Availability of source-linked nominations for the encountered grid lookups.
///
/// `Known` covers only grid subdivision, not map continuity, selected-domain
/// admission, interpolation validity, inverse convergence or image containment.
/// `Unknown` retains useful earlier cuts; it is never an empty-image verdict.
/// A separately admitted source does not require a known nomination schedule.
pub(crate) enum GridSubdivision {
    Known(Vec<f64>),
    Unknown(Vec<f64>),
}

/// Absence of grid stages in every actual held-operation program.
///
/// This is not a domain, continuity or coordinate-publication proof. A caller
/// retaining the fact across operation execution must recheck the same request's
/// selection policy before using it.
pub(crate) struct NoGridStages<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
}

impl NoGridStages<'_, '_> {
    /// Reject a fact captured before a change to the held selection policy.
    pub(crate) fn check(&self) -> Result<()> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Prove that no actual fixed or adaptive candidate program contains a grid.
    ///
    /// Incomplete inspection, unclassified stages and external point motion are
    /// unknown. The fact issues no geometric input, domain or target admission.
    pub(crate) fn no_grid_stages(&self) -> Result<Option<NoGridStages<'_, 'request>>> {
        StageProgram::capture(self)?.no_grid_stages()
    }
}

impl<'map, 'request> StageProgram<'map, 'request> {
    /// Absence under this captured program, without another stage inspection.
    pub(super) fn no_grid_stages(&self) -> Result<Option<NoGridStages<'map, 'request>>> {
        let absent = if self.external_motion {
            false
        } else {
            match &self.backend {
                Backend::Identity | Backend::Local => true,
                Backend::Native { table } => {
                    self.native_programs().is_some()
                        && table.stages().iter().all(|stage| {
                            !matches!(stage.family, StageFamily::Grid | StageFamily::Unclassified)
                        })
                },
            }
        };
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(absent.then_some(NoGridStages {
            request: self.request,
            receipt: self.receipt,
        }))
    }
}

impl GridSubdivision {
    pub(crate) fn parameters(&self) -> &[f64] {
        match self {
            Self::Known(parameters) | Self::Unknown(parameters) => parameters,
        }
    }

    pub(crate) const fn is_known(&self) -> bool {
        matches!(self, Self::Known(_))
    }
}

impl SpaceCoordinateRequest<'_> {
    /// Nominate source-coordinate fractions at effective native grid boundaries.
    ///
    /// `source` is an admitted finite straight segment in input XY coordinates,
    /// not a spherical chord or a pair of arclength parameters. A supplied
    /// record's authentic height is retained by the initial execution; missing
    /// required height leaves this capability unresolved. Native execution
    /// supplies the actual observed path; this method never selects a prefix.
    pub(crate) fn grid_subdivision(&self, source: [Point; 2]) -> Result<GridSubdivision> {
        if self.is_coordinate_identity() || self.in_core_operation().is_some() {
            return Ok(GridSubdivision::Known(Vec::new()));
        }
        if !self.can_observe_subdivision_source(source[0])? {
            return Ok(GridSubdivision::Unknown(Vec::new()));
        }
        // Execution can open a deferred reader. Capture resolved stage facts
        // afterward, rather than retaining the pre-open scalar frame.
        let observation = self.observe_sample(source[0])?;
        StageProgram::capture(self)?.grid_subdivision(source, &observation)
    }
}

impl StageProgram<'_, '_> {
    fn grid_subdivision(
        &self,
        source: [Point; 2],
        observation: &CoordinateObservation<'_, '_>,
    ) -> Result<GridSubdivision> {
        let table = match &self.backend {
            Backend::Identity | Backend::Local => return Ok(GridSubdivision::Known(Vec::new())),
            Backend::Native { table } => table,
        };
        let Some(walk) = table.complete_walk() else {
            return Ok(GridSubdivision::Unknown(Vec::new()));
        };
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if table
            .stages()
            .iter()
            .all(|stage| !matches!(stage.family, StageFamily::Grid | StageFamily::Unclassified))
        {
            return Ok(GridSubdivision::Known(Vec::new()));
        }
        if table
            .stages()
            .iter()
            .any(|stage| stage.family == StageFamily::AdaptiveSelection)
        {
            return Ok(GridSubdivision::Unknown(Vec::new()));
        }
        let lookups = observation.phases(NativePhaseKind::Lookup {
            phase: 0,
            iteration: 0,
        });
        let input = source_bounds(source);
        let mut parameters = Vec::new();
        let mut known = table
            .stages()
            .iter()
            .all(|stage| stage.family != StageFamily::Unclassified);
        for (_, stage) in walk.stages_in_phase(StageEvent::Kernel) {
            if stage.family != StageFamily::Grid {
                continue;
            }
            let Some(lookup) = lookups.iter().find(|lookup| {
                lookup.mapping.identity() == stage.key.identity
                    && lookup.mapping.direction() == stage.key.direction
            }) else {
                known = false;
                continue;
            };
            let Some(affine) = self.affine_phase(&lookup.mapping, input)? else {
                known = false;
                continue;
            };
            known &= nominate_support(&lookup.mapping, &affine, source, &mut parameters)?;
            // Later inverse iterates and auxiliary lookups do not share the
            // initial affine relation. Their absence cannot be inferred here.
            known &= stage.key.direction > 0
                && observation
                    .trace()
                    .horizontal_stages()
                    .filter(|sample| sample.identity == stage.key.identity && sample.event == 3)
                    .all(|sample| {
                        sample.phase == Some(crate::crs::GridPhase::Main) && sample.iteration == 0
                    });
        }
        parameters
            .retain(|parameter| parameter.is_finite() && *parameter > 0.0 && *parameter < 1.0);
        parameters.sort_unstable_by(f64::total_cmp);
        parameters.dedup_by(|a, b| same_topological_coordinate(*a, *b));
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(if known {
            GridSubdivision::Known(parameters)
        } else {
            GridSubdivision::Unknown(parameters)
        })
    }
}

/// All unprovided lanes remain unbounded; ancillary height is not fabricated.
const fn source_bounds(source: [Point; 2]) -> [Interval; 4] {
    let [a, b] = source;
    [
        Interval::from_bounds(a.x.min(b.x), a.x.max(b.x)),
        Interval::from_bounds(a.y.min(b.y), a.y.max(b.y)),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
    ]
}

fn nominate_support(
    mapping: &NativePhaseMap<'_, '_>,
    affine: &AffinePhase,
    source: [Point; 2],
    output: &mut Vec<f64>,
) -> Result<bool> {
    let [x, y, _, _] = affine.bounds;
    if ![x.lower(), y.lower(), x.upper(), y.upper()]
        .iter()
        .all(|value| value.is_finite())
    {
        return Ok(false);
    }
    // A point query lends every reader's hierarchy without scanning the area
    // of a long diagonal's bounding rectangle.
    let mut partitions = vec![0.0, 1.0];
    let mut reader_lattices_known = true;
    let metadata = mapping.visit_grid_window(
        GridPhase::Main,
        [x.lower(), y.lower(), x.lower(), y.lower()],
        |view| {
            if let GridView::Node(node) = view {
                reader_lattices_known &= nominate_reader(&node, affine, source, &mut partitions)?;
            }
            Ok(())
        },
    )?;
    if !reader_lattices_known
        || !matches!(
            metadata,
            (
                InspectionOutcome::Complete,
                Some(InspectionOutcome::Complete)
            )
        )
    {
        return Ok(false);
    }
    partitions.sort_unstable_by(f64::total_cmp);
    partitions.dedup_by(|a, b| same_topological_coordinate(*a, *b));
    let program = StageProgram::capture(mapping.request())?;
    let mut complete = true;
    let [start, end] = source;
    for &[from, to] in partitions.array_windows::<2>() {
        let segment = [from, to].map(|fraction| {
            Point::new_raw_xy(
                interpolate_f64(start.x, end.x, fraction),
                interpolate_f64(start.y, end.y, fraction),
            )
        });
        let Some(piece) = program.affine_phase(mapping, source_bounds(segment))? else {
            complete = false;
            continue;
        };
        let [x, y, _, _] = piece.bounds;
        // Keep each work-partition boundary strictly inside its query. Otherwise
        // a real stencil cut coincident with that partition could be mistaken
        // for a query edge. Query edges themselves are not primitive progress.
        let window = [
            x.lower().next_down(),
            y.lower().next_down(),
            x.upper().next_up(),
            y.upper().next_up(),
        ];
        if !window.iter().all(|value| value.is_finite()) {
            complete = false;
            continue;
        }
        let [wx0, wy0, wx1, wy1] = window;
        let inspection = mapping.visit_grid_window(GridPhase::Main, window, |view| {
            if let GridView::Support(support) = view {
                let [sx0, sy0, sx1, sy1] = *support.region();
                for (axis, (region, [first, last])) in
                    [([sx0, sx1], [wx0, wx1]), ([sy0, sy1], [wy0, wy1])]
                        .into_iter()
                        .enumerate()
                {
                    output.extend(affine.coordinate_events(
                        source,
                        axis,
                        region.into_iter().filter(|&value| {
                            !same_topological_coordinate(value, first)
                                && !same_topological_coordinate(value, last)
                        }),
                    )?);
                }
            }
            Ok(())
        })?;
        complete &= matches!(
            inspection,
            (
                InspectionOutcome::Complete,
                Some(InspectionOutcome::Complete)
            )
        );
    }
    Ok(complete)
}

/// Reader lattice lines partition work only; effective strata supply the cuts.
fn nominate_reader(
    node: &NativeGridNode<'_>,
    affine: &AffinePhase,
    source: [Point; 2],
    partitions: &mut Vec<f64>,
) -> Result<bool> {
    if node.is_null() {
        return Ok(true);
    }
    let [columns, rows] = node.dimensions();
    let extent = node.extent();
    let [x_start, y_start, _, _, x_step, y_step] = *extent;
    if !extent.iter().all(|value| value.is_finite())
        || columns <= 0
        || rows <= 0
        || x_step <= 0.0
        || y_step <= 0.0
    {
        return Ok(false);
    }
    let [x, y, _, _] = affine.bounds;
    for (axis, (length, start, spacing, range)) in
        [(columns, x_start, x_step, x), (rows, y_start, y_step, y)]
            .into_iter()
            .enumerate()
    {
        if length < 2 {
            continue;
        }
        let periodic;
        let shifts: &[_] = if axis == 0 && node.is_geographic() {
            let period = node.longitude_period().unwrap_or(std::f64::consts::TAU);
            periodic = [-period, 0.0, period];
            &periodic
        } else {
            &[0.0]
        };
        for &shift in shifts {
            let origin = start + shift;
            if !origin.is_finite() {
                return Ok(false);
            }
            let last = i64::from(length).wrapping_sub(1).wrapping_mul(2);
            let begin = (((range.lower() - origin) / spacing * 2.0).floor() as i64).clamp(0, last);
            let end = (((range.upper() - origin) / spacing * 2.0).ceil() as i64).clamp(0, last);
            partitions.extend(affine.coordinate_events(
                source,
                axis,
                (begin..=end).filter_map(|index| {
                    let value = origin + (index as f64 * 0.5) * spacing;
                    value.is_finite().then_some(value)
                }),
            )?);
        }
    }
    Ok(true)
}

#[cfg(test)]
pub(super) mod tests {
    use std::ffi::CString;

    use pyo3::prelude::*;
    use pyo3::types::PyTuple;

    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::runtime::{ConfigUpdate, configure_runtime};
    use crate::crs::space_transform::SpaceCoordinateTransform;
    use crate::geometry::Bounds;
    use crate::geometry::space::{GeometryModel, Space};

    pub(in crate::crs::space_transform::stages) fn fixture<'py>(
        py: Python<'py>,
        build: &str,
    ) -> (Bound<'py, PyAny>, Space) {
        let (owner, path) = fixture_path(py, build);
        let source = Space::planar(Frame::Crs(
            format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
        ));
        (owner, source)
    }

    fn fixture_path<'py>(py: Python<'py>, build: &str) -> (Bound<'py, PyAny>, String) {
        // The native reader fixture owns the actual GeoTIFF page encoding.
        let code = CString::new(format!(
            "{}\n{}\n{}",
            include_str!("../../transformer/request/grid_fixture.py"),
            include_str!("subdivision/child_fields.py"),
            r"
def bump():
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-subdivision-')
    path = Path(owner.name) / 'bump.tif'
    values = np.zeros((2, 9, 2), dtype=np.float32)
    values[:, 1, 0] = 3600 / 1024
    with tifffile.TiffWriter(path) as writer:
        _page(writer, 'bump', 0.5, values,
              ['latitude_offset', 'longitude_offset'], 'HORIZONTAL_OFFSET',
              origin=(0.0, 0.5))
    return owner, str(path)

def triangle():
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-triangle-')
    path = Path(owner.name) / 'triangle.tif'
    values = np.zeros((2, 3, 2), dtype=np.float32)
    values[:, 1, 0] = 3600 * 1e-10
    with tifffile.TiffWriter(path) as writer:
        _page(writer, 'triangle', 1.0, values,
              ['latitude_offset', 'longitude_offset'], 'HORIZONTAL_OFFSET',
              origin=(0.0, 1.0))
    return owner, str(path)

def missing():
    owner = tempfile.TemporaryDirectory(prefix='gometry-grid-missing-')
    return owner, horizontal(owner.name, missing=True, parent_missing=True)

"
        ))
        .unwrap();
        let module = PyModule::from_code(
            py,
            &code,
            c"<grid-subdivision-fixture>",
            c"grid_subdivision_fixture",
        )
        .unwrap();
        let fixture = if matches!(build, "jump" | "continuous_child" | "mixed_child") {
            module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), build))
                .unwrap()
        } else if build == "adaptive_no_fallback" {
            module
                .getattr("adaptive_no_fallback")
                .unwrap()
                .call1((module.getattr("_page").unwrap(),))
                .unwrap()
        } else if matches!(
            build,
            "adaptive_zero" | "adaptive_shift" | "adaptive_missing"
        ) {
            module
                .getattr("adaptive_alabama")
                .unwrap()
                .call1((
                    module.getattr("_page").unwrap(),
                    build == "adaptive_zero",
                    build == "adaptive_missing",
                ))
                .unwrap()
        } else if matches!(build, "islands" | "folded_islands") {
            module
                .getattr("island_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), build == "folded_islands"))
                .unwrap()
        } else {
            module.getattr(build).unwrap().call0().unwrap()
        }
        .cast_into::<PyTuple>()
        .unwrap();
        let owner = fixture.get_item(0).unwrap();
        let path: String = fixture.get_item(1).unwrap().extract().unwrap();
        (owner, path)
    }

    /// Drop native operations/caches before removing the uniquely owned grid file.
    struct AdaptiveFixture<'py> {
        operation: SpaceCoordinateTransform,
        _restore: RestoreRuntime,
        _owner: Bound<'py, PyAny>,
    }

    struct RestoreRuntime(crate::crs::RuntimeConfig);
    impl Drop for RestoreRuntime {
        fn drop(&mut self) {
            configure_runtime(
                ConfigUpdate::Set(self.0.search_paths.clone()),
                ConfigUpdate::Set(self.0.user_writable_directory.clone()),
            )
            .expect("restore native resource search configuration");
        }
    }

    fn adaptive_fixture<'py>(py: Python<'py>, build: &str) -> AdaptiveFixture<'py> {
        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let (owner, path) = fixture_path(py, build);
        let restore = RestoreRuntime((*previous.config).clone());
        let directory = std::path::Path::new(&path)
            .parent()
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        configure_runtime(
            ConfigUpdate::Set(Some(vec![directory])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4269")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4152")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, crate::crs::TransformOptions {
                accuracy: (build == "adaptive_no_fallback")
                    .then(|| crate::NonNegative::try_new("accuracy", 0.05).unwrap()),
                allow_ballpark: Some(build != "adaptive_no_fallback"),
                only_best: Some(false),
                ..Default::default()
            })
            .unwrap();
        AdaptiveFixture {
            operation,
            _restore: restore,
            _owner: owner,
        }
    }

    #[rstest::rstest]
    #[case::before_event(2010.0, true, false)]
    #[case::event_predecessor(2020.0_f64.next_down(), true, false)]
    #[case::at_event(2020.0, false, false)]
    #[case::event_successor(2020.0_f64.next_up(), false, false)]
    #[case::after_event(2025.0, false, false)]
    #[case::inverse_before_event(2010.0, true, true)]
    #[case::inverse_event_predecessor(2020.0_f64.next_down(), true, true)]
    #[case::inverse_at_event(2020.0, false, true)]
    #[case::inverse_event_successor(2020.0_f64.next_up(), false, true)]
    #[case::inverse_after_event(2025.0, false, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute actual time-gated native readers")]
    fn native_grid_time_bracket_keeps_inactive_reader_availability_independent(
        #[case] epoch: f64,
        #[case] active: bool,
        #[case] inverse: bool,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, path) = fixture_path(py, "bump");
            // Retain the real dynamic datum's epoch admission and the authored
            // longitude/latitude axes, distinct from the WGS84 hub.
            let source = format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs");
            let mut bound: serde_json::Value =
                serde_json::from_str(&crate::crs::to_projjson(&source).unwrap()).unwrap();
            let dynamic: serde_json::Value =
                serde_json::from_str(&crate::crs::to_projjson("EPSG:9000").unwrap()).unwrap();
            bound["source_crs"]["name"] = serde_json::json!("ITRF2014 temporal-grid source");
            bound["source_crs"]["datum"] = dynamic
                .get("datum")
                .expect("the actual ITRF2014 CRS supplies its dynamic datum")
                .clone();
            bound["target_crs"] =
                serde_json::from_str(&crate::crs::to_projjson("OGC:CRS84").unwrap()).unwrap();
            bound["transformation"]["name"] =
                serde_json::json!("Time-gated native horizontal grid");
            // A PROJ-based method is a complete CRS-to-CRS operation: native
            // does not synthesize axis/unit wrappers around this string. Both
            // endpoint CRSs here use longitude/latitude degrees.
            bound["transformation"]["method"] = serde_json::json!({
                "name": format!(
                    "PROJ-based operation method: +proj=pipeline \
                     +step +proj=unitconvert +xy_in=deg +xy_out=rad \
                     +step +proj=hgridshift +grids={path} +t_epoch=2020 +t_final=2030 \
                     +step +proj=unitconvert +xy_in=rad +xy_out=deg"
                ),
            });
            bound["transformation"]["parameters"] = serde_json::json!([]);
            let bound: crate::Crs = bound.to_string().into();
            let (source, target) = if inverse {
                (
                    Space::planar(Frame::new(Some("OGC:CRS84".into()), Some(epoch)).unwrap()),
                    Space::planar(Frame::Crs(bound)),
                )
            } else {
                (
                    Space::planar(Frame::new(Some(bound), Some(epoch)).unwrap()),
                    Space::planar(Frame::Crs("OGC:CRS84".into())),
                )
            };
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                .unwrap()
                .with_request(|held| {
                    let seed = Point::new_raw_xy(0.5, 0.25);
                    let observation = held.observe_sample(seed)?;
                    let inputs = observation.phases(NativePhaseKind::PreparedInput);
                    let grid_input = inputs
                        .iter()
                        .find(|phase| phase.mapping.method() == Some("hgridshift"))
                        .expect("the authored bound datum executes its time-gated grid callback");
                    assert_eq!(grid_input.mapping.direction(), if inverse { -1 } else { 1 },);
                    approx::assert_abs_diff_eq!(
                        grid_input.point.x,
                        seed.x.to_radians(),
                        epsilon = 1e-15
                    );
                    approx::assert_abs_diff_eq!(
                        grid_input.point.y,
                        seed.y.to_radians(),
                        epsilon = 1e-15
                    );
                    assert_eq!(grid_input.coordinate[3], Some(epoch));
                    let phases = observation.phases(NativePhaseKind::Lookup {
                        phase: 0,
                        iteration: 0,
                    });
                    assert_eq!(
                        !phases.is_empty(),
                        active,
                        "the actual callback must enter its reader only before the event"
                    );
                    if active {
                        let expected = seed.y + (if inverse { -1.0 } else { 1.0 }) / 1024.0;
                        approx::assert_abs_diff_eq!(
                            observation.mapped().x,
                            seed.x,
                            epsilon = 1e-13
                        );
                        approx::assert_abs_diff_eq!(
                            observation.mapped().y,
                            expected,
                            epsilon = 1e-10
                        );
                    } else {
                        approx::assert_abs_diff_eq!(
                            observation.mapped().x,
                            seed.x,
                            epsilon = 1e-13
                        );
                        approx::assert_abs_diff_eq!(
                            observation.mapped().y,
                            seed.y,
                            epsilon = 1e-13
                        );
                    }
                    let bounds = Bounds::new_raw(0.49, 0.24, 0.51, 0.26);
                    let image = held
                        .coordinate_box_image_observed(bounds, &observation)?
                        .expect("reader activation and actual epoch policy qualify together");
                    assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
                    if !active {
                        assert_eq!(image.geometric_reversed, Some(false));
                        for point in [
                            seed,
                            Point::new_raw_xy(0.49, 0.24),
                            Point::new_raw_xy(0.51, 0.26),
                        ] {
                            let actual = held.map_sample_xy(point)?;
                            approx::assert_abs_diff_eq!(actual.x, point.x, epsilon = 1e-13);
                            approx::assert_abs_diff_eq!(actual.y, point.y, epsilon = 1e-13);
                        }
                    }
                    Ok(())
                })
                .unwrap();
        });
    }

    #[rstest::rstest]
    #[case::nonzero("adaptive_shift", false)]
    #[case::zero("adaptive_zero", true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn adaptive_complete_candidate_covers_keep_fallback_and_require_a_common_map(
        #[case] build: &str,
        #[case] same_map: bool,
    ) {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let fixture = adaptive_fixture(py, build);
            fixture.operation.with_request(|held| {
                let program = StageProgram::capture(held)?;
                let super::super::program::NativePrograms::Alternatives(programs) = program.native_programs()
                    .expect("complete actual factory enumeration") else {
                    panic!("the positive requires the actual adaptive root");
                };
                assert!(programs.len() >= 2, "a fixed or fabricated single alternative cannot pass");
                assert!(matches!(program.fallback, Some(crate::crs::DispatcherFallback::Candidate { ordinal })
                    if programs.iter().any(|program| program.root.key.candidate == ordinal)));
                for program in &programs {
                    let context = program.root.invocation.expect("checked actual alternative invocation");
                    assert!(!context.requires_input_time);
                    assert!(context.coordinate_epoch.is_none());
                }
                let seed = Point::new_raw_xy(-87.0, 32.0);
                let observation = held.observe_sample(seed)?;
                assert!(observation.trace().selected_candidate().is_some());
                assert!(observation.phases(NativePhaseKind::PreparedInput).iter().any(|phase| {
                    matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                }), "the positive must execute the actual catalog grid, not only ballpark");
                assert!(matches!(held.grid_subdivision([
                    Point::new_raw_xy(-87.01, 31.99),
                    Point::new_raw_xy(-86.99, 32.01),
                ])?, GridSubdivision::Unknown(_)),
                    "adaptive subdivision nominations can be unavailable independently of complete source-domain admission");
                let actual = observation.mapped();
                if !same_map {
                    assert!(actual.y > seed.y + 1.0 / 8192.0);
                }
                let original = Bounds::new_raw(-88.0, 31.0, -86.0, 33.0);
                let requested = Bounds::new_raw(-87.01, 31.99, -86.99, 32.01);
                let cover = held.coordinate_source_cover(original, requested)?
                    .expect("EVERY captured candidate has a complete conditional law");
                let retained = cover.source_bounds()?.expect("the active grid contributes");
                assert!(retained.minx() <= seed.x && seed.x <= retained.maxx());
                assert!(retained.miny() <= seed.y && seed.y <= retained.maxy());
                assert!(retained.maxx() - retained.minx() < 0.1);
                assert!(retained.maxy() - retained.miny() < 0.1);
                assert_eq!(held.coordinate_box_regularity(original)?
                    .map(|proof| proof.reversed()).transpose()?, same_map.then_some(false),
                    "choice coverage, invocation, domains and one exact map are independent from union");
                let image = held.coordinate_box_image(original, seed)?
                    .expect("all conditional images form a complete finite union");
                assert!(image.image[0].lower() <= actual.x && actual.x <= image.image[0].upper());
                assert!(image.image[1].lower() <= actual.y && actual.y <= image.image[1].upper());
                assert_eq!(image.geometric_reversed, Some(false));
                assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY,
                    "an authentic first success plus the complete reader law can exclude the different fallback");
                // The same actual dispatcher falls back outside ALL US areas.
                let outside = Point::new_raw_xy(15.0, 0.0);
                let fallback = held.observe_sample(outside)?;
                assert!(fallback.trace().selected_candidate().is_some());
                assert!(fallback.phases(NativePhaseKind::PreparedInput).iter().all(|phase| {
                    !matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                }));
                approx::assert_abs_diff_eq!(fallback.mapped().x, outside.x, epsilon = 1e-12);
                approx::assert_abs_diff_eq!(fallback.mapped().y, outside.y, epsilon = 1e-12);
                let outside_cover = held.coordinate_source_cover(
                    Bounds::new_raw(14.9, -0.1, 15.1, 0.1),
                    Bounds::new_raw(14.99, -0.01, 15.01, 0.01),
                )?.expect("fallback remains even outside its nomination rectangle");
                let outside_bounds = outside_cover.source_bounds()?.expect("not a false empty grid preimage");
                assert!(outside_bounds.minx() <= outside.x && outside.x <= outside_bounds.maxx());
                Ok(())
            }).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn adaptive_missing_grid_law_cannot_be_replaced_by_one_successful_fallback() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let fixture = adaptive_fixture(py, "adaptive_missing");
            fixture
                .operation
                .with_request(|held| {
                    let observation = held.observe_sample(Point::new_raw_xy(-87.0, 32.0))?;
                    assert!(observation.trace().selected_candidate().is_some());
                    assert!(
                        observation
                            .phases(NativePhaseKind::PreparedInput)
                            .iter()
                            .all(|phase| {
                                !matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                            }),
                        "failed candidates cannot become successful selected phase maps"
                    );
                    assert!(
                        held.coordinate_source_cover(
                            Bounds::new_raw(-87.1, 31.9, -86.9, 32.1),
                            Bounds::new_raw(-87.01, 31.99, -86.99, 32.01),
                        )?
                        .is_none(),
                        "one incomplete actual branch keeps the whole union Unknown"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn adaptive_equal_candidate_maps_do_not_admit_an_uncovered_dispatcher_window() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let fixture = adaptive_fixture(py, "adaptive_no_fallback");
            fixture.operation.with_request(|held| {
                // Open each reader only by executing the complete real dispatcher
                // in its own eligible state area, never by invoking its PJ.
                for seed in [Point::new_raw_xy(-87.0, 32.0), Point::new_raw_xy(-112.0, 34.0)] {
                    let observation = held.observe_sample(seed)?;
                    assert!(observation.phases(NativePhaseKind::PreparedInput).iter().any(|phase| {
                        matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                    }));
                }
                let program = StageProgram::capture(held)?;
                assert!(matches!(program.native_programs(),
                    Some(super::super::program::NativePrograms::Alternatives(programs)) if programs.len() >= 2));
                assert_eq!(program.fallback, Some(crate::crs::DispatcherFallback::Absent));
                let gap = Bounds::new_raw(-100.1, 39.9, -99.9, 40.1);
                assert!(held.coordinate_source_cover(gap, gap)?
                    .expect("the complete native nomination and fallback facts are available")
                    .source_bounds()?.is_none(),
                    "neither spatially impossible candidate can execute and no fallback exists");
                assert!(held.coordinate_box_regularity(gap)?.is_none(),
                    "equal candidate maps and domains do not prove that native chooses any of them");
                let failed = held.observe_source_execution(Point::new_raw_xy(-100.0, 40.0))?;
                assert!(matches!(failed.outcome().unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Projection(_))),
                    "outside both nomination areas, native has no permitted fallback: {:?}",
                    failed.outcome());
                Ok(())
            }).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn failed_first_grid_execution_lends_strata_without_a_successful_raw_output() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "bump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                .unwrap()
                .with_request(|held| {
                    let seed = Point::new_raw_xy(-1.0, 0.25);
                    let observation = held.observe_source_execution(seed)?;
                    assert!(
                        observation.outcome().is_err(),
                        "the first source point is outside every reader"
                    );
                    assert!(
                        observation
                            .phases(NativePhaseKind::KernelOutput)
                            .iter()
                            .all(|phase| {
                                !matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                            }),
                        "a failed grid kernel cannot supply a successful raw output",
                    );
                    let bounds = Bounds::new_raw(-1.0, 0.2, 1.0, 0.3);
                    assert!(
                        held.forward_grid_partition_observed(
                            bounds,
                            Point::new_raw_xy(0.0, 0.25),
                            &observation
                        )?
                        .is_none(),
                        "another source seed cannot borrow this execution"
                    );
                    let partition = held
                        .forward_grid_partition_observed(bounds, seed, &observation)?
                        .expect("actual lookup/prepared input survives terminal failure");
                    let error = observation.into_outcome().unwrap_err();
                    assert!(
                        matches!(
                            error.kind(),
                            crate::error::ErrorKind::Geometry(
                                crate::geometry::GeometryErrorKind::Projection(_)
                            )
                        ),
                        "the failed actual grid lookup retains its coordinate error: {error:?}"
                    );
                    assert!(
                        partition.complete,
                        "partition lifetime belongs to the held request, not its consumed trace"
                    );
                    assert!(partition.cells.iter().any(|cell| !cell.defined_xy));
                    assert!(
                        partition
                            .cells
                            .iter()
                            .any(|cell| cell.defined_xy && cell.image.is_some()),
                        "the failed old endpoint cannot hide the retained interior grid image"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[rstest::rstest]
    #[case::forward(false)]
    #[case::inverse(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn fixed_grid_directional_covers_compose_a_nonlinear_tail(#[case] inverse: bool) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, path) = fixture_path(py, "bump");
            let source = Space::planar(Frame::Crs(if inverse {
                "OGC:CRS84".into()
            } else {
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into()
            }));
            let target = Space::planar(Frame::Crs(
                format!(
                    "+proj=gnom +lon_0=2 +lat_0=0.25 {} +units=m +type=crs",
                    if inverse {
                        format!("+ellps=WGS84 +nadgrids={path}")
                    } else {
                        "+datum=WGS84".into()
                    },
                )
                .into(),
            ));
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                .unwrap()
                .with_request(|held| {
                    let seed = Point::new_raw_xy(2.0, 0.25);
                    let observation = held.observe_source_execution(seed)?;
                    assert!(
                        observation
                            .phases(NativePhaseKind::PreparedInput)
                            .iter()
                            .any(|phase| {
                                matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                                    && (phase.mapping.direction() < 0) == inverse
                            }),
                        "the actual selected operation must execute this directional grid",
                    );
                    observation.into_outcome()?;
                    let original = Bounds::new_raw(0.2, 0.1, 3.8, 0.4);
                    let cover = held
                        .coordinate_source_cover(
                            original,
                            Bounds::new_raw(-1000.0, -1000.0, 1000.0, 1000.0),
                        )?
                        .expect(
                            "the opened fixed reader and actual directional Gnomonic tail compose",
                        );
                    let retained = cover
                        .source_bounds()?
                        .expect("the origin has a finite successful contribution");
                    assert!(retained.minx() <= seed.x && seed.x <= retained.maxx());
                    assert!(retained.miny() <= seed.y && seed.y <= retained.maxy());
                    assert!(
                        retained.maxx() - retained.minx() < 0.1,
                        "a whole-input fallback must not pass"
                    );
                    assert_eq!(cover.regularity()?, Some(false));
                    let image = held
                        .coordinate_box_image(original, seed)?
                        .expect("the same grid fact owner composes a whole finite nonlinear image");
                    assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
                    assert_eq!(image.geometric_reversed, Some(false));
                    for (x, y) in [(0.2, 0.1), (0.5, 0.25), (2.0, 0.25), (3.8, 0.4)] {
                        let point = held.map_sample_xy(Point::new_raw_xy(x, y))?;
                        assert!(
                            image.image[0].lower() <= point.x && point.x <= image.image[0].upper()
                        );
                        assert!(
                            image.image[1].lower() <= point.y && point.y <= image.image[1].upper()
                        );
                    }
                    let outside = held
                        .coordinate_source_cover(
                            Bounds::new_raw(-2.0, 0.1, -1.0, 0.4),
                            Bounds::new_raw(-1000.0, -1000.0, 1000.0, 1000.0),
                        )?
                        .expect(
                            "complete native Outside strata prove an empty finite-success preimage",
                        );
                    assert!(outside.source_bounds()?.is_none());
                    assert!(
                        outside.regularity()?.is_none(),
                        "empty has no geometric orientation"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn fixed_grid_cover_keeps_nonlinear_preparation_and_publication_frames() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, path) = fixture_path(py, "bump");
            let source = Space::planar(Frame::Crs(format!(
                "+proj=merc +ellps=WGS84 +nadgrids={path} +k_0=0.8 +x_0=700 +y_0=900 +units=km +type=crs",
            ).into()));
            let target = Space::planar(Frame::Crs(
                "+proj=gnom +datum=WGS84 +lon_0=2.8 +lat_0=0.33 +units=m +type=crs".into(),
            ));
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                .unwrap()
                .with_request(|held| {
                    let seed = Point::new_raw_xy(250.0, 30.0);
                    let observation = held.observe_sample(seed)?;
                    let phases = observation.phases(NativePhaseKind::PreparedInput);
                    for (method, direction) in [("merc", -1), ("hgridshift", 1), ("gnom", 1)] {
                        assert!(
                            phases.iter().any(|phase| {
                                phase.mapping.method() == Some(method)
                                    && phase.mapping.direction() == direction
                            }),
                            "this control must capture the actual {method}/{direction} occurrence"
                        );
                    }
                    let requested = Bounds::new_raw(-1000.0, -1000.0, 1000.0, 1000.0);
                    let actual = observation.mapped();
                    assert!(requested.minx() <= actual.x && actual.x <= requested.maxx());
                    assert!(requested.miny() <= actual.y && actual.y <= requested.maxy());
                    let original = Bounds::new_raw(200.0, 20.0, 300.0, 40.0);
                    let cover = held
                        .coordinate_source_cover(original, requested)?
                        .expect("inverse Mercator, grid and Gnomonic compose one source cover");
                    let retained = cover
                        .source_bounds()?
                        .expect("the captured seed contributes");
                    assert!(retained.minx() <= seed.x && seed.x <= retained.maxx());
                    assert!(retained.miny() <= seed.y && seed.y <= retained.maxy());
                    assert!(
                        retained.maxx() - retained.minx() < 10.0,
                        "the preimage remains in source kilometres, including false origins and k0"
                    );
                    assert_eq!(cover.regularity()?, Some(false));
                    assert!(
                        !held
                            .coordinate_boxes_regularity(&[original])?
                            .expect("the complete three-kernel piece is on one regular bank")
                            .reversed()?
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn missing_grid_stencils_remain_unknown_instead_of_proved_empty() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "missing");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                .unwrap()
                .with_request(|held| {
                    let observation = held.observe_source_execution(Point::new_raw_xy(0.0, 0.0))?;
                    observation.outcome().unwrap_err();
                    assert!(
                        held.coordinate_source_cover(
                            Bounds::new_raw(-0.00001, -0.00001, 0.00001, 0.00001),
                            Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
                        )?
                        .is_none(),
                        "MissingSamples does not prove no finite successful contribution"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[rstest::rstest]
    #[case::same_translation("islands", true)]
    #[case::different_folding_translations("folded_islands", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn disconnected_grid_pieces_need_a_common_field_law_not_local_parity(
        #[case] field: &str,
        #[case] common: bool,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, field);
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
                .with_request(|held| {
                    let left = Point::new_raw_xy(-1.25, 0.0);
                    let right = Point::new_raw_xy(1.25, 0.0);
                    let left_image = held.map_sample_xy(left)?;
                    let right_image = held.map_sample_xy(right)?;
                    let pieces = [
                        Bounds::new_raw(-1.3, -0.1, -1.2, 0.1),
                        Bounds::new_raw(1.2, -0.1, 1.3, 0.1),
                    ];
                    for piece in pieces {
                        assert!(!held.coordinate_box_regularity(piece)?
                            .expect("each complete piece is locally regular with positive orientation")
                            .reversed()?);
                    }
                    let proof = held.coordinate_boxes_regularity(&pieces)?;
                    assert_eq!(proof.map(|proof| proof.reversed()).transpose()?, common.then_some(false),
                        "undefined discarded gaps need neither admission nor a fabricated bridge");
                    let partition = held.forward_grid_partition(
                        Bounds::new_raw(-1.3, -0.1, 1.3, 0.1), left,
                    )?.expect("the actual held grid owns both islands and its undefined gap");
                    assert!(partition.complete);
                    let working = partition.working_cells()?
                        .expect("the actual lookup prefix supplies complete source-input products");
                    let retained = working.iter().filter(|cell| {
                        pieces.iter().any(|&piece| cell.scope_inputs(piece).is_some())
                    }).collect::<Vec<_>>();
                    assert!(!retained.is_empty());
                    assert!(retained.iter().all(|cell| partition.working_cell(cell).defined_xy),
                        "every current parcel input, including its ties, is locally admitted");
                    for reader in [1, 2] {
                        assert!(retained.iter().any(|cell| partition.working_cell(cell).reader == Some(reader)),
                            "both actual child readers participate in the common-bank question");
                    }
                    assert!(retained.iter().any(|cell| partition.working_cell(cell).open_axes != 3),
                        "native point/line ties are retained, not replaced by midpoint rectangles");
                    let scopes = retained.iter().flat_map(|cell| {
                        pieces.iter().filter_map(move |&piece| cell.scope_inputs(piece))
                    }).collect::<Vec<_>>();
                    assert_eq!(partition.common_source_regularity(&scopes)?, common.then_some(false),
                        "the complete current parcels need a common field law, not matching local parity");
                    assert_eq!(partition.common_source_regularity(&[])?, None);
                    let tie = working.iter().find(|cell| {
                        let native = partition.working_cell(cell);
                        !native.defined_xy && native.open_axes != 3
                    }).expect("the real undefined gap includes conditional native ties");
                    let input = Point::new_raw_xy(tie.native_bounds[0], tie.native_bounds[1]);
                    let (phase, terminal) = partition.lookup.sample_source_execution(input)?;
                    assert!(matches!(phase, crate::crs::PhaseSample::Value(_)));
                    assert!(terminal.is_err(), "the required tie genuinely fails native execution");
                    let mut with_undefined_tie = scopes;
                    with_undefined_tie.push(tie.scope_inputs(Bounds::new_raw(
                        input.x, input.y, input.x, input.y,
                    )).expect("the actual undefined input belongs to this issued working product"));
                    assert_eq!(partition.common_source_regularity(&with_undefined_tie)?, None,
                        "a caller-required undefined tie cannot borrow the neighboring cell's proof");
                    if !common {
                        // Native readers retain their float32 angular offsets.
                        // The negative control needs overlapping translated
                        // parcels, not bit-identical centers after conversion.
                        let mut images = Vec::new();
                        for piece in pieces {
                            let low = held.map_sample_xy(Point::new_raw_xy(piece.minx(), 0.0))?;
                            let high = held.map_sample_xy(Point::new_raw_xy(piece.maxx(), 0.0))?;
                            assert!(low.x < high.x);
                            approx::assert_abs_diff_eq!(low.y, 0.0, epsilon = 0.0);
                            approx::assert_abs_diff_eq!(high.y, 0.0, epsilon = 0.0);
                            images.push([low.x, high.x]);
                        }
                        assert!(images[1][0] < left_image.x && left_image.x < images[1][1]);
                        assert!(images[0][0] < right_image.x && right_image.x < images[0][1]);
                        let overlap =
                            images[0][1].min(images[1][1]) - images[0][0].max(images[1][0]);
                        assert!(
                            overlap > 0.09,
                            "the two 0.1-degree constant-field parcels must genuinely overlap"
                        );
                    }
                    Ok(())
                }).unwrap();
            let target = Space::new(
                Frame::Crs(crs_arc_static("OGC:CRS84")),
                GeometryModel::Spherical,
            )
            .unwrap();
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
                .with_request(|held| {
                    let left = held.observe_sample(Point::new_raw_xy(-1.25,0.0))?;
                    let right = held.observe_sample(Point::new_raw_xy(1.25,0.0))?;
                    let proof = held.coordinate_geographic_boxes_regularity([
                        (Bounds::new_raw(-1.3,-0.1,-1.2,0.1), &left),
                        (Bounds::new_raw(1.2,-0.1,1.3,0.1), &right),
                    ])?;
                    assert_eq!(proof.map(|proof| proof.reversed()).transpose()?, common.then_some(false),
                        "a common geographic output strip cannot repair a fold between actual native readers");
                    Ok(())
                }).unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
    fn no_grid_fact_uses_complete_held_operation_without_a_sample() {
        let local = Space::planar(Frame::None);
        SpaceCoordinateTransform::new(&local, local.clone(), TransformOptions::default())
            .unwrap()
            .with_request(|held| {
                held.no_grid_stages()?
                    .expect("identity has no grid stages")
                    .check()
            })
            .unwrap();
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4807")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4275")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                assert!(!held.is_coordinate_identity());
                let proof = held
                    .no_grid_stages()?
                    .expect("the complete actual NTF angular walk has no grid stage");
                proof.check()?;
                held.map_sample_xy(Point::new_raw_xy(1.0, 1.0))?;
                proof.check()?;
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ/CPython fixtures")]
    fn adaptive_candidate_grid_prevents_whole_operation_absence() {
        let _guard = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        crate::crs::clear_cache();
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let fixture = adaptive_fixture(py, "adaptive_shift");
            fixture
                .operation
                .with_request(|held| {
                    let mut adaptive = false;
                    let mut grid = false;
                    let inspection =
                        held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                            adaptive |= stage.family() == StageFamily::AdaptiveSelection;
                            grid |= stage.family() == StageFamily::Grid;
                            Ok(())
                        })?;
                    assert_eq!(inspection, InspectionOutcome::Complete);
                    assert!(adaptive && grid, "the actual candidate set contains a grid");
                    assert!(held.no_grid_stages()?.is_none());
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn held_grid_subdivision_finds_the_peak_missed_by_integer_stations() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "bump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                    .unwrap();
            operation
                .with_request(|held| {
                    assert!(
                        held.no_grid_stages()?.is_none(),
                        "an actual grid stage cannot lend whole-operation absence"
                    );
                    for station in 0..=4 {
                        let point =
                            held.map_sample_xy(Point::new_raw_xy(f64::from(station), 0.25))?;
                        assert_eq!(point.y, 0.25, "integer stations miss the half-cell peak");
                    }
                    let peak = held.map_sample_xy(Point::new_raw_xy(0.5, 0.25))?;
                    assert!(peak.y > 0.25 + 1.0 / 2048.0);
                    let observation = held.observe_sample(Point::new_raw_xy(0.5, 0.25))?;
                    assert_eq!(observation.mapped(), peak);
                    let lookups = observation.phases(NativePhaseKind::Lookup {
                        phase: 0,
                        iteration: 0,
                    });
                    let lookup = lookups.first().expect("the actual native reader lookup");
                    assert!(matches!(
                        lookup.mapping.method(),
                        Some("hgridshift" | "gridshift")
                    ));
                    let inputs = observation.phases(NativePhaseKind::PreparedInput);
                    let input = inputs
                        .iter()
                        .find(|phase| phase.mapping.identity() == lookup.mapping.identity())
                        .expect("the actual horizontal reader's prepared input");
                    let outputs = observation.phases(NativePhaseKind::KernelOutput);
                    let output = outputs
                        .iter()
                        .find(|phase| phase.mapping.identity() == input.mapping.identity())
                        .expect("the same actual stage's successful raw output");
                    assert_eq!(output.mapping.candidate(), input.mapping.candidate());
                    assert!(output.point.y > input.point.y);
                    let range = lookup
                        .mapping
                        .forward_grid_range([
                            0.0,
                            0.25_f64.to_radians(),
                            4.0_f64.to_radians(),
                            0.25_f64.to_radians(),
                        ])?
                        .expect("the present stencil window has a finite horizontal range");
                    assert!(range.image[1].lower() <= input.point.y);
                    assert!(range.image[1].upper() >= output.point.y);
                    assert!(range.image[1].upper() < std::f64::consts::FRAC_PI_2);
                    let mut slopes = [false; 2];
                    lookup.mapping.visit_grid_window(
                        GridPhase::Main,
                        [
                            0.0,
                            0.25_f64.to_radians(),
                            4.0_f64.to_radians(),
                            0.25_f64.to_radians(),
                        ],
                        |view| {
                            if let GridView::Support(support) = view
                                && let Some(field) = super::super::grid::horizontal_field(&support)
                            {
                                slopes[0] |= field.derivative[1][0].lower() < 0.0;
                                slopes[1] |= field.derivative[1][0].upper() > 0.0;
                                assert!(field.derivative.iter().all(|row| {
                                    row.iter().map(|value| value.abs_upper()).sum::<f64>() < 1.0
                                }));
                            }
                            Ok(())
                        },
                    )?;
                    assert_eq!(slopes, [true, true]);
                    let image = held
                        .coordinate_box_image(
                            crate::geometry::Bounds::new_raw(0.0, 0.25, 4.0, 0.25),
                            Point::new_raw_xy(0.0, 0.25),
                        )?
                        .expect("the same held affine/grid composition has a whole-box range");
                    assert!(image.image[1].lower() <= 0.25);
                    assert!(image.image[1].upper() >= peak.y);
                    assert!(image.image[1].upper() < 90.0);
                    assert_eq!(image.geometric_reversed, Some(false));
                    let source = Point::new_raw_xy(0.75, 0.25);
                    let actual = held.map_sample_xy(source)?;
                    let point_image = held
                        .coordinate_box_image(
                            crate::geometry::Bounds::new_raw(
                                source.x, source.y, source.x, source.y,
                            ),
                            source,
                        )?
                        .expect("the same present stencil on a point-sized window");
                    assert!(
                        point_image.image[1].lower() <= actual.y
                            && actual.y <= point_image.image[1].upper()
                    );
                    assert!(
                        point_image.image[1].lower() > 0.25
                            && point_image.image[1].upper() < peak.y,
                        "an interval-local query must not retain the whole stencil's peak range"
                    );
                    match input.mapping.sample(Point::new_raw_xy(1.0, 0.25))? {
                        crate::crs::PhaseSample::Value(point) => {
                            assert_eq!(point.x, 1.0_f64.to_radians());
                            assert_eq!(point.y, 0.25_f64.to_radians());
                        },
                        crate::crs::PhaseSample::DifferentPath
                        | crate::crs::PhaseSample::Ambiguous
                        | crate::crs::PhaseSample::Failed
                        | crate::crs::PhaseSample::Unobserved => {
                            panic!("this fixed operation retains its actual reader phase")
                        },
                    }
                    let subdivision = held.grid_subdivision([
                        Point::new_raw_xy(0.0, 0.25),
                        Point::new_raw_xy(4.0, 0.25),
                    ])?;
                    assert!(
                        subdivision.is_known(),
                        "this reader has an affine lookup prefix"
                    );
                    // One-eighth of the original line reaches the real grid peak.
                    assert!(subdivision.parameters().contains(&0.125));
                    assert!(subdivision.parameters().contains(&0.25));
                    for &parameter in subdivision.parameters() {
                        let half_column = parameter * 8.0;
                        // Native angular factors can round a boundary nomination
                        // by a few ulps. Half-pixel work partitions are not cuts.
                        assert!((half_column - half_column.round()).abs() <= 16.0 * f64::EPSILON);
                    }
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn inverse_grid_boxes_retain_contained_native_iterations_and_stencil_kinks() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, datum) = fixture(py, "bump");
            let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, datum, TransformOptions::default()).unwrap();
            operation
                .with_request(|held| {
                    for [west, south, east, north] in [[0.2, 0.2, 0.3, 0.3], [0.45, 0.2, 0.55, 0.3]]
                    {
                        let seed = Point::new_raw_xy(west, south);
                        let observation = held.observe_sample(seed)?;
                        let phases = observation.phases(NativePhaseKind::Lookup {
                            phase: 0,
                            iteration: 0,
                        });
                        assert!(
                            phases.iter().any(|phase| phase.mapping.direction() < 0),
                            "the production request actually executes the inverse grid",
                        );
                        let image = held
                            .coordinate_box_image(Bounds::new_raw(west, south, east, north), seed)?
                            .expect(
                                "a complete small-contraction window admits its inverse family",
                            );
                        assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
                        assert_eq!(image.geometric_reversed, Some(false));
                        for x in [west, west.midpoint(east), east] {
                            for y in [south, south.midpoint(north), north] {
                                let actual = held.map_sample_xy(Point::new_raw_xy(x, y))?;
                                assert!(image.image[0].lower() <= actual.x);
                                assert!(actual.x <= image.image[0].upper());
                                assert!(image.image[1].lower() <= actual.y);
                                assert!(actual.y <= image.image[1].upper());
                            }
                        }
                    }
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn whole_grid_image_keeps_the_small_selected_triangle_instead_of_its_complement() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "triangle");
            let target = Space::new(
                Frame::Crs(crs_arc_static("OGC:CRS84")),
                GeometryModel::Spherical,
            )
            .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt("POLYGON((0 0,1 0,2 0.0000000001,0 0))").unwrap();
            let output = transform.transform(&input).unwrap();
            let frame = crate::geographic::GeographicFrame::crs84();
            assert!(
                crate::geometry::spherical_relate(
                    &output,
                    &crate::geometry::Shape::Point(Point::new_raw_xy(1.0, 1.25e-10)),
                    frame,
                )
                .unwrap()
                .is_covers()
            );
            for point in [
                Point::new_raw_xy(0.0, 90.0),
                Point::new_raw_xy(50.0, 0.0),
                Point::new_raw_xy(1.0, 0.75e-10),
            ] {
                assert!(
                    !crate::geometry::spherical_relate(
                        &output,
                        &crate::geometry::Shape::Point(point),
                        frame,
                    )
                    .unwrap()
                    .is_covers()
                );
            }
        });
    }

    #[rstest::rstest]
    #[case::forward("LINESTRING(-0.5 0.25,0.5 0.25)")]
    #[case::reverse("LINESTRING(0.5 0.25,-0.5 0.25)")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn defined_child_grid_jump_does_not_publish_a_connecting_chord(#[case] input: &str) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "jump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let [parent, child] = operation
                .with_request(|held| {
                    Ok([
                        held.map_sample_xy(Point::new_raw_xy(-0.25, 0.25))?,
                        held.map_sample_xy(Point::new_raw_xy(0.25, 0.25))?,
                    ])
                })
                .unwrap();
            assert!(
                child.y > parent.y + 0.5,
                "the actual child creates the jump"
            );
            let middle = parent.y.midpoint(child.y);
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt(input).unwrap();
            let output = transform.transform(&input).unwrap();
            assert!(matches!(output, crate::geometry::Shape::MultiLineString(_)));
            let mut parent_bank = false;
            let mut child_bank = false;
            output.for_each_segment_chain(|chain| {
                assert!(chain.len() >= 2);
                let lower = chain.ys()[0] < middle;
                assert!(
                    chain.ys().iter().all(|&y| (y < middle) == lower),
                    "a mapped component must not join the two native banks"
                );
                parent_bank |= lower;
                child_bank |= !lower;
            });
            assert!(
                parent_bank && child_bank,
                "both defined source pieces survive"
            );
            assert!(crate::geometry::cartesian_point_covers(&output, parent));
            assert!(crate::geometry::cartesian_point_covers(&output, child));
            assert!(!crate::geometry::cartesian_point_covers(
                &output,
                Point::new_raw_xy(0.0, middle),
            ));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn continuous_child_boundary_keeps_one_connected_line_image() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "continuous_child");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let ends = operation
                .with_request(|held| {
                    [-0.5, 0.5]
                        .map(|x| held.map_sample_xy(Point::new_raw_xy(x, 0.25)))
                        .into_iter()
                        .collect::<crate::error::Result<Vec<_>>>()
                })
                .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt("LINESTRING(-0.5 0.25,0.5 0.25)").unwrap();
            let output = transform.transform(&input).unwrap();
            assert!(matches!(output, crate::geometry::Shape::LineString(_)));
            for end in ends {
                assert!(crate::geometry::cartesian_point_covers(&output, end));
            }
        });
    }

    #[rstest::rstest]
    #[case::forward("LINESTRING(-0.5 0.25,1.5 0.25)")]
    #[case::reverse("LINESTRING(1.5 0.25,-0.5 0.25)")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn mixed_child_interfaces_join_the_continuous_side_and_split_only_the_jump(
        #[case] input: &str,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "mixed_child");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            operation
                .with_request(|held| {
                    let parent = held.map_sample_xy(Point::new_raw_xy(-0.25, 0.25))?;
                    let child = held.map_sample_xy(Point::new_raw_xy(0.25, 0.25))?;
                    let returned = held.map_sample_xy(Point::new_raw_xy(1.25, 0.25))?;
                    assert_eq!(parent.y, returned.y);
                    assert!(
                        child.y > parent.y + 1.0 / 32.0,
                        "the actual selected child has the nonzero latitude ramp",
                    );
                    let observed = held.observe_sample(Point::new_raw_xy(-0.25, 0.25))?;
                    let phases = observed.phases(NativePhaseKind::Lookup {
                        phase: 0,
                        iteration: 0,
                    });
                    let [_] = phases.as_slice() else {
                        panic!("the actual fixture has one horizontal grid lookup");
                    };
                    for (boundary, continuous) in [(0.0_f64, true), (1.0_f64, false)] {
                        let current = Bounds::new_raw(
                            boundary - 0.125, 0.2, boundary + 0.125, 0.3,
                        );
                        assert_eq!(
                            held.coordinate_box_regularity(current)?.is_some(),
                            continuous,
                            "the SAME reader pair meets differently at x={boundary}",
                        );
                        let partition = held
                            .forward_grid_partition(
                                current,
                                Point::new_raw_xy(boundary - 0.125, 0.25),
                            )?
                            .expect("the same held map retains its conditional native cells");
                        assert!(partition.complete);
                        let retained = partition.working_cells()?
                            .expect("the actual held prefix supplies the complete current input products");
                        assert!(retained.iter().all(|cell| partition.working_cell(cell).defined_xy),
                            "no current native input or boundary tie is discarded");
                        assert!(retained.iter().any(|cell| partition.working_cell(cell).reader == Some(0)));
                        assert!(retained.iter().any(|cell| partition.working_cell(cell).reader == Some(1)));
                        let scopes = retained.iter().map(|cell| {
                            cell.scope_inputs(current)
                                .expect("each issued product intersects the same complete current source box")
                        }).collect::<Vec<_>>();
                        // At x=0 the child ramp joins continuously. At x=1 its
                        // y+x/4 is at least 0.2+0.875/4, above parent Y<=0.3.
                        // These distinct images are regular without being C0;
                        // the independent trace oracle below must still reject sewing.
                        assert_eq!(partition.common_source_regularity(&scopes)?, Some(false),
                            "current products use a continuous bridge or genuine image separation at x={boundary}");
                        let mut compared = 0_usize;
                        for (a, parent) in partition.cells.iter().enumerate().filter(|(_, cell)| {
                            cell.reader == Some(0) && cell.open_axes == 3
                        }) {
                            for (b, child) in
                                partition.cells.iter().enumerate().filter(|(_, cell)| {
                                    cell.reader == Some(1) && cell.open_axes == 3
                                })
                            {
                                let coordinate = if parent.lookup_region[2].to_bits()
                                    == child.lookup_region[0].to_bits()
                                {
                                    parent.lookup_region[2]
                                } else if parent.lookup_region[0].to_bits()
                                    == child.lookup_region[2].to_bits()
                                {
                                    parent.lookup_region[0]
                                } else {
                                    continue;
                                };
                                let lower = parent.lookup_region[1].max(child.lookup_region[1]);
                                let upper = parent.lookup_region[3].min(child.lookup_region[3]);
                                if lower >= upper {
                                    continue;
                                }
                                assert_eq!(
                                    partition.interface_traces_equal(
                                        [a, b], 0, coordinate, [lower, upper],
                                    )?,
                                    Some(continuous),
                                    "local source interface x={boundary} retains its own trace fact",
                                );
                                compared = compared.wrapping_add(1);
                            }
                        }
                        assert!(compared > 0, "the control must inspect an actual reader interface");
                    }
                    Ok(())
                })
                .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let output = transform
                .transform(&crate::io::parse_wkt(input).unwrap())
                .unwrap();
            let mut components = 0_usize;
            let mut joined_left = false;
            let mut returned_right = false;
            output.for_each_segment_chain(|chain| {
                components = components.wrapping_add(1);
                let lower = chain.xs().iter().copied().fold(f64::INFINITY, f64::min);
                let upper = chain.xs().iter().copied().fold(f64::NEG_INFINITY, f64::max);
                joined_left |= lower < -0.25 && upper > 0.5;
                returned_right |= lower >= 1.0 && upper > 1.25;
            });
            assert_eq!(
                components, 2,
                "a C0 interface is joined even when another edge of the same child jumps",
            );
            assert!(
                joined_left,
                "the parent-left and child paths stay connected"
            );
            assert!(returned_right, "the genuine returned-parent path survives");
            // The child is y=0.25+x/4; the right parent remains y=0.25.
            // A connector across x=1 would contain this otherwise absent point.
            assert!(!crate::geometry::cartesian_point_covers(
                &output,
                Point::new_raw_xy(1.0, 0.375),
            ));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn exact_child_boundary_point_retains_the_actual_native_tie_result() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "jump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let original = Point::new_raw_xy(0.0, 0.25);
            let expected = operation
                .with_request(|held| held.map_sample_xy(original))
                .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let output = transform
                .transform(&crate::geometry::Shape::Point(original))
                .unwrap();
            assert_eq!(output, crate::geometry::Shape::Point(expected));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn child_grid_banks_keep_coincident_recipients_and_the_boundary_point_independent() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "jump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let tie = operation
                .with_request(|held| held.map_sample_xy(Point::new_raw_xy(0.0, 0.25)))
                .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt(
                "GEOMETRYCOLLECTION Z(\
                 LINESTRING(-0.5 0.25 11,0.5 0.25 11),\
                 LINESTRING(0.5 0.25 101,-0.5 0.25 101),\
                 POINT(0 0.25 1001))",
            )
            .unwrap();
            let output = transform.transform(&input).unwrap();
            let crate::geometry::Shape::GeometryCollection(members) = output else {
                panic!("whole-value conversion retains the original collection recipients");
            };
            assert_eq!(members.len(), 3);
            for (member, z) in members.iter().take(2).zip([11.0, 101.0]) {
                assert!(matches!(member, crate::geometry::Shape::MultiLineString(_)));
                let mut components = 0_usize;
                member.for_each_segment_chain(|chain| {
                    components = components.wrapping_add(1);
                    assert!(
                        chain
                            .zs()
                            .unwrap()
                            .iter()
                            .all(|&value| crate::geometry::same_topological_coordinate(value, z))
                    );
                });
                assert_eq!(components, 2);
            }
            let crate::geometry::Shape::Point(point) = &members[2] else {
                panic!("the genuine boundary point is not duplicated onto the two banks");
            };
            assert_eq!(point.x, tie.x);
            assert_eq!(point.y, tie.y);
            assert_eq!(point.z(), Some(1001.0));
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn child_grid_areal_cut_closes_each_selected_bank_without_filling_the_gap() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "jump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let [parent, child] = operation
                .with_request(|held| {
                    Ok([
                        held.map_sample_xy(Point::new_raw_xy(-0.25, 0.25))?,
                        held.map_sample_xy(Point::new_raw_xy(0.25, 0.25))?,
                    ])
                })
                .unwrap();
            let middle = parent.y.midpoint(child.y);
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt(
                "POLYGON((-0.5 0.125,0.5 0.125,0.5 0.375,-0.5 0.375,-0.5 0.125))",
            )
            .unwrap();
            let output = transform.transform(&input).unwrap();
            assert!(matches!(output, crate::geometry::Shape::MultiPolygon(_)));
            for point in [parent, child] {
                assert!(crate::geometry::cartesian_point_covers(&output, point));
            }
            for point in [
                Point::new_raw_xy(0.0, middle),
                Point::new_raw_xy(child.x, parent.y),
                Point::new_raw_xy(parent.x, child.y),
            ] {
                assert!(!crate::geometry::cartesian_point_covers(&output, point));
            }
            output.for_each_segment_chain(|ring| {
                assert!(ring.len() >= 4);
                let lower = ring.ys()[0] < middle;
                assert!(
                    ring.ys().iter().all(|&y| (y < middle) == lower),
                    "each closed areal bank stays on its own side of the native jump"
                );
            });
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn mixed_child_areal_interfaces_remove_only_the_continuous_internal_wall() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "mixed_child");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                    .unwrap();
            let images = operation
                .with_request(|held| {
                    [
                        Point::new_raw_xy(-0.25, 0.3125),
                        Point::new_raw_xy(0.5, 0.265_625),
                        Point::new_raw_xy(1.25, 0.3125),
                    ]
                    .map(|point| held.map_sample_xy(point))
                    .into_iter()
                    .collect::<crate::error::Result<Vec<_>>>()
                })
                .unwrap();
            let transform = crate::geometry::SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let input = crate::io::parse_wkt(
                "POLYGON((-0.5 0.25,1.5 0.25,1.5 0.375,-0.5 0.375,-0.5 0.25))",
            )
            .unwrap();
            let output = transform.transform(&input).unwrap();
            let crate::geometry::Shape::MultiPolygon(parts) = &output else {
                panic!("one actual jump leaves two areal parts");
            };
            assert_eq!(
                parts.len(),
                2,
                "the left C0 interface is an internal wall, not another polygon boundary",
            );
            for image in images {
                assert!(crate::geometry::cartesian_point_covers(&output, image));
            }
            for excluded in [
                // Below the child's sheared lower edge at x=0.5.
                Point::new_raw_xy(0.5, 0.3125),
                // Between the two closed one-sided right-edge ranges.
                Point::new_raw_xy(1.0, 0.4375),
            ] {
                assert!(!crate::geometry::cartesian_point_covers(&output, excluded));
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn working_input_strata_survive_undefined_terminal_grid_coordinates() {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "jump");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                    .unwrap();
            operation
                .with_request(|held| {
                    let partition = held
                        .forward_grid_partition(
                            Bounds::new_raw(-3.0, 0.25, 3.0, 0.25),
                            Point::new_raw_xy(-0.25, 0.25),
                        )?
                        .expect("the actual fixed grid has complete lookup metadata");
                    assert!(partition.complete);
                    assert!(partition.cells.iter().any(|cell| !cell.defined_xy));
                    for x in [-3.0, 3.0] {
                        let (phase, terminal) = partition
                            .lookup
                            .sample_source_execution(Point::new_raw_xy(x, 0.25))?;
                        assert!(
                            matches!(phase, crate::crs::PhaseSample::Value(_)),
                            "the actual fixed prepared prefix survives its terminal grid failure at x={x}",
                        );
                        assert!(terminal.is_err(), "the undefined endpoint remains undefined");
                    }
                    let working = partition
                        .working_cells()?
                        .expect("successful lookup prefixes retain undefined input strata");
                    for (x, defined) in [(-3.0, false), (-0.25, true), (0.25, true), (3.0, false)] {
                        let input = Point::new_raw_xy(x, 0.25);
                        let mut cells = working.iter().filter(|cell| cell.contains_input(input));
                        let cell = cells.next().expect("every actual input has a stratum");
                        assert!(cells.next().is_none(), "native input ties have one owner");
                        assert_eq!(partition.working_cell(cell).defined_xy, defined, "x={x}");
                        assert_eq!(held.map_sample_xy(input).is_ok(), defined, "x={x}");
                    }
                    Ok(())
                })
                .unwrap();
        });
    }

    #[rstest::rstest]
    #[case::continuous("continuous_child", true)]
    #[case::jump("jump", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn actual_child_boundary_field_traces_distinguish_continuity(
        #[case] build: &str,
        #[case] continuous: bool,
    ) {
        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, build);
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                    .unwrap();
            operation
                .with_request(|held| {
                    let observation = held.observe_sample(Point::new_raw_xy(-0.25, 0.25))?;
                    let inputs = observation.phases(NativePhaseKind::PreparedInput);
                    let input = inputs
                        .iter()
                        .find(|phase| {
                            matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))
                        })
                        .expect("the actual horizontal grid's prepared input");
                    let window = [
                        (-0.25_f64).to_radians(),
                        0.2_f64.to_radians(),
                        0.25_f64.to_radians(),
                        0.3_f64.to_radians(),
                    ];
                    let mut boundary: Option<f64> = None;
                    input
                        .mapping
                        .visit_grid_window(GridPhase::Main, window, |view| {
                            if let crate::crs::GridView::Support(support) = view
                                && support.reader() == Some(1)
                                && support.open_axes() & 1 != 0
                            {
                                let &[west, ..] = support.region();
                                boundary = Some(boundary.map_or(west, |old| old.min(west)));
                            }
                            Ok(())
                        })?;
                    let boundary = boundary.expect("the native child's actual effective boundary");
                    let mut parent = super::super::grid_trace::WindowTraces::new();
                    let mut child = super::super::grid_trace::WindowTraces::new();
                    input
                        .mapping
                        .visit_grid_window(GridPhase::Main, window, |view| {
                            if let crate::crs::GridView::Support(support) = view
                                && support.open_axes() & 1 != 0
                            {
                                let &[west, _, east, _] = support.region();
                                let destination = if support.reader() == Some(0)
                                    && crate::geometry::same_topological_coordinate(east, boundary)
                                {
                                    &mut parent
                                } else if support.reader() == Some(1)
                                    && crate::geometry::same_topological_coordinate(west, boundary)
                                {
                                    &mut child
                                } else {
                                    return Ok(());
                                };
                                assert!(destination.include(&support)?);
                            }
                            Ok(())
                        })?;
                    assert_eq!(
                        parent.agrees_along(&child, 0, boundary, [window[1], window[3]])?,
                        Some(continuous),
                    );
                    assert_eq!(
                        held.coordinate_box_regularity(Bounds::new_raw(-0.25, 0.2, 0.25, 0.3,))?
                            .is_some(),
                        continuous,
                        "reader changes need actual interface agreement, not equal derivatives",
                    );
                    let partition = held
                        .forward_grid_partition(
                            Bounds::new_raw(-0.25, 0.25, 0.25, 0.25),
                            Point::new_raw_xy(-0.25, 0.25),
                        )?
                        .expect("one native forward grid has complete affine outer portions");
                    assert!(partition.complete);
                    let working = partition.working_cells()?
                        .expect("the actual prepared prefix supplies source products for both readers");
                    let current = Bounds::new_raw(-0.25, 0.25, 0.25, 0.25);
                    for reader in [0, 1] {
                        assert!(
                            partition.cells.iter().any(|cell| {
                                cell.reader == Some(reader)
                                    && cell.image.is_some()
                                    && cell.defined_xy
                            }),
                            "each actual present reader retains its own conditional image",
                        );
                        let scopes = working.iter()
                            .filter(|cell| partition.working_cell(cell).reader == Some(reader))
                            .map(|cell| cell.scope_inputs(current)
                                .expect("the issued source product intersects this current line"))
                            .collect::<Vec<_>>();
                        assert!(!scopes.is_empty(), "each reader owns actual current inputs");
                        assert_eq!(partition.common_source_regularity(&scopes)?, Some(false),
                            "each complete reader use is locally regular independently of interface continuity");
                    }
                    if !continuous {
                        for cell in &partition.cells {
                            let Some(image) = cell.image else {
                                continue;
                            };
                            match cell.reader {
                                Some(0) => assert!(image[1].upper() < 0.5),
                                Some(1) => assert!(image[1].lower() > 1.0),
                                _ => panic!("the fixture has exactly two effective readers"),
                            }
                        }
                    }
                    // Both owned traces outlive their short native reader loans.
                    held.map_sample_xy(Point::new_raw_xy(0.25, 0.25)).unwrap();
                    Ok(())
                })
                .unwrap();
        });
    }
}
