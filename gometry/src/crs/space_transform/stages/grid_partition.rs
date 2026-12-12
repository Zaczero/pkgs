//! Conditional images of one actual forward grid's effective native strata.
//!
//! The held executor supplies the stage occurrence. Source-axis pullbacks only
//! nominate boundaries; geometry qualifies their original source preimages and
//! directed limits before consuming the per-stratum image/domain facts.

use super::StageProgram;
use super::affine::HorizontalAxis;
use super::grid::horizontal_field;
use super::grid_trace::{WindowTraces, canonical_zero};
use super::linear::source_box_input;
use super::ranges::GridKernelFacts;
use crate::crs::{
    CoordinateObservation, GridActivation, GridInterpolation, GridLookupFrame, GridPhase,
    GridPhaseState, GridSupportStatus, GridTimeRule, GridView, InspectionOutcome, NativePhaseKind,
    NativePhaseMap, SpaceCoordinateRequest, StageFamily,
};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational, Point};

/// One held operation's complete lookup partition and conditional whole-map images.
///
/// All native reader loans have ended. The map borrows the SAME request and can
/// only sample through its ordinary executor, not pin an effective reader.
pub(crate) struct ForwardGridPartition<'map, 'request> {
    pub(crate) lookup: NativePhaseMap<'map, 'request>,
    pub(crate) cells: Vec<ForwardGridCell>,
    /// Completeness concerns lookup metadata, not selected-source domain admission.
    pub(crate) complete: bool,
    /// Source axis for each lookup axis in the actual separable native prefix.
    source_axes: [HorizontalAxis; 2],
    source_bounds: Bounds,
    source_seed: Point,
    native_axis_monotone: bool,
    lookup_increasing: [bool; 2],
}

mod working;
pub(crate) use working::{WorkingGridCell, WorkingGridUse};

/// One local interface named in both the lookup and unchanged source frames.
///
/// Exact source coordinates are affine nominations, not native branch preimages.
/// A continuous trace supplies neither domain nor original-field eligibility.
pub(crate) struct SourceGridInterface {
    /// This pair's whole-interface field identity. Actual tie strata remain
    /// independent; false need not mean a jump at every source crossing.
    pub(crate) traces_equal: Option<bool>,
}

/// Return lower/upper bounds normal to and along a horizontal interface.
const fn interface_limits<T>(
    [min_x, min_y, max_x, max_y]: &[T; 4],
    axis: usize,
) -> ([&T; 2], [&T; 2]) {
    if axis == 0 {
        ([min_x, max_x], [min_y, max_y])
    } else {
        ([min_y, max_y], [min_x, max_x])
    }
}

impl<'map, 'request> ForwardGridPartition<'map, 'request> {
    /// The SAME held operation which issued this partition and lookup sampler.
    pub(crate) const fn coordinate_request(&self) -> &'map SpaceCoordinateRequest<'request> {
        self.lookup.request()
    }

    /// Re-evaluate the image of a smaller one-sided guard under the SAME
    /// lookup. The enclosing partition already owns all interface proofs;
    /// the guard needs only conditional bounds, never a new sewing decision.
    pub(crate) fn guard_images(
        &self,
        cover: Bounds,
        input: Point,
    ) -> Result<Option<Vec<ForwardGridCell>>> {
        let Some(local) =
            self.coordinate_request()
                .grid_window(cover, input, GridDemand::Images)?
        else {
            return Ok(None);
        };
        if !local.complete
            || local.lookup.identity() != self.lookup.identity()
            || local.lookup.direction() != self.lookup.direction()
            || local.lookup.candidate() != self.lookup.candidate()
        {
            return Ok(None);
        }
        Ok(Some(local.cells))
    }

    /// Qualify the actual retained source-input products on one XY bank.
    ///
    /// Working products retain native open-stratum ownership rather than
    /// closing their nominal lookup rectangles across another branch. Each
    /// product needs its own complete domain and local bank. Distinct products
    /// share an injective map only through equal translations, an admitted
    /// continuous bridge, or disjoint raw images under the common affine suffix.
    /// The source controller still owns complete membership and guard placement.
    pub(crate) fn common_source_regularity(
        &self,
        cells: &[WorkingGridUse<'_>],
    ) -> Result<Option<bool>> {
        self.lookup.check_selection()?;
        let result = self.common_source_bank(cells);
        self.lookup.check_selection()?;
        result
    }

    fn common_source_bank(&self, cells: &[WorkingGridUse<'_>]) -> Result<Option<bool>> {
        use crate::crs::PhaseSample;

        if cells.is_empty() || !self.native_axis_monotone {
            return Ok(None);
        }
        let program = StageProgram::capture(self.coordinate_request())?;
        let Some(table) = program.backend.complete_table() else {
            return Ok(None);
        };
        let Some(stage) = table.stages().iter().find(|stage| {
            stage.family == StageFamily::Grid
                && stage.key.identity == self.lookup.identity()
                && stage.key.direction == self.lookup.direction()
                && stage.key.candidate == self.lookup.candidate()
        }) else {
            return Ok(None);
        };
        let Some(prefix) =
            program.affine_phase(&self.lookup, source_box_input(self.source_bounds))?
        else {
            return Ok(None);
        };
        let Some(prefix_reversed) = prefix.relation.xy_reversed()? else {
            return Ok(None);
        };
        if !prefix.native_axis_separable {
            return Ok(None);
        }
        let source_inputs = super::linear::NativeInputProduct::new([
            self.source_bounds.minx(),
            self.source_bounds.miny(),
            self.source_bounds.maxx(),
            self.source_bounds.maxy(),
        ]);
        let mut pieces = Vec::with_capacity(cells.len());
        for scope in cells {
            let cell = scope.cell;
            let Some(native) = self.cells.get(cell.cell) else {
                return Ok(None);
            };
            let mut ends = [[0.0; 2]; 2];
            let (corners, _) = scope.native_bounds.as_chunks::<2>();
            let [min_x, min_y, max_x, max_y] = native.lookup_region;
            let lower = [min_x, min_y];
            let upper = [max_x, max_y];
            for (values, &[x, y]) in ends.iter_mut().zip(corners) {
                let point = Point::new_raw_xy(x, y);
                if !cell.contains_input(point) || !source_inputs.contains(point) {
                    return Ok(None);
                }
                let (phase, _terminal) = self.lookup.sample_source_execution(point)?;
                let PhaseSample::Value(value) = phase else {
                    return Ok(None);
                };
                *values = [value.x, value.y];
                for (((&value, &lower), &upper), &source_axis) in
                    values.iter().zip(&lower).zip(&upper).zip(&self.source_axes)
                {
                    let open = native.open_axes & (1 << source_axis.index()) != 0;
                    if !value.is_finite()
                        || if open {
                            value <= lower || value >= upper
                        } else {
                            value < lower || value > upper
                        }
                    {
                        return Ok(None);
                    }
                }
            }
            let [[x0, y0], [x1, y1]] = ends;
            let lookup = [
                Interval::from_bounds(x0.min(x1), x0.max(x1)),
                Interval::from_bounds(y0.min(y1), y0.max(y1)),
            ];
            let mut input = source_box_input(self.source_bounds);
            [input[0], input[1]] = lookup;
            let Some(GridKernelFacts::Range(facts)) = program.fixed_grid_facts(stage, input)?
            else {
                return Ok(None);
            };
            if !facts.regular
                || !facts.domain_admitted
                || !facts.ordinary_success
                || !facts.range.ancillary_preserved
            {
                return Ok(None);
            }
            pieces.push(GridBankPiece {
                lookup,
                raw: facts.range.image,
                constant: facts.constant_bank,
            });
        }
        self.finish_common_bank(&program, stage, prefix_reversed, &pieces)
    }

    /// Compose independently qualified pieces with one actual affine suffix.
    fn finish_common_bank(
        &self,
        program: &StageProgram<'map, 'request>,
        stage: &super::Stage,
        prefix_reversed: bool,
        pieces: &[GridBankPiece],
    ) -> Result<Option<bool>> {
        let (first, rest) = pieces
            .split_first()
            .expect("the source bank has at least one piece");
        let mut raw = first.raw;
        for piece in rest {
            for (range, other) in raw.iter_mut().zip(piece.raw) {
                *range = Interval::from_bounds(
                    range.lower().min(other.lower()),
                    range.upper().max(other.upper()),
                );
            }
        }
        let mut input = source_box_input(self.source_bounds);
        [input[0], input[1]] = raw;
        let Some(suffix) = program.affine_suffix_after(stage, input)? else {
            return Ok(None);
        };
        let Some(suffix_reversed) = suffix.relation.xy_reversed()? else {
            return Ok(None);
        };
        if suffix.bounds[..2]
            .iter()
            .any(|value| !value.lower().is_finite() || !value.upper().is_finite())
        {
            return Ok(None);
        }
        let reversed = prefix_reversed ^ suffix_reversed;
        if pieces.len() == 1
            || first.constant.is_some()
                && pieces.iter().all(|piece| piece.constant == first.constant)
        {
            return Ok(Some(reversed));
        }
        let mut bridge = source_box_input(self.source_bounds);
        let mut lookup = first.lookup;
        for piece in rest {
            for (range, other) in lookup.iter_mut().zip(piece.lookup) {
                *range = Interval::from_bounds(
                    range.lower().min(other.lower()),
                    range.upper().max(other.upper()),
                );
            }
        }
        [bridge[0], bridge[1]] = lookup;
        if matches!(program.fixed_grid_facts(stage, bridge)?,
            Some(GridKernelFacts::Range(facts)) if facts.regular
        ) {
            return Ok(Some(reversed));
        }
        let mut remaining = pieces;
        while let Some((left, rest)) = remaining.split_first() {
            remaining = rest;
            for right in rest {
                if left.constant.is_some() && left.constant == right.constant {
                    continue;
                }
                if left
                    .raw
                    .into_iter()
                    .zip(right.raw)
                    .any(|(a, b)| a.upper() < b.lower() || b.upper() < a.lower())
                {
                    continue;
                }
                let mut input = source_box_input(self.source_bounds);
                for ((range, a), b) in input.iter_mut().zip(left.lookup).zip(right.lookup) {
                    *range =
                        Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()));
                }
                if !matches!(program.fixed_grid_facts(stage, input)?,
                    Some(GridKernelFacts::Range(facts)) if facts.regular
                ) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(reversed))
    }

    /// Relate neighboring SOURCE input products to their actual lookup interface.
    ///
    /// Empty intervening lookup strata are not silently bridged. Their trace
    /// relation needs separate inspection rather than a reader-component merge.
    pub(crate) fn working_interface(
        &self,
        cells: [&WorkingGridCell; 2],
        source_axis: usize,
    ) -> Result<Option<SourceGridInterface>> {
        let lookup_axis = self
            .source_axes
            .iter()
            .position(|&axis| axis.index() == source_axis)
            .expect("a source-working interface uses one of the two prefix axes");
        self.source_interface(cells.map(|cell| cell.cell), lookup_axis)
    }

    /// Name a shared native rectangle boundary without merging reader components.
    ///
    /// `axis` belongs to this lookup frame. The exact source nomination preserves
    /// its actual prefix axis permutation and reversal. Point contacts are kept
    /// distinct from positive-length interfaces.
    pub(crate) fn source_interface(
        &self,
        cells: [usize; 2],
        axis: usize,
    ) -> Result<Option<SourceGridInterface>> {
        debug_assert!(axis < 2);
        let [left, right] = cells.map(|cell| {
            self.cells
                .get(cell)
                .expect("interface cells belong to the current native partition")
        });
        let ([left_min, left_max], [left_along_min, left_along_max]) =
            interface_limits(&left.lookup_region, axis);
        let ([right_min, right_max], [right_along_min, right_along_max]) =
            interface_limits(&right.lookup_region, axis);
        let coordinate = if left_max.to_bits() == right_min.to_bits() {
            *left_max
        } else if right_max.to_bits() == left_min.to_bits() {
            *left_min
        } else {
            return Ok(None);
        };
        let lower = left_along_min.max(*right_along_min);
        let upper = left_along_max.min(*right_along_max);
        if lower > upper {
            return Ok(None);
        }
        let [x_axis, y_axis] = self.source_axes;
        let source_axis = if axis == 0 { x_axis } else { y_axis }.index();
        let ([left_min, left_max], [left_along_min, left_along_max]) =
            interface_limits(&left.source_lines, source_axis);
        let ([right_min, right_max], [right_along_min, right_along_max]) =
            interface_limits(&right.source_lines, source_axis);
        if !left_min.try_cmp(right_max)?.is_eq() && !left_max.try_cmp(right_min)?.is_eq() {
            // The source pullback must name this same interface. Rounded native
            // rectangles alone cannot authorize a source-node identification.
            return Ok(None);
        }
        let source_lower = if left_along_min.try_cmp(right_along_min)?.is_gt() {
            left_along_min
        } else {
            right_along_min
        };
        let source_upper = if left_along_max.try_cmp(right_along_max)?.is_lt() {
            left_along_max
        } else {
            right_along_max
        };
        if source_lower.try_cmp(source_upper)?.is_gt() {
            return Ok(None);
        }
        Ok(Some(SourceGridInterface {
            traces_equal: self.interface_traces_equal(cells, axis, coordinate, [lower, upper])?,
        }))
    }

    /// Compare a SOURCE-NAMED local interface of two cells in THIS partition.
    ///
    /// The interface is expressed in this lookup phase's native coordinates.
    /// Equality qualifies this pair's modeled whole-map traces only when both
    /// cells have the complete common finalizer. Actual tie strata and different
    /// interfaces between these readers remain independent. False is not a
    /// pointwise jump verdict.
    pub(crate) fn interface_traces_equal(
        &self,
        cells: [usize; 2],
        axis: usize,
        coordinate: f64,
        limits: [f64; 2],
    ) -> Result<Option<bool>> {
        let [left, right] = cells.map(|cell| {
            self.cells
                .get(cell)
                .expect("interface cells belong to the current native partition")
        });
        let (Some(left_traces), Some(right_traces)) = (&left.traces, &right.traces) else {
            return Ok(None);
        };
        if left.conditioned_corners.is_none() || right.conditioned_corners.is_none() {
            return Ok(None);
        }
        left_traces.agrees_along(right_traces, axis, coordinate, limits)
    }
}

/// Source nominations and facts conditional on one effective native lookup stratum.
///
/// `source_lines` are exact affine pullbacks of the reported lookup rectangle.
/// They are NOT source preimages under native rounding. The source controller
/// keeps directed positioning brackets, point ties and original support rather
/// than using these rectangles alone to discard source or create a bank.
pub(crate) struct ForwardGridCell {
    pub(crate) source_lines: [ExactRational; 4],
    pub(crate) lookup_region: [f64; 4],
    /// Relative-interior dimensions in SOURCE axis order, including boundary ties.
    pub(crate) open_axes: i32,
    pub(crate) reader: Option<i32>,
    /// Finite successful whole-operation outputs ON this lookup stratum.
    pub(crate) image: Option<[Interval; 2]>,
    /// The modeled XY kernel is defined on the native-present stratum.
    /// Later original-Z execution remains independently fallible.
    pub(crate) defined_xy: bool,
    /// Same raw-kernel enclosure through its COMPLETE exact affine finalizer.
    /// Target affine conditioning must precede narrowing these coordinates.
    conditioned_corners: Option<[[ExactRational; 2]; 4]>,
    /// Boundary polynomials copied within this cell's actual native reader loan.
    traces: Option<WindowTraces>,
}

/// One complete conditional input/image product, before common-bank composition.
struct GridBankPiece {
    /// Actual current input product in the held grid's native lookup coordinates.
    lookup: [Interval; 2],
    /// Complete conditional kernel output before the common affine suffix.
    raw: [Interval; 2],
    /// Exact translation when the actual field owner proves it on this product.
    constant: Option<[ExactRational; 2]>,
}

impl ForwardGridCell {
    /// Borrow whole-finalizer extrema in the partition's declared target frame.
    ///
    /// An actual tile affine can map these corners directly and form its image
    /// enclosure in tile units. They are conditional cell bounds, never emitted
    /// target samples, a native working floor or total source-domain admission.
    pub(crate) const fn conditioned_corners(&self) -> Option<&[[ExactRational; 2]; 4]> {
        self.conditioned_corners.as_ref()
    }

    /// Exclude finite requested target work from BOTH represented output families.
    ///
    /// Native output bounds do not enclose rational raw finalization. Missing
    /// either enclosure retains the source cell; overlapping boxes establish no
    /// equality, domain, side or point-tie fact.
    pub(crate) fn excludes_target_windows(&self, windows: &[Bounds]) -> Result<bool> {
        let (Some(native), Some(exact)) = (self.image, self.conditioned_corners.as_ref()) else {
            return Ok(false);
        };
        for window in windows {
            let limits = [window.minx(), window.miny(), window.maxx(), window.maxy()];
            let native_disjoint = native[0].upper() < limits[0]
                || native[1].upper() < limits[1]
                || native[0].lower() > limits[2]
                || native[1].lower() > limits[3];
            if !native_disjoint {
                return Ok(false);
            }
            let [min_x, min_y, max_x, max_y] = limits.map(ExactRational::from_f64);
            let mut exact_disjoint = false;
            for (axis, (min, max)) in [(&min_x, &max_x), (&min_y, &max_y)].into_iter().enumerate() {
                let mut below = true;
                let mut above = true;
                for [x, y] in exact {
                    let value = if axis == 0 { x } else { y };
                    below &= value.try_cmp(min)?.is_lt();
                    above &= value.try_cmp(max)?.is_gt();
                }
                exact_disjoint |= below || above;
            }
            if !exact_disjoint {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

struct RawCell {
    source_lines: [ExactRational; 4],
    lookup_region: [f64; 4],
    open_axes: i32,
    reader: Option<i32>,
    image: Option<[Interval; 2]>,
    defined_xy: bool,
    traces: Option<WindowTraces>,
}

/// Only a source partition can request comparisons across adjacent readers.
#[derive(Clone, Copy)]
enum GridDemand {
    Interfaces,
    Images,
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Inspect a fixed, single-forward-grid map with resolved affine outer portions.
    ///
    /// Source support and one-sided preimage qualification belong to geometry.
    /// Unsupported portions remain unavailable; encountered ordinary execution
    /// errors propagate. Missing strata stay in the returned partition with
    /// unavailable facts instead of becoming empty selected-source support.
    pub(crate) fn forward_grid_partition(
        &self,
        bounds: Bounds,
        seed: Point,
    ) -> Result<Option<ForwardGridPartition<'_, 'request>>> {
        self.grid_window(bounds, seed, GridDemand::Interfaces)
    }

    fn grid_window(
        &self,
        bounds: Bounds,
        seed: Point,
        demand: GridDemand,
    ) -> Result<Option<ForwardGridPartition<'_, 'request>>> {
        if self.is_coordinate_identity()
            || self.in_core_operation().is_some()
            || !self.can_observe_subdivision_source(seed)?
        {
            return Ok(None);
        }
        let observation = self.observe_sample(seed)?;
        StageProgram::capture(self)?.grid_window_observed(bounds, seed, &observation, demand)
    }

    /// Inspect source strata from one authentic execution, even if its final XY failed.
    ///
    /// The observation is borrowed only while gathering facts. Returned maps
    /// borrow the request; the caller retains the original terminal outcome.
    /// A successful lookup, or its proved identical prepared stage input, supplies
    /// the stage occurrence. No failed raw output becomes a coordinate or CORE cell.
    /// The original stored record must match `seed` under this same request.
    pub(crate) fn forward_grid_partition_observed<'map, Outcome>(
        &'map self,
        bounds: Bounds,
        seed: Point,
        observation: &CoordinateObservation<'map, 'request, Outcome>,
    ) -> Result<Option<ForwardGridPartition<'map, 'request>>> {
        StageProgram::capture(self)?.grid_window_observed(
            bounds,
            seed,
            observation,
            GridDemand::Interfaces,
        )
    }
}

impl<'map, 'request> StageProgram<'map, 'request> {
    /// Reuse this exact captured program and the authentic observed source seed.
    fn grid_window_observed<Outcome>(
        &self,
        bounds: Bounds,
        seed: Point,
        observation: &CoordinateObservation<'map, 'request, Outcome>,
        demand: GridDemand,
    ) -> Result<Option<ForwardGridPartition<'map, 'request>>> {
        let request = self.request;
        if self.receipt != request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if !observation.check_source(request, seed)?
            || request.is_coordinate_identity()
            || request.in_core_operation().is_some()
            || !request.can_observe_subdivision_source(seed)?
        {
            return Ok(None);
        }
        // Match the ordinary captured ingress, before native axes/units and
        // grid preparation. Prepared lookup coordinates need not spell source XY.
        let executed = request.source_coordinate_sheet().point(seed)?;
        let Some(native_input) = observation.native_input()? else {
            return Ok(None);
        };
        if native_input[0] != Some(executed.x) || native_input[1] != Some(executed.y) {
            return Ok(None);
        }
        let program = self;
        let Some(table) = program.backend.complete_table() else {
            return Ok(None);
        };
        if table.stages().iter().any(|stage| {
            matches!(
                stage.family,
                StageFamily::AdaptiveSelection | StageFamily::Unclassified
            )
        }) {
            return Ok(None);
        }
        let mut grids = table
            .stages()
            .iter()
            .filter(|stage| stage.family == StageFamily::Grid);
        let Some(stage) = grids.next() else {
            return Ok(None);
        };
        if grids.next().is_some() {
            return Ok(None);
        }
        let lookups = observation.phases(NativePhaseKind::Lookup {
            phase: 0,
            iteration: 0,
        });
        let prepared = observation.phases(NativePhaseKind::PreparedInput);
        // The prepared occurrence survives native reader-selection failure.
        // The forward StageInput relation checked below makes it the same
        // lookup coordinate without requiring a successful reader lookup at
        // every source input, including the partition's undefined strata.
        let Some(lookup) = prepared.iter().chain(&lookups).find(|phase| {
            phase.mapping.identity() == stage.key.identity
                && phase.mapping.direction() == stage.key.direction
                && phase.mapping.belongs_to(request)
        }) else {
            return Ok(None);
        };
        lookup.mapping.check_selection()?;
        if lookup.mapping.direction() <= 0 {
            return Ok(None);
        }
        let input = [
            Interval::from_bounds(bounds.minx(), bounds.maxx()),
            Interval::from_bounds(bounds.miny(), bounds.maxy()),
            Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
            Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        ];
        let Some(prefix) = program.affine_phase(&lookup.mapping, input)? else {
            return Ok(None);
        };
        if !prefix.native_axis_separable {
            return Ok(None);
        }
        let (InspectionOutcome::Complete, Some(GridPhaseState::Available(relation))) =
            lookup.mapping.grid_phase(GridPhase::Main)?
        else {
            return Ok(None);
        };
        if relation.activation != GridActivation::Always
            || relation.lookup_frame != GridLookupFrame::StageInput
            || !relation.reference_input
            || !matches!(relation.time, GridTimeRule::None)
            || !relation.offset.iter().all(|value| value.is_finite())
        {
            return Ok(None);
        }
        let [x, y, _, _] = prefix.bounds;
        let window = [x.lower(), y.lower(), x.upper(), y.upper()];
        if !window.iter().all(|value| value.is_finite()) {
            return Ok(None);
        }
        let admit = |lookup_axis, lower| -> Result<Option<_>> {
            let Some(axis) = prefix.relation.source_axis_pullback(lookup_axis) else {
                return Ok(None);
            };
            let Some(_) = axis.cut(lower)? else {
                return Ok(None);
            };
            let Some(zero) = axis.cut(0.0)? else {
                return Ok(None);
            };
            let Some(one) = axis.cut(1.0)? else {
                return Ok(None);
            };
            Ok(Some((axis, one.try_cmp(&zero)?.is_gt())))
        };
        let Some((lookup_x, x_increasing)) = admit(HorizontalAxis::X, x.lower())? else {
            return Ok(None);
        };
        let Some((lookup_y, y_increasing)) = admit(HorizontalAxis::Y, y.lower())? else {
            return Ok(None);
        };
        let [source_x, source_y] = [lookup_x.source_axis(), lookup_y.source_axis()];
        if source_x == source_y {
            return Ok(None);
        }
        let source_axes = [source_x, source_y];
        let lookup_increasing = [x_increasing, y_increasing];
        let swapped = source_x == HorizontalAxis::Y;
        let mut cells = Vec::new();
        let mut available = true;
        let inspected = lookup
            .mapping
            .visit_grid_window(GridPhase::Main, window, |view| {
                let GridView::Support(support) = view else {
                    return Ok(());
                };
                let region = support.region().map(canonical_zero);
                let [min_x, min_y, max_x, max_y] = region;
                let Some(x_bounds) = lookup_x.ordered_bounds([min_x, max_x])? else {
                    available = false;
                    return Ok(());
                };
                let Some(y_bounds) = lookup_y.ordered_bounds([min_y, max_y])? else {
                    available = false;
                    return Ok(());
                };
                let [[source_min_x, source_max_x], [source_min_y, source_max_y]] = if swapped {
                    [y_bounds, x_bounds]
                } else {
                    [x_bounds, y_bounds]
                };
                let native_open = support.open_axes();
                let open_axes = if swapped {
                    ((native_open & 0b01) << 1) | ((native_open & 0b10) >> 1)
                } else {
                    native_open & 0b11
                };
                let field = horizontal_field(&support);
                let traces = match demand {
                    GridDemand::Interfaces => {
                        let mut traces = WindowTraces::new();
                        traces.include(&support)?.then_some(traces)
                    },
                    GridDemand::Images => None,
                };
                let image = field.as_ref().map(|field| {
                    let [x, y] = field.value;
                    let [offset_x, offset_y] = relation.offset;
                    [
                        Interval::from_bounds(min_x, max_x)
                            .add(x)
                            .add(Interval::exact(offset_x)),
                        Interval::from_bounds(min_y, max_y)
                            .add(y)
                            .add(Interval::exact(offset_y)),
                    ]
                });
                // Native three-sample/renormalized missing-weight rules need
                // their own whole-stratum model even when a midpoint succeeds.
                let defined_xy = support.status() == GridSupportStatus::Present
                    && matches!(
                        support.interpolation(),
                        GridInterpolation::Null
                            | GridInterpolation::Bilinear
                            | GridInterpolation::Biquadratic
                            | GridInterpolation::VerticalRenormalized
                    )
                    && field.is_some();
                cells.push(RawCell {
                    source_lines: [source_min_x, source_min_y, source_max_x, source_max_y],
                    lookup_region: region,
                    open_axes,
                    reader: support.reader(),
                    image,
                    defined_xy,
                    traces,
                });
                Ok(())
            })?;
        let mut result = Vec::with_capacity(cells.len());
        // Reader loans have ended before consulting another native phase or
        // preparing its full finalization. The suffix is still the same program.
        for cell in cells {
            let mut image = None;
            let mut conditioned_corners = None;
            let defined_xy = if let Some(raw) = cell.image
                && raw
                    .iter()
                    .all(|value| value.lower().is_finite() && value.upper().is_finite())
                && let Some(suffix) = program.affine_suffix_after(stage, [
                    raw[0],
                    raw[1],
                    Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                    Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                ])? {
                let finite = suffix.bounds[..2]
                    .iter()
                    .all(|value| value.lower().is_finite() && value.upper().is_finite());
                image = finite.then_some([suffix.bounds[0], suffix.bounds[1]]);
                conditioned_corners = suffix.relation.xy_box_corners(raw)?;
                cell.defined_xy && finite
            } else {
                false
            };
            result.push(ForwardGridCell {
                source_lines: cell.source_lines,
                lookup_region: cell.lookup_region,
                open_axes: cell.open_axes,
                reader: cell.reader,
                image,
                defined_xy,
                conditioned_corners,
                traces: cell.traces,
            });
        }
        lookup.mapping.check_selection()?;
        Ok(Some(ForwardGridPartition {
            lookup: lookup.mapping.clone(),
            cells: result,
            complete: available
                && matches!(
                    inspected,
                    (
                        InspectionOutcome::Complete,
                        Some(InspectionOutcome::Complete)
                    )
                ),
            source_axes,
            source_bounds: bounds,
            source_seed: seed,
            native_axis_monotone: prefix.native_axis_monotone,
            lookup_increasing,
        }))
    }
}
