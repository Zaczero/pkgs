//! Whole-piece native nomination, reachability and first-success facts.
//!
//! Native rectangles establish only constant spatial predicates. PROJ supplies
//! the actual first nominee, and the conditional path independently establishes
//! its complete ordinary successful domain. No ranking or execution lives here.

use super::linear::{NativeInputAxis, NativeInputProduct, source_box_input};
use super::program::{CandidateProgram, NativePrograms};
use super::raw_construction::binary64_cell;
use super::{Stage, StageProgram};
use crate::crs::{CoordinateObservation, DispatcherFallback, NativeStage, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational};

/// A complete product on which every native spatial nomination predicate is fixed.
///
/// It names no winner, numerical domain or bank. Actual native execution and
/// the existing first-success/domain owner must qualify each demanded product.
pub(crate) struct SourceNominationCell {
    /// Closed exact nearest-input preimage, including shared rounding midpoints.
    pub(crate) bounds: [ExactRational; 4],
    input: NativeInputProduct,
}

/// Conditional mathematics of an actual native first-success programme.
///
/// This cannot choose or execute an operation. The source controller separately
/// establishes native nomination and whole-domain facts on each input product.
/// This loan only bounds that programme's one-sided geometric continuation.
pub(crate) struct ObservedCoordinateBranch<'map, 'request, 'observed> {
    /// Immutable captured mathematics; policy/resource guards remain live.
    program: StageProgram<'map, 'request>,
    /// Native first success from this observation, not a predicted selection.
    ordinal: i32,
    /// Original trace for families requiring an authentic numerical center.
    observation: &'observed CoordinateObservation<'map, 'request>,
}

impl<'map> ObservedCoordinateBranch<'map, '_, '_> {
    /// Actual dispatcher ordinal, useful only for organizing this request's uses.
    pub(crate) const fn ordinal(&self) -> i32 {
        self.ordinal
    }

    /// Finite-success enclosure of this conditional programme, not native choice.
    pub(crate) fn image(&self, source: Bounds) -> Result<Option<[Interval; 2]>> {
        let Some(path) = self.conditional_path(source)? else {
            return Ok(None);
        };
        let Some(super::path::DirectionalImage { bounds: image, .. }) = path.image()? else {
            return Ok(None);
        };
        Ok(super::ranges::finite_xy(image).then_some([image[0], image[1]]))
    }

    /// Ordinary first-success XY facts on the complete issued native product.
    ///
    /// Native's invariant first nominee and its whole numerical path must both
    /// qualify; a point ordinal alone grants nothing. This admits neither the
    /// original selected Source's common bank nor independent field inputs.
    /// Closed products retain their literal native endpoint spellings.
    pub(crate) fn ordinary_image(
        &self,
        product: super::linear::NativeInputProduct,
    ) -> Result<Option<super::ranges::CoordinateBoxImage<'map>>> {
        let Some(path) = self
            .program
            .observed_product_path(product, self.observation)?
        else {
            return Ok(None);
        };
        super::ranges::CoordinateBoxImage::from_ordinary_path(&path)
    }

    /// Literally unchanged XY through the whole ordinary first-success path.
    ///
    /// Exact geometric affine equality cannot grant this: cancelled native
    /// arithmetic may still round. Require a complete actual noop walk, with
    /// no transforming prefix/suffix, in addition to ordinary native admission.
    pub(crate) fn ordinary_unchanged_xy(
        &self,
        product: super::linear::NativeInputProduct,
    ) -> Result<bool> {
        let Some(_) = self
            .program
            .observed_product_path(product, self.observation)?
        else {
            return Ok(false);
        };
        let Some(super::program::NativePrograms::Alternatives(candidates)) =
            self.program.native_programs()
        else {
            return Ok(false);
        };
        let Some(candidate) = candidates
            .iter()
            .find(|candidate| candidate.root.key.candidate == self.ordinal)
        else {
            return Ok(false);
        };
        Ok(StageProgram::unchanged_xy_program(candidate.walk))
    }

    /// The same immutable occurrence walk serves finite and ordinary loans.
    fn conditional_path(&self, source: Bounds) -> Result<Option<super::path::DirectionalPath<'_>>> {
        let result = (|| {
            let Some(super::program::NativePrograms::Alternatives(candidates)) =
                self.program.native_programs()
            else {
                return Ok(None);
            };
            let Some(candidate) = candidates
                .iter()
                .find(|candidate| candidate.root.key.candidate == self.ordinal)
            else {
                return Ok(None);
            };
            let (input, admitted) = self
                .program
                .candidate_input(candidate.root, super::linear::source_box_input(source));
            if !admitted {
                return Ok(None);
            }
            self.program.conditional_path::<false>(
                input,
                Some(self.observation),
                candidate.walk,
                Some(self.ordinal),
            )
        })();
        if self.program.receipt != self.program.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

impl SourceNominationCell {
    /// Native source inputs represented by this cell, including actual ties.
    pub(crate) const fn input_product(&self) -> NativeInputProduct {
        self.input
    }
}

/// Actual native source/destination rectangles and their input conventions.
pub(super) struct CandidateNomination {
    bounds: [[f64; 4]; 2],
    flags: i32,
}

impl CandidateNomination {
    pub(super) fn capture(stage: &NativeStage<'_>) -> Option<Self> {
        let &[a, b, c, d, e, f, g, h] = stage.candidate_bounds()?;
        Some(Self {
            bounds: [[a, b, c, d], [e, f, g, h]],
            flags: stage.candidate_flags(),
        })
    }

    /// The native cache, not an instantiability query or a domain assertion.
    fn cached_instantiability(&self) -> Option<bool> {
        (self.flags & 64 != 0).then_some(self.flags & 128 != 0)
    }

    /// Constant membership in the actual directional input rectangle.
    ///
    /// Projected and other direct native coordinates require no angular
    /// convention. Degree selection first checks literal membership, then the
    /// native single-turn alias fallback. Latitude is never normalized.
    /// Geocentric converters remain separate, unexecuted requirements.
    /// Closed rectangle edges retain native's inclusive rule.
    fn membership(&self, direction: i32, input: [Interval; 4]) -> Option<bool> {
        let (bounds, longitude) = self.directional_rectangle(direction, input)?;
        if empty_rectangle(bounds) {
            return Some(false);
        }
        let [west, south, east, north] = *bounds;
        let horizontal = [[west, east], [south, north]];
        let [x, y, ..] = input;
        let input = [x, y];
        let contained = |input: [Interval; 2]| {
            horizontal
                .into_iter()
                .zip(input)
                .all(|([lo, hi], axis)| lo <= axis.lower() && axis.upper() <= hi)
        };
        let separated = |input: [Interval; 2]| {
            horizontal
                .into_iter()
                .zip(input)
                .any(|(limits, axis)| axis_separated(limits, axis))
        };
        if contained(input) {
            return Some(true);
        }
        let Some(longitude) = longitude else {
            return separated(input).then_some(false);
        };
        if axis_separated(
            longitude.select([[south, north], [west, east]]),
            longitude.select([y, x]),
        ) {
            return Some(false);
        }
        let interval = longitude.select(input);
        if !one_turn_selector(interval) {
            return None;
        }
        let mut normalized = input;
        let normalize = |value: f64| {
            if value > 180.0 {
                value - 360.0
            } else if value < -180.0 {
                value + 360.0
            } else {
                value
            }
        };
        // A product must stay on one strict native branch. The nomination
        // partition below retains both seam equalities as separate products.
        if interval.lower() < -180.0 && interval.upper() >= -180.0
            || interval.lower() <= 180.0 && interval.upper() > 180.0
        {
            return None;
        }
        *longitude.select(normalized.each_mut()) =
            Interval::from_bounds(normalize(interval.lower()), normalize(interval.upper()));
        if contained(normalized) {
            Some(true)
        } else if separated(input) && separated(normalized) {
            Some(false)
        } else {
            None
        }
    }

    /// Predicate coordinates supported by the native spatial partition.
    ///
    /// One-turn degree aliases retain their RAW executor input. On each strict
    /// branch the add/subtract-360 operation is exact by Sterbenz's lemma.
    /// Farther inputs require native's distinct fmod law and remain unavailable.
    fn predicate_rectangle(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<(&[f64; 4], Option<NativeInputAxis>)> {
        let (bounds, longitude) = self.directional_rectangle(direction, input)?;
        let [x, y, ..] = input;
        if !empty_rectangle(bounds)
            && longitude.is_some_and(|axis| !one_turn_selector(axis.select([x, y])))
        {
            return None;
        }
        Some((bounds, longitude))
    }

    /// Native directional rectangle and longitude lane, before alias admission.
    fn directional_rectangle(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<(&[f64; 4], Option<NativeInputAxis>)> {
        let [forward, reverse] = &self.bounds;
        let (bounds, degree_flags, converter) = if direction > 0 {
            (forward, self.flags & 3, self.flags & 16)
        } else {
            (reverse, (self.flags >> 2) & 3, self.flags & 32)
        };
        let longitude = match degree_flags {
            0 => None,
            1 => Some(NativeInputAxis::X),
            2 => Some(NativeInputAxis::Y),
            _ => return None,
        };
        let [x, y, ..] = input;
        if converter != 0
            || [x, y]
                .iter()
                .any(|axis| !axis.lower().is_finite() || !axis.upper().is_finite())
        {
            return None;
        }
        Some((bounds, longitude))
    }
}

fn axis_separated([lo, hi]: [f64; 2], axis: Interval) -> bool {
    axis.upper() < lo || hi < axis.lower()
}

/// Inputs beyond one native wrap require PROJ's different remainder law.
fn one_turn_selector(longitude: Interval) -> bool {
    longitude.lower() >= -540.0 && longitude.upper() <= 540.0
}

/// Native invalid rectangles nominate no coordinates, including NaN limits.
fn empty_rectangle(bounds @ &[west, south, east, north]: &[f64; 4]) -> bool {
    bounds.iter().any(|value| value.is_nan()) || west > east || south > north
}

impl CandidateProgram<'_> {
    /// Neither native's spatial nomination/retries nor its final fallback can
    /// enter this candidate on the complete input product.
    ///
    /// This does not rank candidates, consult availability or infer success.
    /// An unavailable fallback descriptor cannot authorize exclusion.
    pub(super) fn cannot_execute(
        &self,
        input: [Interval; 4],
        fallback: Option<DispatcherFallback>,
    ) -> bool {
        let fallback_excluded = match fallback {
            Some(DispatcherFallback::Absent) => true,
            Some(DispatcherFallback::Candidate { ordinal }) => ordinal != self.root.key.candidate,
            Some(DispatcherFallback::Fixed) | None => false,
        };
        fallback_excluded
            && self.root.nomination.as_ref().is_some_and(|nomination| {
                nomination.membership(self.root.key.direction, input) == Some(false)
            })
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Borrow mathematics only after PROJ supplies an authentic first success.
    ///
    /// The point predicate and full trace are checked by the existing nominee
    /// owner. This never turns its ordinal into a winner over a larger source box.
    pub(crate) fn observed_coordinate_branch<'map, 'observed>(
        &'map self,
        observation: &'observed CoordinateObservation<'map, 'request>,
    ) -> Result<Option<ObservedCoordinateBranch<'map, 'request, 'observed>>> {
        if !observation.check_request(self)? {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let Some(NativePrograms::Alternatives(candidates)) = program.native_programs() else {
            return Ok(None);
        };
        let point = observation.source();
        let input = source_box_input(Bounds::new_raw(point.x, point.y, point.x, point.y));
        let Some(ordinal) = program.stable_first_nominee(input, observation, &candidates)? else {
            return Ok(None);
        };
        Ok(Some(ObservedCoordinateBranch {
            program,
            ordinal,
            observation,
        }))
    }

    /// Partition actual direct source inputs without predicting native ranking.
    ///
    /// Every candidate contributes its authentic directional predicate edges.
    /// Equality is its own native tie product; exact rounding-cell boundaries
    /// include the complete nearest-input preimage. Single-turn selector aliases
    /// retain raw callback inputs; converters, farther aliases and unavailable
    /// metadata retain Source work. Time and motion
    /// admission remain separate from these spatial predicates.
    pub(crate) fn source_nomination_cells(
        &self,
        source: Bounds,
    ) -> Result<Option<Vec<SourceNominationCell>>> {
        let values = [source.minx(), source.miny(), source.maxx(), source.maxy()];
        let [west, south, east, north] = values;
        if !values.iter().all(|value| value.is_finite()) || west > east || south > north {
            return Ok(None);
        }
        let spans = [[west, east], [south, north]];
        if !self
            .source_coordinate_sheet()
            .keeps_longitude_endpoints([west, east])?
        {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let result = (|| {
            let Some(NativePrograms::Alternatives(candidates)) = program.native_programs() else {
                return Ok(None);
            };
            let input = source_box_input(source);
            let mut cuts = [Vec::new(), Vec::new()];
            for candidate in &candidates {
                let Some(nomination) = candidate.root.nomination.as_ref() else {
                    return Ok(None);
                };
                let Some((bounds, longitude)) =
                    nomination.predicate_rectangle(candidate.root.key.direction, input)
                else {
                    return Ok(None);
                };
                // These predicates are identically false, not missing metadata.
                if empty_rectangle(bounds) {
                    continue;
                }
                let &[left, bottom, right, top] = bounds;
                let edges = [[left, right], [bottom, top]];
                for (([lo, hi], edges), axis_cuts) in spans.into_iter().zip(edges).zip(&mut cuts) {
                    for value in edges {
                        if value.is_finite() && lo <= value && value <= hi {
                            axis_cuts.push(value);
                        }
                    }
                }
                if let Some(axis) = longitude {
                    let [lo, hi] = axis.select(spans);
                    let axis_cuts = axis.select(cuts.each_mut());
                    for value in [-180.0, 180.0] {
                        if lo <= value && value <= hi {
                            axis_cuts.push(value);
                        }
                    }
                    for edge in axis.select(edges) {
                        if !(-180.0..=180.0).contains(&edge) {
                            continue;
                        }
                        for shift in [-360.0, 360.0] {
                            let nearest = edge + shift;
                            // The exact translated edge may lie between raw
                            // floats. Both neighbours isolate its native tie.
                            for value in [nearest.next_down(), nearest, nearest.next_up()] {
                                if lo <= value && value <= hi {
                                    axis_cuts.push(value);
                                }
                            }
                        }
                    }
                }
            }
            let [x_cuts, y_cuts] = cuts;
            let xs = native_products([west, east], x_cuts);
            let ys = native_products([south, north], y_cuts);
            let mut cells = Vec::new();
            for [lo_y, hi_y] in ys {
                for &[lo_x, hi_x] in &xs {
                    let [left, _] = binary64_cell(lo_x)?;
                    let [bottom, _] = binary64_cell(lo_y)?;
                    let [_, right] = binary64_cell(hi_x)?;
                    let [_, top] = binary64_cell(hi_y)?;
                    cells.push(SourceNominationCell {
                        bounds: [left, bottom, right, top],
                        input: NativeInputProduct::new([lo_x, lo_y, hi_x, hi_y]),
                    });
                }
            }
            Ok(Some(cells))
        })();
        if program.receipt != self.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

/// Inclusive native scalar products, retaining equality separately from either side.
fn native_products([lower, upper]: [f64; 2], mut cuts: Vec<f64>) -> Vec<[f64; 2]> {
    cuts.sort_unstable_by(f64::total_cmp);
    cuts.dedup_by(|left, right| crate::geometry::same_topological_coordinate(*left, *right));
    let mut result = Vec::with_capacity(cuts.len().saturating_mul(2).saturating_add(1));
    let mut first = lower;
    let mut push = |first: f64, last: f64| {
        if first <= last {
            result.push([
                if first == 0.0 { -0.0 } else { first },
                if last == 0.0 { 0.0 } else { last },
            ]);
        }
    };
    for cut in cuts {
        push(first, cut.next_down());
        push(cut, cut);
        first = cut.next_up();
    }
    push(first, upper);
    result
}

impl StageProgram<'_, '_> {
    /// Name PROJ's invariant first nominee without computing its ranking.
    ///
    /// This grants no regional law until the complete conditional path also
    /// supplies invocation, reader/domain, regularity and ordinary success.
    pub(super) fn stable_first_nominee(
        &self,
        input: [Interval; 4],
        observation: &CoordinateObservation<'_, '_>,
        programs: &[CandidateProgram<'_>],
    ) -> Result<Option<i32>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if !observation.check_request(self.request)? {
            return Ok(None);
        }
        let Some(receipt) = self.receipt else {
            return Ok(None);
        };
        let Some(selected) = observation.trace().selected_candidate() else {
            return Ok(None);
        };
        let mut selected_root: Option<&Stage> = None;
        for program in programs {
            let Some(member) =
                program.root.nomination.as_ref().and_then(|nomination| {
                    nomination.membership(program.root.key.direction, input)
                })
            else {
                return Ok(None);
            };
            if program.root.key.candidate == selected {
                if !member {
                    return Ok(None);
                }
                selected_root = Some(program.root);
            }
        }
        let Some(root) = selected_root else {
            return Ok(None);
        };
        if receipt.filters_unavailable_candidates()
            && root
                .nomination
                .as_ref()
                .and_then(CandidateNomination::cached_instantiability)
                != Some(true)
        {
            return Ok(None);
        }
        let mut entries = 0_usize;
        let mut exits = 0_usize;
        let mut first = true;
        for sample in observation.trace().horizontal_stages() {
            // The full trace includes failed earlier attempts, unlike phases().
            if sample.candidate != selected || sample.error != 0 {
                return Ok(None);
            }
            if first {
                if sample.event != 0
                    || sample.identity != root.key.identity
                    || sample.direction != root.key.direction
                    || sample.observed_xy().is_none_or(|xy| {
                        let [x, y, ..] = input;
                        xy.into_iter().zip([x, y]).any(|(value, interval)| {
                            value < interval.lower() || value > interval.upper()
                        })
                    })
                {
                    return Ok(None);
                }
                first = false;
            }
            if sample.identity == root.key.identity && sample.direction == root.key.direction {
                if sample.event == 0 {
                    entries = entries.wrapping_add(1);
                } else if sample.event == 2 {
                    if sample.observed_xy().is_none() {
                        return Ok(None);
                    }
                    exits = exits.wrapping_add(1);
                }
            }
        }
        // All spatial predicates are constant, so native's ranking and cache
        // query sites are the same throughout this box. Any availability check
        // actually reached by the authentic observation is now cached; an
        // untouched unknown cache cannot become a newly reached ranking site.
        //
        // In the true-filter regime the selected cached-true member guarantees
        // an eligible nominee exists. In the false-filter regime its spatial
        // predicate alone does. Thus this observed first entry cannot merely
        // be the unconditional fallback. Ordinary domain/success is still
        // established independently by the complete conditional path.
        Ok((entries == 1 && exits == 1).then_some(selected))
    }
}

#[cfg(test)]
mod tests;
