//! Bounded continuous clearance over borrowed, model-owned selected support.
//!
//! Adapters own membership, source covers and one-Lipschitz objective evaluation. This
//! frontier owns refinement and its generated-work account, never topology or
//! coordinate publication. Hausdorff, coverage gaps and inscribed circles can
//! share it without rebuilding a selected component as a Shape. The same frontier
//! can nest a farthest-source objective inside a minimum-radius search.

use crate::error::Result;
use crate::geometry::{NearestDistanceBounds, Point};

pub(crate) mod cover;
pub(crate) mod empty_cap;
pub(crate) mod normal_cell;
pub(crate) mod normal_section;
mod search;
pub(crate) mod world;
pub(crate) use search::search_clearance;

/// Ordinary circle and empty-cap objective accuracy relative to attained radius.
pub(crate) const AUTOMATIC_CIRCLE_RELATIVE_ERROR: f64 = 0.002;

#[cfg(test)]
pub(crate) mod counters;
#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests;

/// A physical ball covering the selected portion of one source patch.
///
/// Coordinates use the source/target adapters' common native frame. `radius`
/// is in metres and includes coordinate and construction allowances. A center
/// outside a partially occupied patch supplies a cover only. `selected` binds
/// a numerical probe to its source witness; `witness_error` accounts for
/// publication displacement. Consumers requiring a covered output center
/// admit only probes whose published position satisfies that contract.
pub(crate) struct ClearanceProbe<W> {
    /// Native-frame center of the covering ball.
    pub(crate) center: Point,
    /// Original-source locator when the probe represents a witness; absence
    /// supplies a cover only. The adapter owns provenance and placement error.
    pub(crate) selected: Option<W>,
    /// Physical placement error between an emitted probe and its source witness.
    /// Zero is required when the caller's published center must be covered.
    pub(crate) witness_error: f64,
    /// Physical cover radius, including source-position uncertainty, in metres.
    pub(crate) radius: f64,
}

/// Continuous traversal of one already-composed semantic source.
///
/// Initial patches cover all selected support, including isolated points.
/// Witnesses belong to that support. `probe == None` excludes the complete
/// patch; a declined split retains its bound as practical parameter exhaustion.
/// Target-specific native coverage and correspondence bounds stay in the
/// adapter, not in the shared target contract.
pub(crate) trait ClearanceSource<T: ClearanceObjective> {
    /// Model-owned patch identity and refinement parameters.
    type Patch;
    /// Opaque original-source identity/parameter, not reconstructed from XY.
    /// Distance-only adapters may use `()`; publishing adapters retain their
    /// known-node versus projected-inverse and recipient identity here.
    type Witness;

    /// Cover the complete source without charging its input-sized preparation.
    fn initial_patches(&self) -> Result<Vec<Self::Patch>>;
    /// Visit actual selected source points to seed the incumbent.
    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<Self::Witness>) -> Result<()>>(
        &mut self,
        visit: Visitor,
    ) -> Result<()>;
    /// Cover a patch, or establish that its complete support is unselected.
    fn probe(&mut self, patch: &Self::Patch) -> Result<Option<ClearanceProbe<Self::Witness>>>;
    /// Replace a parent by two patches covering its complete selected support.
    /// Absence means practical resolution is exhausted, not that it is empty.
    fn split(&self, patch: &Self::Patch) -> Result<Option<[Self::Patch; 2]>>;
    /// Whether this patch is known to contain a selected source point.
    ///
    /// A nonempty cover can bound a maximum from below even when no native
    /// floating-point probe in the patch is an attained source witness.
    fn patch_nonempty(&self, _patch: &Self::Patch) -> bool {
        false
    }
    /// Optional independent upper bound for this entire patch in metres.
    /// Absence leaves the sampled objective plus cover radius in force.
    fn additional_upper(
        &self,
        _patch: &Self::Patch,
        _target: &mut T,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        Ok(None)
    }

    /// Optional lower bound over the entire selected patch, for minimum search.
    ///
    /// Primitive/analytic closures of flat minima belong here. Absence retains
    /// the sampled lower bound minus the physical cover radius. Neither hook
    /// selects a witness or assumes a smooth contributor envelope. This bounds
    /// the complete objective, not just one nominated contributor.
    fn additional_lower(
        &self,
        _patch: &Self::Patch,
        _target: &mut T,
        _absolute_error: Option<f64>,
    ) -> Result<Option<f64>> {
        Ok(None)
    }
}

/// Prepared nonnegative, one-Lipschitz physical objective in the native frame.
///
/// Nearest and farthest distance to a fixed closed support both satisfy the
/// Lipschitz rule. Values and accuracy targets are metres. Every eligible
/// contributor, including unresolved work, participates in the returned interval.
/// Numerical/work exhaustion widens bounds instead of inventing completion.
pub(crate) trait ClearanceObjective {
    /// Original attaining locator/parameter and publication qualification.
    /// This may encode ordinary absence or unresolved identity when necessary.
    /// Numerical estimates stay in the returned bounds rather than being copied
    /// into this identity payload.
    type Witness;

    /// Evaluate a native-frame probe with a best-effort physical accuracy target.
    /// Actual admission/provider failures propagate; unresolved work stays bounded.
    /// `Some` is finite and nonnegative. `None` invokes the provider's ordinary
    /// numerical policy, without substituting infinity or a coarse tolerance.
    /// Nested refinement spends the same operation-owned work account.
    fn evaluate(
        &mut self,
        point: Point,
        absolute_error: Option<f64>,
        work: &mut crate::geometry::ExpansionBudget,
    ) -> Result<ClearanceSample<Self::Witness>>;
}

/// A selected source point and its opaque original-source identity.
#[derive(Debug)]
pub(crate) struct ClearanceWitness<W> {
    /// Evaluated position in the adapters' common native frame.
    pub(crate) point: Point,
    /// Owner-defined identity, inverse qualification and recipient provenance.
    pub(crate) locator: W,
}

/// One point's complete objective value, including its own uncertainty.
#[derive(Debug)]
pub(crate) struct ClearanceSample<W> {
    /// Physical objective interval and estimate for this probe only.
    pub(crate) bounds: ClearanceSampleBounds,
    /// Owner-defined original target identity attaining `bounds.estimate`,
    /// including inverse/recipient qualification. Aggregate bounds may be
    /// strengthened by other target contributors without changing this token.
    pub(crate) witness: W,
}

/// One probe's estimated objective and complete numerical bounds, in metres.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ClearanceSampleBounds {
    /// Attained numerical estimate.
    pub(crate) estimate: f64,
    /// Lower bound on the complete objective at the probe.
    pub(crate) lower: f64,
    /// Upper bound on the complete objective at the probe.
    pub(crate) upper: f64,
}

impl From<NearestDistanceBounds> for ClearanceSampleBounds {
    fn from(bounds: NearestDistanceBounds) -> Self {
        Self {
            estimate: bounds.estimate,
            lower: bounds.lower,
            upper: bounds.upper,
        }
    }
}

impl From<ClearanceSampleBounds> for NearestDistanceBounds {
    fn from(bounds: ClearanceSampleBounds) -> Self {
        Self {
            estimate: bounds.estimate,
            lower: bounds.lower,
            upper: bounds.upper,
        }
    }
}

impl From<NearestDistanceBounds> for ClearanceSample<()> {
    fn from(bounds: NearestDistanceBounds) -> Self {
        Self {
            bounds: bounds.into(),
            witness: (),
        }
    }
}

/// The one attained estimate authority, retaining both original witness tokens.
#[derive(Debug)]
pub(crate) struct ClearanceAttainment<S, T> {
    /// Selected source point and its original locator.
    pub(crate) source: ClearanceWitness<S>,
    /// Bounds belong to this source point, not a different probe that supplied
    /// a stronger global bound. Circle radii use this point's lower bound.
    pub(crate) sample: ClearanceSample<T>,
}

/// Bounds in metres for a complete source objective.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ClearanceBounds {
    /// Lower bound on the complete minimum or maximum objective.
    pub(crate) lower: f64,
    /// Upper bound on the complete minimum or maximum objective.
    pub(crate) upper: f64,
}

impl ClearanceBounds {
    /// No independently known physical bound beyond nonnegativity.
    pub(crate) const UNKNOWN: Self = Self {
        lower: 0.0,
        upper: f64::INFINITY,
    };
}

/// A best-effort extremum and the complete surviving optimization interval.
///
/// The attained estimate and native center derive from one witness. Global
/// bounds include all queued, pruned and unrefinable work; they must not be
/// substituted for the selected point's own objective bounds. Absence means no
/// selected probe was attained. Publication remains the consumer's operation.
#[derive(Debug)]
pub(crate) struct ClearanceResult<S, T> {
    /// Probe with the smallest/largest objective estimate, keeping the first tie.
    /// Its own interval can be wider than the complete objective's bounds.
    pub(crate) attained: Option<ClearanceAttainment<S, T>>,
    /// Complete-objective bounds, not a radius at `attained.source.point`.
    pub(crate) bounds: ClearanceBounds,
}

impl<S, T> ClearanceResult<S, T> {
    /// Derive the estimate from its original witness, without manufacturing one
    /// when no selected source probe was attained.
    pub(crate) fn estimate(&self) -> Option<f64> {
        self.attained
            .as_ref()
            .map(|value| value.sample.bounds.estimate)
    }

    /// A witnessed estimate or an independently known positive objective floor.
    fn accuracy_scale(&self) -> Option<f64> {
        self.estimate()
            .filter(|value| value.is_finite() && *value > 0.0)
            .or_else(|| {
                (self.bounds.lower > 0.0 && self.bounds.lower.is_finite())
                    .then_some(self.bounds.lower)
            })
    }
}

/// Physical accuracy selection, with a caller-qualified numerical floor.
///
/// Omitted accuracy scales with the measured separation. Zero requests the
/// numerical/work limit. An unmet target is retained in the output bounds.
#[derive(Clone, Copy)]
pub(crate) struct ClearanceAccuracy {
    selection: ClearanceAccuracySelection,
    numerical_floor: f64,
}

#[derive(Clone, Copy)]
enum ClearanceAccuracySelection {
    Relative(f64),
    Absolute(f64),
}

impl ClearanceAccuracy {
    /// Circle objectives use radius-scaled automatic accuracy.
    pub(crate) fn circle(requested: Option<f64>, numerical_floor: f64) -> Self {
        requested.map_or_else(
            || Self::relative(AUTOMATIC_CIRCLE_RELATIVE_ERROR, numerical_floor),
            |value| Self::new(Some(value), numerical_floor),
        )
    }

    /// Use an admitted finite nonnegative request and model-qualified floor.
    /// An infinite floor explicitly leaves the numerical domain unqualified.
    pub(crate) fn new(requested: Option<f64>, numerical_floor: f64) -> Self {
        Self {
            selection: requested.map_or_else(
                || ClearanceAccuracySelection::Relative(f64::EPSILON.sqrt()),
                ClearanceAccuracySelection::Absolute,
            ),
            numerical_floor,
        }
    }

    /// Scale an automatic target to the attained objective value.
    pub(crate) const fn relative(fraction: f64, numerical_floor: f64) -> Self {
        Self {
            selection: ClearanceAccuracySelection::Relative(fraction),
            numerical_floor,
        }
    }

    /// Return the requested objective gap at the given separation scale.
    pub(crate) fn target(self, separation: f64) -> f64 {
        let requested = match self.selection {
            ClearanceAccuracySelection::Relative(fraction) => fraction * separation,
            ClearanceAccuracySelection::Absolute(value) => value,
        };
        requested.max(self.numerical_floor)
    }

    fn query_error(self, separation: Option<f64>) -> Option<f64> {
        if separation.is_none_or(|value| !value.is_finite() || value <= 0.0)
            && !matches!(self.selection, ClearanceAccuracySelection::Absolute(_))
        {
            return None;
        }
        let gap = self.target(separation.unwrap_or(0.0));
        gap.is_finite().then_some(gap * 0.25)
    }
}

/// Whether a consumer needs an extremum or a threshold decision.
#[derive(Clone, Copy)]
pub(crate) enum ClearanceGoal {
    /// Optimize until accuracy, parameter resolution or generated work stops it.
    Maximum,
    /// Maximize this source as part of a larger maximum already known to be
    /// at least the supplied value. Directed bounds remain local to this source.
    MaximumWithIncumbent(f64),
    /// Minimize distance to the complete target, including contributor switches.
    Minimum,
    /// Minimize until the distance is at most this finite nonnegative limit,
    /// or the complete source lower bound exceeds it.
    ///
    /// Accuracy, work or parameter exhaustion may leave straddling bounds.
    /// Consumers must preserve that unresolved outcome rather than decide from
    /// the attained estimate.
    Within(f64),
    /// Decide whether the maximum exceeds this finite nonnegative limit.
    /// Stop at an attained lower bound above the limit or a complete upper bound
    /// at most the limit. Unvisited work retains its whole-domain upper bound.
    Above(f64),
}

impl ClearanceGoal {
    fn proved<S, T>(self, result: &ClearanceResult<S, T>) -> bool {
        match self {
            Self::Maximum | Self::MaximumWithIncumbent(_) | Self::Minimum => false,
            Self::Within(limit) => result.bounds.upper <= limit || result.bounds.lower > limit,
            Self::Above(limit) => {
                result.bounds.upper <= limit
                    || result
                        .attained
                        .as_ref()
                        .is_some_and(|attained| attained.sample.bounds.lower > limit)
            },
        }
    }
}
