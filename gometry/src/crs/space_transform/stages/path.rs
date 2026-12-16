//! Compositional directional facts through one actual captured native event walk.
//!
//! Nonlinear families end affine ancestry, not range or backward-cover transport.
//! The path retains each native affine portion and family input bank separately;
//! it never selects an operation or evaluates replacement target points.

use super::affine::{ExactAffine, NativeAffinePreimage};
use super::linear::{LinearRun, source_box_input};
use super::program::NativePrograms;
use super::ranges::{GridKernelFacts, GridPreimage};
use super::{Kernel, NativeWalk, Projection, Stage, StageProgram, projection_range};
use crate::crs::in_core::bounds::SourceCover;
use crate::crs::in_core::bounds::azimuthal::Azimuthal;
use crate::crs::in_core::bounds::orthographic::Orthographic;
use crate::crs::{
    CoordinateObservation, DispatcherFallback, NativePhaseKind, StageEvent, StageFamily,
};
use crate::error::{ErrorKind, Result};
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational};

/// Finite-success outcomes, distinct from whole-input domain admission.
pub(super) enum DirectionalPath<'program> {
    /// A complete owning stage proves that no input can finish successfully.
    Empty,
    Range(DirectionalRange<'program>),
    /// Conditional paths for every alternative not proved unreachable by native
    /// nomination and fallback facts; never a selected winner.
    Alternatives {
        branches: Vec<Self>,
        invocation_admitted: bool,
        choice_covered: bool,
    },
}

/// A directional codomain and its independent bank and total-domain facts.
pub(super) struct DirectionalImage {
    /// Complete finite-success bounds in native lane order.
    pub(super) bounds: [Interval; 4],
    /// Geometric handedness only when proved for the complete supplied bank.
    pub(super) reversed: Option<bool>,
    /// The complete directional XY inputs are admitted, not just a subset.
    pub(super) domain_admitted: bool,
}

/// Forward enclosure with independently retained domain and bank facts.
pub(super) struct DirectionalRange<'program> {
    /// Complete finite-success codomain; an unbounded family may retain infinity.
    pub(super) image: [Interval; 4],
    /// Composed injective-bank handedness, never restored after a missing law.
    pub(super) reversed: Option<bool>,
    /// Every preceding phase admits its complete supplied directional XY input.
    pub(super) domain_admitted: bool,
    /// Horizontal preparation and finalization admit the supplied XY input.
    /// Ancillary execution guards remain in ordinary_success; projection-domain
    /// requirements can instead be lent to the current source.
    framing_admitted: bool,
    /// Ordinary native numerical success, distinct from finite-success geometry.
    ordinary_success: bool,
    /// Complete original source box, before native input narrowing.
    input: [Interval; 4],
    /// Ordered inverse-cover operations; unavailable arithmetic remains explicit.
    backward: Vec<BackwardStep<'program>>,
    /// Exact geometric affine model only, never native affine/CORE authority.
    /// An unqualified or non-affine branch reserves no inline matrix storage.
    model: Option<Box<ExactAffine>>,
}

/// A geometric XY law, not interchangeable native executions. Regularity
/// excludes longitude cuts, poles and noninvertible axes, so signed zeros
/// denote the same real coordinate here. Compare the entire recorded axis
/// order, translations, scales and angular units on both sides of the kernel.
#[derive(PartialEq)]
struct InverseEqualArea<'a> {
    prefix: &'a NativeAffinePreimage,
    profile: &'a Azimuthal,
    suffix: &'a NativeAffinePreimage,
    reversed: bool,
}

/// Preserve native arithmetic between successive nonlinear family boundaries.
enum BackwardStep<'program> {
    /// None is unavailable inverse arithmetic, not absence of a forward range.
    Affine(Option<NativeAffinePreimage>),
    Projection {
        /// Captured constructor/direction, borrowed from this same program.
        stage: &'program Stage,
        /// Complete prepared bank on which its outer source cover is interpreted.
        input: [Interval; 4],
        /// Global angular convention at this point of the same ordered walk.
        angular_prefix: Option<bool>,
        /// Requested source-normal basis through this same angular prefix.
        normal_basis: Option<Box<super::surface::NormalBasis>>,
        /// Native preparation preceding the kernel admits its complete box.
        prefix_defined: bool,
    },
    Grid {
        stage: &'program Stage,
        input: [Interval; 4],
        cover: GridPreimage,
        /// Only a qualified constant grid needs an exact translation receipt.
        constant: Option<Box<[ExactRational; 2]>>,
    },
    /// One complete heightless horizontal geodetic/Helmert/geodetic group.
    Datum {
        stage: &'program Stage,
        input: [Interval; 4],
        displacement: [f64; 2],
    },
}

/// Prepared envelopes of pieces already admitted to one captured nonlinear bank.
struct StageBank<'program, 'range> {
    /// Fixed constructor/direction shared by every corresponding path occurrence.
    stage: &'program Stage,
    /// Envelope for branch compatibility only, not a substituted domain query.
    input: [Interval; 4],
    /// An exact same translation can join separated admitted grid pieces.
    constant: Option<&'range [ExactRational; 2]>,
}

/// One conditional radial domain between verified angular and linear owners.
pub(super) struct AngularDomainPath<'path> {
    pub(super) profile: AngularDomainProfile,
    pub(super) prefix: &'path NativeAffinePreimage,
    pub(super) key: super::StageKey,
    pub(super) prepared: [Interval; 4],
    pub(super) reversed: bool,
    pub(super) normal_basis: Option<&'path super::surface::NormalBasis>,
}

/// Actual view profile between the same captured angular prefix and plane suffix.
#[derive(Clone, Copy)]
pub(super) enum AngularDomainProfile {
    Azimuthal(Azimuthal),
    Orthographic(Orthographic),
}

impl AngularDomainProfile {
    pub(super) const fn center_latitude(self) -> f64 {
        match self {
            Self::Azimuthal(profile) => profile.center_latitude,
            Self::Orthographic(profile) => profile.center_latitude(),
        }
    }

    pub(super) fn guard_range(self, input: [Interval; 2]) -> Option<Interval> {
        match self {
            Self::Azimuthal(profile) => profile.guard_range(input),
            Self::Orthographic(profile) => profile.guard_range(input),
        }
    }

    pub(super) fn geometric_guard_range(self, input: [Interval; 2]) -> Option<Interval> {
        match self {
            Self::Azimuthal(profile) => profile.guard_range(input),
            Self::Orthographic(profile) => profile.geometric_guard_range(input),
        }
    }
}

impl<'program> DirectionalPath<'program> {
    /// Every potentially selected native branch has an ordinary successful
    /// numerical programme, independently of finite-success containment.
    pub(super) fn ordinary_success(&self) -> bool {
        match self {
            Self::Empty => false,
            Self::Range(range) => range.domain_admitted && range.ordinary_success,
            Self::Alternatives {
                branches,
                invocation_admitted,
                choice_covered,
            } => {
                *invocation_admitted
                    && *choice_covered
                    && branches.iter().all(Self::ordinary_success)
            },
        }
    }

    /// Reuse this exact walk for a selected-source cap loan. No grid/datum or
    /// second nonlinear prefix is silently treated as an angular convention.
    pub(super) fn angular_domain(&self) -> Option<AngularDomainPath<'_>> {
        let Self::Range(range) = self else {
            return None;
        };
        let [
            BackwardStep::Affine(Some(prefix)),
            BackwardStep::Projection {
                stage,
                input,
                angular_prefix: Some(before),
                prefix_defined: true,
                normal_basis,
            },
            BackwardStep::Affine(Some(suffix)),
        ] = range.backward.as_slice()
        else {
            return None;
        };
        let profile = match stage.kernel.projection()? {
            Projection::Azimuthal(profile) => AngularDomainProfile::Azimuthal(*profile),
            Projection::Orthographic(profile) => AngularDomainProfile::Orthographic(*profile),
            // Other projections do not supply this source-normal radial guard.
            // In particular, Sterea retains its separate principal bank and
            // ordinary directional domain on its own profile.
            Projection::Sterea(_)
            | Projection::Gnomonic
            | Projection::Mercator(_)
            | Projection::Tmerc(_)
            | Projection::Radial(_)
            | Projection::Polar(_)
            | Projection::Mollweide(_)
            | Projection::Cylindrical(_)
            | Projection::EqualAreaCone(_)
            | Projection::MeridionalCone(_)
            | Projection::Pseudocylindrical(_)
            | Projection::TrigPseudocylindrical(_)
            | Projection::Sinusoidal(_) => return None,
        };
        if stage.key.direction < 0 || !range.framing_admitted {
            return None;
        }
        Some(AngularDomainPath {
            profile,
            prefix,
            key: stage.key,
            prepared: *input,
            reversed: *before ^ suffix.reversed(),
            normal_basis: normal_basis.as_deref(),
        })
    }

    /// Retain bank evidence only after every directional portion is regular.
    fn regular_banks(&self) -> Option<(bool, Vec<StageBank<'program, '_>>)> {
        let Self::Range(range) = self else {
            return None;
        };
        if !range.domain_admitted {
            return None;
        }
        let reversed = range.reversed?;
        let mut banks = Vec::new();
        for step in &range.backward {
            match step {
                BackwardStep::Grid {
                    stage,
                    input,
                    constant,
                    ..
                } => banks.push(StageBank {
                    stage,
                    input: *input,
                    constant: constant.as_deref(),
                }),
                BackwardStep::Projection { stage, input, .. }
                | BackwardStep::Datum { stage, input, .. } => banks.push(StageBank {
                    stage,
                    input: *input,
                    constant: None,
                }),
                BackwardStep::Affine(_) => {},
            }
        }
        Some((reversed, banks))
    }

    /// Pull a finite requested image through every captured directional step.
    /// One unavailable branch makes the whole cover unavailable.
    pub(super) fn source_cover(&self, mut target: [Interval; 2]) -> Option<SourceCover> {
        if let Self::Alternatives { branches, .. } = self {
            let mut cover = SourceCover::Empty;
            for branch in branches {
                if let SourceCover::Bounds(next) = branch.source_cover(target)? {
                    cover = SourceCover::Bounds(match cover {
                        SourceCover::Bounds(previous) => interval_box_hull(previous, next),
                        SourceCover::Empty => next,
                    });
                }
            }
            return Some(cover);
        }
        let Self::Range(range) = self else {
            return Some(SourceCover::Empty);
        };
        for step in range.backward.iter().rev() {
            target = match step {
                BackwardStep::Affine(Some(path)) => path.source_box(target)?,
                BackwardStep::Projection { stage, input, .. } => {
                    let cover = projection_range::source_cover(stage, *input, target)?;
                    if disjoint(cover, [input[0], input[1]]) {
                        return Some(SourceCover::Empty);
                    }
                    cover
                },
                BackwardStep::Grid { cover, input, .. } => {
                    let cover = cover.source_cover(target);
                    if disjoint(cover, [input[0], input[1]]) {
                        return Some(SourceCover::Empty);
                    }
                    cover
                },
                BackwardStep::Datum {
                    displacement,
                    input,
                    ..
                } => {
                    let Some(cover) =
                        super::datum::source_cover([input[0], input[1]], target, *displacement)
                    else {
                        return Some(SourceCover::Empty);
                    };
                    cover
                },
                BackwardStep::Affine(None) => return None,
            };
        }
        // Only the original ingress narrows a constructed source position.
        // Inter-stage values are already actual native binary64 outputs.
        let target = target
            .map(|axis| Interval::from_bounds(axis.lower().next_down(), axis.upper().next_up()));
        let [x, y, ..] = range.input;
        Some(if disjoint(target, [x, y]) {
            SourceCover::Empty
        } else {
            SourceCover::Bounds(target)
        })
    }

    /// Common model requires separate invocation, choice and every branch's domain.
    fn common_geometric_model(&self) -> Result<Option<&ExactAffine>> {
        if let Self::Range(range) = self {
            return Ok((range.domain_admitted && range.reversed.is_some())
                .then_some(range.model.as_deref())
                .flatten());
        }
        let Self::Alternatives {
            branches,
            invocation_admitted: true,
            choice_covered: true,
        } = self
        else {
            return Ok(None);
        };
        let mut common: Option<&ExactAffine> = None;
        for branch in branches {
            let Self::Range(range) = branch else {
                return Ok(None);
            };
            if !range.domain_admitted || range.reversed.is_none() {
                return Ok(None);
            }
            let Some(model) = range.model.as_deref() else {
                return Ok(None);
            };
            if model.xy_reversed()?.is_none() {
                return Ok(None);
            }
            if let Some(previous) = common {
                if !previous.same_xy_representation_on(model, range.input)? {
                    return Ok(None);
                }
            } else {
                common = Some(model);
            }
        }
        Ok(common)
    }

    /// An adaptive dispatcher may change nominees across a raster even when
    /// all of them implement one inverse equal-area map. Require every branch
    /// to succeed independently; neither the observed nominee nor matching
    /// orientation supplies a map across the nomination boundary.
    fn inverse_equal_area(&self) -> Option<(InverseEqualArea<'_>, [Interval; 4])> {
        if !self.ordinary_success() {
            return None;
        }
        let branches = match self {
            Self::Range(_) => std::slice::from_ref(self),
            Self::Alternatives { branches, .. } => branches.as_slice(),
            Self::Empty => return None,
        };
        let mut common = None;
        for branch in branches {
            let Self::Range(range) = branch else {
                return None;
            };
            let [
                BackwardStep::Affine(Some(prefix)),
                BackwardStep::Projection { stage, input, .. },
                BackwardStep::Affine(Some(suffix)),
            ] = range.backward.as_slice()
            else {
                return None;
            };
            let Projection::Azimuthal(profile) = stage.kernel.projection()? else {
                return None;
            };
            if stage.key.direction != -1 {
                return None;
            }
            let law = InverseEqualArea {
                prefix,
                profile,
                suffix,
                reversed: range.reversed?,
            };
            let mut hull = *input;
            if let Some((previous, bounds)) = common {
                if previous != law {
                    return None;
                }
                hull = interval_box_hull(bounds, hull);
            }
            common = Some((law, hull));
        }
        common.filter(|(law, bounds)| law.profile.common_bank(-1, *bounds))
    }

    /// A cylinder lift requires exact agreement across every reachable law.
    pub(super) fn exact_periodic_model(&self) -> Result<Option<&ExactAffine>> {
        let Some(model) = self.common_geometric_model()? else {
            return Ok(None);
        };
        if !model.preserves_longitude_period()? {
            return Ok(None);
        }
        if let Self::Alternatives { branches, .. } = self {
            for branch in branches {
                let Some(next) = branch.common_geometric_model()? else {
                    return Ok(None);
                };
                if !model.same_xy_map(next)? {
                    return Ok(None);
                }
            }
        }
        Ok(Some(model))
    }

    /// Complete native bounds, geometric reversal and total-domain status.
    ///
    /// Adaptive admission is established separately from the range union.
    pub(super) fn image(&self) -> Result<Option<DirectionalImage>> {
        match self {
            Self::Empty => Ok(None),
            Self::Range(range) => Ok(Some(DirectionalImage {
                bounds: range.image,
                reversed: range.reversed,
                domain_admitted: range.domain_admitted,
            })),
            Self::Alternatives { branches, .. } => {
                let mut image: Option<[Interval; 4]> = None;
                for branch in branches {
                    if let Some(DirectionalImage { bounds: next, .. }) = branch.image()? {
                        image =
                            Some(image.map_or(next, |previous| interval_box_hull(previous, next)));
                    }
                }
                let reversed = self
                    .common_geometric_model()?
                    .map(ExactAffine::xy_reversed)
                    .transpose()?
                    .flatten()
                    .or_else(|| self.inverse_equal_area().map(|(law, _)| law.reversed));
                Ok(image.map(|bounds| DirectionalImage {
                    bounds,
                    reversed,
                    domain_admitted: reversed.is_some(),
                }))
            },
        }
    }
}

/// Enclose corresponding native lanes without changing their axis order.
pub(super) fn interval_box_hull<const N: usize>(
    mut left: [Interval; N],
    right: [Interval; N],
) -> [Interval; N] {
    for (left, right) in left.iter_mut().zip(right) {
        *left = Interval::from_bounds(
            left.lower().min(right.lower()),
            left.upper().max(right.upper()),
        );
    }
    left
}

/// Clip an already computed outer preimage to its supplied XY box.
pub(super) fn clip_source_cover(mut cover: [Interval; 2], input: [Interval; 2]) -> SourceCover {
    for (cover, input) in cover.iter_mut().zip(input) {
        *cover = Interval::from_bounds(
            cover.lower().max(input.lower()),
            cover.upper().min(input.upper()),
        );
    }
    if cover.iter().all(|axis| axis.lower() <= axis.upper()) {
        SourceCover::Bounds(cover)
    } else {
        SourceCover::Empty
    }
}

/// Compose one linear portion without turning a model into native ancestry.
fn append_model(model: &mut Option<ExactAffine>, portion: Option<ExactAffine>) -> Result<()> {
    match (model.as_mut(), portion) {
        (Some(model), Some(portion)) => model.append_exact(&portion)?,
        _ => *model = None,
    }
    Ok(())
}

/// Strict separation proves empty; unavailable/NaN bounds never do.
fn disjoint(left: [Interval; 2], right: [Interval; 2]) -> bool {
    left.into_iter()
        .zip(right)
        .any(|(left, right)| left.upper() < right.lower() || right.upper() < left.lower())
}

impl StageProgram<'_, '_> {
    /// Apply the actual candidate's invocation time without inventing a T lane.
    /// Omitted geometry time is HUGE_VAL; carried M never substitutes for T.
    pub(super) fn candidate_input(
        &self,
        root: &Stage,
        mut input: [Interval; 4],
    ) -> ([Interval; 4], bool) {
        let context = root.invocation;
        let time = context.and_then(|context| context.coordinate_epoch.or(self.source_epoch));
        let admitted =
            context.is_some_and(|context| !context.requires_input_time || time.is_some());
        if let Some(time) = time {
            input[3] = Interval::exact(time);
        } else if context.is_some_and(|context| !context.requires_input_time) {
            input[3] = Interval::exact(f64::INFINITY);
        }
        (input, admitted)
    }

    /// Ordinary native first success on a complete input product, independently
    /// of the original Source's open-chart or common geographic-bank evidence.
    pub(super) fn observed_product_path(
        &self,
        product: super::linear::NativeInputProduct,
        observation: &CoordinateObservation<'_, '_>,
    ) -> Result<Option<DirectionalPath<'_>>> {
        let Some(NativePrograms::Alternatives(programs)) = self.native_programs() else {
            return Ok(None);
        };
        let [west, south, east, north] = *product.bounds();
        let input = source_box_input(Bounds::new_raw(west, south, east, north));
        let Some(ordinal) = self.stable_first_nominee(input, observation, &programs)? else {
            return Ok(None);
        };
        let Some(program) = programs
            .iter()
            .find(|program| program.root.key.candidate == ordinal)
        else {
            return Ok(None);
        };
        let (input, admitted) = self.candidate_input(program.root, input);
        if !admitted {
            return Ok(None);
        }
        Ok(self
            .conditional_path::<false>(input, Some(observation), program.walk, Some(ordinal))?
            .filter(DirectionalPath::ordinary_success))
    }

    /// Qualify actual pieces without admitting discarded rectangle-hull points.
    ///
    /// Each nonlinear occurrence must have both a regular piece and a compatible
    /// common family bank. The parity equality below is only a consistency check;
    /// it cannot replace those domain, branch and injectivity laws.
    pub(super) fn common_regularity(&self, sources: &[Bounds]) -> Result<Option<bool>> {
        self.common_path_regularity(
            sources
                .iter()
                .map(|&source| self.directional_path(source_box_input(source), None)),
        )
    }

    /// Aggregate complete conditional paths, including authentic observed caps.
    ///
    /// Observations do not replace each path's domain or common family-bank law.
    pub(super) fn common_path_regularity<'program>(
        &'program self,
        paths: impl IntoIterator<Item = Result<Option<DirectionalPath<'program>>>>,
    ) -> Result<Option<bool>> {
        let mut paths = paths.into_iter();
        let Some(Some(path)) = paths.next().transpose()? else {
            return Ok(None);
        };
        let physical_forward = matches!(
            self.request.source_domain(),
            crate::geometry::TopologyDomain::Chart(_)
                | crate::geometry::TopologyDomain::Spherical(_)
        ) && matches!(
            self.request.target_domain(),
            crate::geometry::TopologyDomain::Cartesian
        );
        let physical_inverse = matches!(
            self.request.target_domain(),
            crate::geometry::TopologyDomain::Chart(_)
                | crate::geometry::TopologyDomain::Spherical(_)
        ) && matches!(
            self.request.source_domain(),
            crate::geometry::TopologyDomain::Cartesian
        );
        if (physical_forward || physical_inverse)
            && let Some(law) = self.polar_physical_law()?
            && (physical_forward && law.direction > 0 || physical_inverse && law.direction < 0)
        {
            if !path.ordinary_success() {
                return Ok(None);
            }
            for next in paths {
                let Some(next) = next? else {
                    return Ok(None);
                };
                if !next.ordinary_success() {
                    return Ok(None);
                }
            }
            return Ok(Some(law.reversed));
        }
        if let Some(model) = path.common_geometric_model()? {
            let Some(reversed) = model.xy_reversed()? else {
                return Ok(None);
            };
            for next in paths {
                let Some(next) = next? else {
                    return Ok(None);
                };
                let Some(next_model) = next.common_geometric_model()? else {
                    return Ok(None);
                };
                let input = match &next {
                    DirectionalPath::Range(range) => range.input,
                    DirectionalPath::Alternatives { branches, .. } => {
                        let Some(DirectionalPath::Range(range)) = branches.first() else {
                            return Ok(None);
                        };
                        range.input
                    },
                    DirectionalPath::Empty => return Ok(None),
                };
                if !model.same_xy_representation_on(next_model, input)? {
                    return Ok(None);
                }
            }
            return Ok(Some(reversed));
        }
        if let Some((law, mut hull)) = path.inverse_equal_area() {
            for next in paths {
                let Some(next) = next? else { return Ok(None) };
                let Some((other, bounds)) = next.inverse_equal_area() else {
                    return Ok(None);
                };
                if law != other {
                    return Ok(None);
                }
                hull = interval_box_hull(hull, bounds);
            }
            return Ok(law.profile.common_bank(-1, hull).then_some(law.reversed));
        }
        let Some((reversed, mut banks)) = path.regular_banks() else {
            return Ok(None);
        };
        for path in paths {
            let Some(path) = path? else {
                return Ok(None);
            };
            let Some((next_reversed, next)) = path.regular_banks() else {
                return Ok(None);
            };
            if next_reversed != reversed || next.len() != banks.len() {
                return Ok(None);
            }
            for (bank, next) in banks.iter_mut().zip(next) {
                if bank.stage.key != next.stage.key {
                    return Ok(None);
                }
                bank.input = interval_box_hull(bank.input, next.input);
                if bank.constant != next.constant {
                    bank.constant = None;
                }
            }
        }
        for bank in banks {
            if bank.stage.family == StageFamily::Grid {
                if bank.constant.is_some() {
                    continue;
                }
                // A complete common phase-input bridge establishes one global
                // contraction; matching local orientation across gaps does not.
                if !matches!(
                    self.fixed_grid_facts(bank.stage, bank.input)?,
                    Some(GridKernelFacts::Range(facts)) if facts.regular
                ) {
                    return Ok(None);
                }
            } else if matches!(bank.stage.kernel, Kernel::Cartesian) {
                if !self.datum_bank(bank.stage, bank.input) {
                    return Ok(None);
                }
            } else if !projection_range::common_bank(bank.stage, bank.input) {
                return Ok(None);
            }
        }
        Ok(Some(reversed))
    }

    /// One source box through the SAME ordered directional native program.
    ///
    /// Optional observations supply real raw centers/readers; pure family bounds
    /// still work before any source execution. Missing optional family facts are
    /// residual source-controller work, not an unsupported-input verdict.
    pub(super) fn directional_path(
        &self,
        input: [Interval; 4],
        observation: Option<&CoordinateObservation<'_, '_>>,
    ) -> Result<Option<DirectionalPath<'_>>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        let Some(programs) = self.native_programs() else {
            return Ok(None);
        };
        match programs {
            NativePrograms::Fixed(events) => self.fixed_path::<false>(input, observation, events),
            NativePrograms::Alternatives(programs) => {
                let source_admitted = self.request.source_geographic_frame().is_none_or(|frame| {
                    frame.bounds_certify_ordinary_support(Bounds::new_raw(
                        input[0].lower(),
                        input[1].lower(),
                        input[0].upper(),
                        input[1].upper(),
                    ))
                });
                if source_admitted
                    && let Some(observation) = observation
                    && let Some(ordinal) =
                        self.stable_first_nominee(input, observation, &programs)?
                    && let Some(program) = programs
                        .iter()
                        .find(|program| program.root.key.candidate == ordinal)
                {
                    let (candidate_input, admitted) = self.candidate_input(program.root, input);
                    if admitted
                        && let Some(path) = self.conditional_path::<false>(
                            candidate_input,
                            Some(observation),
                            program.walk,
                            Some(ordinal),
                        )?
                        && matches!(&path, DirectionalPath::Range(range)
                            if range.domain_admitted
                                && range.reversed.is_some()
                                && range.ordinary_success)
                    {
                        return Ok(Some(path));
                    }
                }
                let mut branches = Vec::with_capacity(programs.len());
                let mut invocation_admitted = source_admitted;
                // Native supplies a modeled choice if it reaches its fallback.
                // This does not suppress earlier numerical/resource/only-best
                // errors or replace any branch's domain/invocation obligations.
                let choice_covered = matches!(self.fallback, Some(DispatcherFallback::Candidate { ordinal })
                    if programs.iter().any(|program| program.root.key.candidate == ordinal));
                for program in programs {
                    if program.cannot_execute(input, self.fallback) {
                        // This branch cannot be entered, unlike Empty's failed
                        // execution. Its ancillary obligations are unreachable
                        // too; all other candidates retain their native errors.
                        continue;
                    }
                    let (candidate_input, admitted) = self.candidate_input(program.root, input);
                    invocation_admitted &= admitted;
                    let Some(branch) = self.conditional_path::<false>(
                        candidate_input,
                        observation,
                        program.walk,
                        Some(program.root.key.candidate),
                    )?
                    else {
                        return Ok(None);
                    };
                    branches.push(branch);
                }
                if self.receipt != self.request.selection_policy_receipt() {
                    return Err(ErrorKind::SelectionPolicyChanged.into());
                }
                Ok(Some(DirectionalPath::Alternatives {
                    branches,
                    invocation_admitted,
                    choice_covered,
                }))
            },
        }
    }

    /// Correlated source queries request extra normal algebra from the same
    /// fixed event walk; ordinary range work does not construct it.
    pub(super) fn directional_path_with_normals(
        &self,
        input: [Interval; 4],
        observation: Option<&CoordinateObservation<'_, '_>>,
    ) -> Result<Option<DirectionalPath<'_>>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        self.fixed_path::<true>(input, observation, events)
    }

    fn fixed_path<'program, const NORMALS: bool>(
        &'program self,
        input: [Interval; 4],
        observation: Option<&CoordinateObservation<'_, '_>>,
        events: NativeWalk<'program>,
    ) -> Result<Option<DirectionalPath<'program>>> {
        let context = events.first().and_then(|event| event.stage.invocation);
        let time = context
            .and_then(|context| context.coordinate_epoch)
            .or(self.source_epoch);
        if context.is_some_and(|context| context.requires_input_time) && time.is_none() {
            return Ok(None);
        }
        let mut input = input;
        if let Some(time) = time {
            input[3] = Interval::exact(time);
        } else if context.is_some_and(|context| !context.requires_input_time) {
            input[3] = Interval::exact(f64::INFINITY);
        }
        self.conditional_path::<NORMALS>(input, observation, events, None)
    }

    pub(super) fn conditional_path<'program, const NORMALS: bool>(
        &'program self,
        input: [Interval; 4],
        observation: Option<&CoordinateObservation<'_, '_>>,
        events: NativeWalk<'program>,
        candidate: Option<i32>,
    ) -> Result<Option<DirectionalPath<'program>>> {
        if events.first().is_some_and(|event| {
            let root = event.stage;
            root.family != StageFamily::AdaptiveSelection && !root.has_directional_kernel
        }) {
            // pj_fwd4d/pj_inv4d must return an error coordinate after any
            // preparation when every requested-direction callback is absent.
            // This grants neither ordinary success nor dispatcher reachability.
            return Ok(Some(DirectionalPath::Empty));
        }
        if events
            .first()
            .is_none_or(|event| !event.stage.motion_admitted)
        {
            return Ok(None);
        }
        if self.external_motion {
            let Some(observation) = observation else {
                return Ok(None);
            };
            if !observation.check_request(self.request)? {
                return Ok(None);
            }
            // A successful SAME-request terminal observation also establishes
            // that native's selected-operation final motion check was reached.
            // Its root graph predicate still has to hold for this whole path.
        }
        let inputs = observation
            .map_or_default(|observation| observation.phases(NativePhaseKind::PreparedInput));
        let outputs = observation
            .map_or_default(|observation| observation.phases(NativePhaseKind::KernelOutput));
        for phase in inputs.iter().chain(&outputs) {
            if !phase.mapping.belongs_to(self.request) {
                return Ok(None);
            }
            phase.mapping.check_selection()?;
        }
        let mut native_input = input;
        let unprovided_z = native_input[2].lower() == f64::NEG_INFINITY
            && native_input[2].upper() == f64::INFINITY;
        if self.request.horizontal_input_is_heightless()?
            || unprovided_z && self.request.can_map_sample_xy()?
        {
            // Keep actual record policy distinct from explicitly unprovided
            // geometry XY. Only proven XY independence lets the latter choose
            // the same zero supplied by an XY-only call; a provided physical-Z
            // interval is never replaced by this representative.
            native_input[2] = Interval::exact(0.0);
        }
        let mut run = LinearRun::with_preimage(native_input);
        let mut model = Some(ExactAffine::identity());
        let mut backward = Vec::new();
        let mut ordinary_success = true;
        let mut projection_domain = true;
        let mut angular = self.request.source_geographic_frame().map(|frame| {
            let convention = super::surface::AngularSurface::new(frame);
            if NORMALS {
                convention.with_normal_basis(frame)
            } else {
                convention
            }
        });
        let mut cursor = 0_usize;
        while let Some(event) = events.get(cursor) {
            let stage = event.stage;
            // Track the same angular convention alongside native arithmetic,
            // before its first nonlinear kernel. This is one event walk, not
            // another selector or an independently reconstructed prefix.
            let mut angular_prefix = None;
            let mut normal_basis = None;
            if event.phase == StageEvent::Kernel
                && !matches!(
                    stage.kernel,
                    Kernel::Common
                        | Kernel::Affine(_)
                        | Kernel::Axis(_)
                        | Kernel::Units(_)
                        | Kernel::CoordinateSet(_)
                        | Kernel::ZStack { .. }
                )
            {
                if let Some(mut convention) = angular.take()
                    && convention.prepare(stage)
                    && convention.radian_axes()
                {
                    angular_prefix = Some(convention.reversed);
                    normal_basis = convention.take_normal_basis()?;
                }
            } else if let Some(convention) = angular.as_mut() {
                let admitted = match event.phase {
                    StageEvent::Enter => {
                        stage.frame.has_identity_phase == 0 && convention.enter(stage)
                    },
                    StageEvent::Kernel => convention.prepare(stage) && convention.kernel(stage)?,
                    StageEvent::KernelOutput => convention.finalize(stage),
                    StageEvent::Leave | StageEvent::Omitted => true,
                    StageEvent::LookupEnter | StageEvent::LookupLeave => false,
                };
                if !admitted {
                    angular = None;
                }
            }
            let available = match event.phase {
                StageEvent::Enter => {
                    // An unprovided ancillary lane cannot establish complete
                    // numerical execution, but does not revoke independent XY
                    // domain or geometric framing. Record execution separately.
                    ordinary_success &= run.ordinary_preparation(stage);
                    run.enter(stage)
                },
                StageEvent::Kernel => {
                    if !run.prepare_kernel(stage)? {
                        return Ok(None);
                    }
                    if matches!(stage.kernel, Kernel::Cartesian) && stage.key.direction > 0 {
                        let bounds = run.bounds();
                        let Some(facts) = Self::datum_group(events.split_at(cursor).1, bounds)
                        else {
                            return Ok(None);
                        };
                        model = None;
                        backward.push(BackwardStep::Affine(run.take_preimage()));
                        backward.push(BackwardStep::Datum {
                            stage,
                            input: bounds,
                            displacement: facts.displacement,
                        });
                        ordinary_success &= facts.domain_admitted;
                        run.datum_output(facts.image, facts.regular, facts.domain_admitted);
                        run.begin_preimage();
                        run.begin_affine_portion();
                        // The group owns both native Cartesian kernels and the
                        // resolved Helmert between them, through inverse output.
                        cursor = cursor.wrapping_add(10);
                        continue;
                    } else if stage.family == StageFamily::Grid {
                        let bounds = run.bounds();
                        let Some(facts) = self.fixed_grid_facts(stage, bounds)? else {
                            return Ok(None);
                        };
                        let GridKernelFacts::Range(facts) = facts else {
                            return Ok(Some(DirectionalPath::Empty));
                        };
                        ordinary_success &= facts.ordinary_success;
                        append_model(&mut model, run.take_affine_relation())?;
                        match (model.as_mut(), facts.constant_bank.as_ref()) {
                            (Some(model), Some(translation)) if facts.range.ancillary_preserved => {
                                model.translate_xy(translation)?;
                            },
                            _ => model = None,
                        }
                        backward.push(BackwardStep::Affine(run.take_preimage()));
                        backward.push(BackwardStep::Grid {
                            stage,
                            input: bounds,
                            cover: facts.cover,
                            constant: facts.constant_bank.map(Box::new),
                        });
                        run.grid_output(
                            facts.range.image,
                            facts.regular,
                            facts.domain_admitted,
                            facts.range.ancillary_preserved,
                        );
                        run.begin_preimage();
                        run.begin_affine_portion();
                        true
                    } else if matches!(stage.kernel, Kernel::Projection(_)) {
                        model = None;
                        let prepared = run.bounds();
                        let observed_input = inputs.iter().find(|phase| {
                            phase.mapping.identity() == stage.key.identity
                                && phase.mapping.direction() == stage.key.direction
                                && candidate
                                    .is_none_or(|candidate| phase.mapping.candidate() == candidate)
                        });
                        let observed_output = outputs.iter().find(|phase| {
                            phase.mapping.identity() == stage.key.identity
                                && phase.mapping.direction() == stage.key.direction
                                && candidate
                                    .is_none_or(|candidate| phase.mapping.candidate() == candidate)
                        });
                        let Some(image) = projection_range::image(
                            stage,
                            prepared,
                            observed_input.map(|phase| [phase.point.x, phase.point.y]),
                            observed_output.map(|phase| [phase.point.x, phase.point.y]),
                        ) else {
                            return Ok(None);
                        };
                        backward.push(BackwardStep::Affine(run.take_preimage()));
                        backward.push(BackwardStep::Projection {
                            stage,
                            input: prepared,
                            angular_prefix,
                            normal_basis,
                            prefix_defined: run.native_xy_defined(),
                        });
                        projection_domain &= image.domain_admitted;
                        // The same captured angular walk proves a physical
                        // sphere convention, independently of literal wrapping.
                        // It ends at this first nonlinear kernel and cannot
                        // restore ancestry after a grid, datum or projection.
                        let physical_prefix = angular_prefix.filter(|_| {
                            matches!(
                                self.request.source_domain(),
                                crate::geometry::TopologyDomain::Spherical(_)
                            )
                        });
                        run.projection_output(image.xy, image.reversed, physical_prefix);
                        run.begin_preimage();
                        run.begin_affine_portion();
                        true
                    } else {
                        run.kernel(stage)?
                    }
                },
                StageEvent::KernelOutput => run.finalize_kernel(stage)?,
                StageEvent::Leave
                | StageEvent::Omitted
                | StageEvent::LookupEnter
                | StageEvent::LookupLeave => true,
            };
            if !available {
                return Ok(None);
            }
            cursor = cursor.wrapping_add(1);
        }
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        let image = run.bounds();
        let reversed = run.geometric_reversed();
        let framing_admitted = run.native_xy_defined();
        let domain_admitted = framing_admitted && projection_domain;
        let model = if domain_admitted && reversed.is_some() {
            append_model(&mut model, run.take_affine_relation())?;
            model.map(Box::new)
        } else {
            None
        };
        backward.push(BackwardStep::Affine(run.into_preimage()));
        Ok(Some(DirectionalPath::Range(DirectionalRange {
            image,
            reversed,
            domain_admitted,
            framing_admitted,
            ordinary_success: ordinary_success && domain_admitted,
            input,
            backward,
            model,
        })))
    }
}

#[cfg(test)]
mod fixed_epoch_tests;
#[cfg(test)]
mod tests;
