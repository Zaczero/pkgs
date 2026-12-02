//! Request-scoped selected-source requirements from the actual ordered map.
//!
//! Geometry proves primitive relations on its current source. These loans never
//! mark an excluded rectangular hull as admitted or create original field data.

use super::super::linear::source_box_input;
use super::super::program::NativePrograms;
use super::super::{Backend, StageKey, StageProgram};
use crate::crs::{CoordinateObservation, SelectionPolicyReceipt, SpaceCoordinateRequest};
use crate::error::{ErrorKind, Result};
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, Point, TopologyDomain};

mod normal_arc;
mod original_curve;
pub(crate) use normal_arc::CoordinateNormalArc;

/// Geometry needs one common map; independent fields need their own domains.
#[derive(Clone, Copy)]
pub(crate) enum CoordinateMapUse {
    Geometry,
    Field,
}

/// One complete primitive obligation in unchanged source-native coordinates.
#[derive(Clone, Copy)]
pub(crate) enum CoordinateDomainRequirement {
    /// The actual fixed map excludes this physical source point.
    ExcludedPoint(Point),
    /// A connected required angular exclusion is absent from selected support.
    /// Geometry may require a stronger bank than native finite visibility.
    /// The reference is a verified excluded interior location, not an original
    /// source record or a cap polygon.
    AngularExclusion { reference: Point },
}

/// Relation of an entire supplied source/input-positioning box to a requirement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoordinateDomainRelation {
    Allowed,
    Excluded,
    Unresolved,
}

enum DomainKind<'map, 'request> {
    Boxes,
    Fixed(CoordinateDomainRequirement),
    Angular {
        program: StageProgram<'map, 'request>,
        key: StageKey,
        requirement: CoordinateDomainRequirement,
    },
}

/// Actual role of this loan; curve domain alone supplies no surface orientation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CoordinateCredit {
    Field,
    Surface { reversed: bool },
    CurveDomain,
}

/// Conditional complete-current-source law, not a complete-box credit.
///
/// The caller owns completeness of its use enclosures and must prove every
/// returned requirement on selected interiors, boundaries, guards and independent
/// field inputs. Actual execution and publication guards remain mandatory.
/// These are XY requirements: a physical record's independent Z execution and
/// its errors remain owed even when the complete programme admits XY-only work.
/// Optional image and preimage transport stays with the directional range owner.
pub(crate) struct CoordinateMapDomain<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
    covers: Vec<Bounds>,
    credit: CoordinateCredit,
    kind: DomainKind<'map, 'request>,
}

impl CoordinateMapDomain<'_, '_> {
    fn check(&self) -> Result<()> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }

    /// Complete primitive obligations, empty only for admitted supplied boxes.
    pub(crate) fn requirements(&self) -> Result<&[CoordinateDomainRequirement]> {
        self.check()?;
        Ok(match &self.kind {
            DomainKind::Boxes => &[],
            DomainKind::Fixed(requirement) | DomainKind::Angular { requirement, .. } => {
                std::slice::from_ref(requirement)
            },
        })
    }

    /// Source-native chart orientation into target-native XY, conditional on
    /// discharging the requirements. Field loans and orthographic primitive-only
    /// loans intentionally issue none; a limb carrier needs its own global bank.
    pub(crate) fn reversed(&self) -> Result<Option<bool>> {
        self.check()?;
        Ok(match self.credit {
            CoordinateCredit::Surface { reversed } => Some(reversed),
            CoordinateCredit::Field | CoordinateCredit::CurveDomain => None,
        })
    }

    /// Test a complete represented/input-positioning enclosure through the SAME
    /// captured map. Clear boundary boxes plus current face membership can
    /// establish exclusion of a connected forbidden cap; samples alone cannot.
    pub(crate) fn relation(&self, bounds: Bounds) -> Result<CoordinateDomainRelation> {
        self.check()?;
        if !self.covers.iter().any(|cover| contains(*cover, bounds)) {
            return Ok(CoordinateDomainRelation::Unresolved);
        }
        let guard = match &self.kind {
            DomainKind::Boxes => return Ok(CoordinateDomainRelation::Allowed),
            DomainKind::Fixed(_) => {
                let Some(source) = super::super::local::geodesic(
                    self.request.source_geographic_frame(),
                    bounds,
                    true,
                ) else {
                    return Ok(CoordinateDomainRelation::Unresolved);
                };
                self.request
                    .prepared_fixed()
                    .and_then(|op| op.selected_forward_guard(source))
            },
            DomainKind::Angular { program, key, .. } => {
                let Some(path) = program.directional_path(source_box_input(bounds), None)? else {
                    return Ok(CoordinateDomainRelation::Unresolved);
                };
                let Some(domain) = path.angular_domain().filter(|domain| domain.key == *key) else {
                    return Ok(CoordinateDomainRelation::Unresolved);
                };
                let native = domain
                    .profile
                    .guard_range([domain.prepared[0], domain.prepared[1]]);
                if !matches!(self.credit, CoordinateCredit::Field) {
                    let geometric = domain
                        .profile
                        .geometric_guard_range([domain.prepared[0], domain.prepared[1]]);
                    if !geometric.is_some_and(|guard| guard.lower() > 0.0)
                        && !native.is_some_and(|guard| guard.upper() < 0.0)
                    {
                        self.check()?;
                        return Ok(CoordinateDomainRelation::Unresolved);
                    }
                }
                native
            },
        };
        self.check()?;
        Ok(match guard {
            Some(guard) if guard.lower() > 0.0 => CoordinateDomainRelation::Allowed,
            Some(guard) if guard.upper() < 0.0 => CoordinateDomainRelation::Excluded,
            _ => CoordinateDomainRelation::Unresolved,
        })
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Lend complete-box credit or actual primitive selected-source requirements.
    ///
    /// Each use supplies its complete enclosure and an optional authentic
    /// successful observation. Wrong held requests are rejected before fast
    /// paths. This executes no held/native coordinate sample and copies no
    /// trace. Arithmetic-only fixed range owners retain their own evaluations.
    /// The loan borrows this request, not the input observations.
    ///
    /// Empty requirements mean the supplied boxes were independently admitted;
    /// nonempty requirements must be proved against the current selected source,
    /// never treated as admitted boxes. All-use input positioning remains a
    /// separate caller completeness obligation. Unavailable capability is not a
    /// domain, unsupported-input or empty-result conclusion.
    pub(crate) fn selected_map_domain<'observed, 'probe>(
        &self,
        uses: impl Clone
        + IntoIterator<
            Item = (
                Bounds,
                Option<&'probe CoordinateObservation<'observed, 'request>>,
            ),
        >,
        purpose: CoordinateMapUse,
    ) -> Result<Option<CoordinateMapDomain<'_, 'request>>>
    where
        'request: 'observed,
        'observed: 'probe,
    {
        let mut covers = Vec::with_capacity(uses.clone().into_iter().size_hint().0);
        for (bounds, observation) in uses.clone() {
            if let Some(observation) = observation
                && !observation.check_request(self)?
            {
                return Ok(None);
            }
            if !finite(bounds) {
                return Ok(None);
            }
            covers.push(bounds);
        }
        if covers.is_empty()
            || matches!(purpose, CoordinateMapUse::Geometry)
                && !matches!(self.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let receipt = program.receipt;
        let physical_source_sheet = matches!(purpose, CoordinateMapUse::Geometry)
            && !program.accepts_source_sheet(covers.iter().copied())?;
        if physical_source_sheet {
            let TopologyDomain::Spherical(frame) = self.source_domain() else {
                return Ok(None);
            };
            if covers.iter().any(|bounds| {
                bounds.minx() < -frame.longitude().half_period()
                    || bounds.maxx() > frame.longitude().half_period()
                    || bounds.miny() < -frame.pole().abs()
                    || bounds.maxy() > frame.pole().abs()
            }) {
                return Ok(None);
            }
        }
        let reversed = if matches!(purpose, CoordinateMapUse::Geometry) {
            if physical_source_sheet {
                // Principal seam spellings require the actual physical family
                // below; they do not issue ordinary literal-box bank credit.
                None
            } else if matches!(program.backend, Backend::Native { .. })
                && uses
                    .clone()
                    .into_iter()
                    .all(|(_, observation)| observation.is_some())
            {
                program.common_path_regularity(uses.clone().into_iter().map(
                    |(bounds, observation)| {
                        program.directional_path(source_box_input(bounds), observation)
                    },
                ))?
            } else {
                program.regularity(&covers)?
            }
        } else {
            None
        };
        let mut complete_fields = true;
        if matches!(purpose, CoordinateMapUse::Field) {
            for (bounds, observation) in uses.clone() {
                complete_fields &= match &program.backend {
                    Backend::Identity | Backend::Local => {
                        if self.is_coordinate_identity() {
                            // Literal identity needs no physical chart bank to
                            // execute independent finite XY inputs. Original
                            // record/height admission still runs at actual use.
                            true
                        } else if self.raw_mercator_image(bounds).is_some() {
                            // The raw owner is already the ordinary box-image
                            // authority. Keep the same actual ingress sheet here;
                            // a literal alias is not the sampler's normalized XY.
                            if !self
                                .source_coordinate_sheet()
                                .keeps_longitude_endpoints([bounds.minx(), bounds.maxx()])?
                            {
                                return Ok(None);
                            }
                            true
                        } else {
                            self.local_box_image(bounds)
                                .is_some_and(|image| image.domain_admitted)
                        }
                    },
                    Backend::Native { .. } => program
                        .directional_path(source_box_input(bounds), observation)?
                        .is_some_and(|path| path.ordinary_success()),
                };
            }
        }
        let complete = match purpose {
            CoordinateMapUse::Geometry => {
                reversed.map(|reversed| CoordinateCredit::Surface { reversed })
            },
            CoordinateMapUse::Field => complete_fields.then_some(CoordinateCredit::Field),
        };
        if let Some(credit) = complete {
            if receipt != self.selection_policy_receipt() {
                return Err(ErrorKind::SelectionPolicyChanged.into());
            }
            return Ok(Some(CoordinateMapDomain {
                request: self,
                receipt,
                covers,
                credit,
                kind: DomainKind::Boxes,
            }));
        }
        if !matches!(self.target_domain(), TopologyDomain::Cartesian) {
            // Geographic field travel needs ordinary execution domain only.
            // A planar angular-exclusion loan cannot describe its target bank.
            return Ok(None);
        }
        // A literal angular source must fit one injective source chart. This
        // does not identify its pole/period aliases as physical source points.
        if matches!(purpose, CoordinateMapUse::Geometry)
            && matches!(self.source_domain(), TopologyDomain::Cartesian)
        {
            let Some(frame) = self.source_geographic_frame() else {
                return Ok(None);
            };
            let low = covers
                .iter()
                .map(|b| b.minx())
                .fold(f64::INFINITY, f64::min);
            let high = covers
                .iter()
                .map(|b| b.maxx())
                .fold(f64::NEG_INFINITY, f64::max);
            if high - low >= frame.longitude().period()
                || covers
                    .iter()
                    .any(|b| b.miny().abs().max(b.maxy().abs()) >= frame.pole())
            {
                return Ok(None);
            }
        }
        let surface_credit = |reversed| match purpose {
            CoordinateMapUse::Geometry => CoordinateCredit::Surface { reversed },
            CoordinateMapUse::Field => CoordinateCredit::Field,
        };
        if self.prepared_fixed().is_some_and(|op| {
            covers.iter().all(|bounds| {
                super::super::local::geodesic(self.source_geographic_frame(), *bounds, true)
                    .and_then(|source| op.selected_forward_guard(source))
                    .is_some()
            })
        }) && let Some(mut point) = self.planar_map_excluded_point()?
        {
            if matches!(self.source_domain(), TopologyDomain::Cartesian)
                && let Some(frame) = self.source_geographic_frame()
            {
                let low = covers
                    .iter()
                    .map(|bounds| bounds.minx())
                    .fold(f64::INFINITY, f64::min);
                let high = covers
                    .iter()
                    .map(|bounds| bounds.maxx())
                    .fold(f64::NEG_INFINITY, f64::max);
                let turn = ((low.midpoint(high) - point.x) / frame.longitude().period()).round();
                let shifted = point.x + turn * frame.longitude().period();
                // Retain the same canonical scalar exclusion, including its
                // represented longitude, rather than inventing an alias after
                // an inaccurate large-turn multiplication.
                if !shifted.is_finite()
                    || !frame
                        .longitude()
                        .canonicalize(shifted)
                        .is_ok_and(|canonical| canonical.get().to_bits() == point.x.to_bits())
                {
                    return Ok(None);
                }
                point.x = shifted;
            }
            let reverse = self.source_geographic_frame().is_some_and(|frame| {
                frame.orientation().longitude_east() != frame.orientation().latitude_north()
            });
            if receipt != self.selection_policy_receipt() {
                return Err(ErrorKind::SelectionPolicyChanged.into());
            }
            return Ok(Some(CoordinateMapDomain {
                request: self,
                receipt,
                covers,
                credit: surface_credit(reverse),
                kind: DomainKind::Fixed(CoordinateDomainRequirement::ExcludedPoint(point)),
            }));
        }
        let Some(NativePrograms::Fixed(events)) = program.native_programs() else {
            return Ok(None);
        };
        let Some(first) = events.first() else {
            return Ok(None);
        };
        // This loan follows the supplied inputs' XY domain, for either use.
        // Actual record-height policy is not permission to omit geometric Z;
        // the independent original-Z pass still executes separately.
        if !first.stage.invocation.is_some_and(|context| {
            !context.requires_input_time
                || context.coordinate_epoch.or(program.source_epoch).is_some()
        }) || !self.can_map_sample_xy()?
        {
            return Ok(None);
        }
        let mut common = None;
        let mut reference = None;
        for (bounds, observation) in uses {
            let Some(path) = program.directional_path(source_box_input(bounds), observation)?
            else {
                return Ok(None);
            };
            let Some(domain) = path.angular_domain() else {
                return Ok(None);
            };
            if physical_source_sheet && domain.normal_basis.is_none() {
                // A generic affine longitude path is not a source-sphere law.
                return Ok(None);
            }
            let credit = match purpose {
                CoordinateMapUse::Field => CoordinateCredit::Field,
                CoordinateMapUse::Geometry => match domain.profile {
                    super::super::path::AngularDomainProfile::Azimuthal(_) => {
                        CoordinateCredit::Surface {
                            reversed: domain.reversed,
                        }
                    },
                    // Closed normal-cone containment does not provide a
                    // two-dimensional regional-plane law at an orthographic limb.
                    // A whole-current one-dimensional carrier bank is separate.
                    super::super::path::AngularDomainProfile::Orthographic(_) => {
                        CoordinateCredit::CurveDomain
                    },
                },
            };
            if common.is_some_and(|(key, previous)| key != domain.key || previous != credit) {
                return Ok(None);
            }
            common = Some((domain.key, credit));
            if reference.is_none_or(|point| {
                !covers
                    .iter()
                    .any(|cover| contains(*cover, point_box(point)))
            }) {
                // Both retained native cut spellings name the same physical
                // cap. For a literal source chart, prefer its actual covered
                // copy rather than the first use's unrelated longitude lift.
                for longitude in [-std::f64::consts::PI, std::f64::consts::PI] {
                    let center = [
                        Interval::exact(longitude),
                        Interval::exact(-domain.profile.center_latitude()),
                    ];
                    if let Some(candidate) = domain.prefix.nominate_source_point(center) {
                        for x in [candidate[0].lower(), candidate[0].upper()] {
                            for y in [candidate[1].lower(), candidate[1].upper()] {
                                let x = if let Some(frame) = self.source_geographic_frame() {
                                    if matches!(self.source_domain(), TopologyDomain::Cartesian) {
                                        let low = covers
                                            .iter()
                                            .map(|bounds| bounds.minx())
                                            .fold(f64::INFINITY, f64::min);
                                        let high = covers
                                            .iter()
                                            .map(|bounds| bounds.maxx())
                                            .fold(f64::NEG_INFINITY, f64::max);
                                        let turns = (low.midpoint(high)
                                            / frame.longitude().period()
                                            - x / frame.longitude().period())
                                        .round();
                                        x + turns * frame.longitude().period()
                                    } else {
                                        let Ok(canonical) =
                                            self.source_coordinate_sheet().longitude(x)
                                        else {
                                            // This is a nominated reference,
                                            // not an original source record.
                                            continue;
                                        };
                                        canonical
                                    }
                                } else {
                                    x
                                };
                                let point = Bounds::new_raw(x, y, x, y);
                                let Some(path) =
                                    program.directional_path(source_box_input(point), None)?
                                else {
                                    continue;
                                };
                                if path
                                    .angular_domain()
                                    .filter(|candidate| candidate.key == domain.key)
                                    .and_then(|d| {
                                        d.profile.guard_range([d.prepared[0], d.prepared[1]])
                                    })
                                    .is_some_and(|guard| guard.upper() < 0.0)
                                    && reference.is_none_or(|point| {
                                        !covers
                                            .iter()
                                            .any(|cover| contains(*cover, point_box(point)))
                                    })
                                {
                                    reference = Some(Point::new_raw_xy(x, y));
                                }
                            }
                        }
                    }
                }
            }
        }
        let (Some((key, credit)), Some(reference)) = (common, reference) else {
            return Ok(None);
        };
        if receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(Some(CoordinateMapDomain {
            request: self,
            receipt,
            covers,
            credit,
            kind: DomainKind::Angular {
                program,
                key,
                requirement: CoordinateDomainRequirement::AngularExclusion { reference },
            },
        }))
    }
}

fn finite(bounds: Bounds) -> bool {
    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
        .into_iter()
        .all(f64::is_finite)
}
const fn point_box(point: Point) -> Bounds {
    Bounds::new_raw(point.x, point.y, point.x, point.y)
}
fn contains(outer: Bounds, inner: Bounds) -> bool {
    finite(inner)
        && outer.minx() <= inner.minx()
        && inner.maxx() <= outer.maxx()
        && outer.miny() <= inner.miny()
        && inner.maxy() <= outer.maxy()
}

#[cfg(test)]
mod tests;
