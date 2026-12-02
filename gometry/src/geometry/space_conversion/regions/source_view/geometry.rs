//! Geometric native-carrier restrictions behind current source uses.
//!
//! Retained native bounds come from actual source subdivision/window ancestry.
//! The working interval executes the sampler. Neither determines original
//! field eligibility or an inverse Root parameter.

use std::cmp::Ordering;

use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::topology::{
    RetainedSphericalSource, SphericalCarrierBounds, SphericalCarrierStation,
};

/// One actual directed use of an immutable native-original carrier.
///
/// The bounds are expressed on the original even dart, including in a
/// reversed traversal. An algebraic spherical bound remains authoritative
/// when its execution station is a rational nomination.
#[derive(Clone)]
pub(in crate::geometry::space_conversion) struct OriginalNativeInterval {
    /// Traversal-ordered execution stations in the original sampler.
    directed: [ExactRational; 2],
    authority: NativeIntervalAuthority,
}

#[derive(Clone)]
enum NativeIntervalAuthority {
    /// The directed execution bounds also describe the exact geometry.
    Rational { span: usize },
    /// The authoritative bounds can differ from the execution stations.
    Spherical(SphericalCarrierBounds),
}

/// One of the two limits of a retained native use, in traversal order.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion::regions) enum NativeIntervalEnd {
    First,
    Last,
}

impl NativeIntervalEnd {
    /// Interpret the existing first/last convention at an endpoint boundary.
    pub(super) const fn from_last(last: bool) -> Self {
        if last { Self::Last } else { Self::First }
    }

    pub(in crate::geometry::space_conversion::regions) const fn is_last(self) -> bool {
        matches!(self, Self::Last)
    }

    /// Select one value from a pair in traversal order.
    pub(super) fn select<T>(self, [first, last]: [T; 2]) -> T {
        match self {
            Self::First => first,
            Self::Last => last,
        }
    }

    /// Normalized fraction of the current use, not its original carrier clock.
    pub(in crate::geometry::space_conversion::regions) const fn fraction(self) -> ExactRational {
        if self.is_last() {
            ExactRational::one()
        } else {
            ExactRational::zero()
        }
    }
}

/// A station's role in a directed current use of the original carrier.
pub(in crate::geometry::space_conversion::regions) enum NativeIntervalPosition {
    /// A collapsed use has no traversable carrier.
    Collapsed,
    /// The station is outside the closed use.
    Outside,
    /// The station is one of the use's actual boundary stations, in traversal order.
    End(NativeIntervalEnd),
    /// A strict interior station. Execution is a separate operation.
    Interior,
}

/// Relation of an ordered closed probe bracket to one retained native use.
pub(in crate::geometry::space_conversion::regions) enum NativeBracketRelation {
    Disjoint,
    Contained,
    Partial,
}

impl OriginalNativeInterval {
    pub(in crate::geometry::space_conversion::regions) fn spherical_source(
        &self,
    ) -> Option<&RetainedSphericalSource> {
        match &self.authority {
            NativeIntervalAuthority::Spherical(bounds) => Some(bounds.original()),
            NativeIntervalAuthority::Rational { .. } => None,
        }
    }

    pub(in crate::geometry::space_conversion::regions) fn spherical_stations(
        &self,
        source: &RetainedSphericalSource,
    ) -> [SphericalCarrierStation; 2] {
        match &self.authority {
            NativeIntervalAuthority::Spherical(bounds) => bounds.stations(),
            NativeIntervalAuthority::Rational { span } => self
                .directed
                .clone()
                .map(|parameter| source.rational_station(*span, parameter)),
        }
    }

    /// Read a genuine local endpoint through its receipt, or test a numerical
    /// sampler parameter as a rational probe on the retained original use.
    /// In particular, a numerical zero or one does not borrow the receipt of
    /// an algebraic boundary merely by sharing its execution parameter.
    pub(in crate::geometry::space_conversion::regions) fn spherical_sample_station(
        &self,
        original: &RetainedSphericalSource,
        sample: &super::super::source_location::SourceSampleParameter,
    ) -> Result<Option<SphericalCarrierStation>> {
        if let Some(end) = sample.event() {
            let [first, last] = self.spherical_stations(original);
            return Ok(Some(if end { last } else { first }));
        }
        if let super::super::source_location::SourceSampleParameter::AxisContact(contact) = sample {
            let Some(station) = super::super::source_placement::original_coordinate_circle_wall(
                original,
                self.span(),
                contact.coordinates(),
            )?
            else {
                return Ok(None);
            };
            return Ok(match self.position_of_station(original, &station)? {
                NativeIntervalPosition::End(_) | NativeIntervalPosition::Interior => Some(station),
                NativeIntervalPosition::Outside | NativeIntervalPosition::Collapsed => None,
            });
        }
        let probe = self.at(sample.parameter())?;
        Ok(self
            .contains(&probe)?
            .then(|| original.probe_station(self.span(), probe)))
    }

    /// Compare the actual directed bounds, without choosing execution stations.
    fn direction(&self) -> Result<Ordering> {
        if let NativeIntervalAuthority::Spherical(bounds) = &self.authority {
            return bounds.compare_bounds();
        }
        let [first, last] = self.directed();
        first.try_cmp(last)
    }

    /// Compare the retained bounds to a probe on the original geometry clock.
    fn against_probe(&self, probe: &ExactRational) -> Result<[Ordering; 2]> {
        if let NativeIntervalAuthority::Spherical(bounds) = &self.authority {
            return bounds.against_probe(probe);
        }
        let [first, last] = self.directed();
        Ok([first.try_cmp(probe)?, last.try_cmp(probe)?])
    }

    fn ascending_orders(&self, probe: &ExactRational, descending: bool) -> Result<[Ordering; 2]> {
        let mut orders = self.against_probe(probe)?;
        if descending {
            orders.reverse();
        }
        Ok(orders)
    }

    /// Compare the full uncertainty bracket before choosing any execution station.
    pub(in crate::geometry::space_conversion::regions) fn bracket_relation(
        &self,
        source: &RetainedSphericalSource,
        [first, last]: &[SphericalCarrierStation; 2],
    ) -> Result<NativeBracketRelation> {
        use NativeBracketRelation::{Contained, Disjoint, Partial};
        let [mut lower, mut upper] = self.spherical_stations(source);
        if source.compare_stations(&lower, &upper)?.is_gt() {
            std::mem::swap(&mut lower, &mut upper);
        }
        let lower_at_first = source.compare_stations(&lower, first)?;
        let upper_at_first = source.compare_stations(&upper, first)?;
        let lower_at_last = source.compare_stations(&lower, last)?;
        let upper_at_last = source.compare_stations(&upper, last)?;
        Ok(if lower_at_last.is_gt() || upper_at_first.is_lt() {
            Disjoint
        } else if lower_at_first.is_le() && upper_at_last.is_ge() {
            Contained
        } else {
            Partial
        })
    }

    /// Whether this use has closed support strictly between two probe stations.
    /// A retained singleton can meet that open interval.
    pub(in crate::geometry::space_conversion::regions) fn meets_open(
        &self,
        ends: [&ExactRational; 2],
    ) -> Result<bool> {
        let [lower, upper] = match ends[0].try_cmp(ends[1])? {
            std::cmp::Ordering::Less => ends,
            std::cmp::Ordering::Greater => [ends[1], ends[0]],
            std::cmp::Ordering::Equal => return Ok(false),
        };
        let descending = self.direction()?.is_gt();
        let [first_at_upper, _] = self.ascending_orders(upper, descending)?;
        let [_, last_at_lower] = self.ascending_orders(lower, descending)?;
        Ok(first_at_upper.is_lt() && last_at_lower.is_gt())
    }

    /// Whether this use retains a nonzero germ at the original dart's start.
    pub(in crate::geometry::space_conversion::regions) fn retains_departure(
        &self,
        dart: u32,
    ) -> Result<bool> {
        if (dart / 2) as usize != self.span() {
            return Ok(false);
        }
        let end = if dart & 1 == 0 {
            ExactRational::zero()
        } else {
            ExactRational::one()
        };
        let [a, b] = self.against_probe(&end)?;
        Ok(if dart & 1 == 0 {
            a.is_gt() != b.is_gt()
        } else {
            a.is_lt() != b.is_lt()
        })
    }

    /// The complete original native carrier in this actual dart's direction.
    pub(in crate::geometry::space_conversion::regions) const fn whole(dart: u32) -> Self {
        let mut directed = [ExactRational::zero(), ExactRational::one()];
        if dart & 1 != 0 {
            directed.reverse();
        }
        Self::on_span((dart / 2) as usize, directed)
    }

    /// Retain traversal-ordered bounds already measured against the even dart.
    pub(in crate::geometry::space_conversion::regions) const fn on_span(
        span: usize,
        directed: [ExactRational; 2],
    ) -> Self {
        Self {
            directed,
            authority: NativeIntervalAuthority::Rational { span },
        }
    }

    /// Keep exact original ancestry beside the execution interval.
    pub(in crate::geometry::space_conversion::regions) const fn spherical(
        bounds: SphericalCarrierBounds,
        directed: [ExactRational; 2],
    ) -> Self {
        Self {
            directed,
            authority: NativeIntervalAuthority::Spherical(bounds),
        }
    }

    /// Compose another actual local geometry restriction without narrowing.
    pub(in crate::geometry::space_conversion::regions) fn restrict(
        &self,
        parameters: [&ExactRational; 2],
    ) -> Result<Self> {
        let execution = [self.at(parameters[0])?, self.at(parameters[1])?];
        Ok(match &self.authority {
            NativeIntervalAuthority::Rational { span } => Self::on_span(*span, execution),
            NativeIntervalAuthority::Spherical(bounds) => Self::spherical(
                bounds.restrict_execution(parameters, &execution)?,
                execution,
            ),
        })
    }

    /// Restrict a spherical use by actual source-image samples. Preserve
    /// inherited exact ends only for Event recipes, and decline a numerical
    /// sample outside the retained exact use.
    pub(in crate::geometry::space_conversion::regions) fn restrict_spherical_samples(
        &self,
        original: &std::sync::Arc<RetainedSphericalSource>,
        samples: [&super::super::source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Self>> {
        let resolve = |sample: &super::super::source_location::SourceSampleParameter| -> Result<_> {
            let Some(station) = self.spherical_sample_station(original, sample)? else {
                return Ok(None);
            };
            let execution = match sample.event() {
                Some(false) => self.directed[0].clone(),
                Some(true) => self.directed[1].clone(),
                None => self.at(sample.parameter())?,
            };
            Ok(Some((station, execution)))
        };
        let (Some((first, from)), Some((last, to))) = (resolve(samples[0])?, resolve(samples[1])?)
        else {
            return Ok(None);
        };
        Ok(Some(Self::spherical(
            original.bounds_between([first, last]),
            [from, to],
        )))
    }

    /// Execute a local fraction in the original sampler. This does not
    /// identify an algebraic bound or grant an endpoint's original records.
    pub(in crate::geometry::space_conversion::regions) fn at(
        &self,
        parameter: &ExactRational,
    ) -> Result<ExactRational> {
        self.directed[0].try_add(
            &self.directed[1]
                .try_subtract(&self.directed[0])?
                .try_product(parameter)?,
        )
    }

    /// Current directed geometry parameter of an immutable native fraction.
    ///
    /// Outside parameters stay outside; admission/working displacement are
    /// separate. A zero-length native restriction has no interior coordinate.
    pub(in crate::geometry::space_conversion::regions) fn parameter(
        &self,
        original: &ExactRational,
    ) -> Result<Option<ExactRational>> {
        let width = self.directed[1].try_subtract(&self.directed[0])?;
        if width.is_zero() {
            return Ok(None);
        }
        original
            .try_subtract(&self.directed[0])?
            .try_quotient(&width)
            .map(Some)
    }

    /// Classify in the original clock without computing a local sampler fraction.
    pub(in crate::geometry::space_conversion::regions) fn position(
        &self,
        original: &ExactRational,
    ) -> Result<NativeIntervalPosition> {
        Ok(Self::position_from_orders(self.against_probe(original)?))
    }

    /// Classify an exact spherical receipt. Rational limits on the same
    /// carrier are compared as probes, without rounding the contact.
    pub(in crate::geometry::space_conversion::regions) fn position_of_station(
        &self,
        source: &RetainedSphericalSource,
        station: &SphericalCarrierStation,
    ) -> Result<NativeIntervalPosition> {
        if station.span() != self.span() {
            return Ok(NativeIntervalPosition::Outside);
        }
        let orders = match &self.authority {
            NativeIntervalAuthority::Spherical(bounds) => bounds.against_station(station)?,
            NativeIntervalAuthority::Rational { .. } => {
                let [first, last] = self.directed();
                [
                    source.station_against(station, first)?.reverse(),
                    source.station_against(station, last)?.reverse(),
                ]
            },
        };
        Ok(Self::position_from_orders(orders))
    }

    fn position_from_orders([before, after]: [Ordering; 2]) -> NativeIntervalPosition {
        use NativeIntervalPosition::{Collapsed, End, Interior, Outside};
        // Both comparisons already use the same original carrier clock.
        // Comparing the two actual bounds again cannot change membership.
        match (before, after) {
            (Ordering::Equal, Ordering::Equal) => Collapsed,
            (Ordering::Equal, _) => End(NativeIntervalEnd::First),
            (_, Ordering::Equal) => End(NativeIntervalEnd::Last),
            _ if before != after => Interior,
            _ => Outside,
        }
    }

    /// Closed containment includes a singleton even though it cannot be sampled
    /// as a traversable use.
    pub(in crate::geometry::space_conversion::regions) fn contains(
        &self,
        original: &ExactRational,
    ) -> Result<bool> {
        Ok(!matches!(
            self.position(original)?,
            NativeIntervalPosition::Outside
        ))
    }

    /// Reverse only traversal; the original native span namespace is unchanged.
    pub(in crate::geometry::space_conversion::regions) fn reverse(mut self) -> Self {
        self.directed.reverse();
        if let NativeIntervalAuthority::Spherical(bounds) = &mut self.authority {
            *bounds = bounds.reversed();
        }
        self
    }

    /// Immutable native span, never a current window/field-root ID.
    pub(in crate::geometry::space_conversion::regions) const fn span(&self) -> usize {
        match &self.authority {
            NativeIntervalAuthority::Rational { span } => *span,
            NativeIntervalAuthority::Spherical(bounds) => bounds.span(),
        }
    }

    /// Execution limits in the even original carrier's parameterization.
    pub(in crate::geometry::space_conversion::regions) const fn directed(
        &self,
    ) -> [&ExactRational; 2] {
        [&self.directed[0], &self.directed[1]]
    }
}
