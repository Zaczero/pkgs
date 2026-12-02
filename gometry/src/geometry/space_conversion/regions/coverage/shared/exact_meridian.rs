//! Physical station identity and execution recipes on a whole mixed meridian.

use std::cmp::Ordering;
use std::sync::Arc;

use super::super::relation::PairSide;
use super::{AngularAxisInterval, CarrierInterval, angular_span_sample};
use crate::error::Result;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, OriginalNativeDomain, SurvivingNativeSpan, SurvivingNativeUse,
};
use crate::geometry::topology::{
    RetainedSphericalSource, SelectedChartComplex, SphericalCarrierStation,
};
use crate::geometry::{ExactRational, GeometryErrorKind, OriginalSource};

/// Origin recipe retained independently of every recipient's numerical clock.
#[derive(Clone)]
pub(in crate::geometry::space_conversion::regions::coverage) enum MeridianStation {
    /// Exact native angular latitude in the unchanged geographic frame.
    Latitude {
        coordinate: ExactRational,
        /// Authored angular request on its own original model, if present.
        request: Option<(bool, OriginalGeometryLocation)>,
    },
    /// Even homogeneous native-ray blend on the proved spherical span.
    Ray {
        parameter: ExactRational,
        /// Exact Chart latitude independently proved equal before issue.
        chart_latitude: Option<ExactRational>,
    },
}

/// The two immutable whole-span occurrences on a qualified ordinary meridian.
#[derive(Clone)]
pub(in crate::geometry::space_conversion::regions::coverage) struct ExactMeridian {
    sphere: Arc<RetainedSphericalSource>,
    chart: Arc<SelectedChartComplex>,
    chart_latitudes: [ExactRational; 2],
    longitude: ExactRational,
    sphere_ascending: bool,
    sphere_side: PairSide,
    spans: [usize; 2],
    bounds: [[ExactRational; 2]; 2],
}

impl MeridianStation {
    /// Use a co-issued exact latitude rather than a decoded ray nomination.
    /// The caller has proved both candidates are the same original station.
    pub(in crate::geometry::space_conversion::regions::coverage) fn retain_equal(
        &mut self,
        other: Self,
    ) {
        match (&mut *self, other) {
            (Self::Ray { chart_latitude, .. }, Self::Latitude { coordinate, .. }) => {
                *chart_latitude = Some(coordinate);
            },
            (Self::Latitude { coordinate, .. }, ray @ Self::Ray { .. }) => {
                let coordinate = coordinate.clone();
                *self = ray;
                if let Self::Ray { chart_latitude, .. } = self {
                    *chart_latitude = Some(coordinate);
                }
            },
            _ => {},
        }
    }
}

impl ExactMeridian {
    pub(super) fn qualify(axis: &AngularAxisInterval) -> Result<Option<Self>> {
        let ([carrier], [foreign]) = (
            axis.originals.carriers.as_slice(),
            axis.foreign_native.as_slice(),
        ) else {
            return Ok(None);
        };
        let (sphere, chart, sphere_side) = match (&axis.carrier, &axis.foreign) {
            (OriginalSource::Spherical(sphere), OriginalSource::Chart(chart)) => {
                (sphere, chart, PairSide::Carrier)
            },
            (OriginalSource::Chart(chart), OriginalSource::Spherical(sphere)) => {
                (sphere, chart, PairSide::Foreign)
            },
            _ => return Ok(None),
        };
        let uses = [carrier, foreign];
        let whole = |use_: &CarrierInterval| {
            let [a, b] = &use_.parameters;
            a.is_zero() && b.is_one() || a.is_one() && b.is_zero()
        };
        if !uses.into_iter().all(whole) {
            return Ok(None);
        }
        let sources = [&axis.carrier, &axis.foreign];
        let mut ends = [[0.0; 2]; 2];
        let mut longitude = None;
        for ((source, use_), ends) in sources.into_iter().zip(uses).zip(&mut ends) {
            for (latitude, parameter) in ends.iter_mut().zip(&use_.parameters) {
                let point = angular_span_sample(source, use_.span, parameter)?;
                *latitude = point.y;
                if longitude.is_some_and(|previous: f64| previous.to_bits() != point.x.to_bits()) {
                    return Ok(None);
                }
                longitude = Some(point.x);
            }
        }
        if ends[0].map(f64::to_bits) != ends[1].map(f64::to_bits)
            || ends[0][0].to_bits() == ends[0][1].to_bits()
        {
            return Ok(None);
        }
        let chart_side = sphere_side.opposite();
        let mut chart_latitudes = chart_side.select(&ends).map(ExactRational::from_f64);
        if !chart_side.select(&uses).parameters[0].is_zero() {
            chart_latitudes.reverse();
        }
        let [from, to] = sphere_side.copied(&ends);
        let sphere_ascending = (from < to) == sphere_side.select(&uses).parameters[0].is_zero();
        Ok(Some(Self {
            sphere: Arc::clone(sphere),
            chart: Arc::clone(chart),
            chart_latitudes,
            longitude: ExactRational::from_f64(
                longitude.expect("both original arms had endpoints"),
            ),
            sphere_ascending,
            sphere_side,
            spans: uses.map(|use_| use_.span),
            bounds: uses.map(|use_| use_.parameters.clone()),
        }))
    }

    /// Bind stations to the same original native span on each reported side.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn spans(
        &self,
    ) -> [usize; 2] {
        self.spans
    }

    /// Admit a native address only on this exact original side and span.
    pub(in crate::geometry::space_conversion::regions::coverage) fn origin(
        &self,
        side: PairSide,
        address: &OriginalGeometryLocation,
    ) -> Result<Option<MeridianStation>> {
        if let OriginalGeometryLocation::CoordinateCircleWall { span, coordinates } = address {
            let [longitude, latitude] = coordinates.as_ref();
            if side != self.sphere_side
                || *span != side.copied(&self.spans)
                || *longitude != self.longitude
            {
                return Ok(None);
            }
            // Original-node readback has already proved this wall with the
            // retained station; do not turn it into a native ray nominee.
            return Ok(Some(MeridianStation::Latitude {
                coordinate: latitude.clone(),
                request: Some((true, address.clone())),
            }));
        }
        let OriginalGeometryLocation::NativeSpan { span, parameter } = address else {
            return Ok(None);
        };
        if side.copied(&self.spans) != *span
            || parameter.try_cmp(&ExactRational::zero())?.is_lt()
            || parameter.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
        self.native(side, parameter).map(Some)
    }

    /// An indexed contributor's declared angular Root recipe, not a ray fraction.
    pub(in crate::geometry::space_conversion::regions::coverage) fn root_origin(
        &self,
        side: PairSide,
        source: &OriginalSource,
        address: &OriginalGeometryLocation,
    ) -> Result<Option<MeridianStation>> {
        let OriginalGeometryLocation::Root { root, parameter } = address else {
            return Ok(None);
        };
        if parameter.is_zero() || parameter.is_one() {
            return Ok(None);
        }
        let Some(data) = source.catalog().source_root(*root) else {
            return Ok(None);
        };
        let (frame, points) = match data {
            RootSourceData::ChartEdge {
                frame,
                points,
                longitude,
            } if longitude.is_none_or(|branch| branch.periods() == 0) => (frame, points),
            RootSourceData::SphericalEdge { frame, points } => (frame, points),
            RootSourceData::Point(_)
            | RootSourceData::PlanarEdge(_)
            | RootSourceData::ChartEdge { .. } => return Ok(None),
        };
        if points.iter().any(|point| {
            ExactRational::from_f64(point.x) != self.longitude || point.y.abs() >= frame.pole()
        }) {
            return Ok(None);
        }
        let [first, last] = points.map(|p| ExactRational::from_f64(p.y));
        let coordinate = first.try_add(&last.try_subtract(&first)?.try_product(parameter)?)?;
        let [a, b] = &self.chart_latitudes;
        let [lower, upper] = if a.try_cmp(b)?.is_lt() {
            [a, b]
        } else {
            [b, a]
        };
        if !coordinate.try_cmp(lower)?.is_gt() || !coordinate.try_cmp(upper)?.is_lt() {
            return Ok(None);
        }
        Ok(Some(MeridianStation::Latitude {
            coordinate,
            request: Some((side == self.sphere_side, address.clone())),
        }))
    }

    /// Translate a genuinely selected even native recipe to its origin station.
    fn native(&self, side: PairSide, parameter: &ExactRational) -> Result<MeridianStation> {
        if side == self.sphere_side {
            return Ok(MeridianStation::Ray {
                parameter: parameter.clone(),
                chart_latitude: None,
            });
        }
        Ok(MeridianStation::Latitude {
            coordinate: self.chart_latitudes[0].try_add(
                &self.chart_latitudes[1]
                    .try_subtract(&self.chart_latitudes[0])?
                    .try_product(parameter)?,
            )?,
            request: None,
        })
    }

    /// Interpret a fraction only in the carrier that actually issued it.
    pub(in crate::geometry::space_conversion::regions::coverage) fn directed(
        &self,
        fraction: &ExactRational,
    ) -> Result<MeridianStation> {
        let [first, last] = PairSide::Carrier.select(&self.bounds);
        self.native(
            PairSide::Carrier,
            &first.try_add(&last.try_subtract(first)?.try_product(fraction)?)?,
        )
    }

    fn wall(&self, latitude: &ExactRational) -> Result<SphericalCarrierStation> {
        self.sphere
            .latitude_station(self.sphere_side.copied(&self.spans), latitude)?
            .ok_or_else(|| {
                GeometryErrorKind::message(
                    "qualified meridian latitude does not identify one original carrier contact",
                )
            })
    }

    /// Compare physical latitudes without decoding a ray or using a nominee.
    pub(in crate::geometry::space_conversion::regions::coverage) fn compare(
        &self,
        a: &MeridianStation,
        b: &MeridianStation,
    ) -> Result<Ordering> {
        let orient = |order: Ordering| {
            if self.sphere_ascending {
                order
            } else {
                order.reverse()
            }
        };
        match (a, b) {
            (
                MeridianStation::Latitude { coordinate: a, .. },
                MeridianStation::Latitude { coordinate: b, .. },
            ) => a.try_cmp(b),
            (
                MeridianStation::Ray { parameter: a, .. },
                MeridianStation::Ray { parameter: b, .. },
            ) => Ok(orient(a.try_cmp(b)?)),
            (
                MeridianStation::Latitude { coordinate: a, .. },
                MeridianStation::Ray { parameter: b, .. },
            ) => Ok(orient(self.sphere.station_against(&self.wall(a)?, b)?)),
            (
                MeridianStation::Ray { parameter: a, .. },
                MeridianStation::Latitude { coordinate: b, .. },
            ) => Ok(orient(self.sphere.station_against(&self.wall(b)?, a)?).reverse()),
        }
    }

    /// One complete original selection can prove the open interval has no peer.
    /// Neither closed station nor any routed endpoint/field use is excluded.
    pub(in crate::geometry::space_conversion::regions::coverage) fn open_excluded(
        &self,
        domains: [&OriginalNativeDomain<'_>; 2],
        ends: [&MeridianStation; 2],
    ) -> Result<bool> {
        let sphere = self.sphere_side.copied(&domains);
        if self.spherical_open_excluded(sphere, ends)? {
            return Ok(true);
        }
        let chart_side = self.sphere_side.opposite();
        let chart = chart_side.copied(&domains);
        if !chart.is_complete()
            || !chart
                .chart_original()
                .is_some_and(|original| std::ptr::eq(original, self.chart.as_ref()))
        {
            return Ok(false);
        }
        let [mut lower, mut upper] = ends;
        match self.compare(lower, upper)? {
            Ordering::Equal => return Ok(false),
            Ordering::Greater => std::mem::swap(&mut lower, &mut upper),
            Ordering::Less => {},
        }
        for use_ in chart.uses(chart_side.copied(&self.spans)) {
            let [a, b] = match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => {
                    interval.directed()
                },
                SurvivingNativeUse::Point { parameter, .. } => [parameter, parameter],
                SurvivingNativeUse::SphericalPoint { .. } => return Ok(false),
            };
            let (mut a, mut b) = (self.native(chart_side, a)?, self.native(chart_side, b)?);
            if self.compare(&a, &b)?.is_gt() {
                std::mem::swap(&mut a, &mut b);
            }
            if self.compare(&a, upper)?.is_lt() && self.compare(&b, lower)?.is_gt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Compare against the exact algebraic bounds of every surviving spherical use.
    fn spherical_open_excluded(
        &self,
        domain: &OriginalNativeDomain<'_>,
        ends: [&MeridianStation; 2],
    ) -> Result<bool> {
        if !domain.is_complete()
            || !domain
                .spherical_original()
                .is_some_and(|source| std::ptr::eq(source, self.sphere.as_ref()))
        {
            return Ok(false);
        }
        let span = self.sphere_side.copied(&self.spans);
        let station = |origin: &MeridianStation| match origin {
            MeridianStation::Latitude { coordinate, .. } => self.wall(coordinate),
            MeridianStation::Ray {
                parameter: value, ..
            } => Ok(self.sphere.rational_station(span, value.clone())),
        };
        let compare = |a: &SphericalCarrierStation, b: &SphericalCarrierStation| {
            self.sphere.compare_stations(a, b)
        };
        let [mut lower, mut upper] = [station(ends[0])?, station(ends[1])?];
        match compare(&lower, &upper)? {
            Ordering::Equal => return Ok(false),
            Ordering::Greater => std::mem::swap(&mut lower, &mut upper),
            Ordering::Less => {},
        }
        for use_ in domain.uses(span) {
            let [mut a, mut b] = match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => {
                    interval.spherical_stations(&self.sphere)
                },
                SurvivingNativeUse::SphericalPoint { station, .. } => {
                    [station.clone(), station.clone()]
                },
                SurvivingNativeUse::Point { parameter, .. } => {
                    let point = self.sphere.rational_station(span, parameter.clone());
                    [point.clone(), point]
                },
            };
            if compare(&a, &b)?.is_gt() {
                std::mem::swap(&mut a, &mut b);
            }
            if compare(&a, &upper)?.is_lt() && compare(&b, &lower)?.is_gt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Nominate each receiving recipe; these are not station identity or order.
    pub(in crate::geometry::space_conversion::regions::coverage) fn addresses(
        &self,
        origin: &MeridianStation,
    ) -> Result<[OriginalGeometryLocation; 2]> {
        let span = self.sphere_side.copied(&self.spans);
        let (native, latitude) = match origin {
            MeridianStation::Latitude {
                coordinate,
                request,
            } => {
                let native = if let Some((true, address)) = request {
                    address.clone()
                } else if self.chart_latitudes.contains(coordinate) {
                    OriginalGeometryLocation::NativeSpan {
                        span,
                        parameter: self.sphere.nominate_station(&self.wall(coordinate)?)?,
                    }
                } else {
                    // An interior angular station executes from its literal
                    // original wall. No spherical ray inversion is needed to
                    // issue that address; the current source owns placement.
                    OriginalGeometryLocation::CoordinateCircleWall {
                        span,
                        coordinates: Box::new([self.longitude.clone(), coordinate.clone()]),
                    }
                };
                (native, coordinate.clone())
            },
            MeridianStation::Ray {
                parameter: t,
                chart_latitude,
            } => (
                OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter: t.clone(),
                },
                match chart_latitude {
                    Some(latitude) => latitude.clone(),
                    None => ExactRational::from_f64(self.sphere.sample_even(span, t)?.y),
                },
            ),
        };
        let chart = if let MeridianStation::Latitude {
            request: Some((false, address)),
            ..
        } = origin
        {
            address.clone()
        } else {
            let chart = latitude
                .try_subtract(&self.chart_latitudes[0])?
                .try_quotient(&self.chart_latitudes[1].try_subtract(&self.chart_latitudes[0])?)?;
            OriginalGeometryLocation::NativeSpan {
                span: self.sphere_side.opposite().copied(&self.spans),
                parameter: chart,
            }
        };
        let addresses = match self.sphere_side {
            PairSide::Carrier => [native, chart],
            PairSide::Foreign => [chart, native],
        };
        Ok(addresses)
    }
}
