//! Original interval relationships behind native shared-boundary nominations.
//!
//! Endpoint and quarter samples nominate named original carriers and actual
//! foreign samplers in their own clocks. Candidate lineages own original
//! intervals, not comparison chords or equality of incidental working points.
//! Cartesian and ordinary same-frame Chart identities, complete fixed
//! affine maps, fixed raw Mercator parallels and same-frame whole meridians
//! admit their original loci directly;
//! other maps retain their source-bound refinement obligations.

use super::super::RegionSource as _;
use super::super::source_location::{OriginalGeometryLocation, SourceSampleParameter};
use super::contacts::{CarrierPoint, ContactEvent, carrier_location_with_endpoints, carrier_point};
use super::input::CoverageGroup;
use super::joint::{
    InputRefinement, IntervalOrigin, JointDrawing, JointProbe, JointProbeOutcome, JointSharedSpan,
};
use super::position::{ProjectionImage, ProjectionPosition};
use super::projection::{
    self, ComparisonChord, OriginalPointLocations, OriginalRootLocation, SourceLocationAttempt,
};
use super::relation::PairSide;
use crate::crs::{GeodesicMetric, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::MappedSampleRequest;
use crate::geometry::{Bounds, ExactRational, OriginalSource, Point, SourceCurve, TopologyDomain};

mod mercator_axis;
pub(super) use mercator_axis::{MercatorAxis, MercatorAxisInterval};

/// Endpoint and quarter stations used to nominate a shared subpath.
const STATIONS: [f64; 5] = [0.0, 0.25, 0.5, 0.75, 1.0];

/// A directed interval on an immutable original carrier's native span.
#[derive(Clone)]
pub(super) struct CarrierInterval {
    pub(super) span: usize,
    pub(super) parameters: [ExactRational; 2],
}

/// A directed original-root interval, independent of a comparison source view.
///
/// These are geometric parameters. They carry no literal endpoint preference,
/// field inverse certificate or occurrence weight.
#[derive(Clone)]
pub(super) struct OriginalRootInterval {
    pub(super) root: RootId,
    pub(super) parameters: [ExactRational; 2],
}

/// Original intervals nominated by matching source stations and native ports.
///
/// This is not complete-interval admission. An analytic identity or source-linked
/// bounds, subdivision and the native working terminal must establish a usable
/// continuous assignment before retention as a shared interface.
#[derive(Clone)]
pub(super) struct ObservedSharedInterval {
    pub(super) carriers: Vec<CarrierInterval>,
    pub(super) foreign: Vec<OriginalRootInterval>,
    /// Paired original Chart-native geometric uses in the same directed interval.
    /// Root intervals remain independent field and source-law ancestry.
    pub(super) foreign_native: Vec<CarrierInterval>,
}

impl ObservedSharedInterval {
    /// Native carrier interval nominated from this relationship's original census.
    #[expect(
        clippy::indexing_slicing,
        reason = "carrier use IDs are issued from this interval bank"
    )]
    pub(super) fn carrier(&self, interval: usize) -> &CarrierInterval {
        &self.carriers[interval]
    }

    /// Authored foreign root interval nominated from this original census.
    #[expect(
        clippy::indexing_slicing,
        reason = "foreign use IDs are issued from this root interval bank"
    )]
    pub(super) fn foreign_root(&self, interval: usize) -> &OriginalRootInterval {
        &self.foreign[interval]
    }

    /// Parameter ends from the named issuing side's native or root clock.
    fn limits(&self, side: PairSide, interval: usize) -> &[ExactRational; 2] {
        match side {
            PairSide::Carrier => &self.carrier(interval).parameters,
            PairSide::Foreign => &self.foreign_root(interval).parameters,
        }
    }
}

/// Pair-local whole-interval coincidence under a qualified XY identity.
///
/// Equality of the exact endpoints establishes equality of these straight source
/// intervals, independently of station counts. This qualifies geometry only:
/// original fields, other incident groups and every rendering operation retain
/// their own admission obligations.
#[derive(Clone)]
pub(super) struct ExactIdentityInterval {
    originals: ObservedSharedInterval,
}

impl ExactIdentityInterval {
    /// Immutable original bindings; no comparison chord or sampled XY is retained.
    pub(super) const fn originals(&self) -> &ObservedSharedInterval {
        &self.originals
    }

    /// Station a shared sample on every original interval, without stored XY.
    ///
    /// The caller supplies a shared fraction in `[0,1]`. Returned parameters are
    /// geometric source locations, not field-inverse or literal endpoint claims.
    /// Every rendering map must still evaluate/admit these originals itself.
    pub(super) fn sample(&self, fraction: &ExactRational) -> Result<ContactEvent> {
        sample_affine_intervals(&self.originals, fraction)
    }
}

/// Whole straight intervals under the held operation's complete fixed affine map.
///
/// Exact endpoint equality establishes affine geometric correspondence for every
/// incident original. This retains only source bindings; another comparison or
/// rendering operation must establish its own assignment on its actual request.
/// Domain, selected-side and other incident-group obligations remain independent.
#[derive(Clone)]
pub(super) struct FixedAffineInterval {
    originals: ObservedSharedInterval,
}

impl FixedAffineInterval {
    /// Original bindings, without an affine matrix or operation receipt.
    pub(super) const fn originals(&self) -> &ObservedSharedInterval {
        &self.originals
    }

    /// Station every original in the admitted affine geometric correspondence.
    ///
    /// This grants neither an inverse field qualification nor endpoint credit.
    pub(super) fn sample(&self, fraction: &ExactRational) -> Result<ContactEvent> {
        sample_affine_intervals(&self.originals, fraction)
    }
}

/// A complete original chart parallel under the actual fixed raw Mercator map.
///
/// The fixed executor's X depends affinely on longitude and its Y depends only
/// on latitude. A constant-latitude chart edge on one source sheet therefore has
/// a straight image and affine geometric correspondence. This is not a claim of
/// bitwise interpolation/coordinate-execution commutation.
#[derive(Clone)]
pub(super) struct MercatorParallelInterval {
    originals: ObservedSharedInterval,
}

/// A meridian or equatorial interval shared by same-frame angular originals.
///
/// Native ray fractions and original angular fractions differ. The original
/// owners locate each station on their own curve; these locations qualify
/// geometry only and do not carry field-inverse or endpoint provenance.
#[derive(Clone)]
pub(super) struct AngularAxisInterval {
    originals: ObservedSharedInterval,
    carrier: OriginalSource,
    foreign: OriginalSource,
    /// Actual foreign native carriers whose whole-root endpoint images and
    /// contributor ancestry establish a geometry-clock counterpart.
    foreign_native: Vec<CarrierInterval>,
}

impl MercatorParallelInterval {
    /// Original bindings, independent of the held comparison and its image.
    pub(super) const fn originals(&self) -> &ObservedSharedInterval {
        &self.originals
    }

    /// Station geometry on the affine original intervals, without stored XY.
    ///
    /// Fractions lie in `[0,1]`. These remain unqualified geometric parameters;
    /// all actual rendering maps and original-field evaluation run independently.
    pub(super) fn sample(&self, fraction: &ExactRational) -> Result<ContactEvent> {
        sample_affine_intervals(&self.originals, fraction)
    }
}

/// Station original intervals whose geometric correspondence is affine.
fn sample_affine_intervals(
    originals: &ObservedSharedInterval,
    fraction: &ExactRational,
) -> Result<ContactEvent> {
    let parameter = |[start, end]: &[ExactRational; 2]| {
        start.try_add(&end.try_subtract(start)?.try_product(fraction)?)
    };
    let carrier = originals
        .carriers
        .iter()
        .map(|interval| {
            Ok(CarrierPoint {
                span: interval.span,
                parameter: parameter(&interval.parameters)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let roots = originals
        .foreign
        .iter()
        .map(|interval| {
            Ok(OriginalRootLocation {
                root: interval.root,
                parameter: parameter(&interval.parameters)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let native = originals
        .foreign_native
        .iter()
        .map(|interval| {
            Ok(OriginalGeometryLocation::NativeSpan {
                span: interval.span,
                parameter: parameter(&interval.parameters)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ContactEvent {
        carrier,
        carrier_originals: Vec::new(),
        foreign: vec![OriginalPointLocations {
            roots,
            originals: native,
        }],
    })
}

/// Complete analytic geometry evidence or an interval still requiring admission.
pub(super) enum SharedInterval {
    ExactIdentity(ExactIdentityInterval),
    FixedAffine(FixedAffineInterval),
    MercatorParallel(MercatorParallelInterval),
    Meridian(AngularAxisInterval),
    Candidate(ObservedSharedInterval),
}

/// Source-only whole-interval relationships admitted independently of candidates.
///
/// These payloads retain original spans, roots and their directed correspondence.
/// Non-affine sampling shares the immutable original owners. Every later render
/// map retains its own common-assignment and field-execution obligations.
pub(super) enum RetainedSharedInterval {
    ExactIdentity(ExactIdentityInterval),
    FixedAffine(FixedAffineInterval),
    MercatorParallel(MercatorParallelInterval),
    Meridian(AngularAxisInterval),
    /// Ordinary equatorial overlap with its directed source longitudes before clock projection.
    Equator(AngularAxisInterval, [f64; 2]),
    /// Periodic Chart equator with exact affine original native and Root clocks.
    ChartEquator(ObservedSharedInterval),
    /// Distinct Chart/projected clocks on one original meridian or parallel.
    MercatorAxis(Box<MercatorAxisInterval>),
}

impl SharedInterval {
    /// Original source bindings carried by either a candidate or a qualified law.
    const fn originals(&self) -> &ObservedSharedInterval {
        match self {
            Self::ExactIdentity(interval) => interval.originals(),
            Self::FixedAffine(interval) => interval.originals(),
            Self::MercatorParallel(interval) => interval.originals(),
            Self::Meridian(interval) => &interval.originals,
            Self::Candidate(interval) => interval,
        }
    }

    /// Retain only owner-qualified original relationships, never station candidates.
    pub(super) fn retained(&self) -> Option<RetainedSharedInterval> {
        Some(match self {
            Self::ExactIdentity(interval) => {
                RetainedSharedInterval::ExactIdentity(interval.clone())
            },
            Self::FixedAffine(interval) => RetainedSharedInterval::FixedAffine(interval.clone()),
            Self::MercatorParallel(interval) => {
                RetainedSharedInterval::MercatorParallel(interval.clone())
            },
            Self::Meridian(interval) => RetainedSharedInterval::Meridian(interval.clone()),
            Self::Candidate(_) => return None,
        })
    }
}

/// Detect a stored meridian endpoint inside an unsplit original carrier span.
///
/// This is a rejection witness only. It uses actual original endpoint-node
/// identity and a whole stored carrier root, not a generated parameter equal
/// to zero or one. Unknown curves, sheets and unselected endpoints stay open.
pub(super) fn meridian_noding_mismatch(
    interval: &SharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<bool> {
    struct Endpoint {
        longitude: ExactRational,
        latitude: ExactRational,
        root: RootId,
        side: usize,
    }

    let (TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame)) =
        coordinates.source_domain()
    else {
        return Ok(false);
    };
    let (TopologyDomain::Chart(target) | TopologyDomain::Spherical(target)) =
        coordinates.target_domain()
    else {
        return Ok(false);
    };
    if !coordinates.is_coordinate_identity() || frame != target {
        return Ok(false);
    }
    let angular_root =
        |group: &CoverageGroup, root| match group.source.catalog().source_root(root)? {
            RootSourceData::ChartEdge {
                frame: root_frame,
                points,
                longitude,
            } if *root_frame == frame && longitude.is_none_or(|branch| branch.periods() == 0) => {
                Some(points)
            },
            RootSourceData::SphericalEdge {
                frame: root_frame,
                points,
            } if *root_frame == frame => Some(points),
            RootSourceData::Point(_)
            | RootSourceData::PlanarEdge(_)
            | RootSourceData::ChartEdge { .. }
            | RootSourceData::SphericalEdge { .. } => None,
        };
    let selected_endpoint = |root, endpoint: usize| -> Result<bool> {
        let images = match &foreign.source {
            OriginalSource::Chart(source) => source.conversion_original_images(root),
            OriginalSource::Spherical(source) => source.original_images(root),
            OriginalSource::Planar(_) => None,
        };
        let Some(images) = images else {
            return Ok(false);
        };
        let node = *images
            .get(endpoint)
            .expect("the endpoint indexes the original root's two stored vertices");
        macro_rules! selected {
            ($source:expr) => {{
                let mut found = false;
                for dart in $source.incident_darts(node) {
                    let span = (dart / 2) as usize;
                    if foreign.geometry.interface(span).is_some()
                        && $source
                            .source_intervals(dart)?
                            .iter()
                            .any(|(candidate, _)| *candidate == root)
                    {
                        found = true;
                        break;
                    }
                }
                found
            }};
        }
        Ok(match &foreign.source {
            OriginalSource::Chart(source) => selected!(source),
            OriginalSource::Spherical(source) => selected!(source),
            OriginalSource::Planar(_) => false,
        })
    };
    let originals = interval.originals();
    // Index the actual source endpoints once; a high-valence shared interface
    // must not compare every carrier use with every foreign use.
    let mut endpoints = Vec::with_capacity(originals.foreign.len().wrapping_mul(2));
    for original in &originals.foreign {
        let Some(points) = angular_root(foreign, original.root) else {
            continue;
        };
        let longitude = ExactRational::from_f64(points[0].x);
        if ExactRational::from_f64(points[1].x) != longitude
            || points.iter().any(|point| point.y.abs() >= frame.pole())
        {
            continue;
        }
        for (side, point) in points.into_iter().enumerate() {
            endpoints.push(Endpoint {
                longitude: longitude.clone(),
                latitude: ExactRational::from_f64(point.y),
                root: original.root,
                side,
            });
        }
    }
    try_sort_by(&mut endpoints, |a, b| {
        let longitude = a.longitude.try_cmp(&b.longitude)?;
        if !longitude.is_eq() {
            return Ok(longitude);
        }
        let latitude = a.latitude.try_cmp(&b.latitude)?;
        Ok(latitude
            .then_with(|| a.root.cmp(&b.root))
            .then_with(|| a.side.cmp(&b.side)))
    })?;
    endpoints.dedup_by(|a, b| {
        a.longitude == b.longitude
            && a.latitude == b.latitude
            && a.root == b.root
            && a.side == b.side
    });
    let mut spans = originals
        .carriers
        .iter()
        .map(|original| original.span)
        .collect::<Vec<_>>();
    spans.sort_unstable();
    spans.dedup();
    for span in spans {
        if carrier.geometry.interface(span).is_none() {
            continue;
        }
        let [first, last] = [
            carrier.sample_geometry(span, &ExactRational::zero())?,
            carrier.sample_geometry(span, &ExactRational::one())?,
        ];
        if first[0] != last[0]
            || first[1].round()?.abs() >= frame.pole()
            || last[1].round()?.abs() >= frame.pole()
        {
            continue;
        }
        let longitude = first[0].round()?;
        if !frame.longitude_bounds_certify_no_seam(longitude, longitude) {
            continue;
        }
        let carrier_points = [first.clone(), last.clone()];
        let mut anchored = false;
        for root in carrier.native_span_roots(span)? {
            let Some(points) = angular_root(carrier, root) else {
                continue;
            };
            let points = points.map(|point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            });
            if points == carrier_points
                || points == [carrier_points[1].clone(), carrier_points[0].clone()]
            {
                anchored = true;
                break;
            }
        }
        if !anchored {
            continue;
        }
        let (lower, upper) = if first[1].try_cmp(&last[1])?.is_le() {
            (&first[1], &last[1])
        } else {
            (&last[1], &first[1])
        };
        let start =
            super::super::source_location::partition_parameters(&endpoints, |endpoint| {
                let longitude = endpoint.longitude.try_cmp(&first[0])?;
                Ok(longitude.is_lt()
                    || longitude.is_eq() && !endpoint.latitude.try_cmp(lower)?.is_gt())
            })?;
        for endpoint in endpoints.iter().skip(start) {
            if !endpoint.longitude.try_cmp(&first[0])?.is_eq()
                || !endpoint.latitude.try_cmp(upper)?.is_lt()
            {
                break;
            }
            if selected_endpoint(endpoint.root, endpoint.side)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

mod exact_meridian;
pub(super) use exact_meridian::{ExactMeridian, MeridianStation};

impl RetainedSharedInterval {
    /// Borrow the whole, nonpolar mixed meridian's exact origin clocks.
    pub(super) fn exact_meridian(&self) -> Result<Option<ExactMeridian>> {
        match self {
            Self::Meridian(axis) => ExactMeridian::qualify(axis),
            Self::ExactIdentity(_)
            | Self::FixedAffine(_)
            | Self::MercatorParallel(_)
            | Self::Equator(..)
            | Self::ChartEquator(_)
            | Self::MercatorAxis(_) => Ok(None),
        }
    }

    /// Recover the common station from this relationship's original parameter.
    ///
    /// Affine relationships use their directed interval parameters. A meridian
    /// uses its original samplers because native ray and angular fractions differ.
    pub(super) fn fraction(
        &self,
        side: PairSide,
        interval: usize,
        parameter: &ExactRational,
    ) -> Result<ExactRational> {
        let originals = match self {
            Self::ExactIdentity(interval) => interval.originals(),
            Self::FixedAffine(interval) => interval.originals(),
            Self::MercatorParallel(interval) => interval.originals(),
            Self::ChartEquator(interval) => interval,
            Self::Meridian(axis) | Self::Equator(axis, _) => {
                return axis.fraction(side, interval, parameter);
            },
            Self::MercatorAxis(meridian) => {
                return meridian.fraction(side, interval, parameter);
            },
        };
        let [start, end] = originals.limits(side, interval);
        parameter
            .try_subtract(start)?
            .try_quotient(&end.try_subtract(start)?)
    }

    /// Complete straight original geometry with affine clocks on both sides.
    pub(super) const fn has_straight_original_clocks(&self) -> bool {
        matches!(
            self,
            Self::ExactIdentity(_) | Self::FixedAffine(_) | Self::ChartEquator(_)
        )
    }

    /// Original bindings in this pair's unchanged carrier/foreign namespaces.
    pub(super) fn originals(&self) -> &ObservedSharedInterval {
        match self {
            Self::ExactIdentity(interval) => interval.originals(),
            Self::FixedAffine(interval) => interval.originals(),
            Self::MercatorParallel(interval) => interval.originals(),
            Self::Meridian(interval) | Self::Equator(interval, _) => &interval.originals,
            Self::ChartEquator(interval) => interval,
            Self::MercatorAxis(interval) => interval.originals(),
        }
    }

    /// Station originals using their admitted geometric correspondence.
    ///
    /// The fraction lies in `[0,1]`; no target coordinates, field qualification
    /// or permission to reuse an earlier operation's observations is returned.
    pub(super) fn sample(&self, fraction: &ExactRational) -> Result<ContactEvent> {
        match self {
            Self::ExactIdentity(interval) => interval.sample(fraction),
            Self::FixedAffine(interval) => interval.sample(fraction),
            Self::MercatorParallel(interval) => interval.sample(fraction),
            Self::Meridian(interval) => interval.sample(fraction),
            Self::Equator(interval, ends) => interval.equator_sample(fraction, *ends),
            Self::ChartEquator(interval) => sample_affine_intervals(interval, fraction),
            Self::MercatorAxis(interval) => interval.sample(fraction),
        }
    }
}

/// Retain the source-law issuer's actual native angular-axis subintervals.
///
/// The caller has checked complete original/native carrier laws, records,
/// opposite selected faces and the actual identity operation. This constructor
/// changes no clock and grants no current-view, field or rendering admission.
pub(super) fn retain_native_angular_axis(
    originals: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    foreign_native: CarrierInterval,
) -> AngularAxisInterval {
    AngularAxisInterval {
        originals,
        carrier: carrier.source.clone(),
        foreign: foreign.source.clone(),
        foreign_native: vec![foreign_native],
    }
}

/// Retain a periodic Chart equator with the issuer's exact affine native clocks.
pub(super) fn retain_chart_equator(
    mut originals: ObservedSharedInterval,
    native: CarrierInterval,
) -> RetainedSharedInterval {
    originals.foreign_native.push(native);
    RetainedSharedInterval::ChartEquator(originals)
}

#[expect(
    clippy::indexing_slicing,
    reason = "retained interval indices come from the directory built from these original bindings"
)]
impl AngularAxisInterval {
    /// Original foreign native uses proved to carry this entire angular axis.
    pub(super) fn foreign_native(&self) -> &[CarrierInterval] {
        &self.foreign_native
    }

    /// Restore the original longitude at an overlap endpoint. A native inverse
    /// names a carrier use, not the input spelling for a shared projection.
    /// Actual carrier ends retain their own records; only a proved interior
    /// spherical wall supplies an alternative geometry recipe, never Z or M.
    fn equator_sample(&self, fraction: &ExactRational, ends: [f64; 2]) -> Result<ContactEvent> {
        let mut event = self.sample(fraction)?;
        if !(fraction.is_zero() || fraction.is_one()) {
            return Ok(event);
        }
        let coordinate = [
            ExactRational::from_f64(ends[usize::from(fraction.is_one())]),
            ExactRational::zero(),
        ];
        let recipe = |source: &OriginalSource,
                      span: usize,
                      t: &ExactRational|
         -> Result<Option<OriginalGeometryLocation>> {
            let OriginalSource::Spherical(sphere) = source else {
                return Ok(None);
            };
            if t.is_zero() || t.is_one() {
                return Ok(None);
            }
            Ok(
                super::super::source_placement::original_coordinate_circle_wall(
                    sphere,
                    span,
                    &coordinate,
                )?
                .map(|_| OriginalGeometryLocation::CoordinateCircleWall {
                    span,
                    coordinates: Box::new(coordinate.clone()),
                }),
            )
        };
        let mut carrier = Vec::new();
        for point in event.carrier.drain(..) {
            if let Some(address) = recipe(&self.carrier, point.span, &point.parameter)? {
                event.carrier_originals.push(address);
            } else {
                carrier.push(point);
            }
        }
        event.carrier = carrier;
        for point in &mut event.foreign {
            for address in &mut point.originals {
                if let OriginalGeometryLocation::NativeSpan { span, parameter } = address
                    && let Some(wall) = recipe(&self.foreign, *span, parameter)?
                {
                    *address = wall;
                }
            }
        }
        Ok(event)
    }

    /// Sample one shared physical location and locate it on every original.
    fn sample(&self, fraction: &ExactRational) -> Result<ContactEvent> {
        if *fraction == ExactRational::zero() || *fraction == ExactRational::one() {
            let mut event = sample_affine_intervals(&self.originals, fraction)?;
            if let Some(point) = event.foreign.first_mut() {
                point.originals = self
                    .foreign_native
                    .iter()
                    .map(|original| OriginalGeometryLocation::NativeSpan {
                        span: original.span,
                        parameter: original.parameters[usize::from(!fraction.is_zero())].clone(),
                    })
                    .collect();
            }
            return Ok(event);
        }
        let first = &self.originals.carriers[0];
        let parameter = first.parameters[0].try_add(
            &first.parameters[1]
                .try_subtract(&first.parameters[0])?
                .try_product(fraction)?,
        )?;
        let point = angular_span_sample(&self.carrier, first.span, &parameter)?;
        let carrier = self
            .originals
            .carriers
            .iter()
            .enumerate()
            .map(|(index, original)| {
                Ok(CarrierPoint {
                    span: original.span,
                    parameter: if index == 0 {
                        parameter.clone()
                    } else {
                        angular_span_project(&self.carrier, original.span, point)?
                    },
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let roots = self
            .originals
            .foreign
            .iter()
            .map(|original| {
                let root = self
                    .foreign
                    .catalog()
                    .source_root(original.root)
                    .expect("a retained relationship references an original root");
                let curve = SourceCurve::<GeodesicMetric>::from_root(root, None)?;
                Ok(OriginalRootLocation {
                    root: original.root,
                    parameter: ExactRational::from_f64(curve.projection_parameter(point)?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ContactEvent {
            carrier,
            carrier_originals: Vec::new(),
            foreign: vec![OriginalPointLocations {
                roots,
                originals: self
                    .foreign_native
                    .iter()
                    .map(|original| {
                        Ok(OriginalGeometryLocation::NativeSpan {
                            span: original.span,
                            parameter: angular_span_project(&self.foreign, original.span, point)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
            }],
        })
    }

    /// Recover the canonical native station using the actual input sampler.
    fn fraction(
        &self,
        side: PairSide,
        interval: usize,
        parameter: &ExactRational,
    ) -> Result<ExactRational> {
        let limits = self.originals.limits(side, interval);
        if *parameter == limits[0] {
            return Ok(ExactRational::zero());
        }
        if *parameter == limits[1] {
            return Ok(ExactRational::one());
        }
        let point = match side {
            PairSide::Carrier => {
                let original = self.originals.carrier(interval);
                angular_span_sample(&self.carrier, original.span, parameter)?
            },
            PairSide::Foreign => {
                let original = self.originals.foreign_root(interval);
                let root = self
                    .foreign
                    .catalog()
                    .source_root(original.root)
                    .expect("a retained relationship references an original root");
                SourceCurve::<GeodesicMetric>::from_root(root, None)?
                    .sample_xy(parameter.round()?)?
            },
        };
        let canonical = &self.originals.carriers[0];
        let parameter = angular_span_project(&self.carrier, canonical.span, point)?;
        parameter
            .try_subtract(&canonical.parameters[0])?
            .try_quotient(&canonical.parameters[1].try_subtract(&canonical.parameters[0])?)
    }
}

/// Sample the native sampler owned by an angular original.
fn angular_span_sample(
    source: &OriginalSource,
    span: usize,
    parameter: &ExactRational,
) -> Result<Point> {
    let dart = forward_dart(span);
    match source {
        OriginalSource::Chart(source) => source.sample_native(dart, parameter.round()?),
        OriginalSource::Spherical(source) => source.sample_native(dart, parameter.round()?),
        OriginalSource::Planar(_) => {
            unreachable!("meridian qualification requires angular originals")
        },
    }
}

/// Locate a physical point on the named angular original's native sampler.
fn angular_span_project(
    source: &OriginalSource,
    span: usize,
    point: Point,
) -> Result<ExactRational> {
    let dart = forward_dart(span);
    let parameter = match source {
        OriginalSource::Chart(source) => source.project_native(dart, point)?,
        OriginalSource::Spherical(source) => source.project_native(dart, point)?,
        OriginalSource::Planar(_) => {
            unreachable!("meridian qualification requires angular originals")
        },
    };
    Ok(ExactRational::from_f64(parameter))
}

/// Apply analytic whole-interval routes before leaving source-bound uncertainty.
pub(super) fn qualify(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<SharedInterval> {
    match qualify_identity(interval, carrier, foreign, coordinates)? {
        SharedInterval::Candidate(interval) => {
            match qualify_chart_identity(interval, carrier, foreign, coordinates, None)? {
                SharedInterval::Candidate(interval) => {
                    match qualify_fixed_affine(interval, carrier, foreign, coordinates)? {
                        SharedInterval::Candidate(interval) => {
                            qualify_meridian(interval, carrier, foreign, coordinates)
                        },
                        qualified @ (SharedInterval::ExactIdentity(_)
                        | SharedInterval::FixedAffine(_)
                        | SharedInterval::MercatorParallel(_)
                        | SharedInterval::Meridian(_)) => Ok(qualified),
                    }
                },
                qualified @ (SharedInterval::ExactIdentity(_)
                | SharedInterval::FixedAffine(_)
                | SharedInterval::MercatorParallel(_)
                | SharedInterval::Meridian(_)) => Ok(qualified),
            }
        },
        qualified @ (SharedInterval::ExactIdentity(_)
        | SharedInterval::FixedAffine(_)
        | SharedInterval::MercatorParallel(_)
        | SharedInterval::Meridian(_)) => Ok(qualified),
    }
}

/// Apply the already borrowed complete held Chart law to an unresolved original interval.
pub(super) fn qualify_with_chart_affine(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
    affine: Option<&crate::crs::CoordinateChartAffine<'_, '_>>,
) -> Result<SharedInterval> {
    match qualify(interval, carrier, foreign, coordinates)? {
        SharedInterval::Candidate(interval) if affine.is_some() => {
            qualify_chart_identity(interval, carrier, foreign, coordinates, affine)
        },
        result @ (SharedInterval::ExactIdentity(_)
        | SharedInterval::FixedAffine(_)
        | SharedInterval::MercatorParallel(_)
        | SharedInterval::Meridian(_)
        | SharedInterval::Candidate(_)) => Ok(result),
    }
}

/// Admit coincident Chart segments only on complete ordinary straight source laws.
///
/// Every participating Root declares a Chart edge in the same frame and bank;
/// carrier native spans are independently confined to that ordinary bank.
/// Equality is evaluated at the Chart sampler's working precision.
#[expect(
    clippy::float_cmp,
    reason = "both endpoint values use the admitted Chart working representation"
)]
fn qualify_chart_identity(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
    affine: Option<&crate::crs::CoordinateChartAffine<'_, '_>>,
) -> Result<SharedInterval> {
    let (TopologyDomain::Chart(frame), TopologyDomain::Chart(target)) =
        (coordinates.source_domain(), coordinates.target_domain())
    else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let (OriginalSource::Chart(source), OriginalSource::Chart(_)) =
        (&carrier.source, &foreign.source)
    else {
        return Ok(SharedInterval::Candidate(interval));
    };
    if interval.foreign.is_empty()
        || affine.map_or_else(
            || !coordinates.is_coordinate_identity() || frame != target,
            |affine| affine.source_frame() != frame || affine.target_frame() != target,
        )
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    for span in &interval.carriers {
        let dart = u32::try_from(span.span)
            .expect("admitted native span")
            .wrapping_mul(2);
        let [a, b] = source.conversion_span_points(dart)?;
        let bounds = Bounds::new_raw(a.x.min(b.x), a.y.min(b.y), a.x.max(b.x), a.y.max(b.y));
        if !target.bounds_certify_ordinary_support(bounds)
            || bounds.maxx() - bounds.minx() >= target.longitude().half_period()
        {
            return Ok(SharedInterval::Candidate(interval));
        }
    }
    let Some(expected) = common_carrier_segment(&interval, carrier)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    for original in &interval.foreign {
        let Some(RootSourceData::ChartEdge {
            points,
            frame: root_frame,
            longitude,
        }) = foreign.source.catalog().source_root(original.root)
        else {
            return Ok(SharedInterval::Candidate(interval));
        };
        let bounds = Bounds::new_raw(
            points[0].x.min(points[1].x),
            points[0].y.min(points[1].y),
            points[0].x.max(points[1].x),
            points[0].y.max(points[1].y),
        );
        if *root_frame != frame
            || longitude.is_some_and(|branch| branch.periods() != 0)
            || !frame.bounds_certify_ordinary_support(bounds)
            || bounds.maxx() - bounds.minx() >= frame.longitude().half_period()
        {
            return Ok(SharedInterval::Candidate(interval));
        }
        let segment = points.map(|point| {
            [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]
        });
        for (parameter, expected) in original.parameters.iter().zip(&expected) {
            let source = interpolate_rational_segment(&segment, parameter)?;
            let actual = if let Some(affine) = affine {
                let Some(point) = affine.image_xy_exact(&source)? else {
                    return Ok(SharedInterval::Candidate(interval));
                };
                point
            } else {
                source
            };
            for (actual, expected) in actual.iter().zip(expected) {
                if actual.round()? != expected.round()? {
                    return Ok(SharedInterval::Candidate(interval));
                }
            }
        }
    }
    Ok(if affine.is_some() {
        SharedInterval::FixedAffine(FixedAffineInterval {
            originals: interval,
        })
    } else {
        SharedInterval::ExactIdentity(ExactIdentityInterval {
            originals: interval,
        })
    })
}

/// Qualify the whole straight interval when the actual direct map is identity.
///
/// Every incident original must have both exact endpoints in the same traversal
/// order. Other maps and unmatched endpoints retain their candidate unchanged;
/// this does not replace native working-neighborhood qualification for them.
fn qualify_identity(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<SharedInterval> {
    if !coordinates.is_coordinate_identity()
        || !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
        || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        || !matches!(carrier.source, OriginalSource::Planar(_))
        || !matches!(foreign.source, OriginalSource::Planar(_))
        || interval.foreign.is_empty()
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    let Some(points) = common_carrier_segment(&interval, carrier)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    for original in &interval.foreign {
        let RootSourceData::PlanarEdge(edge) = foreign
            .source
            .catalog()
            .source_root(original.root)
            .expect("the nominated interval belongs to this original source")
        else {
            return Ok(SharedInterval::Candidate(interval));
        };
        let segment = edge.map(|point| {
            [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]
        });
        for (parameter, expected) in original.parameters.iter().zip(&points) {
            if interpolate_rational_segment(&segment, parameter)? != *expected {
                return Ok(SharedInterval::Candidate(interval));
            }
        }
    }
    Ok(SharedInterval::ExactIdentity(ExactIdentityInterval {
        originals: interval,
    }))
}

/// Admit Cartesian straight intervals using complete, source-box-bound ancestry.
///
/// Preparing the existing capability does not infer an affine map from samples.
/// Its exact box query uses this SAME held relation without executing new native
/// records, and only exact geometric endpoint matches qualify the whole interval.
/// Comparison preparation has separately admitted a height-independent horizontal
/// continuum; this geometric relation supplies no domain or selected-side proof.
fn qualify_fixed_affine(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<SharedInterval> {
    if !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
        || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        || !matches!(carrier.source, OriginalSource::Planar(_))
        || !matches!(foreign.source, OriginalSource::Planar(_))
        || interval.foreign.is_empty()
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    let Some(expected) = common_carrier_segment(&interval, carrier)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let catalog = foreign.source.catalog();
    let mut samples = Vec::with_capacity(interval.foreign.len());
    for original in &interval.foreign {
        let RootSourceData::PlanarEdge(edge) = catalog
            .source_root(original.root)
            .expect("the nominated interval belongs to this original source")
        else {
            return Ok(SharedInterval::Candidate(interval));
        };
        let segment = edge.map(|point| {
            [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]
        });
        samples.push([
            interpolate_rational_segment(&segment, &original.parameters[0])?,
            interpolate_rational_segment(&segment, &original.parameters[1])?,
        ]);
    }
    // A straight source interval stays within the hull of its exact endpoints.
    // The scalar box is applicability only; the evaluated geometry stays exact.
    let [first, _] = samples
        .first()
        .expect("the observed source interval has a root");
    let mut lower = first.clone();
    let mut upper = lower.clone();
    for point in samples.iter().flatten() {
        for ((value, lower), upper) in point.iter().zip(&mut lower).zip(&mut upper) {
            if value.try_cmp(lower)?.is_lt() {
                *lower = value.clone();
            }
            if value.try_cmp(upper)?.is_gt() {
                *upper = value.clone();
            }
        }
    }
    let bounds = Bounds::new_raw(
        lower[0].outward_bounds()?.0,
        lower[1].outward_bounds()?.0,
        upper[0].outward_bounds()?.1,
        upper[1].outward_bounds()?.1,
    );
    let Some(affine) = coordinates.fixed_affine_coordinates(bounds)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    for original in samples {
        for (point, expected) in original.into_iter().zip(&expected) {
            let Some((lower, upper)) = affine.image_xy_box_exact(&point, &point)? else {
                return Ok(SharedInterval::Candidate(interval));
            };
            if lower != *expected || upper != *expected {
                return Ok(SharedInterval::Candidate(interval));
            }
        }
    }
    Ok(SharedInterval::FixedAffine(FixedAffineInterval {
        originals: interval,
    }))
}

/// Same-held endpoint readback for one immutable Chart original.
///
/// A representable plateau triggers one lazy census of genuine original
/// boundary vertices, not a scan at every station or rejection by itself.
pub(super) struct RawParallelAnchors<'map, 'scope, 'original> {
    coordinates: &'map SpaceCoordinateRequest<'scope>,
    chart: &'original CoverageGroup,
    centers: Option<OriginalParallelCenters>,
}

/// Observed full XY centers; a repeated center with distinct originals has no unique address.
type OriginalParallelCenters = std::collections::HashMap<[u64; 2], Option<[ExactRational; 2]>>;

/// Geometry treats the two spellings of zero as one coordinate.
fn parallel_center(point: Point) -> [u64; 2] {
    [point.x, point.y].map(|ordinate| {
        let bits = ordinate.to_bits();
        if bits << 1 == 0 { 0 } else { bits }
    })
}

impl<'map, 'scope, 'original> RawParallelAnchors<'map, 'scope, 'original> {
    /// Bind the original namespace to the actual comparison request.
    pub(super) const fn new(
        coordinates: &'map SpaceCoordinateRequest<'scope>,
        chart: &'original CoverageGroup,
    ) -> Self {
        Self {
            coordinates,
            chart,
            centers: None,
        }
    }

    /// Validate center, directed order and absence of competing originals.
    pub(super) fn matches(
        &mut self,
        source: &[[ExactRational; 2]; 2],
        plane: &[[ExactRational; 2]; 2],
    ) -> Result<bool> {
        if source[0][1] != source[1][1] {
            return Ok(false);
        }
        let latitude = source[0][1].round()?;
        if ExactRational::from_f64(latitude) != source[0][1] {
            return Ok(false);
        }
        let Some(branch) = self.coordinates.raw_mercator_parallel(latitude) else {
            return Ok(false);
        };
        if !branch.matches_endpoints([&source[0][0], &source[1][0]], plane)? {
            return Ok(false);
        }
        for (anchor, target) in source.iter().zip(plane) {
            if !branch.has_adjacent_collision(anchor[0].round()?)? {
                continue;
            }
            if self.centers.is_none() {
                self.centers = Some(self.original_centers()?);
            }
            let point = Point::new_raw_xy(target[0].round()?, target[1].round()?);
            if self
                .centers
                .as_ref()
                .and_then(|centers| centers.get(&parallel_center(point)))
                .is_some_and(|original| original.as_ref() != Some(anchor))
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn original_centers(&self) -> Result<OriginalParallelCenters> {
        use std::collections::hash_map::Entry;
        let mut centers = std::collections::HashMap::new();
        for interface in &self.chart.geometry.interfaces {
            for parameter in [ExactRational::zero(), ExactRational::one()] {
                let original = self.chart.sample_geometry(interface.span, &parameter)?;
                let Some(branch) = self.coordinates.raw_mercator_parallel(original[1].round()?)
                else {
                    continue;
                };
                let Some(point) = branch.observe(original[0].round()?)? else {
                    continue;
                };
                match centers.entry(parallel_center(point)) {
                    Entry::Vacant(entry) => {
                        entry.insert(Some(original));
                    },
                    Entry::Occupied(mut entry) if entry.get().as_ref() != Some(&original) => {
                        entry.insert(None);
                    },
                    Entry::Occupied(_) => {},
                }
            }
        }
        Ok(centers)
    }
}

/// Admit directed restrictions of one ordinary Chart parallel. The caller
/// has retained original native addresses at both ends from source chord recipes;
/// the root clocks must independently reproduce those very same coordinates.
#[expect(
    clippy::float_cmp,
    reason = "stored coordinates select the regular Chart branch"
)]
fn qualify_mercator_parallel(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    anchors: &mut RawParallelAnchors<'_, '_, '_>,
) -> Result<SharedInterval> {
    if !anchors.coordinates.is_raw_web_mercator_forward()
        || !matches!(carrier.source, OriginalSource::Planar(_))
        || !matches!(foreign.source, OriginalSource::Chart(_))
        || interval.foreign.is_empty()
        || interval.foreign_native.is_empty()
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    let Some(plane) = common_carrier_segment(&interval, carrier)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let native_points = |span: &CarrierInterval| -> Result<[[ExactRational; 2]; 2]> {
        let [a, b] = span.parameters.each_ref().map(|parameter| {
            foreign.geometry_at(&OriginalGeometryLocation::NativeSpan {
                span: span.span,
                parameter: parameter.clone(),
            })
        });
        Ok([a?, b?])
    };
    let [source, aliases @ ..] = interval.foreign_native.as_slice() else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let source = native_points(source)?;
    for native in aliases {
        if native_points(native)? != source {
            return Ok(SharedInterval::Candidate(interval));
        }
    }
    for original in &interval.foreign {
        let Some(RootSourceData::ChartEdge {
            points, longitude, ..
        }) = foreign.source.catalog().source_root(original.root)
        else {
            return Ok(SharedInterval::Candidate(interval));
        };
        if points[0].y != points[1].y
            || points
                .iter()
                .any(|point| !(-180.0 < point.x && point.x < 180.0))
            || longitude.is_some_and(|longitude| longitude.periods() != 0)
        {
            return Ok(SharedInterval::Candidate(interval));
        }
        let segment = points.map(|point| [point.x, point.y].map(ExactRational::from_f64));
        for (parameter, expected) in original.parameters.iter().zip(&source) {
            if parameter.try_cmp(&ExactRational::zero())?.is_lt()
                || parameter.try_cmp(&ExactRational::one())?.is_gt()
                || interpolate_rational_segment(&segment, parameter)? != *expected
            {
                return Ok(SharedInterval::Candidate(interval));
            }
        }
    }
    if !anchors.matches(&source, &plane)? {
        return Ok(SharedInterval::Candidate(interval));
    }
    Ok(SharedInterval::MercatorParallel(MercatorParallelInterval {
        originals: interval,
    }))
}

/// Admit a whole same-frame meridian from its original curve laws and endpoints.
///
/// Matching samples alone cannot establish a shared curve. Both actual source
/// models must be angular, and each foreign interval must be its complete root.
/// Seam aliases, poles, retained turns and partial roots remain candidates.
fn qualify_meridian(
    interval: ObservedSharedInterval,
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<SharedInterval> {
    let (TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame)) =
        coordinates.source_domain()
    else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let (TopologyDomain::Chart(target_frame) | TopologyDomain::Spherical(target_frame)) =
        coordinates.target_domain()
    else {
        return Ok(SharedInterval::Candidate(interval));
    };
    if !coordinates.is_coordinate_identity()
        || frame != target_frame
        || !matches!(
            carrier.source,
            OriginalSource::Chart(_) | OriginalSource::Spherical(_)
        )
        || !matches!(
            foreign.source,
            OriginalSource::Chart(_) | OriginalSource::Spherical(_)
        )
        || interval.foreign.is_empty()
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    let Some(points) = common_carrier_segment(&interval, carrier)? else {
        return Ok(SharedInterval::Candidate(interval));
    };
    let longitude = points[0][0].round()?;
    let latitudes = [points[0][1].round()?, points[1][1].round()?];
    if points[0][0] != points[1][0]
        || !frame.longitude_bounds_certify_no_seam(longitude, longitude)
        || latitudes
            .iter()
            .any(|latitude| latitude.abs() >= frame.pole())
    {
        return Ok(SharedInterval::Candidate(interval));
    }
    // A pair of native endpoint positions is not a whole-curve law. Each
    // selected carrier's actual original contributors must independently own
    // this meridian; generated or conditioning endpoints do not supply it.
    for original in &interval.carriers {
        let roots = carrier.native_span_roots(original.span)?;
        if roots.is_empty() {
            return Ok(SharedInterval::Candidate(interval));
        }
        for root in roots {
            let Some(source) = carrier.source.catalog().source_root(root) else {
                return Ok(SharedInterval::Candidate(interval));
            };
            let (source_frame, source_points) = match source {
                RootSourceData::ChartEdge {
                    frame,
                    points,
                    longitude,
                } if longitude.is_none_or(|branch| branch.periods() == 0) => (frame, points),
                RootSourceData::SphericalEdge { frame, points } => (frame, points),
                RootSourceData::Point(_)
                | RootSourceData::PlanarEdge(_)
                | RootSourceData::ChartEdge { .. } => {
                    return Ok(SharedInterval::Candidate(interval));
                },
            };
            if *source_frame != frame
                || source_points.iter().any(|point| {
                    ExactRational::from_f64(point.x) != points[0][0]
                        || point.y.abs() >= frame.pole()
                })
            {
                return Ok(SharedInterval::Candidate(interval));
            }
        }
    }
    let mut foreign_native = Vec::new();
    let mut complete_native = true;
    for original in &interval.foreign {
        let root = foreign
            .source
            .catalog()
            .source_root(original.root)
            .expect("a nominated interval references an original root");
        let source = match root {
            RootSourceData::ChartEdge {
                points, longitude, ..
            } if longitude.is_none_or(|branch| branch.periods() == 0) => points,
            RootSourceData::SphericalEdge { points, .. } => points,
            RootSourceData::Point(_)
            | RootSourceData::PlanarEdge(_)
            | RootSourceData::ChartEdge { .. } => return Ok(SharedInterval::Candidate(interval)),
        };
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let source = if original.parameters == [zero.clone(), one.clone()] {
            source
        } else if original.parameters == [one, zero] {
            [source[1], source[0]]
        } else {
            return Ok(SharedInterval::Candidate(interval));
        };
        for (source, expected) in source.into_iter().zip(&points) {
            if [
                ExactRational::from_f64(source.x),
                ExactRational::from_f64(source.y),
            ] != *expected
            {
                return Ok(SharedInterval::Candidate(interval));
            }
        }
        let images = match &foreign.source {
            OriginalSource::Chart(source) => source.conversion_original_images(original.root),
            OriginalSource::Spherical(source) => source.original_images(original.root),
            OriginalSource::Planar(_) => None,
        };
        let mut matched_native = false;
        if let Some(mut images) = images {
            if original.parameters[0].is_one() {
                images.reverse();
            }
            for native in &foreign.geometry.interfaces {
                let nodes = match &foreign.source {
                    OriginalSource::Chart(source) => source.span_nodes(native.span),
                    OriginalSource::Spherical(source) => source.span_nodes(native.span),
                    OriginalSource::Planar(_) => unreachable!("the qualified source is angular"),
                };
                let parameters = if nodes == images {
                    [ExactRational::zero(), ExactRational::one()]
                } else if nodes == [images[1], images[0]] {
                    [ExactRational::one(), ExactRational::zero()]
                } else {
                    continue;
                };
                if foreign
                    .native_span_roots(native.span)?
                    .contains(&original.root)
                {
                    matched_native = true;
                    if !foreign_native
                        .iter()
                        .any(|existing: &CarrierInterval| existing.span == native.span)
                    {
                        foreign_native.push(CarrierInterval {
                            span: native.span,
                            parameters,
                        });
                    }
                }
            }
        }
        complete_native &= matched_native;
    }
    Ok(SharedInterval::Meridian(AngularAxisInterval {
        originals: interval,
        carrier: carrier.source.clone(),
        foreign: foreign.source.clone(),
        foreign_native: if complete_native {
            foreign_native
        } else {
            Vec::new()
        },
    }))
}

/// The same nonzero directed endpoints on every original carrier.
fn common_carrier_segment(
    interval: &ObservedSharedInterval,
    carrier: &CoverageGroup,
) -> Result<Option<[[ExactRational; 2]; 2]>> {
    let Some(canonical) = interval.carriers.first() else {
        return Ok(None);
    };
    let points = [
        carrier.sample_geometry(canonical.span, &canonical.parameters[0])?,
        carrier.sample_geometry(canonical.span, &canonical.parameters[1])?,
    ];
    let [start, end] = &points;
    if start == end {
        return Ok(None);
    }
    for original in interval.carriers.iter().skip(1) {
        for (parameter, expected) in original.parameters.iter().zip(&points) {
            if carrier.sample_geometry(original.span, parameter)? != *expected {
                return Ok(None);
            }
        }
    }
    Ok(Some(points))
}

/// Source-station evidence awaiting its joint native port decisions.
pub(super) struct SharedCandidate {
    events: [usize; STATIONS.len()],
    /// Every foreign end reuses the source sampler's actual chord recipe.
    raw_parallel_anchored: bool,
    interval: ObservedSharedInterval,
}

impl SharedCandidate {
    /// Whole original laws can qualify a relationship independently of the
    /// incidental interior fractions used to nominate it.
    ///
    /// Those fractions execute each sampler in its own clock. Their working
    /// points need not coincide. A retained analytic law establishes complete
    /// geometry; otherwise every actual station still needs joint admission.
    pub(super) fn qualify(
        self,
        carrier: &CoverageGroup,
        foreign: &CoverageGroup,
        coordinates: &SpaceCoordinateRequest<'_>,
        affine: Option<&crate::crs::CoordinateChartAffine<'_, '_>>,
        outcomes: &[JointProbeOutcome],
        anchors: &mut RawParallelAnchors<'_, '_, '_>,
    ) -> Result<Option<SharedInterval>> {
        let qualified = if self.raw_parallel_anchored && coordinates.is_raw_web_mercator_forward() {
            qualify_mercator_parallel(self.interval.clone(), carrier, foreign, anchors)?
        } else {
            qualify_with_chart_affine(self.interval.clone(), carrier, foreign, coordinates, affine)?
        };
        if !matches!(qualified, SharedInterval::Candidate(_))
            || self.resolve_ports(outcomes).is_some()
        {
            return Ok(Some(qualified));
        }
        Ok(None)
    }

    /// Resolve station-port agreement without admitting the complete interval.
    ///
    /// `outcomes` comes from the complete drawing containing this candidate's
    /// ports, in event order. A missing or distinct event rejects this nomination.
    pub(super) fn resolve_ports(
        self,
        outcomes: &[JointProbeOutcome],
    ) -> Option<ObservedSharedInterval> {
        self.events
            .iter()
            .all(|event| {
                let Ok(index) = outcomes.binary_search_by_key(event, |outcome| match outcome {
                    JointProbeOutcome::Common { event, .. }
                    | JointProbeOutcome::Distinct { event }
                    | JointProbeOutcome::NeedsConstruction { event } => *event,
                }) else {
                    return false;
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "binary search just admitted this ordinal in the same outcome slice"
                )]
                let common = matches!(outcomes[index], JointProbeOutcome::Common { .. });
                common
            })
            .then_some(self.interval)
    }
}

/// Source-linked candidates and ports for one complete joint reconstruction.
pub(super) struct SharedObservations<Hint = Point> {
    pub(super) candidates: Vec<SharedCandidate>,
    pub(super) probes: Vec<JointProbe>,
    pub(super) refinement: Vec<MappedSampleRequest<Hint>>,
    pub(super) carrier_refinement: Vec<InputRefinement>,
}

/// One boundary station's sampler recipe and original-root receipts.
struct ObservedEndpoint {
    recipe: SourceSampleParameter,
    roots: Vec<OriginalRootLocation>,
}

/// Observe original subpaths, continuing the caller's native event namespace.
///
/// Every candidate uses endpoints, quarter, midpoint and three-quarter stations.
/// Native source direction and monotonically ordered foreign parameters must
/// agree. These checks nominate intervals for source-linked refinement; they do
/// not establish a usable shared assignment between the stations.
#[expect(
    clippy::indexing_slicing,
    reason = "joint uses address the same immutable prepared interval list and fixed five source stations"
)]
pub(super) fn observe<Position: ProjectionPosition>(
    carrier: &CoverageGroup,
    foreign_group: &CoverageGroup,
    prepared: &ProjectionImage<'_, '_, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
    chords: &[ComparisonChord],
    drawing: &JointDrawing,
    event_offset: usize,
) -> Result<SharedObservations<Position::Hint>> {
    let mut output = SharedObservations {
        candidates: Vec::new(),
        probes: Vec::new(),
        refinement: Vec::new(),
        carrier_refinement: Vec::new(),
    };
    for shared in drawing.shared_spans()? {
        let carriers = carrier_intervals(carrier, &shared)?;
        let Some(canonical) = carriers.first() else {
            continue;
        };
        let events = std::array::from_fn(|station| {
            event_offset
                .wrapping_add(output.candidates.len().wrapping_mul(STATIONS.len()))
                .wrapping_add(station)
        });
        let mut points = Vec::with_capacity(STATIONS.len());
        for fraction in STATIONS.map(ExactRational::from_f64) {
            let [a, b] = &canonical.parameters;
            let parameter = a.try_add(&b.try_subtract(a)?.try_product(&fraction)?)?;
            points.push(carrier.sample_geometry(canonical.span, &parameter)?);
        }
        let mut probes = Vec::with_capacity(shared.uses.len().wrapping_mul(STATIONS.len()));
        let mut complete = true;
        for (port, interval) in carriers.iter().enumerate() {
            let low = if interval.parameters[0]
                .try_cmp(&interval.parameters[1])?
                .is_lt()
            {
                interval.parameters.clone()
            } else {
                [
                    interval.parameters[1].clone(),
                    interval.parameters[0].clone(),
                ]
            };
            let mut parameters = Vec::with_capacity(STATIONS.len());
            for (station, point) in points.iter().enumerate() {
                let (location, point) = carrier_point(carrier, interval.span, &low, point)?;
                parameters.push(location.parameter);
                probes.push(JointProbe::exact(
                    events[station],
                    port,
                    PairSide::Carrier,
                    point,
                ));
            }
            let forward = interval.parameters[0]
                .try_cmp(&interval.parameters[1])?
                .is_lt();
            for [a, b] in parameters.array_windows::<2>() {
                let order = a.try_cmp(b)?;
                if (forward && order.is_gt()) || (!forward && order.is_lt()) {
                    complete = false;
                    output.carrier_refinement.push(InputRefinement {
                        origin: IntervalOrigin::Carrier {
                            span: interval.span,
                            parameters: low,
                        },
                        near: points[STATIONS.len() / 2].clone(),
                    });
                    break;
                }
            }
        }
        let mut foreign = Vec::new();
        let mut foreign_native = Vec::new();
        let mut parallel_anchored = true;
        let mut foreign_port = carriers.len();
        for use_ in &shared.uses {
            let IntervalOrigin::Foreign { chord } = use_.binding.origin else {
                continue;
            };
            let sampler = &chords[chord];
            if !sampler.has_original_geometry() {
                continue;
            }
            let mut parameters = Vec::with_capacity(STATIONS.len());
            let mut endpoints = [None, None];
            for (station, point) in points.iter().enumerate() {
                match projection::locate(prepared, coordinates, sampler, point)? {
                    SourceLocationAttempt::Located(location) => {
                        parameters.push(location.parameter());
                        let [start, end] = &mut endpoints;
                        let endpoint = if station == 0 {
                            Some(start)
                        } else if station.wrapping_add(1) == STATIONS.len() {
                            Some(end)
                        } else {
                            None
                        };
                        if let Some(endpoint) = endpoint {
                            let recipe = location.source_recipe();
                            parallel_anchored &= sampler.parameters.contains(recipe);
                            *endpoint = Some(ObservedEndpoint {
                                recipe: recipe.clone(),
                                roots: projection::original_locations(
                                    &prepared.region,
                                    sampler,
                                    &location,
                                )?
                                .roots,
                            });
                        }
                        probes.push(JointProbe::from_location(
                            events[station],
                            foreign_port,
                            chord,
                            location,
                        ));
                    },
                    SourceLocationAttempt::Refine(near) => {
                        output.refinement.push(MappedSampleRequest::Curve {
                            edge: chord,
                            near: Position::feedback_hint(&sampler.rational_points(), &near)?,
                        });
                        complete = false;
                    },
                }
            }
            if parameters.len() != STATIONS.len() {
                continue;
            }
            let [Some(start), Some(end)] = endpoints else {
                unreachable!("five located stations include both endpoints")
            };
            if let OriginalSource::Chart(original) = &foreign_group.source
                && let Some(uses) = projection::original_fragment_parameters(
                    &prepared.region,
                    &foreign_group.source,
                    sampler,
                    &[start.recipe, end.recipe],
                )?
            {
                for use_ in uses {
                    if let [
                        OriginalGeometryLocation::NativeSpan {
                            span: a,
                            parameter: first,
                        },
                        OriginalGeometryLocation::NativeSpan {
                            span: b,
                            parameter: last,
                        },
                    ] = use_
                        && a == b
                    {
                        let dart = u32::try_from(a)
                            .expect("admitted original span")
                            .wrapping_mul(2);
                        if !original.source_ranges(dart)?.is_empty() {
                            foreign_native.push(CarrierInterval {
                                span: a,
                                parameters: [first, last],
                            });
                        }
                    }
                }
            }
            let forward = sampler.parameters[0]
                .parameter()
                .try_cmp(sampler.parameters[1].parameter())?
                .is_lt()
                != use_.reversed;
            let mut ordered = true;
            for [a, b] in parameters.array_windows::<2>() {
                let order = a.try_cmp(b)?;
                ordered &= if forward {
                    !order.is_gt()
                } else {
                    !order.is_lt()
                };
            }
            if !ordered {
                output.refinement.push(MappedSampleRequest::Curve {
                    edge: chord,
                    near: Position::feedback_hint(
                        &sampler.rational_points(),
                        &sampler.rational_points()[0],
                    )?,
                });
                complete = false;
            }
            let (start, end) = (start.roots, end.roots);
            debug_assert_eq!(
                start.len(),
                end.len(),
                "source eligibility is fixed on one original interval"
            );
            if start.is_empty() {
                complete = false;
            }
            for (a, b) in start.into_iter().zip(end) {
                debug_assert_eq!(
                    a.root, b.root,
                    "source eligibility keeps one original root order"
                );
                foreign.push(OriginalRootInterval {
                    root: a.root,
                    parameters: [a.parameter, b.parameter],
                });
            }
            foreign_port = foreign_port.wrapping_add(1);
        }
        if !complete || foreign.is_empty() {
            continue;
        }
        output.candidates.push(SharedCandidate {
            events,
            raw_parallel_anchored: parallel_anchored,
            interval: ObservedSharedInterval {
                carriers,
                foreign,
                foreign_native,
            },
        });
        output.probes.extend(probes);
    }
    Ok(output)
}

fn carrier_intervals(
    carrier: &CoverageGroup,
    shared: &JointSharedSpan<'_>,
) -> Result<Vec<CarrierInterval>> {
    let mut intervals = Vec::new();
    for use_ in &shared.uses {
        let IntervalOrigin::Carrier { span, parameters } = &use_.binding.origin else {
            continue;
        };
        if carrier.geometry.interface(*span).is_none() {
            continue;
        }
        let (a, _) = carrier_location_with_endpoints(
            carrier,
            *span,
            parameters,
            &shared.positions[0],
            use_.endpoints[0],
        )?;
        let (b, _) = carrier_location_with_endpoints(
            carrier,
            *span,
            parameters,
            &shared.positions[1],
            use_.endpoints[1],
        )?;
        if a.parameter.try_cmp(&b.parameter)?.is_eq() {
            continue;
        }
        intervals.push(CarrierInterval {
            span: *span,
            parameters: [a.parameter, b.parameter],
        });
    }
    Ok(intervals)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::ExpansionBudget;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::RequestedImage;
    use crate::geometry::space_conversion::regions::coverage::input::{
        CapturedCoverage, CoverageBatch,
    };
    use crate::geometry::space_conversion::regions::coverage::joint::JointBuild;
    use crate::geometry::space_conversion::regions::coverage::projection::ComparisonProjection;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};

    fn rows(wkt: &str) -> ArrayRows {
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt(wkt).unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    #[rstest::rstest]
    #[case::spherical_carrier_matched(
        GeometryModel::Spherical,
        GeometryModel::Chart,
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        false
    )]
    #[case::spherical_carrier_extra(
        GeometryModel::Spherical,
        GeometryModel::Chart,
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        true
    )]
    #[case::chart_carrier_matched(
        GeometryModel::Chart,
        GeometryModel::Spherical,
        "POLYGON((1 0,2 0,2 30,1 30,1 0))",
        false
    )]
    #[case::chart_carrier_extra(
        GeometryModel::Chart,
        GeometryModel::Spherical,
        "POLYGON((1 0,2 0,2 30,1 30,1 15,1 0))",
        true
    )]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn meridian_noding_witness_uses_stored_endpoint_identity(
        #[case] carrier_model: GeometryModel,
        #[case] foreign_model: GeometryModel,
        #[case] foreign_wkt: &str,
        #[case] mismatch: bool,
    ) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let carrier_space = Space::new(frame.clone(), carrier_model).unwrap();
        let foreign_space = Space::new(frame, foreign_model).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 30,0 30,0 0))").with_directed_regions(),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows(foreign_wkt).with_directed_regions(),
                    space: foreign_space.clone(),
                },
            ],
            carrier_space.clone(),
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let span = carrier
            .geometry
            .interfaces
            .iter()
            .find(|interface| {
                [ExactRational::zero(), ExactRational::one()]
                    .iter()
                    .all(|parameter| {
                        carrier.sample_geometry(interface.span, parameter).unwrap()[0]
                            == ExactRational::one()
                    })
            })
            .expect("the carrier has a whole original meridian")
            .span;
        let root = foreign
            .geometry
            .interfaces
            .iter()
            .flat_map(|interface| foreign.native_span_roots(interface.span).unwrap())
            .find(|&root| {
                let Some(
                    RootSourceData::ChartEdge { points, .. }
                    | RootSourceData::SphericalEdge { points, .. },
                ) = foreign.source.catalog().source_root(root)
                else {
                    return false;
                };
                points
                    .iter()
                    .all(|point| point.x.to_bits() == 1.0_f64.to_bits())
                    && (!mismatch
                        || points
                            .iter()
                            .any(|point| point.y.to_bits() == 15.0_f64.to_bits()))
            })
            .expect("the foreign original retains the selected meridian root");
        let candidate = SharedInterval::Candidate(ObservedSharedInterval {
            carriers: vec![CarrierInterval {
                span,
                parameters: [ExactRational::zero(), ExactRational::one()],
            }],
            foreign: vec![OriginalRootInterval {
                root,
                // Geometric station hints alone must not grant endpoint credit.
                parameters: [ExactRational::from_f64(0.2), ExactRational::from_f64(0.8)],
            }],
            foreign_native: Vec::new(),
        });
        let unrelated_root = foreign
            .geometry
            .interfaces
            .iter()
            .flat_map(|interface| foreign.native_span_roots(interface.span).unwrap())
            .find(|&root| {
                let Some(
                    RootSourceData::ChartEdge { points, .. }
                    | RootSourceData::SphericalEdge { points, .. },
                ) = foreign.source.catalog().source_root(root)
                else {
                    return false;
                };
                points[0].x.to_bits() != points[1].x.to_bits()
            })
            .expect("the same original also has a non-meridian boundary");
        let unrelated = SharedInterval::Candidate(ObservedSharedInterval {
            carriers: vec![CarrierInterval {
                span,
                parameters: [ExactRational::zero(), ExactRational::one()],
            }],
            foreign: vec![OriginalRootInterval {
                root: unrelated_root,
                parameters: [ExactRational::zero(), ExactRational::one()],
            }],
            foreign_native: Vec::new(),
        });
        let operation = SpaceCoordinateTransform::new(
            &foreign_space,
            carrier_space,
            TransformOptions::default(),
        )
        .unwrap();
        let (result, other) = operation
            .with_request(|coordinates| {
                Ok((
                    meridian_noding_mismatch(&candidate, carrier, foreign, coordinates)?,
                    meridian_noding_mismatch(&unrelated, carrier, foreign, coordinates)?,
                ))
            })
            .unwrap();
        assert_eq!(result, mismatch);
        assert!(
            !other,
            "an unrelated source curve cannot supply a meridian mismatch"
        );
    }

    #[test]
    fn clipped_shared_span_keeps_interior_carrier_parameters() {
        let crs = crs_arc_static("OGC:CRS84");
        let space = Space::planar(Frame::Crs(crs.clone()));
        let foreign_space = Space::planar(Frame::new(Some(crs), Some(2020.0)).unwrap());
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 2,0 2,0 0))"),
                    space: space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0.5,2 0.5,2 1.5,1 1.5,1 0.5))"),
                    space: foreign_space,
                },
            ],
            space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut ExpansionBudget::for_input("coverage", "clipped shared interval"),
                |prepared, coordinates, _| {
                    let chords = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &chords,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("the Cartesian inputs form a drawing");
                    };
                    let shared = drawing.shared_spans()?;
                    assert_eq!(shared.len(), 1);
                    let carrier_use = shared[0]
                        .uses
                        .iter()
                        .find(|use_| matches!(use_.binding.origin, IntervalOrigin::Carrier { .. }))
                        .unwrap();
                    assert_eq!(
                        carrier_use.endpoints, [[false; 2]; 2],
                        "foreign endpoints are not this carrier's endpoints"
                    );
                    let foreign_use = shared[0]
                        .uses
                        .iter()
                        .find(|use_| matches!(use_.binding.origin, IntervalOrigin::Foreign { .. }))
                        .unwrap();
                    assert!(
                        foreign_use.endpoints.iter().all(|flags| flags
                            .iter()
                            .filter(|flag| **flag)
                            .count()
                            == 1),
                        "both cuts are actual foreign endpoints"
                    );
                    let intervals = carrier_intervals(carrier, &shared[0])?;
                    assert_eq!(intervals.len(), 1);
                    let interval = &intervals[0];
                    let points = interval.parameters.each_ref().map(|parameter| {
                        carrier.sample_geometry(interval.span, parameter).unwrap()
                    });
                    let expected =
                        [[1.0, 0.5], [1.0, 1.5]].map(|point| point.map(ExactRational::from_f64));
                    assert!(
                        points == expected || points == [expected[1].clone(), expected[0].clone()]
                    );
                    assert!(
                        interval
                            .parameters
                            .iter()
                            .all(|parameter| !parameter.is_zero() && !parameter.is_one())
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::cartesian(GeometryModel::Planar, GeometryModel::Chart)]
    #[case::chart(GeometryModel::Chart, GeometryModel::Planar)]
    #[case::spherical(GeometryModel::Spherical, GeometryModel::Chart)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn shared_meridian_station_evidence_keeps_original_interval_references(
        #[case] carrier_model: GeometryModel,
        #[case] foreign_model: GeometryModel,
    ) {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let carrier_space = Space::new(frame.clone(), carrier_model).unwrap();
        let foreign_space = Space::new(frame, foreign_model).unwrap();
        let top = if carrier_model == GeometryModel::Spherical {
            30
        } else {
            1
        };
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: {
                        let rows = rows(&format!("POLYGON((0 0,1 0,1 {top},0 {top},0 0))"));
                        if carrier_model == GeometryModel::Planar {
                            rows
                        } else {
                            rows.with_directed_regions()
                        }
                    },
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: {
                        let rows = rows(&format!("POLYGON((1 0,2 0,2 {top},1 {top},1 0))"));
                        if foreign_model == GeometryModel::Planar {
                            rows
                        } else {
                            rows.with_directed_regions()
                        }
                    },
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    let intervals = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("short meridian interfaces need no angular subdivision");
                    };
                    let mut checked_endpoint = false;
                    for shared in drawing.shared_spans()? {
                        let observed = carrier_intervals(carrier, &shared)?;
                        let carrier_uses = shared.uses.iter().filter(|use_| {
                            matches!(use_.binding.origin, IntervalOrigin::Carrier { .. })
                        });
                        for (use_, interval) in carrier_uses.zip(&observed) {
                            let IntervalOrigin::Carrier { parameters, .. } = &use_.binding.origin
                            else {
                                unreachable!()
                            };
                            for (position, flags) in use_.endpoints.iter().enumerate() {
                                let end = match flags {
                                    [true, false] => Some(0),
                                    [false, true] => Some(1),
                                    _ => None,
                                };
                                if let Some(end) = end {
                                    assert_eq!(
                                        interval.parameters[position], parameters[end],
                                        "the actual input endpoint keeps its source clock"
                                    );
                                    checked_endpoint = true;
                                }
                            }
                        }
                    }
                    assert!(
                        checked_endpoint,
                        "the fixture must exercise input endpoint incidence"
                    );
                    let SharedObservations {
                        candidates,
                        probes,
                        refinement,
                        carrier_refinement,
                    } = observe(
                        carrier,
                        foreign,
                        &prepared,
                        coordinates,
                        &intervals,
                        &drawing,
                        11,
                    )?;
                    assert!(refinement.is_empty());
                    assert!(carrier_refinement.is_empty());
                    assert_eq!(candidates.len(), 1);
                    assert_eq!(probes.len(), 10);
                    let JointBuild::Drawing(rebuilt) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        probes,
                    )?
                    else {
                        panic!("constant station ports need no angular subdivision");
                    };
                    let outcomes = rebuilt.probe_outcomes();
                    assert_eq!(outcomes.len(), 5);
                    let candidate = candidates.into_iter().next().unwrap();
                    if carrier_model != GeometryModel::Spherical {
                        assert!(
                            outcomes
                                .iter()
                                .all(|outcome| matches!(outcome, JointProbeOutcome::Common { .. }))
                        );
                    }
                    let interval = &candidate.interval;
                    assert_eq!(interval.carriers.len(), 1);
                    assert!(!interval.foreign.is_empty());
                    for original in &interval.carriers {
                        assert!(carrier.geometry.interface(original.span).is_some());
                        assert!(
                            !original.parameters[0]
                                .try_cmp(&original.parameters[1])?
                                .is_eq()
                        );
                    }
                    for original in &interval.foreign {
                        assert!(
                            !original.parameters[0]
                                .try_cmp(&original.parameters[1])?
                                .is_eq()
                        );
                    }
                    if carrier_model == GeometryModel::Spherical {
                        let relations =
                            super::super::meridian::retain(carrier, foreign, coordinates)?
                                .expect("the original-law consumer retains these actual meridians");
                        let [RetainedSharedInterval::Meridian(meridian)] =
                            relations.shared.as_slice()
                        else {
                            panic!("the whole original meridians retain one locus");
                        };
                        let mut partial = meridian.originals.clone();
                        partial.foreign[0].parameters[1] = ExactRational::from_f64(0.5);
                        assert!(matches!(
                            qualify(partial, carrier, foreign, coordinates)?,
                            SharedInterval::Candidate(_)
                        ));
                        let retained = &relations.shared[0];
                        let third = ExactRational::from_f64(1.0 / 3.0);
                        let sample = retained.sample(&third)?;
                        let root = &sample.foreign[0].roots[0];
                        let limits = &retained.originals().foreign[0].parameters;
                        let affine = limits[0]
                            .try_add(&limits[1].try_subtract(&limits[0])?.try_product(&third)?)?;
                        assert!((root.parameter.round()? - affine.round()?).abs() > 1e-8);
                        let recovered = retained.fraction(PairSide::Foreign, 0, &root.parameter)?;
                        assert!((recovered.round()? - third.round()?).abs() < 1e-12);
                    } else {
                        let result = candidate
                            .qualify(
                                carrier,
                                foreign,
                                coordinates,
                                None,
                                &outcomes,
                                &mut RawParallelAnchors::new(coordinates, foreign),
                            )?
                            .expect("the actual joint station ports qualify");
                        assert!(matches!(result, SharedInterval::Candidate(_)));
                    }
                    Ok(())
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::fixed_units_exact(
        "+proj=eqc +R=1 +units=ft +type=crs",
        "+proj=eqc +R=1 +units=m +type=crs",
        1.0,
        true,
        true
    )]
    #[case::fixed_units_rounded(
        "+proj=eqc +R=1 +units=ft +type=crs",
        "+proj=eqc +R=1 +units=m +type=crs",
        3.0,
        true,
        false
    )]
    #[case::nonlinear(
        "+proj=eqc +R=6371000 +units=ft +type=crs",
        "+proj=gnom +R=6371000 +lat_0=0 +lon_0=0 +units=m +type=crs",
        1_000_000.0,
        false,
        false
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn fixed_affine_qualification_requires_linearity_and_every_exact_endpoint(
        #[case] source_crs: &'static str,
        #[case] target_crs: &'static str,
        #[case] source_top: f64,
        #[case] fixed_affine: bool,
        #[case] exact_endpoint: bool,
    ) {
        use super::super::super::RegionSource as _;
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let source = Space::planar(Frame::Crs(crs_arc_static(source_crs)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let operation =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let top = operation
            .with_request(|coordinates| {
                coordinates.map_sample_xy(Point::new_raw_xy(0.0, source_top))
            })
            .unwrap()
            .y;
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!("POLYGON((-1 0,0 0,0 {top},-1 {top},-1 0))")),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON((0 0,1 0,1 {source_top},0 {source_top},0 0))"
                    )),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let vertical = |group: &CoverageGroup| {
            group
                .geometry
                .interfaces
                .iter()
                .find(|interface| {
                    [0.0, 1.0].into_iter().all(|parameter| {
                        group
                            .sample_geometry(interface.span, &ExactRational::from_f64(parameter))
                            .unwrap()[0]
                            == ExactRational::zero()
                    })
                })
                .unwrap()
                .span
        };
        let carrier_span = vertical(carrier);
        let foreign_span = vertical(foreign);
        let OriginalSource::Planar(complex) = &foreign.source else {
            unreachable!();
        };
        let (root, mut parameters) = complex
            .source_intervals(u32::try_from(foreign_span).unwrap().wrapping_mul(2))
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let carrier_start = carrier
            .sample_geometry(carrier_span, &ExactRational::zero())
            .unwrap();
        // Source ranges are ordered bounds, not a directed native-span clock.
        // Orient the original root itself against the independent carrier.
        let RootSourceData::PlanarEdge(edge) = foreign.source.catalog().source_root(root).unwrap()
        else {
            unreachable!();
        };
        let segment = edge.map(|point| [point.x, point.y].map(ExactRational::from_f64));
        let foreign_start =
            interpolate_rational_segment(&segment, &ExactRational::from_f64(parameters[0]))
                .unwrap();
        if (carrier_start[1] == ExactRational::zero())
            != (foreign_start[1] == ExactRational::zero())
        {
            parameters.swap(0, 1);
        }
        let interval = ObservedSharedInterval {
            carriers: vec![CarrierInterval {
                span: carrier_span,
                parameters: [ExactRational::zero(), ExactRational::one()],
            }],
            foreign: vec![OriginalRootInterval {
                root,
                parameters: parameters.map(ExactRational::from_f64),
            }],
            foreign_native: Vec::new(),
        };
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                let affine = coordinates.fixed_affine_coordinates(Bounds::new_raw(
                    0.0, 0.0, 0.0, source_top,
                ))?;
                assert_eq!(affine.is_some(), fixed_affine);
                if let Some(affine) = affine {
                    let point = [ExactRational::zero(), ExactRational::from_f64(source_top)];
                    let (lower, upper) = affine.image_xy_box_exact(&point, &point)?.unwrap();
                    let literal = [ExactRational::zero(), ExactRational::from_f64(top)];
                    assert_eq!(lower == literal && upper == literal, exact_endpoint);
                    if exact_endpoint {
                        let RootSourceData::PlanarEdge(edge) =
                            foreign.source.catalog().source_root(root).unwrap()
                        else {
                            unreachable!();
                        };
                        let segment = edge.map(|point| {
                            [point.x, point.y].map(ExactRational::from_f64)
                        });
                        for (original, parameter) in interval.foreign[0]
                            .parameters
                            .iter()
                            .zip(&interval.carriers[0].parameters)
                        {
                            let source = interpolate_rational_segment(&segment, original)?;
                            let (image, _) = affine.image_xy_box_exact(&source, &source)?.unwrap();
                            assert_eq!(image, carrier.sample_geometry(carrier_span, parameter)?,
                                "the nominated directed root endpoints must independently match the carrier");
                        }
                    }
                }
                let result = qualify(interval.clone(), carrier, foreign, coordinates)?;
                if !fixed_affine || !exact_endpoint {
                    assert!(
                        matches!(result, SharedInterval::Candidate(_)),
                        "a nonlinear map or a rounded endpoint does not establish exact correspondence",
                    );
                    return Ok(());
                }
                let SharedInterval::FixedAffine(qualified) = result else {
                    panic!("the actual whole unit conversion has affine correspondence");
                };
                let sample = qualified.sample(&ExactRational::from_f64(0.5))?;
                assert_eq!(sample.carrier[0].parameter, ExactRational::from_f64(0.5));
                assert_eq!(
                    sample.foreign[0].roots[0].parameter,
                    ExactRational::from_f64(0.5),
                );
                let mut mismatch = qualified.originals().clone();
                let mut incident = mismatch.foreign[0].clone();
                incident.parameters[1] = ExactRational::from_f64(0.5);
                mismatch.foreign.push(incident);
                assert!(matches!(
                    qualify(mismatch, carrier, foreign, coordinates)?,
                    SharedInterval::Candidate(_),
                ));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn actual_raw_mercator_parallel_retains_whole_original_affine_intervals() {
        use super::super::comparison::PairNative;
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        use crate::geometry::Shape;
        use crate::geometry::types::SurfaceSide;

        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let endpoints =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let [left, right] = endpoints
            .with_request(|coordinates| -> Result<_> {
                Ok([
                    coordinates.map_sample_xy(Point::new_raw_xy(0.0, 10.0))?,
                    coordinates.map_sample_xy(Point::new_raw_xy(10.0, 10.0))?,
                ])
            })
            .unwrap();
        let Shape::Polygon(chart_polygon) =
            crate::io::parse_wkt("POLYGON((10 10,0 10,0 20,10 20,10 10))").unwrap()
        else {
            unreachable!("the fixture is a polygon");
        };
        // The authored edge runs right-to-left. Its bounded rectangle lies on
        // the right; preserving that traversal is the independent Root-clock
        // counterexample below.
        let chart_polygon = chart_polygon
            .with_surface_sides(vec![SurfaceSide::Right])
            .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({} 0,{} 0,{} {},{} {},{} 0))",
                        left.x, right.x, right.x, right.y, left.x, left.y, left.x,
                    )),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: ArrayRows::admit(
                        Arc::new(GeometryArrayStorage::Mixed(vec![Shape::Polygon(
                            chart_polygon,
                        )])),
                        None,
                        StorageLayout::LogicalRows,
                    )
                    .unwrap(),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let super::super::admission::DirectedComparison::Cartesian(projection) =
            super::super::admission::DirectedComparison::for_carrier(
                foreign,
                carrier,
                &captured.runtime,
            )
            .unwrap()
        else {
            panic!("a planar carrier uses Cartesian comparison");
        };
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        let intervals = projection
            .with_pair(carrier, &mut work, |proposal, coordinates, _| {
                assert!(coordinates.is_raw_web_mercator_forward());
                let PairNative::Observed { shared, .. } = proposal.native else {
                    panic!("the parallel must reach an actual joint drawing");
                };
                assert!(!shared.is_empty());
                let mut intervals = Vec::new();
                for item in shared {
                    let SharedInterval::MercatorParallel(interval) = item else {
                        panic!("a parallel fragment is missing its independently anchored law");
                    };
                    let originals = interval.originals();
                    assert_eq!(originals.foreign.len(), 1);
                    let root = &originals.foreign[0];
                    let RootSourceData::ChartEdge { points, .. } =
                        foreign.source.catalog().source_root(root.root).unwrap()
                    else {
                        panic!("parallel must retain its original Chart root");
                    };
                    assert_eq!(points.map(|p| [p.x, p.y]), [[10.0, 10.0], [0.0, 10.0]]);
                    let line = points.map(|p| [p.x, p.y].map(ExactRational::from_f64));
                    let [a, b] = &root.parameters;
                    assert!(
                        a.try_cmp(b)?.is_gt(),
                        "carrier traverses opposite the authored root"
                    );
                    for (index, parameter) in root.parameters.iter().enumerate() {
                        let [lon, lat] = interpolate_rational_segment(&line, parameter)?;
                        let mapped = coordinates
                            .map_sample_xy(Point::new_raw_xy(lon.round()?, lat.round()?))?;
                        for use_ in &originals.carriers {
                            let peer =
                                carrier.sample_geometry(use_.span, &use_.parameters[index])?;
                            assert_eq!(peer, [mapped.x, mapped.y].map(ExactRational::from_f64));
                        }
                    }
                    let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                    let event = interval.sample(&third)?;
                    let retained = RetainedSharedInterval::MercatorParallel(interval.clone());
                    let OriginalGeometryLocation::NativeSpan { span, parameter } =
                        &event.foreign[0].originals[0]
                    else {
                        panic!("the fragment must retain its original native span");
                    };
                    let native = &originals.foreign_native[0];
                    assert_eq!(*span, native.span);
                    assert_eq!(
                        *parameter,
                        native.parameters[0].try_add(
                            &native.parameters[1]
                                .try_subtract(&native.parameters[0])?
                                .try_product(&third)?
                        )?
                    );
                    let root_parameter = &event.foreign[0].roots[0].parameter;
                    assert_eq!(
                        *root_parameter,
                        a.try_add(&b.try_subtract(a)?.try_product(&third)?)?
                    );
                    assert_eq!(
                        retained.fraction(PairSide::Foreign, 0, root_parameter)?,
                        third
                    );
                    assert_eq!(
                        retained.fraction(PairSide::Carrier, 0, &event.carrier[0].parameter)?,
                        third
                    );
                    let mut mismatched = originals.clone();
                    mismatched.foreign[0].parameters[1] = root_parameter.clone();
                    assert!(matches!(
                        qualify_mercator_parallel(
                            mismatched,
                            carrier,
                            foreign,
                            &mut RawParallelAnchors::new(coordinates, foreign)
                        )?,
                        SharedInterval::Candidate(_)
                    ));
                    intervals.push((root.root, b.clone(), a.clone()));
                }
                Ok(std::ops::ControlFlow::Break(intervals))
            })
            .unwrap();
        let mut intervals = intervals;
        intervals.sort_unstable_by(|a, b| a.1.try_cmp(&b.1).unwrap());
        let mut next = ExactRational::zero();
        for (root, start, end) in &intervals {
            assert_eq!(*root, intervals[0].0);
            assert_eq!(*start, next, "the original root is covered exactly once");
            next = end.clone();
        }
        assert_eq!(next, ExactRational::one());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn raw_mercator_parallel_anchors_distinguish_centers_collisions_and_grid_ties() {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        use crate::geometry::tile_grid::TileGrid;

        let chart = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let plane = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&chart, plane.clone(), TransformOptions::default())
                .unwrap();
        let capture = |wkt: &str| {
            CapturedCoverage::capture(
                vec![CoverageBatch {
                    rows: rows(wkt).with_directed_regions(),
                    space: chart.clone(),
                }],
                plane.clone(),
            )
            .unwrap()
        };
        let original = capture("POLYGON((0 10,5 10,0 11,0 10))");
        let neighbor = 5.0_f64.next_up();
        let competing = capture(&format!(
            "MULTIPOLYGON(((0 10,5 10,0 11,0 10)),(({neighbor} 10,8 9,8 10,{neighbor} 10)))"
        ));
        let latitude = 30.0_f64;
        let latitude_peer = latitude.next_down();
        let isolated_latitude = capture("POLYGON((0 30,1 30,0 31,0 30))");
        let colliding_latitude = capture(&format!(
            "MULTIPOLYGON(((0 30,1 30,0 31,0 30)),((1 {latitude_peer},2 29,2 30,1 {latitude_peer})))"
        ));
        let different_x = capture(&format!(
            "MULTIPOLYGON(((0 30,1 30,0 31,0 30)),((2 {latitude_peer},3 29,3 30,2 {latitude_peer})))"
        ));
        operation
            .with_request(|coordinates| {
                let sample =
                    |longitude| coordinates.map_sample_xy(Point::new_raw_xy(longitude, 10.0));
                let [a, b] = [sample(0.0)?, sample(5.0)?];
                let competing_center = sample(neighbor)?;
                let exact = |point: Point| [point.x, point.y].map(ExactRational::from_f64);
                assert_eq!(exact(competing_center), exact(b));
                let sample_latitude = |x, y| coordinates.map_sample_xy(Point::new_raw_xy(x, y));
                let same_xy = exact(sample_latitude(1.0, latitude_peer)?);
                let equal_y = exact(sample_latitude(2.0, latitude_peer)?);
                let latitude_plane = [
                    exact(sample_latitude(0.0, latitude)?),
                    exact(sample_latitude(1.0, latitude)?),
                ];
                assert_eq!(same_xy, latitude_plane[1]);
                assert_eq!(equal_y[1], same_xy[1]);
                assert_ne!(equal_y[0], same_xy[0]);
                let latitude_source =
                    [[0.0, latitude], [1.0, latitude]].map(|p| p.map(ExactRational::from_f64));
                for (capture, accepts) in [
                    (&isolated_latitude, true),
                    (&colliding_latitude, false),
                    (&different_x, true),
                ] {
                    assert_eq!(
                        RawParallelAnchors::new(coordinates, &capture.groups[0])
                            .matches(&latitude_source, &latitude_plane)?,
                        accepts
                    );
                }
                let source = [[0.0, 10.0], [5.0, 10.0]].map(|p| p.map(ExactRational::from_f64));
                let mut target = [exact(a), exact(b)];
                assert!(
                    RawParallelAnchors::new(coordinates, &original.groups[0])
                        .matches(&source, &target)?
                );
                assert!(
                    !RawParallelAnchors::new(coordinates, &competing.groups[0])
                        .matches(&source, &target)?
                );
                target[1][0] = ExactRational::from_f64(b.x.next_up());
                assert!(
                    !RawParallelAnchors::new(coordinates, &original.groups[0])
                        .matches(&source, &target)?
                );
                target = [exact(a), exact(b)];
                target[0][1] = ExactRational::from_f64(a.y.next_up());
                target[1][1] = target[0][1].clone();
                assert!(
                    !RawParallelAnchors::new(coordinates, &original.groups[0])
                        .matches(&source, &target)?
                );

                // Interpolation still nominates independent inputs, not a common grid point.
                // Choose an actual one-cell tile whose midpoint equals the native observation.
                let n = ExactRational::from_f64(9.0);
                let longitude = ExactRational::from_f64(10.0).try_quotient(&n)?;
                let native = sample(longitude.round()?)?;
                let planar = ExactRational::from_f64(sample(10.0)?.x).try_quotient(&n)?;
                let grid = TileGrid::custom(
                    [native.x.next_down(), -1.0, native.x.next_up(), 2_000_000.0],
                    1,
                )?;
                let chart_x = grid
                    .position_exact(&ExactRational::from_f64(native.x), &exact(a)[1])?[0]
                    .clone();
                let plane_x = grid.position_exact(&planar, &exact(a)[1])?[0].clone();
                let half = ExactRational::from_f64(0.5);
                assert_eq!(chart_x, half);
                assert!(
                    plane_x.try_cmp(&half)?.is_lt(),
                    "the two actual geometric inputs nominate different pixels"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn coincident_proxy_diagonal_does_not_erase_the_original_nonlinear_gap() {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};

        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let endpoints =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let [a, b] = endpoints
            .with_request(|coordinates| -> Result<_> {
                Ok([
                    coordinates.map_sample_xy(Point::new_raw_xy(0.0, 0.0))?,
                    coordinates.map_sample_xy(Point::new_raw_xy(5.0, 5.0))?,
                ])
            })
            .unwrap();
        let interior = endpoints
            .with_request(|coordinates| coordinates.map_sample_xy(Point::new_raw_xy(2.5, 2.5)))
            .unwrap();
        // Independently establish the true curve's nonzero departure from the
        // straight proxy, without treating a working-point tolerance as proof.
        let difference = |a: f64, b: f64| {
            ExactRational::from_f64(a)
                .try_subtract(&ExactRational::from_f64(b))
                .unwrap()
        };
        let cross = difference(interior.x, a.x)
            .try_product(&difference(b.y, a.y))
            .unwrap()
            .try_subtract(
                &difference(interior.y, a.y)
                    .try_product(&difference(b.x, a.x))
                    .unwrap(),
            )
            .unwrap();
        assert_ne!(
            cross,
            ExactRational::zero(),
            "the original curve leaves the proxy"
        );
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({} {},{} {},{} {},{} {}))",
                        a.x, a.y, b.x, b.y, a.x, b.y, a.x, a.y,
                    )),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0 0,10 0,10 10,0 0))").with_directed_regions(),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let super::super::admission::DirectedComparison::Cartesian(projection) =
            super::super::admission::DirectedComparison::for_carrier(
                foreign,
                carrier,
                &captured.runtime,
            )
            .unwrap()
        else {
            panic!("a planar carrier uses Cartesian comparison");
        };
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    let intervals = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("finite Cartesian proxy diagonals need no angular subdivision");
                    };
                    assert!(
                        !drawing.shared_spans()?.is_empty(),
                        "the real proxy overlaps the carrier"
                    );
                    let SharedObservations {
                        candidates,
                        probes,
                        refinement,
                        carrier_refinement,
                    } = observe(
                        carrier,
                        foreign,
                        &prepared,
                        coordinates,
                        &intervals,
                        &drawing,
                        0,
                    )?;
                    assert!(!candidates.is_empty());
                    for candidate in &candidates {
                        assert!(matches!(
                            qualify_mercator_parallel(
                                candidate.interval.clone(),
                                carrier,
                                foreign,
                                &mut RawParallelAnchors::new(coordinates, foreign)
                            )?,
                            SharedInterval::Candidate(_)
                        ));
                    }
                    assert!(refinement.is_empty());
                    assert!(carrier_refinement.is_empty());
                    let JointBuild::Drawing(rebuilt) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        probes,
                    )?
                    else {
                        panic!("source station points do not create long arcs");
                    };
                    let outcomes = rebuilt.probe_outcomes();
                    assert!(
                        outcomes
                            .iter()
                            .any(|outcome| matches!(outcome, JointProbeOutcome::Distinct { .. }))
                    );
                    assert!(
                        candidates
                            .into_iter()
                            .all(|candidate| candidate.resolve_ports(&outcomes).is_none())
                    );
                    Ok(())
                },
            )
            .unwrap();
    }
}
