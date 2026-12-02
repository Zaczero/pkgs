//! Practical stations, ordering and curve covers in one declared source sampler.
//!
//! Incoming original locations are evaluated before numerical reparameterization.
//! Current stations carry no parallel recipe history or positioning certificate.
//! Genuine endpoint records, bank sides and recipient fields retain their owners.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use super::source_location::{
    OriginalGeometryLocation, OriginalSampleProjection, SourceSampleParameter,
};
use super::source_view::{NativeBracketRelation, NativeIntervalPosition};
use super::{RegionSource, SourceSiteSampler, SpanSampling};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::interval::Interval;
use crate::geometry::ordinates::RootCatalog as _;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::source_curve::parameter_interval;
use crate::geometry::{
    Bounds, ExactRational, OriginalSource, Point, SourceCurve, TopologyDomain, ordinates, topology,
};

pub(super) mod grid;
pub(super) mod native_axis;

/// One practical angular direction interpreted by its declared source sampler.
///
/// Source correspondence, genuine events and recipient fields stay with their
/// owners; this numerical value carries no authority or original record.
pub(in crate::geometry::space_conversion) struct AngularSourceStation {
    direction: [f64; 3],
}

impl AngularSourceStation {
    fn point_in(&self, frame: crate::geographic::GeographicFrame) -> Result<Point> {
        frame.point_from_spherical_direction(self.direction)
    }

    /// Stable chord separation, used only to select this carrier's local span.
    pub(super) fn separation(
        &self,
        frame: crate::geographic::GeographicFrame,
        point: Point,
    ) -> Result<f64> {
        let [a, b, c] = self.direction;
        let [x, y, z] = frame.spherical_direction(point)?;
        // Squaring first can erase a real short-root displacement and tie an
        // earlier span's clamped endpoint with the actual later-span location.
        Ok((a - x).hypot(b - y).hypot(c - z))
    }
}

/// A source-owned practical parameter or a stop at working resolution.
pub(in crate::geometry::space_conversion) enum SourceInterior {
    Station(SourceSampleParameter),
    AtWorkingResolution,
    /// The actual source curve or its current correspondence is unavailable.
    Unresolved,
}

/// Native input arithmetic used when selecting a useful refinement station.
pub(in crate::geometry::space_conversion) enum SourceParameterResolution {
    Exact,
    NativeScalar,
}

/// Numerical original-to-current placement, independent of field eligibility.
pub(super) enum PlacementProjection {
    Placed(SourceSampleParameter),
    Excluded,
    Unresolved,
}

/// Qualify an interior latitude wall against the named original meridian.
/// A different branch, endpoint, or absent contact is not a usable recipe.
pub(super) fn original_coordinate_circle_wall(
    source: &topology::RetainedSphericalSource,
    span: usize,
    coordinates: &[ExactRational; 2],
) -> Result<Option<topology::SphericalCarrierStation>> {
    use super::source_view::SourceCircle;
    if span >= source.span_count() {
        return Ok(None);
    }
    let contact =
        if coordinates[1].is_zero() && source.native_circle_inputs(span, &SourceCircle::Equator)? {
            // Only an exact, unique contact on this original carrier can issue a
            // literal execution site. An adjacent-coordinate bracket is not one.
            let mut cuts = native_axis::NativeAxisQuery::new(source, &[span]).contacts(
                source.sources().spherical_frame(),
                coordinates,
                &SourceCircle::Equator,
            )?;
            let Some([first, last]) = cuts.parameters.remove(&span) else {
                return Ok(None);
            };
            if !cuts.exact_coordinate || !source.compare_stations(&first, &last)?.is_eq() {
                return Ok(None);
            }
            first
        } else {
            let circle = SourceCircle::Meridian(coordinates[0].clone());
            if !source.native_circle_inputs(span, &circle)? {
                return Ok(None);
            }
            let Some(contact) = source.latitude_station(span, &coordinates[1])? else {
                return Ok(None);
            };
            contact
        };
    Ok((source
        .station_against(&contact, &ExactRational::zero())?
        .is_gt()
        && source
            .station_against(&contact, &ExactRational::one())?
            .is_lt())
    .then_some(contact))
}

/// Native contacts of one original coordinate-circle location, prepared once.
///
/// The immutable original query owns the parameters, not positioned endpoints
/// of a later drawing. Unavailable contact ancestry remains distinct from an
/// established point excluded by the current retained native intervals.
pub(super) struct AxisRootLocation<'original> {
    /// Immutable source whose native span IDs occur in the contact map.
    original: &'original OriginalSource,
    /// Exact original request whose angular meaning produced those contacts.
    address: &'original OriginalGeometryLocation,
    /// The declared ordinary coordinate-circle sheet checked by the current source.
    circle: super::source_view::SourceCircle,
    /// Same-current native uses covered by this sparse contact query.
    domain: &'original super::source_location::OriginalNativeDomain<'original>,
    /// Absent when the native owner did not establish complete usable ancestry.
    ancestry: Option<AxisPointContacts>,
}

/// One original Root interpreted before visiting its current native occurrences.
///
/// Spherical circles retain their native cut owner. Chart circles retain
/// immutable contributor ancestry and require actual input replay. Ordinary
/// spherical carriers use source-owned practical native stations; none of these
/// paths transfers field clocks.
pub(super) enum RootLocation<'original> {
    Axis(AxisRootLocation<'original>),
    /// An original Chart circle whose immutable native atoms retain contributors.
    ChartCircle {
        /// Immutable owner of the native span IDs in the replayed stations.
        original: &'original OriginalSource,
        /// Incoming Root intent; no native scalar replaces this address.
        address: &'original OriginalGeometryLocation,
        /// Declared whole-curve locus, independent of both sampler clocks.
        circle: super::source_view::SourceCircle,
        /// Forward-replayed native stations; None retains missing inverse work.
        /// An empty complete list is reserved for an out-of-domain Root request.
        stations: Option<Vec<(usize, SourceSampleParameter)>>,
    },
    Native {
        /// Immutable owner of these even native span IDs.
        original: &'original OriginalSource,
        /// Incoming geometry intent, never a recipient field request.
        address: &'original OriginalGeometryLocation,
        /// Practical native clocks, including both names of a chain junction.
        stations: Vec<(usize, SourceSampleParameter)>,
    },
}

/// Normalize an incoming Root once, before current span or singleton placement.
///
/// Request native ancestry only for spherical edge clocks; point identities and
/// Chart replay do not need that directory.
pub(super) fn root_location<'phase, C: super::source_location::OriginalGeometryProjection>(
    preparation: &'phase super::source_location::OriginalGeometryPreparation<'_, C>,
    address: &'phase OriginalGeometryLocation,
) -> Result<Option<RootLocation<'phase>>> {
    let current = preparation.source();
    let original = preparation.original();
    if let (OriginalSource::Chart(_), OriginalGeometryLocation::Root { root, parameter }) =
        (original, address)
        && !parameter.is_zero()
        && !parameter.is_one()
        && let Some(circle) = super::source_view::SourceCircle::for_root(original.catalog(), *root)?
    {
        let stations = chart_circle_stations(
            original,
            address,
            &circle,
            preparation.chart_root_spans(*root)?,
        )?;
        return Ok(Some(RootLocation::ChartCircle {
            original,
            address,
            circle,
            stations,
        }));
    }
    let (OriginalSource::Spherical(_), OriginalGeometryLocation::Root { root, .. }) =
        (original, address)
    else {
        return Ok(None);
    };
    if matches!(
        original.catalog().source_root(*root),
        Some(ordinates::RootSourceData::Point(_))
    ) {
        return Ok(None);
    }
    let domain = preparation.native_domain()?;
    if let Some(axis) = axis_root_location(current, original, address, domain)? {
        return Ok(Some(RootLocation::Axis(axis)));
    }
    let Some(roots) = domain.spherical_roots()? else {
        return Ok(None);
    };
    Ok(roots
        .native_locations(address)?
        .map(|stations| RootLocation::Native {
            original,
            address,
            stations,
        }))
}

impl RootLocation<'_> {
    const fn original(&self) -> &OriginalSource {
        match self {
            Self::Axis(location) => location.original,
            Self::ChartCircle { original, .. } | Self::Native { original, .. } => original,
        }
    }

    const fn address(&self) -> &OriginalGeometryLocation {
        match self {
            Self::Axis(location) => location.address,
            Self::ChartCircle { address, .. } | Self::Native { address, .. } => address,
        }
    }

    fn retained_by<C: RegionSource + ?Sized>(
        &self,
        source: &C,
        dart: u32,
    ) -> Result<RootRetention> {
        let stations = match self {
            Self::Axis(location) => return location.retained_by(source, dart),
            Self::ChartCircle { stations, .. } => {
                return chart_circle_retention(source, dart, stations.as_deref());
            },
            Self::Native { stations, .. } => stations,
        };
        let mut placement = None;
        let mut ambiguous = false;
        let state = source.visit_original_native_intervals(dart, |interval| {
            for (span, station) in stations {
                if interval.span() != *span {
                    continue;
                }
                let parameter = match interval.position(station.parameter())? {
                    NativeIntervalPosition::Collapsed | NativeIntervalPosition::Outside => {
                        continue;
                    },
                    NativeIntervalPosition::End(end) => end.fraction(),
                    NativeIntervalPosition::Interior => interval
                        .parameter(station.parameter())?
                        .expect("a strict interior station has a sampler fraction"),
                };
                ambiguous |= placement.as_ref().is_some_and(|old| old != &parameter);
                placement = Some(parameter);
            }
            Ok(())
        })?;
        Ok(
            if ambiguous || matches!(state, OriginalSampleProjection::Unresolved) {
                RootRetention::Unresolved
            } else if let Some(parameter) = placement {
                RootRetention::Retained(Some(parameter))
            } else {
                RootRetention::Excluded
            },
        )
    }

    /// Preserve every genuine residual node and its own native occurrence.
    #[expect(
        clippy::float_cmp,
        reason = "equality identifies a chosen binary64 geometry station, not an original record"
    )]
    pub(super) fn match_node(
        &self,
        source: &impl RegionSource,
        node: u32,
    ) -> Result<(bool, OriginalSampleProjection)> {
        let (original, address, stations) = match self {
            Self::Axis(location) => return location.match_node(source, node),
            Self::ChartCircle {
                address, stations, ..
            } => {
                return chart_circle_node(
                    source,
                    node,
                    self.original(),
                    address,
                    stations.as_deref(),
                );
            },
            Self::Native {
                original,
                address,
                stations,
            } => (original, address, stations),
        };
        let OriginalSource::Spherical(original) = original else {
            unreachable!("native spherical Root placement retains its spherical owner")
        };
        let OriginalGeometryLocation::Root {
            root,
            parameter: wanted,
        } = address
        else {
            unreachable!("native Root placement retains its original Root intent")
        };
        let mut matched = false;
        let state = source.visit_spherical_node_stations(node, original, |receipt| {
            let span = receipt.span();
            let mut candidate = false;
            for (parent, station) in stations {
                if *parent == span {
                    candidate = true;
                    matched |= original
                        .station_against(&receipt, station.parameter())?
                        .is_eq();
                }
            }
            if candidate && !matched {
                let data = original
                    .sources()
                    .source_root(*root)
                    .expect("the normalized Root belongs to this original");
                let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(data, None)?;
                let point = if let Some(semantic) = receipt.semantic_node(original) {
                    original.source_site(semantic)?
                } else {
                    original.sample_even(span, &original.nominate_station(&receipt)?)?
                };
                // Compare practical Root placement only after the receipt
                // establishes carrier membership. It does not confer fields.
                matched = curve.projection_parameter(point)? == wanted.round()?;
            }
            Ok(())
        })?;
        Ok((matched, state))
    }
}

/// Native point or scalar-bracket findings for a requested angular position.
struct AxisPointContacts {
    coordinates: [ExactRational; 2],
    /// Empty only after a complete exact-coordinate query over the current domain's native parents.
    parameters: BTreeMap<usize, [topology::SphericalCarrierStation; 2]>,
}

/// Current selection and an optional exact native-clock normalization.
enum RootRetention {
    /// Included by actual native limits, with a scalar shortcut when exact.
    Retained(Option<ExactRational>),
    /// Disjoint from every actual retained native interval.
    Excluded,
    /// Contact bracketing, ancestry or a shared clock remains unavailable.
    Unresolved,
}

/// Normalize an ordinary original circle request through its native contact owner.
///
/// The sparse edge lookup resolves native IDs only. Neither contributor
/// fractions nor query coordinates create endpoint records or field authority.
/// The varying coordinate is monotone on the declared ordinary circle, so contacts of
/// an outward native-coordinate bracket bound its native clock. A bracket
/// crossing unresolved carrier boundaries remains unavailable.
pub(super) fn axis_root_location<'original>(
    current: &impl RegionSource,
    original: &'original OriginalSource,
    address: &'original OriginalGeometryLocation,
    domain: &'original super::source_location::OriginalNativeDomain<'original>,
) -> Result<Option<AxisRootLocation<'original>>> {
    let (OriginalSource::Spherical(source), OriginalGeometryLocation::Root { root, parameter }) =
        (original, address)
    else {
        return Ok(None);
    };
    let Some(crate::geometry::ordinates::RootSourceData::SphericalEdge { frame, points }) =
        original.catalog().source_root(*root)
    else {
        return Ok(None);
    };
    let Some(circle) = super::source_view::SourceCircle::for_root(original.catalog(), *root)?
    else {
        return Ok(None);
    };
    if domain.original_for(current).is_none() {
        return Err(crate::geometry::GeometryErrorKind::message(
            "an original circle query requires the same current native domain",
        ));
    }
    let complete_domain = domain.is_complete();
    let unresolved = || AxisRootLocation {
        original,
        address,
        circle: circle.clone(),
        domain,
        ancestry: None,
    };
    // Keep the complete domain directory for node/exclusion coverage, but query
    // only immutable contributors to THIS Root on its declared circle. A wider
    // conditioning window must not turn another longitude's latitude contact
    // into unresolved correspondence for the requested meridian.
    let Some(roots) = domain.spherical_roots()? else {
        return Ok(Some(unresolved()));
    };
    let mut spans = Vec::new();
    for &span in roots.contributors(*root) {
        if !domain.uses(span).is_empty() && source.native_circle_inputs(span, &circle)? {
            spans.push(span);
        }
    }
    if spans.is_empty() {
        return Ok(Some(unresolved()));
    }
    let Some(station) = crate::geographic::NormalArc::axis_sample(*frame, points, parameter)?
    else {
        return Ok(Some(unresolved()));
    };
    let Some(coordinates) = station.native_ordinary_coordinates()? else {
        return Ok(Some(unresolved()));
    };
    if matches!(circle, super::source_view::SourceCircle::Meridian(_)) {
        // The directed original carriers were qualified above. Retain the
        // latitude wall itself rather than a native scalar enclosure: a cut
        // beside a selected window limit is not part of that limit merely
        // because their working brackets overlap.
        let mut parameters = std::collections::BTreeMap::new();
        for span in spans {
            if let Some(wall) = source.latitude_station(span, &coordinates[1])? {
                parameters.insert(span, [wall.clone(), wall]);
            }
        }
        return Ok(Some(if parameters.is_empty() && !complete_domain {
            unresolved()
        } else {
            AxisRootLocation {
                original,
                address,
                circle,
                domain,
                ancestry: Some(AxisPointContacts {
                    coordinates,
                    parameters,
                }),
            }
        }));
    }
    let query = native_axis::NativeAxisQuery::new(source, &spans);
    let contacts = query.contacts(*frame, &coordinates, &circle)?;
    Ok(Some(
        if contacts.parameters.is_empty() && (!contacts.exact_coordinate || !complete_domain) {
            unresolved()
        } else {
            AxisRootLocation {
                original,
                address,
                circle,
                domain,
                ancestry: Some(AxisPointContacts {
                    coordinates,
                    parameters: contacts.parameters,
                }),
            }
        },
    ))
}

impl AxisRootLocation<'_> {
    /// A unique exact meridian contact on this current use's original carrier.
    /// Neither a non-meridian bracket nor a Root fraction is a native station.
    pub(super) fn meridian_contact(
        &self,
        interval: &super::source_view::OriginalNativeInterval,
    ) -> Result<Option<topology::SphericalCarrierStation>> {
        let OriginalSource::Spherical(source) = self.original else {
            return Ok(None);
        };
        if !matches!(self.circle, super::source_view::SourceCircle::Meridian(_)) {
            return Ok(None);
        }
        let Some(AxisPointContacts { parameters, .. }) = &self.ancestry else {
            return Ok(None);
        };
        let Some([first, last]) = parameters.get(&interval.span()) else {
            return Ok(None);
        };
        if !source.compare_stations(first, last)?.is_eq() {
            return Ok(None);
        }
        Ok(match interval.position_of_station(source, first)? {
            NativeIntervalPosition::End(_) | NativeIntervalPosition::Interior => {
                Some(first.clone())
            },
            NativeIntervalPosition::Outside | NativeIntervalPosition::Collapsed => None,
        })
    }

    /// Original-native parents covered by the complete sparse contact result.
    ///
    /// Bracketed contacts only nominate current uses; the interval and node
    /// matchers still decide retention and actual input equality. Unresolved
    /// contact ancestry cannot bound a correspondence walk.
    pub(super) fn contact_spans(&self) -> Option<impl Iterator<Item = usize> + '_> {
        self.ancestry
            .as_ref()
            .map(|contacts| contacts.parameters.keys().copied())
    }

    /// Query actual directed native limits, retaining closed contacts.
    fn retained_by<C: RegionSource + ?Sized>(
        &self,
        source: &C,
        dart: u32,
    ) -> Result<RootRetention> {
        let Some(AxisPointContacts {
            parameters: contacts,
            ..
        }) = &self.ancestry
        else {
            return Ok(RootRetention::Unresolved);
        };
        let OriginalSource::Spherical(original) = self.original else {
            unreachable!("axis contact ancestry belongs to the original spherical source");
        };
        let mut relation = RootRetention::Excluded;
        let state = source.visit_original_native_intervals(dart, |interval| {
            if self.domain.uses(interval.span()).is_empty() {
                relation = RootRetention::Unresolved;
                return Ok(());
            }
            if let Some(parameters) = contacts.get(&interval.span()) {
                match interval.bracket_relation(original, parameters)? {
                    NativeBracketRelation::Disjoint => {},
                    NativeBracketRelation::Partial => relation = RootRetention::Unresolved,
                    NativeBracketRelation::Contained => {
                        let local = if original
                            .compare_stations(&parameters[0], &parameters[1])?
                            .is_eq()
                        {
                            match interval.position_of_station(original, &parameters[0])? {
                                NativeIntervalPosition::End(end) => Some(end.fraction()),
                                NativeIntervalPosition::Collapsed
                                | NativeIntervalPosition::Outside
                                | NativeIntervalPosition::Interior => None,
                            }
                        } else {
                            None
                        };
                        match &relation {
                            RootRetention::Excluded => relation = RootRetention::Retained(local),
                            RootRetention::Retained(previous) if previous != &local => {
                                relation = RootRetention::Unresolved;
                            },
                            RootRetention::Retained(_) | RootRetention::Unresolved => {},
                        }
                    },
                }
            }
            Ok(())
        })?;
        Ok(if matches!(state, OriginalSampleProjection::Complete) {
            relation
        } else {
            RootRetention::Unresolved
        })
    }

    /// Match a selected singleton through native ancestry and ALL actual inputs.
    ///
    /// A native coordinate bracket cannot manufacture a point equality. Matching
    /// a derived source node creates no original endpoint or field authority.
    pub(super) fn match_node(
        &self,
        source: &impl RegionSource,
        node: u32,
    ) -> Result<(bool, OriginalSampleProjection)> {
        if !std::ptr::eq(source.source_catalog(), self.original.catalog()) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "an original circle node requires the same source",
            ));
        }
        let Some(AxisPointContacts {
            coordinates,
            parameters: contacts,
        }) = &self.ancestry
        else {
            return Ok((false, OriginalSampleProjection::Unresolved));
        };
        let OriginalSource::Spherical(original) = self.original else {
            unreachable!("axis contact ancestry belongs to the original spherical source");
        };
        let mut matched = false;
        let mut uncertain = false;
        let state = source.visit_spherical_node_stations(node, original, |station| {
            let span = station.span();
            if self.domain.uses(span).is_empty() {
                uncertain = true;
            } else if let Some([first, last]) = contacts.get(&span) {
                let first = original.compare_stations(first, &station)?;
                let last = original.compare_stations(last, &station)?;
                if first.is_eq() && last.is_eq() {
                    matched = true;
                } else if first.is_le() && last.is_ge() {
                    uncertain = true;
                }
            }
            Ok(())
        })?;
        if matched {
            let sampler = source.site_sampler(node);
            let mut observed = false;
            let traversal = super::sampling::try_visit_geometry_uses(&sampler, |leaf| {
                observed = true;
                if leaf.positioning().is_one_sided() || leaf.sample_exact_xy()? != *coordinates {
                    return Ok(ControlFlow::Break(()));
                }
                Ok(ControlFlow::Continue(()))
            })?;
            if !observed || traversal.is_break() {
                matched = false;
                uncertain = true;
            }
        }
        Ok((
            matched,
            if uncertain || matches!(state, OriginalSampleProjection::Unresolved) {
                OriginalSampleProjection::Unresolved
            } else {
                OriginalSampleProjection::Complete
            },
        ))
    }
}

pub(super) fn angular_source_station<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    parameter: &SourceSampleParameter,
) -> Result<Option<AngularSourceStation>> {
    let frame = match source.source_catalog().domain {
        TopologyDomain::Spherical(frame) | TopologyDomain::Chart(frame) => frame,
        TopologyDomain::Cartesian => return Ok(None),
    };
    if matches!(sampling, SpanSampling::Guard) {
        return Ok(None);
    }
    let reversed = (dart & 1 != 0)
        .then(|| reverse_parameter(parameter, sampling))
        .transpose()?;
    let point = source
        .parameter_sampler(
            (dart / 2) as usize,
            sampling,
            reversed.as_ref().unwrap_or(parameter),
        )
        .sample_xy()?;
    Ok(Some(AngularSourceStation {
        direction: frame.spherical_direction(point)?,
    }))
}

/// Locate a shared geometric station without copying either sampler's fraction.
pub(super) fn locate_angular_source_station<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
    anchor: &AngularSourceStation,
) -> Result<SourceInterior> {
    let frame = match source.source_catalog().domain {
        TopologyDomain::Spherical(frame) | TopologyDomain::Chart(frame) => frame,
        TopologyDomain::Cartesian => return Ok(SourceInterior::Unresolved),
    };
    let point = anchor.point_in(frame)?;
    let value = project(source, dart, sampling, &[
        ExactRational::from_f64(point.x),
        ExactRational::from_f64(point.y),
    ])?;
    let lower = minimum(&[limits[0].parameter(), limits[1].parameter()])?;
    let upper = maximum(&[limits[0].parameter(), limits[1].parameter()])?;
    if value.try_cmp(&lower)?.is_ge() && value.try_cmp(&upper)?.is_le() {
        Ok(SourceInterior::Station(SourceSampleParameter::numerical(
            value,
        )))
    } else {
        // This numerical location supplies no progress inside the retained range.
        Ok(SourceInterior::AtWorkingResolution)
    }
}

/// Convert a position to the declared current sampler at its source owner.
pub(super) fn project<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    point: &[ExactRational; 2],
) -> Result<ExactRational> {
    match sampling {
        SpanSampling::Native | SpanSampling::Guard => source.project_native_exact(dart, point),
        SpanSampling::Original(root) => {
            let data = source.source_catalog().source_root(root).ok_or_else(|| {
                crate::geometry::GeometryErrorKind::message("source station has no original curve")
            })?;
            let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(data, None)?;
            if matches!(source.source_catalog().domain, TopologyDomain::Cartesian)
                && let ordinates::RootSourceData::PlanarEdge(points) = data
            {
                return project_rational_segment(
                    &points.map(|point| [point.x, point.y].map(ExactRational::from_f64)),
                    point,
                );
            }
            if let Some(ends) = curve.ordinary_chart_ends()? {
                let fraction = project_rational_segment(&ends, point)?;
                if interpolate_rational_segment(&ends, &fraction)? == *point {
                    return Ok(fraction);
                }
            }
            Ok(ExactRational::from_f64(curve.projection_parameter(
                Point::new_raw_xy(point[0].round()?, point[1].round()?),
            )?))
        },
    }
}

/// Normalize an original address after checking its genuine retained restriction.
pub(super) fn place<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    address: &OriginalGeometryLocation,
    root_location: Option<&RootLocation<'_>>,
) -> Result<PlacementProjection> {
    if let Some(location) = root_location
        && (!std::ptr::eq(source.source_catalog(), location.original().catalog())
            || address != location.address())
    {
        return Err(crate::geometry::GeometryErrorKind::message(
            "an original placement requires the same source and original request",
        ));
    }
    let retained = if let Some(location) = root_location
        && match location {
            RootLocation::Axis(axis) => {
                source.native_circle_inputs((dart / 2) as usize, &axis.circle)?
            },
            RootLocation::ChartCircle { circle, .. } => {
                source.native_circle_inputs((dart / 2) as usize, circle)?
            },
            RootLocation::Native { .. } => true,
        } {
        match location.retained_by(source, dart)? {
            RootRetention::Excluded => return Ok(PlacementProjection::Excluded),
            RootRetention::Unresolved => return Ok(PlacementProjection::Unresolved),
            RootRetention::Retained(Some(parameter))
                if matches!(sampling, SpanSampling::Native) =>
            {
                return Ok(PlacementProjection::Placed(
                    SourceSampleParameter::numerical(parameter),
                ));
            },
            RootRetention::Retained(_) => true,
        }
    } else {
        false
    };
    let within = retained
        || match address {
            OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                return Ok(PlacementProjection::Unresolved);
            },
            OriginalGeometryLocation::Root { root, parameter } => {
                if !matches!(sampling, SpanSampling::Original(current) if current == *root) {
                    // Independent field eligibility cannot locate an angular
                    // Root in a native clock. Its source relation remains owed.
                    return Ok(PlacementProjection::Unresolved);
                }
                let limits = source
                    .span_endpoint_parameter(dart, false, *root)?
                    .zip(source.span_endpoint_parameter(dart, true, *root)?);
                let (first, last) = if let Some(limits) = limits {
                    limits
                } else if let Some(forward) = whole_root_direction(source, dart, *root)? {
                    if forward {
                        (ExactRational::zero(), ExactRational::one())
                    } else {
                        (ExactRational::one(), ExactRational::zero())
                    }
                } else {
                    return Ok(PlacementProjection::Unresolved);
                };
                let lower = minimum(&[&first, &last])?;
                let upper = maximum(&[&first, &last])?;
                parameter.try_cmp(&lower)?.is_ge() && parameter.try_cmp(&upper)?.is_le()
            },
            OriginalGeometryLocation::NativeSpan { span, parameter } => {
                let mut found = false;
                let state = source.visit_original_native_intervals(dart, |interval| {
                    if interval.span() == *span {
                        found |= matches!(
                            interval.position(parameter)?,
                            NativeIntervalPosition::End(_) | NativeIntervalPosition::Interior
                        );
                    }
                    Ok(())
                })?;
                if !matches!(
                    state,
                    super::source_location::OriginalSampleProjection::Complete
                ) {
                    return Ok(PlacementProjection::Unresolved);
                }
                found
            },
        };
    if !within {
        return Ok(PlacementProjection::Excluded);
    }
    if let (SpanSampling::Original(current), OriginalGeometryLocation::Root { root, parameter }) =
        (sampling, address)
        && current == *root
    {
        return Ok(PlacementProjection::Placed(
            SourceSampleParameter::numerical(parameter.clone()),
        ));
    }
    if matches!(root_location, Some(RootLocation::ChartCircle { .. })) {
        return replay_chart_station(source, dart, sampling, address);
    }
    let point = super::source_view::original_point_near_span(
        source,
        dart,
        source.original_geometry(address)?,
    )?;
    let parameter = project(source, dart, sampling, &point)?;
    let recipe = if retained
        && matches!(sampling, SpanSampling::Native)
        && let Some(RootLocation::Axis(axis)) = root_location
        && source.unchanged_spherical_source().is_some()
        && matches!(&axis.circle, super::source_view::SourceCircle::Meridian(_))
        && axis.ancestry.is_some()
        && parameter.try_cmp(&ExactRational::zero())?.is_gt()
        && parameter.try_cmp(&ExactRational::one())?.is_lt()
    {
        SourceSampleParameter::axis_contact((dart / 2) as usize, parameter, point)
    } else {
        SourceSampleParameter::numerical(parameter)
    };
    Ok(PlacementProjection::Placed(recipe))
}

/// Normalize a Chart-circle Root against every immutable contributing native atom.
///
/// Contributor IDs and the ordinary curve law establish the candidate family.
/// Complete forward enclosures exclude other atoms; a failed numerical inverse
/// never does. Every remaining candidate must replay the requested input through
/// its actual native evaluator. Field fractions are not read as geometry clocks.
fn chart_circle_stations(
    original: &OriginalSource,
    address: &OriginalGeometryLocation,
    circle: &super::source_view::SourceCircle,
    contributors: Option<&[usize]>,
) -> Result<Option<Vec<(usize, SourceSampleParameter)>>> {
    let OriginalSource::Chart(original) = original else {
        return Ok(None);
    };
    let OriginalGeometryLocation::Root { root, parameter } = address else {
        unreachable!("a Chart-circle location retains its Root");
    };
    if parameter.try_cmp(&ExactRational::zero())?.is_lt()
        || parameter.try_cmp(&ExactRational::one())?.is_gt()
    {
        return Ok(Some(Vec::new()));
    }
    let point = original.original_geometry(address)?;
    let limits = [ExactRational::zero(), ExactRational::one()];
    let mut stations = Vec::new();
    let mut unresolved = false;
    let count = if contributors.is_none() {
        original.span_count()
    } else {
        0
    };
    let candidates = contributors.into_iter().flatten().copied().chain(0..count);
    for span in candidates {
        #[cfg(test)]
        super::source_location::ProjectionWork::record(|work| &mut work.chart_candidates);
        let dart = u32::try_from(span)
            .map_err(|_| crate::error::ResourceError::SizeOverflow)?
            .checked_mul(2)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        if contributors.is_none()
            && !original
                .source_intervals(dart)?
                .iter()
                .any(|(candidate, _)| *candidate == *root)
        {
            continue;
        }
        if !original.native_circle_inputs(span, circle)? {
            unresolved = true;
            continue;
        }
        // This is the same native Chart curve body as sample_native, including
        // its retained branch and scalar evaluation, not a line through an image.
        let curve = SourceCurve::<crate::crs::GeodesicMetric>::new(
            original.conversion_span_points(dart)?,
            crate::geometry::SourceArcContext::new(TopologyDomain::Chart(original.frame()), None),
        )?;
        let Some(covers) = curve.coordinate_bounds(limits.each_ref())? else {
            unresolved = true;
            continue;
        };
        let mut candidate = false;
        for cover in covers {
            let lower = [cover.minx(), cover.miny()].map(ExactRational::from_f64);
            let upper = [cover.maxx(), cover.maxy()].map(ExactRational::from_f64);
            candidate |= !point[0].try_cmp(&lower[0])?.is_lt()
                && !point[0].try_cmp(&upper[0])?.is_gt()
                && !point[1].try_cmp(&lower[1])?.is_lt()
                && !point[1].try_cmp(&upper[1])?.is_gt();
        }
        if !candidate {
            continue;
        }
        let parameter = SourceSampleParameter::numerical(project(
            original.as_ref(),
            dart,
            SpanSampling::Native,
            &point,
        )?);
        let value = parameter.parameter();
        if value.try_cmp(&limits[0])?.is_lt() || value.try_cmp(&limits[1])?.is_gt() {
            unresolved = true;
            continue;
        }
        if value.is_zero() || value.is_one() {
            let node = original.span_endpoint(span, value.is_one());
            if original
                .original_endpoints(node, *root)?
                .into_iter()
                .any(|end| end)
            {
                unresolved = true;
                continue;
            }
        }
        if native_inputs_replay(
            &original.parameter_sampler(span, SpanSampling::Native, &parameter),
            &point,
        )? {
            stations.push((span, parameter));
        } else {
            unresolved = true;
        }
    }
    Ok((!unresolved && !stations.is_empty()).then_some(stations))
}

/// Retain unchanged native atoms, without promoting a restriction's clock map.
fn chart_circle_retention<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    stations: Option<&[(usize, SourceSampleParameter)]>,
) -> Result<RootRetention> {
    let Some(stations) = stations else {
        return Ok(RootRetention::Unresolved);
    };
    let mut retained = false;
    let mut restricted = false;
    let state = source.visit_original_native_intervals(dart, |interval| {
        if stations.iter().any(|(span, _)| *span == interval.span()) {
            let [first, last] = interval.directed();
            if first.is_zero() && last.is_one() || first.is_one() && last.is_zero() {
                retained = true;
            } else {
                restricted = true;
            }
        }
        Ok(())
    })?;
    Ok(
        if restricted || matches!(state, OriginalSampleProjection::Unresolved) {
            RootRetention::Unresolved
        } else if retained {
            RootRetention::Retained(None)
        } else {
            RootRetention::Excluded
        },
    )
}

/// A genuine native-atom junction may represent an interior Root station.
fn chart_circle_node(
    source: &impl RegionSource,
    node: u32,
    original: &OriginalSource,
    address: &OriginalGeometryLocation,
    stations: Option<&[(usize, SourceSampleParameter)]>,
) -> Result<(bool, OriginalSampleProjection)> {
    let Some(stations) = stations else {
        return Ok((false, OriginalSampleProjection::Unresolved));
    };
    if stations.is_empty() {
        return Ok((false, OriginalSampleProjection::Complete));
    }
    let OriginalGeometryLocation::Root { root, .. } = address else {
        unreachable!("a Chart-circle location retains its Root");
    };
    if source
        .original_endpoints(node, *root)?
        .into_iter()
        .any(|end| end)
    {
        // An interior Root floor cannot acquire an original endpoint's Event.
        return Ok((false, OriginalSampleProjection::Complete));
    }
    let mut retained = false;
    let mut candidate = false;
    let point = source.original_geometry(address)?;
    let state = source.visit_node_native_parameters(node, |span, parameter| {
        for (parent, station) in stations {
            if *parent != span {
                continue;
            }
            candidate = true;
            if station.parameter() == &parameter {
                retained = true;
            } else {
                let OriginalSource::Chart(original) = original else {
                    unreachable!("the Chart-circle location retains its Chart owner");
                };
                let recipe = SourceSampleParameter::numerical(parameter.clone());
                retained |= native_inputs_replay(
                    &original.parameter_sampler(span, SpanSampling::Native, &recipe),
                    &point,
                )?;
            }
        }
        Ok(())
    })?;
    if matches!(state, OriginalSampleProjection::Unresolved) {
        return Ok((false, OriginalSampleProjection::Unresolved));
    }
    if !candidate {
        return Ok((false, OriginalSampleProjection::Complete));
    }
    match native_input_relation(&source.site_sampler(node), &point)? {
        NativeInputRelation::Different if !retained => {
            Ok((false, OriginalSampleProjection::Complete))
        },
        NativeInputRelation::Same if retained => Ok((true, OriginalSampleProjection::Complete)),
        NativeInputRelation::Same
        | NativeInputRelation::Different
        | NativeInputRelation::Unresolved => Ok((false, OriginalSampleProjection::Unresolved)),
    }
}

/// Exact current input identity, known difference, or unresolved peer/positioning.
enum NativeInputRelation {
    Same,
    Different,
    Unresolved,
}

/// Compare every actual input without conflating a peer mismatch with exclusion.
fn native_input_relation(
    sampler: &(impl SourceSiteSampler + ?Sized),
    point: &[ExactRational; 2],
) -> Result<NativeInputRelation> {
    let mut same = false;
    let mut different = false;
    let traversal = super::sampling::try_visit_geometry_uses(sampler, |leaf| {
        if leaf.positioning().is_one_sided() {
            return Ok(ControlFlow::Break(()));
        }
        if &leaf.sample_exact_xy()? == point {
            same = true;
        } else {
            different = true;
        }
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(if traversal.is_break() || same == different {
        NativeInputRelation::Unresolved
    } else if same {
        NativeInputRelation::Same
    } else {
        NativeInputRelation::Different
    })
}

/// Every actual native input must reproduce the nominated immutable input.
fn native_inputs_replay(
    sampler: &(impl SourceSiteSampler + ?Sized),
    point: &[ExactRational; 2],
) -> Result<bool> {
    Ok(matches!(
        native_input_relation(sampler, point)?,
        NativeInputRelation::Same
    ))
}

/// Place a proved wall contact in the current spherical root's angular clock.
/// The exact root sample and every current observation must replay the literal;
/// a nearby ray nominee or one-sided input cannot issue this recipe.
pub(super) fn replay_meridian_root_station(
    source: &impl RegionSource,
    dart: u32,
    root: ordinates::RootId,
    point: &[ExactRational; 2],
) -> Result<Option<SourceSampleParameter>> {
    use crate::geometry::ordinates::RootSourceData;
    let Some(RootSourceData::SphericalEdge { points, .. }) =
        source.source_catalog().source_root(root)
    else {
        return Ok(None);
    };
    if !matches!(
        super::source_view::SourceCircle::for_root(source.source_catalog(), root)?,
        Some(super::source_view::SourceCircle::Meridian(_))
    ) {
        return Ok(None);
    }
    let [first, last] = points.map(|point| ExactRational::from_f64(point.y));
    let width = last.try_subtract(&first)?;
    if width.is_zero() {
        return Ok(None);
    }
    let at = point[1].try_subtract(&first)?.try_quotient(&width)?;
    let Some((start, end)) = source
        .span_endpoint_parameter(dart, false, root)?
        .zip(source.span_endpoint_parameter(dart, true, root)?)
    else {
        return Ok(None);
    };
    let toward_start = at.try_cmp(&start)?;
    let toward_end = at.try_cmp(&end)?;
    if toward_start.is_eq() || toward_end.is_eq() || toward_start == toward_end {
        return Ok(None);
    }
    let recipe = SourceSampleParameter::numerical(at);
    let replayed = {
        let sampler =
            source.parameter_sampler((dart / 2) as usize, SpanSampling::Original(root), &recipe);
        native_inputs_replay(&sampler, point)?
    };
    Ok(replayed.then_some(recipe))
}

/// Replay an already retained Chart-circle request through its actual evaluator.
///
/// Native contributor ancestry and the circle law establish the candidate use.
/// Projection merely nominates a scalar station; replay must reproduce the
/// requested source input on every actual leaf. A scalar endpoint floor,
/// one-sided position or unprovided use supplies no inverse correspondence.
fn replay_chart_station<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    address: &OriginalGeometryLocation,
) -> Result<PlacementProjection> {
    let point = super::source_view::original_point_near_span(
        source,
        dart,
        source.original_geometry(address)?,
    )?;
    let parameter = project(source, dart, sampling, &point)?;
    if parameter.try_cmp(&ExactRational::zero())?.is_le()
        || parameter.try_cmp(&ExactRational::one())?.is_ge()
    {
        return Ok(PlacementProjection::Unresolved);
    }
    let parameter = SourceSampleParameter::numerical(parameter);
    // parameter_sampler uses the even current span's traversal.
    let reversed = (dart & 1 != 0)
        .then(|| reverse_parameter(&parameter, sampling))
        .transpose()?;
    let replayed = {
        let sampler = source.parameter_sampler(
            (dart / 2) as usize,
            sampling,
            reversed.as_ref().unwrap_or(&parameter),
        );
        native_inputs_replay(&sampler, &point)?
    };
    Ok(if replayed {
        PlacementProjection::Placed(parameter)
    } else {
        PlacementProjection::Unresolved
    })
}

/// Direction from genuine original endpoints, not a numerical zero/one label.
pub(super) fn whole_root_direction<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    root: ordinates::RootId,
) -> Result<Option<bool>> {
    let nodes = source.dart_nodes(dart);
    let first = source.original_endpoints(nodes[0], root)?;
    let last = source.original_endpoints(nodes[1], root)?;
    Ok(if first[0] && last[1] {
        Some(true)
    } else if first[1] && last[0] {
        Some(false)
    } else {
        None
    })
}

/// Bound the complete declared curve interval, then include actual endpoint uses.
pub(super) fn coordinate_cover<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
) -> Result<Option<Bounds>> {
    let parameters = [limits[0].parameter(), limits[1].parameter()];
    let mut result = None;
    match sampling {
        SpanSampling::Original(root) => {
            let Some(data) = source.source_catalog().source_root(root) else {
                return Ok(None);
            };
            let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(data, None)?;
            let Some(covers) = curve.coordinate_bounds(parameters)? else {
                return Ok(None);
            };
            for cover in covers {
                if !include_current_cover(source, dart, &mut result, cover)? {
                    return Ok(None);
                }
            }
        },
        SpanSampling::Native
            if matches!(source.source_catalog().domain, TopologyDomain::Spherical(_)) =>
        {
            let TopologyDomain::Spherical(frame) = source.source_catalog().domain else {
                unreachable!()
            };
            let mut complete = true;
            let mut any = false;
            let state = source.visit_original_native_intervals(dart, |interval| {
                any = true;
                let range = [interval.at(parameters[0])?, interval.at(parameters[1])?];
                let bounds = parameter_interval([&range[0], &range[1]])?;
                let covers = if let Some(original) = interval
                    .spherical_source()
                    .or_else(|| source.unchanged_spherical_source())
                {
                    original.sampler_cover(interval.span(), bounds)?
                } else if let Some(rays) = source.original_native_rays(interval.span()) {
                    let point =
                        source.original_geometry(&OriginalGeometryLocation::NativeSpan {
                            span: interval.span(),
                            parameter: range[0].try_midpoint(&range[1])?,
                        })?;
                    crate::geographic::native_ray_coordinate_cover(
                        frame,
                        rays,
                        bounds,
                        Point::new_raw_xy(point[0].round()?, point[1].round()?),
                    )?
                } else {
                    None
                };
                let Some(covers) = covers else {
                    complete = false;
                    return Ok(());
                };
                for cover in covers {
                    if source.unchanged_spherical_source().is_some() {
                        // This exact owner decodes native ray interiors in the
                        // principal frame. Its cap already has BOTH seam sides;
                        // lifting a loose side near one endpoint invents a
                        // different sampler sheet. Literal endpoint inputs are
                        // included independently below.
                        include(&mut result, cover);
                    } else {
                        complete &= include_current_cover(source, dart, &mut result, cover)?;
                    }
                }
                Ok(())
            })?;
            if !any {
                result =
                    source.source_exact_interval_coordinate_cover(dart, sampling, parameters)?;
            } else if !complete
                || !matches!(
                    state,
                    super::source_location::OriginalSampleProjection::Complete
                )
            {
                return Ok(None);
            }
        },
        SpanSampling::Native | SpanSampling::Guard => {
            result = source.source_exact_interval_coordinate_cover(dart, sampling, parameters)?;
        },
    }
    let Some(_) = result else { return Ok(None) };
    endpoint_cover(source, dart, sampling, limits, result)
}

pub(super) fn endpoint_cover<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
    mut result: Option<Bounds>,
) -> Result<Option<Bounds>> {
    for parameter in limits {
        let reversed = (dart & 1 != 0)
            .then(|| reverse_parameter(parameter, sampling))
            .transpose()?;
        let sampler = source.parameter_sampler(
            (dart / 2) as usize,
            sampling,
            reversed.as_ref().unwrap_or(parameter),
        );
        // An Event names the actual shared node. Its span leaves keep their
        // own clocks, while the node still owes every incident approach.
        if parameter.event().is_some() && !include_positioning_cover(&sampler, &mut result)? {
            return Ok(None);
        }
        let mut complete = true;
        super::sampling::try_for_each_geometry_use(&sampler, |input| {
            let point = input.sample_exact_xy()?;
            let x = point[0].outward_bounds()?;
            let y = point[1].outward_bounds()?;
            include(&mut result, Bounds::new_raw(x.0, y.0, x.1, y.1));
            complete &= include_positioning_cover(input, &mut result)?;
            Ok(())
        })?;
        if !complete {
            return Ok(None);
        }
    }
    Ok(result)
}

/// Include an actual positioning obligation without turning absence into a point.
fn include_positioning_cover(
    sampler: &dyn SourceSiteSampler,
    result: &mut Option<Bounds>,
) -> Result<bool> {
    let Some(positioning) = sampler.positioning().enclosure() else {
        return Ok(true);
    };
    let Some(bounds) = positioning.source_bounds()? else {
        return Ok(false);
    };
    include(
        result,
        Bounds::new_raw(
            bounds.lower[0].outward_bounds()?.0,
            bounds.lower[1].outward_bounds()?.0,
            bounds.upper[0].outward_bounds()?.1,
            bounds.upper[1].outward_bounds()?.1,
        ),
    );
    Ok(true)
}

pub(super) fn reverse_parameter(
    parameter: &SourceSampleParameter,
    sampling: SpanSampling,
) -> Result<SourceSampleParameter> {
    let value = match sampling {
        SpanSampling::Native | SpanSampling::Guard => {
            ExactRational::one().try_subtract(parameter.parameter())?
        },
        SpanSampling::Original(_) => parameter.parameter().clone(),
    };
    Ok(parameter.reversed(value))
}

/// Lift a complete longitude cover through the current source sheet.
pub(super) fn include_current_cover<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    result: &mut Option<Bounds>,
    bounds: Bounds,
) -> Result<bool> {
    if matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
        include(result, bounds);
        return Ok(true);
    }
    let nodes = source.dart_nodes(dart);
    let origin = source.source_exact_site(nodes[0])?;
    include_anchored_cover(source.source_catalog().domain, &origin, result, bounds)
}

/// Enclose the same nearest-sheet law used by an actual source input.
pub(super) fn include_anchored_cover(
    domain: TopologyDomain,
    origin: &[ExactRational; 2],
    result: &mut Option<Bounds>,
    bounds: Bounds,
) -> Result<bool> {
    let frame = match domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => {
            include(result, bounds);
            return Ok(true);
        },
    };
    if matches!(domain, TopologyDomain::Spherical(_))
        && frame.longitude().unit().recognized_period().is_none()
    {
        include(result, bounds);
        return Ok(true);
    }
    include_periodic_cover(frame, origin, result, bounds)
}

/// Bound a declared working longitude lift about its actual sampler anchor.
/// The working period does not establish incidence on held-factor axes.
pub(super) fn include_periodic_cover(
    frame: crate::geographic::GeographicFrame,
    origin: &[ExactRational; 2],
    result: &mut Option<Bounds>,
    bounds: Bounds,
) -> Result<bool> {
    let first = super::source_view::original_point_near_anchor(frame, origin, [
        ExactRational::from_f64(bounds.minx()),
        ExactRational::from_f64(bounds.miny()),
    ])?;
    let last = super::source_view::original_point_near_anchor(frame, origin, [
        ExactRational::from_f64(bounds.maxx()),
        ExactRational::from_f64(bounds.maxy()),
    ])?;
    let a = first[0].outward_bounds()?;
    let b = last[0].outward_bounds()?;
    if Interval::exact(bounds.maxx())
        .sub(Interval::exact(bounds.minx()))
        .upper()
        < frame.longitude().period()
        && first[0].try_cmp(&last[0])?.is_le()
    {
        include(
            result,
            Bounds::new_raw(a.0, bounds.miny(), b.1, bounds.maxy()),
        );
    } else {
        // A nearest-sheet discontinuity needs the complete two-sided cover.
        let half = ExactRational::from_f64(frame.longitude().half_period());
        let lower = origin[0].try_subtract(&half)?.outward_bounds()?.0;
        let upper = origin[0].try_add(&half)?.outward_bounds()?.1;
        include(
            result,
            Bounds::new_raw(lower, bounds.miny(), upper, bounds.maxy()),
        );
    }
    Ok(true)
}

const fn include(result: &mut Option<Bounds>, bounds: Bounds) {
    if let Some(result) = result {
        result.include_bounds(bounds);
    } else {
        *result = Some(bounds);
    }
}

fn minimum(values: &[&ExactRational]) -> Result<ExactRational> {
    extreme(values, std::cmp::Ordering::Less)
}

fn maximum(values: &[&ExactRational]) -> Result<ExactRational> {
    extreme(values, std::cmp::Ordering::Greater)
}

/// Keep the first exact extremum in a nonempty coordinate-bound set.
fn extreme(values: &[&ExactRational], preferred: std::cmp::Ordering) -> Result<ExactRational> {
    let (&first, rest) = values
        .split_first()
        .expect("coordinate bounds have endpoints");
    let mut result = first;
    for &value in rest {
        if value.try_cmp(result)? == preferred {
            result = value;
        }
    }
    Ok(result.clone())
}

/// Refine in the declared sampler, stopping when its native scalar cannot advance.
pub(super) fn station<C: RegionSource + ?Sized>(
    source: &C,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
    fraction: &ExactRational,
) -> Result<SourceInterior> {
    if fraction.is_zero() {
        return Ok(SourceInterior::Station(limits[0].clone()));
    }
    if fraction.is_one() {
        return Ok(SourceInterior::Station(limits[1].clone()));
    }
    if fraction.try_cmp(&ExactRational::zero())?.is_lt()
        || fraction.try_cmp(&ExactRational::one())?.is_gt()
    {
        return Err(crate::geometry::GeometryErrorKind::message(
            "source refinement fraction is outside [0, 1]",
        ));
    }
    let a = limits[0].parameter();
    let b = limits[1].parameter();
    let value = a.try_add(&b.try_subtract(a)?.try_product(fraction)?)?;
    if a == b {
        return Ok(SourceInterior::AtWorkingResolution);
    }
    if matches!(
        source.source_parameter_resolution(dart, sampling),
        SourceParameterResolution::Exact
    ) {
        return Ok(SourceInterior::Station(SourceSampleParameter::numerical(
            value,
        )));
    }
    let lower = a.round()?.min(b.round()?);
    let upper = a.round()?.max(b.round()?);
    let middle = value.round()?.clamp(lower, upper);
    let chosen = if middle > lower && middle < upper {
        middle
    } else if lower.next_up() < upper {
        lower.next_up()
    } else {
        return Ok(SourceInterior::AtWorkingResolution);
    };
    Ok(SourceInterior::Station(SourceSampleParameter::numerical(
        ExactRational::from_f64(chosen),
    )))
}

#[cfg(test)]
mod tests;
