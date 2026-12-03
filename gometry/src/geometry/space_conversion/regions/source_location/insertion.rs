//! Insert source-issued stations and surviving uses of original locations.
//!
//! Stations use the current sampler. The separate intent table retains original
//! addresses for correspondence, without making them endpoint or field receipts.

use std::cell::Cell;

use super::super::coordinates::RegionPosition as _;
use super::{
    OriginalGeometryLocation, OriginalGeometryPreparation, OriginalGeometryProjection,
    OriginalSampleProjection, ProjectedSourceLocation,
};
use crate::error::{Error, Result};
use crate::geometry::graph::try_forward_dart;
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::positioning::PositioningQuality;
use crate::geometry::space_conversion::regions::sampling::{
    GeometryCarrierKey, SourceSiteSampler as _,
};
use crate::geometry::space_conversion::regions::{
    MappedRegionState, RefinementProgress, RegionAccounts, RegionMapping, RegionSource, SpanSample,
    SpanSampling, map_site_with_geometry,
};
use crate::geometry::topology::RetainedSphericalSource;
use crate::geometry::{CoordinateAxes, OriginalSource};

impl<C, G, Accounts> MappedRegionState<'_, '_, '_, '_, C, G, Accounts>
where
    C: OriginalGeometryProjection,
    G: RegionMapping<Error = Error>,
    Accounts: RegionAccounts,
{
    /// Insert all genuine current destinations, reusing an already executed station.
    pub(in crate::geometry::space_conversion::regions) fn insert_original_geometry(
        &mut self,
        original: &OriginalSource,
        addresses: &[OriginalGeometryLocation],
    ) -> Result<RefinementProgress> {
        // Image materialization may change sampler loans below. The source
        // selection and native ancestry remain bound to this same complex.
        let preparation = OriginalGeometryPreparation::new(self.complex, original);
        let mut projected = std::collections::BTreeMap::<usize, (SpanSampling, Vec<_>)>::new();
        let mut progress = RefinementProgress {
            primitive_steps: 0,
            geometry_changed: false,
        };
        for address in addresses {
            // A destination on a lazy span nominates materialization only.
            // Reproject the original address after initialization: sample_span
            // may choose an Original clock rather than the initial Native loan.
            let (destinations, mut status) = loop {
                let mut destinations = Vec::new();
                let status = self.complex.visit_original_geometry_prepared(
                    &preparation,
                    address,
                    &mut |span| self.image.span(span).map(|image| image.sampling),
                    None,
                    &mut |location| {
                        destinations.push(location);
                        Ok(())
                    },
                )?;
                let mut materialized = false;
                for destination in &destinations {
                    if let ProjectedSourceLocation::Span { span, .. } = destination {
                        let ports = self.image.points().len();
                        if self.ensure_semantic_span(*span)? {
                            progress.geometry_changed |= self.image.points().len() != ports;
                            materialized = true;
                        }
                    }
                }
                if !materialized {
                    break (destinations, status);
                }
            };
            for destination in destinations {
                if let Some(node) = destination.current_node(self.complex) {
                    if self.image.live.binary_search(&node).is_ok() {
                        progress.primitive_steps = progress.primitive_steps.wrapping_add(
                            usize::from(self.image.original_intents.bind_node(node, address)?),
                        );
                    } else {
                        // A real source node still needs its actual mapped port.
                        status = OriginalSampleProjection::Unresolved;
                    }
                } else {
                    let ProjectedSourceLocation::Span {
                        span,
                        sampling,
                        parameter,
                    } = destination
                    else {
                        unreachable!("nodes were handled above")
                    };
                    let entry = projected
                        .entry(span)
                        .or_insert_with(|| (sampling, Vec::new()));
                    debug_assert!(entry.0 == sampling);
                    entry.1.push((parameter, address.clone()));
                }
            }
            progress.primitive_steps = progress.primitive_steps.wrapping_add(usize::from(
                self.image.original_intents.record(address, status)?,
            ));
        }
        for (span, (sampling, parameters)) in projected {
            self.insert_span_stations(
                span,
                sampling,
                parameters
                    .into_iter()
                    .map(|(parameter, address)| (parameter, Some(address))),
                &mut progress,
            )?;
        }
        Ok(progress)
    }
}

impl<C, G, Accounts> MappedRegionState<'_, '_, '_, '_, C, G, Accounts>
where
    C: RegionSource,
    G: RegionMapping<Error = Error>,
    Accounts: RegionAccounts,
{
    /// Insert a station issued for this SAME current source span and sampler.
    ///
    /// `carrier` retains the grid producer's actual input association; the
    /// station is already in the common sampler, not that input's local clock.
    /// Mapping observes every genuine input and preserves independent fields.
    /// Replacing/restricting the source retires these arguments. A different or
    /// unmaterialized sampler is rejected before mapping or spending accounts.
    pub(in crate::geometry::space_conversion::regions) fn insert_source_station(
        &mut self,
        span: usize,
        sampling: SpanSampling,
        carrier: Option<GeometryCarrierKey>,
        parameter: &super::SourceSampleParameter,
    ) -> Result<RefinementProgress> {
        if self
            .image
            .find_span(span)
            .is_none_or(|image| image.sampling != sampling)
        {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a current source station requires its unchanged materialized sampler",
            ));
        }
        let found = {
            let sampler = self.complex.parameter_sampler(span, sampling, parameter);
            super::super::sampling::try_visit_geometry_uses(&sampler, |input| {
                Ok(if input.geometry_use_identity().carrier_key() == carrier {
                    std::ops::ControlFlow::Break(())
                } else {
                    std::ops::ControlFlow::Continue(())
                })
            })?
            .is_break()
        };
        if !found {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a current source station requires its issuing input carrier",
            ));
        }
        let mut progress = RefinementProgress::default();
        self.insert_span_stations(span, sampling, [(parameter.clone(), None)], &mut progress)?;
        Ok(progress)
    }

    /// Execute one current sampler's stations with its ordinary publication policy.
    ///
    /// Original addresses are correspondence bindings only. Full recipes, not
    /// scalar labels, identify reusable stations on this span; each retained
    /// port already contains all authentic per-use coordinate observations.
    fn insert_span_stations(
        &mut self,
        span: usize,
        sampling: SpanSampling,
        parameters: impl IntoIterator<
            Item = (
                super::SourceSampleParameter,
                Option<OriginalGeometryLocation>,
            ),
        >,
        progress: &mut RefinementProgress,
    ) -> Result<()> {
        let positioning = Cell::new(PositioningQuality::default());
        let parameters = parameters.into_iter();
        let mut image = self
            .image
            .take_span(span)
            .expect("station insertion uses the materialized source span");
        debug_assert!(image.sampling == sampling);
        let forward = !image
            .samples
            .first()
            .expect("source start")
            .parameter
            .parameter()
            .try_cmp(
                image
                    .samples
                    .last()
                    .expect("source end")
                    .parameter
                    .parameter(),
            )?
            .is_gt();
        let mut stations = std::collections::HashMap::with_capacity_and_hasher(
            image.samples.len().wrapping_add(parameters.size_hint().0),
            crate::collections::collection_hash_state()?.clone(),
        );
        for sample in &image.samples {
            stations
                .entry(sample.parameter.clone())
                .or_insert(sample.port);
        }
        let charged = !matches!(sampling, SpanSampling::Guard) && self.geometry.publishes_records();
        let copies = self.paths.map_or(1, |paths| paths.copies(span));
        let dart = try_forward_dart(span)?;
        let original = self.complex.unchanged_spherical_source();
        for (parameter, address) in parameters {
            if let Some(&port) = stations.get(&parameter) {
                if let Some(address) = address {
                    progress.primitive_steps = progress.primitive_steps.wrapping_add(usize::from(
                        self.image.original_intents.bind_port(port, &address)?,
                    ));
                }
                continue;
            }
            if charged {
                self.budget.check_sample(span, copies)?;
            }
            let (point, row) = {
                let sampler = self.complex.parameter_sampler(span, sampling, &parameter);
                let point =
                    map_site_with_geometry(&sampler, self.geometry, self.precision, &positioning)?;
                let row = if matches!(sampling, SpanSampling::Guard) {
                    RequestRowInput {
                        axes: CoordinateAxes::XY,
                        requests: Vec::new(),
                    }
                } else {
                    self.complex.request_span_point(
                        dart,
                        &sampler.sample_exact_xy()?,
                        self.image.axes,
                    )?
                };
                (point, row)
            };
            if charged {
                self.budget.add_sample(span, copies)?;
            }
            let mut station = None;
            if let Some(original) = original
                && matches!(sampling, SpanSampling::Native)
            {
                for sample in &image.samples {
                    if sample.parameter.parameter() == parameter.parameter()
                        && self
                            .image
                            .point(sample.port)
                            .coincident_station_readback(&point)?
                        && same_native_station(original, span, &sample.parameter, &parameter)?
                    {
                        station = Some(self.image.station(sample.port));
                        break;
                    }
                }
            }
            let port = self.image.append_sample(point, row, station);
            if let Some(address) = address {
                self.image.original_intents.bind_port(port, &address)?;
            }
            stations.insert(parameter.clone(), port);
            image.samples.push(SpanSample { port, parameter });
            self.image.publication = None;
            progress.primitive_steps = progress.primitive_steps.wrapping_add(1);
            progress.geometry_changed = true;
        }
        try_sort_by(&mut image.samples, |a, b| {
            a.parameter.compare_in_traversal(&b.parameter, forward)
        })?;
        self.image.store_span(span, image);
        self.image.positioning.include(positioning.into_inner())?;
        Ok(())
    }
}

/// Compare a source-issued contact with a native probe on the same immutable
/// carrier. The scalar clock only nominates the comparison: its rounded wall
/// fraction does not establish a source identity.
fn same_native_station(
    original: &RetainedSphericalSource,
    span: usize,
    first: &super::SourceSampleParameter,
    last: &super::SourceSampleParameter,
) -> Result<bool> {
    use super::SourceSampleParameter::{AxisContact, Parameter};
    let ((AxisContact(contact), Parameter(probe)) | (Parameter(probe), AxisContact(contact))) =
        (first, last)
    else {
        return Ok(false);
    };
    let Some(station) = super::super::source_placement::original_coordinate_circle_wall(
        original,
        span,
        contact.coordinates(),
    )?
    else {
        return Ok(false);
    };
    Ok(original.station_against(&station, probe)?.is_eq())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::{MappedRegion, SourceView};
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{ExactRational, ExpansionBudget, SourceArcContext, TopologyDomain};

    #[test]
    fn native_meridian_station_equality_needs_an_exact_source_contact() {
        use super::super::SourceSampleParameter;
        let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
        let crate::geometry::Shape::Polygon(polygon) =
            crate::io::parse_wkt("POLYGON Z ((0 0 1,1 0 2,1 30 3,0 30 4,0 0 1))").unwrap()
        else {
            unreachable!()
        };
        let shape = crate::geometry::Shape::Polygon(
            polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap(),
        );
        let original = OriginalSource::build_rows(
            domain,
            &[shape],
            &mut ExpansionBudget::for_input("native meridian", "original"),
        )
        .unwrap();
        let OriginalSource::Spherical(sphere) = original else {
            unreachable!()
        };
        let xy = [1.0, 15.0].map(ExactRational::from_f64);
        let span = (0..sphere.span_count())
            .find(|&span| {
                super::super::super::source_placement::original_coordinate_circle_wall(
                    &sphere, span, &xy,
                )
                .unwrap()
                .is_some()
            })
            .unwrap();
        let half = ExactRational::from_f64(0.5);
        let probe = SourceSampleParameter::numerical(half.clone());
        let contact = SourceSampleParameter::axis_contact(span, half.clone(), xy);
        assert!(same_native_station(&sphere, span, &probe, &contact).unwrap());
        let another = SourceSampleParameter::axis_contact(
            span,
            half,
            [1.0, 15.0_f64.next_up()].map(ExactRational::from_f64),
        );
        assert!(!same_native_station(&sphere, span, &probe, &another).unwrap());
    }

    #[test]
    fn current_chart_stations_preserve_events_clocks_fields_and_recordless_accounts() {
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING ZM(0 0 11 101,3 1 23 205)").unwrap()],
            &mut ExpansionBudget::for_input("current stations", "original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let source: SourceView<_> = SourceView::Native(std::sync::Arc::clone(source));
        let span = (0..source.span_count())
            .find(|&span| {
                !source
                    .source_ranges((span as u32).wrapping_mul(2))
                    .unwrap()
                    .is_empty()
            })
            .unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("current stations", "output records");
        budget.add(budget.remaining()).unwrap();
        let before = budget.used();
        let mut mapped = MappedRegion::native_source_chart(
            &source,
            GeographicFrame::crs84(),
            CoordinateAxes::XYZM,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let sampling = mapped.image.span(span).unwrap().sampling;
        let event = mapped.image.span(span).unwrap().samples[0]
            .parameter
            .clone();
        assert!(event.event().is_some());
        let ports = mapped.image.points().len();
        assert!(
            !mapped
                .insert_source_station(span, sampling, None, &event)
                .unwrap()
                .advanced()
        );
        let root = RootId::try_from(0_usize).unwrap();
        assert!(
            mapped
                .insert_source_station(span, SpanSampling::Original(root), None, &event,)
                .is_err(),
            "an original-root label cannot enter the current Native sampler"
        );
        assert_eq!(mapped.image.points().len(), ports);

        let numerical = super::super::SourceSampleParameter::numerical(event.parameter().clone());
        assert!(
            mapped
                .insert_source_station(span, sampling, None, &numerical)
                .unwrap()
                .geometry_changed()
        );
        let image = mapped.image.span(span).unwrap();
        let event_port = image
            .samples
            .iter()
            .find(|sample| sample.parameter == event)
            .unwrap()
            .port;
        let numerical_port = image
            .samples
            .iter()
            .find(|sample| sample.parameter == numerical)
            .unwrap()
            .port;
        assert_ne!(
            event_port, numerical_port,
            "equal scalar labels do not replace a genuine Event recipe"
        );
        assert!(
            mapped
                .image
                .original_intents
                .port_addresses(numerical_port)
                .next()
                .is_none(),
            "a current station does not manufacture an original intent"
        );
        let row = mapped.image.port_request_row(numerical_port);
        assert_eq!(row.axes, CoordinateAxes::XYZM);
        assert!(!row.requests.is_empty());
        assert!(row.requests.iter().all(|request| request.root() == root));

        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let later = third
            .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
            .unwrap();
        assert_eq!(third.round().unwrap(), later.round().unwrap());
        let limits = mapped
            .image
            .span(span)
            .unwrap()
            .samples
            .first()
            .zip(mapped.image.span(span).unwrap().samples.last())
            .map(|(first, last)| [first.parameter.clone(), last.parameter.clone()])
            .unwrap();
        for fraction in [third, later] {
            let super::super::super::source_placement::SourceInterior::Station(station) =
                super::super::super::source_placement::station(
                    &source,
                    (span as u32).wrapping_mul(2),
                    sampling,
                    limits.each_ref(),
                    &fraction,
                )
                .unwrap()
            else {
                panic!("the exact native source issues an intervening station")
            };
            let count = mapped.image.points().len();
            assert!(
                mapped
                    .insert_source_station(span, sampling, None, &station)
                    .unwrap()
                    .geometry_changed()
            );
            assert_eq!(
                mapped.image.points().len(),
                count + 1,
                "distinct exact stations survive coincident native scalar spellings"
            );
            assert!(
                !mapped
                    .insert_source_station(span, sampling, None, &station)
                    .unwrap()
                    .advanced()
            );
            assert_eq!(mapped.image.points().len(), count + 1);
        }
        assert_eq!(
            mapped.budget.used(),
            before,
            "all computational chart insertion remains recordless even with exhausted output credit"
        );
    }
}
