//! Borrow current observed ports by canonical immutable original geometry intent.
//!
//! Forward correspondence names every surviving use. A phase-local reader binds
//! its current source, immutable original and image. Closed selection and native
//! ancestry are prepared independently. It indexes original aliases and actual sampler
//! occurrences when a refined station is first requested. Replacement retires the borrow.
//! Missing ports remain unresolved, independently of complete source exclusion.

use std::cell::{OnceCell, RefCell};
use std::collections::HashMap;
use std::num::NonZeroUsize;

use super::{
    OriginalGeometryCarrier, OriginalGeometryLocation, OriginalGeometryProjection,
    OriginalSampleProjection, compare_original, partition_parameters,
};
use crate::error::Result;
use crate::geometry::OriginalSource;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler;
use crate::geometry::space_conversion::regions::{RegionImage, SpanSample};

/// Current port identity and its position with every retained actual observation.
pub(in crate::geometry::space_conversion::regions) type OriginalGeometryObservation<'image, P> =
    (usize, &'image P);

/// Completeness is independent of how many current ports were found.
pub(in crate::geometry::space_conversion::regions) struct OriginalGeometryObservations<'image, P> {
    /// Complete with no ports means established absence from this source view.
    pub(in crate::geometry::space_conversion::regions) correspondence: OriginalSampleProjection,
    /// Known ports cannot discharge missing uses or unenrolled stations.
    pub(in crate::geometry::space_conversion::regions) ports:
        Vec<OriginalGeometryObservation<'image, P>>,
}

/// A current-source/original/image readback shared by one immutable phase.
///
/// Native nodes use the source's own site sampler. Refined ports retain every
/// actual span/sampling/parameter occurrence, including repeated uses of one
/// port. Neither positions nor physical row indices nominate source incidence.
pub(in crate::geometry::space_conversion::regions) struct OriginalGeometryReadback<
    'source,
    'image,
    C,
    P,
> {
    preparation: super::OriginalGeometryPreparation<'source, C>,
    image: &'image RegionImage<P>,
    index: OnceCell<ReadbackIndex<'image>>,
    resolved: RefCell<HashMap<OriginalGeometryLocation, (bool, Vec<usize>)>>,
    #[cfg(test)]
    scanned_samples: std::cell::Cell<usize>,
}

/// Derived scratch only: the image and its intent relation remain authoritative.
struct ReadbackIndex<'image> {
    /// Each carrier's aliases are ordered by original station, current span, and port.
    aliases: HashMap<OriginalGeometryCarrier, Vec<ReadbackAlias<'image>>, ahash::RandomState>,
    /// Dense current-port heads into the flat occurrence table; one-based links
    /// retain compact absence without allocating a list for every port.
    first_samples: Vec<Option<NonZeroUsize>>,
    samples: Vec<ReadbackSample<'image>>,
}

struct ReadbackAlias<'image> {
    address: &'image OriginalGeometryLocation,
    span: usize,
    port: usize,
}

/// One actual sample occurrence; equal-port entries remain independent.
struct ReadbackSample<'image> {
    span: usize,
    sample: &'image SpanSample,
    next: Option<NonZeroUsize>,
}

impl ReadbackIndex<'_> {
    /// Find an unambiguous exact axis recipe already issued on this span.
    fn axis_contact(
        &self,
        address: &OriginalGeometryLocation,
        span: usize,
        coordinates: &[crate::geometry::ExactRational; 2],
    ) -> Result<Option<&super::SourceSampleParameter>> {
        let Some(aliases) = self.aliases.get(&address.carrier()) else {
            return Ok(None);
        };
        let order = |alias: &ReadbackAlias<'_>| -> Result<std::cmp::Ordering> {
            Ok(compare_original(alias.address, address)?.then_with(|| alias.span.cmp(&span)))
        };
        let first = partition_parameters(aliases, |alias| Ok(order(alias)?.is_lt()))?;
        let mut found = None;
        for alias in aliases.iter().skip(first) {
            if !order(alias)?.is_eq() {
                break;
            }
            if alias.address != address {
                continue;
            }
            for (current, sample) in self.port_samples(alias.port) {
                if current != span || !sample.parameter.is_axis_contact(span, coordinates) {
                    continue;
                }
                if found.is_some_and(|parameter| parameter != &sample.parameter) {
                    return Ok(None);
                }
                found = Some(&sample.parameter);
            }
        }
        Ok(found)
    }

    fn append_alias_ports(
        &self,
        address: &OriginalGeometryLocation,
        span: usize,
        parameter: &super::SourceSampleParameter,
        ports: &mut Vec<usize>,
    ) -> Result<()> {
        let Some(aliases) = self.aliases.get(&address.carrier()) else {
            return Ok(());
        };
        let order = |alias: &ReadbackAlias<'_>| -> Result<std::cmp::Ordering> {
            Ok(compare_original(alias.address, address)?.then_with(|| alias.span.cmp(&span)))
        };
        let first = partition_parameters(aliases, |alias| Ok(order(alias)?.is_lt()))?;
        for alias in aliases.iter().skip(first) {
            if !order(alias)?.is_eq() {
                break;
            }
            if self
                .port_samples(alias.port)
                .any(|(current, sample)| current == span && &sample.parameter == parameter)
            {
                ports.push(alias.port);
            }
        }
        Ok(())
    }

    fn port_samples(&self, port: usize) -> impl Iterator<Item = (usize, &SpanSample)> {
        #[expect(
            clippy::indexing_slicing,
            reason = "the readback image issues the port in this head column"
        )]
        let mut next = self.first_samples[port];
        std::iter::from_fn(move || {
            let index = next?;
            #[expect(
                clippy::indexing_slicing,
                reason = "one-based links are issued when their entries are appended to this occurrence table"
            )]
            let entry = &self.samples[index.get().wrapping_sub(1)];
            next = entry.next;
            Some((entry.span, entry.sample))
        })
    }
}

impl<'source, 'image, C: OriginalGeometryProjection, P>
    OriginalGeometryReadback<'source, 'image, C, P>
{
    /// Bind the immutable original to its current source and unchanged image.
    /// No directory or image index is built for an unchanged-native node query.
    pub(in crate::geometry::space_conversion::regions) fn new(
        source: &'source C,
        original: &'source OriginalSource,
        image: &'image RegionImage<P>,
    ) -> Self {
        Self {
            preparation: super::OriginalGeometryPreparation::new(source, original),
            image,
            index: OnceCell::new(),
            resolved: RefCell::new(HashMap::new()),
            #[cfg(test)]
            scanned_samples: std::cell::Cell::new(0),
        }
    }

    /// A native directory must belong to this same current source, not merely
    /// share its immutable original catalogue.
    pub(in crate::geometry::space_conversion::regions) fn is_current_domain(
        &self,
        domain: &super::OriginalNativeDomain<'_>,
    ) -> bool {
        domain.original_for(self.preparation.source()).is_some()
    }

    /// Selected geometric liveness without native ancestry or image indexing.
    ///
    /// The same read phase reuses this closed selection for later correspondence.
    /// Independent live fields do not make an empty geometric selection nonempty.
    pub(in crate::geometry::space_conversion::regions) fn has_selected_geometry(
        &self,
    ) -> Result<bool> {
        Ok(self.preparation.selection()?.is_some())
    }

    fn index(&self) -> Result<&ReadbackIndex<'image>> {
        self.index.get_or_try_init(|| {
            let mut samples = Vec::new();
            let mut first_samples = vec![None; self.image.points().len()];
            for (span, image) in self.image.span_images().iter().enumerate() {
                if let Some(image) = image {
                    for sample in &image.samples {
                        #[cfg(test)]
                        self.scanned_samples
                            .set(self.scanned_samples.get().wrapping_add(1));
                        let index = samples
                            .len()
                            .checked_add(1)
                            .and_then(NonZeroUsize::new)
                            .ok_or(crate::error::ResourceError::SizeOverflow)?;
                        #[expect(clippy::indexing_slicing, reason = "an observed span sample names a port in the RegionImage's point census")]
                        let head = &mut first_samples[sample.port];
                        samples.push(ReadbackSample { span, sample, next: *head });
                        *head = Some(index);
                    }
                }
            }
            let mut index = ReadbackIndex {
                aliases: HashMap::with_hasher(crate::collections::collection_hash_state()?.clone()),
                first_samples,
                samples,
            };
            let mut owners = Vec::new();
            for (port, addresses) in self.image.original_intents.bound_ports() {
                owners.clear();
                owners.extend(index.port_samples(port).map(|(span, _)| span));
                owners.sort_unstable();
                owners.dedup();
                for address in addresses {
                    index
                        .aliases
                        .entry(address.carrier())
                        .or_default()
                        .extend(owners.iter().map(|&span| ReadbackAlias {
                            address,
                            span,
                            port,
                        }));
                }
            }
            #[expect(clippy::iter_over_hash_type, reason = "each carrier bucket is sorted independently; no traversal order leaves the index or determines any occurrence rank")]
            for aliases in index.aliases.values_mut() {
                try_sort_by(aliases, |a, b| {
                    Ok(compare_original(a.address, b.address)?
                        .then_with(|| a.span.cmp(&b.span))
                        .then_with(|| a.port.cmp(&b.port)))
                })?;
            }
            Ok(index)
        })
    }

    /// Resolve immutable intent through canonical source correspondence and the
    /// represented current aliases. Query cost follows destinations and indexed
    /// matching port occurrences, not unrelated image spans or span samples.
    pub(in crate::geometry::space_conversion::regions) fn original_observations(
        &self,
        address: &OriginalGeometryLocation,
    ) -> Result<OriginalGeometryObservations<'image, P>> {
        // Reciprocal contacts and shared intervals can ask for the very same
        // immutable recipe. Only this unchanged source/image loan can reuse
        // its full set of destinations and completeness.
        let mut resolved = self.resolved.borrow_mut();
        let (complete, ports) = if let Some(entry) = resolved.get(address) {
            entry
        } else {
            let entry = self.resolve_original_ports(address)?;
            resolved.entry(address.clone()).or_insert(entry)
        };
        Ok(OriginalGeometryObservations {
            correspondence: if *complete {
                OriginalSampleProjection::Complete
            } else {
                OriginalSampleProjection::Unresolved
            },
            ports: ports
                .iter()
                .map(|&port| (port, self.image.point(port)))
                .collect(),
        })
    }

    fn resolve_original_ports(
        &self,
        address: &OriginalGeometryLocation,
    ) -> Result<(bool, Vec<usize>)> {
        let mut ports = Vec::new();
        let mut missing = false;
        let source = self.preparation.source();
        let hint = if let OriginalGeometryLocation::CoordinateCircleWall { span, coordinates } =
            address
            && self
                .image
                .find_span(*span)
                .is_some_and(|image| matches!(image.sampling, super::SpanSampling::Native))
            && self.image.original_intents.bound_ports().next().is_some()
        {
            self.index()?
                .axis_contact(address, *span, coordinates)?
                .map(|parameter| super::ExistingAxisContact {
                    source,
                    original: self.preparation.original(),
                    parameter,
                })
        } else {
            None
        };
        let state = source.visit_original_geometry_prepared_with_hint(
            &self.preparation,
            address,
            |span| self.image.span(span).map(|span| span.sampling),
            hint,
            |destination| {
                if let Some(node) = destination.current_node(source) {
                    match self.image.live.binary_search(&node) {
                        Ok(port) => ports.push(port),
                        Err(_) => missing = true,
                    }
                    return Ok(());
                }
                let super::ProjectedSourceLocation::Span {
                    span,
                    sampling,
                    parameter,
                } = destination
                else {
                    unreachable!("genuine nodes were handled above")
                };
                let Some(image) = self.image.span(span) else {
                    missing = true;
                    return Ok(());
                };
                if image.sampling != sampling {
                    missing = true;
                    return Ok(());
                }
                if self.image.original_intents.bound_ports().next().is_none() {
                    missing = true;
                    return Ok(());
                }
                let before = ports.len();
                self.index()?
                    .append_alias_ports(address, span, &parameter, &mut ports)?;
                missing |= ports.len() == before;
                Ok(())
            },
        )?;
        ports.sort_unstable();
        ports.dedup();
        Ok((
            !missing && matches!(state, OriginalSampleProjection::Complete),
            ports,
        ))
    }

    /// Lend every owning current sampler along with its observed port and position.
    ///
    /// Positions are observations, not source-incidence evidence. A refined port
    /// with no actual sampler occurrence remains unresolved. Callbacks still own
    /// policy such as exact literal input or rejection of one-sided positioning.
    pub(in crate::geometry::space_conversion::regions) fn visit_original_observations(
        &self,
        address: &OriginalGeometryLocation,
        mut visit: impl FnMut(usize, &'image P, &dyn SourceSiteSampler) -> Result<()>,
    ) -> Result<OriginalGeometryObservations<'image, P>> {
        let mut observations = self.original_observations(address)?;
        let source = self.preparation.source();
        for &(port, point) in &observations.ports {
            if let Some(&node) = self.image.live.get(self.image.field_row(port)) {
                visit(port, point, &source.site_sampler(node))?;
            } else {
                let mut samples = self.index()?.port_samples(port).peekable();
                if samples.peek().is_none() {
                    observations.correspondence = OriginalSampleProjection::Unresolved;
                }
                for (span, sample) in samples {
                    let image = self.image.span(span).expect("indexed span image");
                    visit(
                        port,
                        point,
                        &source.parameter_sampler(span, image.sampling, &sample.parameter),
                    )?;
                }
            }
        }
        Ok(observations)
    }
}

#[cfg(test)]
pub(in crate::geometry::space_conversion::regions) fn original_observations<'image, P>(
    source: &impl OriginalGeometryProjection,
    image: &'image RegionImage<P>,
    original: &OriginalSource,
    address: &OriginalGeometryLocation,
) -> Result<OriginalGeometryObservations<'image, P>> {
    OriginalGeometryReadback::new(source, original, image).original_observations(address)
}

#[cfg(test)]
mod tests {
    use super::super::ProjectionWork;
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::sampling::try_for_each_geometry_use;
    use crate::geometry::space_conversion::regions::{MappedRegion, RegionSource as _, SourceView};
    use crate::geometry::{
        CoordinateAxes, ExactRational, ExpansionBudget, SourceArcContext, TopologyDomain,
    };

    #[test]
    fn native_axis_readback_reuses_only_its_issued_exact_recipe() {
        let shape = crate::io::parse_wkt("LINESTRING(1 0,1 30)").unwrap();
        let frame = GeographicFrame::crs84();
        let domain = TopologyDomain::Spherical(frame);
        let original = OriginalSource::build_rows(
            domain,
            &[shape],
            &mut ExpansionBudget::for_input("axis readback", "original"),
        )
        .unwrap();
        let OriginalSource::Spherical(sphere) = &original else {
            unreachable!()
        };
        let coordinates = [1.0, 15.0].map(ExactRational::from_f64);
        let span = (0..sphere.span_count())
            .find(|&span| {
                super::super::super::source_placement::original_coordinate_circle_wall(
                    sphere,
                    span,
                    &coordinates,
                )
                .unwrap()
                .is_some()
            })
            .unwrap();
        let source = SourceView::Native(std::sync::Arc::clone(sphere));
        let context = SourceArcContext::<GeodesicMetric>::new(domain, None);
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("axis readback", "output");
        let mut mapped = MappedRegion::native_source_chart(
            &source,
            frame,
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let address = OriginalGeometryLocation::CoordinateCircleWall {
            span,
            coordinates: Box::new(coordinates.clone()),
        };
        mapped
            .insert_original_geometry(&original, std::slice::from_ref(&address))
            .unwrap();
        let reader = OriginalGeometryReadback::new(&source, &original, &mapped.image);
        super::super::PROJECTION_WORK.set(ProjectionWork::default());
        let actual = reader.original_observations(&address).unwrap();
        assert!(matches!(
            actual.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(!actual.ports.is_empty());
        let port = actual.ports[0].0;
        assert_eq!(super::super::PROJECTION_WORK.get().axis_nominations, 0);

        let nearby = OriginalGeometryLocation::CoordinateCircleWall {
            span,
            coordinates: Box::new([1.0, 15.0_f64.next_up()].map(ExactRational::from_f64)),
        };
        let different = reader.original_observations(&nearby).unwrap();
        assert!(different.ports.is_empty());
        assert_eq!(super::super::PROJECTION_WORK.get().axis_nominations, 1);

        let recipe = reader
            .index()
            .unwrap()
            .axis_contact(&address, span, &coordinates)
            .unwrap()
            .unwrap();
        let hint = super::super::ExistingAxisContact {
            source: &source,
            original: &original,
            parameter: recipe,
        };
        assert!(
            hint.matching(&source, &original, span, &coordinates)
                .is_some()
        );
        let other_source = SourceView::Native(std::sync::Arc::clone(sphere));
        assert!(
            hint.matching(&other_source, &original, span, &coordinates)
                .is_none()
        );
        assert!(
            hint.matching(&source, &original, span + 1, &coordinates)
                .is_none()
        );
        drop(reader);

        // Conflicting same-address sampler occurrences cannot lend a clock.
        let image = mapped.image.span_mut(span).unwrap();
        let mut conflicting = image
            .samples
            .iter()
            .find(|sample| {
                sample.port == port && sample.parameter.is_axis_contact(span, &coordinates)
            })
            .unwrap()
            .clone();
        conflicting.parameter = super::super::SourceSampleParameter::axis_contact(
            span,
            ExactRational::from_f64(0.25),
            coordinates.clone(),
        );
        image.samples.push(conflicting);
        let reader = OriginalGeometryReadback::new(&source, &original, &mapped.image);
        assert!(
            reader
                .index()
                .unwrap()
                .axis_contact(&address, span, &coordinates)
                .unwrap()
                .is_none()
        );
        super::super::PROJECTION_WORK.set(ProjectionWork::default());
        let canonical = reader.original_observations(&address).unwrap();
        assert!(
            canonical
                .ports
                .iter()
                .any(|(candidate, _)| *candidate == port)
        );
        assert_eq!(super::super::PROJECTION_WORK.get().axis_nominations, 1);
        drop(reader);

        // An image whose current span is no longer native cannot reuse it.
        let image = mapped.image.span_mut(span).unwrap();
        assert!(image.samples.pop().is_some());
        image.sampling = super::super::SpanSampling::Guard;
        let reader = OriginalGeometryReadback::new(&source, &original, &mapped.image);
        let different_sampler = reader.original_observations(&address).unwrap();
        assert!(matches!(
            different_sampler.correspondence,
            OriginalSampleProjection::Unresolved
        ));
        assert!(different_sampler.ports.is_empty());
    }

    #[test]
    fn refined_readback_indexes_unrelated_growth_once_and_rebinds_after_insertion() {
        let mut previous_scan = 0;
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line + 1) / 32.0;
                format!("(20 {y},21 {y})")
            }));
            let shape =
                crate::io::parse_wkt(&format!("MULTILINESTRING({})", lines.join(","))).unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                &[shape],
                &mut ExpansionBudget::for_input("readback", "original"),
            )
            .unwrap();
            let OriginalSource::Planar(complex) = &original else {
                unreachable!()
            };
            let source = SourceView::Native(std::sync::Arc::clone(complex));
            let root = RootId::try_from(0_usize).unwrap();
            let span = (0..source.span_count())
                .find(|&span| {
                    source
                        .source_ranges(u32::try_from(span).unwrap().wrapping_mul(2))
                        .unwrap()
                        .iter()
                        .any(|(candidate, _)| *candidate == root)
                })
                .unwrap();
            let context = SourceArcContext::<GeodesicMetric>::cartesian();
            let precision = ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            };
            let mut budget = ExpansionBudget::new("readback", "output");
            let mut mapped = MappedRegion::native_source_chart(
                &source,
                GeographicFrame::crs84(),
                CoordinateAxes::XY,
                &context,
                &precision,
                &mut budget,
            )
            .unwrap();
            let addresses = [
                OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(0.25),
                },
                OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter: ExactRational::from_f64(0.75),
                },
                OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter: ExactRational::zero(),
                },
            ];
            let [start, end] = source
                .span_nodes(span)
                .map(|node| source.source_site(node).unwrap());
            let expected = [
                [2.0, 0.0],
                [(start.x + 3.0 * end.x) / 4.0, (start.y + 3.0 * end.y) / 4.0],
                [start.x, start.y],
            ];
            mapped
                .insert_original_geometry(&original, &addresses)
                .unwrap();
            {
                let reader = OriginalGeometryReadback::new(&source, &original, &mapped.image);
                assert_eq!(reader.scanned_samples.get(), 0);
                super::super::PROJECTION_WORK.set(ProjectionWork::default());
                let native_endpoint = reader.original_observations(&addresses[2]).unwrap();
                assert!(matches!(
                    native_endpoint.correspondence,
                    OriginalSampleProjection::Complete
                ));
                assert!(!native_endpoint.ports.is_empty());
                assert!(
                    reader.preparation.native.get().is_none(),
                    "a genuine unchanged native node does not prepare a whole source domain"
                );
                assert_eq!(super::super::PROJECTION_WORK.get().selections, 0);
                for _ in 0..8 {
                    assert!(reader.has_selected_geometry().unwrap());
                    let work = super::super::PROJECTION_WORK.get();
                    assert_eq!(work.selections, 1);
                    assert_eq!(
                        work.ancestries, 0,
                        "mask-only consumers do not collect native uses"
                    );
                    assert_eq!(reader.scanned_samples.get(), 0);
                }
                let mut scan = None;
                for _ in 0..8 {
                    for (address, expected) in addresses.iter().zip(expected) {
                        let mut uses = 0;
                        let observed = reader
                            .visit_original_observations(address, |_, _, sampler| {
                                try_for_each_geometry_use(sampler, |leaf| {
                                    assert!(!leaf.positioning().is_one_sided());
                                    assert_eq!(
                                        leaf.sample_exact_xy()?,
                                        expected.map(ExactRational::from_f64)
                                    );
                                    uses += 1;
                                    Ok(())
                                })
                            })
                            .unwrap();
                        assert!(matches!(
                            observed.correspondence,
                            OriginalSampleProjection::Complete
                        ));
                        assert!(!observed.ports.is_empty() && uses > 0);
                        assert_eq!(
                            super::super::PROJECTION_WORK.get().selections,
                            1,
                            "all Root queries share one actual current-source selection"
                        );
                        assert_eq!(
                            super::super::PROJECTION_WORK.get().ancestries,
                            1,
                            "Cartesian Root lookup reuses one actual native-use relation"
                        );
                        assert_eq!(
                            super::super::PROJECTION_WORK.get().root_preparations,
                            1,
                            "Cartesian Root alias coefficients are prepared once"
                        );
                        assert!(
                            super::super::PROJECTION_WORK.get().candidates > 0,
                            "the Root baseline must exercise actual source preparation"
                        );
                        let current = reader.scanned_samples.get();
                        assert!(
                            current > 0,
                            "real refined correspondence must exercise the observed scan"
                        );
                        assert_eq!(
                            *scan.get_or_insert(current),
                            current,
                            "later contacts do not rescan unrelated samples"
                        );
                    }
                }
                let scan = scan.unwrap();
                assert!(
                    scan > previous_scan,
                    "unrelated image growth exercises more actual scan work once"
                );
                previous_scan = scan;
            }
            let added = OriginalGeometryLocation::Root {
                root,
                parameter: ExactRational::from_f64(0.5),
            };
            assert!(
                mapped
                    .insert_original_geometry(&original, std::slice::from_ref(&added))
                    .unwrap()
                    .geometry_changed()
            );
            let reader = OriginalGeometryReadback::new(&source, &original, &mapped.image);
            assert_eq!(reader.scanned_samples.get(), 0);
            let observed = reader.original_observations(&added).unwrap();
            assert!(matches!(
                observed.correspondence,
                OriginalSampleProjection::Complete
            ));
            assert!(!observed.ports.is_empty());
            assert!(
                reader.scanned_samples.get() > 0,
                "replacement preparation builds fresh readback scratch"
            );
        }
    }
}
