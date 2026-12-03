//! Immutable-original ancestry of a current directed source interval.
//!
//! The source view pairs endpoints within each actual directed input use,
//! retaining Event recipes without importing a corner's adjacent point aliases.
//! No interval crosses unmatched uses or an unresolved source view. Image-local
//! angular intent additionally requires a complete current curve law and
//! immutable geometric-contributor ancestry.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    OriginalGeometryIntents, OriginalGeometryLocation, OriginalGeometryProjection,
    OriginalSampleProjection, SourceSampleParameter,
};
use crate::error::{ResourceError, Result};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::space_conversion::regions::source_view::SourceCircle;
use crate::geometry::space_conversion::regions::{SpanImage, SpanSample, SpanSampling};
use crate::geometry::{ExactRational, OriginalSource};

/// Directed original interval uses, or unavailable/incomplete correspondence.
///
/// An empty result is meaningful only for a source-free guard. Every genuine
/// directed input use retains its own immutable carrier/root authority.
/// This supplies no field, continuity, domain, target-image or order proof.
pub(in crate::geometry::space_conversion::regions) fn original_interval_uses(
    source: &impl OriginalGeometryProjection,
    original: &OriginalSource,
    span: usize,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
) -> Result<Option<Vec<[OriginalGeometryLocation; 2]>>> {
    if matches!(sampling, SpanSampling::Guard) {
        return Ok(Some(Vec::new()));
    }
    let mut intervals = Vec::new();
    let state = source.visit_interval_originals(original, span, sampling, limits, |interval| {
        intervals.push(interval);
        Ok(())
    })?;
    Ok(matches!(state, OriginalSampleProjection::Complete).then_some(intervals))
}

/// Original intervals held by this same source image and its normalized intents.
///
/// A complete declared coordinate-circle law plus native-carrier ancestry can
/// lend additional Root intervals between uniquely bound, distinct stations.
/// Bindings alone grant no interval. All native uses remain in the result;
/// ambiguous aliases and unresolved sibling uses retain their obligations.
/// This does not settle image-wide pending intent. No angular fraction becomes
/// a native fraction, an endpoint record or a field request.
pub(in crate::geometry::space_conversion::regions) fn original_image_interval_uses(
    source: &impl OriginalGeometryProjection,
    original: &OriginalSource,
    span: usize,
    image: &SpanImage,
    intents: &OriginalGeometryIntents,
    samples: [&SpanSample; 2],
) -> Result<Option<Vec<[OriginalGeometryLocation; 2]>>> {
    if !matches!(image.sampling, SpanSampling::Native) {
        return original_interval_uses(
            source,
            original,
            span,
            image.sampling,
            samples.map(|sample| &sample.parameter),
        );
    }
    for sample in samples {
        if !has_native_sample(image, sample)? {
            return Ok(None);
        }
    }
    let Some(mut intervals) = original_interval_uses(
        source,
        original,
        span,
        image.sampling,
        samples.map(|sample| &sample.parameter),
    )?
    else {
        return Ok(None);
    };
    if samples[0].parameter.parameter() != samples[1].parameter.parameter() {
        // Point aliases can nominate an additional Root clock only through the
        // complete circle/contributor law below. They never scope native
        // intervals, and unavailable optional aliases cannot erase known uses.
        let Some(ends) = original_point_aliases(
            source,
            original,
            span,
            samples.map(|sample| &sample.parameter),
        )?
        else {
            return Ok(Some(intervals));
        };
        let [first_sample, last_sample] = samples;
        let [first_aliases, last_aliases] = ends;
        let roots = [(first_sample, first_aliases), (last_sample, last_aliases)].map(
            |(sample, aliases)| {
                let node = sample
                    .parameter
                    .event()
                    .map(|end| source.span_endpoint(span, end));
                root_endpoints(
                    aliases
                        .iter()
                        .chain(intents.port_addresses(sample.port))
                        .chain(
                            node.into_iter()
                                .flat_map(|node| intents.node_addresses(node)),
                        ),
                )
            },
        );
        let contributors = if roots.iter().all(|roots| !roots.is_empty()) {
            current_circle_roots(source, original, span)?
        } else {
            None
        };
        for (root, first) in &roots[0] {
            let RootEndpoint::Unique(first) = first else {
                continue;
            };
            let Some(RootEndpoint::Unique(last)) = roots[1].get(root) else {
                continue;
            };
            if first == last {
                continue;
            }
            let pair = [first, last].map(|parameter| OriginalGeometryLocation::Root {
                root: *root,
                parameter: parameter.clone(),
            });
            if !contributors
                .as_ref()
                .is_some_and(|contributors| contributors.contains(root))
            {
                continue;
            }
            intervals.push(pair);
        }
    }
    Ok(Some(intervals))
}

/// Only samples retained in this native image can lend its sparse intent bindings.
fn has_native_sample(image: &SpanImage, wanted: &SpanSample) -> Result<bool> {
    let mut lower = 0;
    let mut upper = image.samples.len();
    while lower < upper {
        let middle = lower.wrapping_add(upper.wrapping_sub(lower) / 2);
        #[expect(
            clippy::indexing_slicing,
            reason = "the binary search midpoint lies inside the remaining sample interval"
        )]
        let sample = &image.samples[middle];
        match sample
            .parameter
            .compare_in_traversal(&wanted.parameter, true)?
        {
            std::cmp::Ordering::Less => lower = middle.wrapping_add(1),
            std::cmp::Ordering::Greater => upper = middle,
            std::cmp::Ordering::Equal => return Ok(sample.port == wanted.port),
        }
    }
    Ok(false)
}

/// Distinct original values at one practical station do not establish a clock alias.
enum RootEndpoint {
    Unique(ExactRational),
    Ambiguous,
}

fn root_endpoints<'source>(
    locations: impl Iterator<Item = &'source OriginalGeometryLocation>,
) -> BTreeMap<RootId, RootEndpoint> {
    let mut roots = BTreeMap::new();
    for location in locations {
        let OriginalGeometryLocation::Root { root, parameter } = location else {
            continue;
        };
        roots
            .entry(*root)
            .and_modify(|candidate| {
                if matches!(candidate, RootEndpoint::Unique(previous) if &*previous != parameter) {
                    *candidate = RootEndpoint::Ambiguous;
                }
            })
            .or_insert_with(|| RootEndpoint::Unique(parameter.clone()));
    }
    roots
}

/// Original contributor identity and the actual current whole-curve input law.
fn current_circle_roots(
    source: &impl OriginalGeometryProjection,
    original: &OriginalSource,
    span: usize,
) -> Result<Option<BTreeSet<RootId>>> {
    let OriginalSource::Spherical(original) = original else {
        return Ok(None);
    };
    let dart = u32::try_from(span)
        .map_err(|_| ResourceError::SizeOverflow)?
        .checked_mul(2)
        .ok_or(ResourceError::SizeOverflow)?;
    let mut contributors = BTreeSet::new();
    let state = source.visit_original_native_intervals(dart, |interval| {
        let dart = u32::try_from(interval.span())
            .map_err(|_| ResourceError::SizeOverflow)?
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        contributors.extend(
            original
                .span_bindings(dart)
                .map(|(binding, _)| binding.root()),
        );
        Ok(())
    })?;
    if !matches!(state, OriginalSampleProjection::Complete) {
        return Ok(None);
    }
    let mut qualified = BTreeSet::new();
    for root in contributors {
        if !matches!(
            source.source_catalog().source_root(root),
            Some(RootSourceData::SphericalEdge { .. })
        ) {
            continue;
        }
        if let Some(circle) = SourceCircle::for_root(source.source_catalog(), root)?
            && source.native_circle_inputs(span, &circle)?
        {
            qualified.insert(root);
        }
    }
    Ok(Some(qualified))
}

/// Genuine point aliases nominate Root clocks; numerical field inverses do not.
fn original_point_aliases(
    source: &impl OriginalGeometryProjection,
    original: &OriginalSource,
    span: usize,
    limits: [&SourceSampleParameter; 2],
) -> Result<Option<[Vec<OriginalGeometryLocation>; 2]>> {
    let mut ends = [Vec::new(), Vec::new()];
    for (parameter, locations) in limits.into_iter().zip(&mut ends) {
        if let Some(end) = parameter.event() {
            let state = source.visit_node_originals(
                original,
                source.span_endpoint(span, end),
                &mut |location| {
                    locations.push(location);
                    Ok(())
                },
            )?;
            if matches!(state, OriginalSampleProjection::Unresolved) {
                return Ok(None);
            }
        }
    }
    Ok(Some(ends))
}

#[cfg(test)]
mod tests {
    use super::super::super::spherical_window::SphericalWindowSource;
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::source_view::SourceView;
    use crate::geometry::space_conversion::regions::{
        MappedRegion, RegionSource, SourceSiteSampler as _,
    };
    use crate::geometry::{CoordinateAxes, ExpansionBudget, SourceArcContext, TopologyDomain};

    /// A real corner has extra point carriers, but only its span carries an interval.
    fn check_corner_intervals<C: RegionSource>(source: &SourceView<C>, original: &OriginalSource) {
        let span = (0..source.span_count())
            .find(|&span| {
                if source
                    .source_intervals((span as u32).wrapping_mul(2))
                    .unwrap()
                    .is_empty()
                {
                    return false;
                }
                let nodes = source.span_nodes(span);
                let aliases = nodes.map(|node| {
                    let mut carriers = BTreeSet::new();
                    let state = source
                        .visit_node_originals(original, node, &mut |address| {
                            if let OriginalGeometryLocation::NativeSpan { span, .. } = address {
                                carriers.insert(span);
                            }
                            Ok(())
                        })
                        .unwrap();
                    assert!(matches!(state, OriginalSampleProjection::Complete));
                    carriers
                });
                aliases[0].len() > 1 && aliases[1].len() > 1 && aliases[0] != aliases[1]
            })
            .expect("the polygon has a span between two genuinely different corners");
        let events = [
            SourceSampleParameter::endpoint(false, ExactRational::from_f64(0.25)),
            SourceSampleParameter::endpoint(true, ExactRational::from_f64(0.75)),
        ];
        let forward = original_interval_uses(
            source,
            original,
            span,
            SpanSampling::Native,
            events.each_ref(),
        )
        .unwrap()
        .expect("corner aliases must not obstruct their native directed interval");
        assert_eq!(forward, [[
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: ExactRational::zero()
            },
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: ExactRational::one()
            },
        ]]);
        let reverse = original_interval_uses(source, original, span, SpanSampling::Native, [
            &events[1], &events[0],
        ])
        .unwrap()
        .unwrap();
        assert_eq!(reverse, [[forward[0][1].clone(), forward[0][0].clone()]]);
        let numerical = events
            .each_ref()
            .map(|parameter| SourceSampleParameter::numerical(parameter.parameter().clone()));
        let numerical = original_interval_uses(
            source,
            original,
            span,
            SpanSampling::Native,
            numerical.each_ref(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(numerical, [[
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: ExactRational::from_f64(0.25)
            },
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: ExactRational::from_f64(0.75)
            },
        ]]);
        for end in [false, true] {
            let mut aliases = BTreeSet::new();
            let state = source
                .visit_sample_originals(
                    original,
                    span,
                    SpanSampling::Native,
                    &events[usize::from(end)],
                    &mut |address| {
                        if let OriginalGeometryLocation::NativeSpan { span, .. } = address {
                            aliases.insert(span);
                        }
                        Ok(())
                    },
                )
                .unwrap();
            assert!(matches!(state, OriginalSampleProjection::Complete));
            assert!(
                aliases.len() > 1,
                "point-contact readback keeps its adjacent carriers"
            );
        }
    }

    #[rstest::rstest]
    #[case::chart(false)]
    #[case::spherical(true)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native angular source construction"
    )]
    fn event_intervals_scope_corner_aliases_to_their_actual_span(#[case] spherical: bool) {
        use crate::geometry::space::DirectedRegionAdmission;

        let frame = GeographicFrame::crs84();
        let domain = if spherical {
            TopologyDomain::Spherical(frame)
        } else {
            TopologyDomain::Chart(frame)
        };
        let shape = crate::io::parse_wkt("POLYGON((0 0,4 0,4 3,0 3,0 0))").unwrap();
        let shape = DirectedRegionAdmission::default()
            .admit(&shape)
            .expect("the corner fixture selects the counterclockwise interior");
        let original = OriginalSource::build_rows(
            domain,
            &[shape],
            &mut ExpansionBudget::for_input("source intervals", "corner ancestry"),
        )
        .unwrap();
        match &original {
            OriginalSource::Chart(source) => check_corner_intervals(
                &SourceView::<_>::Native(std::sync::Arc::clone(source)),
                &original,
            ),
            OriginalSource::Spherical(source) => check_corner_intervals(
                &SourceView::<_>::Native(std::sync::Arc::clone(source)),
                &original,
            ),
            OriginalSource::Planar(_) => unreachable!("the fixture is explicitly angular"),
        }
    }

    #[test]
    fn sewn_interval_uses_keep_both_inputs_and_event_positioning() {
        use crate::geometry::space_conversion::regions::sampling::GuardSiteSample;
        use crate::geometry::space_conversion::regions::source_view::{
            BankAssembly, BankPiece, BankPieceBindings, BankSite, DerivedBankView, InterfaceAxis,
        };
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt(
                "GEOMETRYCOLLECTION(POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1)),LINESTRING(0 -1,0 1))",
            )
            .unwrap()],
            &mut ExpansionBudget::for_input("source intervals", "sewn ancestry"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let bank = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let mut pieces = Vec::new();
            for (index, (west, east)) in [(-1.0, 0.0), (0.0, 1.0)].into_iter().enumerate() {
                pieces.push(BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(west, -0.5, east, 0.5),
                    &source.conversion_selection(),
                    |_, view| {
                        let mut bindings = BankPieceBindings::default();
                        if index == 0 {
                            for node in 0..view.node_count() {
                                let node = u32::try_from(node).unwrap();
                                let mut point = view.source_exact_site(node)?;
                                if point[0].is_zero() {
                                    point[1] = point[1].try_add(&ExactRational::from_f64(0.125))?;
                                    bindings.sites.insert(
                                        node,
                                        BankSite::Guard(GuardSiteSample::at(point, None)),
                                    );
                                }
                            }
                        }
                        Ok(bindings)
                    },
                )?);
            }
            let mut assembly = BankAssembly::disjoint(pieces);
            assert!(assembly.try_identify_interface(
                [0, 1],
                InterfaceAxis::X,
                &ExactRational::zero(),
                [
                    &ExactRational::from_f64(-0.5),
                    &ExactRational::from_f64(0.5)
                ],
            )?);
            Ok(assembly)
        })
        .unwrap();
        let span = (0..bank.span_count())
            .find(|&span| {
                let mut uses = 0_usize;
                let state = bank
                    .visit_original_native_intervals((span as u32).wrapping_mul(2), |_| {
                        uses = uses.wrapping_add(1);
                        Ok(())
                    })
                    .unwrap();
                matches!(state, OriginalSampleProjection::Complete) && uses == 2
            })
            .expect("the actual shared original line retains both sewn input occurrences");
        let source: SourceView<_> = SourceView::Banked(bank);
        let limits = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        let mut native = Vec::new();
        assert!(matches!(
            source
                .visit_original_native_intervals((span as u32).wrapping_mul(2), |interval| {
                    native.push(interval);
                    Ok(())
                })
                .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(
            native.len(),
            2,
            "each sewn occurrence retains its native ancestry"
        );
        let read = original_interval_uses(
            &source,
            &original,
            span,
            SpanSampling::Native,
            limits.each_ref(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            read.len(),
            2,
            "coincident native pairs cannot erase independent sewn inputs"
        );
        for (pair, interval) in read.iter().zip(&native) {
            assert_eq!(
                *pair,
                interval
                    .directed()
                    .map(|parameter| OriginalGeometryLocation::NativeSpan {
                        span: interval.span(),
                        parameter: parameter.clone(),
                    })
            );
        }
        let reverse = original_interval_uses(&source, &original, span, SpanSampling::Native, [
            &limits[1], &limits[0],
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            reverse,
            read.iter()
                .map(|pair| [pair[1].clone(), pair[0].clone()])
                .collect::<Vec<_>>()
        );
        let mut inputs = Vec::new();
        let completed = source
            .parameter_sampler(span, SpanSampling::Native, &limits[0])
            .visit_geometry_uses(&mut |leaf| {
                inputs.push((
                    leaf.sample_exact_xy().unwrap(),
                    leaf.positioning().is_one_sided(),
                ));
                std::ops::ControlFlow::Continue(())
            })
            .unwrap();
        assert!(completed.is_continue());
        assert_eq!(inputs.len(), 2);
        assert_ne!(
            inputs[0].0, inputs[1].0,
            "Event recipes keep the two actual input positions"
        );
        assert!(inputs.iter().any(|(_, one_sided)| *one_sided));
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn restricted_native_interval_readback_does_not_copy_a_different_clock() {
        let frame = GeographicFrame::crs84();
        let mut budget = ExpansionBudget::for_input("source intervals", "restricted native clock");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[crate::io::parse_wkt("LINESTRING(0 0,30 0)").unwrap()],
            &mut budget,
        )
        .unwrap();
        let OriginalSource::Spherical(native) = &original else {
            unreachable!()
        };
        let restricted = SphericalWindowSource::build(
            std::sync::Arc::clone(native),
            &[crate::geometry::Bounds::new_raw(5.0, -1.0, 25.0, 1.0)],
            CoordinateAxes::XY,
            &SourceArcContext::<GeodesicMetric>::cartesian(),
            &ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            },
            &mut budget,
        )
        .unwrap();
        let source: SourceView<_> = SourceView::Native(std::sync::Arc::new(restricted));
        let span = (0..source.span_count())
            .find(|&span| {
                let mut found = false;
                let state = source
                    .visit_original_native_intervals((span as u32).wrapping_mul(2), |_| {
                        found = true;
                        Ok(())
                    })
                    .unwrap();
                found && matches!(state, OriginalSampleProjection::Complete)
            })
            .expect("the clipped arc retains a genuine original native interval");
        let endpoint_longitudes = source
            .span_nodes(span)
            .map(|node| source.source_site(node).unwrap().x);
        assert_eq!(endpoint_longitudes[0].min(endpoint_longitudes[1]), 5.0);
        assert_eq!(endpoint_longitudes[0].max(endpoint_longitudes[1]), 25.0);
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let numerical = [
            SourceSampleParameter::numerical(third.clone()),
            SourceSampleParameter::numerical(
                third.try_product(&ExactRational::from_f64(2.0)).unwrap(),
            ),
        ];
        let events = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        // Native angular publication and its inverse each round; this allowance
        // covers those scalar conversions, not a source-parameter discrepancy.
        let longitude_roundoff = 16.0 * f64::EPSILON * frame.longitude().period();
        for limits in [events, numerical] {
            let uses = original_interval_uses(
                &source,
                &original,
                span,
                SpanSampling::Native,
                limits.each_ref(),
            )
            .unwrap()
            .unwrap();
            assert!(!uses.is_empty());
            for pair in &uses {
                for (end, address) in pair.iter().enumerate() {
                    let OriginalGeometryLocation::NativeSpan {
                        span: parent,
                        parameter,
                    } = address
                    else {
                        panic!(
                            "the actual native interval must not become an angular Root fraction"
                        );
                    };
                    let point = native
                        .sample_native_fraction(((*parent) as u32).wrapping_mul(2), parameter)
                        .unwrap();
                    let actual = source
                        .parameter_sampler(span, SpanSampling::Native, &limits[end])
                        .sample_exact_xy()
                        .unwrap();
                    assert!(
                        (point[0].round().unwrap() - actual[0].round().unwrap()).abs()
                            < longitude_roundoff
                    );
                    if limits[end].event().is_some() {
                        assert!(
                            (point[0].round().unwrap() - endpoint_longitudes[end]).abs()
                                < longitude_roundoff
                        );
                    } else {
                        assert!(
                            (parameter.round().unwrap() - limits[end].parameter().round().unwrap())
                                .abs()
                                > 0.01,
                            "current restricted and immutable original native clocks are distinct"
                        );
                    }
                }
            }
            let reverse = original_interval_uses(&source, &original, span, SpanSampling::Native, [
                &limits[1], &limits[0],
            ])
            .unwrap()
            .unwrap();
            assert_eq!(
                reverse,
                uses.iter()
                    .map(|pair| [pair[1].clone(), pair[0].clone()])
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn fixed_cut_intervals_keep_their_original_native_clock_and_bank_events() {
        use crate::geometry::space_conversion::regions::source_view::OriginalNativeInterval;

        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            &[crate::io::parse_wkt("LINESTRING(170 10,-170 20)").unwrap()],
            &mut ExpansionBudget::for_input("source intervals", "native cut ancestry"),
        )
        .unwrap();
        let OriginalSource::Spherical(native) = &original else {
            unreachable!()
        };
        let uncut = OriginalNativeInterval::whole(0);
        for end in [false, true] {
            let t = if end {
                ExactRational::one()
            } else {
                ExactRational::zero()
            };
            let event = uncut
                .spherical_sample_station(native, &SourceSampleParameter::endpoint(end, t.clone()))
                .unwrap()
                .unwrap();
            let probe = uncut
                .spherical_sample_station(native, &SourceSampleParameter::numerical(t))
                .unwrap()
                .unwrap();
            assert!(native.compare_stations(&event, &probe).unwrap().is_eq());
            assert_eq!(
                event.semantic_node(native),
                Some(native.span_endpoint(0, end))
            );
            assert_eq!(probe.semantic_node(native), None);
        }
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let cut = SphericalWindowSource::build(
            std::sync::Arc::clone(native),
            &[crate::geometry::Bounds::new_raw(-180.0, -90.0, 180.0, 90.0)],
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut ExpansionBudget::new("source intervals", "native cut"),
        )
        .unwrap();
        let source: SourceView<_> = SourceView::Native(std::sync::Arc::new(cut));
        let limits = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        let mut split = false;
        let mut distinct_nomination = false;
        let mut banks = BTreeSet::new();
        let mut seam_stations = Vec::new();
        for span in 0..source.span_count() {
            let SourceView::Native(cut) = &source else {
                unreachable!()
            };
            let dart = (span as u32).wrapping_mul(2);
            let seam_banks = source
                .span_nodes(span)
                .into_iter()
                .filter_map(|node| cut.publication_bank(node))
                .collect::<Vec<_>>();
            let mut intervals = Vec::new();
            cut.visit_original_native_intervals(dart, |interval| {
                intervals.push(interval);
                Ok(())
            })
            .unwrap();
            if intervals.is_empty() {
                assert!(
                    original_interval_uses(
                        &source,
                        &original,
                        span,
                        SpanSampling::Native,
                        limits.each_ref(),
                    )
                    .unwrap()
                    .unwrap()
                    .is_empty(),
                    "a structural closure cannot invent original carrier ancestry"
                );
                continue;
            }
            if seam_banks.is_empty() {
                continue;
            }
            split = true;
            assert_eq!(intervals.len(), 1);
            let [first, last] = intervals[0].spherical_stations(native);
            assert!(!native.compare_stations(&first, &last).unwrap().is_eq());
            for (slot, node) in source.span_nodes(span).into_iter().enumerate() {
                if let Some(bank) = cut.publication_bank(node) {
                    let station = [&first, &last][slot];
                    seam_stations.push((bank, station.clone()));
                    let actual = intervals[0]
                        .spherical_sample_station(native, &limits[slot])
                        .unwrap()
                        .unwrap();
                    assert!(native.compare_stations(&actual, station).unwrap().is_eq());
                    let nomination = intervals[0].directed()[slot];
                    if !native.station_against(station, nomination).unwrap().is_eq() {
                        distinct_nomination = true;
                        let numerical =
                            SourceSampleParameter::numerical(limits[slot].parameter().clone());
                        if let Some(actual) = intervals[0]
                            .spherical_sample_station(native, &numerical)
                            .unwrap()
                        {
                            assert!(!native.compare_stations(&actual, station).unwrap().is_eq());
                        }
                    }
                }
            }
            cut.visit_original_native_intervals(dart ^ 1, |interval| {
                let [a, b] = interval.spherical_stations(native);
                assert!(native.compare_stations(&a, &last)?.is_eq());
                assert!(native.compare_stations(&b, &first)?.is_eq());
                Ok(())
            })
            .unwrap();
            banks.extend(seam_banks);
        }
        assert!(
            split,
            "the fixture actually cuts an original native interval"
        );
        assert!(
            distinct_nomination,
            "an exact bank limit differs from its numerical execution station"
        );
        assert_eq!(
            banks,
            BTreeSet::from([false, true]),
            "both genuine bank Event recipes survive"
        );
        let (_, left) = seam_stations.iter().find(|(bank, _)| !bank).unwrap();
        let (_, right) = seam_stations.iter().find(|(bank, _)| *bank).unwrap();
        assert_eq!(left.span(), right.span());
        assert!(native.compare_stations(left, right).unwrap().is_eq());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_image_circle_intervals_retain_partial_angular_intent() {
        let frame = GeographicFrame::crs84();
        for (wkt, qualified, axis) in [
            ("LINESTRING(0 10,0 11)", true, 1),
            ("LINESTRING(0 11,0 10)", true, 1),
            ("LINESTRING(10 0,11 0)", true, 0),
            ("LINESTRING(11 0,10 0)", true, 0),
            ("LINESTRING(0 10,1 11)", false, 1),
        ] {
            let mut budget = ExpansionBudget::new("source intervals", "current image");
            let original = OriginalSource::build_rows(
                TopologyDomain::Spherical(frame),
                &[crate::io::parse_wkt(wkt).unwrap()],
                &mut budget,
            )
            .unwrap();
            let OriginalSource::Spherical(original_source) = &original else {
                unreachable!()
            };
            let context = SourceArcContext::<GeodesicMetric>::cartesian();
            let precision = ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            };
            let restricted = SphericalWindowSource::build(
                std::sync::Arc::clone(original_source),
                &[if axis == 1 {
                    crate::geometry::Bounds::new_raw(-1.0, 10.1, 2.0, 10.9)
                } else {
                    crate::geometry::Bounds::new_raw(10.1, -1.0, 10.9, 2.0)
                }],
                CoordinateAxes::XY,
                &context,
                &precision,
                &mut budget,
            )
            .unwrap();
            let source = SourceView::Native(std::sync::Arc::new(restricted));
            let mut mapped = MappedRegion::native_source_chart(
                &source,
                frame,
                CoordinateAxes::XY,
                &context,
                &precision,
                &mut budget,
            )
            .unwrap();
            let root = RootId::try_from(0_usize).unwrap();
            let third = ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap();
            let pair = [
                third.clone(),
                third.try_product(&ExactRational::from_f64(2.0)).unwrap(),
            ]
            .map(|parameter| OriginalGeometryLocation::Root { root, parameter });
            mapped.insert_original_geometry(&original, &pair).unwrap();
            assert!(!mapped.has_pending_original_geometry());
            let (span, samples) = mapped
                .image
                .span_images()
                .iter()
                .enumerate()
                .find_map(|(span, image)| {
                    let image = image.as_ref()?;
                    let samples = pair.each_ref().map(|address| {
                        image.samples.iter().find(|sample| {
                            mapped
                                .image
                                .original_intents
                                .port_addresses(sample.port)
                                .any(|candidate| candidate == address)
                        })
                    });
                    let [Some(first), Some(last)] = samples else {
                        return None;
                    };
                    Some((span, [first.clone(), last.clone()]))
                })
                .expect("both original angular stations survive in one current native interval");
            let read = |mapped: &MappedRegion<'_, '_, '_, '_, '_, _, _>,
                        samples: [&SpanSample; 2]| {
                original_image_interval_uses(
                    &source,
                    &original,
                    span,
                    mapped.image.span(span).unwrap(),
                    &mapped.image.original_intents,
                    samples,
                )
                .unwrap()
            };
            let uses = read(&mapped, samples.each_ref()).unwrap();
            assert_eq!(
                uses.contains(&pair),
                qualified,
                "intent bindings need the actual complete meridian law"
            );
            assert!(
                uses.iter()
                    .any(|pair| { matches!(pair[0], OriginalGeometryLocation::NativeSpan { .. }) })
            );
            let reverse = read(&mapped, [&samples[1], &samples[0]]).unwrap();
            assert_eq!(
                reverse.contains(&[pair[1].clone(), pair[0].clone()]),
                qualified
            );
            assert!(
                uses.iter()
                    .all(|pair| { reverse.contains(&[pair[1].clone(), pair[0].clone()]) })
            );
            assert_ne!(samples[0].parameter.parameter(), &third);
            let mut foreign = samples[0].clone();
            foreign.port = mapped.image.points().len();
            assert!(read(&mapped, [&foreign, &samples[1]]).is_none());

            // Distinct exact intent can normalize to the SAME practical native
            // station. Its endpoint bindings cannot select one angular interval.
            let alias = OriginalGeometryLocation::Root {
                root,
                parameter: third
                    .try_add(&ExactRational::from_f64(2_f64.powi(-100)))
                    .unwrap(),
            };
            mapped
                .insert_original_geometry(&original, std::slice::from_ref(&alias))
                .unwrap();
            assert!(
                mapped
                    .image
                    .original_intents
                    .port_addresses(samples[0].port)
                    .any(|address| address == &alias)
            );
            let ambiguous = read(&mapped, samples.each_ref()).unwrap();
            assert!(!ambiguous.contains(&pair));
            assert!(
                ambiguous
                    .iter()
                    .any(|pair| { matches!(pair[0], OriginalGeometryLocation::NativeSpan { .. }) })
            );
        }
    }
}
