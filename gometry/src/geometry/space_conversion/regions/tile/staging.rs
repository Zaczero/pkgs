//! Request-borrowed rational source stages for one joint grid invocation.
//!
//! The existing region plan owns the selected source view, native correspondence
//! and suspended image. Its tile phase owns the prepared sampling capability,
//! which borrows the actual held request and cannot escape that request's loan.

use std::cell::Cell;

use super::super::source_preparation::{PreparedSourceImage, SourcePreparation, prepare_source};
use super::super::{RegionBase, RegionPlan, RegionProposal, RegionWalks, RequiredAdmission};
use super::{
    CartesianSamplingQuality, ConversionPrecision, GeodesicMetric, MappedRegionState,
    PreparedCoordinateSampling, RefinementGoal, RegionAccounts, RegionSource, RegionSourceSeed,
    Result, SourceArcContext, SourceView, TilePosition, TileRegionMapping, TileSourceImage,
    TopologyDomain,
};
use crate::geometry::embedding_completion::mapped::ChordFraction;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::topology::SphericalCarrierStation;

/// Tile-specific phase of the existing owned source/image plan.
///
/// Sampling is prepared once and borrowed on resumption. Coordinates and source
/// requests remain provisional until the enclosing held request's final guard.
pub(in crate::geometry::space_conversion::regions) struct TileStage<'pass, 'request> {
    /// Successful source-bound setup shared by every live-image resumption.
    preparation: TilePreparation<'pass, 'request>,
    /// Current admitted base or the same image's unresolved mandatory work.
    state: TileImageState,
}

/// Readiness of this source image, independently of a joint construction.
pub(super) type TileImageState = RequiredAdmission<RegionBase, RegionProposal>;

/// Consume qualification output without giving pending work an admitted base.
pub(super) fn image_state(result: RequiredAdmission<RegionWalks>) -> TileImageState {
    result
        .map_admitted(|walks| RegionBase { walks })
        .map_pending(|walks| RegionProposal { walks })
}

/// Sampling applicability and observations for one still-live source image.
struct TilePreparation<'pass, 'request> {
    /// Whole-operation sampling bound to the same actual held request.
    sampling: PreparedCoordinateSampling<'pass, 'request>,
    /// The tile frame and positional objective used for this assignment.
    precision: &'pass ConversionPrecision,
    /// Actual observation facts accumulated by all phases of this image.
    quality: Cell<CartesianSamplingQuality>,
}

impl<'pass, 'request> SourcePreparation<'pass, 'request> for TilePreparation<'pass, 'request> {
    type Position = TilePosition;
    type Mapping<'setup>
        = TileRegionMapping<'setup, 'request>
    where
        Self: 'setup;

    fn new<C: RegionSource>(
        seed: &RegionSourceSeed<'pass, 'request, C>,
        precision: &'pass ConversionPrecision,
    ) -> Result<Self> {
        debug_assert!(matches!(
            seed.coordinates.target_domain(),
            TopologyDomain::Cartesian
        ));
        let sampling = match seed.coordinates.source_domain() {
            TopologyDomain::Cartesian => PreparedCoordinateSampling::new(
                seed.coordinates,
                super::super::cartesian_source_bounds(&seed.complex)?,
            )?,
            TopologyDomain::Chart(_) => {
                PreparedCoordinateSampling::for_chart_tile(seed.coordinates, || {
                    seed.chart_sampling_bounds()
                })?
            },
            TopologyDomain::Spherical(_) => PreparedCoordinateSampling::Native(seed.coordinates),
        };
        Ok(Self {
            sampling,
            precision,
            quality: Cell::new(CartesianSamplingQuality::default()),
        })
    }

    fn geometry(&self) -> Self::Mapping<'_> {
        let ConversionPrecision::Tile(grid) = self.precision else {
            unreachable!("the tile stage retains its actual tile objective");
        };
        TileRegionMapping {
            sampling: self.sampling.tile(grid),
            quality: &self.quality,
            tolerance: self.precision.tolerance(),
        }
    }
}

/// Prepare and suspend one source without releasing its actual request loan.
pub(in crate::geometry::space_conversion::regions) fn prepare_tile_region<
    'pass,
    'request,
    C: RegionSource,
    Accounts: RegionAccounts,
>(
    seed: RegionSourceSeed<'pass, 'request, C>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    budget: &mut Accounts,
) -> Result<RegionPlan<C, TileStage<'pass, 'request>, TilePosition>> {
    let PreparedSourceImage {
        proposal: plan,
        preparation,
    } = prepare_source::<_, TilePreparation<'pass, 'request>>(seed, context, precision, budget)?;
    let RegionPlan {
        assignment,
        phase: RegionProposal { walks },
    } = plan;
    let (assignment, result) = assignment.with_mapping(
        preparation.geometry(),
        context,
        precision,
        budget,
        |mapped, layout, reference, admission| {
            let result = mapped.qualify_prepared(
                layout,
                reference,
                admission,
                RefinementGoal::Topology,
                walks,
            )?;
            match result {
                RequiredAdmission::Admitted(base) => {
                    mapped.refine_position(layout, reference, admission, base)
                },
                pending @ (RequiredAdmission::NeedsSource(_)
                | RequiredAdmission::NeedsConstruction(_)) => Ok(pending),
            }
        },
    )?;
    Ok(assignment.with_phase(TileStage {
        preparation,
        state: image_state(result),
    }))
}

impl<'request, C: RegionSource> RegionPlan<C, TileStage<'_, 'request>, TilePosition> {
    /// Borrow this current image's own readiness without detaching its payload.
    pub(in crate::geometry::space_conversion::regions) const fn image_admission(
        &self,
    ) -> &TileImageState {
        &self.phase.state
    }

    /// All observations in this current image, before a joint construction choice.
    pub(in crate::geometry::space_conversion::regions) fn coordinate_positions(
        &self,
    ) -> &[TilePosition] {
        self.assignment.image.points()
    }

    /// Current source-known physical node for every coordinate port.
    pub(in crate::geometry::space_conversion::regions) fn coordinate_identities(&self) -> &[usize] {
        self.assignment.image.incidence()
    }

    /// Check every boundary and closed-support site in the current image.
    /// Unselected guards supply no support; caps of selected faces do.
    pub(in crate::geometry::space_conversion::regions) fn selected_support_ports_satisfy(
        &self,
        mut check: impl FnMut(usize) -> Result<bool>,
    ) -> Result<bool> {
        let source = &self.assignment.complex;
        let selected = source.closed_geometry_selection()?;
        if selected.faces.first().copied() != Some(false) {
            return Ok(false);
        }
        for span in 0..selected.spans.len() {
            if !selected.covers_span(source, span) {
                continue;
            }
            let Some(image) = self.assignment.image.span(span) else {
                return Ok(false);
            };
            for sample in &image.samples {
                if !check(sample.port)? {
                    return Ok(false);
                }
            }
        }
        for (node, &closed) in selected.nodes.iter().enumerate() {
            if closed {
                let Ok(port) = self
                    .assignment
                    .image
                    .live
                    .binary_search(&u32::try_from(node).expect("admitted source node"))
                else {
                    return Ok(false);
                };
                if !check(port)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Complete current proof chords in their SAME source sampler namespace.
    pub(in crate::geometry::space_conversion::regions) fn coordinate_intervals(
        &self,
    ) -> Vec<super::super::RefinementInterval> {
        super::super::mapped_spans(
            self.assignment.image.span_images(),
            self.assignment.reference.roles(),
        )
        .flat_map(|(span, _, image)| {
            self.assignment
                .image
                .geometry_pairs(image)
                .map(move |samples| super::super::RefinementInterval {
                    span,
                    samples: samples.map(Clone::clone),
                })
        })
        .collect()
    }

    /// Native-original face ancestry on the rendered interval's Up-frame sides.
    ///
    /// Unavailable guard/cap ancestry remains None, including a generated view
    /// exterior. Some(0) is a genuine native-original face, never a fallback.
    pub(in crate::geometry::space_conversion::regions) fn original_interval_faces(
        &self,
        span: usize,
    ) -> [Option<u32>; 2] {
        let reverse_target = match &self.assignment.admission {
            super::super::TargetAdmission::CurvePlane => {
                // Curve injection supplies no source-to-target areal side map.
                return [None, None];
            },
            super::super::TargetAdmission::Plane { reverse_native }
            | super::super::TargetAdmission::RegionalPlane { reverse_native } => *reverse_native,
            super::super::TargetAdmission::Chart { .. }
            | super::super::TargetAdmission::Spherical { .. } => {
                unreachable!("the rational tile stage admits a Cartesian target")
            },
        };
        let dart = forward_dart(span);
        let mut faces = [dart, dart ^ 1].map(|dart| {
            self.assignment
                .complex
                .original_native_face(self.assignment.complex.left_face(dart))
        });
        if self.assignment.reference.reverse_native() != reverse_target {
            faces.reverse();
        }
        faces
    }

    /// Immutable original interval uses for a current proof chord.
    ///
    /// Both endpoint evaluators go through the same current source view and image.
    /// Qualified whole-curve laws can retain normalized original angular intent;
    /// endpoint bindings alone cannot. Missing or unmatched actual ancestry remains
    /// None; source-free guards return an empty list. No point or field is issued.
    pub(in crate::geometry::space_conversion::regions) fn original_interval_uses(
        &self,
        original: &crate::geometry::OriginalSource,
        interval: &super::super::RefinementInterval,
    ) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>>
    where
        SourceView<C>: super::super::source_location::OriginalGeometryProjection,
    {
        let image = self
            .assignment
            .image
            .span(interval.span)
            .expect("a proof interval retains its source image");
        super::super::source_location::original_image_interval_uses(
            &self.assignment.complex,
            original,
            interval.span,
            image,
            &self.assignment.image.original_intents,
            interval.samples.each_ref(),
        )
    }

    /// Exact original spherical bounds of the actual native image fragment.
    /// A derived endpoint is read as an Event; its working fraction is not a bound.
    pub(in crate::geometry::space_conversion::regions) fn spherical_fragment_uses(
        &self,
        original: &crate::geometry::OriginalSource,
        domain: &super::super::source_location::OriginalNativeDomain<'_>,
        interval: &super::super::RefinementInterval,
    ) -> Result<Option<Vec<[SphericalCarrierStation; 2]>>> {
        use super::super::SpanSampling;
        use super::super::source_location::{
            OriginalGeometryLocation, OriginalSampleProjection, SourceSampleParameter,
        };
        use super::super::source_placement::{AxisRootLocation, axis_root_location};
        use crate::geometry::OriginalSource;

        /// One prepared clock for an endpoint of the current image fragment.
        #[expect(
            clippy::large_enum_variant,
            reason = "there are only two local endpoints; retain their prepared roots without a heap allocation"
        )]
        enum Endpoint<'original, 'sample> {
            Native(&'sample SourceSampleParameter),
            Original(AxisRootLocation<'original>),
            /// A requested root without correspondence cannot use a native clock.
            Unresolved,
        }

        let (OriginalSource::Spherical(sphere), Some(image)) =
            (original, self.assignment.image.span(interval.span))
        else {
            return Ok(None);
        };
        let source = &self.assignment.complex;
        let samples = interval.samples.each_ref().map(|sample| &sample.parameter);
        let addresses = match image.sampling {
            SpanSampling::Guard => return Ok(Some(Vec::new())),
            SpanSampling::Native => [None, None],
            SpanSampling::Original(root) => samples.map(|sample| {
                sample
                    .event()
                    .is_none()
                    .then(|| OriginalGeometryLocation::Root {
                        root,
                        parameter: sample.parameter().clone(),
                    })
            }),
        };
        let prepare = |address, sample| -> Result<_> {
            Ok(if let Some(address) = address {
                axis_root_location(source, original, address, domain)?
                    .map_or(Endpoint::Unresolved, Endpoint::Original)
            } else {
                Endpoint::Native(sample)
            })
        };
        let [first_address, last_address] = addresses.each_ref();
        let [first_sample, last_sample] = samples;
        let first = prepare(first_address.as_ref(), first_sample)?;
        let last = prepare(last_address.as_ref(), last_sample)?;
        let mut complete = true;
        let mut uses = Vec::new();
        let state = source.visit_original_native_intervals(
            (interval.span as u32).wrapping_mul(2),
            |native| {
                let station = |endpoint: &Endpoint<'_, '_>| match endpoint {
                    Endpoint::Native(sample) => native.spherical_sample_station(sphere, sample),
                    Endpoint::Original(root) => root.meridian_contact(&native),
                    Endpoint::Unresolved => Ok(None),
                };
                if let (Some(first), Some(last)) = (station(&first)?, station(&last)?) {
                    uses.push([first, last]);
                } else {
                    complete = false;
                }
                Ok(())
            },
        )?;
        Ok((complete && matches!(state, OriginalSampleProjection::Complete)).then_some(uses))
    }

    /// Selected-geometry immutable-native uses of this same source/image stage.
    ///
    /// Replacement or mutable continuation requires releasing this loan first.
    /// Native geometry clocks do not acquire original Root or field authority.
    pub(in crate::geometry::space_conversion::regions) fn original_native_domain<'current>(
        &'current self,
        original: &'current crate::geometry::OriginalSource,
    ) -> Result<super::super::source_location::OriginalNativeDomain<'current>> {
        self.assignment.complex.original_native_domain(original)
    }

    /// Check actual current samplers without borrowing a different stage's domain.
    ///
    /// The native interval directory retains each surviving bank/branch use.
    /// This adds its whole-circle input law; field and ray clocks stay separate.
    pub(in crate::geometry::space_conversion::regions) fn current_circle_inputs(
        &self,
        domain: &super::super::source_location::OriginalNativeDomain<'_>,
        native_span: usize,
        circle: &super::super::source_view::SourceCircle,
    ) -> Result<bool> {
        self.assignment
            .complex
            .current_circle_inputs(domain, native_span, circle)
    }

    /// Exact tile image of a complete source box on this SAME prepared operation.
    ///
    /// This performs no coordinate execution and supplies no domain or field
    /// credit. Inapplicable/non-affine lineage remains unavailable.
    pub(in crate::geometry::space_conversion::regions) fn exact_tile_box_image(
        &self,
        lower: &[crate::geometry::ExactRational; 2],
        upper: &[crate::geometry::ExactRational; 2],
    ) -> Result<
        Option<(
            [crate::geometry::ExactRational; 2],
            [crate::geometry::ExactRational; 2],
        )>,
    > {
        let ConversionPrecision::Tile(grid) = self.phase.preparation.precision else {
            unreachable!("the tile stage retains its actual tile objective");
        };
        self.phase
            .preparation
            .sampling
            .tile(grid)
            .exact_box_image(lower, upper)
    }

    /// Invert the actual prepared Chart-to-tile law only on its proved extent.
    pub(in crate::geometry::space_conversion::regions) fn chart_fragment_preimage(
        &self,
        tile: &[[crate::geometry::ExactRational; 2]; 2],
    ) -> Result<Option<([[crate::geometry::ExactRational; 2]; 2], bool)>> {
        let ConversionPrecision::Tile(grid) = self.phase.preparation.precision else {
            unreachable!("the tile stage retains its actual tile objective");
        };
        self.phase
            .preparation
            .sampling
            .tile(grid)
            .chart_fragment_preimage(tile)
    }

    /// Resume the same source/image for a grid or field phase, then suspend it.
    ///
    /// The consumer may return owned paths, bindings or completed pixels. The
    /// returned plan retains the actual request borrow, source view and updated
    /// image; it cannot become a persistent source or a cross-request receipt.
    /// `context` and `budget` continue this original source's same query.
    pub(in crate::geometry::space_conversion::regions) fn with_tile_image<
        'access,
        'metric,
        Accounts: RegionAccounts,
        T,
    >(
        self,
        context: &SourceArcContext<'access, 'metric, GeodesicMetric>,
        budget: &mut Accounts,
        consume: impl for<'source, 'map> FnOnce(
            &mut TileSourceImage<'source, 'map, 'access, 'metric, 'request, SourceView<C>, Accounts>,
        ) -> Result<T>,
    ) -> Result<(Self, T)> {
        let RegionPlan {
            mut assignment,
            phase,
        } = self;
        let TileStage { preparation, state } = phase;
        let mapped = MappedRegionState::resume(
            assignment.image,
            &assignment.complex,
            assignment.paths.as_ref(),
            Some(&assignment.recipients),
            preparation.geometry(),
            context,
            preparation.precision,
            budget,
        );
        let mut source = TileSourceImage {
            mapped,
            state,
            reference: &assignment.reference,
            recipients: &assignment.recipients,
            layout: &assignment.layout,
            admission: &assignment.admission,
        };
        let result = consume(&mut source)?;
        assignment.image = source.mapped.suspend();
        let state = source.state;
        Ok((
            assignment.with_phase(TileStage { preparation, state }),
            result,
        ))
    }

    /// Apply inert original locations on this SAME live source preparation.
    pub(in crate::geometry::space_conversion::regions) fn insert_original_geometry<
        Accounts: super::super::RegionAccounts,
    >(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        budget: &mut Accounts,
        original: &crate::geometry::OriginalSource,
        addresses: &[super::super::source_location::OriginalGeometryLocation],
    ) -> Result<(Self, super::super::source_location::SourceCutAdmission)>
    where
        SourceView<C>: super::super::source_location::OriginalGeometryProjection,
    {
        self.with_tile_image(context, budget, |image| {
            image.insert_original_geometry(original, addresses)
        })
    }

    /// Borrow source-named cuts without resuming mapping or borrowing accounts.
    pub(in crate::geometry::space_conversion::regions) fn original_samples(
        &self,
        original: &crate::geometry::OriginalSource,
    ) -> Result<super::super::source_location::OriginalSampleSet>
    where
        SourceView<C>: super::super::source_location::OriginalGeometryProjection,
    {
        super::super::source_location::original_samples(
            &self.assignment.complex,
            self.assignment.image.span_images(),
            &self.assignment.image.original_intents,
            original,
        )
    }

    /// Insert a current sampler station and readmit the SAME held source image.
    ///
    /// All arguments must come from this unchanged stage's source grid-input
    /// visitor. Carrier identity scopes that producer; no original address,
    /// target-chord fraction or field clock is inferred from its scalar label.
    pub(in crate::geometry::space_conversion::regions) fn insert_source_station<
        Accounts: super::super::RegionAccounts,
    >(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        budget: &mut Accounts,
        span: usize,
        sampling: super::super::SpanSampling,
        carrier: Option<super::super::sampling::GeometryCarrierKey>,
        parameter: &super::super::source_location::SourceSampleParameter,
    ) -> Result<(Self, super::super::source_location::SourceCutAdmission)> {
        self.with_tile_image(context, budget, |image| {
            image.insert_source_station(span, sampling, carrier, parameter)
        })
    }

    /// Check this image's nominated coordinates on the SAME preparation/accounts.
    pub(in crate::geometry::space_conversion::regions) fn check_construction<
        Accounts: super::super::RegionAccounts,
    >(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        budget: &mut Accounts,
        coordinates: std::collections::BTreeMap<usize, [crate::geometry::ExactRational; 2]>,
    ) -> Result<(Self, super::super::construction::ConstructionCheck)> {
        self.with_tile_image(context, budget, |image| {
            image.check_construction(coordinates)
        })
    }

    /// Apply current-interval topology feedback on the same image and accounts.
    ///
    /// Intervals must come from this unchanged stage's proof chords. Hints name
    /// target-chord fractions, not original-root or native-source parameters.
    /// The returned status covers this source only; joint admission remains owed.
    pub(in crate::geometry::space_conversion::regions) fn refine_source_intervals<
        Accounts: super::super::RegionAccounts,
    >(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        budget: &mut Accounts,
        feedback: Vec<(super::super::RefinementInterval, ChordFraction)>,
    ) -> Result<(Self, super::super::source_location::SourceCutAdmission)> {
        self.with_tile_image(context, budget, |image| {
            image.refine_source_intervals(feedback)
        })
    }
}
