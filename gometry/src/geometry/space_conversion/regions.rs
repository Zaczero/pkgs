//! Selected-region images before source attributes are resolved.
//!
//! Canonical cells supply selected faces, directed boundaries and original
//! contributor identities. Mapped walks retain those identities until the shared
//! per-record resolver; ordinary Shape output never retains construction state.

use std::cell::Cell;
use std::sync::Arc;

use super::positioning::PositioningQuality;
use super::{ConversionPrecision, resolve_records};
use crate::collections::try_binary_search_by;
use crate::crs::{GeodesicMetric, InverseDomain, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::embedding_completion::areal::ProofSpan;
use crate::geometry::embedding_completion::mapped::plane::PlanePublication;
use crate::geometry::embedding_completion::mapped::{
    GeographicAdmission, GeographicRegionalAdmission, MappedGeographicReference, RegionalSite,
    plane, regional_face_feedback,
};
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::graph::support::{PolygonFaces, PolygonMembership, RowSupport};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, CellWalk, SelectedLayout, forward_dart,
    selected_layout, selected_row_layouts, try_forward_dart,
};
use crate::geometry::ordinates::{
    RequestProvenance, RequestRowInput, RootCatalog as _, RootId, RootRequest, RootSourceData,
    SourceParameterUncertainty,
};
use crate::geometry::overlay::{FrozenPlanarComplex, SelectedPlanarComplex};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::{try_dedup_by, try_sort_by};
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::sources::{OriginalScope, SourceCatalog, SourcePathKind};
use crate::geometry::topology::{
    MappedAttempt, MappedEdge, MappedPort, MappedQCandidate, MappedSampleRequest,
    RetainedSphericalSource, SelectedChartComplex, SelectedChartCut,
};
use crate::geometry::{
    Bounds, CoordinateAxes, ExactRational, Point, Shape, SourceArcContext, SourceCurve,
    TopologyDomain, topology,
};
use crate::work::Unmetered;

mod accounts;
pub(in crate::geometry::space_conversion) mod coverage;
use accounts::RegionAccounts;
pub(super) use coverage::{
    CoverageBatch, CoveragePreparation, JointTileAttempt, RetainedCoverageSource,
};
pub(crate) use coverage::{CoverageBounds, CoverageCandidateGroup, CoverageRun};
mod publication;
use publication::PublicationCause;
pub(super) mod output;
mod paths;
use paths::CurvePaths;
mod field_interest;
pub(super) use field_interest::FieldDemand;
mod recipients;
pub(super) use recipients::Recipients;
use recipients::{RecipientKind, RecipientLayout};
mod chords;
mod construction;
mod coordinates;
use chords::{omit_straight_proof_ports, retain_mapped_breaks};
mod geometry_uses;
mod source_location;
use coordinates::RegionPosition;
mod admission;
use admission::RequestedAdmission;
mod bank_accuracy;
mod domain;
mod image;
use image::RegionImage;
mod intervals;
use source_location::SourceSampleParameter;
mod native_stage;
mod planar;
mod preparation;
mod reference;
pub(in crate::geometry::space_conversion) use reference::RegionReference;
pub(super) mod sampling;
mod sewing;
mod sites;
mod source_placement;
mod source_preparation;
pub(super) use native_stage::PreparedNativeRegion;
use native_stage::{NativeRegionAdmission, NativeRegionPlan, NativeStage};
use source_preparation::{PreparedSourceImage, SourcePreparation as _};
mod source_view;
mod tile;
mod world;
use planar::{PlanarSource, PlanarSourceView};
#[cfg(test)]
pub(super) use preparation::admit_base;
pub(super) use preparation::finish_native_members;
use preparation::refine_proposal;
use sampling::{NativeSiteSampler, SourceSiteSampler};
use source_view::SourceView;
mod window;
use window::WindowSource;
mod quotient;
use quotient::{QuotientSource, SheetEnds};
mod spherical_window;
use spherical_window::{SphericalWindowSource, WindowDrawing};

pub(super) use crate::geometry::OriginalSource as CanonicalRegion;

/// Declare source families and their source-to-native transition together.
///
/// Both phases use the same family list. A consumer selects its coordinate
/// representation after source selection, without another model dispatcher.
macro_rules! region_source_families {
    ($($variant:ident($source:ty)),+ $(,)?) => {
        /// One source-linked assignment retaining its phase and coordinate representation.
        #[expect(clippy::large_enum_variant, reason = "the active assignment moves through consuming preparation phases without reallocation; all source families retain the common image and proof columns")]
        pub(super) enum PreparedRegion<Stage = RegionProposal, Position = Point> {
            Sites(sites::SitePlan<Stage, Position>),
            $($variant(RegionPlan<$source, Stage, Position>)),+
        }

        impl<Stage, Position> PreparedRegion<Stage, Position> {
            /// Whether the current source selection has no relatively open area.
            const fn source_has_no_area(&self) -> bool {
                match self {
                    Self::Sites(_) => true,
                    $(Self::$variant(plan) => matches!(plan.assignment.layout.areal, ArealLayout::Empty)),+
                }
            }

            /// Whether all source approaches retain zero positioning uncertainty.
            const fn source_has_native_positioning(&self) -> bool {
                match self {
                    Self::Sites(_) => true,
                    $(Self::$variant(plan) => match &plan.assignment.image.positioning {
                        PositioningQuality::Native => true,
                        PositioningQuality::Enclosed(radius) => radius.is_zero(),
                        PositioningQuality::Unknown => false,
                    }),+
                }
            }
        }

        /// Original support and operation obligations before target sampling.
        #[expect(clippy::large_enum_variant, reason = "one selected seed is consumed immediately by the requested representation; preparatory state is not buffered per row")]
        enum SelectedRegionSource<'map, 'request> {
            $($variant(RegionSourceSeed<'map, 'request, $source>)),+
        }
        /// Joint-invocation tile stages borrowing their actual held requests.
        #[expect(clippy::large_enum_variant, reason = "one stage per complete original Space moves through refinement and readmission; boxing here would allocate again at each consuming transition")]
        enum PreparedTileRegion<'pass, 'request> {
            $($variant(RegionPlan<$source, tile::TileStage<'pass, 'request>, super::tile::TilePosition>)),+
        }

        /// Phase-local readers borrowing each actual source/image together.
        enum PreparedGeometryReadback<'image> {
            $($variant(source_location::OriginalGeometryReadback<
                'image, 'image, SourceView<$source>, super::tile::TilePosition,
            >)),+
        }

        impl<'image> PreparedGeometryReadback<'image> {
            /// Current selected geometry, without preparing native interval ancestry.
            fn has_selected_geometry(&self) -> Result<bool> {
                match self {
                    $(Self::$variant(reader) => reader.has_selected_geometry()),+
                }
            }

            /// Preserve the same-current-source domain boundary of this reader.
            fn is_current_domain(&self, domain: &source_location::OriginalNativeDomain<'_>) -> bool {
                match self {
                    $(Self::$variant(reader) => reader.is_current_domain(domain)),+
                }
            }

            /// Resolve original intent without scanning unrelated current samples.
            fn original_observations(
                &self,
                address: &source_location::OriginalGeometryLocation,
            ) -> Result<source_location::OriginalGeometryObservations<'image, super::tile::TilePosition>> {
                match self {
                    $(Self::$variant(reader) => reader.original_observations(address)),+
                }
            }

            /// Lend all actual sampler occurrences, not just a port's position.
            fn visit_original_observations(
                &self,
                address: &source_location::OriginalGeometryLocation,
                visit: impl FnMut(
                    usize,
                    &'image super::tile::TilePosition,
                    &dyn sampling::SourceSiteSampler,
                ) -> Result<()>,
            ) -> Result<source_location::OriginalGeometryObservations<'image, super::tile::TilePosition>> {
                match self {
                    $(Self::$variant(reader) => reader.visit_original_observations(address, visit)),+
                }
            }
        }

        impl PreparedTileRegion<'_, '_> {
            /// Borrow this unchanged source/image for one readback phase.
            ///
            /// Refinement and readmission consume the stage after this reader
            /// ends; no index or image port survives into the replacement.
            fn original_readback<'phase>(
                &'phase self,
                original: &'phase crate::geometry::OriginalSource,
            ) -> PreparedGeometryReadback<'phase> {
                match self {
                    $(Self::$variant(plan) => PreparedGeometryReadback::$variant(
                        source_location::OriginalGeometryReadback::new(
                            &plan.assignment.complex, original, &plan.assignment.image,
                        ),
                    )),+
                }
            }
            /// Whether this current selection retired any original support.
            fn restricts_original_support(&self) -> bool {
                match self {
                    $(Self::$variant(plan) => plan.assignment.complex.restricts_original_support()),+
                }
            }

            /// Readiness stays attached to the current image across continuation.
            const fn image_admission(&self) -> &RequiredAdmission<RegionBase, RegionProposal> {
                match self {
                    $(Self::$variant(plan) => plan.image_admission()),+
                }
            }

            /// Current physical source identity, independent of coordinate equality.
            fn coordinate_identities(&self) -> &[usize] {
                match self {
                    $(Self::$variant(plan) => plan.coordinate_identities()),+
                }
            }

            /// Existing image port for a genuine node of this current source.
            fn current_node_port(&self, node: u32) -> Option<usize> {
                match self {
                    $(Self::$variant(plan) => plan.assignment.image.live.binary_search(&node).ok()),+
                }
            }

            /// Complete current proof chords with their source sampler limits.
            fn coordinate_intervals(&self) -> Vec<RefinementInterval> {
                match self {
                    $(Self::$variant(plan) => plan.coordinate_intervals()),+
                }
            }

            /// Check all boundary and closed support ports in the actual current image.
            fn selected_support_ports_satisfy(
                &self,
                check: impl FnMut(usize) -> Result<bool>,
            ) -> Result<bool> {
                match self {
                    $(Self::$variant(plan) => plan.selected_support_ports_satisfy(check)),+
                }
            }

            /// Native-original ancestry on the actual rendered Up-frame sides.
            fn original_interval_faces(&self, span: usize) -> [Option<u32>; 2] {
                match self {
                    $(Self::$variant(plan) => plan.original_interval_faces(span)),+
                }
            }

            /// Recover immutable original uses of this current source interval.
            fn original_interval_uses(
                &self,
                original: &crate::geometry::OriginalSource,
                interval: &RefinementInterval,
            ) -> Result<Option<Vec<[source_location::OriginalGeometryLocation; 2]>>> {
                match self {
                    $(Self::$variant(plan) => plan.original_interval_uses(original, interval)),+
                }
            }

            /// Exact spherical bounds of the actual held native image fragment.
            fn spherical_fragment_uses(
                &self,
                original: &crate::geometry::OriginalSource,
                domain: &source_location::OriginalNativeDomain<'_>,
                interval: &RefinementInterval,
            ) -> Result<Option<Vec<[crate::geometry::topology::SphericalCarrierStation; 2]>>> {
                match self {
                    $(Self::$variant(plan) => plan.spherical_fragment_uses(original, domain, interval)),+
                }
            }

            /// Selected-geometry native-original domains on this same stage.
            fn original_native_domain<'current>(
                &'current self,
                original: &'current crate::geometry::OriginalSource,
            ) -> Result<source_location::OriginalNativeDomain<'current>> {
                match self {
                    $(Self::$variant(plan) => plan.original_native_domain(original)),+
                }
            }

            /// Current input-bank/locus relation for a qualified original circle.
            fn current_circle_inputs(
                &self,
                domain: &source_location::OriginalNativeDomain<'_>,
                native_span: usize,
                circle: &source_view::SourceCircle,
            ) -> Result<bool> {
                match self {
                    $(Self::$variant(plan) => plan.current_circle_inputs(
                        domain, native_span, circle,
                    )),+
                }
            }

            /// Check a complete candidate on each original source's actual stage.
            fn check_construction<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
            ) -> Result<(Self, construction::ConstructionCheck)> {
                match self {
                    $(Self::$variant(plan) => plan.check_construction(context, budget, coordinates)
                        .map(|(plan, check)| (Self::$variant(plan), check))),+
                }
            }

            /// Refine current proof intervals on the same held preparation.
            ///
            /// Hints are target-chord fractions. Source sampler stations and
            /// original-field inputs remain owned by the mapper.
            fn refine_source_intervals<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                feedback: Vec<(RefinementInterval, crate::geometry::embedding_completion::mapped::ChordFraction)>,
            ) -> Result<(Self, source_location::SourceCutAdmission)> {
                match self {
                    $(Self::$variant(plan) => plan.refine_source_intervals(context, budget, feedback)
                        .map(|(plan, admission)| (Self::$variant(plan), admission))),+
                }
            }

            /// Insert an issued current-sampler station on this same preparation.
            ///
            /// Its span, clock and carrier belong to this unchanged source.
            /// Readmission covers this source only; joint construction is owed.
            fn insert_source_station<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                span: usize,
                sampling: SpanSampling,
                carrier: Option<sampling::GeometryCarrierKey>,
                parameter: &source_location::SourceSampleParameter,
            ) -> Result<(Self, source_location::SourceCutAdmission)> {
                match self {
                    $(Self::$variant(plan) => plan.insert_source_station(
                        context, budget, span, sampling, carrier, parameter,
                    ).map(|(plan, admission)| (Self::$variant(plan), admission))),+
                }
            }

            /// Borrow all current observations for a joint construction nomination.
            fn coordinate_positions(&self) -> &[super::tile::TilePosition] {
                match self {
                    $(Self::$variant(plan) => plan.coordinate_positions()),+
                }
            }

            /// Exact preimage on this same qualified held Chart-to-tile sheet.
            fn chart_fragment_preimage(&self, tile: &[[ExactRational; 2]; 2]) -> Result<Option<([[ExactRational; 2]; 2], bool)>> {
                match self {
                    $(Self::$variant(plan) => plan.chart_fragment_preimage(tile)),+
                }
            }

            /// Complete exact source-box image on this same prepared rendering map.
            fn exact_tile_box_image(
                &self,
                lower: &[ExactRational; 2],
                upper: &[ExactRational; 2],
            ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
                match self {
                    $(Self::$variant(plan) => plan.exact_tile_box_image(lower, upper)),+
                }
            }

            /// Insert immutable original intent through this same live source stage.
            fn insert_original_geometry<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                original: &crate::geometry::OriginalSource,
                addresses: &[source_location::OriginalGeometryLocation],
            ) -> Result<(Self, source_location::SourceCutAdmission)> {
                match self {
                    $(Self::$variant(plan) => plan.insert_original_geometry(
                        context, budget, original, addresses,
                    ).map(|(plan, admission)| (Self::$variant(plan), admission))),+
                }
            }

            /// Borrow immutable-original stations without resuming the mapper.
            fn original_samples(
                &self,
                original: &crate::geometry::OriginalSource,
            ) -> Result<source_location::OriginalSampleSet> {
                match self {
                    $(Self::$variant(plan) => plan.original_samples(original)),+
                }
            }

            /// Collect original polygon paths while retaining the actual stage.
            fn collect_polygons<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
            ) -> Result<(Self, Option<tile::PolygonGridInput>)> {
                match self {
                    $(Self::$variant(plan) => plan.with_tile_image(
                        context, budget, |image| image.collect_bounded_original_polygons(),
                    ).map(|(plan, paths)| (Self::$variant(plan), paths))),+
                }
            }

            /// Collect a checked joint drawing while retaining original field inputs.
            ///
            /// The borrowed table replaces only continuous downward-tile port
            /// coordinates for fill and eligibility paths. Source bindings and
            /// observations stay on the same image for the subsequent shared-grid
            /// and final-field pass.
            fn collect_polygons_with_candidate<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                candidate: &construction::CheckedConstruction<[ExactRational; 2]>,
            ) -> Result<(Self, Option<tile::PolygonGridInput>)> {
                match self {
                    $(Self::$variant(plan) => plan.with_tile_image(
                        context, budget, |image| {
                            image.collect_bounded_original_polygons_with_candidate(candidate)
                        },
                    ).map(|(plan, paths)| (Self::$variant(plan), paths))),+
                }
            }

            /// Finish final original fields on this same request-borrowed stage.
            #[cfg(test)]
            fn finish_polygon_fields<'visits, Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                bindings: &tile::PolygonGridBindings,
                visits: impl IntoIterator<Item = (
                    usize,
                    &'visits crate::geometry::tile_grid::GridSourceVisit,
                    &'visits crate::geometry::tile_grid::GridSourceEdge,
                )>,
            ) -> Result<Self> {
                self.finish_polygon_fields_with_endpoints(context, budget, bindings, visits.into_iter().map(|(path, visit, edge)| (path, visit, edge, false)))
            }

            fn finish_polygon_fields_with_endpoints<'visits, Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                budget: &mut Accounts,
                bindings: &tile::PolygonGridBindings,
                visits: impl IntoIterator<Item = (
                    usize,
                    &'visits crate::geometry::tile_grid::GridSourceVisit,
                    &'visits crate::geometry::tile_grid::GridSourceEdge,
                    bool,
                )>,
            ) -> Result<Self> {
                match self {
                    $(Self::$variant(plan) => plan.with_tile_image(
                        context, budget, |image| image.finish_polygon_fields_with_endpoints(bindings, visits),
                    ).map(|(plan, ())| Self::$variant(plan))),+
                }
            }
        }

        impl<Position: RegionPosition> PreparedRegion<RegionProposal, Position> {
            /// Insert original intent without replacing this prepared image's setup.
            fn insert_original_geometry<G: RegionMapping<Error = crate::error::Error, Position = Position>>(
                self,
                geometry: G,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &ConversionPrecision,
                budget: &mut impl RegionAccounts,
                original: &crate::geometry::OriginalSource,
                addresses: &[source_location::OriginalGeometryLocation],
            ) -> Result<(Self, source_location::SourceCutAdmission)> {
                match self {
                    Self::Sites(mut plan) => {
                        let admission = plan.insert_original_geometry(original, addresses)?;
                        Ok((Self::Sites(plan), admission))
                    },
                    $(Self::$variant(plan) => source_location::insert_source_geometry(
                        plan, geometry, context, precision, budget, original, addresses,
                    ).map(|(plan, admission)| (Self::$variant(plan), admission))),+
                }
            }

            /// Check a whole nominated assignment through the same source checker.
            fn check_construction<G: RegionMapping<Error = crate::error::Error, Position = Position>>(
                self,
                geometry: G,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &ConversionPrecision,
                budget: &mut impl RegionAccounts,
                coordinates: std::collections::BTreeMap<usize, Position::Coordinates>,
            ) -> Result<(Self, construction::CandidateCheck<Position::Coordinates>)>
            where Position::Coordinates: Clone
            {
                match self {
                    Self::Sites(plan) => {
                        debug_assert!(coordinates.is_empty(), "site-only images issue no span construction table");
                        let check = plan.construction_status();
                        Ok((Self::Sites(plan), check))
                    },
                    $(Self::$variant(plan) => construction::check(
                        plan, geometry, context, precision, budget, coordinates,
                    ).map(|(plan, check)| (Self::$variant(plan), check))),+
                }
            }
        }

        impl PreparedRegion<NativeStage<'_, '_, RegionProposal>> {
            /// Reinsert required original stations on this unchanged native image.
            fn retry_original_geometry(
                self,
                original: &crate::geometry::OriginalSource,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &ConversionPrecision,
                budget: &mut ExpansionBudget,
            ) -> Result<(Self, RefinementProgress)> {
                match self {
                    Self::Sites(mut plan) => {
                        let progress = plan.retry_original_geometry(original)?;
                        Ok((Self::Sites(plan), progress))
                    },
                    $(Self::$variant(plan) => preparation::retry_native_source(
                        plan, original, context, precision, budget,
                    ).map(|(plan, progress)| (Self::$variant(plan), progress))),+
                }
            }
        }

        impl<'pass, 'request> SelectedRegionSource<'pass, 'request> {
            /// Prepare one actual representation through common source admission.
            fn prepare_with<F: source_preparation::SourcePreparation<'pass, 'request>>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &'pass ConversionPrecision,
                requested_image: &'pass super::RequestedImage,
                budget: &mut impl RegionAccounts,
            ) -> Result<(PreparedRegion<RegionProposal, F::Position>, F)> {
                match self {
                    $(Self::$variant(mut seed) => {
                        seed.requested_image = requested_image;
                        source_preparation::prepare_source::<_, F>(
                            seed, context, precision, budget,
                        ).map(|PreparedSourceImage { proposal, preparation }| (PreparedRegion::$variant(proposal), preparation))
                    }),+
                }
            }

            /// Prepare actual tile positions without ending the request loan.
            fn prepare_tile<Accounts: RegionAccounts>(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &'pass ConversionPrecision,
                requested_image: &'pass super::RequestedImage,
                budget: &mut Accounts,
            ) -> Result<PreparedTileRegion<'pass, 'request>> {
                match self {
                    $(Self::$variant(mut seed) => {
                        seed.requested_image = requested_image;
                        tile::prepare_tile_region(
                        seed, context, precision, budget,
                     ).map(PreparedTileRegion::$variant)
                    }),+
                }
            }
            /// Lend selected original inputs before consuming Source preparation.
            fn visit_geometry_witnesses<T>(
                &self,
                visit: &mut impl FnMut(Point) -> std::ops::ControlFlow<T>,
            ) -> Result<std::ops::ControlFlow<T>> {
                match self {
                    $(Self::$variant(seed) => seed.visit_geometry_witnesses(visit)),+
                }
            }

            /// Run the native consumer on the same selected original and request.
            fn prepare_native(
                self,
                context: &SourceArcContext<'_, '_, GeodesicMetric>,
                precision: &'pass ConversionPrecision,
                requested_image: &'pass super::RequestedImage,
                budget: &mut ExpansionBudget,
            ) -> Result<PreparedNativeRegion<'pass, 'request>> {
                match self {
                    $(Self::$variant(mut seed) => {
                        seed.requested_image = requested_image;
                        prepare_native_region(
                        seed, context, precision, budget,
                    ).map(PreparedRegion::$variant)
                    }),+
                }
            }
        }
    };
}

region_source_families! {
    Planar(PlanarSource),
    PlanarView(PlanarSourceView),
    PlanarWindow(WindowSource<PlanarSource>),
    ChartWindow(WindowSource<SelectedChartCut>),
    SphericalWindow(SphericalWindowSource),
    PlanarQuotient(QuotientSource<PlanarSource>),
    Chart(Arc<SelectedChartComplex>),
    ChartCut(SelectedChartCut),
    Spherical(Arc<RetainedSphericalSource>),
    SphericalAtlas(WindowDrawing),
}

/// Domain-admitted actual observations before literal target embedding admission.
pub(super) struct RegionProposal {
    /// Planned source-linked publication; it is not yet an admitted target Shape.
    walks: RegionWalks,
}

/// A complete literal target base retained before optional positional work.
pub(super) struct RegionBase {
    walks: RegionWalks,
}

/// One current source and its same-request target coordinate assignment.
struct RegionAssignment<C, P = Point> {
    complex: SourceView<C>,
    layout: SelectedLayout,
    /// Original recipient layouts in the one shared native site namespace.
    recipients: Recipients,
    reference: RegionReference,
    admission: TargetAdmission,
    image: RegionImage<P>,
    /// Original line occurrences, separate from shared geometric support.
    paths: Option<CurvePaths>,
}

/// A current assignment and its pending work or admitted publication base.
pub(super) struct RegionPlan<C, Stage = RegionProposal, P = Point> {
    assignment: RegionAssignment<C, P>,
    phase: Stage,
}

/// A revised proposal together with the outcome that determines its next use.
type RegionContinuation<C, P, Outcome> = (RegionPlan<C, RegionProposal, P>, Outcome);

impl<C, P> RegionAssignment<C, P> {
    /// Transfer this complete source/image into its next consuming phase.
    const fn with_phase<Stage>(self, phase: Stage) -> RegionPlan<C, Stage, P> {
        RegionPlan {
            assignment: self,
            phase,
        }
    }
}

impl<C: RegionSource, P> RegionAssignment<C, P> {
    /// Run one phase on this same source/image and retire its borrowed context.
    ///
    /// Successful and pending outcomes retain every image column and source
    /// association. An execution error drops the current attempt; it never
    /// returns a partially updated assignment for publication.
    fn with_mapping<G: RegionMapping<Position = P>, Accounts: RegionAccounts, T>(
        mut self,
        geometry: G,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Accounts,
        consume: impl FnOnce(
            &mut MappedRegionState<'_, '_, '_, '_, SourceView<C>, G, Accounts>,
            &SelectedLayout,
            &RegionReference,
            &TargetAdmission,
        ) -> Result<T, G::Error>,
    ) -> Result<(Self, T), G::Error> {
        let mut mapped = MappedRegionState::resume(
            self.image,
            &self.complex,
            self.paths.as_ref(),
            Some(&self.recipients),
            geometry,
            context,
            precision,
            budget,
        );
        let result = consume(&mut mapped, &self.layout, &self.reference, &self.admission)?;
        self.image = mapped.suspend();
        Ok((self, result))
    }
}

/// Selected original support before a target coordinate table is allocated.
///
/// The source view owns native incidence and sampler identity. Field rows and
/// line occurrences retain that same catalog; choosing a coordinate
/// representation must not rebuild either from a mapped Shape. This seed is
/// operation-local. Its admission payload changes only through consuming source
/// qualification; literal target construction remains a later image phase.
struct RegionSourceSeed<'map, 'request, C, Admission = RequestedAdmission> {
    /// The actual operation whose source view and cut obligations were selected.
    coordinates: &'map SpaceCoordinateRequest<'request>,
    /// Caller-owned target work extent, distinct from source windows and accuracy.
    requested_image: &'map super::RequestedImage,
    /// The consumer's field geometry demand, retained across source replacement.
    field_demand: FieldDemand,
    complex: SourceView<C>,
    layout: SelectedLayout,
    /// Original recipients in this seed's shared native source namespace.
    recipients: Recipients,
    reference: RegionReference,
    admission: Admission,
    live: Vec<u32>,
    requests: Vec<RequestRowInput>,
    paths: Option<CurvePaths>,
    axes: CoordinateAxes,
}

impl<'map, 'request, C: RegionSource> RegionSourceSeed<'map, 'request, C> {
    /// Cover the actual Chart geometry of this source attempt for affine sampling.
    /// Use the same directed recipes as image staging, including proof walls.
    /// An unbounded face or unavailable use declines the optional loan. Field-only
    /// demand remains independently admitted and does not enlarge this sheet.
    fn chart_sampling_bounds(&self) -> Result<Option<crate::geometry::Bounds>> {
        let source = &self.complex;
        if matches!(self.layout.areal, ArealLayout::Full) {
            return Ok(None);
        }
        let current = source.current_bank_envelopes()?;
        let support = match (&current, &self.admission) {
            (Some(support), _)
            | (
                None,
                RequestedAdmission::Deferred(admission::SourceObligations::Inspect {
                    support, ..
                }),
            ) => support.as_slice(),
            (None, _) if self.reference.exterior().is_some() => &[],
            (None, _) => return Ok(None),
        };
        let mut bounds: Option<crate::geometry::Bounds> = None;
        let mut include = |cover| {
            bounds = Some(bounds.map_or(cover, |mut prior| {
                prior.include_bounds(cover);
                prior
            }));
        };
        for cover in support {
            let crate::geometry::SourceEnvelope::Coordinates(cover) = cover else {
                return Ok(None);
            };
            include(*cover);
        }
        for (span, role) in self.reference.roles().iter().enumerate() {
            if matches!(role, ProofSpan::Omitted) {
                continue;
            }
            let dart = try_forward_dart(span)?;
            let (sampling, [first, last]) = if source.proof_only_span(dart) {
                (SpanSampling::Guard, [
                    ExactRational::zero(),
                    ExactRational::one(),
                ])
            } else {
                source_span_sampling(source, dart, source_span_primary(source, dart)?)?
            };
            let limits = [
                SourceSampleParameter::endpoint(false, first),
                SourceSampleParameter::endpoint(true, last),
            ];
            let Some(cover) =
                source.source_interval_coordinate_cover(dart, sampling, limits.each_ref())?
            else {
                return Ok(None);
            };
            include(cover);
        }
        for &node in self
            .recipients
            .rows
            .iter()
            .map(|row| &row.layout)
            .chain(&self.recipients.polygons)
            .flat_map(|layout| &layout.points)
        {
            let Some(cover) = source_view::geometry_positioning_cover(&source.site_sampler(node))?
            else {
                return Ok(None);
            };
            include(cover);
        }
        Ok(bounds)
    }

    /// Execute selected original endpoint inputs without admitting a target image.
    ///
    /// Keep required-input errors even after a consumer has enough witnesses:
    /// every eligible endpoint's actual geometry leaves are evaluated, and no
    /// field or guard-only site enters the lower bound. Original node identity,
    /// written ingress spelling and native placement must agree.
    fn visit_geometry_witnesses<T>(
        &self,
        visit: &mut impl FnMut(Point) -> std::ops::ControlFlow<T>,
    ) -> Result<std::ops::ControlFlow<T>> {
        use std::ops::ControlFlow;

        if !self.coordinates.can_map_sample_xy()? {
            return Ok(ControlFlow::Continue(()));
        }
        let mut nodes = self.layout.points.clone();
        for walk in &self.layout.lines {
            nodes.extend(walk.nodes(&self.complex));
        }
        if let ArealLayout::Boundaries(walks) = &self.layout.areal {
            for (_, walk) in walks {
                nodes.extend(walk.nodes(&self.complex));
            }
        }
        nodes.sort_unstable();
        nodes.dedup();
        let originals = self.complex.request_nodes(&nodes, self.axes)?;
        let mut proof = None;
        for (node, original) in nodes.into_iter().zip(originals) {
            let mut written = Vec::new();
            for request in original.requests {
                let selected = self.complex.original_endpoints(node, request.root())?;
                let points = match self.complex.source_catalog().source_root(request.root()) {
                    Some(RootSourceData::Point(point)) => [point; 2],
                    Some(
                        RootSourceData::PlanarEdge(points)
                        | RootSourceData::ChartEdge { points, .. }
                        | RootSourceData::SphericalEdge { points, .. },
                    ) => points,
                    None => continue,
                };
                for (point, selected) in points.into_iter().zip(selected) {
                    if selected {
                        written.push([
                            self.coordinates
                                .source_coordinate_sheet()
                                .longitude(point.x)?
                                .to_bits(),
                            point.y.to_bits(),
                        ]);
                    }
                }
            }
            if written.is_empty() {
                continue;
            }
            sampling::try_for_each_geometry_use(&self.complex.site_sampler(node), |leaf| {
                if !matches!(leaf.positioning(), sampling::SourcePositioning::Native) {
                    return Ok(());
                }
                let point = leaf.sample_xy()?;
                let exact = leaf.sample_exact_xy()?;
                if !written.contains(&[point.x.to_bits(), point.y.to_bits()])
                    || exact
                        != [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ]
                {
                    return Ok(());
                }
                let image = self.coordinates.map_sample_xy(point)?;
                if proof.is_none()
                    && let ControlFlow::Break(value) = visit(image)
                {
                    proof = Some(value);
                }
                Ok(())
            })?;
        }
        Ok(proof.map_or(ControlFlow::Continue(()), ControlFlow::Break))
    }

    /// Establish native recipients without evaluating their target coordinates.
    fn new_view(
        complex: SourceView<C>,
        mut layout: SelectedLayout,
        mut reference: RegionReference,
        admission: RequestedAdmission,
        axes: CoordinateAxes,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        field_demand: FieldDemand,
    ) -> Result<Self> {
        reference.order_rings(&complex, &mut layout)?;
        let all_nodes = (0..complex.node_count())
            .map(|node| node as u32)
            .collect::<Vec<_>>();
        let mut originals = complex.request_nodes(&all_nodes, axes)?;
        let recipients = Recipients::build(
            &complex,
            &all_nodes,
            &originals,
            Some(&reference),
            coordinates.source_coordinate_sheet(),
            field_demand,
        )?;
        drop(all_nodes);
        reference.include_members(&complex, &recipients)?;
        let mut live = Vec::new();
        for layout in recipients
            .rows
            .iter()
            .map(|row| &row.layout)
            .chain(&recipients.polygons)
        {
            if let ArealLayout::Boundaries(walks) = &layout.areal {
                live.extend(walks.iter().flat_map(|(_, walk)| walk.nodes(&complex)));
            }
            live.extend(layout.lines.iter().flat_map(|walk| walk.nodes(&complex)));
            live.extend(layout.points.iter().copied());
        }
        recipients.fields.enroll(&complex, &mut live);
        for (span, role) in reference.roles().iter().enumerate() {
            if !matches!(role, ProofSpan::Omitted) {
                live.extend(complex.span_nodes(span));
            }
        }
        live.sort_unstable();
        live.dedup();
        let requests = live
            .iter()
            .map(|&node| {
                #[expect(clippy::indexing_slicing, reason = "all enrolled original field recipients belong to this source node census")]
                let original = &mut originals[node as usize];
                std::mem::replace(original, RequestRowInput {
                    axes: CoordinateAxes::XY,
                    requests: Vec::new(),
                })
            })
            .collect::<Vec<_>>();
        drop(originals);
        let needs_paths = complex
            .source_catalog()
            .paths
            .iter()
            .any(|path| matches!(path.kind, SourcePathKind::Line { .. }))
            || recipients
                .rows
                .iter()
                .filter(|row| row.kind == RecipientKind::Region)
                .take(2)
                .count()
                > 1;
        let paths = needs_paths
            .then(|| CurvePaths::build(&complex, &recipients.rows, &live, &requests))
            .transpose()?;
        Ok(Self {
            coordinates,
            requested_image: &super::RequestedImage::Whole,
            field_demand,
            complex,
            layout,
            recipients,
            reference,
            admission,
            live,
            requests,
            paths,
            axes,
        })
    }
}

/// Literal target owner and source-established open or closed reference.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion) enum TargetAdmission {
    /// Complete nonareal support has an admitted native domain and curve-only bank.
    /// Final publication still checks every supplied chord and isolated point.
    CurvePlane,
    Plane {
        reverse_native: bool,
    },
    /// Compact source support has an independently admitted finite regular image.
    RegionalPlane {
        reverse_native: bool,
    },
    Chart {
        frame: GeographicFrame,
        anchor: MappedGeographicReference,
    },
    Spherical {
        frame: GeographicFrame,
        anchor: MappedGeographicReference,
    },
}

pub(in crate::geometry::space_conversion) enum AdmittedRegion {
    Ordinary,
    RegionalPlane(PlanePublication),
}

/// Geometry evaluation for a target image or a source-only chart drawing.
///
/// A source chart retains the original frame and executes no CRS operation.
/// Original-record transformation and publication still require the actual
/// coordinate owner at their own boundary.
#[derive(Clone, Copy)]
enum RegionGeometry<'map, 'request> {
    Operation(RegionOperation<'map, 'request>),
    SourceChart(GeographicFrame),
}

/// One actual executor with an optional orientation-preserving tile frame.
#[derive(Clone, Copy)]
enum RegionOperation<'map, 'request> {
    World(&'map SpaceCoordinateRequest<'request>),
    Tile(super::TileSampling<'map, 'request>),
}

impl<'request> std::ops::Deref for RegionOperation<'_, 'request> {
    type Target = SpaceCoordinateRequest<'request>;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::World(coordinates) => coordinates,
            Self::Tile(sampling) => sampling.coordinate_request(),
        }
    }
}

impl RegionOperation<'_, '_> {
    fn target_domain(self) -> TopologyDomain {
        match self {
            Self::World(coordinates) => coordinates.target_domain(),
            Self::Tile(_) => TopologyDomain::Cartesian,
        }
    }

    fn map_sample_xy(self, point: Point) -> Result<Point> {
        match self {
            Self::World(coordinates) => coordinates.map_sample_xy(point),
            Self::Tile(sampling) => sampling.publication_geometry_point(&[
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]),
        }
    }

    fn map_exact_xy(self, point: &[ExactRational; 2]) -> Result<Point> {
        match self {
            Self::World(coordinates) => {
                coordinates.map_sample_xy(Point::new_raw_xy(point[0].round()?, point[1].round()?))
            },
            Self::Tile(sampling) => sampling.publication_geometry_point(point),
        }
    }
}

impl<'map, 'request> RegionGeometry<'map, 'request> {
    /// Bind the output objective without changing actual operation selection.
    fn operation(
        coordinates: &'map SpaceCoordinateRequest<'request>,
        sampling: Option<super::TileSampling<'map, 'request>>,
    ) -> Self {
        Self::Operation(sampling.map_or(RegionOperation::World(coordinates), RegionOperation::Tile))
    }
}

/// Lower and upper rational XY bounds in one mapping's actual target frame.
type ExactTargetBox = ([ExactRational; 2], [ExactRational; 2]);

/// Coordinate sampling and publication effects of one admitted operation phase.
///
/// A phase provider can return source-domain feedback without disguising it as a
/// failed coordinate or changing the error contract of ordinary publication.
/// Exact-source hooks default to ordinary observations; a conditioned operation
/// preserves available Cartesian geometry before its target affine.
/// Computational source drawings borrow the same accounts but publish no
/// records; only an operation's output image consumes publication credit.
trait RegionMapping: Copy {
    type Error: From<crate::error::Error>;
    type Position: RegionPosition;

    fn target_domain(self) -> TopologyDomain;
    /// Original stations required before drawing a discontinuous output map.
    fn cut_stations(
        self,
        _ends: [&Self::Position; 2],
        _source: impl FnOnce() -> Result<[Point; 2]>,
        _sample: impl FnMut(f64) -> Result<Self::Position, Self::Error>,
    ) -> Result<Vec<(f64, Self::Position)>, Self::Error> {
        Ok(Vec::new())
    }
    fn map_sample_xy(self, point: Point) -> std::result::Result<Self::Position, Self::Error>;
    fn map_source_site(
        self,
        sampler: &(impl SourceSiteSampler + ?Sized),
    ) -> std::result::Result<Self::Position, Self::Error> {
        self.map_sample_xy(sampler.sample_xy()?)
    }
    /// Native stencil nominations on a straight source-coordinate segment.
    /// Availability concerns subdivision only, never selected-image absence.
    fn grid_subdivision(
        self,
        source: [Point; 2],
    ) -> std::result::Result<crate::crs::GridSubdivision, Self::Error>;
    /// Absence of grid stages in this actual held operation, without sample evidence.
    fn has_no_grid_stages(self) -> std::result::Result<bool, Self::Error>;
    fn is_raw_web_mercator_forward(self) -> bool;
    /// Whether refinement creates final output records in the supplied accounts.
    fn publishes_records(self) -> bool;

    fn preserves_exact_source(self) -> bool {
        false
    }

    /// Complete coordinate-box image qualified for this position's actual frame.
    ///
    /// Missing capability stays unknown. Native-output boxes cannot stand in
    /// for rational raw-finalization ranges or confer domain/continuity credit.
    fn exact_source_box_image(
        self,
        _lower: &[ExactRational; 2],
        _upper: &[ExactRational; 2],
    ) -> std::result::Result<Option<ExactTargetBox>, Self::Error> {
        Ok(None)
    }

    fn map_exact_xy(
        self,
        point: &[ExactRational; 2],
    ) -> std::result::Result<Self::Position, Self::Error> {
        self.map_sample_xy(Point::new_raw_xy(point[0].round()?, point[1].round()?))
    }

    /// Bound source placement in this representation's positional objective units.
    ///
    /// None is explicit unavailable evidence, never an ordinary/native position.
    /// Complete conditional enclosures confer no domain, continuity, selected-side
    /// or original-field admission. The SAME sampler lends an authentic source
    /// seed when an applicable range provider requires one; box corners do not.
    fn positioning_error_squared(
        self,
        _point: &Self::Position,
        _sampler: &impl SourceSiteSampler,
        _lower: &[ExactRational; 2],
        _upper: &[ExactRational; 2],
        _precision: &ConversionPrecision,
    ) -> std::result::Result<Option<ExactRational>, Self::Error> {
        Ok(None)
    }

    /// Establish that image coordinates use the held request's target frame.
    ///
    /// Computational and conditioned frames keep native WORLD bounds unavailable.
    fn native_world_frame(self) -> bool {
        false
    }
}

impl RegionMapping for RegionGeometry<'_, '_> {
    type Error = crate::error::Error;
    type Position = Point;

    fn has_no_grid_stages(self) -> Result<bool> {
        match self {
            Self::SourceChart(_) => Ok(true),
            Self::Operation(operation) => {
                let proof = operation.no_grid_stages()?;
                if let Some(proof) = proof {
                    proof.check()?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            },
        }
    }

    fn target_domain(self) -> TopologyDomain {
        match self {
            Self::Operation(coordinates) => coordinates.target_domain(),
            Self::SourceChart(frame) => TopologyDomain::Chart(frame),
        }
    }

    fn cut_stations(
        self,
        ends: [&Point; 2],
        source: impl FnOnce() -> Result<[Point; 2]>,
        sample: impl FnMut(f64) -> Result<Point>,
    ) -> Result<Vec<(f64, Point)>> {
        if let Self::Operation(RegionOperation::World(coordinates)) = self
            && coordinates.cut_center().is_some()
            && let TopologyDomain::Chart(frame) = self.target_domain()
        {
            let turns = coordinates.inverse_partitions(source)?;
            return coordinates::seam_stations(frame, ends, turns, sample);
        }
        Ok(Vec::new())
    }

    fn map_sample_xy(self, point: Point) -> Result<Point> {
        match self {
            Self::Operation(coordinates) => coordinates.map_sample_xy(point),
            Self::SourceChart(_) => Ok(point.to_xy()),
        }
    }

    fn map_source_site(self, sampler: &(impl SourceSiteSampler + ?Sized)) -> Result<Point> {
        if let Self::Operation(RegionOperation::World(coordinates)) = self
            && let Some(cut) = coordinates.shifted_mercator()
            && cut.partition().is_some()
            && let Some(piece) = sampler.bank_piece()?
        {
            return cut.project(coordinates, sampler.sample_xy()?, Some(piece));
        }
        self.map_sample_xy(sampler.sample_xy()?)
    }

    fn grid_subdivision(self, source: [Point; 2]) -> Result<crate::crs::GridSubdivision> {
        match self {
            Self::Operation(operation) => operation.grid_subdivision(source),
            Self::SourceChart(_) => Ok(crate::crs::GridSubdivision::Known(Vec::new())),
        }
    }

    fn is_raw_web_mercator_forward(self) -> bool {
        match self {
            Self::Operation(coordinates) => coordinates.is_raw_web_mercator_forward(),
            Self::SourceChart(_) => false,
        }
    }

    fn native_world_frame(self) -> bool {
        matches!(self, Self::Operation(RegionOperation::World(_)))
    }
    /// A source chart is computational geometry, not final record publication.
    fn publishes_records(self) -> bool {
        matches!(self, Self::Operation(_))
    }
    fn preserves_exact_source(self) -> bool {
        matches!(
            self,
            Self::Operation(RegionOperation::Tile(sampling))
                if matches!(sampling.coordinate_request().source_domain(), TopologyDomain::Cartesian)
        )
    }

    fn map_exact_xy(self, point: &[ExactRational; 2]) -> Result<Point> {
        match self {
            Self::Operation(operation) => operation.map_exact_xy(point),
            Self::SourceChart(_) => Ok(Point::new_raw_xy(point[0].round()?, point[1].round()?)),
        }
    }

    fn positioning_error_squared(
        self,
        point: &Point,
        sampler: &impl SourceSiteSampler,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
        precision: &ConversionPrecision,
    ) -> Result<Option<ExactRational>> {
        match self {
            Self::Operation(RegionOperation::World(coordinates)) => {
                let ConversionPrecision::Metric {
                    metric: crate::crs::ResolvedMetric::Planar { to_metre },
                    ..
                } = precision
                else {
                    return Ok(None);
                };
                super::positioning::cartesian_error_squared(
                    coordinates,
                    *point,
                    lower,
                    upper,
                    to_metre.get(),
                    || sampler.sample_xy(),
                )
            },
            Self::Operation(RegionOperation::Tile(sampling)) => {
                let downward = [
                    ExactRational::from_f64(point.x),
                    ExactRational::zero().try_subtract(&ExactRational::from_f64(point.y))?,
                ];
                sampling.positioning_error_squared(&downward, lower, upper)
            },
            Self::SourceChart(_) => Ok(None),
        }
    }
}

/// Apply one held mapper to the source-owned evaluation recipe of each site.
///
/// Lookup phases use this same entry and preserve their typed phase feedback.
fn map_sites_with_geometry<C: RegionSource, G: RegionMapping>(
    source: &C,
    live: &[u32],
    geometry: G,
    precision: &ConversionPrecision,
    positioning: &Cell<PositioningQuality>,
) -> std::result::Result<Vec<G::Position>, G::Error> {
    live.iter()
        .map(|&node| {
            map_site_with_geometry(&source.site_sampler(node), geometry, precision, positioning)
        })
        .collect()
}

/// Execute a borrowed source recipe once in the held mapper's representation.
fn map_site_with_geometry<G: RegionMapping>(
    sampler: &impl SourceSiteSampler,
    geometry: G,
    precision: &ConversionPrecision,
    positioning: &Cell<PositioningQuality>,
) -> std::result::Result<G::Position, G::Error> {
    let point = map_geometry_use(sampler, geometry, precision, positioning)?;
    geometry_uses::collect(sampler, point, |leaf| {
        map_geometry_use(leaf, geometry, precision, positioning)
    })
}

/// Observe one authentic leaf without enumerating or replaying another use.
fn map_geometry_use<G: RegionMapping>(
    sampler: &(impl SourceSiteSampler + ?Sized),
    geometry: G,
    precision: &ConversionPrecision,
    positioning: &Cell<PositioningQuality>,
) -> std::result::Result<G::Position, G::Error> {
    let point = if geometry.preserves_exact_source() {
        geometry.map_exact_xy(&sampler.sample_exact_xy()?)
    } else {
        geometry.map_source_site(sampler)
    }?;
    if let Some(source) = sampler.positioning().enclosure() {
        let error = match source.source_bounds()? {
            Some(bounds) => geometry.positioning_error_squared(
                &point,
                &sampler,
                &bounds.lower,
                &bounds.upper,
                precision,
            )?,
            None => None,
        };
        let mut quality = positioning.take();
        quality.include(error.map_or(PositioningQuality::Unknown, PositioningQuality::Enclosed))?;
        positioning.set(quality);
    }
    Ok(point)
}

/// Prepare applicable whole-affine ancestry once for this source-mapping phase.
fn prepare_tile_sampling<'map, 'request>(
    source: &impl RegionSource,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    precision: &'map ConversionPrecision,
) -> Result<
    Option<(
        super::sampling::PreparedCoordinateSampling<'map, 'request>,
        &'map crate::geometry::TileGrid,
    )>,
> {
    let ConversionPrecision::Tile(grid) = precision else {
        return Ok(None);
    };
    let bounds = if !coordinates.is_coordinate_identity()
        && matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
    {
        cartesian_source_bounds(source)?
    } else {
        None
    };
    Ok(Some((
        super::sampling::PreparedCoordinateSampling::new(coordinates, bounds)?,
        grid.as_ref(),
    )))
}

/// Sound bounds for the straight geometry of a Cartesian source view.
///
/// Include computational guards as well as selected source sites. This is an
/// affine applicability box, not selected-image/domain/side admission. Angular
/// curves must not reuse this endpoint-hull rule. Current bank approach samples
/// also belong to this execution box; logical incidence coordinates stay intact.
fn cartesian_source_bounds(source: &impl RegionSource) -> Result<Option<crate::geometry::Bounds>> {
    if source.node_count() == 0 {
        return Ok(None);
    }
    let mut minimum = source.source_exact_site(0)?;
    let mut maximum = minimum.clone();
    for node in 0..source.node_count() {
        let node = u32::try_from(node).expect("native source sites have admitted u32 identities");
        let point = source.source_exact_site(node)?;
        let sampler = source.site_sampler(node);
        let positioning = match sampler.positioning() {
            sampling::SourcePositioning::Native => None,
            sampling::SourcePositioning::OneSided(positioning) => {
                let Some(bounds) = positioning.source_bounds()? else {
                    return Ok(None);
                };
                Some([bounds.lower, bounds.upper])
            },
        };
        for point in std::iter::once(point).chain(positioning.into_iter().flatten()) {
            for ((value, minimum), maximum) in point.iter().zip(&mut minimum).zip(&mut maximum) {
                if value.try_cmp(minimum)?.is_lt() {
                    *minimum = value.clone();
                }
                if value.try_cmp(maximum)?.is_gt() {
                    *maximum = value.clone();
                }
            }
        }
    }
    let lowest = ExactRational::from_f64(-f64::MAX);
    let highest = ExactRational::from_f64(f64::MAX);
    for (minimum, maximum) in minimum.iter().zip(&maximum) {
        if minimum.try_cmp(&lowest)?.is_lt() || maximum.try_cmp(&highest)?.is_gt() {
            return Ok(None);
        }
    }
    let [minx, miny] = minimum;
    let [maxx, maxy] = maximum;
    Ok(Some(crate::geometry::Bounds::new_raw(
        minx.outward_bounds()?.0,
        miny.outward_bounds()?.0,
        maxx.outward_bounds()?.1,
        maxy.outward_bounds()?.1,
    )))
}

impl TargetAdmission {
    fn admit_native(
        &self,
        ports: &[MappedPort],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        reference: &RegionReference,
    ) -> Result<MappedAttempt<AdmittedRegion>> {
        match *self {
            Self::CurvePlane => Ok(
                match plane::admit_curve_plane(ports, vertices, edges, &mut Unmetered)? {
                    MappedAttempt::Admitted(()) => {
                        MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                    },
                    MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                },
            ),
            Self::Plane { reverse_native } => Ok(
                match plane::admit_plane(
                    ports,
                    vertices,
                    edges,
                    reference.cells(),
                    reverse_native,
                    &mut Unmetered,
                )? {
                    MappedAttempt::Admitted(()) => {
                        MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                    },
                    MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                },
            ),
            Self::RegionalPlane { reverse_native } => {
                let occupied = reference
                    .occupied_faces()
                    .expect("regional image admission retains original source occupancy");
                Ok(
                    match plane::admit_regional_plane(
                        ports,
                        vertices,
                        edges,
                        reference.cells(),
                        occupied,
                        reverse_native,
                        &mut Unmetered,
                    )? {
                        MappedAttempt::Admitted(publication) => {
                            MappedAttempt::Admitted(AdmittedRegion::RegionalPlane(publication))
                        },
                        MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                    },
                )
            },
            Self::Chart { frame, anchor } => {
                let admission = match geographic_admission(reference, anchor) {
                    Ok(admission) => admission,
                    Err(site) => {
                        return Ok(MappedAttempt::Refine(regional_face_feedback(
                            edges, None, site,
                        )));
                    },
                };
                Ok(
                    match MappedQCandidate::admit(
                        frame,
                        ports,
                        vertices,
                        edges,
                        admission,
                        &mut Unmetered,
                    )? {
                        MappedAttempt::Admitted(_) => {
                            MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                        },
                        MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                    },
                )
            },
            Self::Spherical { frame, anchor } => {
                let admission = match geographic_admission(reference, anchor) {
                    Ok(admission) => admission,
                    Err(site) => {
                        return Ok(MappedAttempt::Refine(regional_face_feedback(
                            edges, None, site,
                        )));
                    },
                };
                Ok(
                    match topology::admit_spherical(
                        frame,
                        ports,
                        vertices,
                        edges,
                        admission,
                        &mut Unmetered,
                    )? {
                        MappedAttempt::Admitted(()) => {
                            MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                        },
                        MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                    },
                )
            },
        }
    }
}

fn geographic_admission(
    reference: &RegionReference,
    target: MappedGeographicReference,
) -> std::result::Result<GeographicAdmission<'_>, Point> {
    let source = reference.cells();
    if reference.is_undivided() {
        let map_reversed = target.map_reversed();
        return Ok(GeographicAdmission::Undivided {
            source,
            map_reversed,
        });
    }
    Ok(match target {
        MappedGeographicReference::ClosedWall {
            anchor_wall,
            map_reversed,
        } => GeographicAdmission::ClosedWall {
            source,
            anchor_wall,
            map_reversed,
        },
        MappedGeographicReference::ExcludedPole(pole) => {
            GeographicAdmission::ExcludedPole { source, pole }
        },
        MappedGeographicReference::Undivided { map_reversed } => {
            if let Some(root) = reference.geographic_root()
                && reference
                    .occupied_faces()
                    .is_some_and(|faces| faces.iter().all(|&face| face))
            {
                GeographicAdmission::AllFacesOccupied {
                    source,
                    root,
                    map_reversed,
                }
            } else {
                GeographicAdmission::Undivided {
                    source,
                    map_reversed,
                }
            }
        },
        MappedGeographicReference::Regional { site, map_reversed } => {
            let Some(occupied_faces) = reference.occupied_faces() else {
                return Err(site.hint());
            };
            let Some(root) = reference.geographic_root() else {
                return Err(site.hint());
            };
            if occupied_faces.iter().all(|&occupied| occupied) {
                return Ok(GeographicAdmission::AllFacesOccupied {
                    source,
                    root,
                    map_reversed,
                });
            }
            GeographicAdmission::Regional(GeographicRegionalAdmission {
                source,
                occupied_faces,
                root,
                site,
                map_reversed,
            })
        },
    })
}

pub(super) fn prepare_region<'pass, 'request>(
    axes: CoordinateAxes,
    source: CanonicalRegion,
    coordinates: &'pass SpaceCoordinateRequest<'request>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    requested_image: &'pass super::RequestedImage,
    field_demand: FieldDemand,
    budget: &mut ExpansionBudget,
) -> Result<PreparedNativeRegion<'pass, 'request>> {
    if matches!(requested_image, super::RequestedImage::Whole)
        && let CanonicalRegion::Planar(complex) = &source
        && let Some(sites) = sites::prepare(
            Arc::clone(complex),
            axes,
            coordinates,
            field_demand,
            precision,
        )?
    {
        return Ok(PreparedRegion::Sites(sites));
    }
    select_region_source(
        axes,
        source,
        coordinates,
        field_demand,
        context,
        precision,
        requested_image,
        budget,
    )?
    .prepare_native(context, precision, requested_image, budget)
}

/// Permit an error-only witness proof before consuming this same selected seed.
pub(super) fn prepare_region_with_witnesses<'pass, 'request, T>(
    axes: CoordinateAxes,
    source: CanonicalRegion,
    coordinates: &'pass SpaceCoordinateRequest<'request>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    requested_image: &'pass super::RequestedImage,
    field_demand: FieldDemand,
    budget: &mut ExpansionBudget,
    visit: &mut impl FnMut(Point) -> std::ops::ControlFlow<T>,
) -> Result<std::ops::ControlFlow<T, PreparedNativeRegion<'pass, 'request>>> {
    let selected = select_region_source(
        axes,
        source,
        coordinates,
        field_demand,
        context,
        precision,
        requested_image,
        budget,
    )?;
    if let std::ops::ControlFlow::Break(proof) = selected.visit_geometry_witnesses(visit)? {
        return Ok(std::ops::ControlFlow::Break(proof));
    }
    selected
        .prepare_native(context, precision, requested_image, budget)
        .map(std::ops::ControlFlow::Continue)
}

/// Select native source support before choosing the target coordinate table.
fn select_region_source<'map, 'request>(
    axes: CoordinateAxes,
    source: CanonicalRegion,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    requested_image: &'map super::RequestedImage,
    budget: &mut impl RegionAccounts,
) -> Result<SelectedRegionSource<'map, 'request>> {
    coordinates.admit_continuum()?;
    // Bounded consumers restrict the original before shortcuts can execute a
    // selected seed or reject an off-window part of the original support.
    if matches!(requested_image, super::RequestedImage::Bounded(_)) {
        return match source {
            CanonicalRegion::Planar(source) => {
                admission::select_planar_source(source, axes, coordinates, field_demand)
            },
            CanonicalRegion::Chart(source) => {
                admission::select_chart_source(source, axes, coordinates, field_demand)
            },
            CanonicalRegion::Spherical(source) => {
                admission::select_spherical_source(source, axes, coordinates, field_demand)
            },
        };
    }
    let polar_forward = coordinates.polar_forward_domain()?;
    let catalog = match &source {
        CanonicalRegion::Planar(complex) => complex.sources(),
        CanonicalRegion::Chart(complex) => complex.conversion_sources(),
        CanonicalRegion::Spherical(complex) => complex.sources(),
    };
    if catalog.polygons.is_empty() {
        for root in 0..catalog.edge_count() {
            let root = RootId::from_index(
                u32::try_from(root).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            );
            let curve = SourceCurve::from_root(
                catalog.source_root(root).expect("admitted original edge"),
                context.metric_access(),
            )?;
            super::curves::admit_fixed_pole_domain(
                &curve,
                context.domain(),
                coordinates.is_raw_web_mercator_forward(),
                polar_forward.map(|(pole, _)| pole),
            )?;
        }
    }
    match source {
        CanonicalRegion::Spherical(complex) => match coordinates.target_domain() {
            TopologyDomain::Chart(_) if coordinates.is_coordinate_identity() => {
                select_spherical_source_to_chart_identity(complex, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::SphericalAtlas)
            },
            TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => {
                admission::select_geographic_sphere(complex, axes, coordinates, field_demand)
            },
            TopologyDomain::Cartesian => {
                if let Some(cut) = coordinates.shifted_mercator() {
                    if complex
                        .covered_poles()?
                        .into_iter()
                        .any(std::convert::identity)
                    {
                        return Err(crate::geometry::GeometryErrorKind::projection_domain(
                            "to_space source support contains a pole outside the finite Mercator domain",
                        ));
                    }
                    if let Some(longitude) = cut.partition() {
                        let frame = complex.sources().spherical_frame();
                        RegionSourceSeed::split_mercator(
                            complex,
                            frame,
                            longitude,
                            axes,
                            coordinates,
                            context,
                            precision,
                            field_demand,
                            budget,
                        )
                    } else {
                        select_spherical_source_punctured_to_plane(
                            complex,
                            crate::geographic::GeodeticPole::North,
                            axes,
                            coordinates,
                            field_demand,
                            false,
                        )
                    }
                    .map(SelectedRegionSource::Spherical)
                } else if let Some((pole, reversed)) = polar_forward {
                    select_spherical_source_punctured_to_plane(
                        complex,
                        pole,
                        axes,
                        coordinates,
                        field_demand,
                        reversed,
                    )
                    .map(SelectedRegionSource::Spherical)
                } else if let Some(point) = coordinates.planar_map_excluded_point()? {
                    let exterior = complex.unoccupied_face_at(point)?.ok_or_else(|| {
                        crate::geometry::GeometryErrorKind::projection_domain(
                            "to_space source support contains the projection's excluded point",
                        )
                    })?;
                    select_spherical_source_open_to_plane(
                        complex,
                        exterior,
                        axes,
                        coordinates,
                        field_demand,
                        false,
                    )
                    .map(SelectedRegionSource::Spherical)
                } else if coordinates.is_literal_cartesian_identity()
                    && let Some(seed) = admission::try_uncut_spherical_identity(
                        &complex,
                        axes,
                        coordinates,
                        field_demand,
                    )?
                {
                    Ok(SelectedRegionSource::Spherical(seed))
                } else if coordinates.is_literal_cartesian_identity()
                    || coordinates.is_raw_web_mercator_forward()
                    // Like Chart, open both source banks before executing
                    // Mercator. A finite projected chord cannot distinguish a
                    // seam crossing from a trip around the rest of the world.
                    // The captured profile selects the cut only: non-raw
                    // operations still owe ordinary held-map admission below.
                    || coordinates.fixed_mercator_ordinates()?.is_some_and(|profile| {
                        profile.direction() == crate::crs::ProjDirection::Forward
                    })
                {
                    select_spherical_source_to_cut_plane(
                        complex,
                        axes,
                        coordinates,
                        field_demand,
                        context,
                        precision,
                        budget,
                    )
                    .map(SelectedRegionSource::SphericalWindow)
                } else {
                    admission::select_spherical_source(complex, axes, coordinates, field_demand)
                }
            },
        },
        CanonicalRegion::Chart(complex) => {
            if coordinates.is_coordinate_identity()
                && matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
            {
                let source = SelectedChartCut::open_complete_chart(complex)?;
                let layout = source.selected_layout()?;
                select_open_chart_identity(source, layout, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::ChartCut)
            } else if coordinates.is_coordinate_identity()
                && matches!(coordinates.target_domain(), TopologyDomain::Spherical(_))
            {
                select_chart_source_to_spherical_identity(complex, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::Chart)
            } else if let Some((pole, reversed)) = polar_forward {
                let exterior = complex.conversion_excluded_pole_face(pole)?;
                select_chart_source_open_to_plane(
                    complex,
                    exterior,
                    axes,
                    coordinates,
                    field_demand,
                    reversed,
                )
                .map(SelectedRegionSource::Chart)
            } else if let Some(point) = coordinates.planar_map_excluded_point()? {
                let exterior = complex.conversion_excluded_point_face(point)?;
                select_chart_source_open_to_plane(
                    complex,
                    exterior,
                    axes,
                    coordinates,
                    field_demand,
                    false,
                )
                .map(SelectedRegionSource::Chart)
            } else if let Some(cut) = coordinates.shifted_mercator() {
                let frame = complex.frame();
                if let Some(longitude) = cut.partition() {
                    RegionSourceSeed::split_mercator(
                        SelectedChartCut::build(complex)?,
                        frame,
                        longitude,
                        axes,
                        coordinates,
                        context,
                        precision,
                        field_demand,
                        budget,
                    )
                    .map(SelectedRegionSource::ChartCut)
                } else {
                    let exterior = complex
                        .conversion_excluded_pole_face(crate::geographic::GeodeticPole::North)?;
                    complex
                        .conversion_excluded_pole_face(crate::geographic::GeodeticPole::South)?;
                    select_chart_source_open_to_plane(
                        complex,
                        exterior,
                        axes,
                        coordinates,
                        field_demand,
                        false,
                    )
                    .map(SelectedRegionSource::Chart)
                }
            } else if coordinates.is_raw_web_mercator_forward()
                && chart_paths_on_mercator_sheet(&complex, coordinates)?
            {
                let exterior = complex
                    .conversion_excluded_pole_face(crate::geographic::GeodeticPole::North)?;
                select_chart_source_open_to_plane(
                    complex,
                    exterior,
                    axes,
                    coordinates,
                    field_demand,
                    false,
                )
                .map(SelectedRegionSource::Chart)
            } else if coordinates.is_raw_web_mercator_forward() {
                select_chart_source_to_web_mercator(complex, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::ChartCut)
            } else if matches!(requested_image, super::RequestedImage::Whole)
                && complex.conversion_sources().polygons.is_empty()
                && matches!(coordinates.target_domain(), TopologyDomain::Chart(target)
                    if target.longitude() == complex.frame().longitude())
                && let Some(seed) =
                    admission::try_native_chart_quotient(&complex, axes, coordinates, field_demand)?
            {
                Ok(SelectedRegionSource::Chart(seed))
            } else {
                admission::select_chart_source(complex, axes, coordinates, field_demand)
            }
        },
        CanonicalRegion::Planar(complex) => {
            let inverse = coordinates.inverse_domain(|| cartesian_source_bounds(&complex))?;
            if let Some(sheet) = planar_periodic_sheet(&complex, coordinates, inverse)? {
                select_planar_periodic_source(complex, &sheet, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::PlanarQuotient)
            } else if coordinates.is_raw_web_mercator_forward() {
                select_planar_source_to_web_mercator(complex, axes, coordinates, field_demand)
                    .map(SelectedRegionSource::Planar)
            } else if let TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) =
                coordinates.target_domain()
                && let Some(InverseDomain::Polar {
                    excluded: pole,
                    origin,
                }) = inverse
            {
                let anchor = MappedGeographicReference::ExcludedPole(pole);
                let admission = match coordinates.target_domain() {
                    TopologyDomain::Chart(_) => TargetAdmission::Chart { frame, anchor },
                    TopologyDomain::Spherical(_) => TargetAdmission::Spherical { frame, anchor },
                    TopologyDomain::Cartesian => unreachable!("a geographic target was admitted"),
                };
                if complex.exterior_selected() {
                    return Err(crate::geometry::GeometryErrorKind::projection_domain(
                        "to_space an unbounded planar polar-inverse image omits a pole and has no closed geographic representation",
                    ));
                }
                let layout = complex.selected_layout();
                let walks = match &layout.areal {
                    ArealLayout::Boundaries(walks) => walks.as_slice(),
                    ArealLayout::Empty | ArealLayout::Full => &[],
                };
                let pole_contact = walks
                    .iter()
                    .map(|(_, walk)| walk)
                    .chain(&layout.lines)
                    .flat_map(CellWalk::darts)
                    .any(|&dart| {
                        let [a, b] = complex
                            .span_nodes((dart / 2) as usize)
                            .map(|node| complex.node(node));
                        crate::geometry::point_on_segment(origin, a, b)
                    });
                if !pole_contact {
                    let reference = RegionReference::open(&complex, &layout, 0, false)?;
                    return RegionSourceSeed::new(
                        complex,
                        layout,
                        reference,
                        admission,
                        axes,
                        coordinates,
                        field_demand,
                    )
                    .map(SelectedRegionSource::Planar);
                }
                let represented = match pole {
                    crate::geographic::GeodeticPole::North => {
                        crate::geographic::GeodeticPole::South
                    },
                    crate::geographic::GeodeticPole::South => {
                        crate::geographic::GeodeticPole::North
                    },
                };
                let complex = PlanarSourceView::pole(complex, origin, represented)?;
                let layout = complex.selected_layout();
                let reference = RegionReference::open(&complex, &layout, 0, false)?;
                RegionSourceSeed::new(
                    complex,
                    layout,
                    reference,
                    admission,
                    axes,
                    coordinates,
                    field_demand,
                )
                .map(SelectedRegionSource::PlanarView)
            } else if matches!(requested_image, super::RequestedImage::Whole)
                && let TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) =
                    coordinates.target_domain()
                && !complex.exterior_selected()
                && let Some(InverseDomain::Regional {
                    reversed: map_reversed,
                }) = inverse
            {
                let [north, _] = domain::target_poles(frame)?;
                let anchor = MappedGeographicReference::Regional {
                    site: RegionalSite::Excluded(north),
                    map_reversed,
                };
                let admission = match coordinates.target_domain() {
                    TopologyDomain::Chart(_) => TargetAdmission::Chart { frame, anchor },
                    TopologyDomain::Spherical(_) => TargetAdmission::Spherical { frame, anchor },
                    TopologyDomain::Cartesian => unreachable!("a geographic target was admitted"),
                };
                let layout = complex.selected_layout();
                let reference = RegionReference::regional(
                    &complex,
                    &layout,
                    (0..complex.face_count())
                        .map(|face| complex.row_support().any_face(face as u32)),
                    false,
                )?;
                // This entire original planar hull includes the independent
                // field paths. Original Z still executes on the held request.
                RegionSourceSeed::new_view(
                    SourceView::Native(complex),
                    layout,
                    reference,
                    RequestedAdmission::Complete(admission),
                    axes,
                    coordinates,
                    field_demand,
                )
                .map(SelectedRegionSource::Planar)
            } else if let Some(region) =
                try_fixed_regular_plane(Arc::clone(&complex), axes, coordinates, field_demand)?
            {
                Ok(SelectedRegionSource::Planar(region))
            } else {
                admission::select_planar_source(complex, axes, coordinates, field_demand)
            }
        },
    }
}

/// One actual periodic map's fundamental source sheet and physical orientation.
struct PeriodicSheet {
    bounds: crate::geometry::Bounds,
    step: [f64; 2],
    ends: SheetEnds,
    reverse_native: bool,
}

/// Describe known periodic relations without selecting another coordinate map.
fn planar_periodic_sheet(
    source: &PlanarSource,
    coordinates: &SpaceCoordinateRequest<'_>,
    inverse: Option<InverseDomain>,
) -> Result<Option<PeriodicSheet>> {
    let frame = match coordinates.target_domain() {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => return Ok(None),
    };
    let identity = coordinates.is_coordinate_identity();
    let quarter = if identity {
        frame.longitude().period() * 0.25
    } else if let Some(InverseDomain::Mercator { quarter }) = inverse {
        quarter
    } else {
        return Ok(None);
    };
    if source.exterior_selected() {
        return Err(crate::geometry::GeometryErrorKind::projection_domain(
            "to_space unbounded planar support leaves the admitted geographic image domain",
        ));
    }
    let layout = source.selected_layout();
    let areal = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    let mut bounds = None::<crate::geometry::Bounds>;
    for node in areal
        .iter()
        .flat_map(|(_, walk)| walk.nodes(source))
        .chain(layout.lines.iter().flat_map(|walk| walk.nodes(source)))
        .chain(layout.points.iter().copied())
    {
        let point = source.node(node);
        if let Some(bounds) = &mut bounds {
            bounds.include_xy(crate::geometry::XY::from(point));
        } else {
            bounds = Some(crate::geometry::Bounds::new_raw(
                point.x, point.y, point.x, point.y,
            ));
        }
    }
    let support = bounds.unwrap_or(crate::geometry::Bounds::new_raw(0.0, 0.0, 0.0, 0.0));
    let period = quarter * 4.0;
    // Wider source paths use the general occurrence-preserving domain route;
    // a one-sheet restriction must never silently remove their later travel.
    if support.maxx() - support.minx() > period {
        return Ok(None);
    }
    let mut left = support.minx();
    let mut right = left + period;
    if identity && frame.quotient_vertex(left, 0.0) != frame.quotient_vertex(right, 0.0) {
        // An arbitrary floating origin plus a period need not be its exact
        // longitude alias. Prefer an exactly paired enclosing origin; otherwise
        // the general source-cut route must split the support at its fixed cut.
        left = left.floor();
        right = left + period;
        if right < support.maxx()
            || frame.quotient_vertex(left, 0.0) != frame.quotient_vertex(right, 0.0)
        {
            return Ok(None);
        }
    }
    if !right.is_finite() || right <= left {
        return Ok(None);
    }
    let (low, high, ends, reverse_native) = if identity {
        let poles = [
            frame.native_latitude_pole(crate::geographic::GeodeticPole::North),
            frame.native_latitude_pole(crate::geographic::GeodeticPole::South),
        ];
        let [low, high] = [poles[0].min(poles[1]), poles[0].max(poles[1])];
        if support.miny() < low || support.maxy() > high {
            return Err(crate::geometry::GeometryErrorKind::projection_domain(
                "to_space selected planar support leaves the geographic latitude domain",
            ));
        }
        (
            low,
            high,
            SheetEnds::Poles,
            frame.longitude_orientation_sign().is_sign_positive()
                != frame.latitude_orientation_sign().is_sign_positive(),
        )
    } else {
        let (low, high) = if support.miny() < support.maxy() {
            (support.miny(), support.maxy())
        } else {
            (support.miny() - quarter, support.maxy() + quarter)
        };
        (low, high, SheetEnds::Caps, false)
    };
    let latitude_step = (high - low) * 0.5;
    if !low.is_finite() || !high.is_finite() || !latitude_step.is_finite() || latitude_step <= 0.0 {
        return Ok(None);
    }
    Ok(Some(PeriodicSheet {
        bounds: crate::geometry::Bounds::new_raw(left, low, right, high),
        step: [quarter, latitude_step],
        ends,
        reverse_native,
    }))
}

/// Build the declared periodic image reference before target approximation.
fn select_planar_periodic_source<'map, 'request>(
    source: PlanarSource,
    sheet: &PeriodicSheet,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, QuotientSource<PlanarSource>>> {
    let selection = source.conversion_selection();
    let window = WindowSource::fundamental_domain(source, sheet.bounds, &selection)?;
    let source = QuotientSource::build(window, sheet.bounds, sheet.step, sheet.ends)?;
    let layout = source.selected_layout();
    let reference = RegionReference::closed(&source, &layout, sheet.reverse_native, |dart| {
        (source.is_guard(dart), source.is_boundary(dart))
    })?;
    let anchor = MappedGeographicReference::ClosedWall {
        anchor_wall: reference
            .anchor_wall()
            .expect("a source sheet retains its computational boundary"),
        map_reversed: false,
    };
    let admission = match coordinates.target_domain() {
        TopologyDomain::Chart(frame) => TargetAdmission::Chart { frame, anchor },
        TopologyDomain::Spherical(frame) => TargetAdmission::Spherical { frame, anchor },
        TopologyDomain::Cartesian => unreachable!("a periodic geographic image was admitted"),
    };
    RegionSourceSeed::new(
        source,
        layout,
        reference,
        admission,
        axes,
        coordinates,
        field_demand,
    )
}

/// Restrict original support to one known window set before coordinate execution.
pub(super) fn prepare_windows<'pass, 'request>(
    source: CanonicalRegion,
    windows: &[crate::geometry::Bounds],
    axes: CoordinateAxes,
    coordinates: &'pass SpaceCoordinateRequest<'request>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    requested_image: &'pass super::RequestedImage,
    field_demand: FieldDemand,
    budget: &mut ExpansionBudget,
) -> Result<PreparedNativeRegion<'pass, 'request>> {
    select_window_sources(
        source,
        windows,
        axes,
        coordinates,
        context,
        precision,
        field_demand,
        budget,
    )?
    .prepare_native(context, precision, requested_image, budget)
}

/// Apply one known source-window restriction before choosing target coordinates.
fn select_window_sources<'map, 'request>(
    source: CanonicalRegion,
    windows: &[crate::geometry::Bounds],
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    field_demand: FieldDemand,
    budget: &mut ExpansionBudget,
) -> Result<SelectedRegionSource<'map, 'request>> {
    match source {
        CanonicalRegion::Planar(source) => {
            let selection = source.conversion_selection();
            let source = WindowSource::build_windows(source, windows, &selection)?;
            let layout = source.selected_layout();
            select_window_source(source, layout, windows, axes, coordinates, field_demand)
                .map(SelectedRegionSource::PlanarWindow)
        },
        CanonicalRegion::Chart(source) => {
            let source = SelectedChartCut::open_complete_chart(source)?;
            let selection = source.window_selection(windows)?;
            let selection = CellSelection {
                faces: selection
                    .faces
                    .into_iter()
                    .map(|face| face.is_some())
                    .collect(),
                spans: selection.spans,
                nodes: selection.nodes,
            };
            let source = WindowSource::build_windows(source, windows, &selection)?;
            let layout = source.selected_layout();
            select_window_source(source, layout, windows, axes, coordinates, field_demand)
                .map(SelectedRegionSource::ChartWindow)
        },
        CanonicalRegion::Spherical(source) => {
            let source =
                SphericalWindowSource::build(source, windows, axes, context, precision, budget)?;
            let layout = source.selected_layout();
            select_window_source(source, layout, windows, axes, coordinates, field_demand)
                .map(SelectedRegionSource::SphericalWindow)
        },
    }
}

/// A source restriction does not itself qualify the selected coordinate map.
fn select_window_source<'map, 'request, C: RegionSource>(
    source: C,
    layout: SelectedLayout,
    windows: &[Bounds],
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, C>> {
    if coordinates.is_raw_web_mercator_forward()
        || coordinates.is_coordinate_identity()
            && matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
            && matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
    {
        let reference = RegionReference::open(&source, &layout, 0, false)?;
        let admission = TargetAdmission::Plane {
            reverse_native: false,
        };
        let mut seed = RegionSourceSeed::new(
            source,
            layout,
            reference,
            admission,
            axes,
            coordinates,
            field_demand,
        )?;
        // The window owner has already restricted every geometric use, including
        // guard banks. Raw Mercator is finite and monotone on this opened sheet.
        // With no independent field support there is no further preimage to find.
        if coordinates.is_raw_web_mercator_forward()
            && windows.iter().all(|window| {
                window.minx() >= -180.0
                    && window.maxx() <= 180.0
                    && window.miny() > -90.0
                    && window.maxy() < 90.0
            })
            && seed.recipients.fields.is_empty()
        {
            seed.admission = RequestedAdmission::Complete(admission);
        }
        return Ok(seed);
    }
    let selection = source.geometry_selection()?;
    let reference =
        RegionReference::regional(&source, &layout, selection.faces.iter().copied(), false)?;
    let obligations = admission::SourceObligations::Inspect {
        support: source_view::component_envelopes(&source, |face| {
            selection.face_selected(face as usize)
        })?,
        selection,
    };
    RegionSourceSeed::deferred(
        source,
        layout,
        reference,
        obligations,
        axes,
        coordinates,
        field_demand,
    )
}

/// Publish an admitted base or retain a proposal with newly discovered work.
pub(super) fn map_members<'pass, 'request>(
    source: PreparedNativeRegion<'pass, 'request, RegionBase>,
    members: &[super::SourceMember<'_>],
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut ExpansionBudget,
) -> Result<RequiredAdmission<Vec<Shape>, PreparedNativeRegion<'pass, 'request, RegionProposal>>> {
    macro_rules! finish {
        ($plan:expr, $variant:ident) => {
            map_selected_members($plan, members, context, precision, budget)
                .map(|result| result.map_pending(PreparedRegion::$variant))
        };
    }
    match source {
        PreparedRegion::Sites(plan) => plan
            .map_members(members, context)
            .map(RequiredAdmission::Admitted),
        PreparedRegion::Planar(plan) => finish!(plan, Planar),
        PreparedRegion::PlanarView(plan) => finish!(plan, PlanarView),
        PreparedRegion::PlanarWindow(plan) => finish!(plan, PlanarWindow),
        PreparedRegion::ChartWindow(plan) => finish!(plan, ChartWindow),
        PreparedRegion::SphericalWindow(plan) => finish!(plan, SphericalWindow),
        PreparedRegion::PlanarQuotient(plan) => finish!(plan, PlanarQuotient),
        PreparedRegion::Chart(plan) => finish!(plan, Chart),
        PreparedRegion::ChartCut(plan) => finish!(plan, ChartCut),
        PreparedRegion::Spherical(plan) => finish!(plan, Spherical),
        PreparedRegion::SphericalAtlas(plan) => finish!(plan, SphericalAtlas),
    }
}

/// A canonical source's geometric samplers and unresolved original records.
///
/// Mapped publication uses this read interface after source construction. It
/// cannot rebuild incidence or substitute averaged values for original roots.
pub(super) trait RegionSource: CellTopology {
    /// Borrow the unchanged original spherical kernel behind all geometric inputs.
    ///
    /// This requires unchanged native span/node namespaces and actual input
    /// evaluators, not catalogue equality or original ancestry alone. Derived
    /// banks and restrictions need their own whole-current input-locus proof.
    fn unchanged_spherical_source(&self) -> Option<&RetainedSphericalSource> {
        None
    }
    /// Current relatively open selected geometry, before downward closure.
    ///
    /// Retained construction ancestry and independent field eligibility do not
    /// select geometry. Derived owners must use their current domains/scopes.
    fn geometry_selection(&self) -> Result<CellSelection>;
    /// Current geometry with incident boundaries and hosted points closed once.
    ///
    /// Source correspondence uses this same support as native-domain loans.
    /// Construction retained only for independent fields remains unselected.
    fn closed_geometry_selection(&self) -> Result<CellSelection> {
        let mut selection = self.geometry_selection()?;
        selection.close_downward(self)?;
        Ok(selection)
    }
    /// Batched original-recipient selection when this view supplies it.
    fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>>
    where
        Self: Sized,
    {
        self.native_row_support()
            .map(|support| selected_row_layouts(self, support))
    }

    /// Direct original membership when cells retain the source's row namespace.
    ///
    /// Prescribed cuts and restrictions derive their own row views instead.
    fn native_row_support(&self) -> Option<&RowSupport> {
        None
    }
    /// One original recipient's support in this same native or prescribed view.
    ///
    /// This changes selection labels only. It never constructs another source,
    /// chooses another mapped assignment, or binds fields from another member.
    fn row_selection(&self, row: usize) -> Result<CellSelection>;
    /// Closed support when a prescribed window can retain the opposite cut bank.
    ///
    /// Ordinary sources have no bank distinction. Opened geographic sheets use
    /// the actual window coverage rather than their complete-sheet residual
    /// representative when only one bank remains available.
    fn window_row_selection(&self, row: usize, _both_banks: bool) -> Result<CellSelection> {
        self.row_selection(row)
    }
    /// Original records and their model, before coordinate transport or averaging.
    fn source_catalog(&self) -> &SourceCatalog;
    /// Closed support of one original polygon in this view's actual namespace.
    ///
    /// Polygon IDs belong to the original catalog, independently of feature rows
    /// or generated connected components. Restrictions preserve that identity.
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection>;
    /// Lend original areal membership in this view's actual face namespace.
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        None
    }
    /// All original-member areal walks, in original catalog order.
    ///
    /// Full and Empty remain explicit; unavailable preparation returns `None`.
    /// The shared native row traversal avoids a cell-wide scan per polygon.
    fn polygon_layouts(&self) -> Option<Vec<SelectedLayout>>
    where
        Self: Sized,
    {
        self.polygon_faces().map(|faces| faces.layouts(self))
    }
    /// Select a feature or original polygon through the same restriction owner.
    fn scoped_selection(&self, scope: OriginalScope) -> Result<CellSelection> {
        match scope {
            OriginalScope::Feature(row) => self.row_selection(row),
            OriginalScope::Polygon(polygon) => self.polygon_selection(polygon),
        }
    }
    /// Closed original-member support under the actual available window banks.
    fn window_polygon_selection(&self, polygon: usize, _both_banks: bool) -> Result<CellSelection> {
        self.polygon_selection(polygon)
    }
    /// Retain feature/member scope through the same prescribed bank opening.
    fn window_scoped_selection(
        &self,
        scope: OriginalScope,
        both_banks: bool,
    ) -> Result<CellSelection> {
        match scope {
            OriginalScope::Feature(row) => self.window_row_selection(row, both_banks),
            OriginalScope::Polygon(polygon) => self.window_polygon_selection(polygon, both_banks),
        }
    }
    /// Project a current face into this source's unchanged native-original faces.
    ///
    /// The input belongs to this view's face namespace; the result belongs to
    /// its sole immutable original construction. Native face zero is genuine.
    /// Generated exteriors and faces outside a restriction's known ancestry
    /// return `None`, never zero or an occupancy/disjointness assertion.
    /// Coarsening and interpreting foreign component germs belong to consumers.
    fn original_native_face(&self, face: u32) -> Option<u32>;
    /// Actual admitted endpoint rays of an immutable spherical native carrier.
    ///
    /// The ID belongs to the original construction, not this derived view.
    /// Coordinate publication and Root evaluation cannot reconstruct these rays.
    fn original_native_rays(&self, _span: usize) -> Option<[[f64; 3]; 2]> {
        None
    }
    /// Visit unchanged original native carriers represented by this source use.
    ///
    /// These are spans of the original construction, never current view spans or
    /// catalog roots. Restrictions and prescribed identifications follow their
    /// existing ancestry; a derived source-free guard visits nothing. The visit nominates
    /// carriers only: point membership, parameters, bank ties and field eligibility
    /// remain separate. Repeated incident uses are deliberately retained.
    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<()>;
    /// Actual native-original geometry intervals represented by this directed use.
    ///
    /// Every retained original-bearing input is visited separately. Completeness
    /// concerns this finite ancestry, not cross-family rational aliases. Missing
    /// geometry restrictions stay unresolved; Root/field ranges are not inverses.
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        _visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        let mut original = false;
        self.visit_original_carriers(dart, |_| {
            original = true;
            Ok(())
        })?;
        Ok(if original {
            source_location::OriginalSampleProjection::Unresolved
        } else {
            source_location::OriginalSampleProjection::Complete
        })
    }
    /// Original native carriers retained by this actual node, including residuals.
    ///
    /// An isolated restriction contact may have no current incident span. Derived
    /// owners project stored node ancestry here; source-free guards visit
    /// nothing. IDs nominate carriers only, without parameter/field authority.
    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()>;
    /// Lend actual immutable native fractions of this node's surviving uses.
    ///
    /// Incidence supplies endpoint fractions when carriers survive. A residual
    /// with no carrier must use its producer's retained point ancestry; missing
    /// parameters stay unresolved instead of being recovered from fields or XY.
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        visit_incident_native_parameters(self, node, visit)
    }
    /// Lend spherical node incidence on this source's even semantic carriers.
    fn visit_spherical_node_stations<
        Visitor: FnMut(topology::SphericalCarrierStation) -> Result<()>,
    >(
        &self,
        node: u32,
        original: &RetainedSphericalSource,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        debug_assert!(std::ptr::eq(self.source_catalog(), original.sources()));
        self.visit_node_native_parameters(node, |span, parameter| {
            visit(original.rational_station(span, parameter))
        })
    }
    /// Evaluate immutable ORIGINAL geometry intent in this construction's model.
    ///
    /// Native-span IDs belong to the unchanged original, not this current view.
    /// Root parameters retain their geometric meaning; attribute arclength is a
    /// separate operation. Derived owners delegate to their original authority.
    /// This source-only operation creates no field or endpoint qualification.
    fn original_geometry(
        &self,
        address: &source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        match address {
            source_location::OriginalGeometryLocation::NativeSpan { span, parameter } => {
                let dart = u32::try_from(
                    span.checked_mul(2)
                        .ok_or(crate::error::ResourceError::SizeOverflow)?,
                )
                .map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                self.sample_native_fraction(dart, parameter)
            },
            source_location::OriginalGeometryLocation::Root { root, parameter } => {
                SourceCurve::<GeodesicMetric>::from_root(
                    self.source_catalog()
                        .source_root(*root)
                        .expect("an immutable original recipe has its catalog root"),
                    None,
                )?
                .sample_exact_xy(parameter)
            },
            source_location::OriginalGeometryLocation::CoordinateCircleWall {
                span,
                coordinates,
            } => {
                if let Some(source) = self.unchanged_spherical_source()
                    && source_placement::original_coordinate_circle_wall(
                        source,
                        *span,
                        coordinates,
                    )?
                    .is_some()
                {
                    return Ok(coordinates.as_ref().clone());
                }
                Err(crate::geometry::GeometryErrorKind::message(
                    "meridian wall requires its qualified original span",
                ))
            },
        }
    }
    /// Restrict the SAME owned native construction before coordinate execution.
    ///
    /// Owners with supported straight or curved source-window construction lend
    /// that capability here. The drawing contains source data only; unavailable
    /// construction remains unresolved, not an empty or rejected source image.
    fn draw_source_windows<Account: RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>>
    where
        Self: Sized,
    {
        self.as_ref()
            .prepare_source_windows(windows, axes, context, precision, budget)
    }
    /// Prepare a real native restriction while the current owner is still borrowed.
    ///
    /// The returned drawing owns its data but retains this owner's source IDs.
    /// Absence leaves the current source untouched; it is not permission to issue
    /// a consuming replacement whose constructor may later be unavailable.
    fn prepare_source_windows<Account: RegionAccounts>(
        &self,
        _windows: &[Bounds],
        _axes: CoordinateAxes,
        _context: &SourceArcContext<'_, '_, GeodesicMetric>,
        _precision: &ConversionPrecision,
        _budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        Ok(None)
    }
    /// Whether prescribed restriction may remove an original root or its ends.
    fn restricts_original_support(&self) -> bool {
        false
    }
    /// Complete native-input covers of this owner's opened current drawing.
    ///
    /// Only an owner with a planar drawing exterior may split by graph
    /// components: a closed quotient's face zero is not an exterior certificate.
    /// Include guards and every sewn input use, independently of field demand.
    /// `None` leaves the unchanged/closed source's existing envelope authority.
    fn current_drawing_envelopes(&self) -> Result<Option<Vec<crate::geometry::SourceEnvelope>>> {
        Ok(None)
    }
    /// Whether a native-frame point is outside this owner's CLOSED selected support.
    ///
    /// `None` is unavailable membership, not absence. Restricted/displaced owners
    /// must classify their current input geometry rather than query an immutable
    /// original whose excluded support no longer belongs to the view.
    fn native_point_is_unselected(&self, _point: Point) -> Result<Option<bool>> {
        Ok(None)
    }
    /// Whole declared coordinate-circle law of the span's ACTUAL geometry inputs.
    ///
    /// Native restrictions retain their ray clock; literal restrictions retain
    /// their affine clock. True supplies a common ordinary-sheet/locus relation,
    /// not equality of those clocks, bitwise evaluation or original-field credit.
    fn native_circle_inputs(
        &self,
        _span: usize,
        _circle: &source_view::SourceCircle,
    ) -> Result<bool> {
        Ok(false)
    }
    /// A computational span retained only for correspondence, never output.
    fn proof_only_span(&self, _dart: u32) -> bool {
        false
    }
    /// True only when every directed use is a source-free straight chart-axis guard.
    ///
    /// Mixed original/guard uses, including nested banks, retain their original
    /// field and work obligations and must return false.
    fn is_axis_guard(&self, _dart: u32) -> bool {
        false
    }
    /// Literal working-native XY of a physical source site.
    fn source_site(&self, node: u32) -> Result<Point>;
    /// Evaluate an event or exact numerical parameter in this source view.
    ///
    /// Derived views retain their canonical source-use recipe and all-use
    /// positioning here; parameter equality never supplies event identity.
    fn parameter_sampler<'source>(
        &'source self,
        span: usize,
        sampling: SpanSampling,
        parameter: &'source SourceSampleParameter,
    ) -> impl SourceSiteSampler + 'source {
        source_location::parameter_sampler(self, span, sampling, parameter)
    }
    /// Geometric source XY before absolute publication narrows an exact event.
    ///
    /// Native angular sources use their existing working-coordinate observation.
    /// Cartesian constructions and prescribed straight-source views override this
    /// method so target conditioning can precede absolute binary64 rounding.
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        let point = self.source_site(node)?;
        Ok([
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])
    }
    /// Sample this view's original site through the caller's held tile operation.
    ///
    /// Exact geometry and original field bindings keep their existing owner and
    /// namespace. `z` is physical geometry height when the actual map needs it;
    /// ancillary contributors are evaluated independently before aggregation.
    #[cfg(test)]
    fn sample_tile_site(
        &self,
        node: u32,
        z: crate::geometry::ZOrdinate,
        sampling: super::TileSampling<'_, '_>,
    ) -> Result<[ExactRational; 2]> {
        let source = self.site_sampler(node).sample_exact_xy()?;
        if z.0.is_some() {
            sampling.sample_exact(&source, z)
        } else {
            Ok(sampling
                .sample_geometry_position(&source)?
                .tile_coordinates()
                .clone())
        }
    }
    /// Source-only evaluation at a logical site, including a derived cut bank.
    ///
    /// The default borrows the ordinary site without allocation or stored state.
    /// Bank views override this one entry with their underlying source sampler;
    /// logical site coordinates retain their incidence and covering meaning.
    fn site_sampler(&self, node: u32) -> impl SourceSiteSampler + '_ {
        NativeSiteSampler { source: self, node }
    }
    /// Lend each requested original's actual input position at this source node.
    ///
    /// Retained literals use their own stored input, including native angular
    /// aliases with different longitude spellings. Projected/interior requests
    /// keep the issued native sample. A sewn node may retain several authentic
    /// original uses even though geometry has one representative.
    /// This hook samples source data only; original Z executes later through the
    /// same held operation, before recipient aggregation.
    fn visit_node_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        node: u32,
        requests: &[RootRequest],
        mut visit: Visitor,
    ) -> Result<()> {
        let mut sampled = None;
        for request in requests {
            let literal = if request.provenance() == RequestProvenance::Retained {
                match self.source_catalog().source_root(request.root()) {
                    Some(RootSourceData::Point(point)) => Some(point),
                    Some(
                        RootSourceData::PlanarEdge(_)
                        | RootSourceData::ChartEdge { .. }
                        | RootSourceData::SphericalEdge { .. },
                    ) => {
                        if request.parameter().is_zero() {
                            self.retained_endpoint_source(node, request.root(), false)?
                        } else if request.parameter().is_one() {
                            self.retained_endpoint_source(node, request.root(), true)?
                        } else {
                            None
                        }
                    },
                    None => {
                        return Err(crate::geometry::GeometryErrorKind::message(
                            "source field request references an unknown original root",
                        ));
                    },
                }
            } else {
                None
            };
            if let Some(position) = literal {
                visit(request, position)?;
            } else {
                if sampled.is_none() {
                    sampled = Some(self.site_sampler(node).sample_xy()?);
                }
                visit(
                    request,
                    sampled.expect("nonliteral requests retain their native source sample"),
                )?;
            }
        }
        Ok(())
    }
    /// Actual retained endpoint input for ONE original, not a geometry-bank hint.
    ///
    /// A projected limit, including numerical zero/one, supplies no endpoint
    /// qualification. Views sharing geometry override this per-original lookup
    /// to retain the eligible use's own source location.
    fn retained_endpoint_source(
        &self,
        node: u32,
        root: RootId,
        end: bool,
    ) -> Result<Option<Point>> {
        let [first, last] = self.original_endpoints(node, root)?;
        let retained = if end { last } else { first };
        if !retained {
            return Ok(None);
        }
        if self.site_sampler(node).positioning().is_one_sided() {
            return Ok(None);
        }
        let point = match self.source_catalog().source_root(root) {
            Some(RootSourceData::Point(point)) => point,
            Some(
                RootSourceData::PlanarEdge([first, last])
                | RootSourceData::ChartEdge {
                    points: [first, last],
                    ..
                }
                | RootSourceData::SphericalEdge {
                    points: [first, last],
                    ..
                },
            ) => {
                if end {
                    last
                } else {
                    first
                }
            },
            None => {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "retained source endpoint references an unknown original root",
                ));
            },
        };
        Ok(Some(point))
    }
    /// Lend each requested original's actual input on this current span sample.
    ///
    /// A generated station carries no endpoint receipt. Sewn sources override
    /// this boundary to retain each eligible use's own sheet and bank input.
    fn visit_span_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        span: usize,
        sampling: SpanSampling,
        parameter: &SourceSampleParameter,
        requests: &[RootRequest],
        mut visit: Visitor,
    ) -> Result<()> {
        if let Some(end) = parameter.event() {
            return self.visit_node_field_sources(self.span_endpoint(span, end), requests, visit);
        }
        let point = self
            .parameter_sampler(span, sampling, parameter)
            .sample_xy()?;
        for request in requests {
            visit(request, point)?;
        }
        Ok(())
    }
    /// Complete coordinate cover of every sampler position on this native span.
    ///
    /// This is a source-frame capability, not an endpoint-box inference for a
    /// geographic arc. Original-root samples are projected back onto the same
    /// native carrier; guards and native fractions keep their own parameter
    /// meaning. A whole-carrier cover may be coarse for a smaller interval.
    fn native_span_coordinate_cover(&self, _dart: u32) -> Result<Option<Bounds>> {
        Ok(None)
    }
    /// Complete cover on this sampler's directed interval.
    ///
    /// Follow the actual evaluator and any geometry uses it lends. A sewn
    /// contributor's other sheet is not uncertainty of a representative-only
    /// sampler; whole-carrier bank demand and original fields keep their owners.
    /// The default retains the coarser whole-carrier cover.
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        _sampling: SpanSampling,
        _parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        self.native_span_coordinate_cover(dart)
    }
    /// Complete source-coordinate cover BETWEEN the actual endpoint recipes.
    ///
    /// Numerical placement hints are not scalar interval limits. Missing
    /// whole-branch or independent-use positioning leaves the cover unavailable.
    fn source_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        source_placement::coordinate_cover(self, dart, sampling, limits)
    }
    /// Native evaluator declared by its owner, not inferred from a Chart domain.
    ///
    /// None retains a genuinely unavailable straight-input law.
    fn native_grid_curve(
        &self,
        _dart: u32,
    ) -> Result<Option<source_placement::grid::SourceGridCurve>> {
        Ok(None)
    }
    /// Lend each actual carrier's complete source-sheet input law for grid work.
    ///
    /// Keys are the SAME endpoint geometry-use carrier keys. Continue completes
    /// enumeration only; unresolved uses and source-directed splits remain owed.
    /// No target-domain, continuity, field or common-construction admission follows.
    fn visit_grid_input_intervals(
        &self,
        span: usize,
        sampling: SpanSampling,
        limits: [&source_location::SourceSampleParameter; 2],
        visit: &mut dyn FnMut(
            Option<sampling::GeometryCarrierKey>,
            source_placement::grid::SourceGridInterval,
        ) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        source_placement::grid::visit_native(self, span, sampling, limits, visit)
    }
    /// Choose a strictly intervening recipe or retain its actual plateau/gap.
    fn source_interval_station(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&source_location::SourceSampleParameter; 2],
        fraction: &ExactRational,
    ) -> Result<source_placement::SourceInterior> {
        source_placement::station(self, dart, sampling, limits, fraction)
    }
    /// Evaluate one actual current recipe in its angular gauge.
    ///
    /// The numerical direction carries no original authority or genuine Event
    /// and establishes no relationship with another source.
    fn angular_source_station(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameter: &source_location::SourceSampleParameter,
    ) -> Result<Option<source_placement::AngularSourceStation>> {
        source_placement::angular_source_station(self, dart, sampling, parameter)
    }
    /// Locate a numerical peer recipe under an already qualified angular law.
    ///
    /// Closed numerical limits remain generated parameters. No Event or original
    /// field authority transfers with the direction.
    fn locate_angular_source_station(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&source_location::SourceSampleParameter; 2],
        anchor: &source_placement::AngularSourceStation,
    ) -> Result<source_placement::SourceInterior> {
        source_placement::locate_angular_source_station(self, dart, sampling, limits, anchor)
    }
    /// Actual parameter-input resolution, not the native coordinate output type.
    fn source_parameter_resolution(
        &self,
        _dart: u32,
        sampling: SpanSampling,
    ) -> source_placement::SourceParameterResolution {
        use source_placement::SourceParameterResolution;
        match sampling {
            SpanSampling::Original(root) => match self.source_catalog().source_root(root) {
                Some(RootSourceData::PlanarEdge(_) | RootSourceData::Point(_)) => {
                    SourceParameterResolution::Exact
                },
                _ => SourceParameterResolution::NativeScalar,
            },
            SpanSampling::Native | SpanSampling::Guard => {
                if matches!(self.source_catalog().domain, TopologyDomain::Cartesian) {
                    SourceParameterResolution::Exact
                } else {
                    SourceParameterResolution::NativeScalar
                }
            },
        }
    }
    /// Evaluate a native span fraction, independently of original-root fractions.
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point>;
    /// Native span geometry before an exact Cartesian sample is narrowed.
    ///
    /// Angular sources retain their existing native observation floor. The
    /// parameter remains geometric and grants no original-field qualification.
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        let point = self.sample_native(dart, parameter)?;
        Ok([
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])
    }
    /// Evaluate a native geometric fraction without narrowing Cartesian lineage.
    ///
    /// Native angular samplers retain their parameter floor. The fraction is
    /// independent of original field provenance and literal endpoint credit.
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        self.sample_native_exact(dart, parameter.round()?)
    }
    /// Propose a native fraction without certifying an original-root parameter.
    fn project_native(&self, dart: u32, point: Point) -> Result<f64>;
    /// Project a geometric hint before narrowing an exact Cartesian carrier.
    ///
    /// The native angular default remains a numerical estimate. Neither this
    /// method nor its exact Cartesian implementation confers field provenance.
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        Ok(ExactRational::from_f64(self.project_native(
            dart,
            Point::new_raw_xy(point[0].round()?, point[1].round()?),
        )?))
    }
    /// Original root eligibility intervals, retaining repeated native occurrences.
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>>;
    /// Original field-eligibility ranges without avoidable parameter narrowing.
    ///
    /// These bounds preserve the producer's existing eligibility meaning. Their
    /// representation does not qualify an inverse or confer endpoint preference.
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        Ok(self
            .source_intervals(dart)?
            .into_iter()
            .map(|(root, bounds)| (root, bounds.map(ExactRational::from_f64)))
            .collect())
    }
    /// Locate field candidates at a point on this SAME named native carrier.
    ///
    /// Source geometry and root eligibility remain in their original coordinate
    /// frame. Cartesian projection stays rational; native angular projection
    /// retains its numerical floor. Every returned request is Unqualified,
    /// including zero/one: actual endpoint images are bound independently.
    fn request_span_point(
        &self,
        dart: u32,
        point: &[ExactRational; 2],
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        let ranges = coalesced_source_ranges(self.source_ranges(dart)?)?;
        let mut requests = Vec::with_capacity(ranges.len());
        for (root, [start, end]) in ranges {
            let source = self
                .source_catalog()
                .source_root(root)
                .expect("original source span root");
            let parameter = if let RootSourceData::PlanarEdge(points) = source {
                let parameter = project_rational_segment(
                    &points.map(|point| {
                        [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ]
                    }),
                    point,
                )?;
                if parameter.try_cmp(&start)?.is_lt() {
                    start
                } else if parameter.try_cmp(&end)?.is_gt() {
                    end
                } else {
                    parameter
                }
            } else {
                let curve = SourceCurve::<GeodesicMetric>::from_root(source, None)?;
                ExactRational::from_f64(
                    curve
                        .projection_parameter(Point::new_raw_xy(
                            point[0].round()?,
                            point[1].round()?,
                        ))?
                        .clamp(start.round()?, end.round()?),
                )
            };
            requests.push(RootRequest::projected_with_work(
                root,
                parameter,
                SourceParameterUncertainty::Unqualified,
                &mut Unmetered,
            )?);
        }
        Ok(RequestRowInput { axes, requests })
    }
    /// Bind original endpoint images and tagged generated requests at native sites.
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>>;
    /// Geometric endpoint parameter for this directed span's actual source use.
    ///
    /// A sewn node can retain different approaches on the same original root.
    /// Traversal must choose the span's use rather than an arbitrary request in
    /// that shared node's field row. `None` retains the ordinary staged node
    /// row without querying or allocating another one. This grants no field
    /// provenance.
    fn span_endpoint_parameter(
        &self,
        _dart: u32,
        _end: bool,
        _root: RootId,
    ) -> Result<Option<ExactRational>> {
        Ok(None)
    }
    /// Whether this native site is an actual original endpoint image.
    ///
    /// Cartesian source admission pins stored endpoints. Geographic adapters
    /// instead use their explicit native input-image tables.
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        let point = self.source_site(node)?;
        let endpoints = match self.source_catalog().source_root(root) {
            Some(RootSourceData::Point(point)) => [point; 2],
            Some(RootSourceData::PlanarEdge(points)) => points,
            Some(RootSourceData::ChartEdge { .. } | RootSourceData::SphericalEdge { .. }) => {
                unreachable!("geographic sources retain explicit endpoint-image identities")
            },
            None => return Ok([false; 2]),
        };
        Ok(endpoints.map(|endpoint| crate::geometry::same_point(point, endpoint)))
    }
    /// Distinct fixed-cut bank, without creating another original field record.
    fn publication_bank(&self, _node: u32) -> Option<bool> {
        None
    }
    /// Prescribed input-sized native events, never arbitrary noding growth.
    fn native_publication_causes(
        &self,
        _node: u32,
        _roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        Ok(Vec::new())
    }
    /// Projection-bank nodes whose proof-only straight subdivisions may be
    /// omitted from serialization after literal target admission.
    fn is_cut_bank(&self, _node: u32) -> bool {
        false
    }
    /// An interior carrier subdivision introduced only by the proof atlas.
    fn is_proof_carrier_port(&self, _node: u32) -> bool {
        false
    }
}

/// Keep owned and borrowed views on the same source-capability delegation path.
///
/// Borrowed source admission can own its native drawing without retaining the
/// source borrow; every sampler/field hook still delegates to that SAME source.
macro_rules! source_pointer {
    ($source:ident, $pointer:ty $(, $owned:item)*) => {
        impl<$source: RegionSource> RegionSource for $pointer {
            fn unchanged_spherical_source(&self) -> Option<&RetainedSphericalSource> {
                (**self).unchanged_spherical_source()
            }
            fn geometry_selection(&self) -> Result<CellSelection> {
                std::ops::Deref::deref(self).geometry_selection()
            }
            fn visit_original_native_intervals<Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>>(
                &self,
                dart: u32,
                visit: Visitor,
            ) -> Result<source_location::OriginalSampleProjection> {
                (**self).visit_original_native_intervals(dart, visit)
            }
            fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
                (**self).original_native_rays(span)
            }
            fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
                &self,
                node: u32,
                visit: Visitor,
            ) -> Result<source_location::OriginalSampleProjection> {
                (**self).visit_node_native_parameters(node,visit)
            }
            fn visit_spherical_node_stations<
                Visitor: FnMut(crate::geometry::topology::SphericalCarrierStation) -> Result<()>,
            >(
                &self,
                node: u32,
                original: &RetainedSphericalSource,
                visit: Visitor,
            ) -> Result<source_location::OriginalSampleProjection> {
                (**self).visit_spherical_node_stations(node,original,visit)
            }

            fn original_native_face(&self, face: u32) -> Option<u32> {
                (**self).original_native_face(face)
            }

            fn original_geometry(
                &self,
                address: &source_location::OriginalGeometryLocation,
            ) -> Result<[ExactRational; 2]> {
                std::ops::Deref::deref(self).original_geometry(address)
            }

            fn parameter_sampler<'source>(
                &'source self,
                span: usize,
                sampling: SpanSampling,
                parameter: &'source source_location::SourceSampleParameter,
            ) -> impl SourceSiteSampler + 'source {
                std::ops::Deref::deref(self).parameter_sampler(span, sampling, parameter)
            }

            fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
                &self,
                dart: u32,
                visit: Visitor,
            ) -> Result<()> {
                std::ops::Deref::deref(self).visit_original_carriers(dart, visit)
            }
            fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
                &self,
                node: u32,
                visit: Visitor,
            ) -> Result<()> {
                std::ops::Deref::deref(self).visit_node_original_carriers(node, visit)
            }
            $($owned)*
            fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>> {
                std::ops::Deref::deref(self).recipient_layouts()
            }
            fn native_row_support(&self) -> Option<&crate::geometry::graph::support::RowSupport> {
                std::ops::Deref::deref(self).native_row_support()
            }
            fn row_selection(&self, row: usize) -> Result<CellSelection> {
                std::ops::Deref::deref(self).row_selection(row)
            }
            fn window_row_selection(&self, row: usize, both_banks: bool) -> Result<CellSelection> {
                std::ops::Deref::deref(self).window_row_selection(row, both_banks)
            }
            fn polygon_faces(&self) -> Option<crate::geometry::graph::support::PolygonFaces<'_>> {
                std::ops::Deref::deref(self).polygon_faces()
            }
            fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
                std::ops::Deref::deref(self).polygon_selection(polygon)
            }
            fn window_polygon_selection(
                &self,
                polygon: usize,
                both_banks: bool,
            ) -> Result<CellSelection> {
                std::ops::Deref::deref(self).window_polygon_selection(polygon, both_banks)
            }
            fn source_catalog(&self) -> &SourceCatalog {
                std::ops::Deref::deref(self).source_catalog()
            }
            fn restricts_original_support(&self) -> bool {
                std::ops::Deref::deref(self).restricts_original_support()
            }
            fn current_drawing_envelopes(
                &self,
            ) -> Result<Option<Vec<crate::geometry::SourceEnvelope>>> {
                std::ops::Deref::deref(self).current_drawing_envelopes()
            }
            fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
                std::ops::Deref::deref(self).native_point_is_unselected(point)
            }
            fn native_circle_inputs(
                &self,
                span: usize,
                circle: &source_view::SourceCircle,
            ) -> Result<bool> {
                std::ops::Deref::deref(self).native_circle_inputs(span, circle)
            }
            fn proof_only_span(&self, dart: u32) -> bool {
                std::ops::Deref::deref(self).proof_only_span(dart)
            }
            fn is_axis_guard(&self, dart: u32) -> bool {
                std::ops::Deref::deref(self).is_axis_guard(dart)
            }
            fn source_site(&self, node: u32) -> Result<Point> {
                std::ops::Deref::deref(self).source_site(node)
            }
            fn site_sampler(&self, node: u32) -> impl SourceSiteSampler + '_ {
                std::ops::Deref::deref(self).site_sampler(node)
            }
            fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
                std::ops::Deref::deref(self).source_exact_site(node)
            }
            fn visit_node_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
                &self,
                node: u32,
                requests: &[RootRequest],
                visit: Visitor,
            ) -> Result<()> {
                std::ops::Deref::deref(self).visit_node_field_sources(node, requests, visit)
            }
            fn visit_span_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
                &self, span: usize, sampling: SpanSampling, parameter: &SourceSampleParameter,
                requests: &[RootRequest],
                visit: Visitor,
            ) -> Result<()> {
                std::ops::Deref::deref(self).visit_span_field_sources(span, sampling, parameter, requests, visit)
            }
            fn retained_endpoint_source(
                &self,
                node: u32,
                root: RootId,
                end: bool,
            ) -> Result<Option<Point>> {
                std::ops::Deref::deref(self).retained_endpoint_source(node, root, end)
            }
            fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
                std::ops::Deref::deref(self).native_span_coordinate_cover(dart)
            }
            fn source_exact_interval_coordinate_cover(
                &self,
                dart: u32,
                sampling: SpanSampling,
                parameters: [&ExactRational; 2],
            ) -> Result<Option<Bounds>> {
                std::ops::Deref::deref(self)
                    .source_exact_interval_coordinate_cover(dart, sampling, parameters)
            }
            fn source_interval_coordinate_cover(
                &self,dart:u32,sampling:SpanSampling,limits:[&source_location::SourceSampleParameter;2],
            )->Result<Option<Bounds>>{
                (**self).source_interval_coordinate_cover(dart,sampling,limits)
            }
            fn native_grid_curve(&self, dart:u32) -> Result<Option<source_placement::grid::SourceGridCurve>> {
                (**self).native_grid_curve(dart)
            }
            fn visit_grid_input_intervals(
                &self,span:usize,sampling:SpanSampling,
                limits:[&source_location::SourceSampleParameter;2],
                visit:&mut dyn FnMut(Option<sampling::GeometryCarrierKey>,source_placement::grid::SourceGridInterval)->std::ops::ControlFlow<()>,
            )->Result<std::ops::ControlFlow<()>> {
                (**self).visit_grid_input_intervals(span,sampling,limits,visit)
            }
            fn source_interval_station(
                &self,dart:u32,sampling:SpanSampling,limits:[&source_location::SourceSampleParameter;2],fraction:&ExactRational,
            )->Result<source_placement::SourceInterior>{
                (**self).source_interval_station(dart,sampling,limits,fraction)
            }
            fn angular_source_station(
                &self,dart:u32,sampling:SpanSampling,parameter:&source_location::SourceSampleParameter,
            )->Result<Option<source_placement::AngularSourceStation>>{
                (**self).angular_source_station(dart,sampling,parameter)
            }
            fn locate_angular_source_station(
                &self,dart:u32,sampling:SpanSampling,limits:[&source_location::SourceSampleParameter;2],
                anchor:&source_placement::AngularSourceStation,
            )->Result<source_placement::SourceInterior>{
                (**self).locate_angular_source_station(dart,sampling,limits,anchor)
            }
            fn source_parameter_resolution(
                &self,dart:u32,sampling:SpanSampling,
            )->source_placement::SourceParameterResolution{
                (**self).source_parameter_resolution(dart,sampling)
            }
            fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
                std::ops::Deref::deref(self).sample_native(dart, parameter)
            }
            fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
                std::ops::Deref::deref(self).sample_native_exact(dart, parameter)
            }
            fn sample_native_fraction(
                &self,
                dart: u32,
                parameter: &ExactRational,
            ) -> Result<[ExactRational; 2]> {
                std::ops::Deref::deref(self).sample_native_fraction(dart, parameter)
            }
            fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
                std::ops::Deref::deref(self).project_native(dart, point)
            }
            fn project_native_exact(
                &self,
                dart: u32,
                point: &[ExactRational; 2],
            ) -> Result<ExactRational> {
                std::ops::Deref::deref(self).project_native_exact(dart, point)
            }
            fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
                std::ops::Deref::deref(self).source_intervals(dart)
            }
            fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
                std::ops::Deref::deref(self).source_ranges(dart)
            }
            fn request_span_point(
                &self,
                dart: u32,
                point: &[ExactRational; 2],
                axes: CoordinateAxes,
            ) -> Result<RequestRowInput> {
                std::ops::Deref::deref(self).request_span_point(dart, point, axes)
            }
            fn request_nodes(
                &self,
                nodes: &[u32],
                axes: CoordinateAxes,
            ) -> Result<Vec<RequestRowInput>> {
                std::ops::Deref::deref(self).request_nodes(nodes, axes)
            }
            fn span_endpoint_parameter(
                &self,
                dart: u32,
                end: bool,
                root: RootId,
            ) -> Result<Option<ExactRational>> {
                std::ops::Deref::deref(self).span_endpoint_parameter(dart, end, root)
            }
            fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
                std::ops::Deref::deref(self).original_endpoints(node, root)
            }
            fn publication_bank(&self, node: u32) -> Option<bool> {
                std::ops::Deref::deref(self).publication_bank(node)
            }
            fn native_publication_causes(
                &self,
                node: u32,
                roots: &[RootRequest],
            ) -> Result<Vec<PublicationCause>> {
                std::ops::Deref::deref(self).native_publication_causes(node, roots)
            }
            fn is_cut_bank(&self, node: u32) -> bool {
                std::ops::Deref::deref(self).is_cut_bank(node)
            }
            fn is_proof_carrier_port(&self, node: u32) -> bool {
                std::ops::Deref::deref(self).is_proof_carrier_port(node)
            }
        }
    };
}

source_pointer!(
    C,
    Arc<C>,
    fn prepare_source_windows<Account: RegionAccounts>(
        &self,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        C::draw_source_windows(Arc::clone(self), windows, axes, context, precision, budget)
    },
    fn draw_source_windows<Account: RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        C::draw_source_windows(
            Arc::clone(self.as_ref()),
            windows,
            axes,
            context,
            precision,
            budget,
        )
    }
);
source_pointer!(C, &C);

/// Native incident carriers when the unchanged drawing itself owns the nodes.
fn visit_incident_original_carriers(
    source: &impl RegionSource,
    node: u32,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    for dart in source.incident_darts(node) {
        source.visit_original_carriers(dart, &mut visit)?;
    }
    Ok(())
}

/// Endpoint geometry plus an explicit census of otherwise-untransported uses.
fn visit_incident_native_parameters<C: RegionSource + ?Sized>(
    source: &C,
    node: u32,
    mut visit: impl FnMut(usize, ExactRational) -> Result<()>,
) -> Result<source_location::OriginalSampleProjection> {
    let mut complete = true;
    let mut seen = std::collections::BTreeSet::new();
    for dart in source.incident_darts(node) {
        complete &= matches!(
            source.visit_original_native_intervals(dart, |interval| {
                seen.insert(interval.span());
                visit(interval.span(), interval.directed()[0].clone())
            })?,
            source_location::OriginalSampleProjection::Complete
        );
    }
    source.visit_node_original_carriers(node, |span| {
        complete &= seen.contains(&span);
        Ok(())
    })?;
    Ok(if complete {
        source_location::OriginalSampleProjection::Complete
    } else {
        source_location::OriginalSampleProjection::Unresolved
    })
}

impl RegionSource for RetainedSphericalSource {
    fn unchanged_spherical_source(&self) -> Option<&RetainedSphericalSource> {
        Some(self)
    }
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.selected_cells())
    }
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        self.unoccupied_face_at(point)
            .map(|face| Some(face.is_some()))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &source_view::SourceCircle,
    ) -> Result<bool> {
        let dart = forward_dart(span);
        let [a, b] = self
            .span_nodes(span)
            .map(|node| self.source_exact_site(node));
        let points = [a?, b?];
        if !circle.ordinary_limits(self.sources(), &points)? {
            return Ok(false);
        }
        circle.declared_roots(
            self.sources(),
            self.span_bindings(dart).map(|(binding, _)| binding.root()),
        )
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        visit(source_view::OriginalNativeInterval::whole(dart))?;
        Ok(source_location::OriginalSampleProjection::Complete)
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        Some(face)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        visit_incident_original_carriers(self, node, visit)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        visit((dart / 2) as usize)
    }
    fn draw_source_windows<Account: RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        SphericalWindowSource::build(self, windows, axes, context, precision, budget)
            .map(source_view::SourceRestrictionDrawing::Spherical)
            .map(Some)
    }
    fn native_row_support(&self) -> Option<&RowSupport> {
        Some(self.row_support())
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        Ok(self.selected_row_cells(row))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(self.conversion_polygon_support().faces())
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        Ok(self.conversion_polygon_selection(polygon))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Self::source_site(self, node)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let t = ExactRational::from_f64(parameter);
        let station = if dart & 1 == 0 {
            t
        } else {
            ExactRational::one().try_subtract(&t)?
        };
        self.sample_even((dart / 2) as usize, &station)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        let complement;
        let station = if dart & 1 == 0 {
            parameter
        } else {
            complement = ExactRational::one().try_subtract(parameter)?;
            &complement
        };
        let point = self.sample_even((dart / 2) as usize, station)?;
        Ok([
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        self.project_carrier(false, dart, point)
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        self.project_semantic_execution(
            dart,
            Point::new_raw_xy(point[0].round()?, point[1].round()?),
        )
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        Ok(self
            .span_bindings(dart)
            .filter_map(|(binding, _)| Some((binding.root(), binding.interval()?)))
            .collect())
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        self.request_sites(nodes, axes)
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        Ok(self
            .original_images(root)
            .map_or([false; 2], |images| images.map(|image| image == node)))
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        publication::spherical_causes(self, node, roots)
    }
}

impl RegionSource for SelectedPlanarComplex<'_> {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.conversion_selection())
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        visit(source_view::OriginalNativeInterval::whole(dart))?;
        Ok(source_location::OriginalSampleProjection::Complete)
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        Some(face)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        visit_incident_original_carriers(self, node, visit)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        visit((dart / 2) as usize)
    }
    fn native_row_support(&self) -> Option<&RowSupport> {
        Some(self.row_support())
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        Ok(self.conversion_row_selection(row))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        self.conversion_polygon_support()
            .map(PolygonMembership::faces)
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        Ok(self
            .conversion_polygon_selection(polygon)
            .expect("original-source construction retains member support"))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.node(node))
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        self.exact_node(node)
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<source_placement::grid::SourceGridCurve>> {
        Ok(Some(source_placement::grid::SourceGridCurve::Literal(
            planar_span_points(self, dart)?,
        )))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        intervals::cartesian_carrier_cover(self, dart)
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        intervals::straight_interval_cover(self, dart, sampling, parameters, None)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let [start, end] = self.span_endpoints(dart).map(crate::geometry::XY::point);
        SourceCurve::<GeodesicMetric>::new([start, end], SourceArcContext::cartesian())?
            .sample_xy(parameter)
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        sample_planar_exact(self, dart, parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        sample_planar_fraction(self, dart, parameter)
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let points = self.span_endpoints(dart).map(crate::geometry::XY::point);
        SourceCurve::<GeodesicMetric>::new(points, SourceArcContext::cartesian())?
            .projection_parameter(point)
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        project_planar_exact(self, dart, point)
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        planar_source_intervals(self.span_sources(dart)?)
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        planar_source_ranges(self.span_sources(dart)?)
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        self.node_requests(nodes, axes)
    }
}

impl RegionSource for FrozenPlanarComplex {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(CellSelection::overlay(
            self.row_support(),
            crate::geometry::OverlayOp::Union,
        ))
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        visit(source_view::OriginalNativeInterval::whole(dart))?;
        Ok(source_location::OriginalSampleProjection::Complete)
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        Some(face)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        visit_incident_original_carriers(self, node, visit)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        visit((dart / 2) as usize)
    }
    fn draw_source_windows<Account: RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        _axes: CoordinateAxes,
        _context: &SourceArcContext<'_, '_, GeodesicMetric>,
        _precision: &ConversionPrecision,
        _budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        let selection =
            CellSelection::overlay(self.row_support(), crate::geometry::OverlayOp::Union);
        source_view::SourceRestrictionDrawing::straight(self, windows, &selection).map(Some)
    }
    fn native_row_support(&self) -> Option<&RowSupport> {
        Some(self.row_support())
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        Ok(self.conversion_row_selection(row))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(self.conversion_polygon_support().faces())
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        Ok(self.conversion_polygon_selection(polygon))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.node(node))
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        self.exact_node(node)
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<source_placement::grid::SourceGridCurve>> {
        Ok(Some(source_placement::grid::SourceGridCurve::Literal(
            planar_span_points(self, dart)?,
        )))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        intervals::cartesian_carrier_cover(self, dart)
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        intervals::straight_interval_cover(self, dart, sampling, parameters, None)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let [start, end] = self.span_endpoints(dart).map(crate::geometry::XY::point);
        SourceCurve::<GeodesicMetric>::new([start, end], SourceArcContext::cartesian())?
            .sample_xy(parameter)
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        sample_planar_exact(self, dart, parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        sample_planar_fraction(self, dart, parameter)
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let points = self.span_endpoints(dart).map(crate::geometry::XY::point);
        SourceCurve::<GeodesicMetric>::new(points, SourceArcContext::cartesian())?
            .projection_parameter(point)
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        project_planar_exact(self, dart, point)
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        planar_source_intervals(self.span_sources(dart))
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        planar_source_ranges(self.span_sources(dart))
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        Ok(self.node_requests(nodes, axes))
    }
}

/// Original Cartesian bindings have one numerical sampling interpretation in
/// borrowed and frozen phases; their exact endpoint qualification remains stored.
fn planar_source_intervals(
    intervals: Vec<(RootId, [topology::TraceParameter; 2])>,
) -> Result<Vec<(RootId, [f64; 2])>> {
    planar_source_ranges(intervals)?
        .into_iter()
        .map(|(root, [start, end])| Ok((root, [start.round()?, end.round()?])))
        .collect()
}

/// Preserve the exact values of existing Cartesian eligibility descriptors.
fn planar_source_ranges(
    intervals: Vec<(RootId, [topology::TraceParameter; 2])>,
) -> Result<Vec<(RootId, [ExactRational; 2])>> {
    intervals
        .into_iter()
        .map(|(root, parameters)| {
            let mut parameters = parameters.map(|parameter| match parameter {
                topology::TraceParameter::Retained(parameter)
                | topology::TraceParameter::Projected(parameter) => parameter,
            });
            if parameters[0].try_cmp(&parameters[1])?.is_gt() {
                parameters.reverse();
            }
            Ok((root, parameters))
        })
        .collect()
}

/// Exact Cartesian native endpoints in the requested dart's traversal order.
fn planar_span_points(
    source: &(impl RegionSource + ?Sized),
    dart: u32,
) -> Result<[[ExactRational; 2]; 2]> {
    let nodes = source.dart_nodes(dart);
    Ok([
        source.source_exact_site(nodes[0])?,
        source.source_exact_site(nodes[1])?,
    ])
}

/// Station a straight Cartesian native span before absolute coordinate narrowing.
fn sample_planar_exact(
    source: &impl RegionSource,
    dart: u32,
    parameter: f64,
) -> Result<[ExactRational; 2]> {
    sample_planar_fraction(source, dart, &ExactRational::from_f64(parameter))
}

/// Exact stationing shared by native fractions and original-root projections.
fn sample_planar_fraction(
    source: &(impl RegionSource + ?Sized),
    dart: u32,
    parameter: &ExactRational,
) -> Result<[ExactRational; 2]> {
    interpolate_rational_segment(&planar_span_points(source, dart)?, parameter)
}

/// Evaluate a geometric fraction in its declared original or native family.
///
/// Cartesian lineage remains rational. Angular roots retain their own sampler
/// floor. Original geometry is not projected onto and resampled through a native
/// carrier: angular and ray-blend fractions are different evaluation recipes.
/// Derived/banked views retain their per-use handling in parameter_sampler.
fn sample_original_fraction(
    source: &(impl RegionSource + ?Sized),
    dart: u32,
    root: Option<RootId>,
    parameter: &ExactRational,
) -> Result<[ExactRational; 2]> {
    if let Some(root) = root {
        let location = source_location::OriginalGeometryLocation::Root {
            root,
            parameter: parameter.clone(),
        };
        source_view::original_point_near_span(source, dart, source.original_geometry(&location)?)
    } else {
        source.sample_native_fraction(dart, parameter)
    }
}

/// Project on a named exact Cartesian native span, in requested traversal order.
fn project_planar_exact(
    source: &impl RegionSource,
    dart: u32,
    point: &[ExactRational; 2],
) -> Result<ExactRational> {
    project_rational_segment(&planar_span_points(source, dart)?, point)
}

/// Earliest original record's longitude, independent of a codec's bank choice.
fn first_source_longitude(
    sources: &SourceCatalog,
    requests: &[RootRequest],
    scope: Option<OriginalScope>,
) -> Option<f64> {
    requests
        .iter()
        .find(|request| scope.is_none_or(|scope| scope.includes_root(sources, request.root())))
        .and_then(|request| sources.source_root(request.root()))
        .map(|root| match root {
            RootSourceData::Point(point) => point.x,
            RootSourceData::PlanarEdge(points)
            | RootSourceData::ChartEdge { points, .. }
            | RootSourceData::SphericalEdge { points, .. } => points[0].x,
        })
}

impl SelectedChartComplex {
    /// Exact directed Chart lift on a nonpolar, unaliased meridian.
    fn ordinary_meridian_lift(&self, dart: u32) -> Result<Option<[[ExactRational; 2]; 2]>> {
        let [a, b] = self.conversion_ordinary_exact_span_points(dart)?;
        let ends = [[a.x, a.y], [b.x, b.y]];
        let circle = source_view::SourceCircle::Meridian(ends[0][0].clone());
        Ok((circle.ordinary_limits(self.source_catalog(), &ends)?
            && self.native_circle_inputs((dart / 2) as usize, &circle)?)
        .then_some(ends))
    }
}

impl RegionSource for SelectedChartComplex {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(CellSelection::overlay(
            self.row_support(),
            crate::geometry::OverlayOp::Union,
        ))
    }
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        self.area_query()?
            .unoccupied_face_at(point)
            .map(|face| Some(face.is_some()))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &source_view::SourceCircle,
    ) -> Result<bool> {
        let dart = forward_dart(span);
        let Some(source_placement::grid::SourceGridCurve::Chart { source, edge }) =
            self.native_grid_curve(dart)?
        else {
            return Ok(false);
        };
        if edge.retained_displacement().periods() != 0 {
            return Ok(false);
        }
        let points = source.map(|point| {
            [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]
        });
        circle.ordinary_limits(self.source_catalog(), &points)
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<source_placement::grid::SourceGridCurve>> {
        source_placement::grid::SourceGridCurve::chart(
            self.conversion_span_points(dart)?,
            self.frame(),
            None,
        )
        .map(Some)
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        visit(source_view::OriginalNativeInterval::whole(dart))?;
        Ok(source_location::OriginalSampleProjection::Complete)
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        Some(face)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        visit_incident_original_carriers(self, node, visit)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        visit((dart / 2) as usize)
    }
    fn native_row_support(&self) -> Option<&RowSupport> {
        Some(self.row_support())
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        Ok(self.conversion_row_selection(row))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        self.conversion_polygon_support()
            .map(PolygonMembership::faces)
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        Ok(self
            .conversion_polygon_selection(polygon)
            .expect("original-source construction retains member support"))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.conversion_sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.node(node))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        let limits = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        source_placement::coordinate_cover(self, dart, SpanSampling::Native, limits.each_ref())
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        if matches!(sampling, SpanSampling::Original(_)) {
            // Root placement and its nearest-sheet correspondence retain their
            // separate owner; native interval fractions cannot replace them.
            return Ok(None);
        }
        if let Some(ends) = self.ordinary_meridian_lift(dart)? {
            let eval = |parameter| interpolate_rational_segment(&ends, parameter);
            let [a, b] = [eval(parameters[0])?, eval(parameters[1])?];
            let [ax, ay] = [a[0].outward_bounds()?, a[1].outward_bounds()?];
            let [bx, by] = [b[0].outward_bounds()?, b[1].outward_bounds()?];
            return Ok(Some(Bounds::new_raw(
                ax.0.min(bx.0),
                ay.0.min(by.0),
                ax.1.max(bx.1),
                ay.1.max(by.1),
            )));
        }
        // parameter_sampler owns the even current span. Directed queries reverse
        // that parameter, not the sampler's written sheet or endpoint records.
        let reversed = if dart & 1 == 0 {
            None
        } else {
            Some([
                ExactRational::one().try_subtract(parameters[0])?,
                ExactRational::one().try_subtract(parameters[1])?,
            ])
        };
        let parameters = reversed
            .as_ref()
            .map_or(parameters, <[ExactRational; 2]>::each_ref);
        // This is the actual native sampler body, including scalar parameter and
        // coordinate floors and its literal source-sheet endpoint exceptions.
        let curve = SourceCurve::<GeodesicMetric>::new(
            self.conversion_span_points(dart & !1)?,
            SourceArcContext::new(TopologyDomain::Chart(self.frame()), None),
        )?;
        Ok(curve.coordinate_bounds(parameters)?.and_then(|covers| {
            covers.into_iter().reduce(|mut first, next| {
                first.include_bounds(next);
                first
            })
        }))
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        SourceCurve::<GeodesicMetric>::new(
            self.conversion_span_points(dart)?,
            SourceArcContext::new(TopologyDomain::Chart(self.frame()), None),
        )?
        .sample_xy(parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        if let Some(points) = self.ordinary_meridian_lift(dart)? {
            // The original Chart clock is affine on this exact retained lift.
            // Rounding its latitude first can turn an interior original request
            // into the distinct genuine Event at a selected window limit.
            return interpolate_rational_segment(&points, parameter);
        }
        self.sample_native_exact(dart, parameter.round()?)
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        SourceCurve::<GeodesicMetric>::new(
            self.conversion_span_points(dart)?,
            SourceArcContext::new(TopologyDomain::Chart(self.frame()), None),
        )?
        .projection_parameter(point)
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        self.conversion_span_sources(dart)
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        self.conversion_requests(nodes, axes)
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        Ok(self
            .conversion_original_images(root)
            .map_or([false; 2], |images| images.map(|image| image == node)))
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let guards = self.conversion_guard_keys(node);
        let mut causes = Vec::new();
        for request in roots {
            causes.extend(guards.iter().map(|&guard| PublicationCause::ChartCut {
                root: request.root(),
                guard,
            }));
        }
        publication::append_pole_causes(
            &mut causes,
            TopologyDomain::Chart(self.frame()),
            self.node(node),
            roots,
        );
        Ok(causes)
    }
}

impl RegionSource for SelectedChartCut {
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        self.native_covers(point).map(|covered| Some(!covered))
    }

    fn geometry_selection(&self) -> Result<CellSelection> {
        let selected = self.conversion_selection()?;
        Ok(CellSelection {
            faces: selected
                .faces
                .into_iter()
                .map(|face| face.is_some())
                .collect(),
            spans: selected.spans,
            nodes: selected.nodes,
        })
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<source_placement::grid::SourceGridCurve>> {
        let nodes = self.dart_nodes(dart);
        Ok(Some(source_placement::grid::SourceGridCurve::Literal([
            self.source_exact_site(nodes[0])?,
            self.source_exact_site(nodes[1])?,
        ])))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &source_view::SourceCircle,
    ) -> Result<bool> {
        let points = self
            .span_nodes(span)
            .map(|node| self.source_exact_site(node));
        let [first, last] = points;
        circle.ordinary_limits(self.source_catalog(), &[first?, last?])
    }
    fn original_native_face(&self, face: u32) -> Option<u32> {
        self.original_face(face)
            .and_then(|parent| self.original().original_native_face(parent))
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        let mut current = self
            .span_nodes((dart / 2) as usize)
            .map(|node| self.original_node(node));
        if dart & 1 != 0 {
            current.reverse();
        }
        let mut complete = true;
        for parent in self.source_darts(dart) {
            let ends = self.original().span_nodes((parent / 2) as usize);
            if ends[0] == ends[1] {
                complete = false;
                continue;
            }
            let original = parent & !1;
            if current == ends {
                visit(source_view::OriginalNativeInterval::whole(original))?;
            } else if current == [ends[1], ends[0]] {
                visit(source_view::OriginalNativeInterval::whole(original ^ 1))?;
            } else {
                // Nomination without genuine endpoint images is not a whole
                // native interval and cannot borrow field fractions.
                complete = false;
            }
        }
        Ok(if complete {
            source_location::OriginalSampleProjection::Complete
        } else {
            source_location::OriginalSampleProjection::Unresolved
        })
    }
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<source_location::OriginalSampleProjection> {
        self.original()
            .visit_node_native_parameters(self.original_node(node), visit)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        self.original()
            .visit_node_original_carriers(self.original_node(node), visit)
    }

    fn original_geometry(
        &self,
        address: &source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.original().original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for original in self.source_darts(dart) {
            visit((original / 2) as usize)?;
        }
        Ok(())
    }
    fn draw_source_windows<Account: RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        self.as_ref()
            .prepare_source_windows(windows, axes, context, precision, budget)
    }
    fn prepare_source_windows<Account: RegionAccounts>(
        &self,
        windows: &[Bounds],
        _axes: CoordinateAxes,
        _context: &SourceArcContext<'_, '_, GeodesicMetric>,
        _precision: &ConversionPrecision,
        _budget: &mut Account,
    ) -> Result<Option<source_view::SourceRestrictionDrawing>> {
        let selected = self.window_selection(windows)?;
        let selection = CellSelection {
            faces: selected
                .faces
                .into_iter()
                .map(|face| face.is_some())
                .collect(),
            spans: selected.spans,
            nodes: selected.nodes,
        };
        source_view::SourceRestrictionDrawing::straight(self, windows, &selection).map(Some)
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.conversion_row_selection(row)
    }
    fn window_row_selection(&self, row: usize, both_banks: bool) -> Result<CellSelection> {
        self.window_row_cells(row, both_banks)
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        self.conversion_polygon_faces()
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.conversion_scope_selection(OriginalScope::Polygon(polygon))
    }
    fn window_polygon_selection(&self, polygon: usize, both_banks: bool) -> Result<CellSelection> {
        self.window_scope_cells(OriginalScope::Polygon(polygon), both_banks)
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.node(node))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        intervals::cartesian_carrier_cover(self, dart)
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        intervals::straight_interval_cover(
            self,
            dart,
            sampling,
            parameters,
            Some(self.original().frame().longitude()),
        )
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let mut points = self
            .span_nodes((dart / 2) as usize)
            .map(|node| self.node(node));
        if dart & 1 != 0 {
            points.reverse();
        }
        SourceCurve::<GeodesicMetric>::new(points, SourceArcContext::cartesian())?
            .sample_xy(parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        let points = planar_span_points(self, dart)?;
        let circle = source_view::SourceCircle::Meridian(points[0][0].clone());
        if circle.ordinary_limits(self.source_catalog(), &points)? {
            // This selected native primitive is an affine lift in the ordinary
            // meridian sheet. Narrowing either the traversal fraction or its
            // latitude would change a strict station beside a window limit.
            return interpolate_rational_segment(&points, parameter);
        }
        self.sample_native_exact(dart, parameter.round()?)
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let mut points = self
            .span_nodes((dart / 2) as usize)
            .map(|node| self.node(node));
        if dart & 1 != 0 {
            points.reverse();
        }
        let longitude = self
            .original()
            .frame()
            .longitude()
            .nearest_longitude_alias(points[0].x.midpoint(points[1].x), point.x)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        SourceCurve::<GeodesicMetric>::new(points, SourceArcContext::cartesian())?
            .projection_parameter(Point::new_raw_xy(longitude, point.y))
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        let mut intervals = Vec::new();
        for original in self.source_darts(dart) {
            intervals.extend(self.original().conversion_span_sources(original)?);
        }
        Ok(intervals)
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        self.requests(nodes, axes)
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        self.original()
            .original_endpoints(self.original_node(node), root)
    }
    #[expect(
        clippy::float_cmp,
        reason = "the raw executor has exact fixed seam banks"
    )]
    fn publication_bank(&self, node: u32) -> Option<bool> {
        let point = self.node(node);
        (point.x.abs() == self.original().frame().longitude().half_period())
            .then_some(point.x > 0.0)
    }
    fn is_cut_bank(&self, node: u32) -> bool {
        self.publication_bank(node).is_some()
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let mut causes = self
            .original()
            .native_publication_causes(self.original_node(node), roots)?;
        if self.is_cut_bank(node) {
            causes.extend(
                roots
                    .iter()
                    .map(|request| PublicationCause::MeridianCut(request.root())),
            );
        }
        Ok(causes)
    }
}

/// One original root contributes once even when native conditioning retains
/// several occurrences or eligibility sections on this source span.
fn coalesced_intervals(mut intervals: Vec<(RootId, [f64; 2])>) -> Vec<(RootId, [f64; 2])> {
    intervals.sort_unstable_by_key(|&(root, _)| root);
    intervals.dedup_by(|later, earlier| {
        if later.0 != earlier.0 {
            return false;
        }
        earlier.1[0] = earlier.1[0].min(later.1[0]);
        earlier.1[1] = earlier.1[1].max(later.1[1]);
        true
    });
    intervals
}

/// The existing one-contributor-per-root rule over unnarrowed eligibility values.
fn coalesced_source_ranges(
    mut ranges: Vec<(RootId, [ExactRational; 2])>,
) -> Result<Vec<(RootId, [ExactRational; 2])>> {
    ranges.sort_unstable_by_key(|(root, _)| *root);
    try_dedup_by(
        &mut ranges,
        |(root, [start, end]), (previous, [lower, upper])| {
            if root != previous {
                return Ok(false);
            }
            if start.try_cmp(lower)?.is_lt() {
                std::mem::swap(start, lower);
            }
            if end.try_cmp(upper)?.is_gt() {
                std::mem::swap(end, upper);
            }
            Ok(true)
        },
    )?;
    Ok(ranges)
}

/// A coordinate port and its fraction on this span's owning sampler.
#[derive(Clone)]
struct SpanSample<Parameter = SourceSampleParameter> {
    port: usize,
    parameter: Parameter,
}

/// Geometry/parameter ownership retained across admission-driven refinement.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum SpanSampling {
    /// Chosen parameter on this original catalog root, not a native fraction.
    Original(RootId),
    /// Fraction on the prepared source view's native carrier.
    Native,
    /// Computational guards and fixed-executor straight bank images have no
    /// original contributor or optional positional target.
    Guard,
}

/// Choose the canonical original geometry root for an ordinary span.
fn source_span_primary(source: &impl RegionSource, dart: u32) -> Result<Option<RootId>> {
    Ok(source
        .source_intervals(dart)?
        .into_iter()
        .map(|(root, _)| root)
        .min())
}

/// Select the ordinary span recipe after choosing its canonical original root.
///
/// Original sampling requires two distinct exact root parameters. Otherwise
/// the current native carrier owns the interval.
fn source_span_sampling(
    source: &impl RegionSource,
    dart: u32,
    primary: Option<RootId>,
) -> Result<(SpanSampling, [ExactRational; 2])> {
    if let Some(root) = primary
        && let Some((first, last)) = source
            .span_endpoint_parameter(dart, false, root)?
            .zip(source.span_endpoint_parameter(dart, true, root)?)
        && first != last
    {
        return Ok((SpanSampling::Original(root), [first, last]));
    }
    Ok((SpanSampling::Native, [
        ExactRational::zero(),
        ExactRational::one(),
    ]))
}

struct SpanImage {
    sampling: SpanSampling,
    samples: Vec<SpanSample>,
    /// Logical source cuts remain distinct from emitted coordinate samples.
    events: Vec<ExactRational>,
}

impl SpanImage {
    /// Bind both genuine endpoints in this span's declared sampler coordinates.
    fn new(sampling: SpanSampling, ports: [usize; 2], parameters: [ExactRational; 2]) -> Self {
        Self {
            sampling,
            samples: ports
                .into_iter()
                .zip(parameters)
                .enumerate()
                .map(|(side, (port, parameter))| SpanSample {
                    port,
                    parameter: SourceSampleParameter::endpoint(side != 0, parameter),
                })
                .collect(),
            events: Vec::new(),
        }
    }

    /// Retain exact interior primitive cuts without asserting an image fact.
    fn add_events(&mut self, events: impl IntoIterator<Item = ExactRational>) -> Result<usize> {
        let first = self
            .samples
            .first()
            .expect("span start")
            .parameter
            .parameter();
        let last = self.samples.last().expect("span end").parameter.parameter();
        let (lower, upper) = if first.try_cmp(last)?.is_le() {
            (first, last)
        } else {
            (last, first)
        };
        let before = self.events.len();
        for event in events {
            if event.try_cmp(lower)?.is_gt() && event.try_cmp(upper)?.is_lt() {
                self.events.push(event);
            }
        }
        try_sort_by(&mut self.events, ExactRational::try_cmp)?;
        self.events.dedup();
        Ok(self.events.len().wrapping_sub(before))
    }
}

/// Source-interval progress is independent of emitted coordinate insertion.
#[derive(Clone, Copy, Default)]
pub(super) struct RefinementProgress {
    primitive_steps: usize,
    geometry_changed: bool,
}

impl RefinementProgress {
    /// At least one new source cut or coordinate port was retained.
    ///
    /// A false result is not disjointness or proof of output impossibility.
    pub(super) const fn advanced(self) -> bool {
        self.primitive_steps != 0 || self.geometry_changed()
    }

    /// Coordinates or source-piece connectivity changed; rebuild the walks.
    ///
    /// Creating or removing a bank can change the drawing without allocating
    /// another coordinate port.
    pub(super) const fn geometry_changed(self) -> bool {
        self.geometry_changed
    }
}

/// Canonical interval namespace shared by mapped admission and source feedback.
///
/// Chord indices follow native span order, then adjacent samples in that span.
/// Omitted proof roles have no interval indices. Every included span has already
/// materialized its endpoints before either consumer traverses this sequence.
fn mapped_spans<'a>(
    images: &'a [Option<SpanImage>],
    roles: &'a [ProofSpan],
) -> impl Iterator<Item = (usize, ProofSpan, &'a SpanImage)> + Clone + 'a {
    debug_assert_eq!(
        images.len(),
        roles.len(),
        "mapped spans belong to one native owner"
    );
    images
        .iter()
        .zip(roles)
        .enumerate()
        .filter(|(_, (_, role))| !matches!(role, ProofSpan::Omitted))
        .map(|(span, (image, &role))| {
            (
                span,
                role,
                image
                    .as_ref()
                    .expect("included source spans retain their complete image"),
            )
        })
}

/// Work justified by source incidence, the positional objective, or both.
#[derive(Clone, Copy)]
enum RefinementGoal {
    Topology,
    Position,
    TopologyAndPosition,
}

/// Required admission on the same image, with its complete current walks.
///
/// A pending image keeps its preparation and accounts. Only Admitted may feed
/// field resolution or final tile publication.
pub(super) enum RequiredAdmission<T, Pending = T> {
    Admitted(T),
    NeedsSource(Pending),
    NeedsConstruction(Pending),
}

impl<T, Pending> RequiredAdmission<T, Pending> {
    /// Assert the admitted outcome expected by a concrete owner regression.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion) fn expect_admitted(self, message: &str) -> T {
        match self {
            Self::Admitted(value) => value,
            Self::NeedsSource(_) => panic!("{message}: required source work remains"),
            Self::NeedsConstruction(_) => panic!("{message}: required construction work remains"),
        }
    }

    /// Promote only the admitted phase; pending work keeps its current payload.
    fn map_admitted<U>(self, map: impl FnOnce(T) -> U) -> RequiredAdmission<U, Pending> {
        match self {
            Self::Admitted(value) => RequiredAdmission::Admitted(map(value)),
            Self::NeedsSource(value) => RequiredAdmission::NeedsSource(value),
            Self::NeedsConstruction(value) => RequiredAdmission::NeedsConstruction(value),
        }
    }

    fn map_pending<U>(self, map: impl FnOnce(Pending) -> U) -> RequiredAdmission<T, U> {
        match self {
            Self::Admitted(value) => RequiredAdmission::Admitted(value),
            Self::NeedsSource(value) => RequiredAdmission::NeedsSource(map(value)),
            Self::NeedsConstruction(value) => RequiredAdmission::NeedsConstruction(map(value)),
        }
    }
}

/// Serialized walks of one complete, literally admitted assignment.
pub(super) struct RegionWalks {
    rings: Vec<(usize, Vec<usize>)>,
    lines: Vec<Vec<usize>>,
    points: Vec<usize>,
}

/// Source interval behind one caller input chord in a literal Q attempt.
///
/// Target feedback chooses another sampler fraction inside these bounds; it
/// never supplies an inverse original parameter or a new intersection event.
#[derive(Clone)]
struct RefinementInterval {
    span: usize,
    samples: [SpanSample; 2],
}

/// Geometry admission together with the original intervals named by refinement feedback.
type RegionAdmission<Hint> = (MappedAttempt<AdmittedRegion, Hint>, Vec<RefinementInterval>);

/// Borrowed proof chord observed while walking the current image. A caller
/// that only needs ports does not copy the source's exact sampler parameters.
struct ImageChord<'a> {
    span: usize,
    samples: [&'a SpanSample; 2],
}

impl ImageChord<'_> {
    /// Retain the source interval for later work after this image loan ends.
    fn retain(self) -> RefinementInterval {
        RefinementInterval {
            span: self.span,
            samples: self.samples.map(Clone::clone),
        }
    }
}

/// Literal candidate inputs and their original sampler intervals.
struct MappedAssignment<P = Point> {
    ports: Vec<MappedPort<P>>,
    vertices: Vec<Option<u32>>,
    edges: Vec<MappedEdge>,
    intervals: Vec<RefinementInterval>,
}

impl<P> MappedAssignment<P> {
    /// Actual assigned coordinate port named by an edge in this assignment.
    #[expect(
        clippy::indexing_slicing,
        reason = "candidate edges issue port IDs for this same assignment census"
    )]
    fn port(&self, port: u32) -> &MappedPort<P> {
        &self.ports[port as usize]
    }
}

/// One owned target assignment with this phase's borrowed mapping authorities.
struct MappedRegionState<
    'complex,
    'map,
    'access,
    'metric,
    C,
    G: RegionMapping,
    Accounts = ExpansionBudget,
> {
    complex: &'complex C,
    paths: Option<&'complex CurvePaths>,
    recipients: Option<&'complex Recipients>,
    geometry: G,
    context: &'map SourceArcContext<'access, 'metric, GeodesicMetric>,
    precision: &'map ConversionPrecision,
    budget: &'map mut Accounts,
    image: RegionImage<G::Position>,
}

/// The ordinary operation and source-chart specialization of the shared mapper.
type MappedRegion<'complex, 'map, 'access, 'metric, 'request, C, Accounts = ExpansionBudget> =
    MappedRegionState<
        'complex,
        'map,
        'access,
        'metric,
        C,
        RegionGeometry<'map, 'request>,
        Accounts,
    >;

/// Actual source cells in a native site namespace that may also hold a
/// reference-only marker. Auxiliary sites acquire neither geometry nor hosts.
fn source_cell_nodes(complex: &impl CellTopology) -> Result<Vec<u32>> {
    let mut cells = vec![false; complex.node_count()];
    let endpoints = (0..complex.span_count()).flat_map(|span| complex.span_nodes(span));
    let isolated = complex.isolated_hosts().map(|(node, _)| node);
    for node in endpoints.chain(isolated) {
        #[expect(
            clippy::indexing_slicing,
            reason = "span endpoints and isolated hosts belong to the same admitted topology"
        )]
        let cell = &mut cells[node as usize];
        *cell = true;
    }
    cells
        .into_iter()
        .enumerate()
        .filter_map(|(node, live)| live.then_some(node))
        .map(|node| {
            u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow.into())
        })
        .collect()
}

impl<'complex, 'map, 'access, 'metric, C: RegionSource, Accounts: RegionAccounts>
    MappedRegion<'complex, 'map, 'access, 'metric, '_, C, Accounts>
{
    /// Start a source-only chart drawing with native-local sampler fractions.
    ///
    /// This phase borrows the original field authority but executes no CRS map
    /// and publishes no records. Choosing native sampling here also establishes
    /// its `[0, 1]` parameter namespace before any refinement can observe it.
    fn native_source_chart(
        complex: &'complex C,
        frame: GeographicFrame,
        axes: CoordinateAxes,
        context: &'map SourceArcContext<'access, 'metric, GeodesicMetric>,
        precision: &'map ConversionPrecision,
        budget: &'map mut Accounts,
    ) -> Result<Self> {
        // Stage incidence and hosted isolated cells as vertices of the source
        // correspondence proof.
        let live = source_cell_nodes(complex)?;
        let requests = complex.request_nodes(&live, axes)?;
        let geometry = RegionGeometry::SourceChart(frame);
        let image = RegionImage::map_sites(complex, live, requests, axes, geometry, precision)?;
        let mut mapped = Self::resume(
            image, complex, None, None, geometry, context, precision, budget,
        );
        for span in 0..complex.span_count() {
            let ports = mapped.span_ports(span);
            mapped.image.store_span(
                span,
                SpanImage::new(SpanSampling::Native, ports, [
                    ExactRational::zero(),
                    ExactRational::one(),
                ]),
            );
        }
        Ok(mapped)
    }
}

impl<'complex, 'map, 'access, 'metric, C: RegionSource, G: RegionMapping, Accounts: RegionAccounts>
    MappedRegionState<'complex, 'map, 'access, 'metric, C, G, Accounts>
{
    /// Sample the same original recipient table in this actual representation.
    fn start(
        complex: &'complex C,
        paths: Option<&'complex CurvePaths>,
        recipients: Option<&'complex Recipients>,
        geometry: G,
        context: &'map SourceArcContext<'access, 'metric, GeodesicMetric>,
        precision: &'map ConversionPrecision,
        budget: &'map mut Accounts,
        live: Vec<u32>,
        requests: Vec<RequestRowInput>,
        axes: CoordinateAxes,
    ) -> std::result::Result<Self, G::Error> {
        budget.prepare_source(complex, recipients, paths)?;
        let image = RegionImage::map_sites(complex, live, requests, axes, geometry, precision)?;
        Ok(Self::resume(
            image, complex, paths, recipients, geometry, context, precision, budget,
        ))
    }

    /// Reattach the same retained assignment to this phase's borrowed authorities.
    fn resume(
        image: RegionImage<G::Position>,
        complex: &'complex C,
        paths: Option<&'complex CurvePaths>,
        recipients: Option<&'complex Recipients>,
        geometry: G,
        context: &'map SourceArcContext<'access, 'metric, GeodesicMetric>,
        precision: &'map ConversionPrecision,
        budget: &'map mut Accounts,
    ) -> Self {
        debug_assert_eq!(
            image.native_world_frame,
            geometry.native_world_frame(),
            "resumption retains the image's coordinate frame",
        );
        Self {
            complex,
            paths,
            recipients,
            geometry,
            context,
            precision,
            budget,
            image,
        }
    }

    /// Retain geometry and requests while ending all phase-local runtime borrows.
    fn suspend(self) -> RegionImage<G::Position> {
        self.image
    }

    fn node(&self, world: u32) -> usize {
        self.image
            .live
            .binary_search(&world)
            .expect("mapped walks reference their admitted live source nodes")
    }

    /// A pole has one field recipient and one coordinate port per incident leg.
    fn incident_port(&mut self, node: usize, other: usize) -> usize {
        let Some(point) = self
            .image
            .point(node)
            .incident_port(self.image.point(other), self.geometry.target_domain())
        else {
            return node;
        };
        self.image
            .append_port(point, self.image.field_row(node), None)
    }

    /// Establish one canonical span's mandatory endpoint image and sampler.
    ///
    /// Positional subdivision follows only after a complete base passes literal
    /// admission. Exact bank guards have no positional objective.
    fn span_ports(&mut self, span: usize) -> [usize; 2] {
        let [start, end] = self.complex.span_nodes(span).map(|node| self.node(node));
        [
            self.incident_port(start, end),
            self.incident_port(end, start),
        ]
    }

    fn sample_span(&mut self, span: usize) -> Result<SpanImage, G::Error> {
        let dart = try_forward_dart(span).map_err(crate::error::Error::from)?;
        let [start, end] = self.span_ports(span);
        let primary = source_span_primary(self.complex, dart)?;
        if self.complex.proof_only_span(dart)
            || primary.is_none()
                && self.geometry.is_raw_web_mercator_forward()
                && (self.complex.is_axis_guard(dart)
                    || self
                        .complex
                        .span_nodes((dart / 2) as usize)
                        .into_iter()
                        .all(|world| self.complex.is_cut_bank(world))
                        && self
                            .image
                            .point(start)
                            .compare_x(self.image.point(end))?
                            .is_eq())
        {
            // A fixed Mercator meridian bank is already its exact vertical
            // target chord. Its parameter speed and absent source fields do
            // not commission positional subdivision.
            return Ok(SpanImage::new(SpanSampling::Guard, [start, end], [
                ExactRational::zero(),
                ExactRational::one(),
            ]));
        }
        let (sampling, parameters) = source_span_sampling(self.complex, dart, primary)?;
        let mut image = SpanImage::new(sampling, [start, end], parameters);
        let [first, last] = image.samples.as_slice() else {
            unreachable!("both endpoints retained")
        };
        let station = |fraction| first.parameter.between(&last.parameter, fraction);
        let positioning = Cell::new(PositioningQuality::default());
        let cuts = self.geometry.cut_stations(
            [self.image.point(start), self.image.point(end)],
            || {
                let [a, b] = self.complex.span_nodes(span);
                Ok([self.complex.source_site(a)?, self.complex.source_site(b)?])
            },
            |fraction| {
                let parameter = station(fraction)?;
                let sampler = self.complex.parameter_sampler(span, sampling, &parameter);
                map_site_with_geometry(&sampler, self.geometry, self.precision, &positioning)
            },
        )?;
        if !cuts.is_empty() {
            self.image.positioning.include(positioning.into_inner())?;
            let mut interior = Vec::with_capacity(cuts.len());
            for (fraction, point) in cuts {
                interior.push(self.bind_station(
                    span,
                    dart,
                    sampling,
                    station(fraction)?,
                    point,
                )?);
            }
            image.samples.splice(1..1, interior);
        }
        Ok(image)
    }

    /// Cut, topology and positional samples all use the same original station
    /// and contributor requests. Only their publication budget differs.
    fn bind_station(
        &mut self,
        span: usize,
        dart: u32,
        sampling: SpanSampling,
        parameter: SourceSampleParameter,
        point: G::Position,
    ) -> Result<SpanSample, G::Error> {
        let sampler = self.complex.parameter_sampler(span, sampling, &parameter);
        let mut values = if matches!(sampling, SpanSampling::Guard) {
            Vec::new()
        } else {
            self.complex
                .request_span_point(dart, &sampler.sample_exact_xy()?, self.image.axes)?
                .requests
        };
        drop(sampler);
        if let SpanSampling::Original(primary) = sampling {
            // This path constructed a station in the original sampler.
            // Its center is known; the field owner still converts it
            // to metric arclength. Original-address insertion instead
            // retains the field owner's independent projected request.
            for request in &mut values {
                if request.root() == primary {
                    *request = RootRequest::new_with_work(
                        primary,
                        parameter.parameter().clone(),
                        &mut Unmetered,
                    )?;
                }
            }
        }
        let port = self.image.append_sample(
            point,
            RequestRowInput {
                axes: if matches!(sampling, SpanSampling::Guard) {
                    CoordinateAxes::XY
                } else {
                    self.image.axes
                },
                requests: values,
            },
            None,
        );
        Ok(SpanSample { port, parameter })
    }

    /// Materialize the admitted source span once, without replacing a prior image.
    /// Returns whether this call published its sampler and endpoint images.
    fn ensure_semantic_span(&mut self, span: usize) -> Result<bool, G::Error> {
        if self.image.span(span).is_some() {
            return Ok(false);
        }
        let image = self.sample_span(span)?;
        self.image.store_span(span, image);
        Ok(true)
    }

    fn walk(&mut self, darts: &[u32]) -> Result<Vec<usize>, G::Error> {
        self.prepare_walk(darts)?;
        self.image_walk(darts, |_| {})
    }

    /// Stage the canonical source span images required by this walk.
    fn prepare_walk(&mut self, darts: &[u32]) -> Result<(), G::Error> {
        for &dart in darts {
            self.ensure_semantic_span((dart / 2) as usize)?;
        }
        Ok(())
    }

    /// Emit the same walk with each chord's named source-sampler interval.
    ///
    /// Alias/closure connectors carry no original interval. The observer runs in
    /// serialized edge order and does not choose connectivity or create samples.
    fn walk_with_intervals(
        &mut self,
        darts: &[u32],
        mut edge: impl FnMut(Option<RefinementInterval>),
    ) -> Result<Vec<usize>, G::Error> {
        self.prepare_walk(darts)?;
        self.image_walk(darts, |chord| edge(chord.map(ImageChord::retain)))
    }

    /// Read an already staged walk without admitting new geometry or fields.
    fn image_walk(
        &self,
        darts: &[u32],
        mut edge: impl FnMut(Option<ImageChord<'_>>),
    ) -> Result<Vec<usize>, G::Error> {
        let mut output = Vec::<usize>::with_capacity(darts.len().wrapping_add(1));
        for &dart in darts {
            let span = (dart / 2) as usize;
            let image = self.image.span(span).expect("one canonical span image");
            let mut geometry = self.image.geometry_samples(image);
            let mut samples = std::iter::from_fn(|| {
                if dart & 1 == 0 {
                    geometry.next()
                } else {
                    geometry.next_back()
                }
            });
            let first = samples.next().expect("a span image has endpoints");
            let joined = if let Some(&previous) = output.last() {
                self.image
                    .point(previous)
                    .same_port(self.image.point(first.port))?
                    && self.image.station(previous) == self.image.station(first.port)
            } else {
                false
            };
            if !joined {
                if !output.is_empty() {
                    edge(None);
                }
                output.push(first.port);
            }
            let mut previous = first;
            for sample in samples {
                edge(Some(ImageChord {
                    span,
                    samples: [previous, sample],
                }));
                output.push(sample.port);
                previous = sample;
            }
        }
        if let (Some(&first), Some(&last)) = (darts.first(), darts.last()) {
            let start = self.complex.dart_endpoint(first, false);
            let end = self.complex.dart_endpoint(last, true);
            if start == end {
                let first = *output.first().expect("a nonempty closed walk");
                let last = *output.last().expect("a nonempty closed walk");
                if !self.image.point(first).same_port(self.image.point(last))? {
                    edge(None);
                    output.push(first);
                }
            }
        }
        Ok(output)
    }

    fn output_walks(
        &mut self,
        layout: &SelectedLayout,
        reverse_native: bool,
    ) -> std::result::Result<RegionWalks, G::Error> {
        if let Some(recipients) = self.recipients {
            let mut output = RegionWalks {
                rings: Vec::new(),
                lines: Vec::new(),
                points: Vec::new(),
            };
            for recipient in &recipients.rows {
                self.prepare_layout(&recipient.layout)?;
                let mut walks = self.layout_walks(&recipient.layout, reverse_native)?;
                if !recipient.kind.publishes_layout_lines() {
                    walks.lines.clear();
                }
                if !recipient.kind.publishes_layout_points() {
                    walks.points.clear();
                }
                output.rings.extend(walks.rings);
                output.lines.extend(walks.lines);
                output.points.extend(walks.points);
            }
            // Feature union can hide an original member's entire boundary.
            // Prepare its actual source images before proof guards occupy those
            // span slots; the member is not an additional output feature.
            for layout in &recipients.polygons {
                if let ArealLayout::Boundaries(walks) = &layout.areal {
                    for (_, walk) in walks {
                        for &dart in walk.darts() {
                            let span = (dart / 2) as usize;
                            self.ensure_semantic_span(span)?;
                        }
                    }
                }
            }
            self.prepare_field_interest(&recipients.fields)?;
            if let Some(paths) = self.paths {
                output.lines.extend(paths.walks(self)?.lines);
            }
            output.points.extend(
                recipients
                    .points
                    .iter()
                    .flatten()
                    .map(|&node| self.node(node)),
            );
            return Ok(output);
        }
        self.prepare_layout(layout)?;
        self.layout_walks(layout, reverse_native)
    }

    /// Stage layout carriers before admission; final walk readback is immutable.
    fn prepare_layout(&mut self, layout: &SelectedLayout) -> Result<(), G::Error> {
        let rings = match &layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        };
        for dart in rings
            .iter()
            .flat_map(|(_, walk)| walk.darts())
            .chain(layout.lines.iter().flat_map(CellWalk::darts))
        {
            let span = (dart / 2) as usize;
            self.ensure_semantic_span(span)?;
        }
        Ok(())
    }

    fn layout_walks(
        &self,
        layout: &SelectedLayout,
        reverse_native: bool,
    ) -> std::result::Result<RegionWalks, G::Error> {
        let mut rings = Vec::new();
        if let ArealLayout::Boundaries(walks) = &layout.areal {
            rings.reserve(walks.len());
            for (region, walk) in walks {
                let mut nodes = self.image_walk(walk.darts(), |_| {})?;
                if reverse_native {
                    nodes.reverse();
                }
                rings.push((*region, nodes));
            }
        }
        let mut lines = Vec::with_capacity(layout.lines.len());
        for line in &layout.lines {
            lines.push(self.image_walk(line.darts(), |_| {})?);
        }
        let points = layout.points.iter().map(|&node| self.node(node)).collect();
        Ok(RegionWalks {
            rings,
            lines,
            points,
        })
    }

    /// Keep redundant proof subdivisions in the assignment, not serialization.
    fn omit_proof_ports(&self, walks: &mut RegionWalks) -> Result<(), G::Error> {
        let mut banks = self
            .image
            .live
            .iter()
            .enumerate()
            .filter_map(|(node, &world)| self.complex.is_cut_bank(world).then_some(node))
            .collect::<Vec<_>>();
        try_sort_by(&mut banks, |&a, &b| {
            self.image.point(a).compare_x(self.image.point(b))
        })?;
        try_dedup_by(&mut banks, |a, b| {
            Ok(self
                .image
                .point(*a)
                .compare_x(self.image.point(*b))?
                .is_eq())
        })?;
        let fixed_mercator =
            self.geometry.native_world_frame() && self.geometry.is_raw_web_mercator_forward();
        if banks.is_empty() && !fixed_mercator {
            return Ok(());
        }
        let eligible = |port: usize| -> Result<bool> {
            let physical = self.image.field_row(port);
            let intents = &self.image.original_intents;
            let live = self.image.live.get(physical).copied();
            if intents.port_addresses(port).next().is_some()
                || live.is_some_and(|node| intents.node_addresses(node).next().is_some())
            {
                return Ok(false);
            }
            if fixed_mercator && live.is_some_and(|node| self.complex.is_proof_carrier_port(node)) {
                return Ok(true);
            }
            if !self.image.request_row(physical).requests.is_empty() {
                return Ok(false);
            }
            Ok(try_binary_search_by(&banks, |&bank| {
                self.image.point(bank).compare_x(self.image.point(port))
            })?
            .is_some())
        };
        for (_, nodes) in &mut walks.rings {
            omit_straight_proof_ports(
                nodes,
                true,
                self.image.points(),
                self.image.field_rows(),
                eligible,
            )?;
        }
        for nodes in &mut walks.lines {
            omit_straight_proof_ports(
                nodes,
                false,
                self.image.points(),
                self.image.field_rows(),
                eligible,
            )?;
        }
        Ok(())
    }

    /// Return a complete assignment, or report exhausted source-directed progress.
    ///
    /// Topological base construction never commissions positional child work.
    /// Once a base exists, callers can retain it if an optional candidate cannot
    /// be admitted at working precision.
    fn qualify(
        &mut self,
        layout: &SelectedLayout,
        reference: &RegionReference,
        admit: &TargetAdmission,
        goal: RefinementGoal,
    ) -> std::result::Result<RequiredAdmission<RegionWalks>, G::Error> {
        let walks = self.output_walks(layout, reference.reverse_native())?;
        self.qualify_prepared(layout, reference, admit, goal, walks)
    }

    /// Consume source-linked walks into a literal base or an optional incumbent.
    fn qualify_prepared(
        &mut self,
        layout: &SelectedLayout,
        reference: &RegionReference,
        admit: &TargetAdmission,
        goal: RefinementGoal,
        mut walks: RegionWalks,
    ) -> std::result::Result<RequiredAdmission<RegionWalks>, G::Error> {
        if self.has_pending_original_geometry() {
            return Ok(RequiredAdmission::NeedsSource(walks));
        }
        self.omit_proof_ports(&mut walks)?;
        if matches!(goal, RefinementGoal::Topology)
            && self.geometry.publishes_records()
            && !self.image.initial_publication_charged
        {
            self.budget.charge_initial(
                self.complex,
                &self.image.live,
                self.image.request_rows(),
                self.image.field_rows(),
                &walks,
            )?;
            self.image.initial_publication_charged = true;
        }
        self.admit_walks(layout, reference, admit, goal, walks)
    }

    /// Re-admit an existing image without charging its initial publication again.
    fn readmit(
        &mut self,
        layout: &SelectedLayout,
        reference: &RegionReference,
        admit: &TargetAdmission,
        goal: RefinementGoal,
        mut walks: RegionWalks,
    ) -> Result<RequiredAdmission<RegionWalks>, G::Error> {
        if self.has_pending_original_geometry() {
            return Ok(RequiredAdmission::NeedsSource(walks));
        }
        self.omit_proof_ports(&mut walks)?;
        self.admit_walks(layout, reference, admit, goal, walks)
    }

    /// Shared source-directed assignment loop after initial or live preparation.
    fn admit_walks(
        &mut self,
        layout: &SelectedLayout,
        reference: &RegionReference,
        admit: &TargetAdmission,
        goal: RefinementGoal,
        mut walks: RegionWalks,
    ) -> Result<RequiredAdmission<RegionWalks>, G::Error> {
        loop {
            if self.has_pending_original_geometry() {
                return Ok(RequiredAdmission::NeedsSource(walks));
            }
            let (attempt, intervals) = self.admit(reference, admit)?;
            match attempt {
                MappedAttempt::Admitted(admitted) => {
                    self.image.publication = match admitted {
                        AdmittedRegion::Ordinary => None,
                        AdmittedRegion::RegionalPlane(publication) => Some(publication),
                    };
                    return Ok(RequiredAdmission::Admitted(walks));
                },
                MappedAttempt::Refine(requests) => {
                    // Admission reads the assignment, not cut nominations.
                    // Retained events alone cannot change this rejected drawing.
                    if !self.refine(requests, &intervals, goal)?.geometry_changed() {
                        return Ok(RequiredAdmission::NeedsConstruction(walks));
                    }
                    walks = self.output_walks(layout, reference.reverse_native())?;
                    self.omit_proof_ports(&mut walks)?;
                },
            }
        }
    }

    /// Missing source use, node enrollment or placement cannot qualify an image.
    fn has_pending_original_geometry(&self) -> bool {
        self.image.original_intents.has_pending()
    }

    /// Spend optional positional work while retaining the complete admitted base.
    fn refine_position(
        &mut self,
        layout: &SelectedLayout,
        reference: &RegionReference,
        admission: &TargetAdmission,
        base: RegionWalks,
    ) -> Result<RequiredAdmission<RegionWalks>, G::Error> {
        let checkpoint = self.image.checkpoint();
        let progress = self.refine(Vec::new(), &[], RefinementGoal::Position)?;
        if progress.geometry_changed()
            && let RequiredAdmission::Admitted(image) = self.qualify(
                layout,
                reference,
                admission,
                RefinementGoal::TopologyAndPosition,
            )?
        {
            return Ok(RequiredAdmission::Admitted(image));
        }
        // Construction rejection belongs to the optional drawing. Original
        // intent survives discarded ports as pending work; execution errors
        // have already propagated instead of becoming a candidate rejection.
        self.image.restore(checkpoint)?;
        if self.has_pending_original_geometry() {
            self.readmit(layout, reference, admission, RefinementGoal::Topology, base)
        } else {
            Ok(RequiredAdmission::Admitted(base))
        }
    }

    /// Retain primitive subdivision even when no new coordinate is emitted.
    ///
    /// Events are source-parameter cuts, not durable native-resource admission.
    /// The domain controller qualifies their current images on the same held
    /// operation. Outside and endpoint nominations add no interior cut.
    #[cfg(test)]
    fn add_primitive_events(
        &mut self,
        span: usize,
        events: impl IntoIterator<Item = ExactRational>,
    ) -> Result<RefinementProgress> {
        let image = self
            .image
            .span_mut(span)
            .expect("a source-linked span image");
        Ok(RefinementProgress {
            primitive_steps: image.add_events(events)?,
            geometry_changed: false,
        })
    }

    /// Refine only source spans implicated by the failed literal assignment.
    ///
    /// Hints choose new source parameters, not target intersection vertices.
    /// Existing samples and field rows survive; guard samples have no fields.
    fn refine(
        &mut self,
        requests: Vec<MappedSampleRequest<<G::Position as RegionPosition>::Hint>>,
        intervals: &[RefinementInterval],
        goal: RefinementGoal,
    ) -> std::result::Result<RefinementProgress, G::Error> {
        let mut targets = std::collections::BTreeMap::<
            usize,
            Vec<([SpanSample; 2], <G::Position as RegionPosition>::Hint)>,
        >::new();
        for request in requests {
            match request {
                MappedSampleRequest::Curve { edge, near } => {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "admission feedback names an interval of this same assigned drawing"
                    )]
                    let interval = &intervals[edge];
                    targets
                        .entry(interval.span)
                        .or_default()
                        .push((interval.samples.clone(), near));
                },
                MappedSampleRequest::Vertex(world) => {
                    let node = self.node(world);
                    for dart in self.complex.incident_darts(world) {
                        let span = (dart / 2) as usize;
                        if let Some(image) = self.image.span(span) {
                            let mut samples = self.image.geometry_samples(image);
                            let pair = if dart & 1 == 0 {
                                [samples.next(), samples.next()]
                            } else {
                                let last = samples.next_back();
                                [samples.next_back(), last]
                            }
                            .map(|sample| {
                                sample.expect("a span image retains its endpoints").clone()
                            });
                            let near = self.image.point(node).endpoint_hint(dart & 1 != 0);
                            targets.entry(span).or_default().push((pair, near));
                        }
                    }
                },
            }
        }
        // A face-group mismatch with no local witness still needs a source
        // sampling pass. This fallback is not a positional target for guards.
        if targets.is_empty() {
            for (span, image) in self.image.span_images().iter().enumerate() {
                if let Some(image) = image {
                    for samples in self.image.geometry_pairs(image) {
                        let [first, _] = samples;
                        let near = self.image.point(first.port).endpoint_hint(false);
                        targets
                            .entry(span)
                            .or_default()
                            .push((samples.map(Clone::clone), near));
                    }
                }
            }
        }
        let positioning = Cell::new(PositioningQuality::default());
        let complex = self.complex;
        let no_grids = self.geometry.has_no_grid_stages()?;
        let mut progress = RefinementProgress::default();
        for (span, targets) in targets {
            let copies = self.paths.map_or(1, |paths| paths.copies(span));
            if self.geometry.publishes_records()
                && !matches!(goal, RefinementGoal::Topology)
                && self.budget.remaining_samples(span, copies) == 0
            {
                continue;
            }
            let mut image = self
                .image
                .take_span(span)
                .expect("a rejected chord has a span image");
            if matches!(goal, RefinementGoal::Position)
                && matches!(image.sampling, SpanSampling::Guard)
            {
                self.image.store_span(span, image);
                continue;
            }
            let dart = try_forward_dart(span).map_err(crate::error::Error::from)?;
            let available_records = if self.geometry.publishes_records() {
                self.budget.remaining_samples(span, copies)
            } else {
                usize::MAX
            };
            if !no_grids
                && (matches!(
                    self.context.domain(),
                    TopologyDomain::Cartesian | TopologyDomain::Chart(_)
                ) || complex.is_axis_guard(dart))
            {
                let mut events = Vec::new();
                for (pair, _) in &targets {
                    let from = pair[0].parameter.parameter();
                    let to = pair[1].parameter.parameter();
                    let (lower, upper) = if from.try_cmp(to)?.is_le() {
                        (from, to)
                    } else {
                        (to, from)
                    };
                    let mut cuts = vec![lower.clone(), upper.clone()];
                    for event in &image.events {
                        if event.try_cmp(lower)?.is_gt() && event.try_cmp(upper)?.is_lt() {
                            cuts.push(event.clone());
                        }
                    }
                    try_sort_by(&mut cuts, ExactRational::try_cmp)?;
                    cuts.dedup();
                    for [from, to] in cuts.array_windows::<2>() {
                        let endpoints = [from, to].map(|value| {
                            let parameter = if value == pair[0].parameter.parameter() {
                                pair[0].parameter.clone()
                            } else if value == pair[1].parameter.parameter() {
                                pair[1].parameter.clone()
                            } else {
                                SourceSampleParameter::numerical(value.clone())
                            };
                            complex
                                .parameter_sampler(span, image.sampling, &parameter)
                                .sample_xy()
                        });
                        let [from_point, to_point] = endpoints;
                        let subdivision =
                            self.geometry.grid_subdivision([from_point?, to_point?])?;
                        for &fraction in subdivision.parameters() {
                            events.push(
                                from.try_add(
                                    &to.try_subtract(from)?
                                        .try_product(&ExactRational::from_f64(fraction))?,
                                )?,
                            );
                        }
                        if !subdivision.is_known() {
                            // An unavailable cut schedule supplies a midpoint
                            // nomination, not a new domain-admission obligation.
                            // Complete source admission and literal topology
                            // checks retain their independent authority.
                            events.push(
                                from.try_add(to)?
                                    .try_product(&ExactRational::from_f64(0.5))?,
                            );
                        }
                    }
                }
                progress.primitive_steps = progress
                    .primitive_steps
                    .wrapping_add(image.add_events(events)?);
            }
            let first = image
                .samples
                .first()
                .expect("span start")
                .parameter
                .parameter();
            let last = image
                .samples
                .last()
                .expect("span end")
                .parameter
                .parameter();
            if first == last {
                // Distinct source recipes may bind different ports at one clock.
                // Keep those bindings; there is no open interval to refine.
                self.image.store_span(span, image);
                continue;
            }
            let forward = first.try_cmp(last)?.is_lt();
            let (lower, upper) = if forward {
                (first, last)
            } else {
                (last, first)
            };
            let mut proposals = Vec::with_capacity(targets.len().wrapping_mul(4));
            proposals.extend(image.events.iter().cloned());
            for (samples, near) in targets {
                if matches!(goal, RefinementGoal::Position) {
                    continue;
                }
                proposals.push(
                    samples[0]
                        .parameter
                        .between(&samples[1].parameter, 0.5)?
                        .parameter()
                        .clone(),
                );
                let fraction = G::Position::chord_fraction(
                    samples
                        .each_ref()
                        .map(|sample| self.image.point(sample.port)),
                    &near,
                    self.geometry.target_domain(),
                )?;
                let parameter = samples[0]
                    .parameter
                    .between(&samples[1].parameter, fraction)?
                    .parameter()
                    .clone();
                let position = source_location::partition_parameters(&image.samples, |sample| {
                    let order = sample.parameter.parameter().try_cmp(&parameter)?;
                    Ok(if forward {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    })
                })?;
                if parameter.try_cmp(lower)?.is_gt() && parameter.try_cmp(upper)?.is_lt() {
                    proposals.push(parameter.clone());
                }
                let exact = image
                    .samples
                    .get(position)
                    .is_some_and(|sample| sample.parameter.parameter() == &parameter);
                // A rounded near-point can sit on the old chord even when a
                // neighbouring source interval still has resolvable curvature.
                let parameter = SourceSampleParameter::numerical(parameter);
                if let Some(left) = position
                    .checked_sub(1)
                    .and_then(|index| image.samples.get(index))
                {
                    proposals.push(left.parameter.between(&parameter, 0.5)?.parameter().clone());
                }
                if let Some(right) = image.samples.get(position.wrapping_add(usize::from(exact))) {
                    proposals.push(
                        parameter
                            .between(&right.parameter, 0.5)?
                            .parameter()
                            .clone(),
                    );
                }
            }
            try_sort_by(&mut proposals, ExactRational::try_cmp)?;
            proposals.dedup();
            let begin = source_location::partition_parameters(&proposals, |parameter| {
                Ok(parameter.try_cmp(lower)?.is_le())
            })?;
            let end = source_location::partition_parameters(&proposals, |parameter| {
                Ok(parameter.try_cmp(upper)?.is_lt())
            })?;
            proposals.truncate(end);
            drop(proposals.drain(..begin));
            let geometry = self.geometry;
            let precision = self.precision;
            let positioning = &positioning;
            let sampling = image.sampling;
            let mapped_sample = |parameter: &ExactRational| -> Result<G::Position, G::Error> {
                let parameter = SourceSampleParameter::numerical(parameter.clone());
                let sampler = complex.parameter_sampler(span, sampling, &parameter);
                map_site_with_geometry(&sampler, geometry, precision, positioning)
            };
            let mut refined = Vec::with_capacity(proposals.len());
            for [mut left, mut right] in self.image.geometry_pairs(&image) {
                if !forward {
                    std::mem::swap(&mut left, &mut right);
                }
                if left.parameter.parameter() == right.parameter.parameter() {
                    // Clock equality does not imply port identity, only an empty interior.
                    continue;
                }
                let begin = source_location::partition_parameters(&proposals, |parameter| {
                    Ok(parameter.try_cmp(left.parameter.parameter())?.is_le())
                })?;
                let end = source_location::partition_parameters(&proposals, |parameter| {
                    Ok(parameter.try_cmp(right.parameter.parameter())?.is_lt())
                })?;
                let left_point = self.image.point(left.port);
                let right_point = self.image.point(right.port);
                let mut seeds = Vec::with_capacity(end.wrapping_sub(begin).wrapping_add(2));
                seeds.push((left.parameter.parameter().clone(), left_point.clone()));
                #[expect(
                    clippy::indexing_slicing,
                    reason = "both boundaries partition the ordered proposals at the enclosing interval ends"
                )]
                let interior = &proposals[begin..end];
                for parameter in interior {
                    let point = mapped_sample(parameter)?;
                    // Mandatory source stations include a return to the old
                    // chord after a bump; equal endpoint placement is not a
                    // reason to discard that original interval partition.
                    seeds.push((parameter.clone(), point));
                }
                if seeds.len() == 1 && !matches!(goal, RefinementGoal::Position) {
                    continue;
                }
                seeds.push((right.parameter.parameter().clone(), right_point.clone()));
                let seeds = retain_mapped_breaks(self.geometry.target_domain(), seeds)?;
                if seeds.len() == 2 && !matches!(goal, RefinementGoal::Position) {
                    continue;
                }
                let mut seeds = seeds;
                if self.geometry.publishes_records()
                    && !matches!(image.sampling, SpanSampling::Guard)
                {
                    let available = available_records.saturating_sub(refined.len());
                    let interior = seeds.len().wrapping_sub(2);
                    if matches!(goal, RefinementGoal::Topology) && interior != 0 && available == 0 {
                        self.budget.check_sample(span, copies)?;
                    }
                    if interior > available {
                        let end = seeds.pop().expect("retained interval end");
                        seeds.truncate(available.saturating_add(1));
                        seeds.push(end);
                    }
                }
                if matches!(image.sampling, SpanSampling::Guard)
                    || matches!(goal, RefinementGoal::Topology)
                {
                    let interior = seeds.len().wrapping_sub(2);
                    refined.extend(seeds.into_iter().skip(1).take(interior));
                    continue;
                }
                // A topological split changes both target child chords. Apply
                // the same positional objective to those children before their
                // samples become field recipients; unrelated intervals survive.
                let forced = seeds.len().wrapping_sub(2);
                for (index, [start, end]) in seeds.array_windows::<2>().enumerate() {
                    if start.0 == end.0 {
                        continue;
                    }
                    let station = |fraction| {
                        start.0.try_add(
                            &end.0
                                .try_subtract(&start.0)?
                                .try_product(&ExactRational::from_f64(fraction))?,
                        )
                    };
                    let interior_limit = available_records
                        .saturating_sub(refined.len())
                        .saturating_sub(forced.saturating_sub(index));
                    #[expect(
                        clippy::float_cmp,
                        reason = "literal interval endpoints reuse the admitted records, not a nearby sample"
                    )]
                    let sample = |fraction: f64| {
                        if fraction == 0.0 {
                            Ok(start.1.clone())
                        } else if fraction == 1.0 {
                            Ok(end.1.clone())
                        } else {
                            mapped_sample(&station(fraction)?)
                        }
                    };
                    let child = G::Position::approximate(
                        [0.0, 1.0],
                        self.geometry.target_domain(),
                        self.precision,
                        interior_limit,
                        sample,
                    )?;
                    for sample in child.samples {
                        let parameter = station(sample.parameter)?;
                        if parameter.try_cmp(left.parameter.parameter())?.is_gt()
                            && parameter.try_cmp(right.parameter.parameter())?.is_lt()
                            && parameter != start.0
                        {
                            refined.push((parameter, sample.point));
                        }
                    }
                }
            }
            try_sort_by(&mut refined, |a, b| a.0.try_cmp(&b.0))?;
            refined.dedup_by(|a, b| a.0 == b.0);
            let mut additions = Vec::with_capacity(refined.len());
            let mut previous: Option<(usize, G::Position)> = None;
            for (parameter, point) in refined {
                let position = source_location::partition_parameters(&image.samples, |sample| {
                    let order = sample.parameter.parameter().try_cmp(&parameter)?;
                    Ok(if forward {
                        order.is_lt()
                    } else {
                        order.is_gt()
                    })
                })?;
                if image
                    .samples
                    .get(position)
                    .is_some_and(|sample| sample.parameter.parameter() == &parameter)
                {
                    continue;
                }
                let target = self.geometry.target_domain();
                let mut coincides = false;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "only strict interior stations enter this ordered span word"
                )]
                let adjacent = [
                    image.samples[position.wrapping_sub(1)].port,
                    image.samples[position].port,
                ];
                for port in adjacent {
                    coincides |= self.image.point(port).same_site(&point, target)?;
                }
                if let Some((segment, previous)) = &previous {
                    coincides |= *segment == position && previous.same_site(&point, target)?;
                }
                if coincides {
                    continue;
                }
                previous = Some((position, point.clone()));
                if !matches!(image.sampling, SpanSampling::Guard) {
                    if self.geometry.publishes_records()
                        && self.budget.remaining_samples(span, copies) == 0
                        && !matches!(goal, RefinementGoal::Topology)
                    {
                        break;
                    }
                    // Every independent region and original curve traversal
                    // serializes its own copy of this shared interior sample.
                    if self.geometry.publishes_records() {
                        self.budget.add_sample(span, copies)?;
                    }
                }
                let parameter = SourceSampleParameter::numerical(parameter);
                additions.push(self.bind_station(span, dart, sampling, parameter, point)?);
            }
            progress.geometry_changed |= !additions.is_empty();
            image.samples.extend(additions);
            try_sort_by(&mut image.samples, |a, b| {
                a.parameter.compare_in_traversal(&b.parameter, forward)
            })?;
            self.image.store_span(span, image);
        }
        self.image.positioning.include(positioning.into_inner())?;
        Ok(progress)
    }

    /// Admit one literal assignment against source walls and open-face labels.
    fn admit(
        &mut self,
        reference: &RegionReference,
        admit: &TargetAdmission,
    ) -> Result<RegionAdmission<<G::Position as RegionPosition>::Hint>, G::Error> {
        let assignment = self.assignment(reference)?;
        self.admit_assignment(assignment, reference, admit)
    }

    /// Check a construction coordinate table against this SAME source signature.
    ///
    /// Observation data and field requests remain unchanged. This one-shot
    /// checker returns named source feedback rather than mutating sampled XY.
    fn admit_coordinates(
        &mut self,
        reference: &RegionReference,
        admit: &TargetAdmission,
        coordinates: &std::collections::BTreeMap<
            usize,
            <G::Position as RegionPosition>::Coordinates,
        >,
    ) -> Result<RegionAdmission<<G::Position as RegionPosition>::Hint>, G::Error>
    where
        <G::Position as RegionPosition>::Coordinates: Clone,
    {
        let mut assignment = self.assignment(reference)?;
        for (&port, point) in coordinates {
            assignment
                .ports
                .get_mut(port)
                .expect("construction ports belong to this current image")
                .point = point.clone();
        }
        self.admit_assignment(assignment, reference, admit)
    }

    /// Enter the geometry proof only after stable image-port overrides are applied.
    ///
    /// Field nominations share the image directory but carry no incidence.
    /// Compaction therefore belongs at this final proof boundary, never before
    /// callers address construction coordinates in the current image namespace.
    fn admit_assignment(
        &self,
        assignment: MappedAssignment<<G::Position as RegionPosition>::Coordinates>,
        reference: &RegionReference,
        admit: &TargetAdmission,
    ) -> Result<RegionAdmission<<G::Position as RegionPosition>::Hint>, G::Error> {
        let assignment = if self
            .recipients
            .is_some_and(|recipients| !recipients.fields.is_empty())
        {
            assignment
                .without_field_nominations(reference)
                .map_err(G::Error::from)?
        } else {
            assignment
        };
        let MappedAssignment {
            ports,
            vertices,
            edges,
            intervals,
        } = assignment;
        let attempt = G::Position::admit(admit, &ports, &vertices, &edges, reference)?;
        Ok((attempt, intervals))
    }

    /// Materialize only the remaining proof scaffold after semantic walks exist.
    fn materialize_guards(&mut self, reference: &RegionReference) {
        for (span, &role) in reference.roles().iter().enumerate() {
            if matches!(role, ProofSpan::Omitted) {
                continue;
            }
            if self.image.span(span).is_none() {
                let [start, end] = self.span_ports(span);
                self.image.store_span(
                    span,
                    SpanImage::new(SpanSampling::Guard, [start, end], [
                        ExactRational::zero(),
                        ExactRational::one(),
                    ]),
                );
            }
        }
    }

    /// Retain original input ports before a geographic codec introduces its
    /// transparent representation cuts.
    fn assignment(
        &mut self,
        reference: &RegionReference,
    ) -> std::result::Result<MappedAssignment<<G::Position as RegionPosition>::Coordinates>, G::Error>
    {
        self.materialize_guards(reference);
        let mut edges = Vec::new();
        let mut intervals = Vec::new();
        for (span, role, image) in mapped_spans(self.image.span_images(), reference.roles()) {
            let dart = try_forward_dart(span).map_err(crate::error::Error::from)?;
            let mut faces = [dart, dart ^ 1].map(|dart| {
                reference
                    .cells()
                    .canonical_face(self.complex.left_face(dart))
            });
            if reference.reverse_native() {
                faces.reverse();
            }
            for pair in self.image.geometry_pairs(image) {
                edges.push(MappedEdge {
                    ports: pair.map(|sample| {
                        u32::try_from(sample.port).expect("admitted mapped port count")
                    }),
                    role,
                    source_faces: faces,
                });
                intervals.push(RefinementInterval {
                    span,
                    samples: pair.map(Clone::clone),
                });
            }
        }
        let mut nodes = vec![None; self.image.request_rows().len()];
        let mut vertices = Vec::new();
        let ports = self
            .image
            .points()
            .iter()
            .zip(self.image.incidence())
            .map(|(point, &id)| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "mapped incidence IDs address the aligned request row directory"
                )]
                let physical = &mut nodes[id];
                let node = *physical.get_or_insert_with(|| {
                    let node = vertices.len();
                    vertices.push(self.image.live.get(id).copied());
                    node
                });
                Ok(MappedPort {
                    point: point.coordinates()?,
                    node: u32::try_from(node)
                        .map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(MappedAssignment {
            ports,
            vertices,
            edges,
            intervals,
        })
    }
}

fn select_spherical_source_to_chart_identity<'map, 'request>(
    complex: Arc<RetainedSphericalSource>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, WindowDrawing>> {
    let complex = WindowDrawing::build_windows(complex, &[])?;
    let layout = selected_layout(&complex, &complex.geometry_selection()?);
    let reference = RegionReference::spherical(&complex, &layout)?;
    let anchor = reference
        .anchor_wall()
        .expect("closed source has its computational anchor");
    let TopologyDomain::Chart(frame) = coordinates.target_domain() else {
        unreachable!("same-coordinate Spherical-to-Chart conversion has a Chart target");
    };
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Chart {
            frame,
            anchor: MappedGeographicReference::ClosedWall {
                anchor_wall: anchor,
                map_reversed: false,
            },
        },
        axes,
        coordinates,
        field_demand,
    )
}

/// Raw Mercator is regular and positively oriented over the open latitude strip.
///
/// Literal Cartesian source edges stay in this convex strip when their endpoints
/// do. Bounded selected planar faces lie in their boundary's convex hull; an
/// unbounded selected face necessarily leaves the finite projection domain.
fn select_planar_source_to_web_mercator<'map, 'request>(
    complex: PlanarSource,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, PlanarSource>> {
    debug_assert!(coordinates.is_raw_web_mercator_forward());
    let layout = complex.selected_layout();
    let walks = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    let outside = complex.exterior_selected()
        || walks
            .iter()
            .flat_map(|(_, walk)| walk.nodes(&complex))
            .chain(layout.lines.iter().flat_map(|walk| walk.nodes(&complex)))
            .chain(layout.points.iter().copied())
            .any(|node| complex.node(node).y.abs() >= 90.0);
    if outside {
        return Err(crate::geometry::GeometryErrorKind::projection_domain(
            "to_space selected planar support leaves the finite Web Mercator latitude strip",
        ));
    }
    let reference = RegionReference::open(&complex, &layout, 0, false)?;
    let reverse_native = reference.reverse_native();
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Plane { reverse_native },
        axes,
        coordinates,
        field_demand,
    )
}

/// Use an actual fixed regular plane domain over compact original support.
///
/// A puncture is checked against the entire selected source, including holes and
/// explicit point constraints. Its absence from boundary samples is insufficient.
/// Regional correspondence then admits target infinity and publication rooting;
/// the original planar exterior is not required to remain the image's outside.
fn try_fixed_regular_plane<'map, 'request>(
    complex: PlanarSource,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<Option<RegionSourceSeed<'map, 'request, PlanarSource>>> {
    if !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        || complex.exterior_selected()
    {
        return Ok(None);
    }
    let Some(mapping) = coordinates.fixed_plane_map()? else {
        return Ok(None);
    };
    let layout = complex.selected_layout();
    let boxes = planar_support_boxes(&complex, &layout)?;
    let Some((first, remaining)) = boxes.split_first() else {
        return Ok(None);
    };
    let Some(domain) = mapping.domain(*first) else {
        return Ok(None);
    };
    if remaining
        .iter()
        .any(|&bounds| mapping.domain(bounds).is_none())
    {
        return Ok(None);
    }
    if let crate::crs::FixedPlaneDomain::Punctured([x, y]) = domain {
        let original = CanonicalRegion::Planar(Arc::clone(&complex));
        let intervals = original
            .candidate_band_intervals([y, y])?
            .expect("bounded original Cartesian support supplies coordinate intervals");
        let point = ExactRational::from_f64(x);
        for [low, high] in intervals {
            if !point.try_cmp(&low)?.is_lt() && !point.try_cmp(&high)?.is_gt() {
                return Err(crate::geometry::GeometryErrorKind::projection_domain(
                    "to_space selected source support contains the composed projection's excluded pole",
                ));
            }
        }
    }
    let reference = RegionReference::regional(
        &complex,
        &layout,
        (0..complex.face_count()).map(|face| complex.row_support().any_face(face as u32)),
        false,
    )?;
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::RegionalPlane {
            reverse_native: false,
        },
        axes,
        coordinates,
        field_demand,
    )
    .map(Some)
}

/// Conservative boxes of actual bounded native components, not all input paths.
///
/// A bounded selected planar face lies in its boundary's convex hull. Residual
/// chains and points add independent boxes. Include the exact geometric events
/// and their admitted working sites without padding every constant coordinate.
fn planar_support_boxes(source: &PlanarSource, layout: &SelectedLayout) -> Result<Vec<Bounds>> {
    fn node_bounds(source: &PlanarSource, node: u32) -> Result<Bounds> {
        let point = source.node(node);
        let [x, y] = source.exact_node(node)?;
        let (west, east) = x.outward_bounds()?;
        let (south, north) = y.outward_bounds()?;
        Ok(Bounds::new_raw(
            west.min(point.x),
            south.min(point.y),
            east.max(point.x),
            north.max(point.y),
        ))
    }
    const fn enclose(a: Bounds, b: Bounds) -> Bounds {
        Bounds::new_raw(
            a.minx().min(b.minx()),
            a.miny().min(b.miny()),
            a.maxx().max(b.maxx()),
            a.maxy().max(b.maxy()),
        )
    }
    fn walk_bounds(source: &PlanarSource, walk: &CellWalk) -> Result<Bounds> {
        let mut nodes = walk.nodes(source);
        let first = nodes.next().expect("a selected native walk is nonempty");
        nodes.try_fold(node_bounds(source, first)?, |bounds, node| {
            Ok(enclose(bounds, node_bounds(source, node)?))
        })
    }
    let mut areas = std::collections::BTreeMap::<usize, Bounds>::new();
    if let ArealLayout::Boundaries(walks) = &layout.areal {
        for (component, walk) in walks {
            let bounds = walk_bounds(source, walk)?;
            areas
                .entry(*component)
                .and_modify(|old| *old = enclose(*old, bounds))
                .or_insert(bounds);
        }
    }
    let mut output = areas.into_values().collect::<Vec<_>>();
    for walk in &layout.lines {
        output.push(walk_bounds(source, walk)?);
    }
    for &node in &layout.points {
        output.push(node_bounds(source, node)?);
    }
    Ok(output)
}

fn select_chart_source_to_spherical_identity<'map, 'request>(
    complex: Arc<SelectedChartComplex>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, Arc<SelectedChartComplex>>> {
    let layout = complex.conversion_layout();
    let reference = RegionReference::chart(&complex, &layout)?;
    let anchor = reference
        .anchor_wall()
        .expect("the canonical Chart atlas supplies its complete walls");
    let TopologyDomain::Spherical(frame) = coordinates.target_domain() else {
        unreachable!("this caller maps a Chart source into spherical edges");
    };
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Spherical {
            frame,
            anchor: MappedGeographicReference::ClosedWall {
                anchor_wall: anchor,
                map_reversed: false,
            },
        },
        axes,
        coordinates,
        field_demand,
    )
}

/// Straight Chart linework cannot meet a Mercator cut when all its source
/// records lie together in one convex ordinary sheet. Restrict this certificate
/// to paths: a directed polygon may select the complement of its literal box.
fn chart_paths_on_mercator_sheet(
    complex: &SelectedChartComplex,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<bool> {
    let source = complex.conversion_sources();
    let frame = complex.frame();
    if !source.polygons.is_empty() || frame != crate::geographic::GeographicFrame::crs84() {
        return Ok(false);
    }
    let mut bounds = source
        .paths
        .iter()
        .filter_map(|path| crate::geometry::Bounds::from_coords(&path.coordinates))
        .chain(source.points.iter().map(|site| {
            crate::geometry::Bounds::new_raw(site.point.x, site.point.y, site.point.x, site.point.y)
        }));
    let Some(mut extent) = bounds.next() else {
        return Ok(false);
    };
    for part in bounds {
        extent.include_bounds(part);
    }
    Ok(frame.bounds_certify_ordinary_support(extent)
        && coordinates
            .source_coordinate_sheet()
            .keeps_longitude_endpoints([extent.minx(), extent.maxx()])?)
}

/// Open native Chart seam ports before executing the selected raw Mercator map.
fn select_chart_source_to_web_mercator<'map, 'request>(
    complex: Arc<SelectedChartComplex>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, SelectedChartCut>> {
    debug_assert!(coordinates.is_raw_web_mercator_forward());
    let complex = SelectedChartCut::build(complex)?;
    let layout = complex.selected_layout()?;
    let reference = RegionReference::open(&complex, &layout, 0, false)?;
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Plane {
            reverse_native: false,
        },
        axes,
        coordinates,
        field_demand,
    )
}

/// Carry canonical Chart support through an admitted cut-free planar map.
fn select_chart_source_open_to_plane<'map, 'request>(
    complex: Arc<SelectedChartComplex>,
    exterior: u32,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
    reverse_native: bool,
) -> Result<RegionSourceSeed<'map, 'request, Arc<SelectedChartComplex>>> {
    let layout = complex.conversion_layout();
    let reference = RegionReference::open(
        &complex,
        &layout,
        exterior,
        !complex.native_left_is_physical_left(),
    )?;
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Plane { reverse_native },
        axes,
        coordinates,
        field_demand,
    )
}

/// Transport a selected closed support through a known one-puncture polar map.
fn select_spherical_source_punctured_to_plane<'map, 'request>(
    complex: Arc<RetainedSphericalSource>,
    excluded: crate::geographic::GeodeticPole,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
    reverse_native: bool,
) -> Result<RegionSourceSeed<'map, 'request, Arc<RetainedSphericalSource>>> {
    let frame = complex.sources().spherical_frame();
    let pole = Point::new_raw_xy(0.0, frame.native_latitude_pole(excluded));
    let Some(exterior) = complex.unoccupied_face_at(pole)? else {
        return Err(crate::geometry::GeometryErrorKind::projection_domain(
            "to_space source support contains the polar projection's excluded pole",
        ));
    };
    select_spherical_source_open_to_plane(
        complex,
        exterior,
        axes,
        coordinates,
        field_demand,
        reverse_native,
    )
}

/// Preserve the complete source correspondence with an unselected source exterior.
fn select_spherical_source_open_to_plane<'map, 'request>(
    complex: Arc<RetainedSphericalSource>,
    exterior: u32,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
    reverse_native: bool,
) -> Result<RegionSourceSeed<'map, 'request, Arc<RetainedSphericalSource>>> {
    let layout = complex.selected_layout();
    let reference = RegionReference::open(&complex, &layout, exterior, false)?;
    RegionSourceSeed::new(
        complex,
        layout,
        reference,
        TargetAdmission::Plane { reverse_native },
        axes,
        coordinates,
        field_demand,
    )
}

/// A complete opened chart has a planar exterior (face zero). Literal XY
/// identity preserves its orientation, including the separate seam banks
/// and the polar closure edges. This is not a law on the uncut sphere.
fn select_open_chart_identity<'map, 'request, C: RegionSource>(
    source: C,
    layout: SelectedLayout,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, C>> {
    debug_assert!(coordinates.is_literal_cartesian_identity());
    let reference = RegionReference::open(&source, &layout, 0, false)?;
    RegionSourceSeed::new(
        source,
        layout,
        reference,
        TargetAdmission::Plane {
            reverse_native: false,
        },
        axes,
        coordinates,
        field_demand,
    )
}

/// Open the selected support at the actual fixed executor's longitude cut.
fn select_spherical_source_to_cut_plane<'map, 'request>(
    complex: Arc<RetainedSphericalSource>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut impl RegionAccounts,
) -> Result<RegionSourceSeed<'map, 'request, SphericalWindowSource>> {
    if !coordinates.is_literal_cartesian_identity()
        && complex
            .covered_poles()?
            .into_iter()
            .any(std::convert::identity)
    {
        return Err(crate::geometry::GeometryErrorKind::projection_domain(
            "to_space source support contains a pole outside the finite Mercator domain",
        ));
    }
    // Retain the native carriers and face ancestry on both banks. Pole ports
    // close the drawing even for Mercator, where they must be unselected.
    let frame = complex.sources().spherical_frame();
    let seam = frame.longitude().half_period();
    let pole = frame.pole();
    let windows = [Bounds::new_raw(-seam, -pole, seam, pole)];
    let source = SphericalWindowSource::build(complex, &windows, axes, context, precision, budget)?;
    let layout = source.selected_layout();
    if coordinates.is_literal_cartesian_identity() {
        select_open_chart_identity(source, layout, axes, coordinates, field_demand)
    } else {
        select_window_source(source, layout, &windows, axes, coordinates, field_demand)
    }
}

/// Map an unmapped seed through the ordinary native-coordinate consumer.
fn prepare_native_region<'pass, 'request, C: RegionSource>(
    seed: RegionSourceSeed<'pass, 'request, C>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    budget: &mut impl RegionAccounts,
) -> Result<NativeRegionPlan<'pass, 'request, C>> {
    source_preparation::prepare_source::<_, source_preparation::NativePreparation<'_, '_>>(
        seed, context, precision, budget,
    )
    .map(
        |PreparedSourceImage {
             proposal,
             preparation,
         }| {
            let RegionPlan { assignment, phase } = proposal;
            assignment.with_phase(NativeStage {
                state: phase,
                preparation,
            })
        },
    )
}

impl<C: RegionSource, G: RegionMapping, Accounts: RegionAccounts>
    MappedRegionState<'_, '_, '_, '_, C, G, Accounts>
{
    /// Index final source stations once for this unchanged field-resolution phase.
    fn field_sources(&self) -> output::FieldSources<'_, C, G::Position> {
        output::FieldSources::new(self.complex, &self.image)
    }
}

/// Refine a retained base, admit its literal image, then resolve original fields.
fn map_selected_members<'pass, 'request, C: RegionSource>(
    plan: NativeRegionPlan<'pass, 'request, C, RegionBase>,
    members: &[super::SourceMember<'_>],
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut ExpansionBudget,
) -> Result<NativeRegionAdmission<'pass, 'request, C, Vec<Shape>>> {
    let RegionPlan {
        assignment,
        phase:
            NativeStage {
                state: RegionBase { walks: base },
                preparation,
            },
    } = plan;
    let (assignment, result) = assignment.with_mapping(
        preparation.geometry(),
        context,
        precision,
        budget,
        |mapped, layout, reference, admission| {
            mapped.refine_position(layout, reference, admission, base)
        },
    )?;
    match result {
        RequiredAdmission::Admitted(walks) => {
            let plan = assignment.with_phase(NativeStage {
                state: RegionBase { walks },
                preparation,
            });
            finish_selected_members(plan, members, context, precision, budget)
                .map(RequiredAdmission::Admitted)
        },
        RequiredAdmission::NeedsSource(walks) => Ok(RequiredAdmission::NeedsSource(
            assignment.with_phase(NativeStage {
                state: RegionProposal { walks },
                preparation,
            }),
        )),
        RequiredAdmission::NeedsConstruction(walks) => Ok(RequiredAdmission::NeedsConstruction(
            assignment.with_phase(NativeStage {
                state: RegionProposal { walks },
                preparation,
            }),
        )),
    }
}

/// Resolve fields only after required admission, without creating new geometry.
fn finish_selected_members<C: RegionSource>(
    plan: NativeRegionPlan<'_, '_, C, RegionBase>,
    members: &[super::SourceMember<'_>],
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    let RegionPlan {
        assignment:
            RegionAssignment {
                complex,
                layout,
                recipients,
                reference,
                image,
                paths,
                ..
            },
        phase: NativeStage { preparation, .. },
    } = plan;
    let coordinates = preparation.coordinate_request();
    let mapped = MappedRegion::resume(
        image,
        &complex,
        paths.as_ref(),
        Some(&recipients),
        preparation.geometry(),
        context,
        precision,
        budget,
    );
    drop(layout);
    let field_sources = mapped.field_sources();
    debug_assert_eq!(members.len(), recipients.rows.len());
    let catalog = complex.source_catalog();
    let point_rows = recipients.point_roots_by_row(catalog);
    let mut fields = output::FieldRows::new(mapped.image.request_rows().len());
    let mut pending = Vec::with_capacity(members.len());
    for ((row, member), point_roots) in members.iter().enumerate().zip(point_rows) {
        let axes = member.axes();
        match member {
            super::SourceMember::Point(_) | super::SourceMember::Points(_) => {
                pending.push(output::point_member(
                    member,
                    &point_roots,
                    catalog,
                    coordinates,
                    |point| {
                        recipients
                            .point_image(point)
                            .map(|node| *mapped.image.point(mapped.node(node)))
                    },
                    &mut fields,
                )?);
            },
            super::SourceMember::Line(_) => {
                let parts = paths
                    .as_ref()
                    .expect("original curve recipients retain occurrence paths")
                    .prepare(row, axes, &mapped, &field_sources, &mut fields)?;
                pending.push(output::Member::Parts {
                    kind: member.kind(),
                    axes,
                    parts,
                });
            },
            super::SourceMember::Polygon(_) => {
                let layout = &recipients.row(row).layout;
                let mut walks = mapped.layout_walks(layout, reference.reverse_native())?;
                if let Some(publication) = &mapped.image.publication {
                    reference.order_image_walks(&complex, layout, &mut walks, publication)?;
                }
                mapped.omit_proof_ports(&mut walks)?;
                let mut port = |node: usize| -> Result<output::Port> {
                    let physical = mapped.image.field_row(node);
                    let samples = if axes == CoordinateAxes::XY {
                        Vec::new()
                    } else {
                        field_sources.samples(node, &mapped.image.request_row(physical).requests)?
                    };
                    Ok(fields.member_port(
                        row,
                        axes,
                        *mapped.image.point(node),
                        physical,
                        samples,
                        catalog,
                    ))
                };
                let mut parts = Vec::new();
                if matches!(layout.areal, ArealLayout::Full) {
                    parts.push(output::Part::Full);
                }
                for group in walks.rings.chunk_by(|left, right| left.0 == right.0) {
                    parts.push(output::Part::Polygon(
                        group
                            .iter()
                            .map(|(_, nodes)| {
                                nodes
                                    .iter()
                                    .copied()
                                    .map(&mut port)
                                    .collect::<Result<Vec<_>>>()
                            })
                            .collect::<Result<Vec<_>>>()?,
                    ));
                }
                for nodes in walks.lines {
                    parts.push(output::Part::Line(
                        nodes
                            .into_iter()
                            .map(&mut port)
                            .collect::<Result<Vec<_>>>()?,
                    ));
                }
                for node in walks.points {
                    parts.push(output::Part::Point(port(node)?));
                }
                pending.push(output::Member::Parts {
                    kind: member.kind(),
                    axes,
                    parts,
                });
            },
        }
    }
    drop(field_sources);
    drop(mapped);
    drop(reference);
    drop(paths);
    drop(recipients);
    let (requests, inputs) = fields.into_rows();
    let values = resolve_records(
        complex.source_catalog(),
        &requests,
        &inputs,
        coordinates,
        context,
    )?;
    drop(requests);
    drop(complex);
    pending
        .into_iter()
        .map(|member| {
            coordinates.admit_shape_output(member.finish(&values, coordinates.target_domain())?)
        })
        .collect()
}
