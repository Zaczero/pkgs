//! Surviving original domains of the same current selected geometry.
//!
//! Current selection owns liveness; native interval ancestry and genuine node
//! parameters supply the native relation. Unresolved uses retain carrier names
//! only as projection candidates. A requested Cartesian root view
//! composes the two declared affine geometry laws. Sampled XY, field eligibility
//! and numerical inverses grant no interval authority.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};

use super::{OriginalSampleProjection, same_authority};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::CellSelection;
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::sources::SourceCatalog;
use crate::geometry::space_conversion::regions::RegionSource;
use crate::geometry::space_conversion::regions::source_view::OriginalNativeInterval;
use crate::geometry::topology::{
    RetainedSphericalSource, SelectedChartComplex, SphericalCarrierStation,
};
use crate::geometry::{ExactRational, OriginalSource};

mod spherical;
pub(in crate::geometry::space_conversion::regions) use spherical::{
    CurrentSphericalCurve, OriginalSphericalRootDomain,
};

/// Actual source preparation and correspondence work, independent of image scans.
#[cfg(test)]
#[derive(Clone, Copy, Default)]
pub(in crate::geometry::space_conversion::regions) struct ProjectionWork {
    /// Closed current-source selections prepared for projection or native domains.
    pub(in crate::geometry::space_conversion::regions) selections: usize,
    /// Actual source cells visited by preparation and correspondence.
    pub(in crate::geometry::space_conversion::regions) candidates: usize,
    /// Native-use ancestry collections, independently of closed mask preparation.
    pub(in crate::geometry::space_conversion::regions) ancestries: usize,
    /// Original Cartesian alias, point occurrence or spherical contributor/chain preparations.
    pub(in crate::geometry::space_conversion::regions) root_preparations: usize,
    /// Actual original Chart spans visited by contributor preparation or station replay.
    pub(in crate::geometry::space_conversion::regions) chart_candidates: usize,
    /// Exact wall contacts nominated into their native sampler clock.
    pub(in crate::geometry::space_conversion::regions) axis_nominations: usize,
}

#[cfg(test)]
impl ProjectionWork {
    /// Record one observed operation in the named, test-only work counter.
    pub(in crate::geometry::space_conversion::regions) fn record(
        counter: impl FnOnce(&mut Self) -> &mut usize,
    ) {
        PROJECTION_WORK.update(|mut work| {
            let count = counter(&mut work);
            *count = count.strict_add(1);
            work
        });
    }
}

#[cfg(test)]
thread_local! {
    pub(in crate::geometry::space_conversion::regions) static PROJECTION_WORK:
        std::cell::Cell<ProjectionWork> = const {
            std::cell::Cell::new(ProjectionWork {
                selections: 0,
                candidates: 0,
                ancestries: 0,
                root_preparations: 0,
                chart_candidates: 0,
                axis_nominations: 0,
            })
        };
}

/// A surviving selected-geometry use, preserving bank/branch occurrences.
///
/// IDs belong only to the borrowed current source. A span's continuous limits
/// do not confer original endpoint/Event or field authority. Point uses come
/// independently from the owning node's native-parameter correspondence.
#[expect(
    clippy::large_enum_variant,
    reason = "continuous uses are the ordinary entries of this native-span roster; keep their exact clocks inline rather than allocating for every retained span"
)]
pub(in crate::geometry::space_conversion::regions) enum SurvivingNativeUse {
    /// Continuous support retained by one current span.
    Span(SurvivingNativeSpan),
    /// One genuinely retained node use, including a restriction-only singleton.
    Point {
        current_node: u32,
        parameter: ExactRational,
    },
    /// One retained spherical node on an exact original carrier station.
    SphericalPoint {
        current_node: u32,
        station: SphericalCarrierStation,
    },
}

/// One continuous directed current span use in the immutable EVEN clock.
pub(in crate::geometry::space_conversion::regions) struct SurvivingNativeSpan {
    /// Admitted span ordinal in the current source view.
    pub(in crate::geometry::space_conversion::regions) current_span: usize,
    /// Parameter interval in the original directed carrier.
    pub(in crate::geometry::space_conversion::regions) interval: OriginalNativeInterval,
}

/// A selected current cell whose native clock supplier remains unresolved.
///
/// These source-bound IDs nominate correspondence work only. Neither variant
/// grants an original parameter, endpoint identity, field or retained interval.
pub(in crate::geometry::space_conversion::regions) enum NativeProjectionCandidate {
    /// One selected current span; no native parameter restriction was supplied.
    Span(usize),
    /// One selected current node; no complete native parameter set was supplied.
    Node(u32),
}

/// One surviving use expressed in its declared Cartesian original-root clock.
///
/// Spans borrow their native use; points retain their genuine current node.
/// Parameters come from the two declared affine geometry laws, not from field
/// eligibility ranges or an inverse of sampled target coordinates.
pub(in crate::geometry::space_conversion::regions) enum SurvivingRootUse<'current> {
    Span {
        native: &'current SurvivingNativeSpan,
        directed: [ExactRational; 2],
    },
    Point {
        /// Genuine current node, in the same borrowed source/image namespace.
        current_node: u32,
        parameter: ExactRational,
    },
}

/// Selected-geometry native-domain relation borrowed from one current stage.
///
/// A complete relation with no uses of a named original native span proves that
/// span excluded from this current geometry. Retained field-only or unselected
/// construction ancestry does not create a geometry-host obligation.
/// Incomplete clock correspondence alone never proves exclusion, including when
/// known siblings were retained. Separate carrier-name nominations can bound
/// projection work while retaining unnamed unresolved cells. This indexes
/// native clocks; a requested Cartesian root view derives its declared affine
/// geometry-clock relations. Other Root addresses require their own relation, never
/// relabelled native fractions or field-eligibility ranges.
/// It supplies no CRS-domain, continuity, common-bank, target-host or field proof.
///
/// The lifetime is tied to the source/stage loan. Replacement or mutable image
/// continuation cannot reuse its current IDs while the loan remains live.
pub(in crate::geometry::space_conversion::regions) struct OriginalNativeDomain<'current> {
    geometry: GeometryDomain,
    original: &'current OriginalSource,
    /// Address-only current-owner identity; the loan's lifetime prevents replacement.
    source_identity: (usize, &'static str),
    /// Declared Cartesian geometry-clock aliases, prepared only for Root uses.
    cartesian_roots: OnceCell<OriginalCartesianRootFacts>,
    /// Original spherical contributors and chains, prepared only for Root uses.
    spherical_roots: OnceCell<spherical::OriginalSphericalRootFacts>,
}

/// Cartesian geometry-clock aliases borrowed from one native-domain loan.
///
/// Candidate root IDs come from original lineage, but only equality of both
/// declared affine laws grants an alias. The original field range is not read.
/// Prepare this view once when Root germs are needed; native-only consumers do
/// no root arithmetic or indexing.
pub(in crate::geometry::space_conversion::regions) struct OriginalCartesianRootDomain<'current> {
    native: &'current OriginalNativeDomain<'current>,
    catalog: &'current SourceCatalog,
    facts: &'current OriginalCartesianRootFacts,
}

/// Cartesian alias coefficients owned by the same immutable native-domain loan.
struct OriginalCartesianRootFacts {
    aliases: BTreeMap<RootId, Vec<NativeRootClock>>,
    unresolved: BTreeSet<RootId>,
}

/// An original native affine carrier in one original root's affine clock.
struct NativeRootClock {
    span: usize,
    directed: [ExactRational; 2],
}

/// Empty selected geometry remains distinct from nonempty point-only geometry
/// that happens to have no native-span ancestry.
enum GeometryDomain {
    Empty,
    Selected {
        uses: BTreeMap<usize, Vec<SurvivingNativeUse>>,
        /// Actual carrier names of unresolved current cells, without clock authority.
        unresolved: BTreeMap<usize, Vec<NativeProjectionCandidate>>,
        /// Unnamed unresolved cells cannot be excluded from any candidate family.
        unnamed: Vec<NativeProjectionCandidate>,
        complete: bool,
    },
}

impl<'current> OriginalNativeDomain<'current> {
    /// Original authority only when this directory belongs to the SAME current owner.
    ///
    /// Two live restricted views can share a catalogue while retaining different
    /// banks. Their native-use directories are not interchangeable.
    pub(in crate::geometry::space_conversion::regions) fn original_for(
        &self,
        source: &impl RegionSource,
    ) -> Option<&OriginalSource> {
        (self.source_identity == current_source_identity(source)).then_some(self.original)
    }

    /// Verify original authority and collect declared correspondence. No
    /// execution, field request or target observation is created.
    pub(in crate::geometry::space_conversion::regions) fn collect(
        source: &'current impl RegionSource,
        original: &'current OriginalSource,
    ) -> Result<Self> {
        same_authority(source, original)?;
        #[cfg(test)]
        ProjectionWork::record(|work| &mut work.selections);
        let selection = source.closed_geometry_selection()?;
        Self::collect_selected(source, original, &selection)
    }

    /// Collect ancestry from the same read phase's already closed current selection.
    ///
    /// The selection is borrowed only during collection; native uses keep their
    /// own source-bound lifetime and do not borrow preparation scratch.
    pub(super) fn collect_selected(
        source: &'current impl RegionSource,
        original: &'current OriginalSource,
        selection: &CellSelection,
    ) -> Result<Self> {
        same_authority(source, original)?;
        #[cfg(test)]
        ProjectionWork::record(|work| &mut work.ancestries);
        let source_identity = current_source_identity(source);
        if !selection.faces.iter().any(|&selected| selected)
            && !selection.spans.iter().any(|&selected| selected)
            && !selection.nodes.iter().any(|&selected| selected)
        {
            return Ok(Self {
                geometry: GeometryDomain::Empty,
                original,
                source_identity,
                cartesian_roots: OnceCell::new(),
                spherical_roots: OnceCell::new(),
            });
        }
        let mut uses = BTreeMap::<usize, Vec<SurvivingNativeUse>>::new();
        let mut unresolved = BTreeMap::<usize, Vec<NativeProjectionCandidate>>::new();
        let mut unnamed = Vec::new();
        let mut complete = true;
        debug_assert_eq!(selection.spans.len(), source.span_count());
        for (current_span, &selected) in selection.spans.iter().enumerate() {
            #[cfg(test)]
            ProjectionWork::record(|work| &mut work.candidates);
            let dart = u32::try_from(
                current_span
                    .checked_mul(2)
                    .ok_or(ResourceError::SizeOverflow)?,
            )
            .map_err(|_| ResourceError::SizeOverflow)?;
            if !selected {
                continue;
            }
            let state = source.visit_original_native_intervals(dart, |interval| {
                uses.entry(interval.span())
                    .or_default()
                    .push(SurvivingNativeUse::Span(SurvivingNativeSpan {
                        current_span,
                        interval,
                    }));
                Ok(())
            })?;
            if matches!(state, OriginalSampleProjection::Unresolved) {
                complete = false;
                let mut named = false;
                source.visit_original_carriers(dart, |span| {
                    named = true;
                    unresolved
                        .entry(span)
                        .or_default()
                        .push(NativeProjectionCandidate::Span(current_span));
                    Ok(())
                })?;
                if !named {
                    unnamed.push(NativeProjectionCandidate::Span(current_span));
                }
            }
        }
        for (current_node, selected) in selection.nodes.iter().copied().enumerate() {
            #[cfg(test)]
            ProjectionWork::record(|work| &mut work.candidates);
            if !selected {
                continue;
            }
            let current_node =
                u32::try_from(current_node).map_err(|_| ResourceError::SizeOverflow)?;
            let state = if let OriginalSource::Spherical(native) = original {
                source.visit_spherical_node_stations(current_node, native, |station| {
                    uses.entry(station.span()).or_default().push(
                        SurvivingNativeUse::SphericalPoint {
                            current_node,
                            station,
                        },
                    );
                    Ok(())
                })?
            } else {
                source.visit_node_native_parameters(current_node, |span, parameter| {
                    uses.entry(span)
                        .or_default()
                        .push(SurvivingNativeUse::Point {
                            current_node,
                            parameter,
                        });
                    Ok(())
                })?
            };
            if matches!(state, OriginalSampleProjection::Unresolved) {
                complete = false;
                let mut named = false;
                source.visit_node_original_carriers(current_node, |span| {
                    named = true;
                    unresolved
                        .entry(span)
                        .or_default()
                        .push(NativeProjectionCandidate::Node(current_node));
                    Ok(())
                })?;
                if !named {
                    unnamed.push(NativeProjectionCandidate::Node(current_node));
                }
            }
        }
        Ok(Self {
            geometry: GeometryDomain::Selected {
                uses,
                unresolved,
                unnamed,
                complete,
            },
            original,
            source_identity,
            cartesian_roots: OnceCell::new(),
            spherical_roots: OnceCell::new(),
        })
    }

    /// Compare a node receipt against a rational probe in the same carrier clock.
    pub(in crate::geometry::space_conversion::regions) fn spherical_point_against(
        &self,
        station: &SphericalCarrierStation,
        probe: &ExactRational,
    ) -> Result<std::cmp::Ordering> {
        self.spherical_original()
            .expect("a spherical station belongs to a spherical original")
            .station_against(station, probe)
    }

    /// Lend the owner of exact spherical station comparisons for this domain.
    pub(in crate::geometry::space_conversion::regions) fn spherical_original(
        &self,
    ) -> Option<&RetainedSphericalSource> {
        match self.original {
            OriginalSource::Spherical(original) => Some(original),
            OriginalSource::Planar(_) | OriginalSource::Chart(_) => None,
        }
    }

    /// Lend the immutable Chart owner of this domain's native intervals.
    pub(in crate::geometry::space_conversion::regions) fn chart_original(
        &self,
    ) -> Option<&SelectedChartComplex> {
        match self.original {
            OriginalSource::Chart(original) => Some(original),
            OriginalSource::Planar(_) | OriginalSource::Spherical(_) => None,
        }
    }

    /// Whether current selection excludes all geometry, in every original clock.
    ///
    /// Independent live fields do not change this geometric fact. Conversely,
    /// an empty native-span index alone cannot establish it for a genuine point.
    pub(in crate::geometry::space_conversion::regions) const fn excludes_all_geometry(
        &self,
    ) -> bool {
        matches!(self.geometry, GeometryDomain::Empty)
    }

    /// Whether every selected geometry interval and closed node use was supplied.
    pub(in crate::geometry::space_conversion::regions) const fn is_complete(&self) -> bool {
        match &self.geometry {
            GeometryDomain::Empty => true,
            GeometryDomain::Selected { complete, .. } => *complete,
        }
    }

    /// Every surviving use of this immutable original native span.
    ///
    /// The empty slice proves exclusion only when `is_complete()` is true.
    /// Iteration preserves every occurrence and singleton; equal entries are not
    /// merged and callers can enumerate the owned directory when they need a slot.
    pub(in crate::geometry::space_conversion::regions) fn uses(
        &self,
        original_span: usize,
    ) -> &[SurvivingNativeUse] {
        match &self.geometry {
            GeometryDomain::Empty => &[],
            GeometryDomain::Selected { uses, .. } => {
                uses.get(&original_span).map_or(&[], Vec::as_slice)
            },
        }
    }

    /// Unresolved current cells nominated by this actual original carrier.
    ///
    /// The same carrier-name visitors gate ordinary forward correspondence.
    /// Geometry replay and completeness remain with that correspondence.
    pub(in crate::geometry::space_conversion::regions) fn unresolved_candidates(
        &self,
        original_span: usize,
    ) -> &[NativeProjectionCandidate] {
        match &self.geometry {
            GeometryDomain::Empty => &[],
            GeometryDomain::Selected { unresolved, .. } => {
                unresolved.get(&original_span).map_or(&[], Vec::as_slice)
            },
        }
    }

    /// Unnamed unresolved cells that every candidate walk must retain.
    pub(in crate::geometry::space_conversion::regions) fn unnamed_candidates(
        &self,
    ) -> &[NativeProjectionCandidate] {
        match &self.geometry {
            GeometryDomain::Empty => &[],
            GeometryDomain::Selected { unnamed, .. } => unnamed,
        }
    }

    /// Prepare Cartesian root-clock aliases of THIS selected native relation.
    ///
    /// `None` means the original model needs another geometry-clock law.
    /// Native-only callers incur no root preparation or its arithmetic failures.
    /// This borrowed index neither reconstructs a source nor visits field uses.
    pub(in crate::geometry::space_conversion::regions) fn cartesian_roots(
        &self,
    ) -> Result<Option<OriginalCartesianRootDomain<'_>>> {
        OriginalCartesianRootDomain::collect(self)
    }

    /// Prepare topology-only counterparts for complete spherical original roots.
    ///
    /// Partial angular intervals do not borrow a numeric clock conversion from
    /// this view. Native-only consumers incur none of its preparation work.
    pub(in crate::geometry::space_conversion::regions) fn spherical_roots(
        &self,
    ) -> Result<Option<OriginalSphericalRootDomain<'_>>> {
        OriginalSphericalRootDomain::collect(self)
    }
}

/// Borrow-stable owner identity, without dereferencing or exposing pointer provenance.
fn current_source_identity<S: RegionSource>(source: &S) -> (usize, &'static str) {
    (
        std::ptr::from_ref(source).cast::<()>().addr(),
        std::any::type_name::<S>(),
    )
}

impl<'current> OriginalCartesianRootDomain<'current> {
    /// Lend every surviving use in a nonconstant Cartesian original-root clock.
    ///
    /// `None` is unavailable correspondence, never exclusion. A returned empty
    /// iterator proves this root excluded from current geometry. Each item keeps
    /// its actual native use, so distinct banks and surviving singletons remain
    /// distinct. Exact arithmetic failures propagate while consuming the loan.
    /// Angular and point roots remain unavailable here; `excludes_all_geometry`
    /// independently establishes an empty geometry selection in every clock.
    pub(in crate::geometry::space_conversion::regions) fn uses(
        &self,
        root: RootId,
    ) -> Option<impl Iterator<Item = Result<SurvivingRootUse<'_>>> + '_> {
        if !self.native.is_complete() {
            return None;
        }
        Some(self.clocks(root)?.iter().flat_map(move |clock| {
            self.native
                .uses(clock.span)
                .iter()
                .map(move |native| clock.apply(native))
        }))
    }

    /// Native carrier nominations with an established Cartesian Root geometry law.
    ///
    /// Names bound candidate work even when current interval clocks are
    /// incomplete. They do not prove exclusion or lend those missing clocks.
    /// Point, constant or unresolved original affine laws return None.
    pub(in crate::geometry::space_conversion::regions) fn candidate_native_spans(
        &self,
        root: RootId,
    ) -> Option<impl Iterator<Item = usize> + '_> {
        Some(self.clocks(root)?.iter().map(|clock| clock.span))
    }

    fn clocks(&self, root: RootId) -> Option<&[NativeRootClock]> {
        let Some(RootSourceData::PlanarEdge(points)) = self.catalog.source_root(root) else {
            return None;
        };
        if points[0].to_xy() == points[1].to_xy() || self.facts.unresolved.contains(&root) {
            return None;
        }
        Some(self.facts.aliases.get(&root).map_or(&[], Vec::as_slice))
    }

    /// Borrow aliases prepared once from the native carriers in this selected relation.
    fn collect(native_domain: &'current OriginalNativeDomain<'current>) -> Result<Option<Self>> {
        let OriginalSource::Planar(source) = native_domain.original else {
            return Ok(None);
        };
        let catalog = native_domain.original.catalog();
        let facts = native_domain
            .cartesian_roots
            .get_or_try_init(|| -> Result<_> {
                #[cfg(test)]
                ProjectionWork::record(|work| &mut work.root_preparations);
                let mut aliases = BTreeMap::<RootId, Vec<NativeRootClock>>::new();
                let mut unresolved = BTreeSet::new();
                let spans = match &native_domain.geometry {
                    GeometryDomain::Empty => None,
                    GeometryDomain::Selected {
                        uses, unresolved, ..
                    } => Some(
                        uses.keys().chain(
                            unresolved
                                .keys()
                                .filter(move |span| !uses.contains_key(*span)),
                        ),
                    ),
                }
                .into_iter()
                .flatten()
                .copied();
                for span in spans {
                    #[cfg(test)]
                    ProjectionWork::record(|work| &mut work.candidates);
                    let dart = u32::try_from(span)
                        .map_err(|_| ResourceError::SizeOverflow)?
                        .checked_mul(2)
                        .ok_or(ResourceError::SizeOverflow)?;
                    let native = [
                        source.sample_native_fraction(dart, &ExactRational::zero())?,
                        source.sample_native_fraction(dart, &ExactRational::one())?,
                    ];
                    // The frozen original carrier's contributor directory nominates
                    // identities only. Neither its trace parameters nor the separate
                    // field-eligibility ranges supply these geometry clocks.
                    for root in source.span_roots(span) {
                        let Some(RootSourceData::PlanarEdge(points)) = catalog.source_root(root)
                        else {
                            unresolved.insert(root);
                            continue;
                        };
                        if points[0].to_xy() == points[1].to_xy() {
                            unresolved.insert(root);
                            continue;
                        }
                        let ends =
                            points.map(|point| [point.x, point.y].map(ExactRational::from_f64));
                        let mut directed = [ExactRational::zero(), ExactRational::zero()];
                        let mut agrees = true;
                        for (point, parameter) in native.iter().zip(&mut directed) {
                            *parameter = project_rational_segment(&ends, point)?;
                            agrees &= interpolate_rational_segment(&ends, parameter)? == *point;
                        }
                        if agrees {
                            // Both typed curves are affine in these exact coordinates.
                            // Their two coefficient values establish the whole law;
                            // this is not an endpoint test for an arbitrary sampler.
                            aliases
                                .entry(root)
                                .or_default()
                                .push(NativeRootClock { span, directed });
                        } else {
                            unresolved.insert(root);
                        }
                    }
                }
                Ok(OriginalCartesianRootFacts {
                    aliases,
                    unresolved,
                })
            })?;
        Ok(Some(Self {
            native: native_domain,
            catalog,
            facts,
        }))
    }
}

impl NativeRootClock {
    fn apply<'current>(
        &self,
        native: &'current SurvivingNativeUse,
    ) -> Result<SurvivingRootUse<'current>> {
        let width = self.directed[1].try_subtract(&self.directed[0])?;
        let parameter =
            |value: &ExactRational| self.directed[0].try_add(&width.try_product(value)?);
        Ok(match native {
            SurvivingNativeUse::Span(native @ SurvivingNativeSpan { interval, .. }) => {
                let [first, last] = interval.directed().map(parameter);
                SurvivingRootUse::Span {
                    native,
                    directed: [first?, last?],
                }
            },
            SurvivingNativeUse::Point {
                current_node,
                parameter: value,
            } => SurvivingRootUse::Point {
                current_node: *current_node,
                parameter: parameter(value)?,
            },
            SurvivingNativeUse::SphericalPoint { .. } => {
                unreachable!("a Cartesian root clock cannot own a spherical station")
            },
        })
    }
}
