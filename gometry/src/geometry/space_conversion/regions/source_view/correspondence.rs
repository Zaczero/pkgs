//! Immutable-original geometry correspondence of current native and sewn uses.
//!
//! Unchanged native drawings preserve their parameter namespace directly.
//! Cartesian restrictions transport exact points through the named original
//! carrier, including every sewn input. Angular inverse fractions remain
//! nominations; they never replace immutable evaluation intent.

use std::borrow::Cow;

use super::super::source_location::{
    NativeProjectionCandidate, OriginalGeometryLocation, OriginalGeometryProjection,
    OriginalSampleProjection, ProjectedSourceLocation, SourceSampleParameter, SurvivingNativeUse,
    same_authority, same_native_drawing,
};
use super::geometry::{NativeIntervalEnd, NativeIntervalPosition};
use super::parameters::{
    BankParameterSampler, InputParameterSampler, NativeAlignment, original_point_near_span,
};
use super::{DerivedBankView, RegionSource, SourceSiteSampler as _, SourceView, SpanSampling};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::{CellTopology as _, SourceCell};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space_conversion::regions::source_location::SurvivingNativeSpan;
use crate::geometry::topology::RetainedSphericalSource;
use crate::geometry::{ExactRational, OriginalSource, TopologyDomain};

type Position = [ExactRational; 2];

#[cfg(test)]
use super::super::source_location::{PROJECTION_WORK, ProjectionWork};

/// One bank's actual endpoint uses and its owning sewn sampler.
///
/// Piece ancestry qualifies membership. The sewn span owns its working clock
/// and lends every actual geometry input when a common recipe is replayed.
struct BankUse<'span> {
    positions: [Position; 2],
    originals: [Vec<OriginalGeometryLocation>; 2],
    replay_meridian: &'span dyn Fn(RootId, &Position) -> Result<Option<SourceSampleParameter>>,
}

/// Current cells nominated by original-native uses and unresolved carrier names.
///
/// Distinct current banks retain distinct IDs. Repeated ancestry of one current
/// cell is visited once, as in the full walk; actual use and sampler checks stay
/// with forward correspondence. Unnamed unresolved cells remain candidates for
/// every request; a missing clock never becomes an exclusion.
struct NativeProjectionCells<'source> {
    spans: Cow<'source, [usize]>,
    nodes: Vec<usize>,
}

impl<'source> NativeProjectionCells<'source> {
    /// Borrow original contributor IDs directly in the unchanged native arena.
    ///
    /// This only bounds the candidate walk. Actual input replay, selection and
    /// endpoint identity remain with forward correspondence.
    fn unchanged<C: RegionSource>(source: &C, original_spans: &'source [usize]) -> Self {
        let mut nodes = original_spans
            .iter()
            .flat_map(|&span| source.span_nodes(span))
            .map(|node| node as usize)
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();
        Self {
            spans: Cow::Borrowed(original_spans),
            nodes,
        }
    }

    /// Translate sparse original contributors into stable working cell ordinals.
    fn collect<I: IntoIterator<Item = usize>>(
        domain: &super::super::source_location::OriginalNativeDomain<'_>,
        original_spans: I,
    ) -> Self {
        let mut spans = Vec::new();
        let mut nodes = Vec::new();
        for original_span in original_spans {
            for use_ in domain.uses(original_span) {
                match use_ {
                    super::super::source_location::SurvivingNativeUse::Span(
                        SurvivingNativeSpan { current_span, .. },
                    ) => spans.push(*current_span),
                    super::super::source_location::SurvivingNativeUse::Point {
                        current_node,
                        ..
                    }
                    | super::super::source_location::SurvivingNativeUse::SphericalPoint {
                        current_node,
                        ..
                    } => nodes.push(*current_node as usize),
                }
            }
            Self::append_candidates(
                &mut spans,
                &mut nodes,
                domain.unresolved_candidates(original_span),
            );
        }
        Self::append_candidates(&mut spans, &mut nodes, domain.unnamed_candidates());
        spans.sort_unstable();
        spans.dedup();
        nodes.sort_unstable();
        nodes.dedup();
        Self {
            spans: Cow::Owned(spans),
            nodes,
        }
    }

    fn append_candidates(
        spans: &mut Vec<usize>,
        nodes: &mut Vec<usize>,
        candidates: &[NativeProjectionCandidate],
    ) {
        for candidate in candidates {
            match candidate {
                NativeProjectionCandidate::Span(span) => spans.push(*span),
                NativeProjectionCandidate::Node(node) => nodes.push(*node as usize),
            }
        }
    }
}

/// No narrowing means a full walk; an admitted empty list means no visits.
fn candidate_ordinals<F: FnOnce() -> usize>(
    candidates: Option<&[usize]>,
    count: F,
) -> impl Iterator<Item = usize> {
    let (dense, sparse) =
        candidates.map_or_else(|| (0..count(), [].as_slice()), |sparse| (0..0, sparse));
    dense.chain(sparse.iter().copied())
}

impl<C: RegionSource> SourceView<C> {
    /// Borrow selected-geometry native domains without reconstructing clocks
    /// from image samples or independent original-field eligibility.
    pub(in crate::geometry::space_conversion::regions) fn original_native_domain<'current>(
        &'current self,
        original: &'current OriginalSource,
    ) -> Result<super::super::source_location::OriginalNativeDomain<'current>> {
        super::super::source_location::OriginalNativeDomain::collect(self, original)
    }
}

impl<C: RegionSource> OriginalGeometryProjection for SourceView<C> {
    fn visit_node_originals(
        &self,
        original: &OriginalSource,
        node: u32,
        visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
    ) -> Result<OriginalSampleProjection> {
        same_authority(self, original)?;
        match self {
            Self::Native(source) => native_node_originals(source, original, node, visit),
            Self::Banked(source) => {
                let mut complete = true;
                for &input in source.node_origins(node) {
                    let (part, local) = DerivedBankView::input_node_piece(&source.pieces, input);
                    let state = match part.piece.bindings.get(&local) {
                        Some(super::BankSite::Guard(_)) => OriginalSampleProjection::Complete,
                        Some(super::BankSite::Carrier(binding)) => {
                            let mut complete = true;
                            for sample in
                                std::iter::once(&binding.sample).chain(&binding.other_samples)
                            {
                                let parameter =
                                    SourceSampleParameter::Parameter(sample.parameter.clone());
                                complete &= matches!(
                                    reverse_use(
                                        source.source.as_ref(),
                                        original,
                                        sample.dart,
                                        SpanSampling::Native,
                                        &parameter,
                                        || source
                                            .source
                                            .sample_native_fraction(sample.dart, &sample.parameter),
                                        visit,
                                    )?,
                                    OriginalSampleProjection::Complete
                                );
                            }
                            if complete {
                                OriginalSampleProjection::Complete
                            } else {
                                OriginalSampleProjection::Unresolved
                            }
                        },
                        None => match &part.piece.view {
                            SourceView::Native(window) => match window.source_node_cell(local) {
                                Some(SourceCell::Node(old)) => native_node_originals(
                                    window.source_view(),
                                    original,
                                    old,
                                    visit,
                                )?,
                                Some(SourceCell::Span(span))
                                    if matches!(original, OriginalSource::Chart(_)) =>
                                {
                                    // A literal Chart window issues an exact
                                    // parameter on its immediate straight
                                    // parent. Compose the native geometry from
                                    // that authority, not the rounded node XY.
                                    let state = window.visit_node_native_parameters(
                                        local,
                                        |span, parameter| {
                                            visit(OriginalGeometryLocation::NativeSpan {
                                                span,
                                                parameter,
                                            })
                                        },
                                    )?;
                                    if matches!(state, OriginalSampleProjection::Unresolved) {
                                        state
                                    } else {
                                        chart_window_node_roots(
                                            window.source_view(),
                                            even_dart(span)?,
                                            &window.source_exact_site(local)?,
                                            visit,
                                        )?
                                    }
                                },
                                Some(SourceCell::Span(span)) => carrier_node_originals(
                                    window.source_view(),
                                    original,
                                    even_dart(span)?,
                                    &window.source_exact_site(local)?,
                                    visit,
                                )?,
                                None => OriginalSampleProjection::Complete,
                            },
                            SourceView::Banked(window) => {
                                native_node_originals(window, original, local, visit)?
                            },
                        },
                    };
                    complete &= matches!(state, OriginalSampleProjection::Complete);
                }
                Ok(if complete {
                    OriginalSampleProjection::Complete
                } else {
                    OriginalSampleProjection::Unresolved
                })
            },
        }
    }

    fn visit_sample_originals(
        &self,
        original: &OriginalSource,
        span: usize,
        sampling: SpanSampling,
        parameter: &SourceSampleParameter,
        visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
    ) -> Result<OriginalSampleProjection> {
        same_authority(self, original)?;
        if let Some(end) = parameter.event() {
            return self.visit_node_originals(original, self.span_endpoint(span, end), visit);
        }
        match self {
            Self::Native(source) => reverse_use(
                source,
                original,
                even_dart(span)?,
                sampling,
                parameter,
                || {
                    source
                        .parameter_sampler(span, sampling, parameter)
                        .sample_exact_xy()
                },
                visit,
            ),
            Self::Banked(source) => {
                let mut complete = true;
                let sampler = BankParameterSampler::new(source, span, sampling, parameter);
                let selected = sampler.selected_input()?;
                let alignment = sampler.native_alignment(*selected)?;
                for item in sampler.uses() {
                    let (part, dart) = DerivedBankView::input_dart_piece(
                        &source.pieces,
                        even_dart(item.span)? ^ u32::from(item.reversed),
                    );
                    if !part.piece.original_span((dart / 2) as usize) {
                        continue;
                    }
                    let input = InputParameterSampler {
                        piece: &part.piece,
                        source: source.source.as_ref(),
                        dart,
                        sampling,
                        parameter,
                    };
                    complete &= matches!(
                        reverse_use(
                            &part.piece.view,
                            original,
                            dart,
                            sampling,
                            parameter,
                            || match &alignment {
                                NativeAlignment::Position(point)
                                    if !std::ptr::eq(item, selected) =>
                                    input.aligned_point(point),
                                NativeAlignment::Identity | NativeAlignment::Position(_) =>
                                    input.sample_exact_xy(),
                            },
                            visit,
                        )?,
                        OriginalSampleProjection::Complete,
                    );
                }
                Ok(if complete {
                    OriginalSampleProjection::Complete
                } else {
                    OriginalSampleProjection::Unresolved
                })
            },
        }
    }

    fn visit_interval_originals<V>(
        &self,
        original: &OriginalSource,
        span: usize,
        sampling: SpanSampling,
        limits: [&SourceSampleParameter; 2],
        mut visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        V: FnMut([OriginalGeometryLocation; 2]) -> Result<()>,
    {
        same_authority(self, original)?;
        if matches!(sampling, SpanSampling::Guard) {
            return Ok(OriginalSampleProjection::Complete);
        }
        let state = match self {
            Self::Native(source) => reverse_interval_use(
                source,
                original,
                even_dart(span)?,
                sampling,
                limits,
                || {
                    Ok([
                        source
                            .parameter_sampler(span, sampling, limits[0])
                            .sample_exact_xy()?,
                        source
                            .parameter_sampler(span, sampling, limits[1])
                            .sample_exact_xy()?,
                    ])
                },
                &mut visit,
            )?,
            Self::Banked(source) => {
                let [first, last] = limits
                    .map(|parameter| BankParameterSampler::new(source, span, sampling, parameter));
                let [start, end] = [first.selected_input()?, last.selected_input()?];
                let selected = [start, end];
                let alignment = [
                    first.native_alignment(*start)?,
                    last.native_alignment(*end)?,
                ];
                let mut complete = true;
                for item in first.uses() {
                    let (part, dart) = DerivedBankView::input_dart_piece(
                        &source.pieces,
                        even_dart(item.span)? ^ u32::from(item.reversed),
                    );
                    if !part.piece.original_span((dart / 2) as usize) {
                        continue;
                    }
                    let point = |end: NativeIntervalEnd| {
                        let input = InputParameterSampler {
                            piece: &part.piece,
                            source: source.source.as_ref(),
                            dart,
                            sampling,
                            parameter: end.select(limits),
                        };
                        let selected_use = end.select(selected);
                        match end.select(alignment.each_ref()) {
                            NativeAlignment::Position(point)
                                if !std::ptr::eq(item, selected_use) =>
                            {
                                input.aligned_point(point)
                            },
                            NativeAlignment::Identity | NativeAlignment::Position(_) => {
                                input.sample_exact_xy()
                            },
                        }
                    };
                    complete &= matches!(
                        reverse_interval_use(
                            &part.piece.view,
                            original,
                            dart,
                            sampling,
                            limits,
                            || Ok([
                                point(NativeIntervalEnd::First)?,
                                point(NativeIntervalEnd::Last)?
                            ]),
                            &mut visit,
                        )?,
                        OriginalSampleProjection::Complete
                    );
                }
                if complete {
                    OriginalSampleProjection::Complete
                } else {
                    OriginalSampleProjection::Unresolved
                }
            },
        };
        if let SpanSampling::Original(root) = sampling {
            // This is the interval's declared geometry clock. Other roots
            // appearing only in endpoint/field rows cannot lend an interval.
            visit(limits.map(|parameter| OriginalGeometryLocation::Root {
                root,
                parameter: parameter.parameter().clone(),
            }))?;
        }
        Ok(state)
    }

    fn visit_original_geometry_prepared(
        &self,
        preparation: &super::super::source_location::OriginalGeometryPreparation<'_, Self>,
        address: &OriginalGeometryLocation,
        sampling: &mut dyn FnMut(usize) -> Option<SpanSampling>,
        hint: Option<super::super::source_location::ExistingAxisContact<'_, Self>>,
        visit: &mut dyn FnMut(ProjectedSourceLocation) -> Result<()>,
    ) -> Result<OriginalSampleProjection> {
        if !std::ptr::eq(self, preparation.source()) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "original projection requires the same current source preparation",
            ));
        }
        let original = preparation.original();
        same_authority(self, original)?;
        if let OriginalGeometryLocation::CoordinateCircleWall { span, coordinates } = address {
            let OriginalSource::Spherical(sphere) = original else {
                return Ok(OriginalSampleProjection::Unresolved);
            };
            let Some(contact) = super::super::source_placement::original_coordinate_circle_wall(
                sphere,
                *span,
                coordinates,
            )?
            else {
                return Ok(OriginalSampleProjection::Unresolved);
            };
            let Self::Native(source) = self else {
                let Some(domain) = preparation.native_lookup_domain()? else {
                    return Ok(OriginalSampleProjection::Unresolved);
                };
                let mut complete = domain.unresolved_candidates(*span).is_empty()
                    && domain.unnamed_candidates().is_empty();
                let mut nodes = Vec::new();
                let mut ends = Vec::new();
                for use_ in domain.uses(*span) {
                    match use_ {
                        SurvivingNativeUse::SphericalPoint {
                            current_node,
                            station,
                        } => {
                            if sphere.compare_stations(station, &contact)?.is_eq() {
                                nodes.push(*current_node);
                            }
                        },
                        SurvivingNativeUse::Point {
                            current_node,
                            parameter,
                        } => {
                            if sphere.station_against(&contact, parameter)?.is_eq() {
                                nodes.push(*current_node);
                            }
                        },
                        SurvivingNativeUse::Span(SurvivingNativeSpan {
                            current_span,
                            interval,
                        }) => match interval.position_of_station(sphere, &contact)? {
                            NativeIntervalPosition::Interior => {
                                let current = *current_span;
                                let sampler = sampling(current).unwrap_or(SpanSampling::Native);
                                let dart = even_dart(current)?;
                                if let SpanSampling::Original(root) = sampler {
                                    let point = super::original_point_near_span(
                                        self,
                                        dart,
                                        coordinates.as_ref().clone(),
                                    )?;
                                    if let Some(parameter) = super::super::source_placement::replay_meridian_root_station(
                                            self, dart, root, &point,
                                        )? {
                                            visit(ProjectedSourceLocation::Span { span: current, sampling: sampler, parameter })?;
                                            continue;
                                        }
                                    complete = false;
                                    continue;
                                }
                                complete = false;
                            },
                            NativeIntervalPosition::End(end) => {
                                ends.push(self.span_endpoint(*current_span, end.is_last()));
                            },
                            NativeIntervalPosition::Collapsed | NativeIntervalPosition::Outside => {
                            },
                        },
                    }
                }
                nodes.sort_unstable();
                nodes.dedup();
                complete &= ends.iter().all(|node| nodes.binary_search(node).is_ok());
                for node in nodes {
                    visit(ProjectedSourceLocation::Node { node })?;
                }
                return Ok(if complete {
                    OriginalSampleProjection::Complete
                } else {
                    OriginalSampleProjection::Unresolved
                });
            };
            if !same_native_drawing(source, original) {
                return Ok(OriginalSampleProjection::Unresolved);
            }
            let dart = even_dart(*span)?;
            let support = source
                .native_row_support()
                .expect("unchanged native row support");
            if !support.any_span(*span)
                && !support.any_face(source.left_face(dart))
                && !support.any_face(source.left_face(dart ^ 1))
            {
                return Ok(OriginalSampleProjection::Complete);
            }
            let sampling = sampling(*span).unwrap_or(SpanSampling::Native);
            if !matches!(sampling, SpanSampling::Native) {
                return Ok(OriginalSampleProjection::Unresolved);
            }
            let parameter = if let Some(recipe) = hint
                .as_ref()
                .and_then(|hint| hint.matching(self, original, *span, coordinates))
            {
                recipe.clone()
            } else {
                #[cfg(test)]
                ProjectionWork::record(|work| &mut work.axis_nominations);
                SourceSampleParameter::axis_contact(
                    *span,
                    sphere.nominate_station(&contact)?,
                    coordinates.as_ref().clone(),
                )
            };
            visit(ProjectedSourceLocation::Span {
                span: *span,
                sampling,
                parameter,
            })?;
            return Ok(OriginalSampleProjection::Complete);
        }
        if let Self::Native(source) = self
            && same_native_drawing(source, original)
            && let OriginalGeometryLocation::NativeSpan { span, .. } = address
        {
            // The unchanged native owner lends this same row arena. Read only
            // the requested span's closed support, rather than materializing
            // every cell before using its already-known native address.
            let dart = even_dart(*span)?;
            let support = source
                .native_row_support()
                .expect("same native drawings lend their shared row support");
            if !support.any_span(*span)
                && !support.any_face(source.left_face(dart))
                && !support.any_face(source.left_face(dart ^ 1))
            {
                return Ok(OriginalSampleProjection::Complete);
            }
            return forward_use(
                source,
                original,
                dart,
                *span,
                self.span_nodes(*span),
                address,
                sampling(*span).unwrap_or(SpanSampling::Native),
                None,
                None,
                visit,
            );
        }
        let Some(selection) = preparation.selection()? else {
            // A restriction may keep its old graph for independent fields.
            // Original geometry requests cannot repopulate that excluded support.
            return Ok(OriginalSampleProjection::Complete);
        };
        let root_location = super::super::source_placement::root_location(preparation, address)?;
        let native_banked_root = matches!(self, Self::Banked(_))
            && matches!(
                root_location.as_ref(),
                Some(super::super::source_placement::RootLocation::Native { .. })
            );
        let native_cells = match address {
            OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                unreachable!("wall projection handled above")
            },
            OriginalGeometryLocation::NativeSpan { span, .. } => preparation
                .native_lookup_domain()?
                .map(|domain| NativeProjectionCells::collect(domain, std::iter::once(*span))),
            OriginalGeometryLocation::Root { root, parameter } => {
                if let Some((spans, nodes)) = preparation.point_locus_cells(*root)? {
                    Some(NativeProjectionCells {
                        spans: Cow::Owned(spans),
                        nodes,
                    })
                } else if matches!(
                    original.catalog().source_root(*root),
                    Some(RootSourceData::ChartEdge { .. })
                ) && let Some(contributors) = preparation.chart_root_spans(*root)?
                    && !contributors.is_empty()
                {
                    // Original contributors nominate carriers independently of
                    // Root-clock availability, including genuine endpoints.
                    // Banks compose them with the same current native-use
                    // relation as NativeSpan addresses. Missing clocks retain
                    // their named or unnamed current candidates.
                    if let Self::Native(source) = self
                        && same_native_drawing(source, original)
                    {
                        Some(NativeProjectionCells::unchanged(source, contributors))
                    } else {
                        preparation.native_lookup_domain()?.map(|domain| {
                            NativeProjectionCells::collect(domain, contributors.iter().copied())
                        })
                    }
                } else if let Some(super::super::source_placement::RootLocation::Axis(axis)) =
                    &root_location
                    && !parameter.is_zero()
                    && !parameter.is_one()
                {
                    // Sparse native contacts bound interior placement. Actual
                    // original endpoint spellings retain their independent walk.
                    preparation.native_lookup_domain()?.and_then(|domain| {
                        axis.contact_spans()
                            .map(|spans| NativeProjectionCells::collect(domain, spans))
                    })
                } else if let Some(super::super::source_placement::RootLocation::Native {
                    stations,
                    ..
                }) = &root_location
                {
                    // This normalization and its retention law both use these
                    // genuine native carriers, including junction aliases.
                    // Circle normalization can fall back to other input laws;
                    // its contact subset cannot bound those candidate walks.
                    preparation.native_lookup_domain()?.map(|domain| {
                        NativeProjectionCells::collect(
                            domain,
                            stations.iter().map(|(span, _)| *span),
                        )
                    })
                } else if matches!(original, OriginalSource::Planar(_))
                    && matches!(
                        original.catalog().source_root(*root),
                        Some(RootSourceData::PlanarEdge(points))
                            if points[0].to_xy() != points[1].to_xy()
                    )
                    && let Some(domain) = preparation.native_lookup_domain()?
                    && let Some(roots) = domain.cartesian_roots()?
                    && let Some(spans) = roots.candidate_native_spans(*root)
                {
                    Some(NativeProjectionCells::collect(domain, spans))
                } else {
                    None
                }
            },
        };
        let mut complete = true;
        let spans = candidate_ordinals(
            native_cells.as_ref().map(|cells| cells.spans.as_ref()),
            || self.span_count(),
        );
        match self {
            Self::Native(source) => {
                for span in spans {
                    #[cfg(test)]
                    ProjectionWork::record(|work| &mut work.candidates);
                    if !selection.span_selected(span) {
                        continue;
                    }
                    complete &= matches!(
                        forward_use(
                            source,
                            original,
                            even_dart(span)?,
                            span,
                            self.span_nodes(span),
                            address,
                            sampling(span).unwrap_or(SpanSampling::Native),
                            None,
                            root_location.as_ref(),
                            visit,
                        )?,
                        OriginalSampleProjection::Complete
                    );
                }
            },
            Self::Banked(source) => {
                for span in spans {
                    #[cfg(test)]
                    ProjectionWork::record(|work| &mut work.candidates);
                    if !selection.span_selected(span) {
                        continue;
                    }
                    let family = sampling(span).unwrap_or(SpanSampling::Native);
                    for item in source.cells.span_uses(span) {
                        let (part, dart) = DerivedBankView::input_dart_piece(
                            &source.pieces,
                            even_dart(item.span)? ^ u32::from(item.reversed),
                        );
                        if !part.piece.original_span((dart / 2) as usize) {
                            continue;
                        }
                        if !carrier_candidate(&part.piece.view, original, dart, address)? {
                            continue;
                        }
                        let [start, end] = part.piece.view.span_nodes((dart / 2) as usize);
                        let [from, to] = if dart & 1 == 0 {
                            [start, end]
                        } else {
                            [end, start]
                        };
                        let positions = [
                            part.piece
                                .span_site_sampler(source.source.as_ref(), from, dart)
                                .sample_exact_xy()?,
                            part.piece
                                .span_site_sampler(source.source.as_ref(), to, dart)
                                .sample_exact_xy()?,
                        ];
                        let mut originals = [Vec::new(), Vec::new()];
                        let endpoints = self.span_nodes(span);
                        if let Some(
                            location @ (super::super::source_placement::RootLocation::Native {
                                ..
                            }
                            | super::super::source_placement::RootLocation::Axis(_)),
                        ) = root_location.as_ref()
                        {
                            // This request already owns a carrier-local Root
                            // placement. Reading unrelated endpoint aliases
                            // can introduce rational-only readback debt from
                            // an algebraic port that does not serve the Root.
                            for (node, uses) in endpoints.into_iter().zip(&mut originals) {
                                let (matched, state) = location.match_node(self, node)?;
                                complete &= matches!(state, OriginalSampleProjection::Complete);
                                if matched {
                                    uses.push(address.clone());
                                }
                            }
                        } else if let (
                            OriginalSource::Spherical(native),
                            OriginalGeometryLocation::NativeSpan {
                                span: original_span,
                                parameter,
                            },
                        ) = (original, address)
                        {
                            for (node, uses) in endpoints.into_iter().zip(&mut originals) {
                                let (matched, state) = match_spherical_native_node(
                                    self,
                                    node,
                                    native,
                                    *original_span,
                                    parameter,
                                )?;
                                if matched {
                                    uses.push(address.clone());
                                }
                                complete &= matches!(state, OriginalSampleProjection::Complete);
                            }
                        } else {
                            for (node, uses) in endpoints.into_iter().zip(&mut originals) {
                                complete &= matches!(
                                    self.visit_node_originals(original, node, &mut |address| {
                                        uses.push(address);
                                        Ok(())
                                    })?,
                                    OriginalSampleProjection::Complete
                                );
                            }
                        }
                        let replay_meridian = |root, point: &Position| {
                            super::super::source_placement::replay_meridian_root_station(
                                source,
                                even_dart(span)?,
                                root,
                                point,
                            )
                        };
                        let bank = BankUse {
                            positions,
                            originals,
                            replay_meridian: &replay_meridian,
                        };
                        complete &= matches!(
                            forward_use(
                                &part.piece.view,
                                original,
                                dart,
                                span,
                                endpoints,
                                address,
                                family,
                                Some(&bank),
                                root_location.as_ref(),
                                visit,
                            )?,
                            OriginalSampleProjection::Complete
                        );
                    }
                }
            },
        }
        // Isolated and restriction-created residual points need no fabricated
        // span. Each genuine use names its existing current source node.
        let nodes = candidate_ordinals(
            native_cells.as_ref().map(|cells| cells.nodes.as_slice()),
            || self.node_count(),
        );
        for node in nodes {
            #[cfg(test)]
            ProjectionWork::record(|work| &mut work.candidates);
            if !selection.node_selected(node) {
                continue;
            }
            if !matches!(self.source_catalog().domain, TopologyDomain::Cartesian)
                && self
                    .incident_darts(node as u32)
                    .any(|dart| selection.span_selected((dart / 2) as usize))
                && !native_banked_root
                && !matches!(
                    root_location.as_ref(),
                    Some(super::super::source_placement::RootLocation::ChartCircle { .. })
                )
                && match address {
                    OriginalGeometryLocation::NativeSpan { .. }
                    | OriginalGeometryLocation::CoordinateCircleWall { .. } => false,
                    OriginalGeometryLocation::Root { root, parameter } => {
                        !parameter.is_zero()
                            && !parameter.is_one()
                            && !matches!(
                                original.catalog().source_root(*root),
                                Some(RootSourceData::Point(_))
                            )
                    },
                }
            {
                // Span correspondence already processes these genuine endpoints.
                // Chart-circle native junctions instead use the node matcher,
                // without becoming numerical endpoint samples.
                // Point roots have no interior curve clock: every parameter
                // spelling still requires their genuine node correspondence.
                // An unrelated angular node's unrecorded inverse is not debt for
                // the requested immutable recipe.
                continue;
            }
            let interior_root = matches!(address, OriginalGeometryLocation::Root { parameter, .. }
                if !parameter.is_zero() && !parameter.is_one());
            if !(node_candidate(self, node as u32, address)?
                || interior_root && root_location.is_some())
            {
                continue;
            }
            let (matched, state) = if interior_root && let Some(location) = &root_location {
                location.match_node(self, node as u32)?
            } else if let (
                OriginalSource::Spherical(native),
                OriginalGeometryLocation::NativeSpan { span, parameter },
            ) = (original, address)
            {
                match_spherical_native_node(self, node as u32, native, *span, parameter)?
            } else {
                let mut matched = false;
                let state = self.visit_node_originals(original, node as u32, &mut |location| {
                    matched |= same_location(self, address, &location)?;
                    Ok(())
                })?;
                (matched, state)
            };
            if matched {
                visit(ProjectedSourceLocation::Node { node: node as u32 })?;
            }
            complete &= matches!(state, OriginalSampleProjection::Complete);
        }
        Ok(if complete {
            OriginalSampleProjection::Complete
        } else {
            OriginalSampleProjection::Unresolved
        })
    }
}

/// Match a requested spherical recipe without reconstructing other endpoint aliases.
fn match_spherical_native_node(
    source: &impl RegionSource,
    node: u32,
    original: &RetainedSphericalSource,
    span: usize,
    parameter: &ExactRational,
) -> Result<(bool, OriginalSampleProjection)> {
    let mut matched = false;
    let state = source.visit_spherical_node_stations(node, original, |station| {
        if station.span() == span {
            matched |= original.station_against(&station, parameter)?.is_eq();
        }
        Ok(())
    })?;
    Ok((matched, state))
}

fn even_dart(span: usize) -> Result<u32> {
    u32::try_from(span.checked_mul(2).ok_or(ResourceError::SizeOverflow)?)
        .map_err(|_| ResourceError::SizeOverflow.into())
}

/// Retain each directed input occurrence before any endpoint aliases are combined.
fn reverse_interval_use(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    sampling: SpanSampling,
    limits: [&SourceSampleParameter; 2],
    points: impl FnOnce() -> Result<[Position; 2]>,
    mut visit: impl FnMut([OriginalGeometryLocation; 2]) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    if same_native_drawing(source, original) && matches!(sampling, SpanSampling::Native) {
        let parameters = [
            native_recipe_parameter(dart, limits[0])?,
            native_recipe_parameter(dart, limits[1])?,
        ];
        visit(
            parameters.map(|parameter| OriginalGeometryLocation::NativeSpan {
                span: (dart / 2) as usize,
                parameter,
            }),
        )?;
        return Ok(OriginalSampleProjection::Complete);
    }
    let points = if limits.iter().any(|parameter| parameter.event().is_none()) {
        Some(points()?)
    } else {
        None
    };
    source.visit_original_native_intervals(dart, |interval| {
        let span = interval.span();
        let read = |end: NativeIntervalEnd| -> Result<ExactRational> {
            let Some(last) = end.select(limits).event() else {
                return project_original_native(
                    original,
                    span,
                    end.select(
                        points
                            .as_ref()
                            .expect("numerical recipes retained their actual inputs")
                            .each_ref(),
                    ),
                );
            };
            // The original directed interval owns its clock at an Event.
            // Moving that point never reparameterizes the interior or imports
            // another incident span.
            Ok(NativeIntervalEnd::from_last(last)
                .select(interval.directed())
                .clone())
        };
        let parameters = [
            read(NativeIntervalEnd::First)?,
            read(NativeIntervalEnd::Last)?,
        ];
        visit(parameters.map(|parameter| OriginalGeometryLocation::NativeSpan { span, parameter }))
    })
}

/// Read this unchanged native primitive's clock without changing an Event recipe.
fn native_recipe_parameter(dart: u32, parameter: &SourceSampleParameter) -> Result<ExactRational> {
    let value = match parameter.event() {
        Some(false) => ExactRational::zero(),
        Some(true) => ExactRational::one(),
        None => parameter.parameter().clone(),
    };
    if dart & 1 == 0 {
        Ok(value)
    } else {
        ExactRational::one().try_subtract(&value)
    }
}

/// Existing original-native inverse, distinct from every original Root clock.
fn project_original_native(
    original: &OriginalSource,
    span: usize,
    point: &Position,
) -> Result<ExactRational> {
    let dart = even_dart(span)?;
    match original {
        OriginalSource::Planar(source) => source.project_native_exact(dart, point),
        OriginalSource::Chart(source) => {
            // This input was already read from the actual sampler occurrence.
            // Only on a proved ordinary meridian is its exact latitude an
            // affine original-native clock; rounding the point first can
            // erase a real fragment immediately beside a window limit.
            let circle = super::SourceCircle::Meridian(point[0].clone());
            if source.native_circle_inputs(span, &circle)? {
                let a = ExactRational::from_f64(source.sample_native(dart, 0.0)?.y);
                let b = ExactRational::from_f64(source.sample_native(dart, 1.0)?.y);
                let parameter = point[1]
                    .try_subtract(&a)?
                    .try_quotient(&b.try_subtract(&a)?)?;
                if !parameter.try_cmp(&ExactRational::zero())?.is_lt()
                    && !parameter.try_cmp(&ExactRational::one())?.is_gt()
                {
                    return Ok(parameter);
                }
            }
            source.project_native_exact(dart, point)
        },
        OriginalSource::Spherical(source) => source.project_native_exact(dart, point),
    }
}

fn reverse_use(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    sampling: SpanSampling,
    parameter: &SourceSampleParameter,
    point: impl FnOnce() -> Result<Position>,
    visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    if matches!(sampling, SpanSampling::Guard) {
        return Ok(OriginalSampleProjection::Complete);
    }
    if same_native_drawing(source, original) && matches!(sampling, SpanSampling::Native) {
        let parameter = native_recipe_parameter(dart, parameter)?;
        visit(OriginalGeometryLocation::NativeSpan {
            span: (dart / 2) as usize,
            parameter,
        })?;
        return Ok(OriginalSampleProjection::Complete);
    }
    let point = point()?;
    if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
        let meridian = if let (OriginalSource::Spherical(sphere), SpanSampling::Original(root)) =
            (original, sampling)
            && let Some(super::SourceCircle::Meridian(longitude)) =
                super::SourceCircle::for_root(source.source_catalog(), root)?
            && longitude == point[0]
        {
            Some(sphere)
        } else {
            None
        };
        let state = source.visit_original_native_intervals(dart, |interval| {
            let span = interval.span();
            // A sample of the authored meridian already supplies its exact
            // angular position. A ray inverse would instead nominate a nearby
            // station and feed a new original request back into synchronization.
            if let Some(sphere) = meridian
                && let Some(station) =
                    super::super::source_placement::original_coordinate_circle_wall(
                        sphere, span, &point,
                    )?
                && matches!(
                    interval.position_of_station(sphere, &station)?,
                    NativeIntervalPosition::Interior
                )
            {
                return visit(OriginalGeometryLocation::CoordinateCircleWall {
                    span,
                    coordinates: Box::new(point.clone()),
                });
            }
            let parameter = project_original_native(original, span, &point)?;
            visit(OriginalGeometryLocation::NativeSpan { span, parameter })
        })?;
        for (root, _) in source.source_ranges(dart)? {
            let parameter = match sampling {
                SpanSampling::Original(selected) if root == selected => {
                    parameter.parameter().clone()
                },
                SpanSampling::Original(_) | SpanSampling::Native | SpanSampling::Guard => {
                    super::super::source_placement::project(
                        source,
                        dart,
                        SpanSampling::Original(root),
                        &point,
                    )?
                },
            };
            visit(OriginalGeometryLocation::Root { root, parameter })?;
        }
        return Ok(state);
    }
    let mut complete = true;
    source.visit_original_carriers(dart, |span| {
        let ends = original_native_ends(original, span)?;
        if let Some(parameter) = on_straight(&ends, &point)? {
            visit(OriginalGeometryLocation::NativeSpan { span, parameter })?;
        } else {
            complete = false;
        }
        Ok(())
    })?;
    for (root, _) in source.source_ranges(dart)? {
        let Some(ends) = planar_root_ends(source, root) else {
            complete = false;
            continue;
        };
        if let Some(parameter) = on_straight(&ends, &point)? {
            visit(OriginalGeometryLocation::Root { root, parameter })?;
        } else {
            complete = false;
        }
    }
    Ok(if complete {
        OriginalSampleProjection::Complete
    } else {
        OriginalSampleProjection::Unresolved
    })
}

/// Test existing carrier ancestry before asking for endpoint inverse information.
///
/// Unavailable endpoint correspondence on an unrelated carrier is not debt for
/// this immutable-original request.
fn carrier_candidate(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    address: &OriginalGeometryLocation,
) -> Result<bool> {
    let mut candidate = false;
    match address {
        OriginalGeometryLocation::NativeSpan { span, .. }
        | OriginalGeometryLocation::CoordinateCircleWall { span, .. } => {
            source.visit_original_carriers(dart, |original| {
                candidate |= original == *span;
                Ok(())
            })?;
        },
        OriginalGeometryLocation::Root { root, .. } => {
            if let OriginalSource::Spherical(original) = original {
                source.visit_original_carriers(dart, |span| {
                    let dart = u32::try_from(span)
                        .map_err(|_| ResourceError::SizeOverflow)?
                        .checked_mul(2)
                        .ok_or(ResourceError::SizeOverflow)?;
                    candidate |= original
                        .span_bindings(dart)
                        .any(|(binding, _)| binding.root() == *root);
                    Ok(())
                })?;
            } else {
                candidate = source
                    .source_ranges(dart)?
                    .iter()
                    .any(|(original, _)| original == root);
            }
        },
    }
    Ok(candidate)
}

fn forward_use(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    span: usize,
    nodes: [u32; 2],
    address: &OriginalGeometryLocation,
    sampling: SpanSampling,
    actual_ends: Option<&BankUse<'_>>,
    root_location: Option<&super::super::source_placement::RootLocation<'_>>,
    visit: &mut dyn FnMut(ProjectedSourceLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    if !carrier_candidate(source, original, dart, address)?
        || matches!(sampling, SpanSampling::Guard)
    {
        return Ok(OriginalSampleProjection::Complete);
    }
    if same_native_drawing(source, original)
        && let OriginalGeometryLocation::NativeSpan { parameter, .. } = address
        && matches!(sampling, SpanSampling::Native)
    {
        if parameter.is_zero() || parameter.is_one() {
            visit(ProjectedSourceLocation::Node {
                node: NativeIntervalEnd::from_last(parameter.is_one()).select(nodes),
            })?;
        } else {
            visit(ProjectedSourceLocation::Span {
                span,
                sampling,
                parameter: SourceSampleParameter::numerical(parameter.clone()),
            })?;
        }
        return Ok(OriginalSampleProjection::Complete);
    }
    if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
        return forward_angular(
            source,
            original,
            dart,
            span,
            nodes,
            address,
            sampling,
            actual_ends,
            root_location,
            visit,
        );
    }
    let point = original_point_near_span(source, dart, source.original_geometry(address)?)?;
    let ends = [
        source.sample_native_fraction(dart, &ExactRational::zero())?,
        source.sample_native_fraction(dart, &ExactRational::one())?,
    ];
    let Some(native_parameter) = on_straight(&ends, &point)? else {
        return Ok(OriginalSampleProjection::Complete);
    };
    let actual_ends = actual_ends.map_or(&ends, |ends| &ends.positions);
    let event = if point == actual_ends[0] {
        Some(false)
    } else if point == actual_ends[1] {
        Some(true)
    } else {
        None
    };
    if event.is_none()
        && ((native_parameter.is_zero() && actual_ends[0] != point)
            || (native_parameter.is_one() && actual_ends[1] != point))
    {
        // This logical boundary is a one-sided approach, not the original's
        // actual native tie. Its original point lives on the independently
        // assigned bank, rather than being forced onto both limits.
        return Ok(OriginalSampleProjection::Complete);
    }
    let parameter = match sampling {
        SpanSampling::Native => match event {
            Some(false) => ExactRational::zero(),
            Some(true) => ExactRational::one(),
            None => native_parameter,
        },
        SpanSampling::Original(root) => {
            let Some(root) = planar_root_ends(source, root) else {
                return Ok(OriginalSampleProjection::Unresolved);
            };
            let Some(parameter) = on_straight(&root, &point)? else {
                return Ok(OriginalSampleProjection::Unresolved);
            };
            parameter
        },
        SpanSampling::Guard => unreachable!("guards were excluded above"),
    };
    if event.is_some() {
        // The node pass visits this actual node once, independently of how
        // many incident spans supplied the same endpoint correspondence.
        return Ok(OriginalSampleProjection::Complete);
    }
    visit(ProjectedSourceLocation::Span {
        span,
        sampling,
        parameter: SourceSampleParameter::numerical(parameter),
    })?;
    Ok(OriginalSampleProjection::Complete)
}

/// Transport current angular membership/order without replacing its evaluator.
fn forward_angular(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    span: usize,
    nodes: [u32; 2],
    address: &OriginalGeometryLocation,
    sampling: SpanSampling,
    actual_ends: Option<&BankUse<'_>>,
    root_location: Option<&super::super::source_placement::RootLocation<'_>>,
    visit: &mut dyn FnMut(ProjectedSourceLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    use super::super::source_placement::PlacementProjection;

    if let Some(endpoints) = actual_ends {
        for endpoint in endpoints.originals.iter().flatten() {
            if !super::super::source_location::compare_original(endpoint, address)?.is_eq() {
                continue;
            }
            // The canonical node pass supplies this authentic source endpoint
            // and reuses its already observed ALL-use port.
            return Ok(OriginalSampleProjection::Complete);
        }
    }
    if let Some(location @ super::super::source_placement::RootLocation::ChartCircle { .. }) =
        root_location
    {
        let local_nodes = source.span_nodes((dart / 2) as usize);
        for node in local_nodes {
            if location.match_node(source, node)?.0 {
                // The canonical node pass enrolls every genuine current port.
                return Ok(OriginalSampleProjection::Complete);
            }
        }
    }
    if matches!(source.source_catalog().domain, TopologyDomain::Chart(_))
        && let (SpanSampling::Original(current), OriginalGeometryLocation::Root { root, parameter }) =
            (sampling, address)
        && current == *root
        && super::super::source_placement::whole_root_direction(source, dart, *root)?.is_some()
    {
        if !parameter.is_zero() && !parameter.is_one() {
            visit(ProjectedSourceLocation::Span {
                span,
                sampling,
                parameter: SourceSampleParameter::numerical(parameter.clone()),
            })?;
        }
        return Ok(OriginalSampleProjection::Complete);
    }
    if let OriginalGeometryLocation::NativeSpan {
        span: original_span,
        parameter,
    } = address
    {
        let mut endpoint = false;
        let mut interior = false;
        let state = source.visit_original_native_intervals(dart, |interval| {
            if interval.span() != *original_span {
                return Ok(());
            }
            match interval.position(parameter)? {
                NativeIntervalPosition::End(_) if actual_ends.is_some() => {
                    // A one-sided Event is not the continuous sampler's logical
                    // boundary tie. Its actual geometry recipes were checked
                    // above; no rounded XY equality can enroll the other bank.
                    Ok(())
                },
                NativeIntervalPosition::End(end) => {
                    endpoint = true;
                    visit(ProjectedSourceLocation::Node {
                        node: end.select(nodes),
                    })
                },
                NativeIntervalPosition::Interior if matches!(sampling, SpanSampling::Native) => {
                    let parameter = interval
                        .parameter(parameter)?
                        .expect("an interior station has a sampler fraction");
                    visit(ProjectedSourceLocation::Span {
                        span,
                        sampling,
                        parameter: SourceSampleParameter::numerical(parameter),
                    })
                },
                NativeIntervalPosition::Interior => {
                    interior = true;
                    Ok(())
                },
                NativeIntervalPosition::Collapsed | NativeIntervalPosition::Outside => Ok(()),
            }
        })?;
        if endpoint || matches!(sampling, SpanSampling::Native) {
            return Ok(state);
        }
        if let (OriginalSource::Spherical(original_source), SpanSampling::Original(root)) =
            (original, sampling)
            && let Some(bank) = actual_ends
            && let Some(circle @ super::SourceCircle::Meridian(_)) =
                super::SourceCircle::for_root(source.source_catalog(), root)?
            && original_source.native_circle_inputs(*original_span, &circle)?
        {
            if !matches!(state, OriginalSampleProjection::Complete) {
                return Ok(OriginalSampleProjection::Unresolved);
            }
            if !interior {
                // The native ancestry, not the decoded coordinate, decides
                // membership. The node pass owns literal endpoint observations.
                return Ok(OriginalSampleProjection::Complete);
            }
            // Membership identifies the current use, not its working clock.
            // Sample the immutable ray independently; its original address
            // remains the authority for incidence and field lookup.
            let point = original_source.original_geometry(address)?;
            let Some(parameter) = (bank.replay_meridian)(root, &point)? else {
                return Ok(OriginalSampleProjection::Unresolved);
            };
            visit(ProjectedSourceLocation::Span {
                span,
                sampling,
                parameter,
            })?;
            return Ok(OriginalSampleProjection::Complete);
        }
    }
    if let OriginalGeometryLocation::Root { root, parameter } = address
        && (parameter.is_zero() || parameter.is_one())
    {
        for node in nodes {
            if NativeIntervalEnd::from_last(parameter.is_one())
                .select(source.original_endpoints(node, *root)?)
            {
                // The genuine-node pass supplies actual endpoint ancestry; no
                // numerical equality or Working key manufactures an Event.
                return Ok(OriginalSampleProjection::Complete);
            }
        }
        if native_intervals_exclude_root_endpoint(
            source,
            original,
            dart,
            *root,
            parameter.is_one(),
        )? {
            return Ok(OriginalSampleProjection::Complete);
        }
    }
    match super::super::source_placement::place(source, dart, sampling, address, root_location)? {
        PlacementProjection::Placed(parameter) => {
            visit(ProjectedSourceLocation::Span {
                span,
                sampling,
                parameter,
            })?;
            Ok(OriginalSampleProjection::Complete)
        },
        PlacementProjection::Excluded => Ok(OriginalSampleProjection::Complete),
        PlacementProjection::Unresolved => Ok(OriginalSampleProjection::Unresolved),
    }
}

/// Exclude a Root endpoint through complete immutable native-atom ancestry.
///
/// Original endpoint records are vertices of their immutable native construction,
/// not interior stations of another native atom carrying the same Root. A current
/// use of that other atom therefore needs no angular Root inverse to exclude the
/// endpoint. Missing ancestry or a surviving native endpoint fraction supplies no
/// exclusion; genuine current Events remain with the node correspondence owner.
fn native_intervals_exclude_root_endpoint(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    root: RootId,
    end: bool,
) -> Result<bool> {
    let mut possible = false;
    let state = source.visit_original_native_intervals(dart, |interval| {
        let nodes = match original {
            OriginalSource::Planar(source) => source.span_nodes(interval.span()),
            OriginalSource::Chart(source) => source.span_nodes(interval.span()),
            OriginalSource::Spherical(source) => source.span_nodes(interval.span()),
        };
        for (side, node) in nodes.into_iter().enumerate() {
            let retained = match original {
                OriginalSource::Planar(source) => source.original_endpoints(node, root)?,
                OriginalSource::Chart(source) => source.original_endpoints(node, root)?,
                OriginalSource::Spherical(source) => source.original_endpoints(node, root)?,
            };
            if !NativeIntervalEnd::from_last(end).select(retained) {
                continue;
            }
            let parameter = if side == 0 {
                ExactRational::zero()
            } else {
                ExactRational::one()
            };
            possible |= interval.contains(&parameter)?;
        }
        Ok(())
    })?;
    Ok(matches!(state, OriginalSampleProjection::Complete) && !possible)
}

fn same_location(
    source: &impl RegionSource,
    wanted: &OriginalGeometryLocation,
    actual: &OriginalGeometryLocation,
) -> Result<bool> {
    Ok(
        super::super::source_location::compare_original(wanted, actual)?.is_eq()
            || matches!((wanted, actual),
            (OriginalGeometryLocation::Root { root: a, .. },
             OriginalGeometryLocation::Root { root: b, .. })
            if a == b && matches!(source.source_catalog().source_root(*a), Some(RootSourceData::Point(_)))),
    )
}

/// Root identities nominate incidence; no field parameter supplies geometry.
fn node_candidate(
    source: &impl RegionSource,
    node: u32,
    address: &OriginalGeometryLocation,
) -> Result<bool> {
    if let OriginalGeometryLocation::NativeSpan { span, .. } = address {
        let mut candidate = false;
        source.visit_node_original_carriers(node, |ancestor| {
            candidate |= ancestor == *span;
            Ok(())
        })?;
        return Ok(candidate);
    }
    let OriginalGeometryLocation::Root { root, parameter } = address else {
        unreachable!("native ancestry returned above");
    };
    if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian)
        && (parameter.is_zero() || parameter.is_one())
    {
        let endpoints = source.original_endpoints(node, *root)?;
        return Ok(
            if matches!(
                source.source_catalog().source_root(*root),
                Some(RootSourceData::Point(_))
            ) {
                endpoints.into_iter().any(|endpoint| endpoint)
            } else {
                NativeIntervalEnd::from_last(parameter.is_one()).select(endpoints)
            },
        );
    }
    Ok(source
        .request_nodes(&[node], crate::geometry::CoordinateAxes::XY)?
        .into_iter()
        .flat_map(|row| row.requests)
        .any(|request| request.root() == *root))
}

fn native_node_originals(
    source: &impl RegionSource,
    original: &OriginalSource,
    node: u32,
    visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    let native = same_native_drawing(source, original);
    let mut complete = true;
    let point = source.site_sampler(node).sample_exact_xy()?;
    let angular = !matches!(source.source_catalog().domain, TopologyDomain::Cartesian);
    if angular {
        let rational = matches!(
            source.visit_node_native_parameters(node, |span, parameter| {
                visit(OriginalGeometryLocation::NativeSpan { span, parameter })
            })?,
            OriginalSampleProjection::Complete
        );
        if !rational {
            let mut all_station_recipes = true;
            let mut any_station = false;
            if let OriginalSource::Spherical(sphere) = original {
                let state = source.visit_spherical_node_stations(node, sphere, |station| {
                    any_station = true;
                    let span = station.span();
                    // The point proposes a literal spelling only. Original
                    // station equality, not replay or its working XY, proves it.
                    let candidate =
                        super::super::source_placement::original_coordinate_circle_wall(
                            sphere, span, &point,
                        )?;
                    if let Some(wall) = candidate
                        && sphere.compare_stations(&station, &wall)?.is_eq()
                    {
                        visit(OriginalGeometryLocation::CoordinateCircleWall {
                            span,
                            coordinates: Box::new(point.clone()),
                        })?;
                    } else {
                        all_station_recipes = false;
                    }
                    Ok(())
                })?;
                complete &= any_station
                    && all_station_recipes
                    && matches!(state, OriginalSampleProjection::Complete);
            } else {
                complete = false;
            }
        }
    }
    source.visit_node_original_carriers(node, |span| {
        if angular {
            // The actual geometric node loan above owns these parameters.
        } else if native {
            let ends = source.span_nodes(span);
            for (end, endpoint) in ends.into_iter().enumerate() {
                if endpoint == node {
                    visit(OriginalGeometryLocation::NativeSpan {
                        span,
                        parameter: if end == 0 {
                            ExactRational::zero()
                        } else {
                            ExactRational::one()
                        },
                    })?;
                }
            }
        } else if matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
            if let Some(parameter) = on_straight(&original_native_ends(original, span)?, &point)? {
                visit(OriginalGeometryLocation::NativeSpan { span, parameter })?;
            } else {
                complete = false;
            }
        }
        Ok(())
    })?;
    let mut roots = source
        .request_nodes(&[node], crate::geometry::CoordinateAxes::XY)?
        .into_iter()
        .flat_map(|row| row.requests.into_iter().map(|request| request.root()))
        .collect::<Vec<_>>();
    roots.sort_unstable();
    roots.dedup();
    for root in roots {
        if matches!(
            source.source_catalog().source_root(root),
            Some(RootSourceData::Point(_))
        ) {
            // Root IDs nominate only. Actual native input-image ancestry
            // establishes the point; a field binding alone grants no identity.
            if source
                .original_endpoints(node, root)?
                .into_iter()
                .any(|retained| retained)
            {
                visit(OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::zero(),
                })?;
            } else {
                complete = false;
            }
            continue;
        }
        let endpoints = source.original_endpoints(node, root)?;
        if endpoints.into_iter().any(|endpoint| endpoint) {
            for (end, retained) in endpoints.into_iter().enumerate() {
                if retained {
                    visit(OriginalGeometryLocation::Root {
                        root,
                        parameter: if end == 0 {
                            ExactRational::zero()
                        } else {
                            ExactRational::one()
                        },
                    })?;
                }
            }
        } else if let Some(ends) = planar_root_ends(source, root) {
            if let Some(parameter) = on_straight(&ends, &point)? {
                visit(OriginalGeometryLocation::Root { root, parameter })?;
            } else {
                complete = false;
            }
        } else if !angular {
            complete = false;
        }
        // Unrecorded angular Root inverses are not actual retained recipes.
        // Genuine endpoint/point identities remain above; field eligibility
        // continues to use its original catalogue and resolver.
    }
    Ok(if complete {
        OriginalSampleProjection::Complete
    } else {
        OriginalSampleProjection::Unresolved
    })
}

/// Resolve Chart root geometry at an exact window-issued node.
/// The parent supplies the contributor set. The retained root lift, not the
/// opened longitude spelling or a field range, determines the root parameter.
fn chart_window_node_roots(
    source: &impl RegionSource,
    dart: u32,
    point: &Position,
    visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    let mut complete = true;
    for (root, _) in source.source_ranges(dart)? {
        use crate::geographic::retained_exact::edges::{
            retained_edge_displacement, retained_source_parameter_exact,
        };

        let Some(data @ RootSourceData::ChartEdge { frame, points, .. }) =
            source.source_catalog().source_root(root)
        else {
            complete = false;
            continue;
        };
        let curve =
            crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(data, None)?;
        let edge = curve
            .chart_edge()
            .expect("the original root is Chart")
            .retained_displacement();
        // Original SourceCatalog edges use a shortest lift, so a distinct
        // nonpolar position can name at most one parameter. Collapsed source
        // points and pole aliases cannot identify a station by XY alone.
        let displacement = retained_edge_displacement(edge, frame.longitude())?;
        if point[1] == ExactRational::from_f64(frame.pole())
            || point[1] == ExactRational::from_f64(-frame.pole())
            || (ExactRational::from_f64(points[0].y) == ExactRational::from_f64(points[1].y)
                && displacement.is_zero())
        {
            complete = false;
            continue;
        }
        if let Some(parameter) =
            retained_source_parameter_exact(*frame, edge, points.map(|point| point.y), point)?
        {
            visit(OriginalGeometryLocation::Root { root, parameter })?;
        } else {
            complete = false;
        }
    }
    Ok(if complete {
        OriginalSampleProjection::Complete
    } else {
        OriginalSampleProjection::Unresolved
    })
}

/// Recover a residual point from its producer's named carrier, not a nearby XY.
fn carrier_node_originals(
    source: &impl RegionSource,
    original: &OriginalSource,
    dart: u32,
    point: &Position,
    visit: &mut dyn FnMut(OriginalGeometryLocation) -> Result<()>,
) -> Result<OriginalSampleProjection> {
    if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
        return Ok(OriginalSampleProjection::Unresolved);
    }
    let mut complete = true;
    source.visit_original_carriers(dart, |span| {
        if let Some(parameter) = on_straight(&original_native_ends(original, span)?, point)? {
            visit(OriginalGeometryLocation::NativeSpan { span, parameter })?;
        } else {
            complete = false;
        }
        Ok(())
    })?;
    for (root, _) in source.source_ranges(dart)? {
        if let Some(ends) = planar_root_ends(source, root)
            && let Some(parameter) = on_straight(&ends, point)?
        {
            visit(OriginalGeometryLocation::Root { root, parameter })?;
        } else {
            complete = false;
        }
    }
    Ok(if complete {
        OriginalSampleProjection::Complete
    } else {
        OriginalSampleProjection::Unresolved
    })
}

fn original_native_ends(original: &OriginalSource, span: usize) -> Result<[Position; 2]> {
    let dart = even_dart(span)?;
    let at = |parameter| match original {
        OriginalSource::Planar(source) => source.sample_native_fraction(dart, parameter),
        OriginalSource::Chart(source) => source.sample_native_fraction(dart, parameter),
        OriginalSource::Spherical(source) => source.sample_native_fraction(dart, parameter),
    };
    Ok([at(&ExactRational::zero())?, at(&ExactRational::one())?])
}

fn planar_root_ends(source: &impl RegionSource, root: RootId) -> Option<[Position; 2]> {
    let RootSourceData::PlanarEdge(points) = source.source_catalog().source_root(root)? else {
        return None;
    };
    Some(points.map(|point| [point.x, point.y].map(ExactRational::from_f64)))
}

fn on_straight(ends: &[Position; 2], point: &Position) -> Result<Option<ExactRational>> {
    let parameter = project_rational_segment(ends, point)?;
    let reconstructed = interpolate_rational_segment(ends, &parameter)?;
    Ok((reconstructed == *point).then_some(parameter))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::super::super::spherical_window::SphericalWindowSource;
    use super::*;
    use crate::geometry::ExpansionBudget;
    use crate::geometry::segments::ordering::try_sort_by;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::source_view::{
        BankAssembly, BankPiece, BankPieceBindings, InterfaceAxis,
    };
    use crate::geometry::topology::SelectedChartCut;

    /// Read an actual node for a directed Event, otherwise sample its own span use.
    fn exact_destination<C: RegionSource>(
        view: &SourceView<C>,
        destination: &ProjectedSourceLocation,
    ) -> Position {
        if let Some(node) = destination.current_node(view) {
            return view.site_sampler(node).sample_exact_xy().unwrap();
        }
        let ProjectedSourceLocation::Span {
            span,
            sampling,
            parameter,
        } = destination
        else {
            unreachable!("a native node always has an actual current address")
        };
        view.parameter_sampler(*span, *sampling, parameter)
            .sample_exact_xy()
            .unwrap()
    }

    fn original(input: &str) -> OriginalSource {
        OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt(input).unwrap()],
            &mut ExpansionBudget::new("to_space", "original geometry correspondence"),
        )
        .unwrap()
    }

    #[test]
    fn unchanged_native_projection_avoids_whole_source_work_as_unrelated_geometry_grows() {
        let mut previous_candidates = 0;
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 1.0;
                format!("(20 {y},21 {y})")
            }));
            let original = original(&format!("MULTILINESTRING({})", lines.join(",")));
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let view = SourceView::Native(std::sync::Arc::clone(source));
            let root = RootId::from_index(0);
            let span = (0..view.span_count())
                .find(|&span| {
                    view.source_ranges(even_dart(span).unwrap())
                        .unwrap()
                        .iter()
                        .any(|(candidate, _)| *candidate == root)
                })
                .unwrap();
            // The Root path exercises the very same source projection's
            // selection and cell-walk counters before interpreting their zero.
            PROJECTION_WORK.set(ProjectionWork::default());
            let mut baseline = Vec::new();
            let state = view
                .visit_original_geometry(
                    &original,
                    &OriginalGeometryLocation::Root {
                        root,
                        parameter: ExactRational::from_f64(0.375),
                    },
                    |_| Some(SpanSampling::Native),
                    |destination| {
                        baseline.push(destination);
                        Ok(())
                    },
                )
                .unwrap();
            assert!(matches!(state, OriginalSampleProjection::Complete));
            assert!(!baseline.is_empty());
            let work = PROJECTION_WORK.get();
            assert!(work.selections > 0);
            assert!(
                work.candidates > previous_candidates,
                "unrelated source cells must exercise the observed baseline walk"
            );
            previous_candidates = work.candidates;

            PROJECTION_WORK.set(ProjectionWork::default());
            for _ in 0..8 {
                for parameter in [
                    ExactRational::zero(),
                    ExactRational::from_f64(0.375),
                    ExactRational::one(),
                ] {
                    let mut destinations = Vec::new();
                    let state = view
                        .visit_original_geometry(
                            &original,
                            &OriginalGeometryLocation::NativeSpan {
                                span,
                                parameter: parameter.clone(),
                            },
                            |_| Some(SpanSampling::Native),
                            |destination| {
                                destinations.push(destination);
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert!(matches!(state, OriginalSampleProjection::Complete));
                    let [destination] = destinations.as_slice() else {
                        panic!("one unchanged native use must retain exactly its own destination")
                    };
                    if parameter.is_zero() || parameter.is_one() {
                        assert_eq!(
                            destination.current_node(&view),
                            Some(view.span_endpoint(span, parameter.is_one()))
                        );
                    } else {
                        let ProjectedSourceLocation::Span {
                            span: actual,
                            sampling,
                            parameter: actual_parameter,
                        } = destination
                        else {
                            panic!("an interior native station cannot acquire node identity")
                        };
                        assert_eq!(*actual, span);
                        assert!(matches!(sampling, SpanSampling::Native));
                        assert_eq!(actual_parameter.parameter(), &parameter);
                        assert!(actual_parameter.event().is_none());
                    }
                }
            }
            let work = PROJECTION_WORK.get();
            assert_eq!(work.selections, 0);
            assert_eq!(work.candidates, 0);
        }
    }

    #[rstest::rstest]
    #[case::native_isolated(false, false, false)]
    #[case::banked_isolated(true, false, false)]
    #[case::native_on_carrier(false, true, false)]
    #[case::banked_on_carrier(true, true, false)]
    #[case::native_collapsed_isolated(false, false, true)]
    #[case::banked_collapsed_isolated(true, false, true)]
    #[case::native_collapsed_on_carrier(false, true, true)]
    #[case::banked_collapsed_on_carrier(true, true, true)]
    fn point_locus_projection_reuses_genuine_occurrences(
        #[case] banked: bool,
        #[case] incident: bool,
        #[case] collapsed: bool,
    ) {
        let mut previous_baseline = 0;
        let mut repeated_work = None;
        for unrelated in [0_u32, 16] {
            let line = if incident {
                "LINESTRING(0 0,8 0)"
            } else {
                "LINESTRING(0 2,8 2)"
            };
            let mut shapes = vec![
                if collapsed {
                    "LINESTRING(3 0,3 0)"
                } else {
                    "POINT(3 0)"
                }
                .to_owned(),
                line.to_owned(),
            ];
            shapes.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 11.0;
                format!("LINESTRING(20 {y},21 {y})")
            }));
            let original = original(&format!("GEOMETRYCOLLECTION({})", shapes.join(",")));
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let root = RootId::from_index(if collapsed {
                0
            } else {
                source.source_catalog().edge_count().try_into().unwrap()
            });
            if collapsed {
                assert!(matches!(
                    source.source_catalog().source_root(root),
                    Some(RootSourceData::PlanarEdge(points))
                        if points[0].to_xy() == points[1].to_xy()
                ));
            } else {
                assert!(matches!(
                    source.source_catalog().source_root(root),
                    Some(RootSourceData::Point(_))
                ));
            }
            let view = if banked {
                SourceView::Banked(
                    DerivedBankView::build(std::sync::Arc::clone(source), |source| {
                        Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                            source,
                            crate::geometry::Bounds::new_raw(-1.0, -1.0, 22.0, 40.0),
                            &source.conversion_selection(),
                            |_, _| Ok(BankPieceBindings::default()),
                        )?]))
                    })
                    .unwrap(),
                )
            } else {
                SourceView::Native(std::sync::Arc::clone(source))
            };
            let project = |preparation: Option<
                &super::super::super::source_location::OriginalGeometryPreparation<
                    '_,
                    SourceView<_>,
                >,
            >,
                           parameter: f64| {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(parameter),
                };
                let mut destinations = Vec::new();
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = match preparation {
                    Some(preparation) => view.visit_original_geometry_prepared(
                        preparation,
                        &address,
                        &mut |_| Some(SpanSampling::Native),
                        None,
                        &mut visit,
                    ),
                    None => view.visit_original_geometry(
                        &original,
                        &address,
                        |_| Some(SpanSampling::Native),
                        visit,
                    ),
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = match destination {
                        ProjectedSourceLocation::Node { node } => {
                            view.site_sampler(node).sample_exact_xy().unwrap()
                        },
                        ProjectedSourceLocation::Span {
                            span,
                            sampling,
                            parameter,
                        } => view
                            .parameter_sampler(span, sampling, &parameter)
                            .sample_exact_xy()
                            .unwrap(),
                    };
                    assert_eq!(point, [ExactRational::from_f64(3.0), ExactRational::zero()]);
                }
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            let first_parameter = if collapsed { 0.0 } else { 0.375 };
            project(None, first_parameter);
            let baseline = PROJECTION_WORK.get();
            assert!(baseline.candidates > previous_baseline);
            assert_eq!(baseline.ancestries, 0);
            assert_eq!(baseline.root_preparations, 0);
            previous_baseline = baseline.candidates;

            let preparation =
                super::super::super::source_location::OriginalGeometryPreparation::new(
                    &view, &original,
                );
            PROJECTION_WORK.set(ProjectionWork::default());
            project(Some(&preparation), first_parameter);
            let prepared = PROJECTION_WORK.get();
            assert!(prepared.candidates > 0);
            assert_eq!(prepared.selections, 1);
            assert_eq!(prepared.ancestries, usize::from(banked && incident));
            assert_eq!(prepared.root_preparations, 1);
            for parameter in if collapsed {
                [0.0, 1.0, 0.0]
            } else {
                [0.0, 0.375, 1.0]
            } {
                let before = PROJECTION_WORK.get().candidates;
                project(Some(&preparation), parameter);
                let work = PROJECTION_WORK.get();
                let visited = work.candidates.strict_sub(before);
                assert!(visited > 0);
                assert!(visited < baseline.candidates);
                assert_eq!(
                    *repeated_work.get_or_insert(visited),
                    visited,
                    "point projection follows its actual occurrences as unrelated geometry grows"
                );
                assert_eq!(work.selections, 1);
                assert_eq!(work.ancestries, usize::from(banked && incident));
                assert_eq!(work.root_preparations, 1);
            }
            if collapsed {
                // Constant XY bounds the candidates, not original clock
                // identity. This interior address cannot borrow either genuine
                // endpoint or the aliased Point roots' parameter equivalence.
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(0.375),
                };
                let mut one_off = 0;
                for phase in [None, Some(&preparation)] {
                    let before = PROJECTION_WORK.get().candidates;
                    let mut destinations = Vec::new();
                    let mut visit = |destination| {
                        destinations.push(destination);
                        Ok(())
                    };
                    let state = match phase {
                        Some(preparation) => view.visit_original_geometry_prepared(
                            preparation,
                            &address,
                            &mut |_| Some(SpanSampling::Native),
                            None,
                            &mut visit,
                        ),
                        None => view.visit_original_geometry(
                            &original,
                            &address,
                            |_| Some(SpanSampling::Native),
                            visit,
                        ),
                    }
                    .unwrap();
                    assert!(matches!(state, OriginalSampleProjection::Complete));
                    assert!(
                        destinations.is_empty(),
                        "constant XY does not promote an interior clock to an original endpoint"
                    );
                    let visited = PROJECTION_WORK.get().candidates.strict_sub(before);
                    assert!(visited > 0);
                    if phase.is_some() {
                        assert!(visited < one_off);
                    } else {
                        one_off = visited;
                    }
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::chart(false, "LINESTRING(0 0,0 0)", 0.0)]
    #[case::spherical(true, "LINESTRING(0 0,0 0)", 0.0)]
    #[case::spherical_pole(true, "LINESTRING(0 90,37 90)", 90.0)]
    #[cfg_attr(miri, ignore = "Miri cannot construct native geographic sources")]
    fn constant_angular_root_projection_reuses_point_locus_candidates(
        #[case] spherical: bool,
        #[case] edge: &str,
        #[case] latitude: f64,
    ) {
        fn measure<C: RegionSource>(
            source: &std::sync::Arc<C>,
            original: &OriginalSource,
            latitude: f64,
        ) -> (ProjectionWork, ProjectionWork, usize) {
            let root = RootId::from_index(0);
            assert!(matches!(
                original.catalog().source_root(root),
                Some(RootSourceData::ChartEdge { .. } | RootSourceData::SphericalEdge { .. })
            ));
            if latitude > 0.0 {
                let data = original.catalog().source_root(root).unwrap();
                let RootSourceData::SphericalEdge { points, .. } = data else {
                    panic!("the polar control uses its actual normal-sphere edge");
                };
                assert_ne!(
                    points[0].to_xy(),
                    points[1].to_xy(),
                    "the original endpoint spellings must remain distinct"
                );
                let sampler =
                    crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                        data, None,
                    )
                    .unwrap();
                assert_eq!(
                    sampler.sample_xy(0.375).unwrap(),
                    crate::geometry::Point::new_raw_xy(0.0, latitude),
                    "the held constant sampler keeps its first original input in the interior"
                );
            }
            assert!(
                super::super::SourceCircle::for_root(original.catalog(), root)
                    .unwrap()
                    .is_none()
            );
            for span in 0..source.span_count() {
                assert!(
                    source
                        .source_intervals(even_dart(span).unwrap())
                        .unwrap()
                        .iter()
                        .all(|(contributor, _)| *contributor != root),
                    "the collapsed root has a point occurrence, without a native carrier"
                );
            }
            let view = SourceView::Native(std::sync::Arc::clone(source));
            let project = |preparation: Option<
                &super::super::super::source_location::OriginalGeometryPreparation<
                    '_,
                    SourceView<std::sync::Arc<C>>,
                >,
            >,
                           parameter: f64| {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(parameter),
                };
                let mut destinations = Vec::new();
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = match preparation {
                    Some(preparation) => view.visit_original_geometry_prepared(
                        preparation,
                        &address,
                        &mut |_| Some(SpanSampling::Native),
                        None,
                        &mut visit,
                    ),
                    None => view.visit_original_geometry(
                        original,
                        &address,
                        |_| Some(SpanSampling::Native),
                        visit,
                    ),
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                if parameter > 0.0 && parameter < 1.0 {
                    assert!(
                        destinations.is_empty(),
                        "constant geometry does not borrow its coincident Point root's clock identity"
                    );
                } else {
                    let [ProjectedSourceLocation::Node { node }] = destinations.as_slice() else {
                        panic!("both original endpoint clocks retain the genuine point occurrence");
                    };
                    assert_eq!(view.site_sampler(*node).sample_exact_xy().unwrap(), [
                        ExactRational::zero(),
                        ExactRational::from_f64(latitude)
                    ]);
                }
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            project(None, 0.0);
            let baseline = PROJECTION_WORK.get();
            assert!(baseline.candidates > 0);
            let preparation =
                super::super::super::source_location::OriginalGeometryPreparation::new(
                    &view, original,
                );
            PROJECTION_WORK.set(ProjectionWork::default());
            project(Some(&preparation), 0.0);
            let prepared = PROJECTION_WORK.get();
            assert!(prepared.candidates > 0);
            assert!(prepared.root_preparations > 0);
            assert_eq!(prepared.selections, 1);
            let mut repeated = None;
            for parameter in [1.0, 0.0, 1.0, 0.375] {
                let before = PROJECTION_WORK.get().candidates;
                project(Some(&preparation), parameter);
                let work = PROJECTION_WORK.get();
                let visited = work.candidates.strict_sub(before);
                assert!(visited > 0);
                assert!(visited < baseline.candidates);
                assert_eq!(*repeated.get_or_insert(visited), visited);
                assert_eq!(work.selections, 1);
                assert_eq!(work.ancestries, prepared.ancestries);
                assert_eq!(work.root_preparations, prepared.root_preparations);
            }
            project(None, 0.375);
            (baseline, prepared, repeated.unwrap())
        }

        let mut previous_baseline = 0;
        let mut previous_preparation = 0;
        let mut repeated_work = None;
        for unrelated in [0_u32, 16] {
            // The coincident genuine Point has its own catalog root. It cannot
            // give the collapsed edge parameter-independent record identity.
            let mut shapes = vec![
                edge.to_owned(),
                format!("POINT(0 {latitude})"),
                "LINESTRING(20 5,21 5)".to_owned(),
            ];
            shapes.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 11.0;
                format!("LINESTRING(20 {y},21 {y})")
            }));
            let frame = crate::geographic::GeographicFrame::crs84();
            let original = OriginalSource::build_rows(
                if spherical {
                    TopologyDomain::Spherical(frame)
                } else {
                    TopologyDomain::Chart(frame)
                },
                &[
                    crate::io::parse_wkt(&format!("GEOMETRYCOLLECTION({})", shapes.join(",")))
                        .unwrap(),
                ],
                &mut ExpansionBudget::new("projection", "constant angular root"),
            )
            .unwrap();
            let (baseline, prepared, repeated) = match &original {
                OriginalSource::Chart(source) => measure(source, &original, latitude),
                OriginalSource::Spherical(source) => measure(source, &original, latitude),
                OriginalSource::Planar(_) => unreachable!(),
            };
            assert!(baseline.candidates > previous_baseline);
            assert!(prepared.candidates > previous_preparation);
            assert_eq!(*repeated_work.get_or_insert(repeated), repeated);
            previous_baseline = baseline.candidates;
            previous_preparation = prepared.candidates;
        }
    }

    #[test]
    fn banked_native_projection_reuses_complete_ancestry_as_unrelated_geometry_grows() {
        let mut previous_root_work = 0;
        let mut previous_one_off_work = 0;
        let mut previous_preparation_work = 0;
        let mut indexed_query_work = None;
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 1.0;
                format!("(20 {y},21 {y})")
            }));
            let original = original(&format!("MULTILINESTRING({})", lines.join(",")));
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let root = RootId::from_index(0);
            let span = (0..source.span_count())
                .find(|&span| {
                    source
                        .source_ranges(even_dart(span).unwrap())
                        .unwrap()
                        .iter()
                        .any(|(candidate, _)| *candidate == root)
                })
                .unwrap();
            let ends = source
                .span_nodes(span)
                .map(|node| source.source_site(node).unwrap());
            let expected = |parameter: f64| {
                [
                    ends[0].x + parameter * (ends[1].x - ends[0].x),
                    ends[0].y + parameter * (ends[1].y - ends[0].y),
                ]
                .map(ExactRational::from_f64)
            };
            let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
                Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(-1.0, -1.0, 22.0, 18.0),
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?]))
            })
            .unwrap();
            let view = SourceView::Banked(derived);
            let project = |preparation: Option<
                &super::super::super::source_location::OriginalGeometryPreparation<
                    '_,
                    SourceView<_>,
                >,
            >,
                           address: &OriginalGeometryLocation,
                           expected: [ExactRational; 2]| {
                let mut destinations = Vec::new();
                let mut sampling = |_| Some(SpanSampling::Native);
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = if let Some(preparation) = preparation {
                    view.visit_original_geometry_prepared(
                        preparation,
                        address,
                        &mut sampling,
                        None,
                        &mut visit,
                    )
                } else {
                    view.visit_original_geometry(&original, address, sampling, visit)
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = exact_destination(&view, &destination);
                    assert_eq!(point, expected);
                }
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            project(
                None,
                &OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(0.375),
                },
                [ExactRational::from_f64(3.0), ExactRational::zero()],
            );
            let baseline = PROJECTION_WORK.get();
            assert!(baseline.candidates > previous_root_work);
            assert_eq!(baseline.ancestries, 0);
            previous_root_work = baseline.candidates;

            PROJECTION_WORK.set(ProjectionWork::default());
            let mut one_off = Vec::new();
            assert!(matches!(
                view.visit_original_geometry(
                    &original,
                    &OriginalGeometryLocation::NativeSpan {
                        span,
                        parameter: ExactRational::from_f64(0.375),
                    },
                    |_| Some(SpanSampling::Native),
                    |destination| {
                        one_off.push(destination);
                        Ok(())
                    },
                )
                .unwrap(),
                OriginalSampleProjection::Complete
            ));
            assert!(!one_off.is_empty());
            let work = PROJECTION_WORK.get();
            assert!(work.candidates > previous_one_off_work);
            assert_eq!(work.ancestries, 0);
            previous_one_off_work = work.candidates;

            let preparation =
                super::super::super::source_location::OriginalGeometryPreparation::new(
                    &view, &original,
                );
            PROJECTION_WORK.set(ProjectionWork::default());
            project(
                Some(&preparation),
                &OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter: ExactRational::from_f64(0.375),
                },
                expected(0.375),
            );
            let first = PROJECTION_WORK.get();
            assert_eq!(first.selections, 1);
            assert_eq!(first.ancestries, 1);
            assert!(first.candidates > previous_preparation_work);
            previous_preparation_work = first.candidates;
            for _ in 0..8 {
                for parameter in [0.0, 0.375, 1.0] {
                    let before = PROJECTION_WORK.get().candidates;
                    project(
                        Some(&preparation),
                        &OriginalGeometryLocation::NativeSpan {
                            span,
                            parameter: ExactRational::from_f64(parameter),
                        },
                        expected(parameter),
                    );
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert_eq!(
                        *indexed_query_work.get_or_insert(visited),
                        visited,
                        "native query work follows actual current uses, not unrelated geometry"
                    );
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 1);
                    assert_eq!(work.root_preparations, 0);
                }
            }
            project(
                Some(&preparation),
                &OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(0.375),
                },
                [ExactRational::from_f64(3.0), ExactRational::zero()],
            );
            for _ in 0..8 {
                for parameter in [0.375, 0.625] {
                    let before = PROJECTION_WORK.get().candidates;
                    project(
                        Some(&preparation),
                        &OriginalGeometryLocation::Root {
                            root,
                            parameter: ExactRational::from_f64(parameter),
                        },
                        [
                            ExactRational::from_f64(8.0 * parameter),
                            ExactRational::zero(),
                        ],
                    );
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert_eq!(
                        *indexed_query_work.get_or_insert(visited),
                        visited,
                        "Cartesian Root queries follow the same actual native occurrences"
                    );
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 1);
                    assert_eq!(work.root_preparations, 1);
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::curve(false, false)]
    #[case::point(true, false)]
    #[case::collapsed(false, true)]
    fn scalar_quotient_projection_reuses_carrier_names_without_clock_authority(
        #[case] point: bool,
        #[case] collapsed: bool,
    ) {
        use super::super::super::quotient::{QuotientSource, SheetEnds};
        use super::super::super::window::WindowSource;

        let mut previous_baseline = [0; 3];
        let mut previous_preparation = 0;
        let mut query_work = [None; 3];
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = line.wrapping_add(1);
                format!("(20 {y},21 {y})")
            }));
            let geometry = format!("MULTILINESTRING({})", lines.join(","));
            let geometry = if point {
                format!("GEOMETRYCOLLECTION({geometry},POINT(3 0))")
            } else if collapsed {
                format!("GEOMETRYCOLLECTION({geometry},LINESTRING(3 0,3 0))")
            } else {
                geometry
            };
            let original = original(&geometry);
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let root = if point {
                RootId::from_index(original.catalog().edge_count().try_into().unwrap())
            } else if collapsed {
                RootId::from_index(
                    original
                        .catalog()
                        .edge_count()
                        .checked_sub(1)
                        .unwrap()
                        .try_into()
                        .unwrap(),
                )
            } else {
                RootId::from_index(0)
            };
            let span = (0..source.span_count())
                .find(|&span| {
                    source
                        .span_roots(span)
                        .any(|candidate| candidate == RootId::from_index(0))
                })
                .unwrap();
            let parameter = ExactRational::from_f64(0.375);
            let expected_native = source
                .sample_native_fraction(even_dart(span).unwrap(), &parameter)
                .unwrap();
            let bounds = crate::geometry::Bounds::new_raw(-180.0, -80.0, 180.0, 80.0);
            let window = WindowSource::fundamental_domain(
                std::sync::Arc::clone(source),
                bounds,
                &source.conversion_selection(),
            )
            .unwrap();
            let quotient =
                QuotientSource::build(window, bounds, [90.0, 80.0], SheetEnds::Caps).unwrap();
            let view = SourceView::Native(quotient);
            let addresses = [
                OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter: parameter.clone(),
                },
                OriginalGeometryLocation::Root { root, parameter },
                OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::zero(),
                },
            ];
            let expected = [
                Some(expected_native),
                (!collapsed).then(|| [ExactRational::from_f64(3.0), ExactRational::zero()]),
                Some([
                    ExactRational::from_f64(if point || collapsed { 3.0 } else { 0.0 }),
                    ExactRational::zero(),
                ]),
            ];
            let project = |phase: Option<
                &super::super::super::source_location::OriginalGeometryPreparation<
                    '_,
                    SourceView<_>,
                >,
            >,
                           address: &OriginalGeometryLocation,
                           expected: Option<&[ExactRational; 2]>| {
                let mut destinations = Vec::new();
                let mut sampling = |_| Some(SpanSampling::Native);
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = match phase {
                    Some(phase) => view.visit_original_geometry_prepared(
                        phase,
                        address,
                        &mut sampling,
                        None,
                        &mut visit,
                    ),
                    None => view.visit_original_geometry(&original, address, sampling, visit),
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                let Some(expected) = expected else {
                    assert!(
                        destinations.is_empty(),
                        "an unknown interval clock cannot turn a constant edge into a Point alias"
                    );
                    return;
                };
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = exact_destination(&view, &destination);
                    assert_eq!(&point, expected);
                }
            };
            for (index, (address, expected)) in addresses.iter().zip(&expected).enumerate() {
                PROJECTION_WORK.set(ProjectionWork::default());
                project(None, address, expected.as_ref());
                let baseline = PROJECTION_WORK.get();
                assert!(baseline.candidates > previous_baseline[index]);
                assert_eq!(baseline.ancestries, 0);
                previous_baseline[index] = baseline.candidates;
            }

            PROJECTION_WORK.set(ProjectionWork::default());
            let phase = super::super::super::source_location::OriginalGeometryPreparation::new(
                &view, &original,
            );
            let native = phase.native_domain().unwrap();
            assert!(
                !native.is_complete(),
                "scalar composition supplies no exact interval law"
            );
            assert!(!native.uses(span).iter().any(|use_| matches!(
                use_,
                super::super::super::source_location::SurvivingNativeUse::Span(_)
            )));
            if !point && !collapsed {
                assert!(
                    native
                        .cartesian_roots()
                        .unwrap()
                        .unwrap()
                        .uses(root)
                        .is_none()
                );
            }
            for (address, expected) in addresses.iter().zip(&expected) {
                project(Some(&phase), address, expected.as_ref());
            }
            let prepared = PROJECTION_WORK.get();
            assert!(prepared.candidates > previous_preparation);
            previous_preparation = prepared.candidates;
            assert_eq!(prepared.selections, 1);
            assert_eq!(prepared.ancestries, 1);
            assert_eq!(prepared.root_preparations, 1);
            for _ in 0..8 {
                for (index, (address, expected)) in addresses.iter().zip(&expected).enumerate() {
                    let before = PROJECTION_WORK.get().candidates;
                    project(Some(&phase), address, expected.as_ref());
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert_eq!(
                        *query_work[index].get_or_insert(visited),
                        visited,
                        "unavailable clocks do not require scanning unrelated named carriers"
                    );
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 1);
                    assert_eq!(work.root_preparations, 1);
                }
            }
        }
    }

    #[test]
    fn isolated_cartesian_point_projection_does_not_revisit_unrelated_unknown_curves() {
        let mut previous_baseline = 0;
        let mut previous_preparation = 0;
        let mut query_work = None;
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,3 1)".to_owned(), "(1 -1,1 2)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = line.wrapping_add(1);
                format!("(20 {y},21 {y})")
            }));
            let original = original(&format!(
                "GEOMETRYCOLLECTION(MULTILINESTRING({}),POINT(8 8))",
                lines.join(",")
            ));
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let root = RootId::from_index(original.catalog().edge_count().try_into().unwrap());
            let witness = crate::geometry::Point::new_raw_xy(0.5, 0.166_666_666_666_666_66);
            let subdivided = super::super::super::planar::PlanarSourceView::pole(
                std::sync::Arc::clone(source),
                witness,
                crate::geographic::GeodeticPole::North,
            )
            .unwrap();
            let view = SourceView::Native(std::sync::Arc::new(subdivided));
            let witness_xy = [witness.x, witness.y].map(ExactRational::from_f64);
            let node = (0..view.node_count())
                .map(|node| u32::try_from(node).unwrap())
                .find(|&node| view.source_exact_site(node).unwrap() == witness_xy)
                .unwrap();
            assert!(matches!(
                view.visit_node_originals(&original, node, &mut |_| Ok(()))
                    .unwrap(),
                OriginalSampleProjection::Unresolved
            ));

            let project = |phase: Option<
                &super::super::super::source_location::OriginalGeometryPreparation<
                    '_,
                    SourceView<_>,
                >,
            >,
                           parameter: f64| {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(parameter),
                };
                let mut destinations = Vec::new();
                let mut sampling = |_| Some(SpanSampling::Native);
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = match phase {
                    Some(phase) => view.visit_original_geometry_prepared(
                        phase,
                        &address,
                        &mut sampling,
                        None,
                        &mut visit,
                    ),
                    None => view.visit_original_geometry(&original, &address, sampling, visit),
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let node = destination.current_node(&view).unwrap();
                    assert_eq!(view.site_sampler(node).sample_exact_xy().unwrap(), [
                        ExactRational::from_f64(8.0),
                        ExactRational::from_f64(8.0)
                    ]);
                }
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            project(None, 0.375);
            let baseline = PROJECTION_WORK.get();
            assert!(baseline.candidates > previous_baseline);
            previous_baseline = baseline.candidates;
            assert_eq!(baseline.ancestries, 0);

            PROJECTION_WORK.set(ProjectionWork::default());
            let phase = super::super::super::source_location::OriginalGeometryPreparation::new(
                &view, &original,
            );
            project(Some(&phase), 0.375);
            let prepared = PROJECTION_WORK.get();
            assert!(prepared.candidates > previous_preparation);
            previous_preparation = prepared.candidates;
            assert_eq!(prepared.selections, 1);
            assert_eq!(
                prepared.ancestries, 0,
                "isolated points need no carrier ancestry"
            );
            assert_eq!(prepared.root_preparations, 1);
            for _ in 0..8 {
                for parameter in [0.0, 0.375, 1.0] {
                    let before = PROJECTION_WORK.get().candidates;
                    project(Some(&phase), parameter);
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert_eq!(
                        *query_work.get_or_insert(visited),
                        visited,
                        "an unrelated unresolved curve does not discard the point candidate family"
                    );
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 0);
                    assert_eq!(work.root_preparations, 1);
                }
            }
        }
    }

    #[test]
    fn prescribed_cartesian_witness_does_not_invent_a_native_interval() {
        let original = original("MULTILINESTRING((0 0,3 1),(1 -1,1 2))");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let zero = [ExactRational::zero(), ExactRational::zero()];
        let span = (0..source.span_count())
            .find(|&span| {
                source
                    .span_nodes(span)
                    .into_iter()
                    .any(|node| source.source_exact_site(node).unwrap() == zero)
                    && source
                        .source_ranges(even_dart(span).unwrap())
                        .unwrap()
                        .iter()
                        .any(|(root, _)| *root == RootId::from_index(0))
            })
            .unwrap();
        let sixth = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(6.0))
            .unwrap();
        let midpoint = source
            .sample_native_fraction(even_dart(span).unwrap(), &ExactRational::from_f64(0.5))
            .unwrap();
        assert_eq!(midpoint, [ExactRational::from_f64(0.5), sixth]);
        let witness = crate::geometry::Point::new_raw_xy(0.5, 0.166_666_666_666_666_66);
        assert_ne!(
            midpoint,
            [witness.x, witness.y].map(ExactRational::from_f64),
            "the admitted binary64 midpoint differs from the exact native carrier"
        );
        let subdivided = super::super::super::planar::PlanarSourceView::pole(
            std::sync::Arc::clone(source),
            witness,
            crate::geographic::GeodeticPole::North,
        )
        .unwrap();
        assert_eq!(subdivided.span_count(), source.span_count() + 1);
        let view = SourceView::Native(std::sync::Arc::new(subdivided));
        let mut unresolved = 0;
        for current in 0..view.span_count() {
            let mut intervals = Vec::new();
            let state = view
                .visit_original_native_intervals(even_dart(current).unwrap(), |interval| {
                    intervals.push(interval);
                    Ok(())
                })
                .unwrap();
            if matches!(state, OriginalSampleProjection::Unresolved) {
                unresolved += 1;
                assert!(intervals.is_empty());
            } else {
                assert_eq!(intervals.len(), 1);
            }
        }
        assert_eq!(
            unresolved, 2,
            "both adjacent witness chords remain unaliased"
        );
        assert!(
            !view
                .original_native_domain(&original)
                .unwrap()
                .is_complete()
        );
    }

    #[test]
    fn prescribed_cartesian_projection_reuses_original_native_intervals() {
        use super::super::super::source_location::OriginalGeometryPreparation;

        let mut previous_baseline = 0;
        let mut repeated_work = None;
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 11.0;
                format!("(20 {y},21 {y})")
            }));
            let original = original(&format!("MULTILINESTRING({})", lines.join(",")));
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let root = RootId::from_index(0);
            let span = (0..source.span_count())
                .find(|&span| {
                    source
                        .source_ranges(even_dart(span).unwrap())
                        .unwrap()
                        .iter()
                        .any(|(candidate, _)| *candidate == root)
                })
                .unwrap();
            let subdivided = super::super::super::planar::PlanarSourceView::pole(
                std::sync::Arc::clone(source),
                crate::geometry::Point::new_raw_xy(3.0, 0.0),
                crate::geographic::GeodeticPole::North,
            )
            .unwrap();
            assert_eq!(subdivided.span_count(), source.span_count() + 1);
            let view = SourceView::Native(std::sync::Arc::new(subdivided));
            let project = |phase: Option<&OriginalGeometryPreparation<'_, SourceView<_>>>,
                           address: &OriginalGeometryLocation,
                           x: f64| {
                let mut destinations = Vec::new();
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = match phase {
                    Some(phase) => view.visit_original_geometry_prepared(
                        phase,
                        address,
                        &mut |_| Some(SpanSampling::Native),
                        None,
                        &mut visit,
                    ),
                    None => view.visit_original_geometry(
                        &original,
                        address,
                        |_| Some(SpanSampling::Native),
                        visit,
                    ),
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = match destination {
                        ProjectedSourceLocation::Node { node } => {
                            view.site_sampler(node).sample_exact_xy().unwrap()
                        },
                        ProjectedSourceLocation::Span {
                            span,
                            sampling,
                            parameter,
                        } => view
                            .parameter_sampler(span, sampling, &parameter)
                            .sample_exact_xy()
                            .unwrap(),
                    };
                    assert_eq!(point, [ExactRational::from_f64(x), ExactRational::zero()]);
                }
            };
            let address = OriginalGeometryLocation::Root {
                root,
                parameter: ExactRational::from_f64(0.375),
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            project(None, &address, 3.0);
            let baseline = PROJECTION_WORK.get().candidates;
            assert!(baseline > previous_baseline);
            previous_baseline = baseline;

            PROJECTION_WORK.set(ProjectionWork::default());
            let phase = OriginalGeometryPreparation::new(&view, &original);
            let domain = phase.native_domain().unwrap();
            assert!(domain.is_complete());
            let mut physical_intervals = Vec::new();
            for use_ in domain.uses(span) {
                let super::super::super::source_location::SurvivingNativeUse::Span(
                    SurvivingNativeSpan {
                        current_span,
                        interval,
                    },
                ) = use_
                else {
                    continue;
                };
                let mut coordinates = interval.directed().map(|parameter| {
                    source
                        .sample_native_fraction(even_dart(span).unwrap(), parameter)
                        .unwrap()[0]
                        .clone()
                });
                if coordinates[0].try_cmp(&coordinates[1]).unwrap().is_gt() {
                    coordinates.reverse();
                }
                physical_intervals.push(coordinates);
                let mut reversed = Vec::new();
                assert!(matches!(
                    view.visit_original_native_intervals(
                        even_dart(*current_span).unwrap() ^ 1,
                        |interval| {
                            reversed.push(interval.directed().map(Clone::clone));
                            Ok(())
                        },
                    )
                    .unwrap(),
                    OriginalSampleProjection::Complete
                ));
                let [first, last] = interval.directed();
                assert_eq!(reversed, [[last.clone(), first.clone()]]);
            }
            try_sort_by(&mut physical_intervals, |a, b| a[0].try_cmp(&b[0])).unwrap();
            assert_eq!(physical_intervals, [
                [ExactRational::zero(), ExactRational::from_f64(3.0)],
                [ExactRational::from_f64(3.0), ExactRational::from_f64(8.0)]
            ]);
            assert_eq!(
                view.original_endpoints(source.node_count().try_into().unwrap(), root)
                    .unwrap(),
                [false; 2],
                "native interval ancestry does not create an original endpoint"
            );
            project(Some(&phase), &address, 3.0);
            for parameter in [0.125, 0.375, 0.625] {
                let x = parameter * 8.0;
                let point = [ExactRational::from_f64(x), ExactRational::zero()];
                let native = source
                    .project_native_exact(even_dart(span).unwrap(), &point)
                    .unwrap();
                for address in [
                    OriginalGeometryLocation::NativeSpan {
                        span,
                        parameter: native,
                    },
                    OriginalGeometryLocation::Root {
                        root,
                        parameter: ExactRational::from_f64(parameter),
                    },
                ] {
                    let before = PROJECTION_WORK.get().candidates;
                    project(Some(&phase), &address, x);
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert!(visited <= baseline);
                    assert_eq!(*repeated_work.get_or_insert(visited), visited);
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 1);
                    assert_eq!(work.root_preparations, 1);
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::oblique("(0 0,8 4)")]
    #[case::meridian("(0 0,0 8)")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn normalized_spherical_root_projection_visits_only_its_current_native_uses(
        #[case] retained: &str,
    ) {
        use super::super::super::source_location::OriginalGeometryPreparation;

        let mut previous_baseline_work = 0;
        let mut repeated_work = [None, None];
        for unrelated in [0_u32, 16] {
            let mut lines = vec![retained.to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 11.0;
                format!("(20 {y},21 {})", y + 0.25)
            }));
            let shape =
                crate::io::parse_wkt(&format!("MULTILINESTRING({})", lines.join(","))).unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
                &[shape],
                &mut crate::geometry::ExpansionBudget::new(
                    "to_space",
                    "spherical Root projection growth control",
                ),
            )
            .unwrap();
            let OriginalSource::Spherical(source) = &original else {
                unreachable!()
            };
            let view = SourceView::Native(std::sync::Arc::clone(source));
            let root = RootId::from_index(0);
            let project = |preparation: Option<&OriginalGeometryPreparation<'_, SourceView<_>>>,
                           parameter: f64| {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(parameter),
                };
                let expected = view.original_geometry(&address).unwrap();
                let mut destinations = Vec::new();
                let mut sampling = |_| Some(SpanSampling::Original(root));
                let mut visit = |destination| {
                    destinations.push(destination);
                    Ok(())
                };
                let state = if let Some(preparation) = preparation {
                    view.visit_original_geometry_prepared(
                        preparation,
                        &address,
                        &mut sampling,
                        None,
                        &mut visit,
                    )
                } else {
                    view.visit_original_geometry(&original, &address, sampling, visit)
                }
                .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = match destination {
                        ProjectedSourceLocation::Node { node } => {
                            view.site_sampler(node).sample_exact_xy().unwrap()
                        },
                        ProjectedSourceLocation::Span {
                            span,
                            sampling,
                            parameter,
                        } => view
                            .parameter_sampler(span, sampling, &parameter)
                            .sample_exact_xy()
                            .unwrap(),
                    };
                    assert_eq!(point, expected);
                }
            };

            PROJECTION_WORK.set(ProjectionWork::default());
            project(None, 0.375);
            let baseline = PROJECTION_WORK.get();
            assert!(baseline.candidates > previous_baseline_work);
            assert_eq!(baseline.selections, 1);
            assert_eq!(baseline.ancestries, 1);
            assert_eq!(baseline.root_preparations, 1);
            previous_baseline_work = baseline.candidates;

            let preparation = OriginalGeometryPreparation::new(&view, &original);
            PROJECTION_WORK.set(ProjectionWork::default());
            project(Some(&preparation), 0.375);
            for _ in 0..8 {
                for (index, parameter) in [0.375, 0.625].into_iter().enumerate() {
                    let before = PROJECTION_WORK.get().candidates;
                    project(Some(&preparation), parameter);
                    let work = PROJECTION_WORK.get();
                    let visited = work.candidates.strict_sub(before);
                    assert!(visited > 0);
                    assert_eq!(
                        *repeated_work[index].get_or_insert(visited),
                        visited,
                        "normalized Root query visits follow its actual native occurrences"
                    );
                    assert_eq!(work.selections, 1);
                    assert_eq!(work.ancestries, 1);
                    assert_eq!(work.root_preparations, 1);
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::native(false, 0.375, 3.0)]
    #[case::banked(true, 0.375, 3.0)]
    #[case::native_start(false, 0.0, 0.0)]
    #[case::banked_start(true, 0.0, 0.0)]
    #[case::native_end(false, 1.0, 8.0)]
    #[case::banked_end(true, 1.0, 8.0)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native Chart construction")]
    fn chart_root_replay_reuses_original_contributors_across_native_banks(
        #[case] banked: bool,
        #[case] parameter: f64,
        #[case] expected_x: f64,
    ) {
        fn exercise<C: RegionSource>(
            view: &SourceView<C>,
            original: &OriginalSource,
            banked: bool,
            contributors: &std::collections::BTreeSet<usize>,
            previous: &mut (usize, usize),
            parameter: f64,
            expected_x: f64,
        ) {
            let selection = view.closed_geometry_selection().unwrap();
            let mut current_spans = 0_usize;
            let mut current_nodes = std::collections::BTreeSet::new();
            assert_eq!(selection.spans.len(), view.span_count());
            for (span, &selected) in selection.spans.iter().enumerate() {
                if !selected {
                    continue;
                }
                let mut related = false;
                assert!(matches!(
                    view.visit_original_native_intervals(even_dart(span).unwrap(), |interval| {
                        related |= contributors.contains(&interval.span());
                        Ok(())
                    })
                    .unwrap(),
                    OriginalSampleProjection::Complete
                ));
                if related {
                    current_spans = current_spans.wrapping_add(1);
                    current_nodes.extend(view.span_nodes(span));
                }
            }
            assert!(current_spans > 0);
            assert!(!current_nodes.is_empty());
            let clock = ExactRational::from_f64(parameter);
            let endpoint = clock.is_zero() || clock.is_one();
            let address = OriginalGeometryLocation::Root {
                root: RootId::from_index(0),
                parameter: clock,
            };
            PROJECTION_WORK.set(ProjectionWork::default());
            let mut baseline = Vec::new();
            assert!(matches!(
                view.visit_original_geometry(
                    original,
                    &address,
                    |_| Some(SpanSampling::Native),
                    |destination| {
                        baseline.push(destination);
                        Ok(())
                    },
                )
                .unwrap(),
                OriginalSampleProjection::Complete
            ));
            assert!(!baseline.is_empty());
            let work = PROJECTION_WORK.get();
            if endpoint {
                assert_eq!(
                    work.chart_candidates, 0,
                    "genuine endpoints need no circle inverse"
                );
            } else {
                assert!(work.chart_candidates > previous.0);
            }
            assert!(work.candidates > previous.1);
            assert_eq!(work.ancestries, 0);
            *previous = (work.chart_candidates, work.candidates);

            let preparation = OriginalGeometryPreparation::new(view, original);
            PROJECTION_WORK.set(ProjectionWork::default());
            for query in 0..9 {
                let before = PROJECTION_WORK.get().chart_candidates;
                let source_before = PROJECTION_WORK.get().candidates;
                let mut destinations = Vec::new();
                assert!(matches!(
                    view.visit_original_geometry_prepared(
                        &preparation,
                        &address,
                        &mut |_| Some(SpanSampling::Native),
                        None,
                        &mut |destination| {
                            destinations.push(destination);
                            Ok(())
                        },
                    )
                    .unwrap(),
                    OriginalSampleProjection::Complete
                ));
                assert!(!destinations.is_empty());
                for destination in destinations {
                    let point = match destination {
                        ProjectedSourceLocation::Node { node } => {
                            view.site_sampler(node).sample_exact_xy().unwrap()
                        },
                        ProjectedSourceLocation::Span {
                            span,
                            sampling,
                            parameter,
                        } => view
                            .parameter_sampler(span, sampling, &parameter)
                            .sample_exact_xy()
                            .unwrap(),
                    };
                    assert_eq!(point, [
                        ExactRational::from_f64(expected_x),
                        ExactRational::zero()
                    ]);
                }
                let work = PROJECTION_WORK.get();
                assert_eq!(work.selections, 1);
                assert_eq!(work.ancestries, usize::from(banked));
                let visited = work.chart_candidates.strict_sub(before);
                if !endpoint || query == 0 {
                    assert!(visited > 0);
                }
                let source_visited = work.candidates.strict_sub(source_before);
                assert!(source_visited > 0);
                if query > 0 {
                    assert_eq!(
                        visited,
                        if endpoint { 0 } else { contributors.len() },
                        "endpoints need no inverse; interior replay visits only this Root's contributors"
                    );
                    assert_eq!(
                        source_visited,
                        current_spans.wrapping_add(current_nodes.len()),
                        "current Chart projection visits only this Root's native cells"
                    );
                }
            }
        }

        use super::super::super::source_location::OriginalGeometryPreparation;

        let mut previous = (0, 0);
        for unrelated in [0_u32, 16] {
            let mut lines = vec!["(0 0,8 0)".to_owned()];
            lines.extend((0..unrelated).map(|line| {
                let y = f64::from(line) + 11.0;
                format!("(20 {y},21 {y})")
            }));
            let original = OriginalSource::build_rows(
                TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
                &[crate::io::parse_wkt(&format!("MULTILINESTRING({})", lines.join(","))).unwrap()],
                &mut crate::geometry::ExpansionBudget::new(
                    "to_space",
                    "Chart original contributor growth control",
                ),
            )
            .unwrap();
            let OriginalSource::Chart(source) = &original else {
                unreachable!()
            };
            let root = RootId::from_index(0);
            // Conditioning can split this Root differently when the input grows.
            // Count its immutable native atoms independently of the prepared
            // lookup; the current opened cells are counted separately below.
            let mut contributing_spans = std::collections::BTreeSet::new();
            for span in 0..source.span_count() {
                if source
                    .source_intervals(even_dart(span).unwrap())
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
                {
                    contributing_spans.insert(span);
                }
            }
            assert!(!contributing_spans.is_empty());
            if unrelated != 0 {
                assert!(
                    contributing_spans.len() < source.span_count(),
                    "the growth control includes native atoms outside this Root"
                );
            }
            if banked {
                // Native Q cells are a closed quotient, not a planar window
                // embedding. Open their actual chart before the bank restriction.
                let chart =
                    SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap();
                let derived = DerivedBankView::build(chart, |source| {
                    Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                        source,
                        crate::geometry::Bounds::new_raw(-1.0, -1.0, 22.0, 40.0),
                        &source.geometry_selection()?,
                        |_, _| Ok(BankPieceBindings::default()),
                    )?]))
                })
                .unwrap();
                exercise(
                    &SourceView::Banked(derived),
                    &original,
                    true,
                    &contributing_spans,
                    &mut previous,
                    parameter,
                    expected_x,
                );
            } else {
                exercise(
                    &SourceView::Native(std::sync::Arc::clone(source)),
                    &original,
                    false,
                    &contributing_spans,
                    &mut previous,
                    parameter,
                    expected_x,
                );
            }
        }
    }

    #[test]
    fn current_native_domain_retains_disjoint_intervals_and_a_singleton() {
        use crate::geometry::space_conversion::regions::source_location::SurvivingNativeUse;
        let original = original("MULTILINESTRING((0 0,10 0),(20 0,30 0))");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let mut pieces = Vec::new();
            for (west, east) in [(1.0, 2.0), (4.0, 6.0), (8.0, 8.0)] {
                pieces.push(BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(west, -1.0, east, 1.0),
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?);
            }
            Ok(BankAssembly::disjoint(pieces))
        })
        .unwrap();
        let view = SourceView::Banked(derived);
        let other = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING(0 0,10 0)").unwrap()],
            &mut ExpansionBudget::new("to_space", "other original"),
        )
        .unwrap();
        assert!(
            view.original_native_domain(&other).is_err(),
            "equal-looking geometry cannot lend another construction's native IDs"
        );
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let fraction = |numerator| {
            ExactRational::from_f64(numerator)
                .try_quotient(&ExactRational::from_f64(10.0))
                .unwrap()
        };
        let mut intervals = Vec::new();
        let mut singleton = false;
        for use_ in domain.uses(0) {
            match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => {
                    let mut range = interval.directed().map(Clone::clone);
                    if range[0].try_cmp(&range[1]).unwrap().is_gt() {
                        range.reverse();
                    }
                    intervals.push(range);
                },
                SurvivingNativeUse::Point { parameter, .. } => {
                    singleton |= *parameter == fraction(8.0);
                    assert!(
                        !parameter.is_zero() && !parameter.is_one(),
                        "excluded original ends cannot reappear in the current domain"
                    );
                },
                SurvivingNativeUse::SphericalPoint { .. } => {
                    panic!("a Cartesian restriction has no spherical stations");
                },
            }
        }
        try_sort_by(&mut intervals, |a, b| a[0].try_cmp(&b[0])).unwrap();
        assert_eq!(intervals, [[fraction(1.0), fraction(2.0)], [
            fraction(4.0),
            fraction(6.0)
        ],]);
        assert!(
            singleton,
            "a closed zero-width restriction retains its genuine original use"
        );
        assert!(domain.uses(1).is_empty());
    }

    #[test]
    fn cartesian_root_domain_uses_its_declared_clock_across_native_splits() {
        use crate::geometry::space_conversion::regions::source_location::SurvivingRootUse;
        let original = original("MULTILINESTRING((0 0,10 0),(5 -1,5 1),(20 0,30 0))");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let mut pieces = Vec::new();
            for (west, east) in [(1.0, 2.0), (4.0, 6.0), (8.0, 8.0)] {
                pieces.push(BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(west, -0.1, east, 0.1),
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?);
            }
            Ok(BankAssembly::disjoint(pieces))
        })
        .unwrap();
        let view = SourceView::Banked(derived);
        let domain = view.original_native_domain(&original).unwrap();
        let roots = domain.cartesian_roots().unwrap().unwrap();
        let root = RootId::from_index(0);
        let mut ranges = Vec::new();
        let mut singleton = false;
        let mut changed_clock = false;
        let fraction = |numerator| {
            ExactRational::from_f64(numerator)
                .try_quotient(&ExactRational::from_f64(10.0))
                .unwrap()
        };
        for use_ in roots
            .uses(root)
            .expect("the declared Cartesian affine clocks have complete correspondence")
        {
            match use_.unwrap() {
                SurvivingRootUse::Span {
                    native,
                    mut directed,
                } => {
                    changed_clock |= directed.each_ref() != native.interval.directed();
                    if directed[0].try_cmp(&directed[1]).unwrap().is_gt() {
                        directed.reverse();
                    }
                    ranges.push(directed);
                },
                SurvivingRootUse::Point {
                    current_node,
                    parameter,
                } => {
                    assert!(view.closed_geometry_selection().unwrap().nodes[current_node as usize]);
                    singleton |= parameter == fraction(8.0);
                    assert!(!parameter.is_zero() && !parameter.is_one());
                },
            }
        }
        try_sort_by(&mut ranges, |a, b| a[0].try_cmp(&b[0])).unwrap();
        assert_eq!(ranges, [
            [fraction(1.0), fraction(2.0)],
            [fraction(4.0), fraction(5.0)],
            [fraction(5.0), fraction(6.0)],
        ]);
        assert!(
            changed_clock,
            "an original root fraction cannot be relabelled as a native atom fraction"
        );
        assert!(singleton);
        assert_eq!(
            roots
                .uses(RootId::from_index(2))
                .expect("the excluded sibling has a supported geometry clock")
                .count(),
            0
        );
    }

    #[rstest::rstest]
    #[case::forward("LINESTRING ZM(-60 5 3 30,60 5 9 90)")]
    #[case::reverse("LINESTRING ZM(60 5 9 90,-60 5 3 30)")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn whole_spherical_root_counterpart_follows_genuine_endpoint_images(#[case] input: &str) {
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt(input).unwrap()],
            &mut ExpansionBudget::new("to_space", "spherical root counterpart"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let domain = view.original_native_domain(&original).unwrap();
        let roots = domain.spherical_roots().unwrap().unwrap();
        let root = RootId::from_index(0);
        let location = |parameter| OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(parameter),
        };
        let germ = [location(0.0), location(1.0)];
        let (carriers, reversed) = roots
            .whole_root(germ.each_ref())
            .expect("the declared normal arc has a complete native carrier chain");
        assert!(!reversed);
        assert!(!carriers.is_empty());
        let ends = source.original_images(root).unwrap();
        assert!(source.original_endpoints(ends[0], root).unwrap()[0]);
        assert!(source.original_endpoints(ends[1], root).unwrap()[1]);
        let mut node = ends[0];
        for interval in carriers {
            let directed = interval.directed();
            let mut nodes = source.span_nodes(interval.span());
            if directed[0].is_one() {
                assert!(directed[1].is_zero());
                nodes.reverse();
            } else {
                assert!(directed[0].is_zero() && directed[1].is_one());
            }
            assert_eq!(nodes[0], node);
            node = nodes[1];
        }
        assert_eq!(node, ends[1]);
        let (_, reversed) = roots.whole_root([&location(1.0), &location(0.0)]).unwrap();
        assert!(reversed);
        assert!(
            roots
                .whole_root([&location(0.25), &location(1.0)])
                .is_none(),
            "a partial angular interval cannot borrow the whole-root counterpart"
        );
        let partial = roots
            .native_germ([&location(0.25), &location(1.0)])
            .unwrap()
            .expect("an ordinary oblique limit is normalized in its native chain");
        let first = &partial[0];
        let actual = source
            .sample_native_fraction(even_dart(first.span()).unwrap(), first.directed()[0])
            .unwrap();
        let expected = source.original_geometry(&location(0.25)).unwrap();
        // A picodegree is below 0.2 micrometres on this ordinary angular carrier.
        for (actual, expected) in actual.iter().zip(expected) {
            approx::assert_abs_diff_eq!(
                actual.round().unwrap(),
                expected.round().unwrap(),
                epsilon = 1e-12
            );
        }
    }

    #[rstest::rstest]
    #[case::forward("LINESTRING ZM(-60 5 11 17,60 5 29 3000)")]
    #[case::reverse("LINESTRING ZM(60 5 29 3000,-60 5 11 17)")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn oblique_original_geometry_is_normalized_before_native_placement(#[case] input: &str) {
        use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt(input).unwrap()],
            &mut ExpansionBudget::new("source geometry", "oblique native placement"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: third.clone(),
        };
        let expected = source.original_geometry(&address).unwrap();
        let mut destinations = Vec::new();
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &address,
                |_| Some(SpanSampling::Native),
                |location| {
                    destinations.push(location);
                    Ok(())
                },
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert!(!destinations.is_empty());
        for destination in destinations {
            let ProjectedSourceLocation::Span {
                span,
                sampling,
                parameter,
            } = destination
            else {
                panic!("one-third angular progress is interior on this oblique carrier");
            };
            assert!(parameter.event().is_none());
            assert_ne!(parameter.parameter(), &third);
            let actual = view
                .parameter_sampler(span, sampling, &parameter)
                .sample_xy()
                .unwrap();
            // This ordinary angular evaluation admits a picodegree of numerical
            // placement error, far below the displaced copied-fraction sample.
            approx::assert_abs_diff_eq!(actual.x, expected[0].round().unwrap(), epsilon = 1e-12);
            approx::assert_abs_diff_eq!(actual.y, expected[1].round().unwrap(), epsilon = 1e-12);
            let copied = view
                .parameter_sampler(
                    span,
                    sampling,
                    &SourceSampleParameter::numerical(third.clone()),
                )
                .sample_xy()
                .unwrap();
            assert!((copied.x - actual.x).abs() > 0.05);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn noded_short_root_placement_selects_the_later_native_span() {
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt(
                "MULTILINESTRING((0 0,1e-160 0),(5e-161 -1e-160,5e-161 1e-160))",
            )
            .unwrap()],
            &mut ExpansionBudget::new("source geometry", "short noded Root placement"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let domain = view.original_native_domain(&original).unwrap();
        let roots = domain.spherical_roots().unwrap().unwrap();
        let location = |fraction| OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::from_f64(fraction),
        };
        let (chain, _) = roots.whole_root([&location(0.0), &location(1.0)]).unwrap();
        assert!(
            chain.len() > 1,
            "the actual crossing nodes the short original root"
        );
        let intervals = roots
            .native_germ([&location(0.9), &location(1.0)])
            .unwrap()
            .expect("the later part of a supported short root retains its native placement");
        let first = &intervals[0];
        let actual = source
            .sample_native_fraction(even_dart(first.span()).unwrap(), first.directed()[0])
            .unwrap();
        // The equatorial angular law places 90% progress at 9e-161 degrees.
        // Normalize before comparing: an absolute tolerance would hide the
        // erroneous earlier crossing at 5e-161, whose squared score underflows.
        approx::assert_abs_diff_eq!(actual[0].round().unwrap() / 1e-160, 0.9, epsilon = 1e-12);
        assert!(actual[1].is_zero());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn oblique_root_placement_keeps_a_restriction_only_residual_point() {
        use crate::crs::GeodesicMetric;
        use crate::geometry::space_conversion::ConversionPrecision;
        use crate::geometry::{Bounds, CoordinateAxes, SourceArcContext};
        let mut work = ExpansionBudget::new("source geometry", "oblique residual point");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt("LINESTRING ZM(-60 -20 11 17,60 20 29 3000)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let window = SphericalWindowSource::build(
            std::sync::Arc::clone(source),
            &[Bounds::new_raw(0.0, 0.0, 0.0, 0.0)],
            CoordinateAxes::XYZM,
            &SourceArcContext::<GeodesicMetric>::cartesian(),
            &ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            },
            &mut work,
        )
        .unwrap();
        let view = SourceView::Native(std::sync::Arc::new(window));
        let selected = view.closed_geometry_selection().unwrap();
        assert!(!selected.spans.iter().any(|&selected| selected));
        assert!(selected.nodes.iter().any(|&selected| selected));
        let root = RootId::from_index(0);
        for (parameter, survives) in [
            (ExactRational::from_f64(0.5), true),
            (
                ExactRational::one()
                    .try_quotient(&ExactRational::from_f64(3.0))
                    .unwrap(),
                false,
            ),
        ] {
            let address = OriginalGeometryLocation::Root { root, parameter };
            let mut points = Vec::new();
            assert!(matches!(
                view.visit_original_geometry(
                    &original,
                    &address,
                    |_| Some(SpanSampling::Native),
                    |location| {
                        let ProjectedSourceLocation::Node { node, .. } = location else {
                            panic!("the retained source has no continuous span")
                        };
                        points.push(node);
                        Ok(())
                    },
                )
                .unwrap(),
                OriginalSampleProjection::Complete
            ));
            assert_eq!(!points.is_empty(), survives);
            for node in points {
                assert_eq!(
                    view.original_endpoints(node, root).unwrap(),
                    [false, false],
                    "the genuine conditioning point is not an original endpoint record"
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn oblique_root_placement_visits_both_retained_native_banks() {
        use crate::crs::GeodesicMetric;
        use crate::geometry::space_conversion::ConversionPrecision;
        use crate::geometry::{Bounds, CoordinateAxes, SourceArcContext};
        let mut work = ExpansionBudget::new("source geometry", "two oblique banks");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt("LINESTRING ZM(-60 5 11 17,60 5 29 3000)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let mut pieces = Vec::new();
        for _ in 0..2 {
            let window = SphericalWindowSource::build(
                std::sync::Arc::clone(source),
                &[Bounds::new_raw(-70.0, -20.0, 70.0, 20.0)],
                CoordinateAxes::XYZM,
                &SourceArcContext::<GeodesicMetric>::cartesian(),
                &ConversionPrecision::Metric {
                    tolerance: 0.01,
                    metric: crate::crs::ResolvedMetric::COORDINATE,
                },
                &mut work,
            )
            .unwrap();
            pieces.push(BankPiece {
                view: super::super::SourceRestrictionDrawing::Spherical(window)
                    .with_source(std::sync::Arc::clone(source)),
                bindings: BTreeMap::new(),
                approach_spans: BTreeSet::new(),
            });
        }
        let drawing = DerivedBankView::build_shared(std::sync::Arc::clone(source), |_| {
            Ok(BankAssembly::disjoint(pieces))
        })
        .unwrap();
        let view = SourceView::Banked(drawing);
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
        };
        let mut destinations = Vec::new();
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &address,
                |_| Some(SpanSampling::Native),
                |location| {
                    destinations.push(location);
                    Ok(())
                },
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(
            destinations.len(),
            2,
            "the original station serves both independent bank occurrences"
        );
        assert!(destinations.iter().all(|location| matches!(location,
            ProjectedSourceLocation::Span { parameter, .. } if parameter.event().is_none()
        )));
    }

    #[rstest::rstest]
    #[case::single("LINESTRING(120 0,30 -70)", true)]
    #[case::reversed("LINESTRING(30 -70,120 0)", true)]
    #[case::independent_endpoint_fields(
        "GEOMETRYCOLLECTION(LINESTRING ZM(120 0 3 17,30 -70 9 29),POINT ZM(120 0 41 53))",
        true
    )]
    #[case::unrelated_span("MULTILINESTRING((120 0,30 -70),(0 0,10 0))", false)]
    #[case::unrelated_singleton("GEOMETRYCOLLECTION(LINESTRING(120 0,30 -70),POINT(0 89))", false)]
    #[case::selected_area("POLYGON((0 0,10 0,0 10,0 0))", false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn current_spherical_carrier_accounts_for_all_native_geometry_inputs(
        #[case] input: &str,
        #[case] qualifies: bool,
    ) {
        use crate::geometry::space::DirectedRegionAdmission;

        let input = crate::io::parse_wkt(input).unwrap();
        let input = DirectedRegionAdmission::default()
            .admit(&input)
            .unwrap_or(input);
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[input],
            &mut ExpansionBudget::new("source admission", "current spherical carrier"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let view = SourceView::<_>::Native(std::sync::Arc::clone(source));
        let curve = crate::geometry::space_conversion::regions::source_location::CurrentSphericalCurve::collect(&view).unwrap();
        assert_eq!(curve.is_some(), qualifies);
        if let Some(curve) = curve {
            assert!(curve.pair_for(&view).is_some());
            let other_view = SourceView::<_>::Native(std::sync::Arc::clone(source));
            assert!(
                curve.pair_for(&other_view).is_none(),
                "the same original kernel does not substitute another current source loan"
            );
        }
    }

    #[rstest::rstest]
    #[case::meridian_forward("LINESTRING ZM(0 -30 710 17,0 30 730 29)", 1)]
    #[case::meridian_reverse("LINESTRING ZM(0 30 710 17,0 -30 730 29)", 1)]
    #[case::equator_forward("LINESTRING ZM(-30 0 710 17,30 0 730 29)", 0)]
    #[case::equator_reverse("LINESTRING ZM(30 0 710 17,-30 0 730 29)", 0)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn partial_spherical_germs_preserve_geometry_in_native_clocks(
        #[case] input: &str,
        #[case] axis: usize,
    ) {
        use crate::crs::GeodesicMetric;
        use crate::geometry::space_conversion::ConversionPrecision;
        use crate::geometry::{CoordinateAxes, SourceArcContext};

        let frame = crate::geographic::GeographicFrame::crs84();
        let mut budget =
            ExpansionBudget::new("source geometry", "partial coordinate-circle domains");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[crate::io::parse_wkt(input).unwrap()],
            &mut budget,
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let window = SphericalWindowSource::build(
            std::sync::Arc::clone(source),
            &[if axis == 1 {
                crate::geometry::Bounds::new_raw(-1.0, -20.0, 1.0, 20.0)
            } else {
                crate::geometry::Bounds::new_raw(-20.0, -1.0, 20.0, 1.0)
            }],
            CoordinateAxes::XYZM,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let view = SourceView::Native(std::sync::Arc::new(window));
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let roots = domain.spherical_roots().unwrap().unwrap();
        assert!(
            crate::geometry::space_conversion::regions::source_location::CurrentSphericalCurve::collect(&view).unwrap().is_none(),
            "restricted inputs need their own locus law; ancestry is not unchanged input authority"
        );
        let root = RootId::from_index(0);
        let sixth = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(6.0))
            .unwrap();
        let limits = [
            sixth.clone(),
            sixth.try_product(&ExactRational::from_f64(5.0)).unwrap(),
        ];
        let germ = limits
            .clone()
            .map(|parameter| OriginalGeometryLocation::Root { root, parameter });
        let intervals = roots
            .native_germ(germ.each_ref())
            .unwrap()
            .expect("the declared geometry normalizes into native intervals");
        assert!(!intervals.is_empty());
        let mut changed_clock = false;
        for interval in &intervals {
            let directed = interval.directed();
            changed_clock |= directed != limits.each_ref();
        }
        // The supplied meridian/equator reaches ±20 degrees at one-sixth
        // angular progress. Numerical native clocks need not reproduce the
        // exact rational cut owner's coefficients.
        for (interval, end) in [(&intervals[0], 0), (intervals.last().unwrap(), 1)] {
            let point = source
                .sample_native_fraction(
                    even_dart(interval.span()).unwrap(),
                    interval.directed()[end],
                )
                .unwrap();
            approx::assert_abs_diff_eq!(point[axis].round().unwrap().abs(), 20.0, epsilon = 1e-12);
            approx::assert_abs_diff_eq!(
                point[1_usize.wrapping_sub(axis)].round().unwrap(),
                0.0,
                epsilon = 1e-12
            );
        }
        assert!(
            changed_clock,
            "angular fractions are not native ray fractions"
        );
        let reverse = roots.native_germ([&germ[1], &germ[0]]).unwrap().unwrap();
        assert_eq!(reverse.len(), intervals.len());
        for (forward, reverse) in intervals.iter().zip(reverse.iter().rev()) {
            assert_eq!(forward.span(), reverse.span());
            let limits = forward.directed();
            assert_eq!(reverse.directed(), [limits[1], limits[0]]);
        }
        let singleton = roots.native_germ([&germ[1], &germ[1]]).unwrap().unwrap();
        assert_eq!(singleton.len(), 1);
        assert_eq!(singleton[0].directed()[0], singleton[0].directed()[1]);

        let seventh = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::one()
                .try_quotient(&ExactRational::from_f64(7.0))
                .unwrap(),
        };
        assert!(
            roots.native_germ([&seventh, &germ[1]]).unwrap().is_some(),
            "ordinary fractions need practical normalization, not an exact transcendental inverse"
        );
    }

    #[test]
    fn native_domain_excludes_a_cancelled_spur_but_keeps_its_selected_boundary_point() {
        use crate::geometry::same_topological_coordinate as same;
        use crate::geometry::space_conversion::regions::source_location::SurvivingNativeUse;

        let original = original("POLYGON((0 0,4 0,4 4,2 4,2 7,2 4,0 4,0 0))");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let (spur, boundary_end) = (0..source.span_count())
            .find_map(|span| {
                let points = source
                    .span_nodes(span)
                    .map(|node| source.source_site(node).unwrap());
                let [a, b] = points;
                if !(same(a.x, 2.0) && same(b.x, 2.0)) {
                    return None;
                }
                [[a, b], [b, a]]
                    .iter()
                    .position(|[base, tip]| same(base.y, 4.0) && same(tip.y, 7.0))
                    .map(|end| (span, end))
            })
            .expect("the original native construction retains the retraced carrier");
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let uses = domain.uses(spur);
        assert!(
            !uses.is_empty(),
            "the closed filled boundary keeps its genuine endpoint"
        );
        for use_ in uses {
            let SurvivingNativeUse::Point { parameter, .. } = use_ else {
                panic!("unselected retrace ancestry cannot become a surviving geometry interval")
            };
            assert_eq!(*parameter, ExactRational::from_f64(boundary_end as f64));
        }
    }

    #[test]
    fn point_geometry_is_not_excluded_by_an_empty_native_span_index() {
        let original = original("POINT(1 2)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        assert_eq!(source.span_count(), 0);
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        assert!(
            !domain.excludes_all_geometry(),
            "a surviving genuine point is geometry even without an original native span"
        );
    }

    #[test]
    fn native_recipe_readback_preserves_distinct_exact_fractions() {
        let original = original("LINESTRING(0 0,3 1)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let view: SourceView<_> = SourceView::Native(std::sync::Arc::clone(source));
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let near = third
            .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
            .unwrap();
        assert_eq!(third.round().unwrap(), near.round().unwrap());
        for parameter in [third, near] {
            let recipe = SourceSampleParameter::Parameter(parameter.clone());
            let mut returned = Vec::new();
            assert!(matches!(
                view.visit_sample_originals(
                    &original,
                    0,
                    SpanSampling::Native,
                    &recipe,
                    &mut |address| {
                        returned.push(address);
                        Ok(())
                    },
                )
                .unwrap(),
                OriginalSampleProjection::Complete,
            ));
            assert_eq!(returned.len(), 1);
            assert!(matches!(
                &returned[0],
                OriginalGeometryLocation::NativeSpan { span: 0, parameter: actual }
                    if *actual == parameter,
            ));
            let mut projected = Vec::new();
            view.visit_original_geometry(
                &original,
                &returned[0],
                |_| Some(SpanSampling::Native),
                |location| {
                    projected.push(location);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(projected.len(), 1);
            assert!(matches!(
                &projected[0],
                ProjectedSourceLocation::Span { parameter: actual, .. }
                    if actual.parameter() == &parameter,
            ));
        }
    }

    #[test]
    fn restricted_original_fraction_recovers_the_actual_current_event() {
        let original = original("LINESTRING(0 0,3 1)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let selection = source.conversion_selection();
        let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                source,
                crate::geometry::Bounds::new_raw(1.0, -1.0, 2.0, 2.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?]))
        })
        .unwrap();
        let view: SourceView<_> = SourceView::Banked(derived);
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: third.clone(),
        };
        let mut projected = Vec::new();
        view.visit_original_geometry(
            &original,
            &address,
            |_| Some(SpanSampling::Native),
            |location| {
                projected.push(location);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(projected.len(), 1);
        let ProjectedSourceLocation::Node { node, .. } = &projected[0] else {
            panic!("the exact x=1 restriction retains a genuine current node");
        };
        let point = view.site_sampler(*node).sample_exact_xy().unwrap();
        assert_eq!(point, [ExactRational::one(), third]);
    }

    #[test]
    fn sewn_original_geometry_projects_and_reads_every_independent_use() {
        let original = original("LINESTRING(0 -1,0 1)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let mut pieces = Vec::new();
            for bounds in [
                crate::geometry::Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                crate::geometry::Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ] {
                pieces.push(BankPiece::restrict(
                    source,
                    bounds,
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?);
            }
            let mut assembly = BankAssembly::disjoint(pieces);
            assert!(assembly.try_identify_interface(
                [0, 1],
                InterfaceAxis::X,
                &ExactRational::zero(),
                [&ExactRational::from_f64(-1.0), &ExactRational::one()],
            )?);
            Ok(assembly)
        })
        .unwrap();
        let view: SourceView<_> = SourceView::Banked(derived);
        let address = OriginalGeometryLocation::NativeSpan {
            span: 0,
            parameter: ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
        };
        let mut projected = Vec::new();
        view.visit_original_geometry(
            &original,
            &address,
            |_| Some(SpanSampling::Native),
            |location| {
                projected.push(location);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            projected.len(),
            2,
            "sewing never erases an independent source use"
        );
        let ProjectedSourceLocation::Span {
            span, parameter, ..
        } = &projected[0]
        else {
            unreachable!()
        };
        assert!(
            matches!(&projected[1], ProjectedSourceLocation::Span { span: second, .. } if second == span)
        );
        let mut calls = 0;
        let stopped = view.visit_sample_originals(
            &original,
            *span,
            SpanSampling::Native,
            parameter,
            &mut |_| {
                calls += 1;
                Err(ResourceError::SizeOverflow.into())
            },
        );
        assert!(
            matches!(stopped, Err(error) if matches!(error.kind(), crate::error::ErrorKind::Resource(ResourceError::SizeOverflow)))
        );
        assert_eq!(
            calls, 1,
            "a consumer error must stop before the next sewn use"
        );
        let mut returned = Vec::new();
        assert!(matches!(
            view.visit_sample_originals(
                &original,
                *span,
                SpanSampling::Native,
                parameter,
                &mut |location| {
                    if matches!(&location, OriginalGeometryLocation::NativeSpan { .. }) {
                        returned.push(location);
                    }
                    Ok(())
                },
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(returned, [address.clone(), address]);
    }

    #[test]
    fn original_isolated_point_projects_to_its_existing_node_and_reads_back() {
        let original = original("POINT(1 2)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let view: SourceView<_> = SourceView::Native(std::sync::Arc::clone(source));
        assert_eq!(view.span_count(), 0);
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::zero(),
        };
        let mut projected = Vec::new();
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &address,
                |_| None,
                |location| {
                    projected.push(location);
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        let [ProjectedSourceLocation::Node { node, .. }] = projected.as_slice() else {
            panic!("a genuine point uses its actual node, without a span");
        };
        let mut returned = Vec::new();
        assert!(matches!(
            view.visit_node_originals(&original, *node, &mut |location| {
                returned.push(location);
                Ok(())
            })
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(returned, [address]);
    }

    #[rstest::rstest]
    #[case::isolated(false)]
    #[case::on_carrier(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn spherical_point_projection_needs_no_native_ancestry_or_root_chains(#[case] incident: bool) {
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt(if incident {
                "GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(-10 0,10 0))"
            } else {
                "POINT(0 0)"
            })
            .unwrap()],
            &mut crate::geometry::ExpansionBudget::for_input("projection", "point"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let root = RootId::from_index(source.source_catalog().edge_count().try_into().unwrap());
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let preparation = super::super::super::source_location::OriginalGeometryPreparation::new(
            &view, &original,
        );
        PROJECTION_WORK.set(ProjectionWork::default());
        for parameter in [0.0, 0.375, 1.0, 0.0] {
            let address = OriginalGeometryLocation::Root {
                root,
                parameter: ExactRational::from_f64(parameter),
            };
            let mut projected = Vec::new();
            assert!(matches!(
                view.visit_original_geometry_prepared(
                    &preparation,
                    &address,
                    &mut |_| None,
                    None,
                    &mut |location| {
                        projected.push(location);
                        Ok(())
                    },
                )
                .unwrap(),
                OriginalSampleProjection::Complete
            ));
            let [ProjectedSourceLocation::Node { node }] = projected.as_slice() else {
                panic!("every point-root spelling retains its one genuine node");
            };
            assert_eq!(view.site_sampler(*node).sample_exact_xy().unwrap(), [
                ExactRational::zero(),
                ExactRational::zero()
            ]);
        }
        let work = PROJECTION_WORK.get();
        assert_eq!(work.selections, 1);
        assert!(
            work.candidates > 0,
            "the actual node walk must be exercised"
        );
        assert_eq!(work.ancestries, 0);
        assert_eq!(
            work.root_preparations, 1,
            "only point occurrences are prepared, without native ancestry or curve chains"
        );
    }

    #[test]
    fn closed_window_residual_point_keeps_original_geometry_without_a_span() {
        let original = original("LINESTRING(0 2,2 0)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let view: SourceView<_> = SourceView::Banked(
            DerivedBankView::build(std::sync::Arc::clone(source), |source| {
                Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?]))
            })
            .unwrap(),
        );
        let mut original_spans = 0;
        for span in 0..view.span_count() {
            view.visit_original_carriers((span as u32).wrapping_mul(2), |_| {
                original_spans += 1;
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(
            original_spans, 0,
            "computational guards are not surviving original spans"
        );
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::from_f64(0.5),
        };
        let mut projected = Vec::new();
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &address,
                |_| None,
                |location| {
                    projected.push(location);
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        let [ProjectedSourceLocation::Node { node, .. }] = projected.as_slice() else {
            panic!("closed restriction retains the genuine residual node");
        };
        assert_eq!(view.site_sampler(*node).sample_exact_xy().unwrap(), [
            ExactRational::one(),
            ExactRational::one()
        ]);
        let mut returned = Vec::new();
        assert!(matches!(
            view.visit_node_originals(&original, *node, &mut |location| {
                returned.push(location);
                Ok(())
            })
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert!(returned.contains(&address));
        assert!(returned.contains(&OriginalGeometryLocation::NativeSpan {
            span: 0,
            parameter: ExactRational::from_f64(0.5),
        }));
        let excluded = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::zero(),
        };
        let mut count = 0;
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &excluded,
                |_| None,
                |_| {
                    count += 1;
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(count, 0);
    }

    #[test]
    fn plain_window_residual_exports_native_span_ancestry_and_truthful_exclusion() {
        let original = original("LINESTRING(0 2,2 0)");
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let restricted = super::super::super::window::WindowSource::build_windows(
            std::sync::Arc::clone(source),
            &[crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0)],
            &source.conversion_selection(),
        )
        .unwrap();
        let view: SourceView<_> = SourceView::Native(restricted);
        let address = OriginalGeometryLocation::NativeSpan {
            span: 0,
            parameter: ExactRational::from_f64(0.5),
        };
        let mut projected = Vec::new();
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &address,
                |_| None,
                |location| {
                    projected.push(location);
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        let [ProjectedSourceLocation::Node { node, .. }] = projected.as_slice() else {
            panic!("the plain window retains its genuine native-span residual point");
        };
        let mut carriers = Vec::new();
        view.visit_node_original_carriers(*node, |carrier| {
            carriers.push(carrier);
            Ok(())
        })
        .unwrap();
        assert_eq!(carriers, [0]);
        assert_eq!(view.site_sampler(*node).sample_exact_xy().unwrap(), [
            ExactRational::one(),
            ExactRational::one()
        ]);
        let mut returned = Vec::new();
        assert!(matches!(
            view.visit_node_originals(&original, *node, &mut |location| {
                returned.push(location);
                Ok(())
            })
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert!(
            returned.contains(&address),
            "native-span intent is never replaced by a Root alias"
        );
        let absent = OriginalGeometryLocation::NativeSpan {
            span: 0,
            parameter: ExactRational::zero(),
        };
        let mut count = 0;
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &absent,
                |_| None,
                |_| {
                    count += 1;
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(
            count, 0,
            "complete exclusion legitimately has no destination"
        );
    }

    #[test]
    fn chart_root_endpoint_keeps_complete_observation_across_native_atom_splits() {
        use crate::geometry::space_conversion::regions::source_location::original_observations;
        use crate::geometry::space_conversion::regions::{MappedRegion, SpanSampling};

        let frame = crate::geographic::GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[
                crate::io::parse_wkt("POLYGON((1 1,2 0,2 2,1 1))").unwrap(),
                crate::io::parse_wkt("POINT(1.5 0.5)").unwrap(),
            ],
            &mut ExpansionBudget::new("source endpoint", "original"),
        )
        .unwrap();
        let OriginalSource::Chart(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap(),
        ));
        let root = RootId::from_index(0);
        let mut contributing = 0;
        for span in 0..view.span_count() {
            contributing += usize::from(
                view.source_ranges(even_dart(span).unwrap())
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root),
            );
        }
        assert!(
            contributing > 1,
            "the original point must node the same Root into distinct native atoms"
        );
        let context = crate::geometry::SourceArcContext::<crate::crs::GeodesicMetric>::new(
            TopologyDomain::Chart(frame),
            None,
        );
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("source endpoint", "recordless image");
        let mapped = MappedRegion::<_, _>::native_source_chart(
            &view,
            frame,
            crate::geometry::CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let endpoint = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::zero(),
        };
        let observed = original_observations(&view, &mapped.image, &original, &endpoint).unwrap();
        assert!(matches!(
            observed.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(!observed.ports.is_empty());
        for (port, _) in &observed.ports {
            let node = mapped
                .image
                .live
                .get(mapped.image.field_row(*port))
                .copied()
                .expect("a retained endpoint port resolves to its live native node");
            assert!(
                view.original_endpoints(node, root).unwrap()[0],
                "the observed port has the actual retained endpoint identity"
            );
        }
        let near = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(f64::from_bits(1)),
        };
        let mut promoted = false;
        view.visit_original_geometry(
            &original,
            &near,
            |_| Some(SpanSampling::Native),
            |location| {
                promoted |= match location {
                    ProjectedSourceLocation::Node { .. } => true,
                    ProjectedSourceLocation::Span { parameter, .. } => parameter.event().is_some(),
                };
                Ok(())
            },
        )
        .unwrap();
        assert!(
            !promoted,
            "a numerical Root floor cannot borrow the genuine endpoint's Event"
        );
    }

    #[test]
    fn angular_partial_and_missing_uses_remain_distinct_from_established_exclusion() {
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            &[crate::io::parse_wkt("MULTILINESTRING((0 0,30 0),(60 0,70 0))").unwrap()],
            &mut ExpansionBudget::new("to_space", "angular original correspondence"),
        )
        .unwrap();
        let OriginalSource::Chart(source) = &original else {
            unreachable!()
        };
        let source = std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap(),
        );
        let view: SourceView<_> = SourceView::Banked(
            DerivedBankView::build(std::sync::Arc::clone(&source), |source| {
                let selection = source.geometry_selection()?;
                Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                    source,
                    crate::geometry::Bounds::new_raw(0.0, -1.0, 15.0, 1.0),
                    &selection,
                    |_, _| Ok(BankPieceBindings::default()),
                )?]))
            })
            .unwrap(),
        );
        // The closed window retains the actual start of the first root. Its
        // Event settles this endpoint without inverting the span's native clock.
        let endpoint = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::zero(),
        };
        let mut found_node = false;
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &endpoint,
                |_| None,
                |location| {
                    found_node |= matches!(location, ProjectedSourceLocation::Node { .. });
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert!(
            found_node,
            "complete endpoint correspondence must visit its genuine node"
        );
        let interior = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::from_f64(0.25),
        };
        let mut count = 0;
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &interior,
                |_| None,
                |_| {
                    count += 1;
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Unresolved
        ));
        assert_eq!(
            count, 0,
            "unknown membership never executes an off-view nomination"
        );
        let excluded = OriginalGeometryLocation::Root {
            root: RootId::from_index(1),
            parameter: ExactRational::from_f64(0.5),
        };
        assert!(matches!(
            view.visit_original_geometry(
                &original,
                &excluded,
                |_| None,
                |_| {
                    count += 1;
                    Ok(())
                }
            )
            .unwrap(),
            OriginalSampleProjection::Complete
        ));
        assert_eq!(count, 0, "the other root has no surviving source use");

        let preparation = super::super::super::source_location::OriginalGeometryPreparation::new(
            &view, &original,
        );
        for (address, complete, node) in [
            (&endpoint, true, true),
            (&interior, false, false),
            (&excluded, true, false),
        ] {
            let mut destinations = Vec::new();
            let state = view
                .visit_original_geometry_prepared(
                    &preparation,
                    address,
                    &mut |_| None,
                    None,
                    &mut |destination| {
                        destinations.push(destination);
                        Ok(())
                    },
                )
                .unwrap();
            assert_eq!(
                matches!(state, OriginalSampleProjection::Complete),
                complete
            );
            if node {
                assert!(destinations.iter().any(|destination| matches!(
                    destination,
                    ProjectedSourceLocation::Node { .. }
                )));
            } else {
                assert!(destinations.is_empty());
            }
        }
    }
}
