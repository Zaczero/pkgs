//! Directed span-use evaluation and positioning across known source sewing.
//!
//! Genuine events use the endpoint recipe of the named span, rather than another
//! incident span's chosen node recipe. Numerical parameters keep their sampler
//! meaning. Shared geometry retains positioning from every independent input use.

use super::super::sampling::{GeometryUseIdentity, IdentifiedGeometryUse, source_position_bounds};
use super::super::source_location::SourceSampleParameter;
use super::super::{SpanSampling, sample_original_fraction};
use super::{
    BankPiece, DerivedBankView, RegionSource, SourcePositionBounds, SourcePositioning,
    SourcePositioningEnclosure, SourceSiteSampler, SourceUse,
};
use crate::error::Result;
use crate::geometry::graph::{CellTopology as _, try_forward_dart};
use crate::geometry::ordinates::{RootCatalog as _, RootRequest};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::{Bounds, ExactRational, Point, SourceCurve, TopologyDomain};

/// A parameter evaluated through one directed input of the sewn source span.
pub(super) struct InputParameterSampler<'source, C> {
    pub(super) piece: &'source BankPiece<C>,
    pub(super) source: &'source C,
    pub(super) dart: u32,
    pub(super) sampling: SpanSampling,
    pub(super) parameter: &'source SourceSampleParameter,
}

impl<C: RegionSource> InputParameterSampler<'_, C> {
    fn endpoint(&self, end: bool) -> u32 {
        self.piece
            .view
            .span_endpoint((self.dart / 2) as usize, end ^ (self.dart & 1 != 0))
    }

    /// Native fraction on this directed use; original root intent stays separate.
    fn native_fraction(&self) -> Result<ExactRational> {
        let project = |point: &[ExactRational; 2]| -> Result<ExactRational> {
            if self
                .piece
                .approach_spans
                .contains(&((self.dart / 2) as usize))
            {
                project_rational_segment(&self.piece.approach_ends(self.source, self.dart)?, point)
            } else {
                self.piece.view.project_native_exact(self.dart, point)
            }
        };
        let parameter = self.parameter.parameter();
        match self.sampling {
            SpanSampling::Native | SpanSampling::Guard => Ok(parameter.clone()),
            SpanSampling::Original(root) => {
                let root = self
                    .piece
                    .view
                    .source_catalog()
                    .source_root(root)
                    .expect("the current image sampler has an original catalog root");
                let point = SourceCurve::<crate::crs::GeodesicMetric>::from_root(root, None)?
                    .sample_exact_xy(parameter)?;
                let point = if self
                    .piece
                    .approach_spans
                    .contains(&((self.dart / 2) as usize))
                {
                    self.approach_input(point)?
                } else {
                    point
                };
                project(&point)
            },
        }
    }

    /// Lift to the actual approach's input sheet before its projection clamps.
    fn approach_input(&self, point: [ExactRational; 2]) -> Result<[ExactRational; 2]> {
        self.piece.approach_input(self.source, self.dart, point)
    }

    /// This straight approach's own fraction at the shared geometric station.
    fn aligned_guard_fraction(&self, point: &[ExactRational; 2]) -> Result<ExactRational> {
        let point = self.approach_input(point.clone())?;
        project_rational_segment(&self.piece.approach_ends(self.source, self.dart)?, &point)
    }

    /// Read a shared position on this actual input's sheet and approach.
    pub(super) fn aligned_point(&self, point: &[ExactRational; 2]) -> Result<[ExactRational; 2]> {
        if self
            .piece
            .approach_spans
            .contains(&((self.dart / 2) as usize))
        {
            let ends = self.piece.approach_ends(self.source, self.dart)?;
            let parameter = self.aligned_guard_fraction(point)?;
            interpolate_rational_segment(&ends, &parameter)
        } else {
            // The actual use owns its native sheet and scalar evaluator.
            // Project the common station, never copy another use's fraction.
            let point = original_point_near_span(&self.piece.view, self.dart, point.clone())?;
            let parameter = self.piece.view.project_native_exact(self.dart, &point)?;
            self.piece
                .view
                .sample_native_fraction(self.dart, &parameter)
        }
    }
}

impl<C: RegionSource> SourceSiteSampler for InputParameterSampler<'_, C> {
    fn sample_xy(&self) -> Result<Point> {
        let [x, y] = self.sample_exact_xy()?;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        if let Some(end) = self.parameter.event() {
            return self
                .piece
                .span_site_sampler(self.source, self.endpoint(end), self.dart)
                .sample_exact_xy();
        }
        if self
            .piece
            .approach_spans
            .contains(&((self.dart / 2) as usize))
        {
            return interpolate_rational_segment(
                &self.piece.approach_ends(self.source, self.dart)?,
                &self.native_fraction()?,
            );
        }
        let root = match self.sampling {
            SpanSampling::Original(root) => Some(root),
            SpanSampling::Native | SpanSampling::Guard => None,
        };
        sample_original_fraction(
            &self.piece.view,
            self.dart,
            root,
            self.parameter.parameter(),
        )
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        let is_one_sided = |end| {
            self.piece
                .site_sampler(self.source, self.endpoint(end))
                .positioning()
                .is_one_sided()
        };
        let one_sided = self.parameter.event().map_or_else(
            || {
                self.piece
                    .approach_spans
                    .contains(&((self.dart / 2) as usize))
                    && [false, true].into_iter().any(is_one_sided)
            },
            is_one_sided,
        );
        if one_sided {
            SourcePositioning::OneSided(self)
        } else {
            SourcePositioning::Native
        }
    }
}

impl<C: RegionSource> SourcePositioningEnclosure for InputParameterSampler<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        if let Some(end) = self.parameter.event() {
            return source_position_bounds(
                &self.piece.site_sampler(self.source, self.endpoint(end)),
            );
        }
        let Some(start) =
            source_position_bounds(&self.piece.site_sampler(self.source, self.endpoint(false)))?
        else {
            return Ok(None);
        };
        let Some(end) =
            source_position_bounds(&self.piece.site_sampler(self.source, self.endpoint(true)))?
        else {
            return Ok(None);
        };
        let parameter = self.native_fraction()?;
        let complement = ExactRational::one().try_subtract(&parameter)?;
        let start_positive = !complement.try_cmp(&ExactRational::zero())?.is_lt();
        let end_positive = !parameter.try_cmp(&ExactRational::zero())?.is_lt();
        let component = |start: &ExactRational, end: &ExactRational| -> Result<ExactRational> {
            start
                .try_product(&complement)?
                .try_add(&end.try_product(&parameter)?)
        };
        let weighted = |[ax, ay]: &[ExactRational; 2],
                        [bx, by]: &[ExactRational; 2]|
         -> Result<_> { Ok([component(ax, bx)?, component(ay, by)?]) };
        Ok(Some(SourcePositionBounds {
            lower: weighted(
                if start_positive {
                    &start.lower
                } else {
                    &start.upper
                },
                if end_positive { &end.lower } else { &end.upper },
            )?,
            upper: weighted(
                if start_positive {
                    &start.upper
                } else {
                    &start.lower
                },
                if end_positive { &end.upper } else { &end.lower },
            )?,
        }))
    }
}

/// One common geometric sample with all directed-use positioning obligations.
pub(super) struct BankParameterSampler<'source, C> {
    source: &'source DerivedBankView<C>,
    span: usize,
    uses: &'source [SourceUse],
    sampling: SpanSampling,
    parameter: &'source SourceSampleParameter,
}

impl<'source, C: RegionSource> BankParameterSampler<'source, C> {
    /// Bind the parameter to the actual directed uses of this sewn span.
    pub(super) fn new(
        source: &'source DerivedBankView<C>,
        span: usize,
        sampling: SpanSampling,
        parameter: &'source SourceSampleParameter,
    ) -> Self {
        Self {
            source,
            span,
            uses: source.cells.span_uses(span),
            sampling,
            parameter,
        }
    }

    /// Actual observation leaf, plus this span's stable input traversal.
    fn use_identity(
        &self,
        item: SourceUse,
        input: &InputParameterSampler<'_, C>,
    ) -> GeometryUseIdentity {
        let Some(end) = self.parameter.event() else {
            return GeometryUseIdentity::span(item.span);
        };
        let (part, _) = DerivedBankView::input_dart_piece(
            &self.source.pieces,
            (item.span as u32).wrapping_mul(2),
        );
        let local = input.endpoint(end);
        input
            .piece
            .span_site_sampler(input.source, local, input.dart)
            .geometry_use_identity()
            .at_node(local.wrapping_add(part.offset.node))
            .through_span(item.span)
    }

    fn input(&self, item: SourceUse) -> InputParameterSampler<'_, C> {
        let (part, dart) = DerivedBankView::input_dart_piece(
            &self.source.pieces,
            (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed),
        );
        InputParameterSampler {
            piece: &part.piece,
            source: self.source.source.as_ref(),
            dart,
            sampling: self.sampling,
            parameter: self.parameter,
        }
    }

    /// The actual directed uses in stable input span order.
    pub(super) const fn uses(&self) -> &'source [SourceUse] {
        self.uses
    }

    /// Borrow the same representative used by scalar evaluation and leaf enumeration.
    /// Peers can compare the borrowed records without recovering a slice index.
    pub(super) fn selected_input(&self) -> Result<&'source SourceUse> {
        let uses = self.uses;
        let root = match self.sampling {
            SpanSampling::Original(root) => Some(root),
            SpanSampling::Native | SpanSampling::Guard => None,
        };
        match uses {
            [] => unreachable!("a sewn span retains an input use"),
            [only] => return Ok(only),
            _ => {},
        }
        if root.is_none() {
            return Ok(self.source.native_span_input(uses));
        }
        for item in uses {
            let input = self.input(*item);
            if !input.piece.original_span((input.dart / 2) as usize) {
                continue;
            }
            let matches = input
                .piece
                .view
                .source_ranges(input.dart)?
                .iter()
                .any(|(candidate, _)| Some(*candidate) == root);
            if matches {
                return Ok(item);
            }
        }
        Err(crate::geometry::GeometryErrorKind::message(
            "an original image sampler has no authentic source-span use",
        ))
    }

    /// Share one evaluated geometric position; peers retain their own bank sheet.
    pub(super) fn native_alignment(&self, selected: SourceUse) -> Result<NativeAlignment> {
        if self.uses.len() <= 1 || self.parameter.event().is_some() {
            return Ok(NativeAlignment::Identity);
        }
        let input = self.input(selected);
        Ok(NativeAlignment::Position(input.sample_exact_xy()?))
    }

    /// Whole-use metadata rule shared by scalar sampling and grid input lending.
    ///
    /// No new station or source/target evaluation is needed to inspect this law.
    fn native_alignment_law(&self, selected: SourceUse) -> Result<NativeInputAlignment> {
        if self.uses.len() <= 1
            || !matches!(self.sampling, super::SpanSampling::Native)
            || !matches!(
                self.source.source_catalog().domain,
                TopologyDomain::Spherical(_) | TopologyDomain::Chart(_)
            )
        {
            return Ok(NativeInputAlignment::Identity);
        }
        let input = self.input(selected);
        if input
            .piece
            .view
            .source_span_cell((input.dart / 2) as usize)
            .is_none()
        {
            return Ok(NativeInputAlignment::Identity);
        }
        let mut has_original = false;
        let state = input
            .piece
            .view
            .visit_original_native_intervals(input.dart, |_| {
                has_original = true;
                Ok(())
            })?;
        if !has_original {
            return Ok(NativeInputAlignment::Unresolved);
        }
        if !matches!(
            state,
            super::super::source_location::OriginalSampleProjection::Complete
        ) {
            return Ok(NativeInputAlignment::Unresolved);
        }
        Ok(NativeInputAlignment::Original)
    }
}

/// The declared native-interior rule before one particular station is evaluated.
enum NativeInputAlignment {
    /// Each input keeps its own declared fraction/evaluator law.
    Identity,
    /// Other inputs read this actual original carrier before their own lift/projection.
    Original,
    /// Complete original-native ancestry is unavailable.
    Unresolved,
}

impl<C: RegionSource> DerivedBankView<C> {
    /// Complete cover of the same per-use evaluators as a shared station.
    ///
    /// Common geometry is sampled once. Each ordinary peer projects into its
    /// own native branch; an approach uses its actual clamped input law.
    pub(super) fn parameter_interval_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        let span = (dart / 2) as usize;
        let reversed = limits.map(|parameter| {
            if dart & 1 == 0 {
                Ok(parameter.clone())
            } else {
                super::super::source_placement::reverse_parameter(parameter, sampling)
            }
        });
        let [first, last] = reversed;
        let limits = [first?, last?];
        let sampler = BankParameterSampler::new(self, span, sampling, &limits[0]);
        let selected = sampler.selected_input()?;
        let uses = sampler.uses();
        let (selected_part, selected_dart) = Self::input_dart_piece(
            &self.pieces,
            (selected.span as u32).wrapping_mul(2) ^ u32::from(selected.reversed),
        );
        let selected_approach = selected_part
            .piece
            .approach_spans
            .contains(&((selected_dart / 2) as usize));
        let base = if selected_approach && !matches!(sampling, SpanSampling::Original(_)) {
            self.guard_interval_cover(
                selected_part,
                selected_dart,
                limits.each_ref().map(SourceSampleParameter::parameter),
            )?
        } else {
            let Some(base) = selected_part.piece.view.source_interval_coordinate_cover(
                selected_dart,
                sampling,
                limits.each_ref(),
            )?
            else {
                return Ok(None);
            };
            if selected_approach {
                self.guard_source_box_cover(selected_part, selected_dart, base)?
            } else {
                Some(base)
            }
        };
        let Some(common) = base else { return Ok(None) };
        let endpoints = limits.each_ref().map(|parameter| {
            self.parameter_sampler(span, sampling, parameter)
                .sample_exact_xy()
        });
        let [first, last] = endpoints;
        let endpoints = [first?, last?];
        let mut result = common;
        for item in uses {
            if std::ptr::eq(item, selected) {
                continue;
            }
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed),
            );
            let cover = if part.piece.approach_spans.contains(&((local / 2) as usize)) {
                self.guard_source_box_cover(part, local, common)?
            } else if selected_approach
                && matches!(
                    self.source.source_catalog().domain,
                    TopologyDomain::Spherical(_)
                )
                && !aligned_circle_interval(&part.piece.view, local, &endpoints)?
            {
                // A displaced chart approach need not project monotonically
                // onto a curved peer. Keep its complete native-carrier cover.
                part.piece.view.native_span_coordinate_cover(local)?
            } else {
                let parameters = endpoints.each_ref().map(|point| {
                    let point = original_point_near_span(&part.piece.view, local, point.clone())?;
                    part.piece
                        .view
                        .project_native_exact(local, &point)
                        .map(SourceSampleParameter::numerical)
                });
                let [first, last] = parameters;
                part.piece
                    .view
                    .source_interval_coordinate_cover(local, SpanSampling::Native, [
                        &first?, &last?,
                    ])?
            };
            let Some(cover) = cover else { return Ok(None) };
            result.include_bounds(cover);
        }
        super::super::source_placement::endpoint_cover(
            self,
            dart & !1,
            sampling,
            limits.each_ref(),
            Some(result),
        )
    }

    /// Field execution follows each authentic contributor's actual input.
    pub(super) fn span_field_sources(
        &self,
        span: usize,
        sampling: SpanSampling,
        parameter: &SourceSampleParameter,
        requests: &[RootRequest],
        mut visit: impl FnMut(&RootRequest, Point) -> Result<()>,
    ) -> Result<()> {
        if let Some(end) = parameter.event() {
            return self.visit_node_field_sources(self.span_endpoint(span, end), requests, visit);
        }
        let sampler = BankParameterSampler::new(self, span, sampling, parameter);
        let selected = sampler.selected_input()?;
        let alignment = sampler.native_alignment(*selected)?;
        for item in sampler.uses() {
            let input = sampler.input(*item);
            if !input.piece.original_span((input.dart / 2) as usize) {
                continue;
            }
            let ranges = input.piece.view.source_ranges(input.dart)?;
            let point = match &alignment {
                NativeAlignment::Position(point) if !std::ptr::eq(item, selected) => {
                    input.aligned_point(point)?
                },
                NativeAlignment::Position(_) | NativeAlignment::Identity => {
                    input.sample_exact_xy()?
                },
            };
            let point = Point::new_raw_xy(point[0].round()?, point[1].round()?);
            for request in requests {
                if ranges.iter().any(|(root, _)| *root == request.root()) {
                    visit(request, point)?;
                }
            }
        }
        Ok(())
    }

    /// Lend the actual canonical endpoint leaves and their interior input laws.
    ///
    /// The interval uses the current EVEN span gauge. Matching is by the same
    /// authentic carrier key as scalar sampling, never ordinal, Root or XY.
    pub(super) fn grid_input_intervals(
        &self,
        span: usize,
        sampling: SpanSampling,
        limits: [&SourceSampleParameter; 2],
        visit: &mut dyn FnMut(
            Option<super::super::sampling::GeometryCarrierKey>,
            super::super::source_placement::grid::SourceGridInterval,
        ) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        use super::super::source_placement::grid::{self, InputLaw, SourceGridInterval};
        use crate::collections::{HashMap, collection_hash_state};

        let dart = try_forward_dart(span)?;
        let [first, last] = grid::observe(self, dart, sampling, limits)?;
        let mut last = last.into_iter().map(Some).collect::<Vec<_>>();
        let uses = self.cells.span_uses(span);
        let mut positions =
            HashMap::with_capacity_and_hasher(uses.len(), collection_hash_state()?.clone());
        for item in uses {
            positions.insert(
                GeometryUseIdentity::span(item.span).carrier_key(),
                (item, None),
            );
        }
        for endpoint in &mut last {
            let carrier = endpoint.as_ref().expect("unconsumed endpoint").carrier();
            if let Some(entry) = positions.get_mut(&carrier) {
                entry.1 = Some(endpoint);
            }
        }
        let parameters = grid::sampler_parameters(self, dart, sampling, limits)?;
        // Only the recipe KIND is inspected here. This numerical placeholder is
        // never evaluated, observed, inserted, or given Event/field authority.
        let numerical = SourceSampleParameter::Parameter(ExactRational::zero());
        let inspector = BankParameterSampler::new(self, span, sampling, &numerical);
        let selected = inspector.selected_input()?;
        let alignment = inspector.native_alignment_law(*selected)?;
        let representative = inspector.input(*selected);
        let aligned_curve = match &alignment {
            NativeInputAlignment::Original => representative
                .piece
                .view
                .native_grid_curve(representative.dart)?,
            NativeInputAlignment::Identity | NativeInputAlignment::Unresolved => None,
        };
        for first in first {
            let key = first.carrier();
            let pair = positions.get_mut(&key).and_then(|(item, other)| {
                other
                    .as_deref_mut()?
                    .take()
                    .map(|endpoint| (*item, endpoint))
            });
            let Some((item, last_endpoint)) = pair else {
                if visit(key, SourceGridInterval::Unresolved).is_break() {
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                continue;
            };
            let input = inspector.input(*item);
            let aligned = match &alignment {
                NativeInputAlignment::Original if !std::ptr::eq(item, selected) => {
                    aligned_curve.as_ref()
                },
                NativeInputAlignment::Identity
                | NativeInputAlignment::Original
                | NativeInputAlignment::Unresolved => None,
            };
            let incomplete = matches!(&alignment, NativeInputAlignment::Unresolved)
                || (matches!(&alignment, NativeInputAlignment::Original)
                    && !std::ptr::eq(item, selected)
                    && aligned.is_none());
            let result = if let (false, Some(parameters)) = (incomplete, parameters.as_ref()) {
                let law = if input
                    .piece
                    .approach_spans
                    .contains(&((input.dart / 2) as usize))
                {
                    InputLaw::Approach {
                        points: input.piece.approach_ends(input.source, input.dart)?,
                        aligned,
                    }
                } else if let Some(curve) = aligned {
                    InputLaw::Aligned(curve)
                } else {
                    InputLaw::Ordinary
                };
                grid::classify(
                    &input.piece.view,
                    (input.dart, sampling, limits),
                    [first, last_endpoint],
                    parameters,
                    law,
                    &mut |fraction| {
                        super::super::source_placement::station(
                            self, dart, sampling, limits, fraction,
                        )
                    },
                )?
            } else {
                SourceGridInterval::Unresolved
            };
            if visit(key, result).is_break() {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        // A canonical leaf missing from the first endpoint is not absence.
        for endpoint in last.into_iter().flatten() {
            if visit(endpoint.carrier(), SourceGridInterval::Unresolved).is_break() {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }
}

/// A declared ordinary coordinate circle has a monotone native station order.
///
/// Straight approach endpoints establish its fixed coordinate; the peer's own
/// whole-curve owner must independently establish the same locus and sheet.
/// This lends an interval pullback, not equal scalar clocks or endpoint credit.
fn aligned_circle_interval(
    source: &impl RegionSource,
    dart: u32,
    points: &[[ExactRational; 2]; 2],
) -> Result<bool> {
    use super::coordinate_circle::SourceCircle;

    let circle = if points[0][0] == points[1][0] {
        SourceCircle::Meridian(points[0][0].clone())
    } else if points[0][1].is_zero() && points[1][1].is_zero() {
        SourceCircle::Equator
    } else {
        return Ok(false);
    };
    let ordinary = if points[0] == points[1] {
        circle.ordinary_point(
            source.source_catalog(),
            Point::new_raw_xy(points[0][0].round()?, points[0][1].round()?),
        )
    } else {
        circle.ordinary_limits(source.source_catalog(), points)?
    };
    Ok(ordinary && source.native_circle_inputs((dart / 2) as usize, &circle)?)
}

/// Operation-local geometry alignment, without changing the image's recipe.
pub(super) enum NativeAlignment {
    Identity,
    Position([ExactRational; 2]),
}

/// One actual input with independently retained source-positioning uncertainty.
struct AlignedInput<'source, C> {
    input: InputParameterSampler<'source, C>,
    point: &'source [ExactRational; 2],
}

impl<C: RegionSource> SourceSiteSampler for AlignedInput<'_, C> {
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        self.input.geometry_use_identity()
    }
    fn sample_xy(&self) -> Result<Point> {
        let point = self.sample_exact_xy()?;
        Ok(Point::new_raw_xy(point[0].round()?, point[1].round()?))
    }
    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        self.input.aligned_point(self.point)
    }
    fn positioning(&self) -> SourcePositioning<'_> {
        if self.input.positioning().is_one_sided() {
            SourcePositioning::OneSided(self)
        } else {
            SourcePositioning::Native
        }
    }
}

impl<C: RegionSource> SourcePositioningEnclosure for AlignedInput<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        let point = self.sample_exact_xy()?;
        let mut bounds = SourcePositionBounds {
            lower: point.clone(),
            upper: point,
        };
        if self.input.positioning().is_one_sided() {
            // The shared station determines this guard's OWN affine fraction.
            // Transport both endpoint uncertainties with that fraction, rather
            // than borrowing the ray's clock or retaining the whole carrier.
            let parameter =
                SourceSampleParameter::numerical(self.input.aligned_guard_fraction(self.point)?);
            let aligned = InputParameterSampler {
                piece: self.input.piece,
                source: self.input.source,
                dart: self.input.dart,
                sampling: SpanSampling::Native,
                parameter: &parameter,
            };
            let Some(endpoint) = source_position_bounds(&aligned)? else {
                return Ok(None);
            };
            bounds.include(endpoint)?;
        }
        Ok(Some(bounds))
    }
}

impl<C: RegionSource> SourceSiteSampler for BankParameterSampler<'_, C> {
    fn bank_piece(&self) -> Result<Option<usize>> {
        Ok(Some(super::LocatedPiece::span_ordinal(
            &self.source.pieces,
            self.selected_input()?.span,
        )))
    }
    fn sample_xy(&self) -> Result<Point> {
        let [x, y] = self.sample_exact_xy()?;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        self.input(*self.selected_input()?).sample_exact_xy()
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        let one_sided = self.parameter.event().map_or_else(
            || {
                self.uses
                    .iter()
                    .any(|&item| self.input(item).positioning().is_one_sided())
            },
            |end| {
                let node = self.source.span_endpoint(self.span, end);
                self.source.site_sampler(node).positioning().is_one_sided()
            },
        );
        if one_sided {
            SourcePositioning::OneSided(self)
        } else {
            SourcePositioning::Native
        }
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        let uses = self.uses;
        let selected = self.selected_input()?;
        let alignment = self.native_alignment(*selected)?;
        for item in std::iter::once(selected)
            .chain(uses.iter().filter(|&item| !std::ptr::eq(item, selected)))
        {
            let input = self.input(*item);
            let identity = self.use_identity(*item, &input);
            // One directed span use is one leaf, including an authentic
            // root-free guard. Node-wide incident uses are enumerated by the
            // actual node sampler, not duplicated into each span's leaf set.
            let progress = if std::ptr::eq(item, selected) {
                visit(&IdentifiedGeometryUse {
                    sampler: &input,
                    identity,
                })
            } else {
                match &alignment {
                    NativeAlignment::Identity => visit(&IdentifiedGeometryUse {
                        sampler: &input,
                        identity,
                    }),
                    NativeAlignment::Position(point) => visit(&IdentifiedGeometryUse {
                        sampler: &AlignedInput { input, point },
                        identity,
                    }),
                }
            };
            if progress.is_break() {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }
}

impl<C: RegionSource> SourcePositioningEnclosure for BankParameterSampler<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        if let Some(end) = self.parameter.event() {
            let node = self.source.span_endpoint(self.span, end);
            // The span chooses its authentic event input, while the shared
            // geometric node retains ALL incident positioning obligations.
            return source_position_bounds(&self.source.site_sampler(node));
        }
        let mut result: Option<SourcePositionBounds> = None;
        let traversal = super::super::sampling::try_visit_geometry_uses(self, |input| {
            let Some(bounds) = source_position_bounds(input)? else {
                return Ok(std::ops::ControlFlow::Break(()));
            };
            if let Some(result) = &mut result {
                result.include(bounds)?;
            } else {
                result = Some(bounds);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(if traversal.is_break() { None } else { result })
    }
}

/// Preserve an original's exact coordinates while choosing this use's source lift.
///
/// Cartesian and held-factor spherical coordinates remain literal. Chart views
/// and conventional spherical axes may change an exact declared period count;
/// a nomination never supplies coordinates or another original's pole gauge.
pub(in crate::geometry::space_conversion::regions) fn original_point_near_span(
    source: &(impl RegionSource + ?Sized),
    dart: u32,
    point: [ExactRational; 2],
) -> Result<[ExactRational; 2]> {
    let frame = match source.source_catalog().domain {
        TopologyDomain::Cartesian => return Ok(point),
        TopologyDomain::Spherical(frame)
            if frame.longitude().unit().recognized_period().is_none() =>
        {
            // A held-factor longitude has no exact rounded native-period alias.
            // Keep the immutable evaluator's actual input rather than move its ray.
            return Ok(point);
        },
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
    };
    let anchor = source.source_exact_site(source.dart_endpoint(dart, false))?;
    original_point_near_anchor(frame, &anchor, point)
}

/// Choose the nearest exact native-period spelling, preserving all other axes.
pub(in crate::geometry::space_conversion::regions) fn original_point_near_anchor(
    frame: crate::geographic::GeographicFrame,
    anchor: &[ExactRational; 2],
    point: [ExactRational; 2],
) -> Result<[ExactRational; 2]> {
    let [longitude, latitude] = point;
    Ok([
        original_longitude_near_anchor(frame, &anchor[0], &longitude)?,
        latitude,
    ])
}

/// Read the nearest exact native-period longitude without copying the input.
pub(in crate::geometry::space_conversion::regions) fn original_longitude_near_anchor(
    frame: crate::geographic::GeographicFrame,
    anchor: &ExactRational,
    longitude: &ExactRational,
) -> Result<ExactRational> {
    let period = ExactRational::from_f64(frame.longitude().period());
    let displacement = anchor.try_subtract(longitude)?.try_quotient(&period)?;
    let (numerator, denominator) = displacement.components();
    let turns = numerator.nearest_integer_quotient_ties_to_zero(denominator)?;
    longitude.try_add(&period.try_product(&ExactRational::from_dyadic(turns))?)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::super::{
        BankAssembly, BankSite, GuardSiteSample, InterfaceAxis, SourceRestrictionDrawing,
    };
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::ordinates::RootCatalog;
    use crate::geometry::space::{DirectedRegionAdmission, Space};
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::space_conversion::regions::sampling::visit_geometry_inputs;
    use crate::geometry::topology::SelectedChartCut;
    use crate::geometry::{ExpansionBudget, OriginalSource, SourceArcContext};

    #[test]
    fn grid_input_loans_keep_independent_chart_guard_sheets_and_missing_uses() {
        use super::super::super::source_placement::grid::SourceGridInterval;
        use super::super::BankPieceBindings;
        use crate::geometry::CoordinateAxes;

        let frame = crate::geographic::GeographicFrame::crs84();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION ZM(\
             POLYGON((-1 -1 1 10,1 -1 2 20,1 1 3 30,-1 1 4 40,-1 -1 1 10)),\
             LINESTRING(0 -1 11 101,0 1 23 205))",
        )
        .unwrap();
        let input = DirectedRegionAdmission::default()
            .admit(&input)
            .expect("the geographic polygon selects its directed interior");
        let OriginalSource::Chart(original) = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[input],
            &mut ExpansionBudget::for_input("grid carrier sheets", "original records"),
        )
        .unwrap() else {
            unreachable!()
        };
        let original =
            std::sync::Arc::new(SelectedChartCut::open_complete_chart(original).unwrap());
        for missing in [false, true] {
            let view = DerivedBankView::build_shared(std::sync::Arc::clone(&original), |source| {
                let mut pieces = Vec::new();
                for (index, bounds) in [
                    Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                    Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
                ]
                .into_iter()
                .enumerate()
                {
                    pieces.push(BankPiece::restrict(
                        source,
                        bounds,
                        &source.row_selection(0)?,
                        |_, window| {
                            let mut bindings = BankPieceBindings::default();
                            if index == 0 {
                                for span in 0..window.span_count() {
                                    let nodes = window.span_nodes(span);
                                    let points =
                                        nodes.map(|node| window.source_exact_site(node).unwrap());
                                    if !points.iter().all(|point| point[0].is_zero()) {
                                        continue;
                                    }
                                    bindings.approach_spans.insert(span);
                                    for (node, mut point) in nodes.into_iter().zip(points) {
                                        point[0] = ExactRational::from_f64(360.0);
                                        let bounds = (!(missing
                                            && point[1] == ExactRational::from_f64(-1.0)))
                                        .then(|| SourcePositionBounds {
                                            lower: point.clone(),
                                            upper: point.clone(),
                                        });
                                        bindings.sites.insert(
                                            node,
                                            BankSite::Guard(GuardSiteSample::at(point, bounds)),
                                        );
                                    }
                                }
                            }
                            Ok(bindings)
                        },
                    )?);
                }
                let mut assembly = BankAssembly::disjoint(pieces);
                // This source-qualified interface uses the two exact native
                // spellings0 and360; no target coordinate equality is consulted.
                assert!(assembly.try_identify_interface(
                    [0, 1],
                    InterfaceAxis::X,
                    &ExactRational::zero(),
                    [&ExactRational::from_f64(-1.0), &ExactRational::one()],
                )?);
                Ok(assembly)
            })
            .unwrap();
            let span = (0..view.span_count())
                .find(|&span| {
                    view.cells.span_uses(span).len() == 2
                        && view
                            .span_nodes(span)
                            .into_iter()
                            .all(|node| view.source_exact_site(node).unwrap()[0].is_zero())
                        && view.span_nodes(span).into_iter().any(|node| {
                            view.source_exact_site(node).unwrap()[1]
                                == ExactRational::from_f64(-1.0)
                        })
                        && !view
                            .source_ranges((span as u32).wrapping_mul(2))
                            .unwrap()
                            .is_empty()
                })
                .unwrap();
            let counts = (view.node_count(), view.span_count());
            let limits = [0.25, 0.75]
                .map(|value| SourceSampleParameter::Parameter(ExactRational::from_f64(value)));
            let mut observed = Vec::new();
            assert!(
                view.parameter_sampler(span, SpanSampling::Native, &limits[0])
                    .visit_geometry_uses(&mut |leaf| {
                        observed.push((
                            leaf.geometry_use_identity().carrier_key(),
                            leaf.sample_exact_xy().unwrap()[0].round().unwrap(),
                        ));
                        std::ops::ControlFlow::Continue(())
                    })
                    .unwrap()
                    .is_continue()
            );
            assert_eq!(observed.len(), 2);
            assert_ne!(observed[0].0, observed[1].0);
            let mut visits = Vec::new();
            assert!(view.visit_grid_input_intervals(
                span,SpanSampling::Native,[&limits[0],&limits[1]],&mut|key,result|{
                    let(_,longitude)=observed.iter().find(|(candidate,_)|*candidate==key).unwrap();
                    let same = crate::geometry::same_topological_coordinate;
                    let shifted = same(*longitude, 360.0);
                    if missing&&shifted{
                        assert!(matches!(result,SourceGridInterval::Unresolved));
                    }else{
                        let SourceGridInterval::Straight(segment)=result else{
                            panic!("each declared native/linear input retains its complete sheet law")
                        };
                        assert!(segment.points().iter().all(|point|same(point[0].round().unwrap(), *longitude)));
                        for endpoint in segment.endpoints(){
                            assert_eq!(endpoint.geometry_use_identity().carrier_key(),key);
                            assert_eq!(endpoint.positioning().is_one_sided(), shifted);
                            assert!(source_position_bounds(endpoint).unwrap().is_some());
                        }
                    }
                    visits.push(key);std::ops::ControlFlow::Continue(())
                },
            ).unwrap().is_continue());
            assert_eq!(visits.len(), 2, "a missing carrier is explicitly visited");
            assert_ne!(visits[0], visits[1]);
            assert_eq!((view.node_count(), view.span_count()), counts);
            let mut stops = 0;
            assert!(
                view.visit_grid_input_intervals(
                    span,
                    SpanSampling::Native,
                    [&limits[0], &limits[1]],
                    &mut |_, _| {
                        stops += 1;
                        std::ops::ControlFlow::Break(())
                    },
                )
                .unwrap()
                .is_break()
            );
            assert_eq!(stops, 1);
            assert!(
                view.request_nodes(&view.span_nodes(span), CoordinateAxes::XYZM)
                    .unwrap()
                    .iter()
                    .any(|row| !row.requests.is_empty()),
                "the actual original keeps field eligibility"
            );
        }
    }

    #[test]
    fn chart_approach_grid_splits_insert_the_issued_station_with_all_inputs() {
        use super::super::super::source_placement::grid::SourceGridInterval;
        use super::super::BankPieceBindings;
        use crate::geometry::CoordinateAxes;
        use crate::geometry::space_conversion::ConversionPrecision;
        use crate::geometry::space_conversion::regions::MappedRegion;
        let frame = crate::geographic::GeographicFrame::crs84();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION ZM(POLYGON((-1 0 1 10,1 0 2 20,1 1 3 30,-1 1 4 40,-1 0 1 10)),LINESTRING(0 0 11 101,0 1 23 205))",
        )
        .unwrap();
        let input = DirectedRegionAdmission::default()
            .admit(&input)
            .expect("the geographic polygon selects its directed interior");
        let OriginalSource::Chart(original) = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[input],
            &mut ExpansionBudget::for_input("approach clamp", "original line"),
        )
        .unwrap() else {
            unreachable!()
        };
        let original =
            std::sync::Arc::new(SelectedChartCut::open_complete_chart(original).unwrap());
        let view = DerivedBankView::build_shared(std::sync::Arc::clone(&original), |source| {
            let mut pieces = Vec::with_capacity(2);
            for (index, bounds) in [
                Bounds::new_raw(-1.0, -1.0, 0.0, 2.0),
                Bounds::new_raw(0.0, -1.0, 1.0, 2.0),
            ]
            .into_iter()
            .enumerate()
            {
                pieces.push(BankPiece::restrict(
                    source,
                    bounds,
                    &source.row_selection(0)?,
                    |_, window| {
                        let mut bindings = BankPieceBindings::default();
                        if index == 0 {
                            for span in 0..window.span_count() {
                                let dart = (span as u32).wrapping_mul(2);
                                if window.source_ranges(dart)?.is_empty() {
                                    continue;
                                }
                                if !window.span_nodes(span).into_iter().all(|node| {
                                    window.source_exact_site(node).unwrap()[0].is_zero()
                                }) {
                                    continue;
                                }
                                bindings.approach_spans.insert(span);
                                for node in window.span_nodes(span) {
                                    let logical = window.source_exact_site(node)?;
                                    let mut point = logical.clone();
                                    point[1] = ExactRational::from_f64(0.25).try_add(
                                        &logical[1].try_product(&ExactRational::from_f64(0.5))?,
                                    )?;
                                    let lower = [
                                        point[0].clone(),
                                        if logical[1].try_cmp(&point[1])?.is_lt() {
                                            logical[1].clone()
                                        } else {
                                            point[1].clone()
                                        },
                                    ];
                                    let upper = [
                                        point[0].clone(),
                                        if logical[1].try_cmp(&point[1])?.is_gt() {
                                            logical[1].clone()
                                        } else {
                                            point[1].clone()
                                        },
                                    ];
                                    bindings.sites.insert(
                                        node,
                                        BankSite::Guard(GuardSiteSample::at(
                                            point,
                                            Some(SourcePositionBounds { lower, upper }),
                                        )),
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
                [&ExactRational::zero(), &ExactRational::one()]
            )?);
            Ok(assembly)
        })
        .unwrap();
        let span = (0..view.span_count())
            .find(|&span| {
                view.cells.span_uses(span).len() == 2
                    && !view
                        .source_ranges((span as u32).wrapping_mul(2))
                        .unwrap()
                        .is_empty()
            })
            .unwrap();
        let dart = (span as u32).wrapping_mul(2);
        let root = view.source_ranges(dart).unwrap()[0].0;
        let start = SourceSampleParameter::Parameter(ExactRational::zero());
        let native_reversed = view
            .parameter_sampler(span, SpanSampling::Native, &start)
            .sample_exact_xy()
            .unwrap()[1]
            .is_one();
        let mut guard = None;
        assert!(
            view.parameter_sampler(span, SpanSampling::Native, &start)
                .visit_geometry_uses(&mut |leaf| {
                    let y = leaf.sample_exact_xy().unwrap()[1].clone();
                    if y == ExactRational::from_f64(0.25) || y == ExactRational::from_f64(0.75) {
                        guard = Some(leaf.geometry_use_identity().carrier_key());
                    }
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        let guard = guard.expect("the actual inset approach is an independent carrier use");
        let context =
            SourceArcContext::<crate::crs::GeodesicMetric>::new(TopologyDomain::Chart(frame), None);
        let precision = ConversionPrecision::Metric {
            tolerance: 1.0,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("grid split insertion", "publication");
        budget.add(budget.remaining()).unwrap();
        let spent = budget.used();
        let mut mapped = MappedRegion::native_source_chart(
            &view,
            frame,
            CoordinateAxes::XYZM,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        for sampling in [SpanSampling::Native, SpanSampling::Original(root)] {
            let reversed = matches!(sampling, SpanSampling::Native) && native_reversed;
            for (parameter, expected) in [(0.125, 0.25), (0.5, 0.5), (0.875, 0.75)] {
                let expected = if reversed { 1.0 - expected } else { expected };
                let recipe = SourceSampleParameter::Parameter(ExactRational::from_f64(parameter));
                let mut seen = false;
                assert!(
                    view.parameter_sampler(span, sampling, &recipe)
                        .visit_geometry_uses(&mut |leaf| {
                            if leaf.geometry_use_identity().carrier_key() == guard {
                                assert_eq!(
                                    leaf.sample_exact_xy().unwrap()[1],
                                    ExactRational::from_f64(expected)
                                );
                                seen = true;
                            }
                            std::ops::ControlFlow::Continue(())
                        })
                        .unwrap()
                        .is_continue()
                );
                assert!(
                    seen,
                    "the actual input evaluation reaches both clamped pieces and the interior"
                );
            }
            for (limits, split_y, constant) in [
                ([0.0, 1.0], Some(0.25), None),
                ([1.0, 0.0], Some(0.75), None),
                ([0.375, 0.625], None, None),
                ([0.0, 0.125], None, Some(0.25)),
            ] {
                let limits =
                    limits.map(|v| SourceSampleParameter::Parameter(ExactRational::from_f64(v)));
                let mut visits = 0;
                assert!(view.visit_grid_input_intervals(span,sampling,[&limits[0],&limits[1]],&mut|key,result| {
                    visits+=1;
                    if key==guard {
                        if let Some(expected)=split_y {
                            let expected=if reversed {1.0-expected}else{expected};
                            let SourceGridInterval::Split(station)=result else {
                                panic!("an interior clamp transition needs its authentic source station")
                            };
                            assert!(station.event().is_none());
                            assert!(view.parameter_sampler(span,sampling,&station).visit_geometry_uses(&mut|leaf| {
                                assert_eq!(leaf.sample_exact_xy().unwrap()[1],ExactRational::from_f64(expected));
                                std::ops::ControlFlow::Continue(())
                            }).unwrap().is_continue());
                             if matches!(sampling, SpanSampling::Native) {
                                 let before = mapped.image.points().len();
                                 assert!(mapped.insert_source_station(span, sampling, None, &station).is_err(),
                                     "an unassociated singleton cannot consume a sewn input's nomination");
                                 assert_eq!(mapped.image.points().len(), before);
                                 assert!(mapped.insert_source_station(span, sampling, key, &station)
                                     .unwrap().geometry_changed());
                                 let image = mapped.image.span(span).unwrap();
                                 let port = image.samples.iter().find(|sample| sample.parameter == station).unwrap().port;
                                 assert_eq!(mapped.image.point(port).y, expected,
                                     "the actual split clock reaches the issuing approach transition");
                                 let row = mapped.image.port_request_row(port);
                                 assert_eq!(row.axes, CoordinateAxes::XYZM);
                                 assert!(!row.requests.is_empty(), "the original line's field authority survives insertion");
                                 assert!(!mapped.insert_source_station(span, sampling, key, &station)
                                     .unwrap().advanced(), "an unchanged issued station is not progress");
                                 assert_eq!(mapped.image.points().len(), before + 1);
                                 assert_eq!(mapped.budget.used(), spent,
                                     "proof-only insertion cannot spend exhausted publication accounts");
                             }
                        } else {
                            let SourceGridInterval::Straight(segment)=result else {
                                panic!("one closed clamp region retains its actual affine law")
                            };
                            if let Some(value)=constant {
                                let value=if reversed {1.0-value}else{value};
                                assert!(segment.points().iter().all(|p|p[1]==ExactRational::from_f64(value)));
                            }
                        }
                    } else {
                        assert!(matches!(result,SourceGridInterval::Straight(_)));
                    }
                    std::ops::ControlFlow::Continue(())
                }).unwrap().is_continue());
                assert_eq!(visits, 2, "both actual carriers remain mandatory");
            }
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical restriction or CRS metadata"
    )]
    fn sewn_native_ray_and_linear_guard_use_one_geometric_station_not_one_local_fraction() {
        use super::super::super::source_location::OriginalSampleProjection;
        use crate::geometry::ordinates::RootId;
        use crate::geometry::space::GeometryModel;

        let frame = crate::geographic::GeographicFrame::crs84();
        let input = crate::io::parse_wkt("LINESTRING ZM(0 0 11 101,0 30 23 205)").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            std::slice::from_ref(&input),
            &mut ExpansionBudget::for_input("source alignment", "original records"),
        )
        .unwrap();
        let OriginalSource::Spherical(native) = &original else {
            unreachable!()
        };
        let space = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let metric = || transform.source_metric();
        let context = SourceArcContext::new(TopologyDomain::Spherical(frame), Some(&metric as &_));
        let view = DerivedBankView::build_shared(std::sync::Arc::clone(native), |source| {
            let mut pieces = Vec::new();
            for bounds in [
                Bounds::new_raw(-10.0, -10.0, 0.0, 40.0),
                Bounds::new_raw(0.0, -10.0, 10.0, 40.0),
            ] {
                let window = super::super::super::spherical_window::SphericalWindowSource::build(
                    std::sync::Arc::clone(source),
                    &[bounds],
                    input.axes(),
                    &context,
                    transform.precision().unwrap(),
                    &mut ExpansionBudget::new("to_space", "native and linear source uses"),
                )?;
                let view = SourceRestrictionDrawing::Spherical(window)
                    .with_source(std::sync::Arc::clone(source));
                pieces.push(BankPiece {
                    view,
                    bindings: BTreeMap::new(),
                    approach_spans: BTreeSet::new(),
                });
            }
            // The left closure is source-free; the actual original support is
            // retained by the right piece. Put the guard FIRST deliberately.
            let mut converted = 0;
            for span in 0..pieces[0].view.span_count() {
                let dart = (span as u32).wrapping_mul(2);
                if pieces[0].view.source_ranges(dart)?.is_empty() {
                    continue;
                }
                let nodes = pieces[0].view.span_nodes(span);
                let points = [
                    pieces[0].view.source_exact_site(nodes[0])?,
                    pieces[0].view.source_exact_site(nodes[1])?,
                ];
                if !points.iter().all(|point| point[0].is_zero()) {
                    continue;
                }
                converted += 1;
                pieces[0].approach_spans.insert(span);
                for (node, point) in nodes.into_iter().zip(points) {
                    pieces[0].bindings.insert(
                        node,
                        BankSite::Guard(GuardSiteSample::at(
                            point.clone(),
                            Some(SourcePositionBounds {
                                lower: point.clone(),
                                upper: point,
                            }),
                        )),
                    );
                }
            }
            assert!(
                converted > 0,
                "the control includes a real linear closure over a native meridian"
            );
            let mut assembly = BankAssembly::disjoint(pieces);
            assert!(
                assembly.try_identify_interface(
                    [0, 1],
                    InterfaceAxis::X,
                    &ExactRational::zero(),
                    [
                        &ExactRational::from_f64(-10.0),
                        &ExactRational::from_f64(40.0)
                    ],
                )?,
                "the same known source boundary has opposite exterior subdivisions"
            );
            Ok(assembly)
        })
        .unwrap();
        let span = (0..view.span_count())
            .find(|span| {
                view.cells.span_uses(*span).len() > 1
                    && !view
                        .source_ranges((*span as u32).wrapping_mul(2))
                        .unwrap()
                        .is_empty()
            })
            .unwrap();
        let dart = (span as u32).wrapping_mul(2);
        assert!(
            !view.is_axis_guard(dart) && !view.is_axis_guard(dart ^ 1),
            "the first linear guard does not waive the other use's original fields or work",
        );
        let mut original_uses = 0;
        let projection = view
            .visit_original_native_intervals(dart, |_| {
                original_uses += 1;
                Ok(())
            })
            .unwrap();
        assert!(matches!(projection, OriginalSampleProjection::Complete));
        assert_eq!(
            original_uses, 1,
            "only the right use retains original support"
        );
        let guard = (0..view.span_count())
            .find(|&span| {
                if view.cells.span_uses(span).len() != 2
                    || !view
                        .source_ranges((span as u32).wrapping_mul(2))
                        .unwrap()
                        .is_empty()
                {
                    return false;
                }
                let points = view
                    .span_nodes(span)
                    .map(|node| view.source_site(node).unwrap());
                points.iter().all(|point| point.x == 0.0)
                    && (points.iter().all(|point| point.y <= 0.0)
                        || points.iter().all(|point| point.y >= 30.0))
            })
            .expect("the same interface has a paired source-free axis segment beyond the original");
        let guard_dart = (guard as u32).wrapping_mul(2);
        assert!(view.is_axis_guard(guard_dart));
        assert!(view.is_axis_guard(guard_dart ^ 1));
        let root = RootId::from_index(0);
        let mut curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
            RootCatalog::source_root(view.source_catalog(), root).unwrap(),
            None,
        )
        .unwrap();
        let nodes = (0..view.node_count())
            .map(|node| node as u32)
            .collect::<Vec<_>>();
        let fields = view
            .request_nodes(&nodes, crate::geometry::CoordinateAxes::XYZM)
            .unwrap()
            .into_iter()
            .flat_map(|row| row.requests)
            .filter(|request| {
                request.root() == root
                    && (request.parameter().is_zero()
                        || *request.parameter() == ExactRational::one())
            })
            .map(|request| {
                curve
                    .sample_ordinates(request.parameter().round().unwrap())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            fields
                .iter()
                .any(|(z, m)| z.0 == Some(11.0) && m.0 == Some(101.0))
        );
        assert!(
            fields
                .iter()
                .any(|(z, m)| z.0 == Some(23.0) && m.0 == Some(205.0))
        );
        let thirds = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let parameter = SourceSampleParameter::Parameter(thirds);
        let sampler = view.parameter_sampler(span, SpanSampling::Native, &parameter);
        let ends = view
            .span_nodes(span)
            .map(|node| view.source_site(node).unwrap().y.to_radians());
        let expected = (2.0 * ends[0].sin() + ends[1].sin())
            .atan2(2.0 * ends[0].cos() + ends[1].cos())
            .to_degrees();
        let linear = (2.0 * ends[0] + ends[1]).to_degrees() / 3.0;
        assert!(
            (expected - linear).abs() > 0.05,
            "the two parameter laws are materially different"
        );
        let mut points = Vec::new();
        visit_geometry_inputs(&sampler, |point| points.push(point)).unwrap();
        assert_eq!(points.len(), 2);
        for point in points {
            assert!(
                (point.y - expected).abs() < 1e-12,
                "each actual input must locate the anchored station, not copy its native fraction"
            );
            assert_eq!(
                point.axes(),
                crate::geometry::CoordinateAxes::XY,
                "geometry alignment creates no original Z/M record"
            );
        }
        let cover = |low, high| {
            view.source_interval_coordinate_cover(dart, SpanSampling::Native, [
                &SourceSampleParameter::Parameter(ExactRational::from_f64(low)),
                &SourceSampleParameter::Parameter(ExactRational::from_f64(high)),
            ])
            .unwrap()
            .expect("every independent curve/guard use has a complete finite cover")
        };
        let wide = cover(0.25, 0.75);
        let narrow = cover(0.49, 0.51);
        assert!(narrow.maxy() - narrow.miny() < (wide.maxy() - wide.miny()) * 0.1);
    }
}
