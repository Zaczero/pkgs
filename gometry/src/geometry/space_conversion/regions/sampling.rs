//! Source-only evaluation recipes shared by world, lookup and tile images.
//!
//! A logical incidence site need not be the point executed for a one-sided bank.
//! Recipes belong to their source view; the caller still owns coordinate
//! execution, original-recipient fields and the final held-operation guard.

use super::{RegionSource, SpanSampling};
use crate::error::Result;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::{Bounds, ExactRational, Point};

/// An authentic approach sample on an existing native source-view carrier.
///
/// All parameters belong to `dart`, not to a catalog root or mapped chord.
/// `cut` names the logical cut; `parameter` is the actual source sample.
/// The side is retained by the actual sample relative to `cut`, not a second
/// independently mutable side flag. `bracket` retains positioning uncertainty
/// and does not qualify an
/// original endpoint or M. The cut producer owns branch and same-bank original
/// field bindings; this recipe contains no operation, reader or target sample.
#[derive(Clone)]
pub(super) struct SourceBankSample {
    pub(super) dart: u32,
    pub(super) cut: ExactRational,
    pub(super) parameter: ExactRational,
    pub(super) bracket: [ExactRational; 2],
}

/// Complete positioning enclosure in the unchanged SOURCE frame and its units.
///
/// Exact extrema survive a subsequent affine conditioning operation; narrowing
/// the absolute coordinates first can destroy a useful local enclosure.
#[derive(Clone)]
pub(in crate::geometry::space_conversion) struct SourcePositionBounds {
    pub(super) lower: [ExactRational; 2],
    pub(super) upper: [ExactRational; 2],
}

impl SourcePositionBounds {
    /// Enclose both exact positions without rounding or assuming either axis
    /// has the points in increasing order.
    pub(super) fn from_points(points: [[ExactRational; 2]; 2]) -> Result<Self> {
        let [mut lower, mut upper] = points;
        for (low, high) in lower.iter_mut().zip(&mut upper) {
            if low.try_cmp(high)?.is_gt() {
                std::mem::swap(low, high);
            }
        }
        Ok(Self { lower, upper })
    }

    /// Widen this source enclosure to include another complete enclosure.
    /// Failure leaves an ordered enclosure, but not necessarily their union.
    pub(super) fn include(&mut self, other: Self) -> Result<()> {
        let candidate = other.lower.into_iter().zip(other.upper);
        for ((lower, upper), (next_lower, next_upper)) in
            self.lower.iter_mut().zip(&mut self.upper).zip(candidate)
        {
            let lower_order = next_lower.try_cmp(lower)?;
            let upper_order = next_upper.try_cmp(upper)?;
            if lower_order.is_lt() {
                *lower = next_lower;
            }
            if upper_order.is_gt() {
                *upper = next_upper;
            }
        }
        Ok(())
    }

    fn from_native(bounds: Bounds) -> Option<Self> {
        [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
            .iter()
            .all(|value| value.is_finite())
            .then(|| Self {
                lower: [bounds.minx(), bounds.miny()].map(ExactRational::from_f64),
                upper: [bounds.maxx(), bounds.maxy()].map(ExactRational::from_f64),
            })
    }
}

/// Borrowed complete source-positioning enclosure for a constructed recipe.
pub(in crate::geometry::space_conversion) trait SourcePositioningEnclosure {
    /// Complete directed uncertainty; unavailable evidence remains unknown.
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>>;
}

/// Native sampling or a constructed recipe with its positioning capability.
///
/// The borrowed payload keeps unavailable one-sided evidence distinct from
/// ordinary zero additional uncertainty. Querying its bounds is lazy, so status
/// checks do not reconstruct a carrier cover or allocate ordinary-node state.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion) enum SourcePositioning<'source> {
    Native,
    OneSided(&'source dyn SourcePositioningEnclosure),
}

impl<'source> SourcePositioning<'source> {
    pub(super) const fn is_one_sided(self) -> bool {
        matches!(self, Self::OneSided(_))
    }
    /// Additional source uncertainty, independently of its provenance.
    pub(super) fn enclosure(self) -> Option<&'source dyn SourcePositioningEnclosure> {
        match self {
            Self::Native => None,
            Self::OneSided(bounds) => Some(bounds),
        }
    }
}

/// Native points are exact source positions; constructed positioning is lent lazily.
pub(super) fn source_position_bounds(
    sampler: &(impl SourceSiteSampler + ?Sized),
) -> Result<Option<SourcePositionBounds>> {
    match sampler.positioning() {
        SourcePositioning::Native => {
            let point = sampler.sample_exact_xy()?;
            Ok(Some(SourcePositionBounds {
                lower: point.clone(),
                upper: point,
            }))
        },
        SourcePositioning::OneSided(positioning) => positioning.source_bounds(),
    }
}

/// Complete exact-coordinate hull of every actual directed geometry input.
///
/// Native status concerns the selected input's uncertainty; it does not say
/// another sewn input has the same native coordinate spelling.
pub(super) fn geometry_use_position_bounds(
    sampler: &(impl SourceSiteSampler + ?Sized),
) -> Result<Option<SourcePositionBounds>> {
    let mut result: Option<SourcePositionBounds> = None;
    let mut missing = false;
    try_for_each_geometry_use(sampler, |input| {
        let Some(bounds) = source_position_bounds(input)? else {
            missing = true;
            return Ok(());
        };
        if let Some(current) = &mut result {
            current.include(bounds)?;
        } else {
            result = Some(bounds);
        }
        Ok(())
    })?;
    Ok(if missing { None } else { result })
}

/// One authentic input leaf in the CURRENT source view, not an original address.
///
/// Keys are comparable only within the same live source image. Replacing the
/// source retires them with its observations. Equal XY, roots, labels and
/// enumeration positions do not establish this identity.
/// A key identifies an input use, not equal recipes or permission to reuse an
/// observation at a different station; the caller retains that source proof.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::geometry::space_conversion) struct GeometryObservationKey {
    /// Actual current input owner, independently of its original catalog uses.
    origin: GeometryUseOrigin,
    /// Stable sample slot within one sparse node binding; ordinary inputs use0.
    branch: usize,
}

/// A current input carrier, stable between stations of its named sewn span.
///
/// Direction remains in the source sampler. This key matches independent input
/// traversals across stations, not endpoint nodes or immutable original roots.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(in crate::geometry::space_conversion) struct GeometryCarrierKey(usize);

/// Owning namespace of an observation leaf before any target execution.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum GeometryUseOrigin {
    /// One ordinary leaf in the enclosing sampler's existing source context.
    Singleton,
    /// Flat current piece-node origin, before source node sewing.
    Node(u32),
    /// Flat current piece-span input, before source span sewing.
    Span(usize),
}

/// Source-issued observation identity and optional interval traversal identity.
///
/// An Event lends its actual node observation key AND its incident carrier key.
/// Keeping those concepts distinct permits endpoint-port reuse without equating
/// different endpoint nodes during a subsequent whole-interval check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry::space_conversion) struct GeometryUseIdentity {
    observation: GeometryObservationKey,
    carrier: Option<GeometryCarrierKey>,
}

impl GeometryUseIdentity {
    /// Ordinary one-use sampling requires no stored per-node identity or allocation.
    pub(super) const fn singleton() -> Self {
        Self::binding(0)
    }

    /// Lookup key for the already-executed authentic leaf at this current station.
    #[cfg(test)]
    pub(in crate::geometry::space_conversion) const fn observation_key(
        self,
    ) -> GeometryObservationKey {
        self.observation
    }

    /// Match this span's authentic input traversal at another source station.
    ///
    /// None denotes the ordinary singleton context or a node with no one incident
    /// traversal. It never authorizes guessing a pairing of multiple leaves.
    pub(in crate::geometry::space_conversion) const fn carrier_key(
        self,
    ) -> Option<GeometryCarrierKey> {
        self.carrier
    }

    /// Stable local sample slot before the node owner supplies its input namespace.
    pub(super) const fn binding(branch: usize) -> Self {
        Self {
            observation: GeometryObservationKey {
                origin: GeometryUseOrigin::Singleton,
                branch,
            },
            carrier: None,
        }
    }

    /// Attach the actual current input node to one sparse binding-sample slot.
    pub(super) const fn at_node(mut self, node: u32) -> Self {
        self.observation.origin = GeometryUseOrigin::Node(node);
        self
    }

    /// An interior leaf belongs to this actual current input carrier.
    pub(super) const fn span(span: usize) -> Self {
        Self {
            observation: GeometryObservationKey {
                origin: GeometryUseOrigin::Span(span),
                branch: 0,
            },
            carrier: Some(GeometryCarrierKey(span)),
        }
    }

    /// An endpoint leaf also belongs to the named current traversal.
    pub(super) const fn through_span(mut self, span: usize) -> Self {
        self.carrier = Some(GeometryCarrierKey(span));
        self
    }
}

/// A stack-only identity loan around one already-authentic geometric leaf.
///
/// Evaluation, positioning, Event and field distinctions stay with its sampler;
/// naming a leaf creates no coordinate execution or additional original use.
pub(super) struct IdentifiedGeometryUse<'source, S: ?Sized> {
    pub(super) sampler: &'source S,
    pub(super) identity: GeometryUseIdentity,
}

impl<S: SourceSiteSampler + ?Sized> SourceSiteSampler for IdentifiedGeometryUse<'_, S> {
    fn sample_xy(&self) -> Result<Point> {
        self.sampler.sample_xy()
    }
    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        self.sampler.sample_exact_xy()
    }
    fn positioning(&self) -> SourcePositioning<'_> {
        self.sampler.positioning()
    }
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        self.identity
    }
}

/// A lending source-site evaluator, without coordinate-operation authority.
///
/// Ordinary sites retain their working-native and exact-source paths. A derived
/// bank overrides the evaluator while leaving logical `source_site` and
/// `source_exact_site` unchanged for incidence and complete-source covers.
pub(in crate::geometry::space_conversion) trait SourceSiteSampler {
    /// Ordered source window that supplies this sample at a discontinuity.
    fn bank_piece(&self) -> Result<Option<usize>> {
        Ok(None)
    }
    /// Working-native evaluation of this recipe's actual source position.
    fn sample_xy(&self) -> Result<Point>;
    /// Source position before Cartesian absolute-coordinate narrowing.
    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]>;
    /// Native tie sampling or borrowed one-sided SOURCE-positioning evidence.
    fn positioning(&self) -> SourcePositioning<'_> {
        SourcePositioning::Native
    }
    /// Identity of a leaf lent by visit_geometry_uses, independent of visit order.
    ///
    /// Read this on EACH lent leaf, including the first already-observed
    /// representative. Aggregate samplers need not have a single leaf identity.
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        GeometryUseIdentity::singleton()
    }
    /// Lend the representative first, then every other authentic input leaf once.
    ///
    /// Enumeration performs no target execution and identifies leaves by their
    /// source-use identity, never coincident XY. The callback borrows each
    /// leaf's own evaluation recipe and SOURCE positioning. Break lets a generic
    /// mapper retain its original error without translating it to a source error.
    /// Ordinary native sites and root-free guards have one stack-only leaf.
    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        // `&Self` is sized even for a trait object. Its existing sampler
        // delegation keeps this default object safe without stored leaf data.
        Ok(visit(&self))
    }
}

/// Carry a typed break through the object-safe lender without extending leaf borrows.
/// Keep the source status separate so the consumer owns failure precedence.
pub(super) fn geometry_use_outcome<B>(
    sampler: &(impl SourceSiteSampler + ?Sized),
    mut visit: impl FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<B>,
) -> (Result<()>, Option<B>) {
    use std::ops::ControlFlow;

    let mut stopped = None;
    let source = sampler.visit_geometry_uses(&mut |leaf| match visit(leaf) {
        ControlFlow::Continue(()) => ControlFlow::Continue(()),
        ControlFlow::Break(value) => {
            stopped = Some(value);
            ControlFlow::Break(())
        },
    });
    if let Ok(status) = &source {
        debug_assert_eq!(status.is_break(), stopped.is_some());
    }
    (source.map(|_| ()), stopped)
}

/// Visit until a leaf returns a value or fails; a source enumeration error takes precedence.
pub(super) fn try_visit_geometry_uses<B>(
    sampler: &(impl SourceSiteSampler + ?Sized),
    mut visit: impl FnMut(&dyn SourceSiteSampler) -> Result<std::ops::ControlFlow<B>>,
) -> Result<std::ops::ControlFlow<B>> {
    use std::ops::ControlFlow;

    let (source, stopped) = geometry_use_outcome(sampler, |leaf| match visit(leaf) {
        Ok(ControlFlow::Continue(())) => ControlFlow::Continue(()),
        Ok(ControlFlow::Break(value)) => ControlFlow::Break(Ok(value)),
        Err(error) => ControlFlow::Break(Err(error)),
    });
    source?;
    stopped.map_or(Ok(ControlFlow::Continue(())), |value| {
        value.map(ControlFlow::Break)
    })
}

/// Visit every leaf in source order, stopping only on failure.
pub(super) fn try_for_each_geometry_use(
    sampler: &(impl SourceSiteSampler + ?Sized),
    mut visit: impl FnMut(&dyn SourceSiteSampler) -> Result<()>,
) -> Result<()> {
    use std::convert::Infallible;
    use std::ops::ControlFlow;

    match try_visit_geometry_uses::<Infallible>(sampler, |leaf| {
        visit(leaf).map(ControlFlow::Continue)
    })? {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(never) => match never {},
    }
}

/// Evaluate every authentic geometry input without inventing a representative.
///
/// This visits only source points; callers retain target execution and original
/// field authority. A leaf evaluation error aborts the complete visit.
pub(super) fn visit_geometry_inputs(
    sampler: &(impl SourceSiteSampler + ?Sized),
    mut visit: impl FnMut(Point),
) -> Result<()> {
    try_for_each_geometry_use(sampler, |leaf| {
        visit(leaf.sample_xy()?);
        Ok(())
    })
}

impl<S: SourceSiteSampler + ?Sized> SourceSiteSampler for &S {
    fn bank_piece(&self) -> Result<Option<usize>> {
        (**self).bank_piece()
    }
    fn sample_xy(&self) -> Result<Point> {
        (**self).sample_xy()
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        (**self).sample_exact_xy()
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        (**self).positioning()
    }

    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        (**self).geometry_use_identity()
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        (**self).visit_geometry_uses(visit)
    }
}

/// A stack-only ordinary site borrow; there is no stored per-node recipe.
pub(super) struct NativeSiteSampler<'source, C: ?Sized> {
    pub(super) source: &'source C,
    pub(super) node: u32,
}

impl<C: RegionSource + ?Sized> SourceSiteSampler for NativeSiteSampler<'_, C> {
    fn sample_xy(&self) -> Result<Point> {
        self.source.source_site(self.node)
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        self.source.source_exact_site(self.node)
    }
}

/// Borrow a bank recipe with the existing view which issued its native sampler.
///
/// A derived view supplies its underlying source here, rather than executing the
/// duplicated logical cut node or selecting a native child operation itself.
pub(super) struct BankSiteSampler<'source, C: ?Sized> {
    pub(super) source: &'source C,
    pub(super) sample: &'source SourceBankSample,
}

impl<C: RegionSource + ?Sized> SourceSiteSampler for BankSiteSampler<'_, C> {
    fn sample_xy(&self) -> Result<Point> {
        let [x, y] = self.sample_exact_xy()?;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        self.source
            .sample_native_fraction(self.sample.dart, &self.sample.parameter)
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        SourcePositioning::OneSided(self)
    }
}

impl<C: RegionSource + ?Sized> SourcePositioningEnclosure for BankSiteSampler<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        if matches!(
            self.source.source_catalog().domain,
            crate::geometry::TopologyDomain::Cartesian
        ) {
            // Cartesian native carriers are straight by their source model.
            // Angular/native nonlinear carriers instead query their complete
            // interval owner below; two stations cannot enclose those curves.
            return SourcePositionBounds::from_points([
                self.source
                    .sample_native_fraction(self.sample.dart, &self.sample.bracket[0])?,
                self.source
                    .sample_native_fraction(self.sample.dart, &self.sample.bracket[1])?,
            ])
            .map(Some);
        }
        Ok(self
            .source
            .source_exact_interval_coordinate_cover(self.sample.dart, SpanSampling::Native, [
                &self.sample.bracket[0],
                &self.sample.bracket[1],
            ])?
            .and_then(SourcePositionBounds::from_native))
    }
}

/// A source-only site on an admitted derived guard, with no original record use.
///
/// These are input coordinates in the existing native view, never mapped output
/// or a selected native child. The guard producer owns source-side/positioning
/// admission; original endpoint, M and Z eligibility do not follow from this site.
pub(super) struct GuardSiteSample {
    position: [ExactRational; 2],
    positioning: Option<SourcePositionBounds>,
}

impl GuardSiteSample {
    /// Retain a native-view guard sample; absent positioning stays one-sided Unknown.
    pub(super) const fn at(
        position: [ExactRational; 2],
        positioning: Option<SourcePositionBounds>,
    ) -> Self {
        Self {
            position,
            positioning,
        }
    }

    /// Sample the SAME straight source guard between its qualified approaches.
    ///
    /// Endpoint uncertainty is transported in source coordinates before actual
    /// held execution. An unavailable endpoint cover retains unknown one-sided
    /// positioning; no target interpolation or original field inverse occurs.
    pub(super) fn between<A: SourceSiteSampler, B: SourceSiteSampler>(
        first: &A,
        last: &B,
        parameter: &ExactRational,
    ) -> Result<Self> {
        debug_assert!(!parameter.try_cmp(&ExactRational::zero())?.is_lt());
        debug_assert!(!parameter.try_cmp(&ExactRational::one())?.is_gt());
        let points = [first.sample_exact_xy()?, last.sample_exact_xy()?];
        let cover = |sampler: &dyn SourceSiteSampler,
                     point: &[ExactRational; 2]|
         -> Result<Option<SourcePositionBounds>> {
            match sampler.positioning() {
                SourcePositioning::Native => Ok(Some(SourcePositionBounds {
                    lower: point.clone(),
                    upper: point.clone(),
                })),
                SourcePositioning::OneSided(positioning) => positioning.source_bounds(),
            }
        };
        let positioning = match (cover(first, &points[0])?, cover(last, &points[1])?) {
            (Some(a), Some(b)) => Some(SourcePositionBounds {
                lower: interpolate_rational_segment(&[a.lower, b.lower], parameter)?,
                upper: interpolate_rational_segment(&[a.upper, b.upper], parameter)?,
            }),
            (None, _) | (_, None) => None,
        };
        Ok(Self::at(
            interpolate_rational_segment(&points, parameter)?,
            positioning,
        ))
    }
}

impl SourceSiteSampler for GuardSiteSample {
    fn sample_xy(&self) -> Result<Point> {
        let [x, y] = &self.position;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        Ok(self.position.clone())
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        SourcePositioning::OneSided(self)
    }
}

impl SourcePositioningEnclosure for GuardSiteSample {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        Ok(self.positioning.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::super::{
        CanonicalRegion, PositioningQuality, RegionGeometry, map_site_with_geometry,
    };
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::SpaceShapeTransform;

    #[test]
    fn bank_recipes_evaluate_the_existing_native_carrier_on_their_own_side() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(-1 0,1 0)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(source) = retained.original().unwrap() else {
            panic!("a Cartesian line retains its original planar source");
        };
        let ends = source.span_nodes(0);
        let dart = u32::from(source.source_site(ends[0]).unwrap().x > 0.0);
        let cut = ExactRational::from_f64(0.5);
        let lower = SourceBankSample {
            dart,
            cut: cut.clone(),
            parameter: ExactRational::from_f64(0.25),
            bracket: [ExactRational::from_f64(0.25), cut.clone()],
        };
        let upper = SourceBankSample {
            dart,
            cut,
            parameter: ExactRational::from_f64(0.75),
            bracket: [ExactRational::from_f64(0.75), ExactRational::from_f64(0.5)],
        };
        transform
            .coordinates
            .with_request(|held| {
                let geometry = RegionGeometry::operation(held, None);
                for (recipe, expected) in [(&lower, -0.5), (&upper, 0.5)] {
                    let sampler = BankSiteSampler {
                        source: source.as_ref(),
                        sample: recipe,
                    };
                    let position = sampler.sample_exact_xy()?;
                    assert_eq!(position[0], ExactRational::from_f64(expected));
                    assert_eq!(sampler.sample_xy()?.x, expected);
                    let positioning = Cell::new(PositioningQuality::default());
                    assert_eq!(
                        map_site_with_geometry(
                            &sampler,
                            geometry,
                            transform.precision()?,
                            &positioning,
                        )?
                        .x,
                        expected,
                    );
                    assert!(sampler.positioning().is_one_sided());
                }
                // The logical cut and ordinary endpoint observations are not
                // redefined by either recipe.
                assert_eq!(source.sample_native(dart, 0.5)?.x, 0.0);
                let ordinary = source.site_sampler(ends[0]);
                assert!(!ordinary.positioning().is_one_sided());
                assert_eq!(ordinary.sample_xy()?.x, source.source_site(ends[0])?.x);
                let mut leaves = 0;
                let mut identity = None;
                assert!(
                    ordinary
                        .visit_geometry_uses(&mut |leaf| {
                            leaves += 1;
                            identity = Some(leaf.geometry_use_identity().observation_key());
                            assert!(leaf.geometry_use_identity().carrier_key().is_none());
                            assert_eq!(
                                leaf.sample_exact_xy().unwrap(),
                                ordinary.sample_exact_xy().unwrap()
                            );
                            assert!(!leaf.positioning().is_one_sided());
                            std::ops::ControlFlow::Continue(())
                        })?
                        .is_continue()
                );
                assert_eq!(leaves, 1, "ordinary source sampling has one leaf");
                assert!(
                    ordinary
                        .visit_geometry_uses(&mut |leaf| {
                            assert_eq!(
                                Some(leaf.geometry_use_identity().observation_key()),
                                identity
                            );
                            std::ops::ControlFlow::Continue(())
                        })?
                        .is_continue()
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn source_enclosures_order_and_widen_each_axis_independently() {
        let exact = |point: [f64; 2]| point.map(ExactRational::from_f64);
        let mut bounds = SourcePositionBounds::from_points([[2.0, -1.0], [0.0, 3.0]].map(exact))
            .expect("exact endpoint enclosure");
        assert_eq!(bounds.lower, exact([0.0, -1.0]));
        assert_eq!(bounds.upper, exact([2.0, 3.0]));
        bounds
            .include(
                SourcePositionBounds::from_points([[-4.0, 5.0], [1.0, 0.0]].map(exact)).unwrap(),
            )
            .expect("exact hull enclosure");
        assert_eq!(bounds.lower, exact([-4.0, -1.0]));
        assert_eq!(bounds.upper, exact([2.0, 5.0]));
    }

    #[test]
    fn guard_positioning_retains_exact_source_bounds_through_the_held_tile_affine() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input =
            crate::io::parse_wkt("LINESTRING(100000000000000000000 -1,100000000000000016384 1)")
                .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(source) = retained.original().unwrap() else {
            panic!("the guard approaches borrow one unchanged native Cartesian source");
        };
        let nodes = source.span_nodes(0);
        let dart = u32::from(
            source.source_site(nodes[0]).unwrap().y > source.source_site(nodes[1]).unwrap().y,
        );
        let radius = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(1_000_000.0))
            .unwrap();
        let recipes = [0.25, 0.75].map(|value| {
            let cut = ExactRational::from_f64(value);
            let parameter = cut.try_subtract(&radius).unwrap();
            let bracket = [parameter.clone(), cut.try_add(&radius).unwrap()];
            SourceBankSample {
                dart,
                cut,
                parameter,
                bracket,
            }
        });
        let [first, last] = recipes.each_ref().map(|sample| BankSiteSampler {
            source: source.as_ref(),
            sample,
        });
        let guard = GuardSiteSample::between(&first, &last, &ExactRational::from_f64(0.5)).unwrap();
        let SourcePositioning::OneSided(positioning) = guard.positioning() else {
            panic!("a guard retains its own one-sided positioning authority");
        };
        let bounds = positioning.source_bounds().unwrap().unwrap();
        let exact = guard.sample_exact_xy().unwrap();
        let mut leaves = 0;
        assert!(
            guard
                .visit_geometry_uses(&mut |leaf| {
                    leaves += 1;
                    assert_eq!(leaf.sample_exact_xy().unwrap(), exact);
                    let SourcePositioning::OneSided(positioning) = leaf.positioning() else {
                        panic!("the root-free leaf retains its complete source positioning");
                    };
                    assert_eq!(
                        positioning.source_bounds().unwrap().unwrap().lower,
                        bounds.lower
                    );
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(leaves, 1);
        let unknown = GuardSiteSample::at(exact.clone(), None);
        let propagated =
            GuardSiteSample::between(&guard, &unknown, &ExactRational::from_f64(0.5)).unwrap();
        let SourcePositioning::OneSided(positioning) = propagated.positioning() else {
            panic!("unavailable source positioning must not become a native tie sample");
        };
        assert!(positioning.source_bounds().unwrap().is_none());
        assert_ne!(
            exact[0],
            ExactRational::from_f64(guard.sample_xy().unwrap().x)
        );
        let west = 1e20_f64;
        let grid =
            crate::geometry::TileGrid::custom([west, -1.0, west.next_up(), 1.0], 1 << 14).unwrap();
        let low = grid
            .position_exact(&bounds.lower[0], &bounds.lower[1])
            .unwrap();
        let high = grid
            .position_exact(&bounds.upper[0], &bounds.upper[1])
            .unwrap();
        assert!(
            high[0]
                .try_subtract(&low[0])
                .unwrap()
                .try_cmp(&ExactRational::from_f64(0.1))
                .unwrap()
                .is_lt(),
            "source positioning stays finer than the actual tile objective",
        );
        transform
            .coordinates
            .with_request(|held| {
                let tile = crate::geometry::space_conversion::tile::TileSampling::new(held, &grid);
                let actual = tile.sample_exact(&exact, crate::geometry::ZOrdinate(None))?;
                assert!(actual[0].try_cmp(&ExactRational::from_f64(8191.0))?.is_gt());
                assert!(actual[0].try_cmp(&ExactRational::from_f64(8193.0))?.is_lt());
                assert!(!actual[0].try_cmp(&low[0])?.is_lt());
                assert!(!actual[0].try_cmp(&high[0])?.is_gt());
                Ok(())
            })
            .unwrap();
    }
}
