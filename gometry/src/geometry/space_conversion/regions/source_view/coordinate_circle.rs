//! Declared coordinate-circle geometry of actual current input samplers.
//!
//! Original-domain ancestry supplies surviving native clocks. These operations
//! additionally check the current evaluator and longitude bank, without equating
//! ray fractions, affine latitude fractions or independent field parameters.

use super::super::source_location::{OriginalNativeDomain, SurvivingNativeUse};
use super::{RegionSource, SourceView};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::space_conversion::regions::source_location::SurvivingNativeSpan;
use crate::geometry::{ExactRational, GeometryErrorKind, OriginalSource, TopologyDomain};

/// A declared ordinary native-coordinate great circle, independent of its clock.
///
/// This is a source-locus law, not an equality of angular, ray, affine or field
/// parameters. Ordinary sheets exclude pole folds and wrapped minor arcs.
#[derive(Clone)]
pub(in crate::geometry::space_conversion) enum SourceCircle {
    /// A fixed native longitude and varying nonpolar latitude.
    Meridian(ExactRational),
    /// Zero latitude and varying longitude on one ordinary minor sheet.
    Equator,
}

impl SourceCircle {
    /// Identify the original curve's actual coordinate-defined circle.
    pub(in crate::geometry::space_conversion::regions) fn for_root(
        catalog: &SourceCatalog,
        root: RootId,
    ) -> Result<Option<Self>> {
        let Some(source) = catalog.source_root(root) else {
            return Ok(None);
        };
        let points = match source {
            RootSourceData::SphericalEdge { points, .. } => points,
            RootSourceData::ChartEdge {
                points, longitude, ..
            } if longitude.is_none_or(|branch| branch.periods() == 0) => points,
            RootSourceData::Point(_)
            | RootSourceData::PlanarEdge(_)
            | RootSourceData::ChartEdge { .. } => return Ok(None),
        };
        let circle = if points[0].y == 0.0 && points[1].y == 0.0 {
            Self::Equator
        } else if crate::geometry::same_topological_coordinate(points[0].x, points[1].x) {
            Self::Meridian(ExactRational::from_f64(points[0].x))
        } else {
            return Ok(None);
        };
        Ok(circle.declared_roots(catalog, [root])?.then_some(circle))
    }

    /// The varying native coordinate used by the existing rectangle-contact owner.
    pub(in crate::geometry::space_conversion::regions) const fn axis(&self) -> usize {
        match self {
            Self::Meridian(_) => 1,
            Self::Equator => 0,
        }
    }

    /// Whether a prescribed fixed-axis spelling keeps this same native circle.
    pub(in crate::geometry::space_conversion::regions) fn matches_constant(
        &self,
        value: f64,
    ) -> bool {
        match self {
            Self::Meridian(longitude) => ExactRational::from_f64(value) == *longitude,
            Self::Equator => value == 0.0,
        }
    }

    /// Complete ordinary limits; the caller independently owns their evaluator.
    pub(in crate::geometry::space_conversion::regions) fn ordinary_limits(
        &self,
        catalog: &SourceCatalog,
        points: &[[ExactRational; 2]; 2],
    ) -> Result<bool> {
        let frame = match catalog.domain {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian => return Ok(false),
        };
        match self {
            Self::Meridian(longitude) => ordinary_meridian_limits(catalog, points, longitude),
            Self::Equator => {
                if !points[0][1].is_zero()
                    || !points[1][1].is_zero()
                    || points[0][0] == points[1][0]
                {
                    return Ok(false);
                }
                let x = [points[0][0].round()?, points[1][0].round()?];
                let delta = points[1][0].try_subtract(&points[0][0])?;
                let (numerator, denominator) = delta.components();
                let magnitude = ExactRational::new(numerator.clone().abs(), denominator.clone())?;
                Ok(
                    frame.longitude_bounds_certify_no_seam(x[0].min(x[1]), x[0].max(x[1]))
                        && magnitude
                            .try_cmp(&ExactRational::from_f64(frame.longitude().half_period()))?
                            .is_lt(),
                )
            },
        }
    }

    /// A literal input on this nonpolar, unaliased coordinate-circle sheet.
    pub(in crate::geometry::space_conversion::regions) fn ordinary_point(
        &self,
        catalog: &SourceCatalog,
        point: crate::geometry::Point,
    ) -> bool {
        let frame = match catalog.domain {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian => return false,
        };
        frame.longitude_bounds_certify_no_seam(point.x, point.x)
            && point.y.abs() < frame.pole()
            && match self {
                Self::Meridian(longitude) => ExactRational::from_f64(point.x) == *longitude,
                Self::Equator => point.y == 0.0,
            }
    }

    /// Whole declared curve families on this same circle, without sampled incidence.
    pub(in crate::geometry::space_conversion::regions) fn declared_roots(
        &self,
        catalog: &SourceCatalog,
        roots: impl IntoIterator<Item = RootId>,
    ) -> Result<bool> {
        let frame = match catalog.domain {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian => return Ok(false),
        };
        let mut any = false;
        for root in roots {
            any = true;
            let (source_frame, points) = match catalog.source_root(root) {
                Some(RootSourceData::SphericalEdge { frame, points }) => {
                    // The sampler owns the actual minor lift, including held
                    // angular factors whose half turn is not a native scalar.
                    if crate::geographic::NormalArc::axis_sample(
                        *frame,
                        points,
                        &ExactRational::zero(),
                    )?
                    .is_none()
                    {
                        return Ok(false);
                    }
                    (frame, points)
                },
                Some(RootSourceData::ChartEdge {
                    frame,
                    points,
                    longitude,
                }) if longitude.is_none_or(|branch| branch.periods() == 0) => (frame, points),
                Some(
                    RootSourceData::Point(_)
                    | RootSourceData::PlanarEdge(_)
                    | RootSourceData::ChartEdge { .. },
                )
                | None => return Ok(false),
            };
            if *source_frame != frame
                || !self.ordinary_limits(
                    catalog,
                    &points.map(|point| [point.x, point.y].map(ExactRational::from_f64)),
                )?
            {
                return Ok(false);
            }
        }
        Ok(any)
    }
}

impl<C: RegionSource> SourceView<C> {
    /// Check every surviving use of a qualified original native coordinate circle.
    ///
    /// The directory must borrow THIS same current source. Declared native curve
    /// families establish the supplied circle; each current span separately lends
    /// its actual input law on the same ordinary sheet. Singleton inputs retain all actual
    /// leaves and positioning. `false` retains the consumer's obligation.
    ///
    /// This is geometric commutation, not bitwise execution identity, an affine
    /// parameter change, original endpoint credit or field-clock equivalence.
    /// The caller still checks its held executor and the actual common drawing.
    pub(in crate::geometry::space_conversion::regions) fn current_circle_inputs(
        &self,
        domain: &OriginalNativeDomain<'_>,
        native_span: usize,
        circle: &SourceCircle,
    ) -> Result<bool> {
        let original = domain.original_for(self).ok_or_else(|| {
            GeometryErrorKind::message(
                "a circle input relation requires the same current source domain",
            )
        })?;
        if !domain.is_complete() {
            return Ok(false);
        }
        let original_law = match original {
            OriginalSource::Planar(_) => false,
            OriginalSource::Chart(source) => {
                native_span < source.span_count()
                    && source.native_circle_inputs(native_span, circle)?
            },
            OriginalSource::Spherical(source) => {
                native_span < source.span_count()
                    && source.native_circle_inputs(native_span, circle)?
            },
        };
        if !original_law {
            return Ok(false);
        }
        let mut checked_span = None;
        let mut checked_node = None;
        for use_ in domain.uses(native_span) {
            match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { current_span, .. }) => {
                    // The current owner checks ALL its input peers together;
                    // repeated ancestry occurrences do not repeat that walk.
                    if checked_span == Some(*current_span) {
                        continue;
                    }
                    if !self.native_circle_inputs(*current_span, circle)? {
                        return Ok(false);
                    }
                    checked_span = Some(*current_span);
                },
                SurvivingNativeUse::Point { current_node, .. }
                | SurvivingNativeUse::SphericalPoint { current_node, .. } => {
                    if checked_node == Some(*current_node) {
                        continue;
                    }
                    if !node_circle_inputs(self, *current_node, circle)? {
                        return Ok(false);
                    }
                    checked_node = Some(*current_node);
                },
            }
        }
        Ok(true)
    }
}

/// A singleton's actual inputs, without confusing rational rounding with a band.
fn node_circle_inputs(
    source: &impl RegionSource,
    node: u32,
    circle: &SourceCircle,
) -> Result<bool> {
    use std::ops::ControlFlow;

    let catalog = source.source_catalog();
    let frame = match catalog.domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => return Ok(false),
    };
    let sampler = source.site_sampler(node);
    let mut position: Option<[ExactRational; 2]> = None;
    let completed = super::super::sampling::try_visit_geometry_uses(&sampler, |leaf| {
        if leaf.positioning().is_one_sided() {
            return Ok(ControlFlow::Break(()));
        }
        let point = leaf.sample_exact_xy()?;
        if position.as_ref().is_some_and(|previous| *previous != point) {
            return Ok(ControlFlow::Break(()));
        }
        let longitude = point[0].round()?;
        if !frame.longitude_bounds_certify_no_seam(longitude, longitude) {
            return Ok(ControlFlow::Break(()));
        }
        let on_circle = match circle {
            SourceCircle::Meridian(longitude) => {
                point[0] == *longitude && ordinary_latitudes(catalog, [point[1].round()?; 2])
            },
            SourceCircle::Equator => point[1].is_zero(),
        };
        if !on_circle {
            return Ok(ControlFlow::Break(()));
        }
        position = Some(point);
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(completed.is_continue() && position.is_some())
}

/// Limits on one ordinary meridian; the caller independently owns its evaluator.
fn ordinary_meridian_limits(
    catalog: &SourceCatalog,
    points: &[[ExactRational; 2]; 2],
    longitude: &ExactRational,
) -> Result<bool> {
    let frame = match catalog.domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => return Ok(false),
    };
    let native = longitude.round()?;
    Ok(frame.longitude_bounds_certify_no_seam(native, native)
        && points[0][0] == *longitude
        && points[1][0] == *longitude
        && points[0][1] != points[1][1]
        && ordinary_latitudes(catalog, [points[0][1].round()?, points[1][1].round()?]))
}

/// Native source latitudes rather than original field-input spellings.
fn ordinary_latitudes(catalog: &SourceCatalog, latitudes: [f64; 2]) -> bool {
    let frame = match catalog.domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        TopologyDomain::Cartesian => return false,
    };
    latitudes
        .into_iter()
        .all(|latitude| latitude.abs() < frame.pole())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::geometry::space_conversion::regions::SelectedChartCut;
    use crate::geometry::space_conversion::regions::window::WindowSource;
    use crate::geometry::{Bounds, ExpansionBudget};

    #[rstest::rstest]
    #[case::chart(false)]
    #[case::spherical(true)]
    #[cfg_attr(miri, ignore = "Miri cannot construct native geographic sources")]
    fn current_equator_inputs_keep_the_original_circle_and_current_domain(#[case] spherical: bool) {
        fn check<C: RegionSource + Clone>(source: C, original: &OriginalSource) {
            let current = SourceView::Native(source.clone());
            let domain = current.original_native_domain(original).unwrap();
            assert!(domain.is_complete());
            let mut checked = 0_usize;
            for span in 0..source.span_count() {
                // Closed nodes also lend point aliases on incident scaffold
                // meridians. This control qualifies the declared equatorial root.
                if domain.uses(span).is_empty()
                    || !source
                        .source_intervals((span as u32).wrapping_mul(2))
                        .unwrap()
                        .iter()
                        .any(|(root, _)| *root == RootId::from_index(0))
                {
                    continue;
                }
                assert!(
                    current
                        .current_circle_inputs(&domain, span, &SourceCircle::Equator)
                        .unwrap()
                );
                assert!(
                    !current
                        .current_circle_inputs(
                            &domain,
                            span,
                            &SourceCircle::Meridian(ExactRational::zero()),
                        )
                        .unwrap(),
                    "an equatorial carrier cannot borrow a fixed-longitude law"
                );
                checked = checked.wrapping_add(1);
            }
            assert!(checked > 0);
            let other = SourceView::Native(source);
            assert!(
                other
                    .current_circle_inputs(&domain, 0, &SourceCircle::Equator)
                    .is_err(),
                "a different live view cannot borrow this current-source directory"
            );
        }

        let frame = crate::geographic::GeographicFrame::crs84();
        let domain = if spherical {
            TopologyDomain::Spherical(frame)
        } else {
            TopologyDomain::Chart(frame)
        };
        let original = OriginalSource::build_rows(
            domain,
            &[crate::io::parse_wkt("LINESTRING ZM(-30 0 11 100,30 0 31 200)").unwrap()],
            &mut ExpansionBudget::new("source circle", "equator inputs"),
        )
        .unwrap();
        match &original {
            OriginalSource::Chart(source) => check(Arc::clone(source), &original),
            OriginalSource::Spherical(source) => check(Arc::clone(source), &original),
            OriginalSource::Planar(_) => unreachable!(),
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot construct native geographic sources")]
    fn a_restricted_equator_singleton_keeps_its_actual_zero_latitude_inputs() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[crate::io::parse_wkt("LINESTRING ZM(-30 0 11 100,30 0 31 200)").unwrap()],
            &mut ExpansionBudget::new("source circle", "equator singleton"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
            unreachable!()
        };
        let cut = SelectedChartCut::open_complete_chart(Arc::clone(owner)).unwrap();
        let selection = cut.geometry_selection().unwrap();
        let view =
            WindowSource::build_windows(cut, &[Bounds::new_raw(0.0, -1.0, 0.0, 1.0)], &selection)
                .unwrap();
        let current = SourceView::Native(view);
        let domain = current.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let mut singletons = 0;
        for span in 0..owner.span_count() {
            if domain.uses(span).is_empty()
                || !owner
                    .source_intervals((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(root, _)| *root == RootId::from_index(0))
            {
                continue;
            }
            for use_ in domain.uses(span) {
                let (SurvivingNativeUse::Point { current_node, .. }
                | SurvivingNativeUse::SphericalPoint { current_node, .. }) = use_
                else {
                    continue;
                };
                assert!(
                    node_circle_inputs(&current, *current_node, &SourceCircle::Equator).unwrap()
                );
                assert!(
                    !node_circle_inputs(
                        &current,
                        *current_node,
                        &SourceCircle::Meridian(ExactRational::one()),
                    )
                    .unwrap()
                );
                singletons += 1;
            }
            assert!(
                current
                    .current_circle_inputs(&domain, span, &SourceCircle::Equator)
                    .unwrap()
            );
        }
        assert!(
            singletons > 0,
            "the actual zero-width restriction retains a source singleton"
        );
    }
}
