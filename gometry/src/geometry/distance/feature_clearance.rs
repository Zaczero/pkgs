//! Separation of original model sites from each other and retained edges.
//!
//! Canonical owners select original sites before output absorption. Their
//! original endpoints determine incidence; metric refinement creates no sites.
//! The result keeps absence separate from a realized zero-distance contact.

use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::{
    ChartBox, ChartEdgeBvh, GeodesicMetric as _, Point, SelectedNormalSearch,
    SelectedSphericalComplex, Shape, SourceArcContext, TopologyDomain,
};

/// One feature minimum, in the requested metric's units before public conversion.
pub(crate) struct FeatureClearance {
    /// Separation in the caller's measuring units, before public unit conversion.
    pub(crate) distance: f64,
    /// Original-coordinate witness when requested and an eligible pair exists.
    /// Zero separation retains a pair; numerical-only calls need no publication.
    pub(crate) pair: Option<(Point, Point)>,
}

impl FeatureClearance {
    /// No eligible feature pair.
    pub(super) const EMPTY: Self = Self {
        distance: f64::INFINITY,
        pair: None,
    };
}

/// Indexed original-site minimum on the selected physical surface.
/// Sites have already been deduplicated by MODEL identity, so two different
/// literal longitude sheets are allowed to supply a physical zero.
pub(super) fn physical_site_pair(
    sites: &[Point],
    metric: &GeodesicMetric,
) -> Result<FeatureClearance> {
    let bounds = sites
        .iter()
        .map(|point| {
            let (x, y) = metric
                .frame
                .to_geodesic_xy(point.x, point.y)
                .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
            Ok(ChartBox {
                west: x,
                south: y,
                east: x,
                north: y,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let tree = ChartEdgeBvh::from_boxes(&bounds);
    let mut stack = Vec::new();
    let mut output = FeatureClearance::EMPTY;
    for (index, &site) in sites.iter().enumerate() {
        let mut best = output.distance;
        let mut visit = |other: usize, _: f64, upper: &mut f64| {
            if other <= index {
                return Ok(None);
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "both the BVH and linear continuation enumerate this same site roster"
            )]
            let other_site = sites[other];
            let distance = super::physical_hausdorff::point_distance(metric, site, other_site)?;
            if output.pair.is_none() || distance < output.distance {
                output = FeatureClearance {
                    distance,
                    pair: Some((site, other_site)),
                };
                // Unit-surface evaluation keeps the numerical allowance finite.
                *upper = (distance + metric.geodesic_numerical_policy().evaluation_allowance(8.0))
                    .next_up();
            }
            Ok((distance == 0.0).then_some(()))
        };
        if let Some(tree) = &tree {
            #[expect(
                clippy::indexing_slicing,
                reason = "the BVH was built from these exact bounds in site order"
            )]
            let envelope = |index: usize| bounds[index];
            tree.visit_point_candidates(
                envelope, site, metric, &mut best, None, &mut stack, &mut visit,
            )?;
        } else {
            for other in index.wrapping_add(1)..sites.len() {
                if visit(other, 0.0, &mut best)?.is_some() {
                    break;
                }
            }
        }
        if output.distance == 0.0 {
            break;
        }
    }
    Ok(output)
}

/// Measure original-feature separation without changing source interpretation.
/// `WITNESS` controls only field publication, never candidate eligibility.
pub(crate) fn physical_feature_clearance<const WITNESS: bool>(
    shape: &Shape,
    domain: TopologyDomain,
    metric: &GeodesicMetric,
    context: &SourceArcContext<'_, '_>,
) -> Result<FeatureClearance> {
    metric.ensure_measuring_surface()?;
    let unit = metric.unit_surface();
    let axes = if WITNESS {
        shape.axes()
    } else {
        crate::geometry::CoordinateAxes::XY
    };
    let mut result = match domain {
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => {
            super::physical_hausdorff::linear_feature_clearance::<WITNESS>(
                shape, domain, &unit, context,
            )?
        },
        TopologyDomain::Spherical(frame) => {
            let complex = SelectedSphericalComplex::build(shape, frame)?;
            let view = complex.support_view();
            if let Some(point) = view.original_feature_contact(axes, context)? {
                return Ok(FeatureClearance {
                    distance: 0.0,
                    pair: Some((point, point)),
                });
            }
            let sites = view.original_feature_sites(axes, context)?;
            if sites.is_empty() {
                return Ok(FeatureClearance::EMPTY);
            }
            let mut result = physical_site_pair(&sites, &unit)?;
            let mut target = SelectedNormalSearch::new(view, &unit)?;
            let mut winning = None;
            for &site in &sites {
                if result.distance == 0.0 {
                    break;
                }
                let eligible = |source: usize, _: usize| {
                    let (_, path) = complex
                        .sources()
                        .original_edge_path(source)
                        .expect("selected original root");
                    !path.edge_points(source).into_iter().any(|end| {
                        frame.quotient_vertex(site.x, site.y) == frame.quotient_vertex(end.x, end.y)
                    })
                };
                let nearest = target.feature_boundary_witness(site, &eligible)?;
                if let Some(witness) = nearest.witness
                    && nearest.bounds.estimate < result.distance
                {
                    result.distance = nearest.bounds.estimate;
                    winning = Some((site, witness));
                }
            }
            if let Some((site, witness)) = winning {
                result.pair = if WITNESS {
                    Some((
                        site,
                        target.resolve_target_witness(witness, site, axes, context)?,
                    ))
                } else {
                    None
                };
            }
            result
        },
    };
    result.distance *= metric.geodesic.a;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordSeq, LineSeq};

    fn unit_sphere() -> GeodesicMetric {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("geographic metric");
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(1.0).unwrap(),
        ));
        GeodesicMetric::from_model(&model).unwrap()
    }

    #[rstest::rstest]
    #[case::planar(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn original_sites_survive_native_boundary_refinement(#[case] domain: TopologyDomain) {
        let west = -0.463_147_336_714_631_5;
        let east = 6.463_147_336_714_631_5;
        let source = Shape::geometry_collection(vec![
            Shape::LineString(
                LineSeq::segment(Point::new_raw_xy(west, 39.0), Point::new_raw_xy(east, 39.0))
                    .unwrap(),
            ),
            Shape::Point(Point::new_raw_xy(3.0, 39.01)),
        ])
        .unwrap();
        let latitude = if matches!(domain, TopologyDomain::Spherical(_)) {
            (39.0_f64.to_radians().tan() / ((east - west) * 0.5).to_radians().cos())
                .atan()
                .to_degrees()
        } else {
            39.0
        };
        let expected = (39.01 - latitude).abs().to_radians();
        let result = physical_feature_clearance::<true>(
            &source,
            domain,
            &unit_sphere(),
            &SourceArcContext::cartesian(),
        )
        .unwrap();
        // Chart guards and normal conditioning introduce boundary coordinates,
        // but admitting one as a site would make its own edge clearance zero.
        assert!(result.distance > 0.0, "witness {:?}", result.pair);
        assert!(
            (result.distance - expected).abs() < 1e-8,
            "distance {} vs {expected}, witness {:?}",
            result.distance,
            result.pair
        );
        let (site, foot) = result.pair.expect("original point has an eligible edge");
        assert_eq!(site, Point::new_raw_xy(3.0, 39.01));
        assert!((west..=east).contains(&foot.x));
        assert!((foot.x - 3.0).abs() < 1e-6);
        assert!((foot.y - latitude).abs() < 1e-6);
    }

    #[rstest::rstest]
    #[case::planar(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn indexed_original_sites_exclude_generated_curve_nodes(#[case] domain: TopologyDomain) {
        let original = (0..64)
            .map(|index| Point::new_raw_xy(f64::from(index) + 0.25, 1.0))
            .collect::<Vec<_>>();
        let source = Shape::geometry_collection(vec![
            Shape::LineString(
                LineSeq::try_new(CoordSeq::try_from_points(&original).unwrap()).unwrap(),
            ),
            Shape::Point(Point::new_raw_xy(31.75, 1.25)),
        ])
        .unwrap();
        let latitude = if matches!(domain, TopologyDomain::Spherical(_)) {
            (1.0_f64.to_radians().tan() / 0.5_f64.to_radians().cos())
                .atan()
                .to_degrees()
        } else {
            1.0
        };
        let expected = (1.25 - latitude).to_radians();
        let result = physical_feature_clearance::<true>(
            &source,
            domain,
            &unit_sphere(),
            &SourceArcContext::cartesian(),
        )
        .unwrap();
        // The native meridian cut at 45 degrees lies inside an original edge.
        // It is not a new clearance site in this indexed source.
        assert!(
            (result.distance - expected).abs() < 1e-8,
            "distance {} vs {expected}, witness {:?}",
            result.distance,
            result.pair
        );
        let (site, foot) = result.pair.expect("indexed point has an eligible edge");
        assert_eq!(site, Point::new_raw_xy(31.75, 1.25));
        assert!((foot.x - 31.75).abs() < 1e-6);
        assert!((foot.y - latitude).abs() < 1e-6);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn retained_chart_witness_uses_original_wgs84_arclength_fields() {
        use crate::geometry::topology::SelectedChartComplex;
        use crate::geometry::{CoordinateAxes, ExactRational, MOrdinate, ZOrdinate};
        let frame = GeographicFrame::crs84();
        let shape = Shape::LineString(
            LineSeq::segment(
                Point::new_raw_axes(10.0, 5.0, ZOrdinate(Some(0.0)), MOrdinate(None)),
                Point::new_raw_axes(40.0, 70.0, ZOrdinate(Some(100.0)), MOrdinate(None)),
            )
            .unwrap(),
        );
        let complex = SelectedChartComplex::build(&shape, frame).unwrap();
        let middle = ExactRational::from_f64(0.5);
        let sections = complex.metric_sections().unwrap();
        let section = sections
            .iter()
            .find(|section| {
                section.parameters[0].try_cmp(&middle).unwrap().is_le()
                    && section.parameters[1].try_cmp(&middle).unwrap().is_ge()
            })
            .expect("the original midpoint belongs to a retained source interval");
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let source_metric = GeodesicMetric::from_model(&model).unwrap();
        let access = || Ok(&source_metric);
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), Some(&access));
        let point = complex
            .resolve_feature_witness(
                section.span,
                None,
                Point::new_raw_xy(25.0, 37.5),
                CoordinateAxes::XYZ,
                &context,
            )
            .unwrap();
        // The coordinate midpoint is not the source ellipsoid's arclength
        // midpoint; affine Z=50 would violate the original Chart field model.
        assert!((point.z().unwrap() - 51.056_024_441_584_35).abs() < 1e-7);
    }
}
