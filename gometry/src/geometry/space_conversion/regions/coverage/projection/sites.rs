//! Genuine zero-dimensional current-source inputs for direct pair comparison.
//!
//! Selected current nodes lend their existing observations and canonical
//! original correspondence. Native point inputs have no invented span/chord,
//! sampler parameter, coordinate execution, field request or generated debit.

use super::{NativeInputGeometry, ProjectionPosition};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, OriginalGeometryProjection, OriginalSampleProjection,
    order_original_addresses,
};
use crate::geometry::space_conversion::regions::{
    PreparedRegion, RegionPlan, RegionProposal, RegionSource, SourceView,
};
use crate::geometry::{OriginalSource, TopologyDomain};

/// One actual current node port and all known immutable evaluator intent.
///
/// IDs/geometry retire with the proposal. Partial correspondence remains
/// explicit even when some original addresses were exported.
pub(in crate::geometry::space_conversion::regions::coverage) struct ComparisonSite {
    /// Native node of THIS current source view, never an original node ID.
    pub(in crate::geometry::space_conversion::regions::coverage) node: u32,
    /// Its actual existing coordinate port in this image.
    pub(in crate::geometry::space_conversion::regions::coverage) port: usize,
    /// Target-native point geometry, including all independent-use constraints.
    pub(in crate::geometry::space_conversion::regions::coverage) geometry: NativeInputGeometry,
    /// Canonical and explicitly attached immutable evaluation recipes.
    pub(in crate::geometry::space_conversion::regions::coverage) originals:
        Vec<OriginalGeometryLocation>,
    /// Independent of the number of known recipes above.
    pub(in crate::geometry::space_conversion::regions::coverage) correspondence:
        OriginalSampleProjection,
}

impl ComparisonSite {
    /// No missing actual ancestry; a found sibling alone does not establish it.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn complete(&self) -> bool {
        matches!(self.correspondence, OriginalSampleProjection::Complete)
    }
}

/// Lend point support independently of the mapped-chord iterator.
pub(in crate::geometry::space_conversion::regions::coverage) fn sites<P: ProjectionPosition>(
    prepared: &PreparedRegion<RegionProposal, P>,
    original: &OriginalSource,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Vec<ComparisonSite>> {
    match prepared {
        PreparedRegion::Sites(plan) => {
            let source = SourceView::Native(std::sync::Arc::clone(plan.original()));
            plan.coordinate_positions()
                .map(|(port, node, point)| {
                    let mut site = site(&source, original, coordinates, node, port, point)?;
                    site.originals
                        .extend(plan.original_node_intents(node).cloned());
                    normalize(&mut site)?;
                    Ok(site)
                })
                .collect()
        },
        PreparedRegion::Planar(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::PlanarView(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::PlanarWindow(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::ChartWindow(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::SphericalWindow(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::PlanarQuotient(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::Chart(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::ChartCut(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::Spherical(plan) => mapped_sites(plan, original, coordinates),
        PreparedRegion::SphericalAtlas(plan) => mapped_sites(plan, original, coordinates),
    }
}

/// Collect only selected point support, including nodes on computational guards.
fn mapped_sites<C: RegionSource, P: ProjectionPosition>(
    plan: &RegionPlan<C, RegionProposal, P>,
    original: &OriginalSource,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Vec<ComparisonSite>>
where
    SourceView<C>: OriginalGeometryProjection,
{
    if plan.assignment.layout.points.is_empty() {
        return Ok(Vec::new());
    }
    let mut selected = plan.assignment.layout.points.clone();
    selected.sort_unstable();
    selected.dedup();
    plan.assignment
        .image
        .field_rows()
        .iter()
        .enumerate()
        .filter_map(|(port, &physical)| {
            let &node = plan.assignment.image.live.get(physical)?;
            selected
                .binary_search(&node)
                .is_ok()
                .then_some((port, node))
        })
        .map(|(port, node)| {
            let mut site = site(
                &plan.assignment.complex,
                original,
                coordinates,
                node,
                port,
                plan.assignment.image.point(port),
            )?;
            site.originals.extend(
                plan.assignment
                    .image
                    .original_intents
                    .node_addresses(node)
                    .cloned(),
            );
            site.originals.extend(
                plan.assignment
                    .image
                    .original_intents
                    .port_addresses(port)
                    .cloned(),
            );
            normalize(&mut site)?;
            Ok(site)
        })
        .collect()
}

fn site<C: OriginalGeometryProjection, P: ProjectionPosition>(
    source: &C,
    original: &OriginalSource,
    coordinates: &SpaceCoordinateRequest<'_>,
    node: u32,
    port: usize,
    point: &P,
) -> Result<ComparisonSite> {
    use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
    let mut originals = Vec::new();
    let correspondence = source.visit_node_originals(original, node, &mut |original| {
        originals.push(original);
        Ok(())
    })?;
    let complete_affine = point.complete_affine();
    let cartesian = matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
        && matches!(coordinates.target_domain(), TopologyDomain::Cartesian);
    let identity = cartesian
        && coordinates.is_coordinate_identity()
        && (!P::RETAINS_GEOMETRY_USES || complete_affine);
    let geometry = if identity || cartesian && complete_affine {
        let source = source.site_sampler(node).sample_exact_xy()?;
        if identity {
            NativeInputGeometry::Exact([source.clone(), source])
        } else {
            let target = point.rational_coordinates();
            NativeInputGeometry::Conditioned {
                source: [source.clone(), source],
                exact: [target.clone(), target],
            }
        }
    } else {
        P::observed_geometry([point.clone(), point.clone()])
    };
    Ok(ComparisonSite {
        node,
        port,
        geometry,
        originals,
        correspondence,
    })
}

fn normalize(site: &mut ComparisonSite) -> Result<()> {
    order_original_addresses(&mut site.originals)
}
