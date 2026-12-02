use super::{
    Bounds, GeodesicBoxPruner, GeodesicIndexPruner, GeodesicPruner, Point, PreparedPlan,
    PySpatialIndex, Shape, Space, TopologyDomain, crs, index_envelopes,
    planar_geographic_query_requires_full_scan, shape_pruner_point,
};
use crate::error::Result;

impl PySpatialIndex {
    /// Reject a query Space that is incompatible with the indexed Space.
    ///
    /// CRS axis-order aliases remain operationally compatible. Curve-model
    /// compatibility is resolved later against each actual indexed row.
    /// A bound empty index still enforces its frame and coordinate domain.
    pub(crate) fn ensure_query_compatible(
        &self,
        query_space: &Space,
        operation: &str,
    ) -> Result<()> {
        if let Some(indexed_space) = &self.metadata {
            crate::geometry::space::RelationshipSpace::new(
                indexed_space,
                query_space,
                operation,
                None,
            )?;
        }
        Ok(())
    }

    pub(crate) fn geodesic_pruner(
        &self,
        metric: &crs::MetricModel,
        query: Option<Point>,
    ) -> Option<GeodesicPruner> {
        let crs::MetricModel::Geodesic { frame, .. } = metric else {
            return None;
        };
        if *frame != crate::geographic::GeographicFrame::crs84() {
            return None;
        }
        if let (Some(space), Some(point)) = (&self.metadata, query)
            && {
                let shape = Shape::Point(point);
                planar_geographic_query_requires_full_scan(
                    space,
                    &shape,
                    Bounds::from_point(point),
                    *frame,
                )
            }
        {
            return None;
        }
        if self.non_prunable_live != 0 {
            return None;
        }
        GeodesicPruner::new_at(metric, query?)
    }

    pub(crate) fn geodesic_index_pruner(
        &self,
        resolved: &crs::GeodesicMetric,
        query: &PreparedPlan,
        query_bounds: Bounds,
        domain: TopologyDomain,
    ) -> Result<Option<GeodesicIndexPruner>> {
        let full_scan = self.metadata.as_ref().is_some_and(|space| {
            planar_geographic_query_requires_full_scan(
                space,
                query.shape(),
                query_bounds,
                resolved.frame,
            )
        });
        if full_scan {
            crs::ensure_geographic_domain_in_frame(resolved.frame, query.shape())?;
            return Ok(None);
        }
        if let Some(point) = shape_pruner_point(query.shape()) {
            if resolved.frame != crate::geographic::GeographicFrame::crs84()
                || self.non_prunable_live != 0
            {
                return Ok(None);
            }
            return Ok(
                GeodesicPruner::new_resolved(resolved, point).map(GeodesicIndexPruner::Point)
            );
        }
        crs::ensure_geographic_domain_in_frame(resolved.frame, query.shape())?;
        if resolved.frame != crate::geographic::GeographicFrame::crs84()
            || self.non_prunable_live != 0
        {
            return Ok(None);
        }
        // The query cover follows its own curves; a point-only indexed row
        // does not transfer its model to a curve-bearing query.
        let cover = index_envelopes(query.shape(), query_bounds, domain)?;
        Ok(Some(GeodesicIndexPruner::Boxes(GeodesicBoxPruner::new(
            resolved.geodesic.a,
            resolved.geodesic.f,
            cover.entries(),
        ))))
    }

    /// Whether this index's shared Space is geographic. All rows and the query
    /// share this Space (`ensure_query_compatible`), so it is an index-level
    /// property used by the quotient-aware relation path.
    pub(crate) fn domain(&self) -> Result<TopologyDomain> {
        self.metadata
            .as_ref()
            .map(crate::geometry::topology_domain)
            .transpose()
            .map(|domain| domain.unwrap_or(TopologyDomain::Cartesian))
    }
}

pub(super) fn admitted_query<'a>(
    slot: &mut Option<crate::geometry::GeographicPrepared<'a>>,
    plan: &'a PreparedPlan,
    cache: &'a crate::geometry::FrameDependentCaches,
    frame: crate::geographic::GeographicFrame,
) -> crate::error::Result<crate::geometry::GeographicPrepared<'a>> {
    if let Some(prepared) = *slot {
        return Ok(prepared);
    }
    let prepared = crate::geometry::GeographicPrepared::try_new(plan, cache, frame)?;
    *slot = Some(prepared);
    Ok(prepared)
}
