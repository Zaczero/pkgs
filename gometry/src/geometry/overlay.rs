//! Set-overlay (intersection/union/difference/symmetric-difference and
//! all-input variants) and linework set-ops (`line_merge`/`shared_paths`) on
//! `Shape`, plus the shared noding/assembly kernel behind them.

use crate::geometry::topology::spherical_overlay;
use crate::geometry::{CoordinateAxes, Shape, TopologyDomain};

pub(crate) type ChainOrigins = Vec<Vec<(usize, usize)>>;

/// Whether synthesized overlay output must source Z/M from inputs (`Strict`)
/// or may degrade to plain XY (`Lenient`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Strictness {
    Strict,
    Lenient,
}

impl Strictness {
    pub(crate) const fn is_strict(self) -> bool {
        matches!(self, Self::Strict)
    }
}

impl From<bool> for Strictness {
    fn from(strict: bool) -> Self {
        if strict { Self::Strict } else { Self::Lenient }
    }
}

/// Set operation evaluated by the mixed-dimension overlay engine.
///
/// Semantics are planar Simple Features over X/Y; Z/M are restored after
/// topology and never participate in the covered-set computation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OverlayOp {
    Intersection,
    Union,
    Difference,
    SymmetricDifference,
}

impl OverlayOp {
    /// Boolean selection from relatively open cell membership of original rows.
    pub(in crate::geometry) const fn select_count(
        self,
        count: usize,
        first: bool,
        rows: usize,
    ) -> bool {
        match self {
            Self::Union => count != 0,
            Self::Intersection => count == rows,
            Self::Difference => first && count == 1,
            Self::SymmetricDifference => !count.is_multiple_of(2),
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Intersection => "intersection",
            Self::Union => "union",
            Self::Difference => "difference",
            Self::SymmetricDifference => "symmetric_difference",
        }
    }

    pub(crate) const fn aggregate_name(self) -> &'static str {
        match self {
            Self::Union => "union_all",
            Self::Intersection => "intersection_all",
            Self::SymmetricDifference => "symmetric_difference_all",
            Self::Difference => "difference",
        }
    }

    /// Reject a lenient aggregate with no present operands, not an Empty geometry.
    pub(crate) fn require_aggregate_operand(self, count: usize) -> crate::error::Result<()> {
        if count != 0 {
            return Ok(());
        }
        Err(crate::geometry::GeometryErrorKind::EmptyGeometrySequence {
            operation: self.aggregate_name(),
        }
        .into())
    }

    #[cfg(test)]
    pub(crate) fn apply(
        self,
        left: &super::Shape,
        right: &super::Shape,
        strictness: Strictness,
    ) -> crate::error::Result<super::Shape> {
        match self {
            Self::Intersection => left.intersection(right, strictness),
            Self::Union => left.union(right, strictness),
            Self::Difference => left.difference(right, strictness),
            Self::SymmetricDifference => left.symmetric_difference(right, strictness),
        }
    }
}

/// Build one occupied-support shape for a metric or moment consumer.
///
/// Ordinary geographic charts share the exact partition route with Cartesian
/// overlays. Seam and pole inputs retain Q's quotient; this wrapper changes
/// only selected support and leaves metric conversion to its owner.
pub(crate) fn occupied_support_shape(
    shape: &Shape,
    domain: TopologyDomain,
) -> crate::error::Result<Shape> {
    match domain {
        TopologyDomain::Cartesian => occupied_cartesian_support(shape),
        TopologyDomain::Chart(frame) => {
            let support = shape.force_2d()?;
            if matches!(&support, Shape::Polygon(_) | Shape::MultiPolygon(_))
                && crate::geometry::validate_shape_in_frame(&support, domain)?.is_none()
            {
                // A frame-valid polygon already carries exactly one
                // shell/hole support per part. In particular, polar caps
                // cannot be reconstructed by a chart arrangement without
                // losing the quotient's implicit pole closure.
                return Ok(support);
            }
            nary::occupied_geographic_support(&support, frame)
        },
        TopologyDomain::Spherical(_) => spherical_overlay(
            &[shape.force_2d()?],
            OverlayOp::Union,
            false,
            &crate::geometry::SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None),
        ),
    }
}

/// Coordinate axes an empty overlay declares. Non-empty results resolve each
/// axis from contributing source values; an empty has no vertices to resolve,
/// so it retains the operation's full declared source layout instead.
pub(crate) fn overlay_declared_axes(inputs: &[&Shape], op: OverlayOp) -> CoordinateAxes {
    match op {
        OverlayOp::Difference => inputs
            .first()
            .map_or(CoordinateAxes::XY, |shape| shape.axes()),
        OverlayOp::Intersection | OverlayOp::Union | OverlayOp::SymmetricDifference => inputs
            .iter()
            .fold(CoordinateAxes::XY, |axes, shape| axes.union(shape.axes())),
    }
}

mod areal;
mod assembly;
mod axis_groups;
pub(crate) mod cartesian_grid;
mod clip;
mod exact_partition;
pub(crate) mod operation_rows;
pub(in crate::geometry) use exact_partition::{DerivedPlanarDrawing, SourcePlanarDrawing};
mod line_merge;
pub(in crate::geometry) use exact_partition::grid::polygonize_grid;
pub(in crate::geometry) use exact_partition::{FrozenPlanarComplex, SelectedPlanarComplex};
mod nary;
pub(in crate::geometry) use nary::empty_nary_overlay_shape;
mod noding;
mod rect;
mod shape;

#[cfg(test)]
pub(in crate::geometry) use areal::binary_areal_overlay;
pub(in crate::geometry) use areal::ray_crossing;
pub(crate) use assembly::merge_chains;
pub(in crate::geometry) use assembly::{merge_geographic_chains, merge_line_chains};
pub(crate) use clip::intersect_rectangle;
pub(super) use clip::polygon_parts_to_shape;
pub(in crate::geometry) use exact_partition::model::{
    ExactChainView, ExactMetricNode, ExactMetricSpan, ExactMetricSupport, ExactPartition,
    ExactSourceInventory, NodeId, StagedExactSources, StagedRelationItem, StagedSourceComponent,
};
pub(in crate::geometry) use exact_partition::operations::{
    clip_non_areal_rectangle, clip_polygonal_rectangle, clip_polygonal_rectangle_exact_paths,
};
pub(in crate::geometry) use exact_partition::ordinates::SourceRecordScratch;
pub(in crate::geometry) use exact_partition::serialize::ExactLineEmission;
pub(in crate::geometry) use exact_partition::subdivision::{
    SubdivisionPart, SubdivisionRootCatalog, SubdivisionTraceRequest,
};
#[cfg(test)]
pub(crate) use exact_partition::support_queries::cartesian_support_nonempty;
pub(crate) use exact_partition::support_queries::{
    occupied_cartesian_area, occupied_cartesian_area_scaled, occupied_cartesian_support,
};
pub(in crate::geometry) use exact_partition::winding::homogeneous_midpoint;
pub(in crate::geometry) use exact_partition::{
    AreaLocationStrategy, ExactPointForest, OverlayPolygonPartWithSources,
    emitted_pair_preserves_incidence, segments_within_chebyshev,
};
#[cfg(test)]
pub(in crate::geometry) use exact_partition::{
    partition_builds, partition_metrics, reset_partition_builds,
};
#[cfg(test)]
pub(crate) use exact_partition::{partition_calls, reset_partition_calls};
#[cfg(test)]
pub(crate) use exact_partition::{
    reset_source_span_view_order_counts, source_span_view_order_counts,
};
pub(in crate::geometry) use nary::{
    binary_cartesian_difference_without_partition_budget,
    overlay_all_geographic_chart_with_sources, overlay_view_error,
};
pub(crate) use nary::{
    overlay_all, overlay_all_geographic_chart, overlay_all_geographic_output_with_metric_and_frame,
    overlay_all_geographic_with_metric_and_frame, overlay_all_with_metric,
    overlay_binary_cartesian_with_bounds,
};
pub(crate) use rect::{rect_polygon, rectangle_bounds};
#[cfg(test)]
#[path = "overlay/clip/extracted_tests.rs"]
mod rectangle_clip_tests;
#[cfg(test)]
#[path = "overlay/tests/support.rs"]
mod test_support;
