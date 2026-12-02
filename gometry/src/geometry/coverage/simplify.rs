use std::collections::BinaryHeap;

use crate::error::Result;
use crate::geometry::overlay::SourceRecordScratch;
mod cartesian_rebuild;
mod chain;
mod chains;
mod chart;
mod guard;
mod measurement;
mod normal;

use cartesian_rebuild::rebuild_row;
pub(crate) use chain::vw_area_tolerance;
use chain::{Chain, SimplifiedChain, exact_chain};
pub(in crate::geometry) use chain::{
    original_span_window, original_window_priority, simplify_chain_guarded,
    simplify_chain_guarded_with_try_remove, simplify_chain_kept_with_try_remove, triangle_area,
};
pub(in crate::geometry) use guard::TopologyGuard;

use crate::geometry::coverage::{AABB, Reverse, valid_coverage_rows};
use crate::geometry::overlay::{ExactChainView, ExactPartition, ExactSourceInventory, NodeId};
use crate::geometry::segment_index::ChordIndex;
use crate::geometry::{
    BulkRTree, GeometryErrorKind, Orientation, PointKey, Segment, Shape, SimplifyMethod,
    SourceArcContext, TopologyDomain, XY, orientation, point_segment_distance, same_point,
    same_topological_coordinate, segment_contact_exact, undirected_segment_edge_key,
};

// --- Simplification ---------------------------------------------------------

/// Simplify a valid polygonal coverage's boundaries, preserving topology.
///
/// Shared interfaces are derived from exact partition incidence, simplified
/// once, and replayed to every source owner. `simplify_boundary` controls
/// whether exterior (unshared) chains simplify too.
pub(crate) fn coverage_simplify_with_context<S: std::borrow::Borrow<Shape>>(
    rows: &[S],
    tolerance: f64,
    method: SimplifyMethod,
    simplify_boundary: bool,
    metric: &crate::crs::ResolvedMetric,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> Result<Vec<Shape>> {
    coverage_simplify_protected(
        rows,
        tolerance,
        method,
        simplify_boundary,
        metric,
        source_context,
        None,
    )
}

#[expect(
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "pinned flags match the chain length, and cyclic neighbors are accessed only after the length guards"
)]
pub(in crate::geometry) fn coverage_simplify_protected<S: std::borrow::Borrow<Shape>>(
    rows: &[S],
    tolerance: f64,
    method: SimplifyMethod,
    simplify_boundary: bool,
    metric: &crate::crs::ResolvedMetric,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    protected: Option<&dyn Fn(XY) -> Result<bool>>,
) -> Result<Vec<Shape>> {
    if !(tolerance.is_finite() && tolerance >= 0.0) {
        return Err(GeometryErrorKind::NonNegativeFinite("tolerance", tolerance).into());
    }
    let domain = source_context.domain();
    if let crate::crs::ResolvedMetric::Geodesic(metric) = metric {
        for row in rows {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, row.borrow())?;
        }
    }
    if matches!(domain, TopologyDomain::Spherical(_)) {
        let crate::crs::ResolvedMetric::Geodesic(metric) = metric else {
            return Err(crate::crs::CrsError::invalid(
                "spherical coverage simplification requires a geographic measuring surface",
            ));
        };
        return normal::simplify(
            rows,
            metric,
            tolerance,
            method,
            simplify_boundary,
            source_context,
            protected,
        );
    }
    if matches!(domain, TopologyDomain::Chart(_)) {
        return chart::simplify(
            rows,
            metric,
            tolerance,
            method,
            simplify_boundary,
            source_context,
            protected,
        );
    }
    let identity = same_topological_coordinate(tolerance, 0.0);
    if identity {
        let prepared = valid_coverage_rows(rows, "coverage_simplify", domain)?.rows;
        return Ok(prepared.iter().map(|row| row.shape.clone()).collect());
    }

    let mut prepared = valid_coverage_rows(rows, "coverage_simplify", domain)?.rows;

    let mut all_segments = Vec::with_capacity(prepared.iter().map(|row| row.segments.len()).sum());
    for row in &mut prepared {
        all_segments.extend_from_slice(&row.segments);
        row.segments = Vec::new();
    }
    let source_refs: Vec<&Shape> = prepared.iter().map(|row| row.shape).collect();
    let inventory = ExactSourceInventory::from_shapes(&source_refs)?;
    let mut budget = crate::geometry::ExpansionBudget::new("coverage_simplify", "exact partition");
    let partition = inventory.partition(&mut budget)?;
    drop(source_refs);
    let views = partition.coverage_chain_views(inventory.source_operands())?;
    let source_spans = partition.source_span_views(inventory.source_segments())?;
    let mut chain_sources = vec![Vec::new(); views.chains.len()];
    for (source, spans) in source_spans.iter().enumerate() {
        for &(span, _) in spans {
            let chain = *views
                .chain_of_span
                .get(span as usize)
                .expect("source span belongs to the coverage chain inventory");
            let sources = chain_sources
                .get_mut(chain as usize)
                .expect("coverage span has a chain owner");
            if sources.last() != Some(&source) {
                sources.push(source);
            }
        }
    }
    let mut chains = Vec::with_capacity(views.chains.len());
    for (view, sources) in views.chains.into_iter().zip(&chain_sources) {
        chains.push(exact_chain(
            &partition,
            view,
            sources,
            inventory.source_segments(),
        ));
    }
    drop(chain_sources);
    let mut guard = TopologyGuard::new(
        &all_segments,
        all_segments
            .iter()
            .flat_map(|segment| {
                [[segment.start.x, segment.start.y], [
                    segment.end.x,
                    segment.end.y,
                ]]
            })
            .collect(),
    );
    let measurement = measurement::AffineMeasurement::new(metric, tolerance, method);
    let simplified: Vec<SimplifiedChain> = chains
        .iter()
        .map(|chain| {
            if !simplify_boundary && !chain.shared {
                return Ok(SimplifiedChain {
                    kept: (0..chain.points.len()).collect(),
                });
            }
            let cyclic = chain.points.len() > 1
                && chain
                    .points
                    .first()
                    .zip(chain.points.last())
                    .is_some_and(|(&first, &last)| same_point(first, last));
            let xy = |index| {
                *chain
                    .points
                    .get(index)
                    .expect("simplification index is within its chain")
            };
            let pinned = if let Some(protected) = protected {
                let mut pinned = vec![false; chain.points.len()];
                for (index, &point) in chain.points.iter().enumerate() {
                    if protected(point)? {
                        pinned[index] = true;
                        if index > 0 {
                            pinned[index - 1] = true;
                        } else if cyclic && chain.points.len() > 1 {
                            pinned[chain.points.len() - 2] = true;
                        }
                        if index + 1 < chain.points.len() {
                            pinned[index + 1] = true;
                        } else if cyclic && chain.points.len() > 1 {
                            pinned[1] = true;
                        }
                    }
                }
                if cyclic && chain.points.len() > 1 {
                    pinned[0] |= pinned[chain.points.len() - 1];
                }
                Some(pinned)
            } else {
                None
            };
            let kept = simplify_chain_guarded_with_try_remove(
                chain.points.len(),
                xy,
                cyclic,
                &|before, index, after| {
                    if pinned.as_ref().is_some_and(|pinned| pinned[index]) {
                        return Ok(None);
                    }
                    measurement.candidate(
                        0,
                        original_span_window(before, after, chain.points.len()).count(),
                        [xy(before), xy(index), xy(after)],
                    )
                },
                |before, _index, after, previous, point, next| {
                    if !measurement.admits(
                        original_span_window(before, after, chain.points.len())
                            .chain(std::iter::once(after))
                            .map(xy),
                        Segment {
                            start: previous,
                            end: next,
                        },
                    )? {
                        return Ok(false);
                    }
                    Ok(guard.try_remove(previous, point, next, &chain.source_edge_keys))
                },
            )?;
            Ok(SimplifiedChain { kept })
        })
        .collect::<Result<Vec<_>>>()?;
    drop(guard);
    drop(all_segments);
    if chains
        .iter()
        .zip(&simplified)
        .all(|(chain, simplified)| chain.points.len() == simplified.kept.len())
    {
        return Ok(prepared.iter().map(|row| row.shape.clone()).collect());
    }

    let source_ring_ranges = inventory.source_ring_segment_ranges()?;
    let mut source_ring_cursor = 0;
    let axes = prepared
        .iter()
        .fold(crate::geometry::CoordinateAxes::XY, |axes, row| {
            axes.union(row.shape.axes())
        });
    let mut records = SourceRecordScratch::new(&inventory, &partition, axes);
    let output = prepared
        .iter()
        .enumerate()
        .map(|(recipient, row)| {
            rebuild_row(
                row.shape,
                &mut source_ring_cursor,
                &source_ring_ranges,
                inventory.source_segments(),
                &source_spans,
                &views.chain_of_span,
                &chains,
                &simplified,
                &partition,
                |node| {
                    let point = partition.nearest_xy(node);
                    let (z, m) = inventory.resolve_source_arrangement_ordinates(
                        &partition,
                        node,
                        row.shape.axes(),
                        source_context,
                        Some(u32::try_from(recipient).expect("admitted source operand")),
                        &mut records,
                    )?;
                    Ok(crate::geometry::Point::new_raw_axes(point.x, point.y, z, m))
                },
            )
        })
        .collect::<Result<Vec<_>>>()?;
    if source_ring_cursor != source_ring_ranges.len() {
        return Err(GeometryErrorKind::Invalid(
            "coverage rebuild left source ring ranges unused".into(),
        )
        .into());
    }
    Ok(output)
}
