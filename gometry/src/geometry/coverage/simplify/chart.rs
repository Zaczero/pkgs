//! Joint Chart edits borrowing one admitted native coverage and its originals.
//!
//! Physical node IDs and symbolic curve branches stay with the analysis owner.
//! Local affine sweeps avoid pinned cuts/poles; publication filters that same
//! owner's original recipient walks and original-record field requests.

use std::borrow::Borrow;

use super::measurement::AffineMeasurement;
use super::{chains, simplify_chain_guarded_with_try_remove};
use crate::crs::ResolvedMetric;
use crate::error::Result;
use crate::geometry::coverage::validate_polygonal_rows;
use crate::geometry::topology::{ChartCoverageInterface, ChartCoverageSimplification};
use crate::geometry::{
    CoordinateAxes, GeometryErrorKind, MultiPolygon, Segment, Shape, SimplifyMethod,
    SourceArcContext, TopologyDomain, XY,
};

mod guard;
#[cfg(test)]
mod tests;

impl chains::Interface for ChartCoverageInterface {
    fn nodes(&self) -> [u32; 2] {
        self.nodes
    }
    fn rows(&self) -> [Option<usize>; 2] {
        self.rows
    }
}

pub(super) fn simplify<S: Borrow<Shape>>(
    rows: &[S],
    metric: &ResolvedMetric,
    tolerance: f64,
    method: SimplifyMethod,
    simplify_boundary: bool,
    context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    protected: Option<&dyn Fn(XY) -> Result<bool>>,
) -> Result<Vec<Shape>> {
    let TopologyDomain::Chart(frame) = context.domain() else {
        unreachable!("Chart source simplification requires its native domain")
    };
    validate_polygonal_rows(rows)?;
    let analysis = crate::geometry::analyze_geographic_coverage(rows, frame, "coverage_simplify")?;
    if !analysis.is_valid() {
        return Err(GeometryErrorKind::InvalidCoverage {
            operation: "coverage_simplify",
        }
        .into());
    }
    let original = || rows.iter().map(|row| row.borrow().clone()).collect();
    if tolerance == 0.0 {
        return Ok(original());
    }
    let view = analysis.simplification()?;
    let interfaces = view.interfaces();
    if interfaces.is_empty()
        || (!simplify_boundary
            && interfaces
                .iter()
                .all(|edge| edge.rows.iter().any(Option::is_none)))
    {
        return Ok(original());
    }
    let (_, chains) = chains::chains(interfaces);
    let pinned = pin_vertices(&view, frame, protected)?;
    let definitions = if matches!(method, SimplifyMethod::Dp) {
        (0..interfaces.len())
            .map(|index| view.original_endpoint_cover(index))
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let measurement = AffineMeasurement::new(metric, tolerance, method);
    let (mut guard, entries) = guard::Guard::new(interfaces, frame.longitude().period());
    let mut keep = vec![true; view.node_count()];
    let mut changed = false;
    for chain in &chains {
        let first_span = *chain.spans.first().expect("a chain has an interface");
        #[expect(
            clippy::indexing_slicing,
            reason = "the chain was extracted from this exact interface inventory"
        )]
        let first = &interfaces[first_span];
        if !simplify_boundary && first.rows.iter().any(Option::is_none) {
            continue;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the simplifier's positions address this retained chain"
        )]
        let node_at = |index: usize| chain.nodes[index];
        let point = |index| view.node(node_at(index));
        let cyclic = chain.nodes.first() == chain.nodes.last();
        #[expect(
            clippy::indexing_slicing,
            reason = "one sweep guard entry was issued for every original interface span"
        )]
        let mut live = chain
            .spans
            .iter()
            .map(|&span| Some(entries[span]))
            .collect::<Vec<_>>();
        let kept = simplify_chain_guarded_with_try_remove(
            chain.nodes.len(),
            |index| point(index).xy(),
            cyclic,
            &|before, index, after| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "chain nodes are issued by the native view that owns this pin column"
                )]
                let is_pinned = pinned[node_at(index) as usize];
                if is_pinned {
                    return Ok(None);
                }
                let points = [point(before).xy(), point(index).xy(), point(after).xy()];
                let lo = points.iter().map(|p| p.x).fold(f64::INFINITY, f64::min);
                let hi = points.iter().map(|p| p.x).fold(f64::NEG_INFINITY, f64::max);
                if hi - lo > frame.longitude().half_period() {
                    return Ok(None);
                }
                // Retained ports serialize through the ordinary Chart
                // connection. A half-period tie must keep this native bank.
                if frame
                    .longitude()
                    .chart_transit(points[0].x, points[2].x)
                    .expect("native shortcut endpoints have an admitted Chart connection")
                    != 0
                {
                    return Ok(None);
                }
                if matches!(method, SimplifyMethod::Dp)
                    && super::original_span_window(before, after, chain.nodes.len()).any(
                        |position| {
                            let span = *chain.spans.get(position).expect("original interface span");
                            definitions
                                .get(span)
                                .expect("interface source cover")
                                .is_none()
                        },
                    )
                {
                    return Ok(None);
                }
                measurement.candidate(
                    0,
                    super::original_span_window(before, after, chain.nodes.len()).count(),
                    points,
                )
            },
            |before, index, after, previous, _, next| {
                if matches!(method, SimplifyMethod::Dp) {
                    let window = || super::original_span_window(before, after, chain.nodes.len());
                    let native = window()
                        .chain(std::iter::once(after))
                        .map(|index| point(index).xy());
                    let original = window().flat_map(|position| {
                        definitions
                            .get(*chain.spans.get(position).expect("original interface span"))
                            .expect("interface source cover")
                            .as_ref()
                            .expect("unresolved original windows stay pinned")
                            .iter()
                            .copied()
                    });
                    if !measurement.admits(native.chain(original), Segment {
                        start: previous,
                        end: next,
                    })? {
                        return Ok(false);
                    }
                }
                // Both live uses remain installed until the replacement sweep commits.
                #[expect(
                    clippy::indexing_slicing,
                    reason = "both retained positions have one slot in the admitted chain use column"
                )]
                let old = [before, index]
                    .map(|position| live[position].expect("retained span starts a live use"));
                let Some(replacement) = guard.try_replace(
                    [before, index, after].map(node_at),
                    [point(before), point(index), point(after)],
                    &old,
                )?
                else {
                    return Ok(false);
                };
                for (position, use_) in [(before, Some(replacement)), (index, None)] {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the admitted sweep replaces the same two retained use slots"
                    )]
                    let slot = &mut live[position];
                    *slot = use_;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the published keep column uses the same native node census"
                )]
                let retained = &mut keep[node_at(index) as usize];
                *retained = false;
                Ok(true)
            },
        )?;
        changed |= kept.len() != chain.nodes.len();
    }
    drop((guard, entries, definitions, chains, pinned));
    if !changed {
        return Ok(original());
    }
    let axes = rows
        .iter()
        .map(|row| row.borrow().axes())
        .collect::<Vec<CoordinateAxes>>();
    let output = view.publish(&keep, &axes, context)?;
    output
        .into_iter()
        .zip(rows)
        .map(|(shape, input)| {
            let input = input.borrow();
            if input.is_empty() {
                return Ok(input.clone());
            }
            match (input, shape) {
                (Shape::MultiPolygon(_), Shape::Polygon(polygon)) => Ok(Shape::MultiPolygon(
                    MultiPolygon::from_dense(vec![polygon])
                        .expect("one published polygon is a nonempty axis-homogeneous payload"),
                )),
                (_, shape) => Ok(shape),
            }
        })
        .collect()
}

fn pin_vertices(
    view: &ChartCoverageSimplification<'_>,
    frame: crate::geographic::GeographicFrame,
    protected: Option<&dyn Fn(XY) -> Result<bool>>,
) -> Result<Vec<bool>> {
    let mut cut = vec![false; view.node_count()];
    let mut seam_uses = vec![0_u8; view.node_count()];
    let mut seam_bank = vec![None; view.node_count()];
    let seam = -frame.longitude().half_period();
    for edge in view.interfaces() {
        let same_seam_bank = edge.curve.turns[0] == edge.curve.turns[1]
            && edge.curve.points.iter().all(|point| {
                crate::geometry::same_topological_coordinate(point.x, seam)
                    && !crate::geometry::same_topological_coordinate(point.y.abs(), frame.pole())
            });
        let bank = (edge.curve.turns[0], chains::Interface::class(edge));
        let crosses = edge.curve.turns[0] != edge.curve.turns[1]
            || frame
                .longitude()
                .edge_exceeds_half_period(edge.curve.points[0].x, edge.curve.points[1].x);
        for node in edge.nodes {
            let index = node as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "every interface endpoint was admitted into the shared physical-node roster"
            )]
            let (pinned, count, entry) = (
                &mut cut[index],
                &mut seam_uses[index],
                &mut seam_bank[index],
            );
            *pinned |= view.is_chart_cut(node) || crosses;
            *count = count.saturating_add(1);
            if *count == 1 && same_seam_bank {
                *entry = Some(bank);
            } else if !same_seam_bank || *entry != Some(bank) {
                *entry = None;
            }
        }
    }
    // A degree-two through-station on one native seam bank is not a seam
    // transition. Its two source uses and their row pair remain on that bank.
    let seam_through = seam_uses
        .iter()
        .zip(&seam_bank)
        .zip(&mut cut)
        .map(|((&count, bank), pin)| {
            let through = count == 2 && bank.is_some();
            *pin &= !through;
            through
        })
        .collect::<Vec<_>>();
    if let Some(protected) = protected {
        for (node, pin) in cut.iter_mut().enumerate() {
            *pin |= protected(
                view.node(u32::try_from(node).expect("admitted Q node"))
                    .xy(),
            )?;
        }
    }
    let mut pinned = cut.clone();
    #[expect(
        clippy::indexing_slicing,
        reason = "interface node IDs were issued by the pin columns' native roster"
    )]
    let is_cut = |node: u32| cut[node as usize];
    for edge in view.interfaces() {
        if edge.nodes.into_iter().any(is_cut) {
            for node in edge.nodes {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "through-bank roles and the final mask share this physical endpoint ordinal"
                )]
                let (through, pin) = (seam_through[node as usize], &mut pinned[node as usize]);
                *pin |= !through;
            }
        }
    }
    Ok(pinned)
}
