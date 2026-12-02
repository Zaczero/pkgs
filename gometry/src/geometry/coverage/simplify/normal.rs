//! Joint normal-sphere simplification over one valid canonical coverage.
//!
//! Each interface is simplified once. Original source sections survive all
//! removals; field resolution and original row layouts borrow the same owner.

use std::borrow::Borrow;

use geographiclib_rs::Geodesic;

use super::{
    chains, original_span_window, original_window_priority, simplify_chain_guarded_with_try_remove,
};
use crate::crs::{
    GeodesicMetric, NormalDistanceCurve, NormalDistanceSection, NormalSectionEndpoint,
};
use crate::error::{ErrorKind, Result};
use crate::geometry::clearance::normal_section::sections_deviation;
use crate::geometry::constructive::{
    NormalShortcutGuard, normal_simplification_area, normal_simplification_shortcut,
};
use crate::geometry::distance::{
    selected_known_normal_endpoints_at_nodes, selected_normal_endpoint,
};
use crate::geometry::topology::{SelectedSphericalSupport, SphericalCoverage, SphericalSourceSpan};
use crate::geometry::{
    ExpansionBudget, GeometryErrorKind, Point, Shape, SimplifyMethod, SourceArcContext,
    TopologyDomain, XY,
};

mod publication;
#[cfg(test)]
mod tests;

/// A unique native interface and its original left/right recipients.
struct Interface<'a> {
    span: SphericalSourceSpan<'a>,
    rows: [Option<usize>; 2],
}

impl chains::Interface for Interface<'_> {
    fn nodes(&self) -> [u32; 2] {
        self.span.nodes()
    }
    fn rows(&self) -> [Option<usize>; 2] {
        self.rows
    }
}

/// Original curve and endpoint qualification for one native selected span.
struct OriginalSection {
    curve: NormalDistanceCurve,
    endpoints: [NormalSectionEndpoint; 2],
    eligibility: [f64; 2],
}

/// A complete original span cover, or a span that cannot qualify a shortcut.
enum SpanSources<'a> {
    Sections(Vec<NormalDistanceSection<'a>>),
    Unresolved,
}

/// Reconnect shared interfaces once and publish original recipients from this owner.
pub(super) fn simplify<S: Borrow<Shape>>(
    rows: &[S],
    metric: &GeodesicMetric,
    tolerance: f64,
    method: SimplifyMethod,
    simplify_boundary: bool,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    protected: Option<&dyn Fn(XY) -> Result<bool>>,
) -> Result<Vec<Shape>> {
    let TopologyDomain::Spherical(frame) = context.domain() else {
        unreachable!("normal coverage simplification requires its native source domain")
    };
    let coverage = SphericalCoverage::build(rows, context.domain())?;
    let interfaces = coverage
        .interfaces()?
        .map(|(span, rows)| Interface { span, rows })
        .collect::<Vec<_>>();
    if tolerance == 0.0
        || interfaces.is_empty()
        || (!simplify_boundary
            && interfaces
                .iter()
                .all(|interface| !interface.rows.iter().all(Option::is_some)))
    {
        return Ok(rows.iter().map(|row| row.borrow().clone()).collect());
    }
    let recipients = coverage.row_supports()?;
    // Node/catalog access belongs to the common owner, independently of this
    // recipient's selection. No additional union layout is needed.
    let support = recipients
        .first()
        .expect("interfaces have an original recipient");
    let (node_count, chains) = chains::chains(&interfaces);
    let (mut guard, entries) = NormalShortcutGuard::new(
        |node| support.node(node).1,
        interfaces.iter().map(|interface| interface.span.nodes()),
        recipients
            .iter()
            .flat_map(|row| row.layout().points.iter().copied()),
    );
    let definitions = if matches!(method, SimplifyMethod::Dp) {
        original_sections(support, &interfaces)?
    } else {
        Vec::new()
    };
    let unit = Geodesic::new(1.0, metric.geodesic.f);
    let sources = definitions
        .iter()
        .map(|definitions| {
            let Some(definitions) = definitions else {
                return Ok(SpanSources::Unresolved);
            };
            let mut sections = Vec::with_capacity(definitions.len());
            for definition in definitions {
                match NormalDistanceSection::new(
                    &definition.curve,
                    definition.endpoints,
                    definition.eligibility,
                    &unit,
                ) {
                    Ok(section) => sections.push(section),
                    Err(error) if unresolved(&error) => return Ok(SpanSources::Unresolved),
                    Err(error) => return Err(error),
                }
            }
            Ok(SpanSources::Sections(sections))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut keep = vec![true; node_count];
    let mut changed = false;
    let mut work = ExpansionBudget::new("coverage_simplify", "tolerance");
    for chain in &chains {
        let first = interfaces
            .get(*chain.spans.first().expect("a chain contains an interface"))
            .expect("chain interface");
        if !simplify_boundary && !first.rows.iter().all(Option::is_some) {
            continue;
        }
        let count = chain.nodes.len();
        let cyclic = chain.nodes.first() == chain.nodes.last();
        let node = |index| *chain.nodes.get(index).expect("source chain vertex");
        let point = |index| {
            let ([x, y], _) = support.node(node(index));
            Point::new_raw_xy(x, y)
        };
        let pinned = protected_vertices(chain, &point, cyclic, protected)?;
        let mut live = chain
            .spans
            .iter()
            .map(|&span| {
                Some(
                    entries
                        .get(span)
                        .expect("canonical interface token")
                        .clone(),
                )
            })
            .collect::<Vec<_>>();
        let candidate = |before, index, after| {
            if pinned
                .as_ref()
                .is_some_and(|pinned| *pinned.get(index).expect("source chain pin"))
            {
                return Ok(None);
            }
            match method {
                SimplifyMethod::Dp => {
                    if original_span_window(before, after, count).any(|position| {
                        let span = *chain.spans.get(position).expect("original interface span");
                        matches!(sources.get(span), Some(SpanSources::Unresolved) | None)
                    }) {
                        return Ok(None);
                    }
                    Ok(Some(original_window_priority(
                        0,
                        original_span_window(before, after, count).count(),
                    )))
                },
                SimplifyMethod::Vw => normal_simplification_area(
                    metric,
                    frame,
                    [point(before), point(index), point(after)],
                    tolerance,
                ),
            }
        };
        let kept = simplify_chain_guarded_with_try_remove(
            count,
            |index| point(index).xy(),
            cyclic,
            &candidate,
            |before, index, after, _, _, _| {
                let Some(shortcut) =
                    normal_simplification_shortcut(frame, [point(before), point(after)])?
                else {
                    return Ok(false);
                };
                if matches!(method, SimplifyMethod::Dp) {
                    let target = NormalDistanceSection::original(&shortcut, &unit)?;
                    let sections =
                        original_span_window(before, after, count).flat_map(|position| {
                            let span = *chain.spans.get(position).expect("original interface span");
                            match sources.get(span).expect("original interface source cover") {
                                SpanSources::Sections(sections) => sections.as_slice(),
                                SpanSources::Unresolved => {
                                    unreachable!("unresolved source span cannot enter the queue")
                                },
                            }
                        });
                    let bounds =
                        sections_deviation(metric, sections, &target, tolerance, &mut work)?;
                    let within = bounds.bounds.upper <= tolerance;
                    if !within {
                        return Ok(false);
                    }
                }
                let removed = [before, index].map(|vertex| {
                    std::slice::from_ref(
                        live.get(vertex)
                            .expect("vertex belongs to this interface")
                            .as_ref()
                            .expect("a live vertex starts a live arc"),
                    )
                });
                let Some(replacement) =
                    guard.try_replace([node(before), node(index), node(after)], removed)?
                else {
                    return Ok(false);
                };
                *live.get_mut(before).expect("previous live arc") = Some(replacement);
                *live.get_mut(index).expect("removed live arc") = None;
                *keep
                    .get_mut(node(index) as usize)
                    .expect("canonical retained vertex") = false;
                Ok(true)
            },
        )?;
        changed |= kept.len() != count;
    }
    drop(guard);
    drop(entries);
    drop(sources);
    drop(definitions);
    drop(chains);
    if !changed {
        return Ok(rows.iter().map(|row| row.borrow().clone()).collect());
    }
    publication::publish(rows, &recipients, &interfaces, &keep, context)
}

fn protected_vertices(
    chain: &chains::Chain,
    point: &impl Fn(usize) -> Point,
    cyclic: bool,
    protected: Option<&dyn Fn(XY) -> Result<bool>>,
) -> Result<Option<Vec<bool>>> {
    let Some(protected) = protected else {
        return Ok(None);
    };
    let count = chain.nodes.len();
    let mut pinned = vec![false; count];
    for index in 0..count {
        if !protected(point(index).xy())? {
            continue;
        }
        *pinned.get_mut(index).expect("source chain pin") = true;
        if let Some(previous) = index.checked_sub(1) {
            *pinned.get_mut(previous).expect("source previous pin") = true;
        } else if cyclic && count > 1 {
            *pinned
                .get_mut(count.wrapping_sub(2))
                .expect("source closing neighbor") = true;
        }
        if let Some(next) = pinned.get_mut(index.wrapping_add(1)) {
            *next = true;
        } else if cyclic && count > 1 {
            *pinned.get_mut(1).expect("source opening neighbor") = true;
        }
    }
    if cyclic && count > 1 {
        let closure = *pinned.last().expect("closed chain has a last pin");
        *pinned.first_mut().expect("closed chain has a first pin") |= closure;
    }
    Ok(Some(pinned))
}

fn unresolved(error: &crate::error::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::UnrepresentableOutput { .. })
    )
}

fn original_sections(
    support: &SelectedSphericalSupport<'_>,
    interfaces: &[Interface<'_>],
) -> Result<Vec<Option<Vec<OriginalSection>>>> {
    let known = selected_known_normal_endpoints_at_nodes(
        support,
        interfaces
            .iter()
            .flat_map(|interface| interface.span.nodes()),
    )?;
    interfaces
        .iter()
        .map(|interface| {
            let mut sections = Vec::new();
            for (source, eligibility, forward) in interface.span.eligible_sources() {
                let (_, path) = support
                    .sources()
                    .original_edge_path(source)
                    .expect("native contributor is an original source edge");
                let Some(curve) =
                    NormalDistanceCurve::new(support.frame(), path.edge_points(source))?
                else {
                    return Ok(None);
                };
                let mut nodes = interface.span.nodes();
                if !forward {
                    nodes.reverse();
                }
                let [start, end] = nodes;
                let first = match selected_normal_endpoint(support, source, start, &known) {
                    Ok(endpoint) => endpoint,
                    Err(error) if unresolved(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                let second = match selected_normal_endpoint(support, source, end, &known) {
                    Ok(endpoint) => endpoint,
                    Err(error) if unresolved(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                sections.push(OriginalSection {
                    curve,
                    endpoints: [first, second],
                    eligibility,
                });
            }
            Ok((!sections.is_empty()).then_some(sections))
        })
        .collect()
}
