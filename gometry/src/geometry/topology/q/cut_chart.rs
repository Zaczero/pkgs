use super::{
    ChartPole, ChartSpan, ChartSpanId, CutChart, ExactChartPoint, ExactGeographicChartInventory,
    ExactQuotientKey, ExactRational, ExactSourceRange, GeographicFrame, GeometryErrorKind,
    NodedExactChart, Ordering, PortCandidate, QNode, QNodeId, QNodeKey, QPort, QPortId, QSpanOwner,
    QuotientNodeId, ResourceError, Result, RingTransition, SourceEdgeId, SpanOccurrence,
    source_ring_transition,
};
use crate::collections::csr::CsrBuilder;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::work::{Unmetered, Work};

fn copy_key(key: &QNodeKey, work: &mut impl Work) -> Result<QNodeKey> {
    Ok(match key {
        QNodeKey::Source(id) => QNodeKey::Source(*id),
        QNodeKey::Cut(y) => QNodeKey::Cut(y.try_clone_with_work(work)?),
    })
}

fn copy_range(range: &ExactSourceRange, work: &mut impl Work) -> Result<ExactSourceRange> {
    Ok(ExactSourceRange {
        start: range.start.try_clone_with_work(work)?,
        end: range.end.try_clone_with_work(work)?,
    })
}

fn lifted_point(
    point: &ExactChartPoint,
    cut: &ExactRational,
    period: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactChartPoint> {
    let x = if point.x.try_cmp_with_work(cut, work)?.is_lt() {
        point.x.try_add_with_work(period, work)?
    } else {
        point.x.try_clone_with_work(work)?
    };
    Ok(ExactChartPoint::from_rationals(
        x,
        point.y.try_clone_with_work(work)?,
    ))
}

fn cut_node_key(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    latitude: &ExactRational,
    work: &mut impl Work,
) -> Result<QNodeKey> {
    let north = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::North));
    let south = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::South));
    if latitude.try_cmp_with_work(&north, work)?.is_eq() {
        work.charge_product_into_error(chart.nodes.len(), 1)?;
        return chart
            .nodes
            .iter()
            .find(|node| matches!(&node.key, ExactQuotientKey::NorthPole))
            .map(|node| QNodeKey::Source(node.id))
            .ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "a cut span reaches a pole without a quotient pole node".into(),
                )
                .into()
            });
    }
    if latitude.try_cmp_with_work(&south, work)?.is_eq() {
        work.charge_product_into_error(chart.nodes.len(), 1)?;
        return chart
            .nodes
            .iter()
            .find(|node| matches!(&node.key, ExactQuotientKey::SouthPole))
            .map(|node| QNodeKey::Source(node.id))
            .ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "a cut span reaches a pole without a quotient pole node".into(),
                )
                .into()
            });
    }
    Ok(QNodeKey::Cut(latitude.try_clone_with_work(work)?))
}

pub(in crate::geometry::topology::q) fn qnode_pole(
    chart: &NodedExactChart,
    key: &QNodeKey,
) -> Result<Option<ChartPole>> {
    let QNodeKey::Source(id) = key else {
        return Ok(None);
    };
    let node = chart.nodes.get(id.0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("a Q node references an unknown chart node".into())
    })?;
    Ok(match &node.key {
        ExactQuotientKey::NorthPole => Some(ChartPole::North),
        ExactQuotientKey::SouthPole => Some(ChartPole::South),
        ExactQuotientKey::Coordinate(_) | ExactQuotientKey::Seam(_) => None,
    })
}

fn add_cut_candidate(
    candidates: &mut Vec<PortCandidate>,
    point: &ExactChartPoint,
    cut: &ExactRational,
    period: &ExactRational,
    node: QNodeKey,
    work: &mut impl Work,
) -> Result<()> {
    let left = ExactChartPoint::from_rationals(
        cut.try_clone_with_work(work)?,
        point.y.try_clone_with_work(work)?,
    );
    let right = ExactChartPoint::from_rationals(
        cut.try_add_with_work(period, work)?,
        point.y.try_clone_with_work(work)?,
    );
    candidates.push(PortCandidate {
        point: left,
        node: copy_key(&node, work)?,
        cut: true,
    });
    candidates.push(PortCandidate {
        point: right,
        node,
        cut: true,
    });
    Ok(())
}

fn compare_qnode_keys(left: &QNodeKey, right: &QNodeKey, work: &mut impl Work) -> Result<Ordering> {
    match (left, right) {
        (QNodeKey::Source(left), QNodeKey::Source(right)) => Ok(left.cmp(right)),
        (QNodeKey::Source(_), QNodeKey::Cut(_)) => Ok(Ordering::Less),
        (QNodeKey::Cut(_), QNodeKey::Source(_)) => Ok(Ordering::Greater),
        (QNodeKey::Cut(left), QNodeKey::Cut(right)) => left.try_cmp_with_work(right, work),
    }
}

pub(in crate::geometry::topology::q) fn canonical_source_node_key(
    chart: &NodedExactChart,
    node: QuotientNodeId,
) -> Result<QNodeKey> {
    if chart.nodes.get(node.0 as usize).is_none() {
        return Err(GeometryErrorKind::Invalid(
            "a chart port references an unknown quotient node".into(),
        )
        .into());
    }
    Ok(QNodeKey::Source(node))
}

fn compare_qport_candidates(
    left: &PortCandidate,
    right: &PortCandidate,
    work: &mut impl Work,
) -> Result<Ordering> {
    let point = left.point.compare_lex_with_work(&right.point, work)?;
    Ok(if point.is_eq() {
        compare_qnode_keys(&left.node, &right.node, work)?
    } else {
        point
    })
}

fn unique_port_candidates(
    mut candidates: Vec<PortCandidate>,
    work: &mut impl Work,
) -> Result<(Vec<QPort>, Vec<QNodeKey>)> {
    try_sort_by_with_work(&mut candidates, work, compare_qport_candidates)?;
    work.charge_product_into_error(candidates.len(), 2)?;
    let mut ports: Vec<QPort> = Vec::with_capacity(candidates.len());
    let mut port_keys = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        work.charge_into_error(1)?;
        if let Some(previous) = ports.last()
            && previous
                .point
                .compare_lex_with_work(&candidate.point, work)?
                .is_eq()
        {
            let previous_key = port_keys.last().expect("each port has one node key");
            if !compare_qnode_keys(previous_key, &candidate.node, work)?.is_eq() {
                return Err(GeometryErrorKind::Invalid(
                    "one exact lifted point has two quotient identities".into(),
                )
                .into());
            }
            if !candidate.cut {
                ports
                    .last_mut()
                    .expect("a deduplicated candidate has a previous port")
                    .cut = false;
            }
            continue;
        }
        let id = QPortId(u32::try_from(ports.len()).map_err(|_| ResourceError::SizeOverflow)?);
        ports.push(QPort {
            id,
            point: candidate.point,
            node: QNodeId(0),
            cut: candidate.cut,
        });
        port_keys.push(candidate.node);
    }
    Ok((ports, port_keys))
}

#[expect(
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "binary search bounds remain within the sorted exact QPort array"
)]
fn find_qport_if_present(
    ports: &[QPort],
    point: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<Option<QPortId>> {
    let mut low = 0_usize;
    let mut high = ports.len();
    while low < high {
        work.charge_into_error(1)?;
        let middle = low + (high - low) / 2;
        match ports[middle].point.compare_lex_with_work(point, work)? {
            Ordering::Less => low = middle + 1,
            Ordering::Greater => high = middle,
            Ordering::Equal => return Ok(Some(ports[middle].id)),
        }
    }
    Ok(None)
}

fn find_qport(ports: &[QPort], point: &ExactChartPoint, work: &mut impl Work) -> Result<QPortId> {
    find_qport_if_present(ports, point, work)?
        .ok_or_else(|| GeometryErrorKind::Invalid("exact Q port was not interned".into()).into())
}

pub(in crate::geometry::topology::q) fn q_port_node(
    ports: &[QPort],
    point: &ExactChartPoint,
) -> Result<Option<QNodeId>> {
    find_qport_if_present(ports, point, &mut Unmetered)?
        .map(|port_id| {
            ports
                .get(port_id.0 as usize)
                .map(|port| port.node)
                .ok_or_else(|| GeometryErrorKind::Invalid("Q query port is unknown".into()).into())
        })
        .transpose()
}

fn split_owner_range(
    range: &ExactSourceRange,
    parameter: &ExactRational,
    source_forward: bool,
    work: &mut impl Work,
) -> Result<(ExactSourceRange, ExactSourceRange)> {
    let width = range.end.try_subtract_with_work(&range.start, work)?;
    let middle = if source_forward {
        range
            .start
            .try_add_with_work(&width.try_product_with_work(parameter, work)?, work)?
    } else {
        range
            .end
            .try_subtract_with_work(&width.try_product_with_work(parameter, work)?, work)?
    };
    if source_forward {
        Ok((
            ExactSourceRange {
                start: range.start.try_clone_with_work(work)?,
                end: middle.try_clone_with_work(work)?,
            },
            ExactSourceRange {
                start: middle,
                end: range.end.try_clone_with_work(work)?,
            },
        ))
    } else {
        Ok((
            ExactSourceRange {
                start: middle.try_clone_with_work(work)?,
                end: range.end.try_clone_with_work(work)?,
            },
            ExactSourceRange {
                start: range.start.try_clone_with_work(work)?,
                end: middle,
            },
        ))
    }
}

fn push_span_occurrence(
    occurrences: &mut Vec<SpanOccurrence>,
    start: ExactChartPoint,
    end: ExactChartPoint,
    owner: &super::super::exact::ExactSpanOwner,
    source_range: ExactSourceRange,
    source_forward: bool,
    chart_shift: i64,
    work: &mut impl Work,
) -> Result<()> {
    let lift = owner
        .lift
        .checked_sub(chart_shift)
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_into_error(1)?;
    occurrences.push(SpanOccurrence {
        start,
        end,
        source_edge: owner.source_edge,
        source_range,
        source_forward,
        lift,
    });
    Ok(())
}

/// Build geometric cells and separately indexed original source lookup keys.
pub(in crate::geometry::topology::q) fn make_cut_chart(
    frame: GeographicFrame,
    sources: &ExactGeographicChartInventory,
    chart: &NodedExactChart,
    cut: &ExactRational,
) -> Result<(CutChart, Vec<QNodeKey>)> {
    make_cut_chart_with_work(frame, sources, chart, cut, &mut Unmetered)
}

/// Split retained Chart atoms at a port-free cut on the caller's work account.
pub(super) fn make_cut_chart_with_work(
    frame: GeographicFrame,
    sources: &ExactGeographicChartInventory,
    chart: &NodedExactChart,
    cut: &ExactRational,
    work: &mut impl Work,
) -> Result<(CutChart, Vec<QNodeKey>)> {
    make_cut_chart_with_transitions_and_work(frame, chart, cut, work, |source, reversed| {
        source_ring_transition(sources, source, reversed)
    })
}

/// Sew the same geometric cut with caller-owned source or derived transitions.
///
/// Derived relationships have interval bindings rather than original rings and
/// return `None` here. Their selected row sides are composed after native global
/// face hosting, without manufacturing original source-ring identities.
pub(in crate::geometry::topology::q) fn make_cut_chart_with_transitions(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    cut: &ExactRational,
    transition: impl FnMut(SourceEdgeId, bool) -> Result<Option<RingTransition>>,
) -> Result<(CutChart, Vec<QNodeKey>)> {
    make_cut_chart_with_transitions_and_work(frame, chart, cut, &mut Unmetered, transition)
}

#[expect(
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "native QPort and ChartAtom IDs index the noder's aligned columns"
)]
fn make_cut_chart_with_transitions_and_work(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    cut: &ExactRational,
    work: &mut impl Work,
    mut transition: impl FnMut(SourceEdgeId, bool) -> Result<Option<RingTransition>>,
) -> Result<(CutChart, Vec<QNodeKey>)> {
    let period = ExactRational::from_f64(frame.longitude().period());
    let cut_east = cut.try_add_with_work(&period, work)?;
    let port_capacity = chart
        .ports
        .len()
        .checked_add(
            chart
                .atoms
                .len()
                .checked_mul(2)
                .ok_or(ResourceError::SizeOverflow)?,
        )
        .ok_or(ResourceError::SizeOverflow)?;
    let occurrence_capacity = chart
        .atoms
        .len()
        .checked_mul(2)
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(port_capacity, 1)?;
    let mut candidates = Vec::with_capacity(port_capacity);
    work.charge_product_into_error(occurrence_capacity, 1)?;
    let mut occurrences = Vec::with_capacity(occurrence_capacity);
    for (node, source_ports) in chart.nodes_with_ports() {
        work.charge_into_error(1)?;
        let key = canonical_source_node_key(chart, node.id)?;
        for &port_id in source_ports {
            work.charge_into_error(1)?;
            let port = chart.ports.get(port_id.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("exact Q node has an unknown port".into())
            })?;
            candidates.push(PortCandidate {
                point: lifted_point(&port.point, cut, &period, work)?,
                node: copy_key(&key, work)?,
                cut: false,
            });
        }
    }

    for atom in &chart.atoms {
        work.charge_into_error(1)?;
        let start_port = chart.ports.get(atom.ports[0].0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("an exact chart atom has no start port".into())
        })?;
        let end_port = chart.ports.get(atom.ports[1].0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("an exact chart atom has no end port".into())
        })?;
        let start_side = start_port.point.x.try_cmp_with_work(cut, work)?;
        let end_side = end_port.point.x.try_cmp_with_work(cut, work)?;
        if start_side.is_eq() || end_side.is_eq() {
            return Err(GeometryErrorKind::Invalid(
                "the selected Q cut passes through an exact chart port".into(),
            )
            .into());
        }
        let crosses_cut = matches!(
            (start_side, end_side),
            (Ordering::Less, Ordering::Greater) | (Ordering::Greater, Ordering::Less)
        );
        if crosses_cut {
            let parameter = cut
                .try_subtract_with_work(&start_port.point.x, work)?
                .try_quotient_with_work(
                    &end_port
                        .point
                        .x
                        .try_subtract_with_work(&start_port.point.x, work)?,
                    work,
                )?;
            if !super::super::exact::in_unit_interval_with_work(&parameter, work)? {
                return Err(GeometryErrorKind::Invalid(
                    "a Q cut parameter lies outside its source span".into(),
                )
                .into());
            }
            let cut_point = super::super::exact::interpolate_exact_segment_with_work(
                &start_port.point,
                &end_port.point,
                &parameter,
                work,
            )?;
            let cut_key = cut_node_key(frame, chart, &cut_point.y, work)?;
            add_cut_candidate(&mut candidates, &cut_point, cut, &period, cut_key, work)?;
            let lifted_start = lifted_point(&start_port.point, cut, &period, work)?;
            let lifted_end = lifted_point(&end_port.point, cut, &period, work)?;
            let (first_start, first_end, second_start, second_end) = if start_side.is_lt() {
                (
                    lifted_start,
                    ExactChartPoint::from_rationals(
                        cut_east.try_clone_with_work(work)?,
                        cut_point.y.try_clone_with_work(work)?,
                    ),
                    ExactChartPoint::from_rationals(
                        cut.try_clone_with_work(work)?,
                        cut_point.y.try_clone_with_work(work)?,
                    ),
                    lifted_end,
                )
            } else {
                (
                    lifted_start,
                    ExactChartPoint::from_rationals(
                        cut.try_clone_with_work(work)?,
                        cut_point.y.try_clone_with_work(work)?,
                    ),
                    ExactChartPoint::from_rationals(
                        cut_east.try_clone_with_work(work)?,
                        cut_point.y.try_clone_with_work(work)?,
                    ),
                    lifted_end,
                )
            };
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                let source_forward = !owner.reversed;
                let (first_range, second_range) =
                    split_owner_range(&owner.source_range, &parameter, source_forward, work)?;
                push_span_occurrence(
                    &mut occurrences,
                    first_start.try_clone_with_work(work)?,
                    first_end.try_clone_with_work(work)?,
                    owner,
                    first_range,
                    source_forward,
                    i64::from(start_side.is_lt()),
                    work,
                )?;
                push_span_occurrence(
                    &mut occurrences,
                    second_start.try_clone_with_work(work)?,
                    second_end.try_clone_with_work(work)?,
                    owner,
                    second_range,
                    source_forward,
                    i64::from(!start_side.is_lt()),
                    work,
                )?;
            }
        } else {
            let start = lifted_point(&start_port.point, cut, &period, work)?;
            let end = lifted_point(&end_port.point, cut, &period, work)?;
            for owner in &atom.owners {
                work.charge_into_error(1)?;
                push_span_occurrence(
                    &mut occurrences,
                    start.try_clone_with_work(work)?,
                    end.try_clone_with_work(work)?,
                    owner,
                    copy_range(&owner.source_range, work)?,
                    !owner.reversed,
                    i64::from(start_side.is_lt()),
                    work,
                )?;
            }
        }
    }

    let (mut ports, port_keys) = unique_port_candidates(candidates, work)?;
    work.charge_product_into_error(ports.len(), 4)?;
    let mut node_members = Vec::with_capacity(ports.len());
    for (port, key) in ports.iter().zip(port_keys) {
        work.charge_into_error(1)?;
        node_members.push((key, port.id));
    }
    try_sort_by_with_work(&mut node_members, work, |left, right, work| {
        let node = compare_qnode_keys(&left.0, &right.0, work)?;
        Ok(if node.is_eq() {
            left.1.cmp(&right.1)
        } else {
            node
        })
    })?;
    let mut nodes = Vec::new();
    let mut node_keys = Vec::new();
    let mut node_ports = CsrBuilder::<_, usize>::with_capacity(ports.len(), 0);
    let mut cursor = 0;
    while cursor < node_members.len() {
        work.charge_into_error(1)?;
        let node_id = QNodeId(u32::try_from(nodes.len()).map_err(|_| ResourceError::SizeOverflow)?);
        let key = copy_key(&node_members[cursor].0, work)?;
        let pole = qnode_pole(chart, &key)?;
        while cursor < node_members.len()
            && compare_qnode_keys(&key, &node_members[cursor].0, work)?.is_eq()
        {
            work.charge_into_error(1)?;
            let port = node_members[cursor].1;
            ports[port.0 as usize].node = node_id;
            node_ports.values_mut().push(port);
            cursor += 1;
        }
        node_ports.push_end(node_ports.len())?;
        nodes.push(QNode { id: node_id, pole });
        node_keys.push(key);
    }

    work.charge_product_into_error(chart.source_edge_ports.len(), 1)?;
    let mut source_edge_ports = Vec::with_capacity(chart.source_edge_ports.len());
    for source in &chart.source_edge_ports {
        work.charge_into_error(1)?;
        source_edge_ports.push([
            find_qport(
                &ports,
                &lifted_point(&chart.port(source[0]).point, cut, &period, work)?,
                work,
            )?,
            find_qport(
                &ports,
                &lifted_point(&chart.port(source[1]).point, cut, &period, work)?,
                work,
            )?,
        ]);
    }
    work.charge_product_into_error(chart.source_point_ports.len(), 1)?;
    let mut source_point_ports = Vec::with_capacity(chart.source_point_ports.len());
    for &source in &chart.source_point_ports {
        work.charge_into_error(1)?;
        source_point_ports.push(find_qport(
            &ports,
            &lifted_point(&chart.port(source).point, cut, &period, work)?,
            work,
        )?);
    }

    work.charge_product_into_error(occurrences.len(), 1)?;
    let mut grouped = Vec::with_capacity(occurrences.len());
    for occurrence in occurrences {
        work.charge_into_error(1)?;
        let start = find_qport(&ports, &occurrence.start, work)?;
        let end = find_qport(&ports, &occurrence.end, work)?;
        if start == end {
            continue;
        }
        let (endpoints, reversed) = if start < end {
            ([start, end], !occurrence.source_forward)
        } else {
            ([end, start], occurrence.source_forward)
        };
        grouped.push((
            endpoints,
            occurrence.source_edge,
            occurrence.source_range,
            occurrence.lift,
            reversed,
        ));
    }
    try_sort_by_with_work(&mut grouped, work, |left, right, work| {
        let endpoints = left.0.cmp(&right.0);
        if !endpoints.is_eq() {
            return Ok(endpoints);
        }
        let source = left.1.cmp(&right.1);
        if !source.is_eq() {
            return Ok(source);
        }
        let start = left.2.start.try_cmp_with_work(&right.2.start, work)?;
        Ok(if start.is_eq() {
            left.2.end.try_cmp_with_work(&right.2.end, work)?
        } else {
            start
        })
    })?;
    let mut spans = Vec::new();
    let mut index = 0;
    while index < grouped.len() {
        work.charge_into_error(1)?;
        let endpoints = grouped[index].0;
        let span_id =
            ChartSpanId(u32::try_from(spans.len()).map_err(|_| ResourceError::SizeOverflow)?);
        let mut owners = Vec::new();
        while index < grouped.len() && grouped[index].0 == endpoints {
            work.charge_into_error(1)?;
            let source_edge = grouped[index].1;
            let reversed = grouped[index].4;
            owners.push(QSpanOwner {
                source_edge,
                source_range: copy_range(&grouped[index].2, work)?,
                reversed,
                lift: grouped[index].3,
                ring_transition: transition(source_edge, reversed)?,
            });
            index += 1;
        }
        spans.push(ChartSpan {
            id: span_id,
            ports: endpoints,
            nodes: [
                ports[endpoints[0].0 as usize].node,
                ports[endpoints[1].0 as usize].node,
            ],
            owners: owners.into_boxed_slice(),
        });
    }

    Ok((
        CutChart {
            cut: cut.try_clone_with_work(work)?,
            cut_east,
            ports,
            nodes,
            node_ports: node_ports.finish_rows()?,
            spans,
            source_edge_ports,
            source_point_ports,
        },
        node_keys,
    ))
}
