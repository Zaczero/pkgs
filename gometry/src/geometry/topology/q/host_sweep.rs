//! Exact sweep of active spans for off-cut component and isolated-node hosts.

use super::{
    ChartSpan, ExactRational, FallibleAvl, GeometryErrorKind, HostGerm, HostQuery, HostQueryTarget,
    Ordering, QComponentId, QLocalFaceId, QPort, QuotientFaces, ResourceError, Result,
};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::work::{Unmetered, Work};

pub(in crate::geometry::topology::q) fn span_x_slope(
    ports: &[QPort],
    spans: &[ChartSpan],
    span_id: usize,
    latitude: &ExactRational,
) -> Result<(ExactRational, ExactRational)> {
    span_x_slope_with_work(ports, spans, span_id, latitude, &mut Unmetered)
}

fn span_x_slope_with_work(
    ports: &[QPort],
    spans: &[ChartSpan],
    span_id: usize,
    latitude: &ExactRational,
    work: &mut impl Work,
) -> Result<(ExactRational, ExactRational)> {
    let span = spans
        .get(span_id)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q sweep references an unknown span".into()))?;
    let first = ports.get(span.ports[0].0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q sweep span has an unknown first port".into())
    })?;
    let second = ports.get(span.ports[1].0 as usize).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q sweep span has an unknown second port".into())
    })?;
    let (low, high) = if first
        .point
        .y
        .try_cmp_with_work(&second.point.y, work)?
        .is_lt()
    {
        (&first.point, &second.point)
    } else {
        (&second.point, &first.point)
    };
    let dy = high.y.try_subtract_with_work(&low.y, work)?;
    if dy.is_zero() {
        return Err(GeometryErrorKind::Invalid(
            "a horizontal Q span entered the y-sweep status".into(),
        )
        .into());
    }
    let slope = high
        .x
        .try_subtract_with_work(&low.x, work)?
        .try_quotient_with_work(&dy, work)?;
    let x = low.x.try_add_with_work(
        &latitude
            .try_subtract_with_work(&low.y, work)?
            .try_product_with_work(&slope, work)?,
        work,
    )?;
    Ok((x, slope))
}

pub(super) fn compare_spans_at(
    ports: &[QPort],
    spans: &[ChartSpan],
    left: usize,
    right: usize,
    latitude: &ExactRational,
    side: i8,
) -> Result<Ordering> {
    compare_spans_at_with_work(ports, spans, left, right, latitude, side, &mut Unmetered)
}

fn compare_spans_at_with_work(
    ports: &[QPort],
    spans: &[ChartSpan],
    left: usize,
    right: usize,
    latitude: &ExactRational,
    side: i8,
    work: &mut impl Work,
) -> Result<Ordering> {
    if left == right {
        return Ok(Ordering::Equal);
    }
    let (left_x, left_slope) = span_x_slope_with_work(ports, spans, left, latitude, work)?;
    let (right_x, right_slope) = span_x_slope_with_work(ports, spans, right, latitude, work)?;
    let x_order = left_x.try_cmp_with_work(&right_x, work)?;
    if !x_order.is_eq() {
        return Ok(x_order);
    }
    let slope_order = left_slope.try_cmp_with_work(&right_slope, work)?;
    let slope_order = if side < 0 {
        slope_order.reverse()
    } else {
        slope_order
    };
    if slope_order.is_eq() {
        return Err(GeometryErrorKind::Invalid(
            "two exact Q spans share one open-slab tangent germ".into(),
        )
        .into());
    }
    Ok(slope_order)
}

pub(super) fn compare_span_to_query_with_work(
    ports: &[QPort],
    spans: &[ChartSpan],
    span_id: usize,
    query: &HostGerm,
    work: &mut impl Work,
) -> Result<Ordering> {
    let (x, slope) = span_x_slope_with_work(ports, spans, span_id, &query.point.y, work)?;
    let x_order = x.try_cmp_with_work(&query.point.x, work)?;
    if !x_order.is_eq() {
        return Ok(x_order);
    }
    slope
        .try_product_with_work(&query.dy, work)?
        .try_subtract_with_work(&query.dx, work)?
        .try_cmp_with_work(&ExactRational::zero(), work)
}

/// The face east of a span that a westward host ray crosses.
///
/// The ray runs at the query height perturbed to one side, so the sweep status holds exactly
/// the spans crossing it there, and the region just east of the hit span holds the query. That
/// is the span's right side by orientation, whatever nodes lie at the ray's exact height;
/// resolving the hit through a node fan instead needs a perturbed tie-break that the span
/// orientation never does.
pub(in crate::geometry::topology::q) fn east_face_of_span(
    topology: &QuotientFaces,
    span_id: usize,
) -> Result<QLocalFaceId> {
    east_face_of_span_with_work(topology, span_id, &mut Unmetered)
}

fn east_face_of_span_with_work(
    topology: &QuotientFaces,
    span_id: usize,
    work: &mut impl Work,
) -> Result<QLocalFaceId> {
    let incidence = topology.span_incidence(span_id).ok_or_else(|| {
        GeometryErrorKind::Invalid("host hit references an unknown Q span".into())
    })?;
    let [left, right] = incidence
        .faces
        .ok_or_else(|| GeometryErrorKind::Invalid("host hit has no local face pair".into()))?;
    let [start, end] =
        incidence.endpoint_ports(["host hit has no start port", "host hit has no end port"])?;
    if start.point.y.try_cmp_with_work(&end.point.y, work)?.is_lt() {
        Ok(right)
    } else {
        Ok(left)
    }
}

pub(in crate::geometry::topology::q) fn resolve_host_queries(
    queries: &[&HostQuery],
    reference: QComponentId,
    topology: &QuotientFaces,
    status: &FallibleAvl<usize>,
    component_hosts: &mut [Option<QLocalFaceId>],
    isolated_node_hosts: &mut [Option<QLocalFaceId>],
    observe_comparison: &mut impl FnMut(),
    work: &mut impl Work,
) -> Result<()> {
    for &query in queries {
        work.charge_into_error(1)?;
        let mut compare_query = |span: &usize, query: &HostGerm| {
            observe_comparison();
            compare_span_to_query_with_work(&topology.ports, &topology.spans, *span, query, work)
        };
        let hit = status
            .predecessor(&query.germ, &mut compare_query)?
            .copied();
        let host = if let Some(span_id) = hit {
            let span = topology.spans.get(span_id).ok_or_else(|| {
                GeometryErrorKind::Invalid("host query references an unknown Q span".into())
            })?;
            let component = topology
                .node_components
                .get(span.nodes[0].0 as usize)
                .copied()
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("host query span has an unknown component".into())
                })?;
            if component == query.component {
                return Err(GeometryErrorKind::Invalid(
                    "a Q component's westward host ray hit its own span".into(),
                )
                .into());
            }
            east_face_of_span_with_work(topology, span_id, work)?
        } else {
            let side = if query.germ.dy.try_cmp(&ExactRational::zero())?.is_lt() {
                -1
            } else {
                1
            };
            topology.cut_index.host_face_on_cut(
                query.component,
                reference,
                &query.germ.point.y,
                side,
            )?
        };
        let host_component = topology
            .local_faces
            .get(host.0 as usize)
            .map(|face| face.component)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("Q host query found an unknown face".into())
            })?;
        if host_component == query.component {
            return Err(GeometryErrorKind::Invalid(
                "a Q component selected its own local face as a global host".into(),
            )
            .into());
        }
        let target = match query.target {
            HostQueryTarget::Component(component) => component_hosts.get_mut(component.0 as usize),
            HostQueryTarget::IsolatedNode(node) => isolated_node_hosts.get_mut(node.0 as usize),
        }
        .ok_or_else(|| GeometryErrorKind::Invalid("Q host query has an unknown target".into()))?;
        *target = Some(host);
    }
    Ok(())
}

/// Locate a point by the westward ray in the upper latitude germ, ignoring
/// the point's own component. Use native span/tangent order without building
/// a sweep status for the bounded closed-strip grid inventory.
pub(super) fn west_ray_host(
    topology: &QuotientFaces,
    point: &super::ExactChartPoint,
    own_component: QComponentId,
    outside: QLocalFaceId,
    work: &mut impl Work,
) -> Result<QLocalFaceId> {
    let mut nearest = None;
    for (span, incidence) in topology.span_incidents().enumerate() {
        work.charge_into_error(1)?;
        if incidence.faces.is_none()
            || topology.node_component(incidence.span.nodes[0]) == own_component
        {
            continue;
        }
        let [a, b] = incidence
            .endpoint_ports([
                "Q sweep span has an unknown first port",
                "Q sweep span has an unknown second port",
            ])?
            .map(|port| &port.point);
        let (low, high) = if a.y.try_cmp_with_work(&b.y, work)?.is_lt() {
            (&a.y, &b.y)
        } else {
            (&b.y, &a.y)
        };
        if low.try_cmp_with_work(&point.y, work)?.is_gt()
            || !high.try_cmp_with_work(&point.y, work)?.is_gt()
        {
            continue;
        }
        let (x, _) =
            span_x_slope_with_work(&topology.ports, &topology.spans, span, &point.y, work)?;
        // A disjoint point at this y cannot equal a span's exact x.
        if !x.try_cmp_with_work(&point.x, work)?.is_lt() {
            continue;
        }
        if let Some(previous) = nearest
            && !compare_spans_at_with_work(
                &topology.ports,
                &topology.spans,
                previous,
                span,
                &point.y,
                1,
                work,
            )?
            .is_lt()
        {
            continue;
        }
        nearest = Some(span);
    }
    nearest.map_or(Ok(outside), |span| {
        east_face_of_span_with_work(topology, span, work)
    })
}

/// The strict west predecessor for an isolated point has no own spans to
/// exclude. Equality remains excluded, including at the signed strip boundary.
pub(super) fn isolated_west_host(
    topology: &QuotientFaces,
    status: &FallibleAvl<usize>,
    point: &super::ExactChartPoint,
    work: &mut impl Work,
) -> Result<Option<QLocalFaceId>> {
    let hit = status.predecessor(point, |span, point| {
        work.charge_into_error(1)?;
        let (x, _) =
            span_x_slope_with_work(&topology.ports, &topology.spans, *span, &point.y, work)?;
        x.try_cmp_with_work(&point.x, work)
    })?;
    hit.map(|&span| east_face_of_span_with_work(topology, span, work))
        .transpose()
}

/// Change to the active span set, or a query at the event latitude.
#[derive(Clone, Copy)]
enum SweepEventKind<'a> {
    End(usize),
    Start(usize),
    Query(&'a HostQuery),
    Seed,
}

/// An exact latitude and the event attached to that row of the sweep.
struct SweepEvent<'a> {
    y: ExactRational,
    kind: SweepEventKind<'a>,
}

/// Visit the lower and upper germs of each query latitude using one exact
/// active-span order. The callback owns cut fallback and face interpretation.
pub(super) fn sweep_host_status<W: Work, O: FnMut()>(
    topology: &QuotientFaces,
    queries: &[HostQuery],
    seed: Option<&ExactRational>,
    work: &mut W,
    observe: &mut O,
    mut visit: impl FnMut(&[&HostQuery], bool, &FallibleAvl<usize>, &mut O, &mut W) -> Result<()>,
) -> Result<usize> {
    if queries.is_empty() && seed.is_none() {
        return Ok(0);
    }
    let count = topology.spans.len();
    let event_capacity = count
        .checked_mul(2)
        .and_then(|count| count.checked_add(queries.len()))
        .and_then(|count| count.checked_add(usize::from(seed.is_some())))
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(event_capacity, 1)?;
    let mut events = Vec::with_capacity(event_capacity);
    for (span_id, incidence) in topology.span_incidents().enumerate() {
        work.charge_into_error(1)?;
        if incidence.faces.is_none() {
            continue;
        }
        let [a, b] = incidence
            .endpoint_ports([
                "Q sweep span has an unknown first port",
                "Q sweep span has an unknown second port",
            ])?
            .map(|port| &port.point.y);
        let (start, end) = match a.try_cmp_with_work(b, work)? {
            Ordering::Less => (a, b),
            Ordering::Greater => (b, a),
            Ordering::Equal => continue,
        };
        events.push(SweepEvent {
            y: start.try_clone_with_work(work)?,
            kind: SweepEventKind::Start(span_id),
        });
        events.push(SweepEvent {
            y: end.try_clone_with_work(work)?,
            kind: SweepEventKind::End(span_id),
        });
    }
    for query in queries {
        events.push(SweepEvent {
            y: query.germ.point.y.try_clone_with_work(work)?,
            kind: SweepEventKind::Query(query),
        });
    }
    if let Some(y) = seed {
        events.push(SweepEvent {
            y: y.try_clone_with_work(work)?,
            kind: SweepEventKind::Seed,
        });
    }
    try_sort_by_with_work(&mut events, work, |left, right, work| {
        left.y.try_cmp_with_work(&right.y, work)
    })?;
    work.charge_product_into_error(count, 1)?;
    let mut status = FallibleAvl::with_capacity(count);
    let mut ends = Vec::new();
    let mut starts = Vec::new();
    let mut below = Vec::new();
    let mut above = Vec::new();
    let mut cursor = 0_usize;
    #[cfg(test)]
    let mut max_height = 0_usize;
    while let Some(first) = events.get(cursor) {
        let y = &first.y;
        let mut seed_event = false;
        while let Some(event) = events.get(cursor) {
            work.charge_into_error(1)?;
            if !event.y.try_cmp_with_work(y, work)?.is_eq() {
                break;
            }
            match event.kind {
                SweepEventKind::End(span) => ends.push(span),
                SweepEventKind::Start(span) => starts.push(span),
                SweepEventKind::Query(query) => {
                    if query
                        .germ
                        .dy
                        .try_cmp_with_work(&ExactRational::zero(), work)?
                        .is_lt()
                    {
                        below.push(query);
                    } else {
                        above.push(query);
                    }
                },
                SweepEventKind::Seed => seed_event = true,
            }
            cursor = cursor.strict_add(1);
        }
        if !below.is_empty() {
            visit(&below, false, &status, observe, work)?;
        }
        for &span in &ends {
            work.charge_into_error(1)?;
            if !status.remove(&span, &mut |left, right| {
                observe();
                work.charge_into_error(1)?;
                compare_spans_at_with_work(
                    &topology.ports,
                    &topology.spans,
                    *left,
                    *right,
                    y,
                    -1,
                    work,
                )
            })? {
                return Err(GeometryErrorKind::Invalid(
                    "the exact Q host sweep ended an inactive span".into(),
                )
                .into());
            }
        }
        ends.clear();
        try_sort_by_with_work(&mut starts, work, |left, right, work| {
            observe();
            compare_spans_at_with_work(&topology.ports, &topology.spans, *left, *right, y, 1, work)
        })?;
        for &span in &starts {
            if !status.insert_with_work(span, work, &mut |left, right, work| {
                observe();
                compare_spans_at_with_work(
                    &topology.ports,
                    &topology.spans,
                    *left,
                    *right,
                    y,
                    1,
                    work,
                )
            })? {
                return Err(GeometryErrorKind::Invalid(
                    "the exact Q host sweep started an active span twice".into(),
                )
                .into());
            }
            #[cfg(test)]
            {
                max_height = max_height.max(status.tree_height());
            }
        }
        starts.clear();
        if seed_event || !above.is_empty() {
            visit(&above, seed_event, &status, observe, work)?;
        }
        below.clear();
        above.clear();
    }
    #[cfg(not(test))]
    let max_height = 0;
    Ok(max_height)
}
