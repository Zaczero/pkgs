use crate::error::Result;
use crate::geographic::{
    ComputedEdgeIntent, ComputedVertexIntent, GeographicFrame, QuotientVertex,
};
use crate::geometry::{
    CoordSeq, ExpansionBudget, GeometryErrorKind, LineSeq, Point, PointKey, SourceArcContext,
    publish_native_computed_chain,
};

/// Publish one joined chain with its original per-part chart branches intact.
/// Endpoints at the same quotient site remain separate until publication can
/// distinguish alias connections from actual retained source edges.
pub(super) fn publish_geographic_merge_chain(
    chain: CoordSeq,
    origins: &[(usize, usize)],
    frame: GeographicFrame,
    context: &SourceArcContext<'_, '_>,
    budget: &mut ExpansionBudget,
) -> Result<LineSeq> {
    let is_join = |edge: usize| {
        let &[(left, _), (right, _)] = origins
            .get(edge..edge.saturating_add(2))
            .and_then(<[_]>::first_chunk::<2>)
            .expect("each emitted edge has two source occurrences");
        left != right
    };
    let aliases_join = chain
        .iter()
        .zip(chain.iter().skip(1))
        .enumerate()
        .any(|(edge, (start, end))| is_join(edge) && PointKey::new(start) != PointKey::new(end));
    if aliases_join
        && let Some(points) = publish_native_computed_chain(
            frame,
            &chain,
            false,
            budget,
            context,
            |edge, start, end| {
                if is_join(edge) {
                    return coincident_site_intent(frame, start, end);
                }
                let site = frame.quotient_vertex(start.x, start.y);
                if matches!(site, QuotientVertex::ChartPole(_))
                    && site == frame.quotient_vertex(end.x, end.y)
                {
                    return coincident_site_intent(frame, start, end);
                }
                ComputedEdgeIntent::retained_chart_connection(frame, [start.x, end.x])
            },
            |_, _| ComputedVertexIntent::Sampled,
        )?
    {
        return LineSeq::try_new(CoordSeq::try_from_points(&points)?);
    }
    if !origins.array_windows().any(|[a, b]| a.0 != b.0) {
        return Ok(LineSeq::from_proven(chain));
    }
    let mut points = Vec::with_capacity(chain.len());
    for (index, point) in chain.iter().enumerate() {
        if index.checked_sub(1).is_some_and(is_join) && points.last() == Some(&point) {
            continue;
        }
        points.push(point);
    }
    LineSeq::try_new(CoordSeq::try_from_points(&points)?)
}

fn coincident_site_intent(
    frame: GeographicFrame,
    start: Point,
    end: Point,
) -> Result<ComputedEdgeIntent> {
    debug_assert_eq!(
        frame.quotient_vertex(start.x, start.y),
        frame.quotient_vertex(end.x, end.y),
        "joined source occurrences denote the same geographic endpoint",
    );
    let longitudes = if matches!(
        frame.quotient_vertex(start.x, start.y),
        QuotientVertex::ChartPole(_)
    ) {
        let axis = frame.longitude();
        [
            axis.canonicalize(start.x)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                .get(),
            axis.canonicalize(end.x)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
                .get(),
        ]
    } else {
        // Aliased endpoint records are one site, not an authored full-period edge.
        [start.x, start.x]
    };
    ComputedEdgeIntent::retained_chart_connection(frame, longitudes)
}
