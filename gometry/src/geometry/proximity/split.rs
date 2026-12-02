//! Cutter positioning followed by complete original occurrence discovery.
//!
//! Metric allowance selects one location across a source's whole linework.
//! Source parameters then cut every visit; no tolerance merges distinct cuts.

use super::{
    Curve, ExactRational, GeodesicMetric, GeometryErrorKind, MOrdinate, OriginalEdge, Point,
    PointEdgeScratch, RequestRowInput, ResolvedMetric, Result, RootCatalog, RootId, RootRequest,
    Segment, SourceArcContext, SourcePosition, TopologyDomain, Unmetered, ZOrdinate,
    resolve_request_rows, same_position, segment_projection,
};
use crate::geometry::segments::ordering::{try_dedup_by, try_sort_by};
use crate::geometry::{CoordSeq, Coordinates as _, LineSeq, Lineal, Shape};

mod index;
mod spherical;
use index::{RouteSearch, SearchScratch};
#[cfg(test)]
mod tests;

struct Route {
    parts: Vec<std::ops::Range<usize>>,
    edges: Vec<OriginalEdge>,
    search: RouteSearch,
}

impl Route {
    fn new(shape: &Shape, domain: TopologyDomain, metric: &ResolvedMetric) -> Result<Self> {
        let lines = match shape.lineal().ok_or(GeometryErrorKind::LinealRequired)? {
            Lineal::LineString(line) => std::slice::from_ref(line),
            Lineal::MultiLineString(lines) => &**lines,
            Lineal::Empty => &[],
        };
        let mut parts = Vec::with_capacity(lines.len());
        let mut edges = Vec::new();
        for line in lines {
            let start = edges.len();
            for pair in line.segment_pairs() {
                edges.push(OriginalEdge::new(pair, domain)?);
            }
            parts.push(start..edges.len());
        }
        let search = RouteSearch::new(shape, &edges, domain, metric)?;
        Ok(Self {
            parts,
            edges,
            search,
        })
    }

    /// Original edge issued by the search over this route's edge census.
    #[expect(
        clippy::indexing_slicing,
        reason = "search winners and candidates refer to this same route's original edges"
    )]
    fn edge(&self, index: usize) -> &OriginalEdge {
        &self.edges[index]
    }

    /// Line component containing this admitted edge, excluding empty parts.
    #[expect(
        clippy::indexing_slicing,
        reason = "each admitted edge lies within one part in the source partition"
    )]
    fn part_for_edge(&self, index: usize) -> &std::ops::Range<usize> {
        &self.parts[self.parts.partition_point(|part| part.end <= index)]
    }

    fn locate(
        &self,
        cutter: Point,
        tolerance: f64,
        metric: &ResolvedMetric,
        scratch: &mut PointEdgeScratch,
        search_scratch: &mut SearchScratch,
        candidates: &mut Vec<usize>,
    ) -> Result<Option<(usize, SourcePosition)>> {
        if matches!(&self.search, RouteSearch::Coordinate { .. }) {
            // The shared exact nearest selector already gives incidence
            // precedence and earliest original-ordinal ties in this model.
            return self.search.nearest(
                &self.edges,
                cutter,
                tolerance,
                metric,
                search_scratch,
                scratch,
            );
        }
        // On-source model incidence outranks every numerical/physical alias.
        self.search
            .input_candidates(cutter, self.edges.len(), search_scratch, candidates)?;
        candidates.sort_unstable();
        for &index in candidates.iter() {
            let edge = self.edge(index);
            if let Some(position) = edge.position(cutter)? {
                return Ok(Some((index, position)));
            }
        }
        if tolerance.abs().to_bits() == 0 {
            return Ok(None);
        }
        self.search.nearest(
            &self.edges,
            cutter,
            tolerance,
            metric,
            search_scratch,
            scratch,
        )
    }
}

impl Shape {
    /// Split at one nearest model location per cutter, then every interior visit.
    ///
    /// `tolerance` is admitted in the resolved metric's units. Zero uses exact
    /// model incidence only. Fields and branch publication use original sources.
    pub(crate) fn split_proximity(
        &self,
        cutters: &[Point],
        tolerance: f64,
        metric: &ResolvedMetric,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Vec<Self>> {
        let tolerance = crate::NonNegative::try_new("tolerance", tolerance)?.get();
        if let ResolvedMetric::Geodesic(metric) = metric {
            crate::crs::ensure_geographic_domain_in_frame(metric.frame, self)?;
            for point in cutters {
                crate::crs::ensure_geographic_domain_in_frame(metric.frame, &Self::Point(*point))?;
            }
        }
        if let TopologyDomain::Spherical(frame) = context.domain() {
            let ResolvedMetric::Geodesic(metric) = metric else {
                return Err(crate::crs::CrsError::invalid(
                    "spherical split requires its resolved physical metric",
                ));
            };
            return spherical::split(self, cutters, tolerance, metric, frame, context);
        }
        let route = Route::new(self, context.domain(), metric)?;
        let mut cuts: Vec<Vec<SourcePosition>> = std::iter::repeat_with(Vec::new)
            .take(route.edges.len())
            .collect();
        let mut scratch = PointEdgeScratch::new();
        let mut search_scratch = SearchScratch::default();
        let mut candidates = Vec::new();
        for &cutter in cutters {
            let Some((chosen_index, position)) = route.locate(
                cutter,
                tolerance,
                metric,
                &mut scratch,
                &mut search_scratch,
                &mut candidates,
            )?
            else {
                continue;
            };
            let chosen = route.edge(chosen_index);
            route.search.visit_candidates(
                chosen,
                &position,
                route.edges.len(),
                &mut search_scratch,
                &mut candidates,
            )?;
            // The winning source correspondence is retained even if a numeric
            // inverse has no authenticated site suitable for a point-box query.
            candidates.push(chosen_index);
            candidates.sort_unstable();
            candidates.dedup();
            let mut stationary = false;
            let mut previous = None;
            for &index in &candidates {
                let part = route.part_for_edge(index);
                if previous.is_none_or(|previous: usize| previous.wrapping_add(1) != index)
                    || index == part.start
                {
                    stationary = false;
                }
                previous = Some(index);
                let edge = route.edge(index);
                let visit = if index == chosen_index {
                    Some(position.clone())
                } else {
                    edge.affine_visit(chosen, &position)?
                };
                let Some(visit) = visit else {
                    stationary = false;
                    continue;
                };
                let constant = same_position(context.domain(), edge.source[0], edge.source[1]);
                if constant && stationary {
                    continue;
                }
                let cut = if edge.is_start(&visit) {
                    (index != part.start && !stationary).then_some((index, visit))
                } else if edge.is_end(&visit) {
                    let next = index.wrapping_add(1);
                    (next < part.end).then(|| (next, visit.following_start()))
                } else {
                    Some((index, visit))
                };
                if let Some((edge, visit)) = cut {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the cut names this edge or a still-admitted successor in the same part"
                    )]
                    let slot = &mut cuts[edge];
                    slot.push(visit);
                }
                stationary = constant;
            }
        }
        for (edge, cuts) in route.edges.iter().zip(&mut cuts) {
            try_sort_by(cuts, |a, b| edge.compare_positions(a, b))?;
            try_dedup_by(cuts, |later, earlier| {
                Ok(edge.compare_positions(earlier, later)?.is_eq())
            })?;
        }
        let mut output = Vec::new();
        for part in &route.parts {
            #[expect(
                clippy::indexing_slicing,
                reason = "the source part ranges partition the same original edge and cut census"
            )]
            let (edges, cuts) = (&route.edges[part.clone()], &cuts[part.clone()]);
            let live = |edge: &OriginalEdge| {
                !same_position(context.domain(), edge.source[0], edge.source[1])
            };
            let live = edges
                .iter()
                .position(live)
                .zip(edges.iter().rposition(live));
            let mut piece = Vec::new();
            for (index, (edge, cuts)) in edges.iter().zip(cuts).enumerate() {
                let mut previous = SourcePosition::endpoint(false);
                for cut in cuts {
                    if live.is_none_or(|(first, last)| {
                        edge.is_start(cut) && (index <= first || index > last)
                    }) {
                        continue;
                    }
                    if !edge.is_start(cut) {
                        edge.append_interval(&previous, cut, context, &mut piece)?;
                    }
                    if piece.len() >= 2 {
                        output.push(Self::LineString(LineSeq::try_new(
                            CoordSeq::try_from_points(&piece)?,
                        )?));
                    }
                    piece.clear();
                    piece.push(edge.point(cut, context)?);
                    previous = cut.clone();
                }
                edge.append_interval(
                    &previous,
                    &SourcePosition::endpoint(true),
                    context,
                    &mut piece,
                )?;
            }
            if piece.len() >= 2 {
                output.push(Self::LineString(LineSeq::try_new(
                    CoordSeq::try_from_points(&piece)?,
                )?));
            }
        }
        Ok(output)
    }
}
