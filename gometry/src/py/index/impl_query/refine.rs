use super::{
    BatchResult, Bounds, DistanceUnit, DwithinDistance, IndexPredicate, Predicate,
    PreparedIndexQuery, PreparedPlan, PyGeometry, PyGeometryArray, PySpatialIndex, QueryDomain,
    ShapeRow, TopologyDomain, admitted_query, candidate_policy, crs, index_envelopes,
    pair_dwithin_geodesic, pair_dwithin_planar, retain_row,
};
use crate::CsrBuilder;
use crate::py::list_array::ListArray;

fn rect_covers_bounds(rect: Bounds, entry: Bounds) -> bool {
    rect.minx() <= entry.minx()
        && entry.maxx() <= rect.maxx()
        && rect.miny() <= entry.miny()
        && entry.maxy() <= rect.maxy()
}

fn rect_strictly_contains_bounds(rect: Bounds, entry: Bounds) -> bool {
    rect.minx() < entry.minx()
        && entry.maxx() < rect.maxx()
        && rect.miny() < entry.miny()
        && entry.maxy() < rect.maxy()
}

fn row_has_guaranteed_nonempty_support(row: ShapeRow<'_>) -> bool {
    matches!(
        row.kind(),
        crate::geometry::GeometryKind::Point
            | crate::geometry::GeometryKind::MultiPoint
            | crate::geometry::GeometryKind::LineString
            | crate::geometry::GeometryKind::MultiLineString
    )
}

fn rect_entry_shortcut(
    predicate: Predicate,
    rect: Bounds,
    entry: Bounds,
    row: ShapeRow<'_>,
) -> Option<bool> {
    if !rect_covers_bounds(rect, entry) || !row_has_guaranteed_nonempty_support(row) {
        return None;
    }
    match predicate {
        Predicate::Intersects | Predicate::Covers => Some(true),
        Predicate::Contains | Predicate::ContainsProperly => {
            rect_strictly_contains_bounds(rect, entry).then_some(true)
        },
        Predicate::Touches => rect_strictly_contains_bounds(rect, entry).then_some(false),
        Predicate::Crosses | Predicate::Overlaps | Predicate::Disjoint => Some(false),
        Predicate::Within | Predicate::CoveredBy => {
            (!rect_covers_bounds(entry, rect)).then_some(false)
        },
        Predicate::Equals => (entry != rect).then_some(false),
    }
}

impl PySpatialIndex {
    pub(super) fn refine_prepared(
        &self,
        query: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        candidates: Vec<usize>,
        plan: &PreparedIndexQuery,
    ) -> BatchResult<Vec<usize>> {
        let mut matches = candidates;
        let domain = self.domain();
        let mut products = self.rows.operation();
        match plan {
            PreparedIndexQuery::Topological { predicate, .. } => {
                let spec = predicate.spec();
                retain_topological(
                    query,
                    query_cache,
                    &spec,
                    domain,
                    &mut products,
                    &mut matches,
                    0,
                )?;
            },
            PreparedIndexQuery::Dwithin {
                resolved, distance, ..
            } => {
                let distance = distance.get();
                match resolved {
                    crs::ResolvedMetric::Planar { to_metre } => {
                        retain_row(&mut matches, 0, |idx| {
                            let mut source = products.resolve_live(idx)?;
                            let data = source.prepared()?;
                            pair_dwithin_planar(to_metre.get(), &data, query, distance)
                                .map_err(Into::into)
                        })?;
                    },
                    crs::ResolvedMetric::Geodesic(metric) => {
                        let query_cache =
                            query_cache.expect("geographic refinement has a query cache");
                        retain_row(&mut matches, 0, |idx| {
                            let mut source = products.resolve_live(idx)?;
                            let data = source.prepared()?;
                            let cache = source.frame_cache();
                            pair_dwithin_geodesic(
                                metric,
                                &data,
                                &cache,
                                query,
                                query_cache,
                                distance,
                            )
                            .map_err(Into::into)
                        })?;
                    },
                }
            },
            PreparedIndexQuery::Candidates { .. }
            | PreparedIndexQuery::CandidatesDwithin { .. } => {
                unreachable!("exact refinement is called only with a predicate plan")
            },
        }
        Ok(matches)
    }

    /// Candidate collection plus exact refine — the engine behind `query` and
    /// `join`.
    pub(crate) fn query_exact(
        &self,
        geometry: &PyGeometry,
        predicate: IndexPredicate,
        distance: Option<DwithinDistance>,
        unit: Option<DistanceUnit>,
    ) -> BatchResult<Vec<usize>> {
        let plan =
            PreparedIndexQuery::for_geometry(self, geometry, Some(predicate), distance, unit)?;
        if let IndexPredicate::Topological(predicate) = predicate
            && distance.is_none()
        {
            let query_plan = geometry.prepared_plan();
            let query_cache = matches!(self.domain(), TopologyDomain::Geographic(_))
                .then(|| geometry.frame_cache());
            return self.topological_matches(
                &query_plan,
                query_cache.as_deref(),
                predicate,
                plan.query_domain(),
                None,
            );
        }
        let query_plan = geometry.cached_prepared_plan();
        let query_row = query_plan
            .as_ref()
            .map_or_else(|| ShapeRow::Shape(geometry.shape.shape()), ShapeRow::Handle);
        let prepared = plan.row(self, query_row, crate::array::BoundsSeed::Unset, None)?;
        let mut candidates = Vec::new();
        let (candidate_predicate, candidate_distance, metric) = plan.candidate_parts();
        self.candidate_ids_core(
            prepared.bounds,
            prepared.pruner_point,
            prepared.box_pruner,
            candidate_predicate,
            candidate_distance,
            metric,
            &mut candidates,
        );
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let query = query_plan.map_or_else(
            || geometry.warm_prepared_with_seed(crate::array::BoundsSeed::Value(prepared.bounds)),
            |plan| Ok(crate::array::PreparedRow::Owned(plan)),
        )?;
        let query_cache = match &plan {
            PreparedIndexQuery::Dwithin {
                resolved: crs::ResolvedMetric::Geodesic(_),
                ..
            } => Some(geometry.frame_cache()),
            PreparedIndexQuery::Candidates { .. }
            | PreparedIndexQuery::CandidatesDwithin { .. }
            | PreparedIndexQuery::Topological { .. }
            | PreparedIndexQuery::Dwithin {
                resolved: crs::ResolvedMetric::Planar { .. },
                ..
            } => None,
        };
        self.refine_prepared(&query, query_cache.as_deref(), candidates, &plan)
    }

    /// One topological query against a pre-checked SHAPE handle — the
    /// shared core of the scalar `query_exact` and the bulk array lane
    /// (which checks the frame ONCE and iterates storage rows with no
    /// per-row `PyGeometry` materialization). Distance-free by contract.
    pub(crate) fn topological_matches(
        &self,
        shape: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        predicate: Predicate,
        query_domain: QueryDomain,
        logical_row: Option<usize>,
    ) -> BatchResult<Vec<usize>> {
        let mut matches = Vec::new();
        self.topological_matches_append(
            shape,
            query_cache,
            predicate,
            query_domain,
            logical_row,
            &mut matches,
        )?;
        Ok(matches)
    }

    /// Append one topological result row directly into a flat CSR values
    /// column — the array `query` lane's one-pass builder.
    pub(crate) fn topological_matches_append(
        &self,
        shape: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        predicate: Predicate,
        query_domain: QueryDomain,
        logical_row: Option<usize>,
        out: &mut Vec<usize>,
    ) -> BatchResult<()> {
        let mut entry_scratch = Vec::new();
        let mut bitmap_scratch = Vec::new();
        self.topological_matches_append_with_scratch(
            shape,
            query_cache,
            predicate,
            query_domain,
            logical_row,
            out,
            &mut entry_scratch,
            &mut bitmap_scratch,
        )
    }

    pub(crate) fn topological_matches_append_with_scratch(
        &self,
        shape: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        predicate: Predicate,
        query_domain: QueryDomain,
        logical_row: Option<usize>,
        out: &mut Vec<usize>,
        entry_scratch: &mut Vec<(usize, Bounds)>,
        bitmap_scratch: &mut Vec<u64>,
    ) -> BatchResult<()> {
        let row_start = out.len();
        let Some(query_bounds) = shape.bounds() else {
            return Ok(());
        };
        query_domain.admit_shape(shape.shape(), Some(query_bounds), logical_row)?;
        if self.metadata.is_none() {
            return Ok(());
        }
        let spec = predicate.spec();
        let domain = self.domain();
        if self.cover_counts.is_empty() {
            let cover = index_envelopes(shape.shape(), query_bounds, domain)?;
            let windows = cover.windows(candidate_policy(&spec));
            if let [window] = windows {
                let ordinary_geo = match domain {
                    TopologyDomain::Cartesian => None,
                    TopologyDomain::Geographic(frame)
                        if frame.bounds_certify_ordinary_support(query_bounds) =>
                    {
                        Some(frame)
                    },
                    TopologyDomain::Geographic(_) => {
                        // Fall through to full geographic cover/refinement when
                        // the query itself approaches seams or poles.
                        self.collect_cover_candidates_with_scratch(
                            shape.shape(),
                            query_bounds,
                            candidate_policy(&spec),
                            out,
                            bitmap_scratch,
                        )?;
                        let mut products = self.rows.operation();
                        retain_topological(
                            shape,
                            query_cache,
                            &spec,
                            domain,
                            &mut products,
                            out,
                            row_start,
                        )?;
                        return Ok(());
                    },
                };
                entry_scratch.clear();
                self.collect_intersecting_entries(window, entry_scratch);
                if entry_scratch.is_empty() {
                    return Ok(());
                }
                let query_rect =
                    crate::geometry::is_axis_aligned_rectangle(shape.shape(), query_bounds)
                        .then_some(query_bounds);
                let evaluator = crate::predicates::engine::FixedPredicate::new(&spec, shape, true);
                let element_count = entry_scratch.len();
                let mut products = self.rows.operation();
                let mut query_prepared = None;
                for &(idx, entry_bounds) in entry_scratch.iter() {
                    let mut source = products.resolve_live(idx)?;
                    let row = source.row();
                    if let Some(frame) = ordinary_geo
                        && !frame.bounds_certify_ordinary_support(entry_bounds)
                    {
                        if let Some(verdict) = evaluator.kind_gate(row) {
                            if verdict {
                                out.push(idx);
                            }
                            continue;
                        }
                        let query_cache = query_cache
                            .expect("geographic topological refinement has a query cache");
                        let query = admitted_query(&mut query_prepared, shape, query_cache, frame)?;
                        let data = source.prepared()?;
                        let cache = source.frame_cache();
                        if evaluator.geographic(
                            query,
                            crate::geometry::GeographicPrepared::try_new(&data, &cache, frame)?,
                            element_count,
                        )? {
                            out.push(idx);
                        }
                        continue;
                    }
                    if let Some(rect) = query_rect {
                        if let Some(verdict) =
                            rect_entry_shortcut(spec.predicate, rect, entry_bounds, row)
                        {
                            if verdict {
                                out.push(idx);
                            }
                            continue;
                        }
                        if spec.predicate == Predicate::Intersects
                            && let Some(intersects) =
                                crate::geometry::rectangle_intersects_row(rect, row)
                        {
                            if intersects {
                                out.push(idx);
                            }
                            continue;
                        }
                    }
                    if evaluator
                        .cartesian(row, Some(entry_bounds), element_count, || source.prepared())?
                    {
                        out.push(idx);
                    }
                }
                if let Some(tail) = out.get_mut(row_start..) {
                    tail.sort_unstable();
                }
                return Ok(());
            }
        }
        self.collect_cover_candidates_with_scratch(
            shape.shape(),
            query_bounds,
            candidate_policy(&spec),
            out,
            bitmap_scratch,
        )?;
        let mut products = self.rows.operation();
        retain_topological(
            shape,
            query_cache,
            &spec,
            domain,
            &mut products,
            out,
            row_start,
        )?;
        Ok(())
    }
}

pub(super) fn retain_topological(
    query: &PreparedPlan,
    query_cache: Option<&crate::geometry::FrameDependentCaches>,
    spec: &super::PredicateSpec,
    domain: TopologyDomain,
    products: &mut super::IndexRowOperation<'_>,
    matches: &mut Vec<usize>,
    row_start: usize,
) -> BatchResult<()> {
    let evaluator = crate::predicates::engine::FixedPredicate::new(spec, query, true);
    let element_count = matches.len().wrapping_sub(row_start);
    let mut query_prepared = None;
    retain_row(matches, row_start, |idx| {
        let mut source = products.resolve_live(idx)?;
        let row = source.row();
        match domain {
            TopologyDomain::Cartesian => {
                Ok(evaluator.cartesian(row, None, element_count, || source.prepared())?)
            },
            TopologyDomain::Geographic(frame) => {
                if let Some(verdict) = evaluator.kind_gate(row) {
                    return Ok(verdict);
                }
                if let Some(verdict) =
                    evaluator.geographic_ordinary_fast(frame, row, None, element_count, || {
                        source.prepared()
                    })
                {
                    return Ok(verdict?);
                }
                let query_cache =
                    query_cache.expect("geographic topological refinement has a query cache");
                let query = admitted_query(&mut query_prepared, query, query_cache, frame)?;
                let data = source.prepared()?;
                let cache = source.frame_cache();
                Ok(evaluator.geographic(
                    query,
                    crate::geometry::GeographicPrepared::try_new(&data, &cache, frame)?,
                    element_count,
                )?)
            },
        }
    })
}

impl PySpatialIndex {
    pub(crate) fn query_array(
        &self,
        array: &PyGeometryArray,
        predicate: IndexPredicate,
        distance: Option<DwithinDistance>,
        unit: Option<DistanceUnit>,
    ) -> BatchResult<ListArray> {
        if !array.is_compact_nullable()
            && let Some(points) = array.storage().point_rows()
        {
            let results = self.point_rows_matches(
                array,
                &points,
                array.missing(),
                Some(predicate),
                distance,
                unit,
            )?;
            return Ok(ListArray::from_int64_csr(results.ids, results.offsets)?
                .with_row_missing(array.missing().cloned()));
        }
        let plan = PreparedIndexQuery::for_array(self, array, Some(predicate), distance, unit)?;
        if let IndexPredicate::Topological(topological) = predicate
            && distance.is_none()
        {
            // One frame check for the whole array; rows feed the
            // shape-level core with no per-row wrapper. Matches append
            // straight into the CSR values column (one pass).
            let domain = self.domain();
            let missing = array.missing().cloned();
            let (ids, offsets) = {
                let row_count = array.len();
                let mut builder = CsrBuilder::<usize>::with_capacity(0, row_count);
                let mut entry_scratch = Vec::new();
                let mut bitmap_scratch = Vec::new();
                let mut rows = array.row_operation();
                for logical_row in rows.rows_with_missing(|| ()) {
                    if let crate::array::ArrayRow::Present(row) = logical_row {
                        let row_index = row.logical();
                        let shape = rows.prepared(row)?;
                        let query_cache = matches!(domain, TopologyDomain::Geographic(_))
                            .then(|| rows.frame_cache(row_index));
                        self.topological_matches_append_with_scratch(
                            &shape,
                            query_cache.as_deref(),
                            topological,
                            plan.query_domain(),
                            Some(row_index),
                            builder.values_mut(),
                            &mut entry_scratch,
                            &mut bitmap_scratch,
                        )?;
                    }
                    let end = builder.len();
                    builder.push_end(end)?;
                }
                builder.finish()
            };
            return Ok(ListArray::from_int64_csr(ids, offsets)?.with_row_missing(missing));
        }
        // dwithin array queries (the only distance-carrying lane left):
        // one frame check + one metric resolution; rows run the shared
        // candidate core and the pair kernel on stack handles — no
        // per-row PyGeometry staging.
        let missing = array.missing().cloned();
        let (ids, offsets) = {
            let row_count = array.len();
            let mut builder = CsrBuilder::<usize>::with_capacity(0, row_count);
            let PreparedIndexQuery::Dwithin { resolved, .. } = &plan else {
                unreachable!("dwithin array query constructs a dwithin plan")
            };
            match resolved {
                crate::crs::ResolvedMetric::Planar { .. } => {
                    let mut rows = array.row_operation();
                    for logical_row in rows.rows_with_missing(|| ()) {
                        if let crate::array::ArrayRow::Present(row) = logical_row {
                            let row_index = row.logical();
                            let row = row.row();
                            self.planar_dwithin_query_row_matches_append(
                                row,
                                &plan,
                                builder.values_mut(),
                                array.row_bounds_seed(row_index),
                                row_index,
                                &mut rows,
                            )?;
                        }
                        let end = builder.len();
                        builder.push_end(end)?;
                    }
                },
                crate::crs::ResolvedMetric::Geodesic(metric) => {
                    let mut rows = array.row_operation();
                    for logical_row in rows.rows_with_missing(|| ()) {
                        if let crate::array::ArrayRow::Present(row) = logical_row {
                            let row_index = row.logical();
                            let row = row.row();
                            self.geodesic_dwithin_query_row_matches_append(
                                row,
                                metric,
                                &plan,
                                builder.values_mut(),
                                array.row_bounds_seed(row_index),
                                row_index,
                                &mut rows,
                            )?;
                        }
                        let end = builder.len();
                        builder.push_end(end)?;
                    }
                },
            }
            builder.finish()
        };
        Ok(ListArray::from_int64_csr(ids, offsets)?.with_row_missing(missing))
    }
}
