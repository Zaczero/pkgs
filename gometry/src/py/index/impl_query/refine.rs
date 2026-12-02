use super::{
    BatchResult, DistanceUnit, DwithinDistance, IndexPredicate, MetricSelection, Predicate,
    PreparedIndexQuery, PreparedPlan, PyGeometry, PyGeometryArray, PySpatialIndex, QueryDomain,
    ShapeRow, TopologyDomain, admitted_query, candidate_policy, crs, index_bounds,
    pair_dwithin_planar, retain_row,
};
use crate::CsrBuilder;
use crate::geometry::space::ModelConstraint;
use crate::py::list_array::ListArray;

impl PySpatialIndex {
    pub(super) fn refine_prepared(
        &self,
        query: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        candidates: Vec<usize>,
        plan: &PreparedIndexQuery,
    ) -> BatchResult<Vec<usize>> {
        let mut matches = candidates;
        let mut products = self.rows.operation();
        match plan {
            PreparedIndexQuery::Topological { predicate, .. } => {
                let spec = predicate.spec();
                retain_topological(
                    query,
                    query_cache,
                    &spec,
                    plan.query_domain(),
                    self,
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
                            let mut source = products.resolve_exact(idx, "spatial index query")?;
                            let data = source.prepared()?;
                            pair_dwithin_planar(to_metre.get(), &data, query, distance)
                                .map_err(Into::into)
                        })?;
                    },
                    crs::ResolvedMetric::Geodesic(metric) => {
                        let query_cache =
                            query_cache.expect("geographic refinement has a query cache");
                        let query_constraint = std::cell::OnceCell::new();
                        retain_row(&mut matches, 0, |idx| {
                            let mut source = products.resolve_exact(idx, "spatial index query")?;
                            let domain = plan.query_domain().pair_domain(
                                self,
                                || {
                                    (
                                        source.row().model_constraint(),
                                        *query_constraint
                                            .get_or_init(|| ModelConstraint::of(query.shape())),
                                    )
                                },
                                "spatial index query",
                            )?;
                            let data = source.prepared()?;
                            let cache = source.frame_cache();
                            crate::broadcast::pair_dwithin_geodesic_in_domain(
                                metric,
                                &data,
                                &cache,
                                query,
                                query_cache,
                                domain,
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
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> BatchResult<Vec<usize>> {
        let plan = PreparedIndexQuery::for_geometry(
            self,
            geometry,
            Some(predicate),
            distance,
            selection,
            unit,
        )?;
        if let IndexPredicate::Topological(predicate) = predicate
            && distance.is_none()
        {
            let query_plan = geometry.prepared_plan();
            let needs_cache = matches!(self.domain()?, TopologyDomain::Chart(_))
                || matches!(
                    plan.query_domain().topology(self)?,
                    TopologyDomain::Chart(_)
                );
            let query_cache = needs_cache.then(|| geometry.frame_cache());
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
        let mut products = self.rows.operation();
        self.topological_matches_append_with_products(
            shape,
            query_cache,
            predicate,
            query_domain,
            logical_row,
            self.rows.is_packed_points_only(),
            &mut products,
            out,
        )
    }

    fn topological_matches_append_with_products(
        &self,
        shape: &PreparedPlan,
        query_cache: Option<&crate::geometry::FrameDependentCaches>,
        predicate: Predicate,
        query_domain: QueryDomain,
        logical_row: Option<usize>,
        packed_points_only: bool,
        products: &mut super::IndexRowOperation<'_>,
        out: &mut Vec<usize>,
    ) -> BatchResult<()> {
        let row_start = out.len();
        let query_topology = query_domain.topology(self)?;
        query_domain.admit_row(ShapeRow::Shape(shape.shape()), None, logical_row)?;
        let Some(query_bounds) = index_bounds(shape.shape(), shape.bounds(), query_topology)?
        else {
            return Ok(());
        };
        let spec = predicate.spec();
        if self.metadata.is_none() {
            return Ok(());
        }
        self.collect_cover_candidates(
            shape.shape(),
            query_bounds,
            candidate_policy(&spec),
            query_topology,
            out,
        )?;
        if out.len() == row_start {
            return Ok(());
        }
        // Every entry in a packed-points-only Cartesian index is a single finite
        // point whose STR-tree AABB is `[x, y]..[x, y]`. When the query is an
        // axis-aligned filled rectangle and the predicate is `Intersects`, the
        // cover test `envelope.intersects(query_bounds)` is already exact.
        if packed_points_only
            && predicate == Predicate::Intersects
            && query_topology == TopologyDomain::Cartesian
            && matches!(self.domain()?, TopologyDomain::Cartesian)
            && crate::geometry::is_axis_aligned_rectangle(shape.shape(), query_bounds)
        {
            return Ok(());
        }
        retain_topological(
            shape,
            query_cache,
            &spec,
            query_domain,
            self,
            products,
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
    query_domain: QueryDomain,
    index: &PySpatialIndex,
    products: &mut super::IndexRowOperation<'_>,
    matches: &mut Vec<usize>,
    row_start: usize,
) -> BatchResult<()> {
    let evaluator = crate::predicates::engine::FixedPredicate::new(spec, query, true);
    let element_count = matches.len().wrapping_sub(row_start);
    let uniform_cartesian = match query_domain {
        QueryDomain::Indexed => matches!(index.domain()?, TopologyDomain::Cartesian),
        QueryDomain::External {
            topology: TopologyDomain::Cartesian,
            indexed_topology: TopologyDomain::Cartesian,
        } => true,
        QueryDomain::External { .. } => false,
    };
    if uniform_cartesian {
        return retain_row(matches, row_start, |idx| {
            let mut source = products.resolve_exact(idx, "spatial index query")?;
            let row = source.row();
            Ok(
                evaluator.cartesian(row, source.existing_bounds(), element_count, || {
                    source.prepared()
                })?,
            )
        });
    }
    let mut query_prepared = None;
    let query_constraint = std::cell::OnceCell::new();
    retain_row(matches, row_start, |idx| {
        let mut source = products.resolve_exact(idx, "spatial index query")?;
        let row = source.row();
        let domain = query_domain.pair_domain(
            index,
            || {
                (
                    row.model_constraint(),
                    *query_constraint.get_or_init(|| ModelConstraint::of(query.shape())),
                )
            },
            "spatial index query",
        )?;
        match domain {
            TopologyDomain::Cartesian => Ok(evaluator.cartesian(
                row,
                source.existing_bounds(),
                element_count,
                || source.prepared(),
            )?),
            TopologyDomain::Chart(frame) => {
                if let Some(verdict) = evaluator.kind_gate(row) {
                    return Ok(verdict);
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
            TopologyDomain::Spherical(frame) => {
                if let Some(verdict) = evaluator.kind_gate(row) {
                    return Ok(verdict);
                }
                let data = source.prepared()?;
                Ok(evaluator.spherical(&data, frame)?)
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
        selection: MetricSelection,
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
                selection,
                unit,
            )?;
            return Ok(ListArray::from_int64_csr(results.ids, results.offsets)?
                .with_row_missing(array.missing().cloned()));
        }
        let plan =
            PreparedIndexQuery::for_array(self, array, Some(predicate), distance, selection, unit)?;
        if let IndexPredicate::Topological(topological) = predicate
            && distance.is_none()
        {
            // One frame check for the whole array; rows feed the
            // shape-level core with no per-row wrapper. Matches append
            // straight into the CSR values column (one pass).
            let needs_cache = matches!(self.domain()?, TopologyDomain::Chart(_))
                || matches!(
                    plan.query_domain().topology(self)?,
                    TopologyDomain::Chart(_)
                );
            let missing = array.missing().cloned();
            let packed_points_only = self.rows.is_packed_points_only();
            let (ids, offsets) = {
                let row_count = array.len();
                let mut builder = CsrBuilder::<usize>::with_capacity(0, row_count);
                let mut rows = array.row_operation();
                let mut products = self.rows.operation();
                for logical_row in rows.rows_with_missing(|| ()) {
                    if let crate::array::ArrayRow::Present(row) = logical_row {
                        let row_index = row.logical();
                        let shape = rows.prepared(row)?;
                        let query_cache = needs_cache.then(|| rows.frame_cache(row_index));
                        self.topological_matches_append_with_products(
                            &shape,
                            query_cache.as_deref(),
                            topological,
                            plan.query_domain(),
                            Some(row_index),
                            packed_points_only,
                            &mut products,
                            builder.values_mut(),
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
