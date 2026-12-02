//! Spatial index `PyO3` surface — `SpatialIndex` methods, CRS-aware metric
//! model, nearest-neighbor search, and the free `index`/`nearest`/`join`
//! functions.
//!
//! Predicate facts come from the unified [`Predicate`] table
//! (`crate::predicates::engine`), and exact refinement runs through the shared
//! predicate matrix owner, so the index cannot drift from the
//! broadcast/prepared surfaces. Geographic nearest/`dwithin` queries prune the
//! immutable runs with the sound geodesic lower bound in [`geodesic`].

mod geodesic;
mod live_handles;
mod str_tree;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;

use geodesic::{GeodesicBoxPruner, GeodesicIndexPruner, GeodesicPruner};
use pyo3::prelude::*;
use rstar::AABB;
use str_tree::{StaticStrForest, StaticStrTree};

use crate::array::{ArrayRowOperation, BoundsSeed};
use crate::collections::sort_unique_row_ids;
pub(crate) use crate::crs::MetricSelection;
use crate::error::{BatchError, BatchResult, Result};
use crate::geometry::space::{GeometryModel, ModelConstraint, resolve_relationship_model};
use crate::geometry::{Bounds, Point, Shape, ShapeData, TopologyDomain};
use crate::py::errors::{GeometryError, parameter_error};
use crate::py::numpy::float64_array;
use crate::py::support::index_bounds;
use crate::{
    DistanceUnit, DwithinDistance, GeometryArrayStorage, HeapSize, IndexEnvelope, NonNegative,
    PointRows, Predicate, PyGeometry, PyGeometryArray, ShapeRow, Space, bounds_envelope, crs,
    exact_geometry, exact_geometry_array, geometry_items, index_envelopes, pair_distance_planar,
    pair_dwithin_planar, point_from_bounds, validate_dwithin_distance_arg,
};

/// A nearest-result request retained at Python integer precision until bounded.
pub(crate) enum NearestCount {
    /// The public default of one result.
    One,
    /// An admitted nonnegative integer, not yet bounded by live population.
    Requested(Py<PyAny>),
}

/// A bounded count retaining whether the caller requested any results.
#[derive(Clone, Copy)]
pub(crate) enum BoundedNearestCount {
    /// The caller explicitly requested zero.
    Zero,
    /// A positive request bounded by the current live population.
    Requested(usize),
}

impl BoundedNearestCount {
    const fn limit(self) -> usize {
        match self {
            Self::Zero => 0,
            Self::Requested(limit) => limit,
        }
    }

    const fn requested_nonzero(self) -> bool {
        matches!(self, Self::Requested(_))
    }
}

/// Admit the integer-index protocol without narrowing a nonbinding count.
fn parse_nearest_count(value: &Bound<'_, PyAny>) -> PyResult<NearestCount> {
    let integer = crate::py_index_object("nearest k", value)?;
    if integer.lt(0)? {
        return Err(GeometryError::new_err("nearest k must be non-negative"));
    }
    Ok(NearestCount::Requested(integer.unbind()))
}

impl NearestCount {
    /// Bound the requested count before converting it to a native capacity.
    fn bounded(self, py: Python<'_>, live: usize) -> PyResult<BoundedNearestCount> {
        match self {
            Self::One => Ok(BoundedNearestCount::Requested(live.min(1))),
            Self::Requested(integer) => {
                let integer = integer.bind(py);
                if !integer.gt(0)? {
                    Ok(BoundedNearestCount::Zero)
                } else if integer.gt(live)? {
                    Ok(BoundedNearestCount::Requested(live))
                } else {
                    Ok(BoundedNearestCount::Requested(integer.extract()?))
                }
            },
        }
    }
}

#[cfg(test)]
std::thread_local! {
    static INDEX_ROW_RESOLUTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn checked_index_handle_end(start: usize, count: usize) -> crate::error::Result<usize> {
    let end = start
        .checked_add(count)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    if end > isize::MAX as usize {
        return Err(crate::error::ResourceError::SizeOverflow.into());
    }
    Ok(end)
}

fn cover_count_exceptions(entries: &[IndexEntry]) -> BTreeMap<usize, usize> {
    debug_assert!(
        entries
            .array_windows::<2>()
            .all(|[left, right]| left.idx <= right.idx)
    );
    let mut counts = BTreeMap::new();
    let mut start = 0;
    while let Some(entry) = entries.get(start) {
        let handle = entry.idx;
        let mut end = start.wrapping_add(1);
        while entries.get(end).is_some_and(|entry| entry.idx == handle) {
            end = end.wrapping_add(1);
        }
        let count = end.wrapping_sub(start);
        if count > 1 {
            counts.insert(handle, count);
        }
        start = end;
    }
    counts
}

mod build;
mod free_functions;
mod impl_mutate;
mod impl_nearest;
mod impl_query;
mod nearest_helpers;
mod pymethods;

pub(crate) use build::{build_spatial_index, index_metadata, restore_spatial_index, spatial_index};
pub(crate) use free_functions::{join, join_indexed, nearest};
pub(crate) use nearest_helpers::{
    Frontier, FrontierNode, NearestCandidate, RowMatches, aabb_box_distance_2, csr_rows,
    format_nearest, index_ids, nearest_candidates_from_heap, nearest_columns, parse_max_distance,
    push_nearest_candidate, retain_row,
};
pub(crate) use pymethods::{_unpickle_spatial_index_v1, PySpatialIndexIter};
/// metric `dwithin`.
///
/// One parser owns the token vocabulary for
/// `query`/`self_join`/`join`, and the topological side reads its
/// facts from [`Predicate::spec`], so the index cannot drift from the
/// broadcast/prepared surfaces in which predicates it accepts or how they
/// refine.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexPredicate {
    Topological(Predicate),
    Dwithin,
}

impl IndexPredicate {
    /// Whether the relation is symmetric (`p(a, b) == p(b, a)`). Directional
    /// predicates cannot be reported as unordered `i < j` pairs without
    /// silently dropping the reverse direction.
    pub(crate) const fn is_symmetric(self) -> bool {
        match self {
            Self::Topological(predicate) => predicate.spec().symmetric,
            Self::Dwithin => true,
        }
    }

    /// Parse a predicate token, rejecting unknown and non-indexable values.
    pub(crate) fn parse(token: &str) -> PyResult<Self> {
        if token == "dwithin" {
            return Ok(Self::Dwithin);
        }
        let Some(predicate) = Predicate::parse(token) else {
            return Err(parameter_error(
                crate::tokens::unknown_token_message("predicate", token, &[
                    "intersects",
                    "contains",
                    "contains_properly",
                    "covers",
                    "within",
                    "covered_by",
                    "equals",
                    "dwithin",
                    "touches",
                    "crosses",
                    "overlaps",
                ]),
                "predicate",
            ));
        };
        if predicate.spec().index_envelope.is_none() {
            return Err(GeometryError::new_err(format!(
                "predicate {token:?} cannot be index-accelerated (it matches everything far \
                 away); use the top-level gm.{token} predicate instead"
            )));
        }
        Ok(Self::Topological(predicate))
    }

    /// The canonical token (inverse of [`parse`](Self::parse)).
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Topological(predicate) => predicate.token(),
            Self::Dwithin => "dwithin",
        }
    }

    /// `dwithin` is the only predicate that consumes a `distance` argument.
    pub(crate) fn requires_distance(self) -> bool {
        self == Self::Dwithin
    }
}

/// Resolve the `distance` argument for a query: `dwithin` requires one,
/// topological predicates reject one (exact refinement has no tolerance — a
/// stray `distance` would silently read as one), and candidate-only calls
/// (`predicate=None`) accept it as an envelope expansion.
pub(crate) fn query_distance(
    predicate: Option<IndexPredicate>,
    distance: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<DwithinDistance>> {
    let Some(distance) = distance else {
        if predicate.is_some_and(IndexPredicate::requires_distance) {
            return Err(GeometryError::new_err(
                "predicate 'dwithin' requires a non-negative distance",
            ));
        }
        return Ok(None);
    };
    if let Some(IndexPredicate::Topological(predicate)) = predicate {
        return Err(GeometryError::new_err(format!(
            "distance is only valid with predicate='dwithin'; '{}' is an exact relation with \
             no distance tolerance (use candidates(...) for an expanded envelope prefilter)",
            predicate.token(),
        )));
    }
    Ok(Some(validate_dwithin_distance_arg(distance)?))
}

/// Query and indexed support interpretations retained for one operation.
///
/// Coordinate admission follows the query model or selected physical metric;
/// it never changes the model used to construct support bounds.
#[derive(Clone, Copy, Default)]
pub(crate) enum QueryDomain {
    /// Use the index's interpretation without an external query model.
    #[default]
    Indexed,
    /// An external query keeps its own model even when the index is unbound.
    External {
        topology: TopologyDomain,
        indexed_topology: TopologyDomain,
    },
}

impl QueryDomain {
    pub(crate) fn for_query_frame(
        index: &PySpatialIndex,
        query_frame: Option<&Space>,
    ) -> Result<Self> {
        let Some(query_frame) = query_frame else {
            return Ok(Self::default());
        };
        Ok(Self::External {
            topology: crate::geometry::topology_domain(query_frame)?,
            indexed_topology: index.domain()?,
        })
    }

    /// Domain of the query's own support, before pairing with indexed rows.
    pub(crate) fn topology(self, index: &PySpatialIndex) -> Result<TopologyDomain> {
        match self {
            Self::Indexed => index.domain(),
            Self::External { topology, .. } => Ok(topology),
        }
    }

    /// Resolve a query and indexed row without assigning either point a curve model.
    pub(crate) fn pair_domain(
        self,
        index: &PySpatialIndex,
        constraints: impl FnOnce() -> (ModelConstraint, ModelConstraint),
        operation: &str,
    ) -> Result<TopologyDomain> {
        let Some(space) = &index.metadata else {
            return self.topology(index);
        };
        let Self::External {
            topology,
            indexed_topology,
        } = self
        else {
            return index.domain();
        };
        if topology == indexed_topology {
            return Ok(indexed_topology);
        }
        let query_model = match topology {
            TopologyDomain::Cartesian => GeometryModel::Planar,
            TopologyDomain::Chart(_) => GeometryModel::Chart,
            TopologyDomain::Spherical(_) => GeometryModel::Spherical,
        };
        let model = resolve_relationship_model(space.model(), query_model, constraints, operation)?;
        if model == query_model && model != space.model() {
            Ok(topology)
        } else {
            Ok(indexed_topology)
        }
    }

    pub(crate) const fn needs_admission(self) -> bool {
        matches!(self, Self::External { topology, .. } if topology.is_geographic())
    }

    /// Admit native coordinates before candidate or result-count shortcuts.
    /// Packed rows stay borrowed; topology bounds are prepared separately.
    pub(crate) fn admit_row(
        self,
        row: ShapeRow<'_>,
        metric: Option<&crs::MetricModel>,
        logical_row: Option<usize>,
    ) -> BatchResult<()> {
        let frame = match (metric, self) {
            (Some(crs::MetricModel::Geodesic { frame, .. }), _) => *frame,
            (
                _,
                Self::External {
                    topology: TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame),
                    ..
                },
            ) => frame,
            _ => return Ok(()),
        };
        let result = crs::ensure_geographic_row_in_frame(frame, row);
        match logical_row {
            Some(row) => result.map_err(|error| BatchError::Row { row, error }),
            None => result.map_err(Into::into),
        }
    }
}

/// Validated, Space-level query state shared by scalar, bulk, join, self-join,
/// and candidate-only lanes. Geometry-specific bounds/pruner state is
/// prepared separately per row so hot bulk loops reuse predicate and metric
/// resolution without allocating a `PyGeometry` wrapper.
pub(crate) enum PreparedIndexQuery {
    /// Candidate-only query without a distance expansion.
    Candidates { query_domain: QueryDomain },
    /// Candidate-only query with a resolved metric distance expansion.
    CandidatesDwithin {
        query_domain: QueryDomain,
        distance: DwithinDistance,
        metric: crs::MetricModel,
    },
    /// Exact topology refinement needs no metric state.
    Topological {
        query_domain: QueryDomain,
        predicate: Predicate,
    },
    /// Exact distance refinement always carries every metric prerequisite.
    Dwithin {
        query_domain: QueryDomain,
        distance: DwithinDistance,
        metric: crs::MetricModel,
        resolved: crs::ResolvedMetric,
    },
}

#[derive(Clone, Copy)]
pub(crate) struct NearestOptions {
    pub(crate) exclude_equal: bool,
    pub(crate) include_ties: bool,
}

pub(crate) struct PreparedIndexRow {
    pub(crate) bounds: Option<Bounds>,
    pub(crate) pruner_point: Option<Point>,
    pub(crate) box_pruner: Option<GeodesicBoxPruner>,
}

impl PreparedIndexQuery {
    pub(crate) const fn candidate_parts(
        &self,
    ) -> (
        Option<IndexPredicate>,
        Option<DwithinDistance>,
        Option<&crs::MetricModel>,
    ) {
        match self {
            Self::Candidates { .. } => (None, None, None),
            Self::CandidatesDwithin {
                distance, metric, ..
            } => (None, Some(*distance), Some(metric)),
            Self::Topological { predicate, .. } => {
                (Some(IndexPredicate::Topological(*predicate)), None, None)
            },
            Self::Dwithin {
                distance, metric, ..
            } => (Some(IndexPredicate::Dwithin), Some(*distance), Some(metric)),
        }
    }

    pub(crate) const fn query_domain(&self) -> QueryDomain {
        match self {
            Self::Candidates { query_domain }
            | Self::CandidatesDwithin { query_domain, .. }
            | Self::Topological { query_domain, .. }
            | Self::Dwithin { query_domain, .. } => *query_domain,
        }
    }

    pub(crate) fn for_index(
        index: &PySpatialIndex,
        predicate: Option<IndexPredicate>,
        distance: Option<DwithinDistance>,
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> Result<Self> {
        let default_space = Space::default();
        let space = index.metadata.as_ref().unwrap_or(&default_space);
        Self::for_space(index, space, predicate, distance, selection, unit)
    }

    pub(crate) fn for_geometry(
        index: &PySpatialIndex,
        geometry: &PyGeometry,
        predicate: Option<IndexPredicate>,
        distance: Option<DwithinDistance>,
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> Result<Self> {
        if predicate.is_some() {
            geometry.reject_curves("spatial index query")?;
        }
        Self::for_space(index, &geometry.frame, predicate, distance, selection, unit)
    }

    pub(crate) fn for_array(
        index: &PySpatialIndex,
        array: &PyGeometryArray,
        predicate: Option<IndexPredicate>,
        distance: Option<DwithinDistance>,
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> Result<Self> {
        if predicate.is_some() {
            array.reject_curves("spatial index query")?;
        }
        Self::for_space(index, &array.frame, predicate, distance, selection, unit)
    }

    fn for_space(
        index: &PySpatialIndex,
        query_space: &Space,
        predicate: Option<IndexPredicate>,
        distance: Option<DwithinDistance>,
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> Result<Self> {
        index.ensure_query_compatible(query_space, "spatial index query")?;
        let metric_space = index.metadata.as_ref().unwrap_or(query_space);
        match (predicate, distance) {
            (None, None) => Ok(Self::Candidates {
                query_domain: QueryDomain::for_query_frame(index, Some(query_space))?,
            }),
            (None, Some(distance)) => {
                let metric = crate::broadcast::resolve_selected_metric_at(
                    metric_space,
                    selection,
                    unit,
                    crate::dispatch::MetricOp::SpatialIndexDistanceQuery,
                    None,
                )?;
                Ok(Self::CandidatesDwithin {
                    query_domain: QueryDomain::for_query_frame(index, Some(query_space))?,
                    distance,
                    metric,
                })
            },
            (Some(IndexPredicate::Topological(predicate)), None) => Ok(Self::Topological {
                query_domain: QueryDomain::for_query_frame(index, Some(query_space))?,
                predicate,
            }),
            (Some(IndexPredicate::Dwithin), Some(distance)) => {
                let metric = crate::broadcast::resolve_selected_metric_at(
                    metric_space,
                    selection,
                    unit,
                    crate::dispatch::MetricOp::SpatialIndexDistanceQuery,
                    None,
                )?;
                let resolved = crs::ResolvedMetric::from_model(&metric)?;
                Ok(Self::Dwithin {
                    query_domain: QueryDomain::for_query_frame(index, Some(query_space))?,
                    distance,
                    metric,
                    resolved,
                })
            },
            // `query_distance` owns both public argument invariants. Keep the
            // internal boundary fallible too, rather than representing either
            // impossible state with four independent Options.
            (Some(IndexPredicate::Dwithin), None) => {
                Err(crate::geometry::GeometryErrorKind::message(
                    "predicate 'dwithin' requires a non-negative distance",
                ))
            },
            (Some(IndexPredicate::Topological(predicate)), Some(_)) => {
                Err(crate::geometry::GeometryErrorKind::message(format!(
                    "distance is only valid with predicate='dwithin'; '{}' is an exact relation",
                    predicate.token()
                )))
            },
        }
    }

    /// Prepare one query row. `seeded_bounds` is the packed-array element
    /// bounds cache when available — avoids re-scanning shells that
    /// [`existing_element_bounds`] already computed.
    pub(crate) fn row(
        &self,
        index: &PySpatialIndex,
        row: ShapeRow<'_>,
        seeded_bounds: BoundsSeed,
        logical_row: Option<usize>,
    ) -> BatchResult<PreparedIndexRow> {
        self.query_domain()
            .admit_row(row, self.candidate_parts().2, logical_row)?;
        let raw_bounds = match seeded_bounds {
            BoundsSeed::Unset => row.quick_bounds(),
            BoundsSeed::Value(bounds) => bounds,
        };
        let topology = self.query_domain().topology(index)?;
        let bounds = if topology == TopologyDomain::Cartesian {
            raw_bounds
        } else {
            row.try_with_shape(|shape| index_bounds(shape, raw_bounds, topology))?
        };
        let query_point = row.point();
        let metric_frame = match self {
            Self::CandidatesDwithin {
                metric: crs::MetricModel::Geodesic { frame, .. },
                ..
            }
            | Self::Dwithin {
                metric: crs::MetricModel::Geodesic { frame, .. },
                ..
            } => Some(*frame),
            Self::Candidates { .. }
            | Self::CandidatesDwithin { .. }
            | Self::Topological { .. }
            | Self::Dwithin { .. } => None,
        };
        let query_requires_full_scan =
            match (bounds, query_point, metric_frame, index.metadata.as_ref()) {
                (Some(bounds), Some(point), Some(frame), Some(space)) => {
                    let shape = Shape::Point(point);
                    planar_geographic_query_requires_full_scan(space, &shape, bounds, frame)
                },
                _ => false,
            };
        let pruner_point = (!query_requires_full_scan).then_some(query_point).flatten();
        // Shape-query pruning uses the model's support cover, not a geodesic
        // anchor/reach cap. Admit the metric coordinates before the cover can
        // exclude an invalid query row.
        let box_pruner = match (self, query_requires_full_scan, pruner_point, bounds) {
            (
                Self::CandidatesDwithin {
                    metric:
                        crs::MetricModel::Geodesic {
                            crs,
                            frame,
                            state,
                            sphere,
                        },
                    ..
                }
                | Self::Dwithin {
                    metric:
                        crs::MetricModel::Geodesic {
                            crs,
                            frame,
                            state,
                            sphere,
                        },
                    ..
                },
                false,
                None,
                Some(bounds),
            ) => Some(row.try_with_shape(|shape| {
                if index.metadata.as_ref().is_some_and(|space| {
                    planar_geographic_query_requires_full_scan(space, shape, bounds, *frame)
                }) {
                    return Ok(None);
                }
                if *frame != crate::geographic::GeographicFrame::crs84()
                    || index.non_prunable_live != 0
                {
                    return Ok(None);
                }
                let cover = index_envelopes(shape, bounds, self.query_domain().topology(index)?)?;
                if let Some(radius) = sphere {
                    return Ok(Some(GeodesicBoxPruner::new(
                        radius.resolve(crs, state)?.get(),
                        0.0,
                        cover.entries(),
                    )));
                }
                crs::with_ellipsoid_metric_at(crs, &[shape], state, |metric| {
                    let (semi_major, flattening) = metric.ellipsoid_parameters();
                    Ok(GeodesicBoxPruner::new(
                        semi_major,
                        flattening,
                        cover.entries(),
                    ))
                })
                .map(Some)
            })?),
            _ => None,
        }
        .flatten();
        Ok(PreparedIndexRow {
            bounds,
            pruner_point,
            box_pruner,
        })
    }
}
// ---- SpatialIndex pyclass + STR entry + builders ----

/// A packed STR-tree over geometries sharing one exact complete Space.
///
/// Built by ``SpatialIndex(geoms)``: ask set questions against the indexed
/// geometries — exact predicate matches (``idx.query(geom)``), bounding-box
/// candidates (``idx.candidates(geom)``), proximity (``idx.nearest(geom)``),
/// self-joins (``idx.self_join()``) — and mutate it incrementally with
/// ``insert``/``remove``. Queries use an operationally compatible CRS and
/// epoch; geographic points do not select a curve model. Distance-based methods use the CRS metric
/// by default and accept an explicit ``metric=`` selection when another
/// measuring surface is needed.
#[pyclass(name = "SpatialIndex", module = "gometry", immutable_type)]
#[derive(Debug)]
pub(crate) struct PySpatialIndex {
    // Handles are never reused. The row owner retains the next identity even
    // after removals; overflow entries stay in immutable runs until compaction.
    rows: IndexRows,
    /// Build-time rows, repacked once tombstones outnumber live cover entries.
    bulk: Arc<StaticStrTree>,
    bulk_dead_entries: usize,
    /// Periodic covers may contribute several entries for one live handle.
    /// Single-entry covers need no count entry.
    cover_counts: BTreeMap<usize, usize>,
    /// Post-build inserts — immutable STR runs maintained by binary carries.
    overflow: StaticStrForest,
    /// Insert/remove generation used by live index iterators.
    mutation_gen: u64,
    // The complete Space shared by every indexed geometry, learned from the
    // first item. Query refinement compares stored coordinates directly, so a
    // different CRS, epoch, or curve model would silently mis-match. `None`
    // until a declared Space or first geometry binds the index.
    metadata: Option<Space>,
    // Count of live rows whose raw envelopes cannot safely exclude CRS84
    // physical-distance matches. Metric refinement normalizes longitude
    // aliases independently of Planar topology's literal coordinates.
    non_prunable_live: usize,
}

impl Clone for PySpatialIndex {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            bulk: Arc::clone(&self.bulk),
            bulk_dead_entries: self.bulk_dead_entries,
            cover_counts: self.cover_counts.clone(),
            overflow: self.overflow.clone(),
            mutation_gen: self.mutation_gen,
            metadata: self.metadata.clone(),
            non_prunable_live: self.non_prunable_live,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct IndexEntry {
    idx: usize,
    envelope: AABB<[f64; 2]>,
}

/// Addressing within a retained packed block, established at admission.
#[derive(Clone, Debug)]
enum PackedRowAddressing {
    /// A live handle is the source's logical row.
    Logical,
    /// Original logical ID of each physical row, in source storage order.
    PresentOrdinals(Arc<[usize]>),
    /// Sorted stable handles for a compact restored payload.
    Handles(Arc<[usize]>),
}

impl PackedRowAddressing {
    /// Logical row of a handle in an already-admitted block interval.
    fn logical_row(&self, start: usize, handle: usize) -> Option<usize> {
        match self {
            Self::Logical | Self::PresentOrdinals(_) => Some(handle.wrapping_sub(start)),
            Self::Handles(directory) => directory.binary_search(&handle).ok(),
        }
    }
}

/// One handle interval and its retained coordinate and row-product owner.
///
/// The enclosing map key is the first handle; `end` is exclusive. An interval
/// may contain retired or absent handles, whose liveness belongs to IndexRows.
/// The block is dropped as soon as its last live handle is removed.
#[derive(Clone, Debug)]
pub(crate) struct PackedStore {
    end: usize,
    live: usize,
    pub(crate) source: PyGeometryArray,
    addressing: PackedRowAddressing,
}

impl HeapSize for PackedStore {
    fn heap_bytes(&self) -> usize {
        let addressing = match &self.addressing {
            PackedRowAddressing::Logical => 0,
            PackedRowAddressing::PresentOrdinals(handles)
            | PackedRowAddressing::Handles(handles) => crate::heap_size::ARC_CONTROL_BYTES
                .saturating_add(handles.len().saturating_mul(size_of::<usize>())),
        };
        self.source.heap_bytes().saturating_add(addressing)
    }
}

/// Stable handles and independently retired immutable packed payload blocks.
///
/// Partial deletion retains the shared block; compaction waits for complete
/// retirement rather than repeatedly copying coordinates still shared by views.
#[derive(Clone, Debug, Default)]
pub(crate) struct IndexRows {
    pub(crate) packed: BTreeMap<usize, PackedStore>,
    boxed: BoxedRows,
    /// Never-reused identity for the next successful insertion.
    next_handle: usize,
    /// Sole membership, cardinality and iteration-order authority.
    live_handles: live_handles::LiveHandles,
}

#[derive(Clone, Debug)]
enum BoxedRows {
    Dense { base: usize, rows: Vec<PyGeometry> },
    Sparse(BTreeMap<usize, PyGeometry>),
}

impl Default for BoxedRows {
    fn default() -> Self {
        Self::Dense {
            base: 0,
            rows: Vec::new(),
        }
    }
}

impl BoxedRows {
    fn from_dense(rows: Vec<PyGeometry>, live: &live_handles::LiveHandles) -> Self {
        if live.len() == rows.len() {
            return Self::Dense { base: 0, rows };
        }
        Self::Sparse(
            rows.into_iter()
                .enumerate()
                .filter_map(|(handle, geometry)| {
                    live.contains(handle).then_some((handle, geometry))
                })
                .collect(),
        )
    }

    fn from_optional(
        rows: Vec<Option<PyGeometry>>,
        live: &live_handles::LiveHandles,
        total_rows: usize,
    ) -> Self {
        if live.len() == total_rows {
            return Self::Dense {
                base: 0,
                rows: rows
                    .into_iter()
                    .map(|row| row.expect("every input row is live"))
                    .collect(),
            };
        }
        Self::Sparse(
            rows.into_iter()
                .enumerate()
                .filter_map(|(handle, geometry)| {
                    live.contains(handle).then(|| {
                        (
                            handle,
                            geometry.expect("live input row retains its geometry"),
                        )
                    })
                })
                .collect(),
        )
    }

    fn from_pairs(handles: &[usize], rows: Vec<PyGeometry>, next_handle: usize) -> Self {
        if handles.len() == next_handle {
            return Self::Dense { base: 0, rows };
        }
        Self::Sparse(handles.iter().copied().zip(rows).collect())
    }

    fn get(&self, handle: usize) -> Option<&PyGeometry> {
        match self {
            Self::Dense { base, rows } => handle
                .checked_sub(*base)
                .and_then(|offset| rows.get(offset)),
            Self::Sparse(rows) => rows.get(&handle),
        }
    }

    #[cfg(test)]
    #[expect(
        clippy::missing_const_for_fn,
        reason = "Kani's older rustc does not stabilize const BTreeMap::len"
    )]
    fn len(&self) -> usize {
        match self {
            Self::Dense { rows, .. } => rows.len(),
            Self::Sparse(rows) => rows.len(),
        }
    }

    #[expect(
        clippy::missing_const_for_fn,
        reason = "Kani's older rustc does not stabilize const BTreeMap::is_empty"
    )]
    fn is_empty(&self) -> bool {
        match self {
            Self::Dense { rows, .. } => rows.is_empty(),
            Self::Sparse(rows) => rows.is_empty(),
        }
    }

    fn reserve_insert(&mut self, additional: usize) {
        if let Self::Dense { rows, .. } = self {
            rows.reserve(additional);
        }
    }

    fn push(&mut self, handle: usize, geometry: PyGeometry) {
        match self {
            Self::Dense { base, rows } if rows.is_empty() => {
                *base = handle;
                rows.push(geometry);
            },
            Self::Dense { base, rows } if handle == base.wrapping_add(rows.len()) => {
                rows.push(geometry);
            },
            Self::Dense { base, rows } => {
                let base = *base;
                let old = std::mem::take(rows);
                let mut sparse: BTreeMap<_, _> = old
                    .into_iter()
                    .enumerate()
                    .map(|(offset, geometry)| (base.wrapping_add(offset), geometry))
                    .collect();
                sparse.insert(handle, geometry);
                *self = Self::Sparse(sparse);
            },
            Self::Sparse(rows) => {
                let previous = rows.insert(handle, geometry);
                debug_assert!(previous.is_none());
            },
        }
    }

    fn remove(&mut self, handle: usize) {
        match self {
            Self::Dense { base, rows } => {
                let base = *base;
                let removed = handle.wrapping_sub(base);
                let old = std::mem::take(rows);
                let sparse = old
                    .into_iter()
                    .enumerate()
                    .filter_map(|(offset, geometry)| {
                        (offset != removed).then_some((base.wrapping_add(offset), geometry))
                    })
                    .collect();
                *self = Self::Sparse(sparse);
            },
            Self::Sparse(rows) => {
                rows.remove(&handle);
            },
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Dense { rows, .. } => rows.heap_bytes(),
            Self::Sparse(rows) => rows.iter().fold(0_usize, |bytes, (_, geometry)| {
                bytes
                    .saturating_add(size_of::<(usize, PyGeometry)>())
                    .saturating_add(size_of::<[usize; 2]>())
                    .saturating_add(geometry.heap_bytes())
            }),
        }
    }
}

/// Operation-scoped access to the index's arbitrary live handles.
///
/// Candidate refinement visits handles in tree/order-dependent sequences and
/// also serves boxed overflow rows. Packed rows resolve through their retained
/// owner and admitted row-addressing mode.
pub(crate) struct IndexRowOperation<'a> {
    rows: &'a IndexRows,
    single_packed: Option<(usize, &'a PackedStore)>,
    packed: IndexOperations<'a>,
}

enum IndexOperations<'a> {
    None,
    One(Option<ArrayRowOperation<'a>>),
    Many(BTreeMap<usize, ArrayRowOperation<'a>>),
}

impl<'a> IndexOperations<'a> {
    const fn new(count: usize) -> Self {
        match count {
            0 => Self::None,
            1 => Self::One(None),
            _ => Self::Many(BTreeMap::new()),
        }
    }

    fn get(&mut self, index: usize, source: &'a PyGeometryArray) -> &mut ArrayRowOperation<'a> {
        match self {
            Self::One(operation) => operation.get_or_insert_with(|| source.row_operation()),
            Self::Many(operations) => operations
                .entry(index)
                .or_insert_with(|| source.row_operation()),
            Self::None => unreachable!("packed block has an operation slot"),
        }
    }
}

enum IndexRowSource<'operation, 'data> {
    Packed {
        operation: &'operation mut ArrayRowOperation<'data>,
        logical: usize,
        row: ShapeRow<'data>,
    },
    Boxed(&'data PyGeometry),
}

pub(crate) struct ResolvedIndexRow<'operation, 'data> {
    source: IndexRowSource<'operation, 'data>,
}

impl<'data> ResolvedIndexRow<'_, 'data> {
    pub(crate) fn row(&self) -> ShapeRow<'data> {
        match &self.source {
            IndexRowSource::Packed { row, .. } => *row,
            IndexRowSource::Boxed(geometry) => ShapeRow::Shape(geometry.shape.shape()),
        }
    }

    /// Bounds support curves and surfaces; the exact index kernels do not.
    /// Packed rows are simple features by construction. Check boxed values,
    /// including nested collections, before any exact kernel or shortcut.
    pub(crate) fn admit_exact(&self, operation: &str) -> Result<()> {
        crate::geometry::GeometryErrorKind::reject_curves(self.row().extended_kind(), operation)
    }

    /// Reuse a boxed geometry's literal bounds without preparing topology or
    /// mistaking an index cover window for the geometry's complete extent.
    fn existing_bounds(&self) -> Option<Bounds> {
        match &self.source {
            IndexRowSource::Boxed(geometry) => geometry.shape.existing_bounds(),
            IndexRowSource::Packed { .. } => None,
        }
    }

    pub(crate) fn prepared(&mut self) -> crate::error::Result<crate::array::PreparedRow<'data>> {
        match &mut self.source {
            IndexRowSource::Packed {
                operation,
                logical,
                row,
                ..
            } => operation.prepared_at(*logical, *row),
            IndexRowSource::Boxed(geometry) => {
                Ok(crate::array::PreparedRow::Owned(geometry.prepared_plan()))
            },
        }
    }

    pub(crate) fn frame_cache(&mut self) -> Arc<crate::geometry::FrameDependentCaches> {
        match &mut self.source {
            IndexRowSource::Packed {
                operation, logical, ..
            } => operation.frame_cache(*logical),
            IndexRowSource::Boxed(geometry) => geometry.frame_cache(),
        }
    }
}

impl<'a> IndexRowOperation<'a> {
    fn new(rows: &'a IndexRows) -> Self {
        let single_packed = (rows.packed.len() == 1)
            .then(|| {
                rows.packed
                    .first_key_value()
                    .map(|(&start, store)| (start, store))
            })
            .flatten();
        Self {
            rows,
            single_packed,
            packed: IndexOperations::new(rows.packed.len()),
        }
    }

    fn missing_handle(handle: usize) -> crate::error::Error {
        crate::geometry::GeometryErrorKind::message(format!(
            "spatial index handle {handle} does not contain a present geometry"
        ))
    }

    #[cfg(test)]
    pub(crate) fn reset_resolution_count() {
        INDEX_ROW_RESOLUTIONS.with(|count| count.set(0));
    }

    #[cfg(test)]
    pub(crate) fn resolution_count() -> usize {
        INDEX_ROW_RESOLUTIONS.with(std::cell::Cell::get)
    }

    pub(crate) fn resolve<'operation>(
        &'operation mut self,
        handle: usize,
    ) -> crate::error::Result<ResolvedIndexRow<'operation, 'a>> {
        if !self.rows.live_handles.contains(handle) {
            return Err(Self::missing_handle(handle));
        }
        #[cfg(test)]
        INDEX_ROW_RESOLUTIONS.with(|count| count.set(count.get().saturating_add(1)));
        let rows: &'a IndexRows = self.rows;
        let packed_block = if let Some((start, store)) = self.single_packed {
            (handle >= start && handle < store.end).then_some((start, store))
        } else {
            rows.packed_for(handle)
        };
        if let Some((block, packed_store)) = packed_block {
            let packed = self.packed.get(block, &packed_store.source);
            let logical = packed_store
                .addressing
                .logical_row(block, handle)
                .ok_or_else(|| Self::missing_handle(handle))?;
            let row =
                if let PackedRowAddressing::PresentOrdinals(directory) = &packed_store.addressing {
                    let ordinal = directory
                        .binary_search(&logical)
                        .map_err(|_| Self::missing_handle(handle))?;
                    packed_store.source.storage().row(ordinal)
                } else {
                    packed
                        .present_row_at(logical)
                        .ok_or_else(|| Self::missing_handle(handle))?
                        .row()
                };
            return Ok(ResolvedIndexRow {
                source: IndexRowSource::Packed {
                    operation: packed,
                    logical,
                    row,
                },
            });
        }
        let rows: &'a IndexRows = self.rows;
        let geometry = rows
            .boxed
            .get(handle)
            .ok_or_else(|| Self::missing_handle(handle))?;
        Ok(ResolvedIndexRow {
            source: IndexRowSource::Boxed(geometry),
        })
    }

    /// Resolve a candidate about to be passed to exact refinement, not a row
    /// used only for envelopes, readback, or mutation.
    pub(crate) fn resolve_exact(
        &mut self,
        handle: usize,
        operation: &str,
    ) -> Result<ResolvedIndexRow<'_, 'a>> {
        let row = self.resolve(handle)?;
        row.admit_exact(operation)?;
        Ok(row)
    }

    pub(crate) fn row(&mut self, handle: usize) -> crate::error::Result<ShapeRow<'a>> {
        Ok(self.resolve(handle)?.row())
    }

    pub(crate) fn geometry(
        &mut self,
        handle: usize,
        frame: Space,
    ) -> crate::error::Result<PyGeometry> {
        let rows = self.rows;
        match self.resolve(handle)?.source {
            IndexRowSource::Packed {
                operation,
                logical,
                row,
            } => {
                let plan = operation.prepared_at(logical, row)?.into_owned_plan();
                let source = &rows
                    .packed_for(handle)
                    .expect("packed handle has a source")
                    .1
                    .source;
                Ok(PyGeometry::with_row_products(
                    Arc::clone(plan.shape_arc()),
                    source.frame.clone(),
                    source.row_products.clone(),
                    logical,
                )
                .with_prepared_plan(plan))
            },
            IndexRowSource::Boxed(geometry) => {
                if let Some(plan) = geometry.cached_prepared_plan() {
                    return Ok(geometry.with_prepared_plan(plan));
                }
                Ok(PyGeometry::with_frame(
                    ShapeData::new(geometry.shape.shape().clone()),
                    frame,
                ))
            },
        }
    }
}

impl IndexRows {
    pub(crate) fn operation(&self) -> IndexRowOperation<'_> {
        IndexRowOperation::new(self)
    }

    /// Whether every live entry in this index comes from packed `Point` storage
    /// (so each tree envelope is an exact single-point box `[x, y]..[x, y]`).
    pub(crate) fn is_packed_points_only(&self) -> bool {
        self.boxed.is_empty()
            && self
                .packed
                .values()
                .all(|store| store.source.storage().point_rows().is_some())
    }

    /// Locate the live payload block covering a stable handle.
    fn packed_for(&self, handle: usize) -> Option<(usize, &PackedStore)> {
        let (&start, block) = self.packed.range(..=handle).next_back()?;
        (handle < block.end).then_some((start, block))
    }

    fn push(&mut self, geometry: PyGeometry) -> usize {
        let handle = self.next_handle;
        self.boxed.push(handle, geometry);
        self.live_handles.insert(handle);
        self.next_handle = self.next_handle.wrapping_add(1);
        handle
    }

    /// Materialize only live geometries and their stable handles for pickle.
    fn pickle_live_rows(&self, frame: Space) -> Result<(PyGeometryArray, Vec<usize>)> {
        if self.boxed.is_empty()
            && let Some((&start, block)) = self.packed.first_key_value()
            && self.packed.len() == 1
            && !matches!(&block.addressing, PackedRowAddressing::PresentOrdinals(_))
        {
            let handles = self.live_handles.iter().collect::<Vec<_>>();
            let mut logical = Vec::with_capacity(handles.len());
            for &handle in &handles {
                logical.push(
                    block
                        .addressing
                        .logical_row(start, handle)
                        .ok_or_else(|| IndexRowOperation::missing_handle(handle))?,
                );
            }
            return Ok((block.source.gather_logical_rows(&logical)?, handles));
        }
        // Compact nullable point blocks already own a present-ordinal directory.
        // Resolving those physical rows avoids rebuilding validity ranks over the
        // historical logical span during serialization.
        let mut shapes = Vec::with_capacity(self.live_handles.len());
        let mut handles = Vec::with_capacity(self.live_handles.len());
        let mut rows = self.operation();
        for handle in self.live_handles.iter() {
            let shape = rows.row(handle)?.with_shape(std::clone::Clone::clone)?;
            shapes.push(shape);
            handles.push(handle);
        }
        Ok((PyGeometryArray::from_shapes(shapes, frame)?, handles))
    }

    fn reserve_insert(&mut self, additional: usize) {
        self.boxed.reserve_insert(additional);
    }

    fn is_live(&self, handle: usize) -> bool {
        self.live_handles.contains(handle)
    }

    fn mark_removed(&mut self, handle: usize) -> bool {
        if !self.live_handles.contains(handle) {
            return false;
        }
        if let Some((start, _)) = self.packed_for(handle) {
            let block = self.packed.get_mut(&start).expect("admitted packed block");
            // This handle is live and belongs to the block's accounting interval.
            block.live = block.live.wrapping_sub(1);
            if block.live == 0 {
                self.packed.remove(&start);
            }
        } else {
            self.boxed.remove(handle);
        }
        self.live_handles.remove(handle)
    }

    #[expect(
        clippy::same_name_method,
        reason = "the inherent operation deliberately shares the domain vocabulary of its trait contract"
    )]
    fn heap_bytes(&self) -> usize {
        HeapSize::heap_bytes(self)
    }
}

impl PySpatialIndex {
    fn metadata_heap_bytes(&self) -> usize {
        self.metadata
            .as_ref()
            .and_then(Space::crs_ref)
            .map_or(0, HeapSize::heap_bytes)
    }

    fn retained_heap_bytes(&self) -> usize {
        self.rows
            .heap_bytes()
            .saturating_add(self.bulk.heap_bytes())
            .saturating_add(self.cover_counts.len().saturating_mul(
                size_of::<(usize, usize)>().saturating_add(size_of::<[usize; 2]>()),
            ))
            .saturating_add(self.overflow.heap_bytes())
            .saturating_add(self.metadata_heap_bytes())
    }
}

impl HeapSize for IndexRows {
    fn heap_bytes(&self) -> usize {
        self.packed
            .values()
            .fold(0_usize, |size, block| {
                size.saturating_add(size_of::<(usize, PackedStore)>())
                    .saturating_add(block.heap_bytes())
            })
            .saturating_add(self.boxed.heap_bytes())
            .saturating_add(self.live_handles.heap_bytes())
    }
}

impl HeapSize for PySpatialIndex {
    fn heap_bytes(&self) -> usize {
        self.retained_heap_bytes()
    }
}
/// Register the spatial-index free functions on the module. The `SpatialIndex`
/// pyclass itself is registered with the core classes in the crate root.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(
        m;
        nearest,
        join,
        _unpickle_spatial_index_v1
    );
    crate::add_classes!(m; PySpatialIndex, PySpatialIndexIter);
    pyo3::types::PyMapping::register::<PySpatialIndex>(m.py())?;
    Ok(())
}
/// Geographic frame needed to decide whether a Cartesian index row's raw
/// envelope is safe for the CRS84 physical-distance pruner.
///
/// Chart and Spherical domains already carry their admitted frame. A Planar
/// Space may still have a geographic CRS; resolve that metadata once per
/// index build or mutation batch so aliases in stored longitude sheets can be
/// marked without reinterpreting the stored coordinates.
pub(crate) fn index_geographic_frame(
    space: &Space,
    domain: TopologyDomain,
) -> Result<Option<crate::geographic::GeographicFrame>> {
    match domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => Ok(Some(frame)),
        TopologyDomain::Cartesian => {
            if space.model() != GeometryModel::Planar {
                return Ok(None);
            }
            let Some(crs) = space.crs_str() else {
                return Ok(None);
            };
            Ok(crs::info(crs)?.geographic_frame())
        },
    }
}

/// Whether an index row's stored envelope can omit a physical geodesic match.
///
/// Planar geographic rows keep literal longitude bounds. On CRS84, physical
/// distance identifies periodic aliases; seam-crossing, pole-reaching, and
/// areal shapes also need their geographic support rather than raw envelopes.
/// Chart and Spherical point rows outside the admitted coordinate domain fail
/// open so exact refinement reports their coordinate error.
pub(crate) fn geodesic_pruning_requires_full_scan(
    shape: Option<&Shape>,
    bounds: Option<Bounds>,
    domain: TopologyDomain,
    geographic_frame: Option<crate::geographic::GeographicFrame>,
) -> bool {
    let Some(frame) = geographic_frame else {
        return false;
    };
    if frame != crate::geographic::GeographicFrame::crs84() {
        return false;
    }
    match domain {
        TopologyDomain::Cartesian => shape.zip(bounds).is_some_and(|(shape, bounds)| {
            !crate::geometry::raw_coordinate_bounds_are_sound_in_frame(Some(shape), bounds, frame)
        }),
        TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => matches!(
            shape,
            Some(Shape::Point(point))
                if !((-frame.longitude().half_period()..=frame.longitude().half_period())
                    .contains(&point.x))
                    || !((-frame.pole()..=frame.pole()).contains(&point.y))
        ),
    }
}

/// A Planar geographic query whose raw bounds cannot represent its support
/// cannot use that cover as a physical-distance lower bound.
pub(crate) fn planar_geographic_query_requires_full_scan(
    space: &Space,
    shape: &Shape,
    bounds: Bounds,
    frame: crate::geographic::GeographicFrame,
) -> bool {
    space.model() == GeometryModel::Planar
        && frame == crate::geographic::GeographicFrame::crs84()
        && !crate::geometry::raw_coordinate_bounds_are_sound_in_frame(Some(shape), bounds, frame)
}

pub(crate) const fn shape_pruner_point(shape: &Shape) -> Option<Point> {
    match shape {
        Shape::Point(point) => Some(*point),
        Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => None,
    }
}
