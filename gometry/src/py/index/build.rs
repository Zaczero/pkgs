//! Lossless index admission and bulk-tree construction.
//!
//! Stored values share exact Space identity. Declared empty columns bind that
//! context without acquiring coordinate products; envelope admission precedes
//! installation of persistent prepared plans.

use std::collections::BTreeMap;

use super::live_handles::LiveHandles;
use crate::error::Result;
use crate::geometry::{GeometryErrorKind, TopologyDomain, storage};
use crate::py::functions::bulk_rows::consume_geometry_rows;
use crate::py::index::{
    Bound, BoxedRows, GeometryArrayStorage, IndexEntry, IndexRows, PackedRowAddressing,
    PackedStore, PyAny, PyAnyMethods as _, PyGeometry, PyGeometryArray, PyResult, PySpatialIndex,
    Python, ShapeData, Space, StaticStrForest, StaticStrTree, bounds_envelope,
    checked_index_handle_end, cover_count_exceptions, exact_geometry,
    geodesic_pruning_requires_full_scan, index_bounds, index_envelopes, index_geographic_frame,
};
use crate::py::space::declared_space;
use crate::py::support::{FeaturePolicy, GeometryRow, geometry_source};

pub(crate) fn spatial_index(
    items: Vec<PyGeometry>,
    declared: Option<Space>,
) -> Result<PySpatialIndex> {
    let metadata = bind_index_space(declared, index_metadata(&items)?)?;
    let scan = scan_spatial_index_rows(items.iter().map(Some), metadata.as_ref())?;
    finish_spatial_index(items.into_iter().map(Some), scan, metadata)
}

struct IndexScan {
    total_rows: usize,
    entries: Vec<IndexEntry>,
    live_handles: LiveHandles,
    non_prunable_live: usize,
}

/// Build over sparse input rows. ``None`` rows consume an input handle without
/// entering the live-handle directory, so later rows retain their original ids.
fn spatial_index_rows(
    items: Vec<Option<PyGeometry>>,
    metadata: Option<Space>,
) -> Result<PySpatialIndex> {
    let scan = scan_spatial_index_rows(items.iter().map(Option::as_ref), metadata.as_ref())?;
    finish_spatial_index(items.into_iter(), scan, metadata)
}

fn scan_spatial_index_rows<'a>(
    items: impl ExactSizeIterator<Item = Option<&'a PyGeometry>>,
    metadata: Option<&Space>,
) -> Result<IndexScan> {
    let total_rows = checked_index_handle_end(0, items.len())?;
    // Binding empty input is metadata-only. Resolve the coordinate products
    // only when a row actually contributes an envelope, then retain them.
    let domain = std::cell::OnceCell::new();
    let geographic_frame = std::cell::OnceCell::new();
    let mut entries = Vec::new();
    let mut live_handles = LiveHandles::default();
    let mut non_prunable_live = 0_usize;
    for (idx, item) in items.enumerate() {
        let Some(item) = item else {
            continue;
        };
        let coordinate_bounds = item.shape.bounds();
        if coordinate_bounds.is_none() && item.shape.shape().is_empty() {
            continue;
        }
        let domain = *domain.get_or_try_init(|| {
            metadata
                .map(crate::geometry::topology_domain)
                .transpose()
                .map(|domain| domain.unwrap_or(TopologyDomain::Cartesian))
        })?;
        let geographic_frame = *geographic_frame.get_or_try_init(|| {
            metadata.map_or(Ok(None), |space| index_geographic_frame(space, domain))
        })?;
        let Some(bounds) = index_bounds(item.shape.shape(), coordinate_bounds, domain)? else {
            continue;
        };
        let cover = index_envelopes(item.shape.shape(), bounds, domain)?;
        for &envelope in cover.entries() {
            entries.push(IndexEntry { idx, envelope });
        }
        live_handles.insert(idx);
        non_prunable_live =
            non_prunable_live.wrapping_add(usize::from(geodesic_pruning_requires_full_scan(
                Some(item.shape.shape()),
                coordinate_bounds,
                domain,
                geographic_frame,
            )));
    }
    Ok(IndexScan {
        total_rows,
        entries,
        live_handles,
        non_prunable_live,
    })
}

fn finish_spatial_index(
    rows: impl ExactSizeIterator<Item = Option<PyGeometry>>,
    scan: IndexScan,
    metadata: Option<Space>,
) -> Result<PySpatialIndex> {
    // Skipped empty rows consume handles, so the initial tree boundary remains
    // the complete input length even though the directory contains only live rows.
    let total_rows = scan.total_rows;
    let cover_counts = cover_count_exceptions(&scan.entries);
    let bulk = StaticStrTree::build(scan.entries, total_rows)?;
    let boxed = BoxedRows::from_admitted(rows, &scan.live_handles);
    Ok(PySpatialIndex {
        rows: IndexRows {
            packed: BTreeMap::new(),
            boxed,
            next_handle: total_rows,
            live_handles: scan.live_handles,
        },
        bulk,
        bulk_dead_entries: 0,
        cover_counts,
        overflow: StaticStrForest::new(),
        mutation_gen: 0,
        metadata,
        non_prunable_live: scan.non_prunable_live,
    })
}

/// Build packed entries directly from the retained array owner. Empty and
/// missing rows consume their logical handles without becoming live.
pub(super) fn packed_index_payload(
    array: &PyGeometryArray,
) -> Result<(Vec<IndexEntry>, LiveHandles, usize, PackedRowAddressing)> {
    let present_count = array
        .missing()
        .map_or(array.len(), storage::ValidityMask::present_count);
    let mut entries = Vec::with_capacity(present_count);
    let mut live_handles = LiveHandles::default();
    let mut non_prunable_live = 0_usize;
    let domain = std::cell::OnceCell::new();
    let geographic_frame = std::cell::OnceCell::new();
    let mut present_ordinals = (array.missing().is_some()
        && matches!(
            array.storage(),
            GeometryArrayStorage::Packed(storage::PackedStorage::Points { .. })
        ))
    .then(|| Vec::with_capacity(present_count));
    let element_bounds = (!matches!(
        array.storage(),
        GeometryArrayStorage::Packed(storage::PackedStorage::Points { .. })
    ))
    .then(|| array.element_bounds())
    .flatten();
    let rows = array.row_operation();
    for logical_row in rows.rows_with_missing(|| ()) {
        let crate::array::ArrayRow::Present(row) = logical_row else {
            continue;
        };
        let logical = row.logical();
        if let Some(handles) = &mut present_ordinals {
            // A present empty point occupies a physical ordinal but no live index row.
            handles.push(logical);
        }
        let shape_row = row.row();
        let bounds = element_bounds
            .as_ref()
            .and_then(|bounds| bounds.get(logical).copied().flatten())
            .or_else(|| shape_row.quick_bounds());
        if bounds.is_none() && shape_row.is_empty() {
            continue;
        }
        let domain = *domain.get_or_try_init(|| crate::geometry::topology_domain(&array.frame))?;
        let geographic_frame =
            *geographic_frame.get_or_try_init(|| index_geographic_frame(&array.frame, domain))?;
        let bounds = match (domain, bounds) {
            (TopologyDomain::Spherical(_), cached) => {
                shape_row.with_shape(|shape| index_bounds(shape, cached, domain))??
            },
            (_, Some(bounds)) => Some(bounds),
            (_, None) => shape_row.with_shape(|shape| index_bounds(shape, None, domain))??,
        };
        let Some(bounds) = bounds else {
            continue;
        };
        let row_non_prunable = match domain {
            TopologyDomain::Cartesian => {
                entries.push(IndexEntry {
                    idx: logical,
                    envelope: bounds_envelope(bounds),
                });
                geographic_frame == Some(crate::geographic::GeographicFrame::crs84())
                    && shape_row.with_shape(|shape| {
                        geodesic_pruning_requires_full_scan(
                            Some(shape),
                            Some(bounds),
                            domain,
                            geographic_frame,
                        )
                    })?
            },
            TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => {
                let mut non_prunable = false;
                shape_row.try_with_shape(|shape| {
                    let cover = index_envelopes(shape, bounds, domain)?;
                    entries.extend(cover.entries().iter().map(|&envelope| IndexEntry {
                        idx: logical,
                        envelope,
                    }));
                    non_prunable = geodesic_pruning_requires_full_scan(
                        Some(shape),
                        Some(bounds),
                        domain,
                        geographic_frame,
                    );
                    Ok::<_, crate::error::Error>(())
                })?;
                non_prunable
            },
        };
        live_handles.insert(logical);
        non_prunable_live = non_prunable_live.wrapping_add(usize::from(row_non_prunable));
    }
    let addressing = present_ordinals.map_or(PackedRowAddressing::Logical, |handles| {
        debug_assert_eq!(handles.len(), present_count);
        debug_assert_eq!(handles.len(), array.storage().len());
        PackedRowAddressing::PresentOrdinals(std::sync::Arc::from(handles))
    });
    Ok((entries, live_handles, non_prunable_live, addressing))
}

pub(crate) fn packed_spatial_index(array: &PyGeometryArray) -> Result<Option<PySpatialIndex>> {
    if !matches!(array.storage(), GeometryArrayStorage::Packed(_)) {
        return Ok(None);
    }
    let total_rows = checked_index_handle_end(0, array.len())?;
    let metadata = Some(array.frame.clone());
    let (entries, live_handles, non_prunable_live, addressing) = packed_index_payload(array)?;
    let cover_counts = cover_count_exceptions(&entries);
    Ok(Some(PySpatialIndex {
        rows: IndexRows {
            packed: if live_handles.is_empty() {
                BTreeMap::new()
            } else {
                std::iter::once((0, PackedStore {
                    end: total_rows,
                    live: live_handles.len(),
                    source: array.clone(),
                    addressing,
                }))
                .collect()
            },
            boxed: BoxedRows::default(),
            next_handle: total_rows,
            live_handles,
        },
        bulk: StaticStrTree::build(entries, total_rows)?,
        bulk_dead_entries: 0,
        cover_counts,
        overflow: StaticStrForest::new(),
        mutation_gen: 0,
        metadata,
        non_prunable_live,
    }))
}

/// Build a spatial index from any geometry source. Packed arrays retain their
/// immutable columns and use logical row handles for the bulk tree.
pub(crate) fn build_spatial_index(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    selected: Option<&Space>,
) -> PyResult<PySpatialIndex> {
    if let Some(geometry) = exact_geometry(values) {
        let declared = selected.cloned();
        return Ok(py.detach(|| spatial_index(vec![geometry.clone()], declared))?);
    }
    let source = geometry_source(values)?;
    let values = source.as_ref().unwrap_or(values);
    if let Some(array) = crate::exact_geometry_array(values) {
        bind_index_space(selected.cloned(), Some(array.frame.clone()))?;
        return Ok(py.detach(|| spatial_index_array(array))?);
    }

    let declared = bind_index_space(selected.cloned(), declared_space(values).cloned())?;
    let iter = values.try_iter()?;
    let capacity = crate::optional_len(values)?.unwrap_or_default();
    let (rows, metadata) = consume_geometry_rows(
        py,
        iter,
        crate::is_concrete_batch(values)?.then_some(capacity),
        FeaturePolicy::Project,
        declared.as_ref(),
        (Vec::with_capacity(capacity), declared.clone()),
        |(rows, metadata), _, geometry: GeometryRow| {
            let frame = match &geometry {
                GeometryRow::Present(item) => Some(&item.frame),
                GeometryRow::Missing(frame) => frame.as_ref(),
            };
            if let Some(frame) = frame {
                if let Some(space) = metadata {
                    space.check_stored_identity(frame, "spatial index")?;
                } else {
                    *metadata = Some(frame.clone());
                }
            }
            rows.push(match geometry {
                GeometryRow::Present(item) => Some(item),
                GeometryRow::Missing(_) => None,
            });
            Ok(())
        },
    )?;
    Ok(py.detach(move || spatial_index_rows(rows, metadata))?)
}

fn spatial_index_array(array: &PyGeometryArray) -> Result<PySpatialIndex> {
    if let Some(index) = packed_spatial_index(array)? {
        return Ok(index);
    }
    let rows = array
        .row_operation()
        .rows_with_missing(|| ())
        .map(|logical_row| match logical_row {
            crate::array::ArrayRow::Missing { .. } => Ok(None),
            crate::array::ArrayRow::Present(row) => Ok(Some(PyGeometry::with_row_products(
                std::sync::Arc::new(ShapeData::new(row.row().to_shape()?)),
                array.frame.clone(),
                array.row_products.clone(),
                row.logical(),
            ))),
        })
        .collect::<Result<Vec<_>>>()?;
    // The source column declares its interpretation independently of liveness.
    let metadata = Some(array.frame.clone());
    spatial_index_rows(rows, metadata)
}

pub(crate) fn restore_spatial_index(
    values: &PyGeometryArray,
    handles: &[usize],
    next_handle: usize,
    has_metadata: bool,
) -> Result<PySpatialIndex> {
    let total_rows = checked_index_handle_end(0, next_handle)?;
    if handles.len() != values.len() {
        return Err(GeometryErrorKind::message(
            "spatial index pickle handle count does not match value count",
        ));
    }
    if values.has_missing() {
        return Err(GeometryErrorKind::message(
            "spatial index pickle values must not contain missing geometries",
        ));
    }
    if handles.iter().any(|&handle| handle >= total_rows) {
        return Err(GeometryErrorKind::message(
            "spatial index pickle handle must be less than next_handle",
        ));
    }
    if handles
        .array_windows::<2>()
        .any(|[left, right]| left >= right)
    {
        return Err(GeometryErrorKind::message(
            "spatial index pickle handles must be strictly increasing",
        ));
    }

    let metadata = (has_metadata || !handles.is_empty()).then(|| values.frame.clone());
    if matches!(values.storage(), GeometryArrayStorage::Packed(_)) {
        let (mut entries, live, non_prunable_live, _) = packed_index_payload(values)?;
        if live.len() != handles.len() {
            return Err(GeometryErrorKind::message(
                "spatial index pickle payload marks an empty geometry as live",
            ));
        }
        for entry in &mut entries {
            // Packed entries name logical rows of the same restored payload.
            entry.idx = handles.get(entry.idx).copied().ok_or_else(|| {
                GeometryErrorKind::message("spatial index pickle entry has no restored handle")
            })?;
        }
        let cover_counts = cover_count_exceptions(&entries);
        let packed = if let (Some(&start), Some(&last)) = (handles.first(), handles.last()) {
            std::iter::once((start, PackedStore {
                // Restored handles are strictly less than `total_rows`.
                end: last.wrapping_add(1),
                live: handles.len(),
                source: values.clone(),
                addressing: PackedRowAddressing::Handles(std::sync::Arc::from(handles)),
            }))
            .collect()
        } else {
            BTreeMap::new()
        };
        return Ok(PySpatialIndex {
            rows: IndexRows {
                packed,
                boxed: BoxedRows::default(),
                next_handle: total_rows,
                live_handles: LiveHandles::from_sorted(handles.iter().copied()),
            },
            bulk: StaticStrTree::build(entries, total_rows)?,
            bulk_dead_entries: 0,
            cover_counts,
            overflow: StaticStrForest::new(),
            mutation_gen: 0,
            metadata,
            non_prunable_live,
        });
    }
    let domain = metadata
        .as_ref()
        .map(crate::geometry::topology_domain)
        .transpose()?
        .unwrap_or(TopologyDomain::Cartesian);
    let geographic_frame = if handles.is_empty() {
        None
    } else {
        metadata
            .as_ref()
            .map(|space| index_geographic_frame(space, domain))
            .transpose()?
            .flatten()
    };
    let mut entries = Vec::with_capacity(values.len());
    let mut rows = Vec::with_capacity(values.len());
    let mut non_prunable_live = 0_usize;
    let mut row_operation = values.row_operation();
    for (logical, &handle) in handles.iter().enumerate() {
        let row = row_operation.present_row_at(logical).ok_or_else(|| {
            GeometryErrorKind::message("spatial index pickle values must be present")
        })?;
        let plan = std::sync::Arc::new(crate::PreparedPlan::new(ShapeData::new(
            row.row().with_shape(std::clone::Clone::clone)?,
        )));
        let geometry = PyGeometry::from_prepared_plan(&plan, values.frame.clone());
        let Some(bounds) = index_bounds(geometry.shape.shape(), geometry.shape.bounds(), domain)?
        else {
            return Err(GeometryErrorKind::message(format!(
                "spatial index pickle payload marks empty handle {handle} as live"
            )));
        };
        let cover = index_envelopes(geometry.shape.shape(), bounds, domain)?;
        for &envelope in cover.entries() {
            entries.push(IndexEntry {
                idx: handle,
                envelope,
            });
        }
        non_prunable_live =
            non_prunable_live.wrapping_add(usize::from(geodesic_pruning_requires_full_scan(
                Some(geometry.shape.shape()),
                geometry.shape.bounds(),
                domain,
                geographic_frame,
            )));
        rows.push(geometry);
    }

    let live_handles = LiveHandles::from_sorted(handles.iter().copied());
    let boxed = BoxedRows::from_pairs(handles, rows, total_rows);
    let cover_counts = cover_count_exceptions(&entries);
    Ok(PySpatialIndex {
        rows: IndexRows {
            packed: BTreeMap::new(),
            boxed,
            next_handle: total_rows,
            live_handles,
        },
        bulk: StaticStrTree::build(entries, total_rows)?,
        bulk_dead_entries: 0,
        cover_counts,
        overflow: StaticStrForest::new(),
        mutation_gen: 0,
        metadata,
        non_prunable_live,
    })
}

/// Exact retained Space of every stored item, or no binding for anonymous
/// empty input. Computational equivalence cannot preserve lossless readback.
pub(crate) fn index_metadata(items: &[PyGeometry]) -> Result<Option<Space>> {
    let Some(first) = items.first() else {
        return Ok(None);
    };
    for item in items.iter().skip(1) {
        first
            .frame
            .check_stored_identity(&item.frame, "spatial index")?;
    }
    Ok(Some(first.frame.clone()))
}

/// Bind explicit/source-declared context without relabelling stored values.
fn bind_index_space(selected: Option<Space>, inferred: Option<Space>) -> Result<Option<Space>> {
    match (selected, inferred) {
        (Some(selected), Some(inferred)) => {
            selected.check_stored_identity(&inferred, "spatial index")?;
            Ok(Some(selected))
        },
        (Some(space), None) | (None, Some(space)) => Ok(Some(space)),
        (None, None) => Ok(None),
    }
}

#[cfg(test)]
mod ownership_tests {
    use std::sync::Arc;

    use rstar::AABB;

    use super::*;
    use crate::HeapSize;
    use crate::crs::frame;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::storage::areal::PolygonRegions;
    use crate::geometry::{
        Bounds, CoordSeq, CsrOffsetColumn, LineSeq, Point, PolygonLevel, RingLevel, Shape,
        SharedSlice,
    };

    fn points() -> PyGeometryArray {
        PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![0.0, 10.0], vec![0.0, 10.0], None, None).unwrap(),
            Space::default(),
        )
        .unwrap()
    }

    fn long_lines() -> PyGeometryArray {
        PyGeometryArray::packed_lines(
            CoordSeq::try_from_vecs((0..34).map(f64::from).collect(), vec![0.0; 34], None, None)
                .unwrap(),
            CsrOffsetColumn::try_new(vec![0, 34], 34).unwrap(),
            Space::default(),
        )
        .unwrap()
    }

    fn polygons() -> PyGeometryArray {
        PyGeometryArray::packed_polygons(
            CoordSeq::try_from_vecs(
                vec![0.0, 1.0, 1.0, 0.0, 0.0],
                vec![0.0, 0.0, 1.0, 1.0, 0.0],
                None,
                None,
            )
            .unwrap(),
            CsrOffsetColumn::<RingLevel>::try_new(vec![0, 5], 5).unwrap(),
            CsrOffsetColumn::<PolygonLevel>::try_new(vec![0, 1], 1).unwrap(),
            PolygonRegions::Planar,
            Space::default(),
        )
        .unwrap()
    }

    fn compact_points(missing: Vec<bool>) -> PyGeometryArray {
        let present = missing.iter().filter(|&&missing| !missing).count();
        let source = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(
                (0..present).map(|row| row as f64 * 10.0).collect(),
                vec![0.0; present],
                None,
                None,
            )
            .unwrap(),
            Space::default(),
        )
        .unwrap();
        let missing = storage::ValidityMask::from_vec(missing.len(), missing)
            .expect("fixture contains a missing row");
        PyGeometryArray::scatter_present_rows(&source, missing).unwrap()
    }

    fn sparse_nullable_points(logical_len: usize) -> PyGeometryArray {
        let present_handles = [
            7_usize,
            63,
            logical_len
                .checked_sub(1)
                .expect("sparse test points require nonempty logical rows"),
        ];
        let mut bitmap = vec![0_u8; logical_len.div_ceil(8)];
        for handle in present_handles {
            *bitmap
                .get_mut(handle / 8)
                .expect("present handle belongs to the sparse point mask") |= 1 << (handle % 8);
        }
        let mask =
            storage::ValidityMask::from_bitmap(SharedSlice::from_vec(bitmap), 0, logical_len)
                .expect("sparse point fixture includes missing rows");
        let source = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![10.0, 20.0, 30.0], vec![1.0, 2.0, 3.0], None, None)
                .unwrap(),
            Space::default(),
        )
        .unwrap();
        PyGeometryArray::scatter_present_rows(&source, mask).unwrap()
    }

    fn compact_lines() -> PyGeometryArray {
        let source = PyGeometryArray::packed_lines(
            CoordSeq::try_from_vecs(vec![0.0, 1.0, 10.0, 11.0], vec![0.0; 4], None, None).unwrap(),
            CsrOffsetColumn::try_new(vec![0, 2, 4], 4).unwrap(),
            Space::default(),
        )
        .unwrap();
        let missing = storage::ValidityMask::from_vec(3, vec![false, true, false])
            .expect("fixture contains a missing row");
        PyGeometryArray::scatter_present_rows(&source, missing).unwrap()
    }

    #[test]
    fn empty_and_missing_columns_keep_their_binding_and_handle_domain() {
        let space = Space::planar(frame::Frame::Crs("EPSG:3857".into()));
        let packed_empty = points()
            .gather_logical_rows(&[])
            .unwrap()
            .retag_frame(space.clone());
        let packed_missing = compact_points(vec![true, true]).retag_frame(space.clone());
        let mixed_empty = PyGeometryArray::mixed_shapes(Vec::new(), space.clone()).unwrap();
        let mask = storage::ValidityMask::from_vec(2, vec![true, true]).unwrap();
        let mixed_missing = PyGeometryArray::mixed_shapes(
            vec![Shape::empty_point(), Shape::empty_point()],
            space.clone(),
        )
        .unwrap()
        .with_missing_mask(Some(mask))
        .unwrap();
        for source in [packed_empty, packed_missing, mixed_empty, mixed_missing] {
            let mut index = spatial_index_array(&source).unwrap();
            assert_eq!(index.metadata.as_ref(), Some(&space));
            assert!(index.rows.live_handles.is_empty());
            assert_eq!(index.rows.next_handle, source.len());
            let rejected =
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(2.0, 3.0)), Space::default());
            index.insert_one(&rejected).unwrap_err();
            assert_eq!(index.rows.next_handle, source.len());
            assert_eq!(index.metadata.as_ref(), Some(&space));
            let accepted =
                PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(2.0, 3.0)), space.clone());
            let handle = index.insert_one(&accepted).unwrap();
            assert_eq!(handle, source.len());
            assert!(index.remove_handle(handle).unwrap());
            assert_eq!(index.metadata.as_ref(), Some(&space));
            assert_eq!(index.rows.next_handle, source.len().wrapping_add(1));
        }
    }

    #[test]
    fn explicit_empty_binding_is_distinct_from_an_unbound_index() {
        let anonymous = spatial_index(Vec::new(), None).unwrap();
        let declared = spatial_index(Vec::new(), Some(Space::default())).unwrap();
        assert!(anonymous.metadata.is_none());
        assert_eq!(declared.metadata.as_ref(), Some(&Space::default()));
        assert_eq!(anonymous.rows.next_handle, 0);
        assert_eq!(declared.rows.next_handle, 0);
    }

    #[test]
    fn coordinate_free_full_stays_live_across_index_owners() {
        let space =
            Space::new(frame::Frame::Crs("EPSG:4326".into()), GeometryModel::Chart).unwrap();
        let shape = Shape::Polygon(crate::geometry::Polygon::full());
        assert!(shape.bounds().is_none());
        assert!(!shape.is_empty());
        let full = PyGeometry::with_frame(shape.clone(), space.clone());
        let packed = PyGeometryArray::from_shapes(vec![shape.clone()], space.clone()).unwrap();
        let mixed = PyGeometryArray::mixed_shapes(vec![shape], space.clone()).unwrap();
        let query =
            PyGeometry::with_frame(Shape::Point(Point::new_raw_xy(100.0, 40.0)), space.clone());
        let indexes = [
            spatial_index(vec![full.clone()], None).unwrap(),
            spatial_index_array(&packed).unwrap(),
            spatial_index_array(&mixed).unwrap(),
            restore_spatial_index(&packed, &[0], 7, true).unwrap(),
        ];
        for mut index in indexes {
            assert_eq!(index.metadata.as_ref(), Some(&space));
            assert_eq!(index.rows.live_handles.iter().collect::<Vec<_>>(), [0]);
            let default_metric = crate::crs::MetricSelection::Default;
            assert_eq!(
                index
                    .candidate_ids_sorted(&query, None, default_metric, None)
                    .unwrap(),
                [0]
            );
            assert_eq!(
                index
                    .candidate_ids_sorted(&full, None, default_metric, None)
                    .unwrap(),
                [0]
            );
            assert!(
                index
                    .geometry_at_handle(0)
                    .unwrap()
                    .shape
                    .bounds()
                    .is_none()
            );

            let next = index.rows.next_handle;
            assert_eq!(index.insert_one(&full).unwrap(), next);
            assert_eq!(
                index
                    .candidate_ids_sorted(&query, None, default_metric, None)
                    .unwrap(),
                [0, next]
            );
            assert_eq!(index.insert_items(vec![full.clone()]).unwrap(), [next + 1]);
            assert_eq!(index.insert_array(&packed).unwrap(), [next + 2]);
            assert_eq!(
                index
                    .candidate_ids_sorted(&query, None, default_metric, None)
                    .unwrap(),
                [0, next, next + 1, next + 2]
            );
            assert_eq!(
                index
                    .candidate_ids_sorted(&full, None, default_metric, None)
                    .unwrap(),
                [0, next, next + 1, next + 2]
            );
        }
    }

    #[test]
    fn packed_sources_are_indexed_without_build_time_boxes() {
        let point_index = packed_spatial_index(&points()).unwrap().unwrap();
        assert_eq!(point_index.rows.packed.len(), 1);
        assert!(point_index.rows.boxed.is_empty());
        let (point_bounds, point_allocations) = crate::test_support::allocation_count(|| {
            point_index
                .rows
                .operation()
                .row(0)
                .expect("packed point")
                .quick_bounds()
        });
        assert_eq!(point_allocations, 0);
        assert!(point_bounds.is_some());

        let line_index = packed_spatial_index(&long_lines()).unwrap().unwrap();
        assert_eq!(line_index.rows.packed.len(), 1);
        assert!(line_index.rows.boxed.is_empty());
        let (_, line_allocations) = crate::test_support::allocation_count(|| {
            line_index
                .rows
                .operation()
                .row(0)
                .expect("packed line")
                .quick_bounds()
        });
        assert_eq!(line_allocations, 0);

        let polygon_index = packed_spatial_index(&polygons()).unwrap().unwrap();
        assert_eq!(polygon_index.rows.packed.len(), 1);
        assert!(polygon_index.rows.boxed.is_empty());
        let (_, polygon_allocations) = crate::test_support::allocation_count(|| {
            polygon_index
                .rows
                .operation()
                .row(0)
                .expect("packed polygon")
                .quick_bounds()
        });
        assert_eq!(polygon_allocations, 0);

        let source = points();
        let mut index = packed_spatial_index(&source).unwrap().unwrap();
        let inserted = index.rows.packed[&0].source.clone();
        let handles = index.insert_array(&inserted).unwrap();
        assert_eq!(handles, [2, 3]);
        assert!(index.rows.boxed.is_empty());
        assert_eq!(index.rows.packed.len(), 2);
    }

    #[test]
    fn packed_batches_release_independently_without_reusing_handles() {
        let first = points();
        let second = points();
        let first_owner = first.row_products.owner_weak();
        let second_owner = second.row_products.owner_weak();
        let coordinates = |array: &PyGeometryArray| match array.storage() {
            GeometryArrayStorage::Packed(storage::PackedStorage::Points { coords, .. }) => {
                Arc::downgrade(coords)
            },
            GeometryArrayStorage::Mixed(_) | GeometryArrayStorage::Packed(_) => {
                panic!("fixture has packed points")
            },
        };
        let first_coordinates = coordinates(&first);
        let second_coordinates = coordinates(&second);
        let mut index = packed_spatial_index(&first).unwrap().unwrap();
        assert_eq!(index.insert_array(&second).unwrap(), [2, 3]);
        let scalar = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(25.0, 30.0))),
            Space::default(),
        );
        assert_eq!(index.insert_one(&scalar).unwrap(), 4);
        assert_eq!(index.insert_array(&second).unwrap(), [5, 6]);
        drop(first);
        drop(second);
        assert!(index.remove_handle(0).unwrap());
        assert!(first_owner.upgrade().is_some());
        assert!(index.remove_handle(1).unwrap());
        assert!(first_owner.upgrade().is_none());
        assert!(first_coordinates.upgrade().is_none());
        assert!(index.remove_handle(2).unwrap());
        assert!(index.remove_handle(3).unwrap());
        assert!(second_owner.upgrade().is_some());
        assert_eq!(
            index.geometry_at_handle(4).unwrap().shape.shape(),
            scalar.shape.shape()
        );
        assert!(index.remove_handle(5).unwrap());
        assert!(index.remove_handle(6).unwrap());
        assert!(second_owner.upgrade().is_none());
        assert!(second_coordinates.upgrade().is_none());
        assert_eq!(index.insert_one(&scalar).unwrap(), 7);
        assert_eq!(index.live_handles_sorted(), [4, 7]);
    }

    #[test]
    fn packed_restore_preserves_sparse_handles_and_retirement() {
        let source = points();
        let owner = source.row_products.owner_weak();
        let mut index = restore_spatial_index(&source, &[2, 9], 12, true).unwrap();
        assert_eq!(index.rows.packed.len(), 1);
        assert_eq!(index.live_handles_sorted(), [2, 9]);
        assert_eq!(
            index.geometry_at_handle(9).unwrap().shape.shape(),
            &Shape::Point(Point::new_raw_xy(10.0, 10.0))
        );
        drop(source);
        assert!(index.remove_handle(2).unwrap());
        assert!(owner.upgrade().is_some());
        assert!(index.remove_handle(9).unwrap());
        assert!(owner.upgrade().is_none());
        let point = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(1.0, 1.0))),
            Space::default(),
        );
        assert_eq!(index.insert_one(&point).unwrap(), 12);
    }

    #[test]
    fn packed_line_pickle_rows_share_the_selected_source() {
        let source = long_lines();
        let index = packed_spatial_index(&source).unwrap().unwrap();
        let (rows, handles) = index.rows.pickle_live_rows(Space::default()).unwrap();
        assert_eq!(handles, [0]);
        let coords = |array: &PyGeometryArray| match array.storage() {
            GeometryArrayStorage::Packed(storage::PackedStorage::Lines { coords, .. }) => {
                Arc::clone(coords)
            },
            GeometryArrayStorage::Mixed(_) | GeometryArrayStorage::Packed(_) => {
                panic!("expected packed lines")
            },
        };
        assert!(Arc::ptr_eq(&coords(&source), &coords(&rows)));
        let restored = restore_spatial_index(&rows, &handles, 1, true).unwrap();
        assert_eq!(restored.rows.packed.len(), 1);
        assert_eq!(
            restored.geometry_at_handle(0).unwrap().shape.shape(),
            source.geometry_at(0).unwrap().shape.shape()
        );
    }

    #[test]
    fn compact_point_index_heap_excludes_missing_handle_span() {
        let small_source = sparse_nullable_points(1_000);
        let large_source = sparse_nullable_points(0x0002_0000);
        let small = packed_spatial_index(&small_source).unwrap().unwrap();
        let large = packed_spatial_index(&large_source).unwrap().unwrap();
        let small_delta = HeapSize::heap_bytes(&small)
            .checked_sub(HeapSize::heap_bytes(&small_source))
            .expect("index includes its retained source");
        let large_delta = HeapSize::heap_bytes(&large)
            .checked_sub(HeapSize::heap_bytes(&large_source))
            .expect("index includes its retained source");
        assert_eq!(small_delta, large_delta);
    }

    #[test]
    fn dense_boxed_rows_keep_vector_lookup_and_release_removed_copies() {
        let first = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(-3.0, 2.0))),
            Space::default(),
        );
        let first_shape = Arc::downgrade(&first.shape);
        let second = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(1.0, 2.0))),
            Space::default(),
        );
        let second_shape = Arc::downgrade(&second.shape);
        let rows = [first, second]
            .into_iter()
            .chain((2..8).map(|row| {
                PyGeometry::with_frame(
                    ShapeData::new(Shape::Point(Point::new_raw_xy(f64::from(row), 2.0))),
                    Space::default(),
                )
            }))
            .collect();
        let mut index = spatial_index(rows, None).expect("dense boxed index");
        assert!(matches!(&index.rows.boxed, BoxedRows::Dense { .. }));

        let (bounds, allocations) = crate::test_support::allocation_count(|| {
            index
                .rows
                .operation()
                .row(7)
                .expect("dense boxed row")
                .quick_bounds()
        });
        assert_eq!(allocations, 0);
        assert!(bounds.is_some());

        let mut copy = index.clone();
        let (_, first_remove_allocations) =
            crate::test_support::allocation_count(|| index.remove_handle(0).unwrap());
        assert!(first_remove_allocations > 0);
        assert!(matches!(&index.rows.boxed, BoxedRows::Sparse(_)));
        assert!(first_shape.upgrade().is_some());
        assert_eq!(index.rows.boxed.len(), 7);
        assert_eq!(copy.rows.boxed.len(), 8);
        assert!(copy.remove_handle(0).unwrap());
        assert!(first_shape.upgrade().is_none());
        drop(copy);
        assert!(index.remove_handle(1).unwrap());
        assert!(second_shape.upgrade().is_none());
    }

    #[test]
    fn nullable_packed_points_keep_logical_handles_without_row_publication() {
        let source = compact_points(vec![true, false, true, false]);
        let before = source.row_products.initialized_counts();
        storage::reset_shape_iter_materializations();
        let index = packed_spatial_index(&source).unwrap().unwrap();

        assert_eq!(index.rows.live_handles.iter().collect::<Vec<_>>(), [1, 3]);
        assert_eq!(index.live_handles_sorted(), [1, 3]);
        assert_eq!(index.rows.packed.len(), 1);
        assert!(index.rows.boxed.is_empty());
        let directory = match &index.rows.packed[&0].addressing {
            PackedRowAddressing::PresentOrdinals(handles) => Arc::clone(handles),
            PackedRowAddressing::Logical | PackedRowAddressing::Handles(_) => {
                panic!("compact nullable points need ordinals")
            },
        };
        let copy = index.clone();
        let copy_directory = match &copy.rows.packed[&0].addressing {
            PackedRowAddressing::PresentOrdinals(handles) => Arc::clone(handles),
            PackedRowAddressing::Logical | PackedRowAddressing::Handles(_) => {
                panic!("compact nullable point copy needs ordinals")
            },
        };
        assert!(Arc::ptr_eq(&directory, &copy_directory));
        assert_eq!(&*directory, [1, 3]);
        assert_eq!(source.row_products.initialized_counts(), before);
        assert_eq!(storage::shape_iter_materializations(), 0);

        let mut rows = index.rows.operation();
        let mut point = |handle| match rows.row(handle).unwrap() {
            storage::ShapeRow::Point(point) => point,
            storage::ShapeRow::Handle(_)
            | storage::ShapeRow::Shape(_)
            | storage::ShapeRow::Packed(_) => {
                panic!("compact point index resolved a non-point row")
            },
        };
        assert_eq!(point(1), Point::new_raw_xy(0.0, 0.0));
        assert_eq!(point(3), Point::new_raw_xy(10.0, 0.0));

        let mut hits = Vec::new();
        index.collect_intersecting(&AABB::from_point([0.0, 0.0]), &mut hits);
        assert_eq!(hits, [1]);
    }

    #[test]
    fn compact_point_addressing_keeps_present_empty_ordinals() {
        let present = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![f64::NAN, 30.0], vec![f64::NAN, 40.0], None, None)
                .unwrap(),
            Space::default(),
        )
        .unwrap();
        let source = PyGeometryArray::scatter_present_rows(
            &present,
            storage::ValidityMask::from_vec(3, vec![false, true, false]).unwrap(),
        )
        .unwrap();
        assert_eq!(source.storage().len(), 2);
        assert_eq!(source.missing().unwrap().present_count(), 2);

        let index = packed_spatial_index(&source).unwrap().unwrap();
        let handles = match &index.rows.packed[&0].addressing {
            PackedRowAddressing::PresentOrdinals(handles) => handles,
            PackedRowAddressing::Logical | PackedRowAddressing::Handles(_) => {
                panic!("compact nullable points need ordinals")
            },
        };
        assert_eq!(&**handles, [0, 2]);
        assert_eq!(index.live_handles_sorted(), [2]);
        assert!(!index.rows.is_live(0));
        assert_eq!(
            index
                .rows
                .operation()
                .row(2)
                .unwrap()
                .quick_bounds()
                .unwrap()
                .minx(),
            30.0
        );
        let (payload, handles) = index.rows.pickle_live_rows(Space::default()).unwrap();
        assert_eq!(handles, [2]);
        assert_eq!(payload.len(), 1);
        let restored = restore_spatial_index(&payload, &handles, 3, false).unwrap();
        assert_eq!(restored.live_handles_sorted(), [2]);
        assert_eq!(
            restored
                .rows
                .operation()
                .row(2)
                .unwrap()
                .quick_bounds()
                .unwrap()
                .minx(),
            30.0
        );
    }

    #[test]
    fn nullable_packed_lines_keep_logical_handles_without_row_publication() {
        let source = compact_lines();
        let index = packed_spatial_index(&source).unwrap().unwrap();

        assert_eq!(index.rows.live_handles.iter().collect::<Vec<_>>(), [0, 2]);
        assert_eq!(index.live_handles_sorted(), [0, 2]);
        assert_eq!(index.rows.packed.len(), 1);
        assert!(index.rows.boxed.is_empty());
        let mut rows = index.rows.operation();
        assert_eq!(
            rows.row(0).unwrap().quick_bounds(),
            Some(Bounds::new_raw(0.0, 0.0, 1.0, 0.0))
        );
        assert_eq!(
            rows.row(2).unwrap().quick_bounds(),
            Some(Bounds::new_raw(10.0, 0.0, 11.0, 0.0))
        );
    }

    #[test]
    fn nullable_packed_windows_and_duplicate_gathers_resolve_rows_locally() {
        let source = compact_points(vec![true, false, false, true, false, true]);
        let window = source.gather_logical_row_range(1..5).unwrap();
        let index = packed_spatial_index(&window).unwrap().unwrap();
        assert_eq!(index.live_handles_sorted(), [0, 1, 3]);

        let mut rows = index.rows.operation();
        let mut point_x = |handle| match rows.row(handle).unwrap() {
            storage::ShapeRow::Point(point) => point.x,
            storage::ShapeRow::Handle(_)
            | storage::ShapeRow::Shape(_)
            | storage::ShapeRow::Packed(_) => {
                panic!("compact point window resolved a non-point row")
            },
        };
        assert_eq!(point_x(0), 0.0);
        assert_eq!(point_x(1), 10.0);
        assert_eq!(point_x(3), 20.0);

        let gathered = source.gather_logical_rows(&[4, 2, 4, 1]).unwrap();
        let gathered_index = packed_spatial_index(&gathered).unwrap().unwrap();
        assert_eq!(gathered_index.live_handles_sorted(), [0, 1, 2, 3]);
        let mut gathered_rows = gathered_index.rows.operation();
        let mut point_x = |handle| match gathered_rows.row(handle).unwrap() {
            storage::ShapeRow::Point(point) => point.x,
            storage::ShapeRow::Handle(_)
            | storage::ShapeRow::Shape(_)
            | storage::ShapeRow::Packed(_) => {
                panic!("duplicate point gather resolved a non-point row")
            },
        };
        assert_eq!(
            (point_x(0), point_x(1), point_x(2), point_x(3)),
            (20.0, 10.0, 20.0, 0.0)
        );
    }

    #[test]
    fn nullable_packed_tail_selection_does_not_warm_parent_products() {
        let parent_len = 129;
        let mut missing = vec![true; parent_len];
        missing[parent_len - 2] = false;
        missing[parent_len - 1] = false;
        let source = compact_points(missing);
        let selected = source
            .gather_logical_row_range(parent_len - 3..parent_len)
            .unwrap();
        assert_eq!(selected.len(), 3);
        assert_eq!(selected.row_products.initialized_counts(), (0, 0, 0));

        let index = packed_spatial_index(&selected).unwrap().unwrap();
        assert_eq!(index.live_handles_sorted(), [1, 2]);
        assert_eq!(selected.row_products.initialized_counts(), (0, 0, 0));
        assert!(index.rows.boxed.is_empty());
    }

    /// A ring whose traversals cancel has no support; the index still holds
    /// its envelope, and exact refinement answers queries against it.
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn cartesian_index_keeps_rows_with_cancelled_support() {
        crate::test_support::initialize_python();
        let shape = crate::io::parse_wkt("POLYGON ((0 0,2 0,2 2,0 2,0 0,0 2,2 2,2 0,0 0))")
            .expect("test WKT admits");
        let item = PyGeometry::with_frame(ShapeData::new(shape), Space::default());
        let index = spatial_index(vec![item], None).unwrap();
        assert_eq!(index.live_handles_sorted(), [0]);

        let array = PyGeometryArray::packed_polygons(
            CoordSeq::try_from_vecs(
                vec![0.0, 2.0, 2.0, 0.0, 0.0, 0.0, 2.0, 2.0, 0.0],
                vec![0.0, 0.0, 2.0, 2.0, 0.0, 2.0, 2.0, 0.0, 0.0],
                None,
                None,
            )
            .unwrap(),
            CsrOffsetColumn::<RingLevel>::try_new(vec![0, 9], 9).unwrap(),
            CsrOffsetColumn::<PolygonLevel>::try_new(vec![0, 1], 1).unwrap(),
            PolygonRegions::Planar,
            Space::default(),
        )
        .unwrap();
        let index = packed_spatial_index(&array).unwrap().unwrap();
        assert_eq!(index.live_handles_sorted(), [0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn packed_index_and_source_share_the_persistent_row_arc() {
        crate::test_support::initialize_python();
        let source = long_lines();
        let index = packed_spatial_index(&source).unwrap().unwrap();
        let source_arc = match source.prepared_row(0, source.storage().row(0)).unwrap() {
            crate::array::PreparedRow::Shared(data) => Arc::clone(data),
            crate::array::PreparedRow::Owned(data) => data,
            crate::array::PreparedRow::Transient(_) => panic!("long packed row must persist"),
        };
        let mut index_rows = index.rows.operation();
        let mut indexed_row = index_rows.resolve(0).unwrap();
        let indexed_arc = indexed_row.prepared().unwrap().into_owned_plan();
        assert!(Arc::ptr_eq(&source_arc, &indexed_arc));

        let inverse = packed_spatial_index(&source).unwrap().unwrap();
        let mut inverse_rows = inverse.rows.operation();
        let mut indexed_row = inverse_rows.resolve(0).unwrap();
        let indexed_first = indexed_row.prepared().unwrap().into_owned_plan();
        let source_second = source
            .prepared_row(0, source.storage().row(0))
            .unwrap()
            .into_owned_plan();
        assert!(Arc::ptr_eq(&indexed_first, &source_second));
        let nbytes = Python::attach(|py| source.nbytes(py).unwrap().extract::<usize>().unwrap());
        assert!(crate::HeapSize::heap_bytes(&source) > nbytes);
    }

    #[test]
    fn restore_retains_sparse_original_handles() {
        let values = PyGeometryArray::from_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(7.0, 1.0)),
                Shape::Point(Point::new_raw_xy(63.0, 2.0)),
                Shape::Point(Point::new_raw_xy(f64::from(0x0001_0001_u32), 3.0)),
            ],
            Space::default(),
        )
        .unwrap();
        let mut index =
            restore_spatial_index(&values, &[7, 63, 0x0001_0001], 70_000, false).unwrap();

        assert_eq!(index.rows.next_handle, 70_000);
        assert_eq!(index.live_handles_sorted(), [7, 63, 0x0001_0001]);
        let mut rows = index.rows.operation();
        assert_eq!(rows.row(7).unwrap().quick_bounds().unwrap().minx(), 7.0);
        assert_eq!(rows.row(63).unwrap().quick_bounds().unwrap().minx(), 63.0);
        assert_eq!(
            rows.row(0x0001_0001)
                .unwrap()
                .quick_bounds()
                .unwrap()
                .minx(),
            f64::from(0x0001_0001_u32)
        );

        assert_eq!(
            index
                .insert_one(&PyGeometry::with_frame(
                    ShapeData::new(Shape::Point(Point::new_raw_xy(70_000.0, 4.0))),
                    Space::default(),
                ))
                .unwrap(),
            70_000
        );
        let mut copy = index.clone();
        assert!(copy.remove_handle(63).unwrap());
        assert!(index.rows.is_live(63));
        assert!(!copy.rows.is_live(63));
    }

    #[test]
    fn exhausted_handle_domain_rejects_insert_without_state_change() {
        let maximum = isize::MAX as usize;
        let values = PyGeometryArray::from_shapes(Vec::new(), Space::default()).unwrap();
        let mut index = restore_spatial_index(&values, &[], maximum, false).unwrap();
        let geometry = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(4.0, 5.0))),
            Space::default(),
        );

        let error = index
            .insert_one(&geometry)
            .expect_err("identity domain exhausted");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow)
        ));
        assert_eq!(index.rows.next_handle, maximum);
        assert!(index.rows.live_handles.is_empty());
        assert!(index.metadata.is_none());
        assert_eq!(index.mutation_gen, 0);
    }

    #[test]
    fn sparse_owner_costs_follow_live_rows_not_next_handle() {
        let values = PyGeometryArray::from_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(7.0, 1.0)),
                Shape::Point(Point::new_raw_xy(63.0, 2.0)),
                Shape::Point(Point::new_raw_xy(f64::from(0x0001_0001_u32), 3.0)),
            ],
            Space::default(),
        )
        .unwrap();
        let handles = [7, 63, 0x0001_0001];
        let small = restore_spatial_index(&values, &handles, 70_000, false).unwrap();
        let large = restore_spatial_index(&values, &handles, 1 << 40, false).unwrap();

        assert_eq!(HeapSize::heap_bytes(&small), HeapSize::heap_bytes(&large));
        let (small_size, small_size_allocations) =
            crate::test_support::allocation_count(|| HeapSize::heap_bytes(&small));
        let (large_size, large_size_allocations) =
            crate::test_support::allocation_count(|| HeapSize::heap_bytes(&large));
        assert_eq!(small_size, large_size);
        assert_eq!(small_size_allocations, 0);
        assert_eq!(large_size_allocations, 0);

        let (small_copy, small_copy_allocations) =
            crate::test_support::allocation_count(|| small.clone());
        let (large_copy, large_copy_allocations) =
            crate::test_support::allocation_count(|| large.clone());
        assert_eq!(small_copy_allocations, large_copy_allocations);
        assert_eq!(
            small_copy.live_handles_sorted(),
            large_copy.live_handles_sorted()
        );

        let mut small_rows = small.rows.operation();
        let (small_bounds, small_resolve_allocations) =
            crate::test_support::allocation_count(|| {
                small_rows.row(0x0001_0001).unwrap().quick_bounds()
            });
        let mut large_rows = large.rows.operation();
        let (large_bounds, large_resolve_allocations) =
            crate::test_support::allocation_count(|| {
                large_rows.row(0x0001_0001).unwrap().quick_bounds()
            });
        assert_eq!(small_bounds, large_bounds);
        assert!(small_bounds.is_some());
        assert_eq!(small_resolve_allocations, 0);
        assert_eq!(large_resolve_allocations, 0);

        LiveHandles::reset_visit_counts();
        let small_ids: Vec<_> = small.rows.live_handles.iter().collect();
        let small_iteration_visits = LiveHandles::iterated_handle_count();
        assert_eq!(small_iteration_visits, handles.len());
        let (small_pickle, small_pickle_allocations) =
            crate::test_support::allocation_count(|| {
                small
                    .rows
                    .pickle_live_rows(Space::default())
                    .expect("compact small pickle rows")
            });
        assert_eq!(
            LiveHandles::iterated_handle_count(),
            2 * handles.len(),
            "pickle traverses live handles without probing the historical handle span"
        );
        assert_eq!(LiveHandles::membership_check_count(), 0);
        LiveHandles::reset_visit_counts();
        let large_ids: Vec<_> = large.rows.live_handles.iter().collect();
        let large_iteration_visits = LiveHandles::iterated_handle_count();
        assert_eq!(large_iteration_visits, handles.len());
        let (large_pickle, large_pickle_allocations) =
            crate::test_support::allocation_count(|| {
                large
                    .rows
                    .pickle_live_rows(Space::default())
                    .expect("compact large pickle rows")
            });
        assert_eq!(LiveHandles::iterated_handle_count(), 2 * handles.len());
        assert_eq!(LiveHandles::membership_check_count(), 0);
        assert_eq!(small_ids, handles);
        assert_eq!(large_ids, handles);
        assert_eq!(small_pickle.1, large_pickle.1);
        assert_eq!(small_pickle.0.len(), large_pickle.0.len());
        assert_eq!(small_pickle_allocations, large_pickle_allocations);
    }

    #[test]
    fn cover_count_exceptions_follow_live_periodic_handles() {
        let frame = Space::new(frame::Frame::Crs("EPSG:4326".into()), GeometryModel::Chart)
            .expect("geographic frame");
        let point = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(10.0, 0.0))),
            frame.clone(),
        );
        let empty = PyGeometry::with_frame(ShapeData::new(Shape::empty_point()), frame.clone());
        let coordinates = CoordSeq::try_from_vecs(vec![170.0, -170.0], vec![0.0, 0.0], None, None)
            .expect("crossing coordinates");
        let crossing = PyGeometry::with_frame(
            ShapeData::new(Shape::LineString(
                LineSeq::try_new(coordinates).expect("crossing line"),
            )),
            frame.clone(),
        );
        let mut index = spatial_index(vec![point, empty, crossing], None).expect("spatial index");
        assert_eq!(index.cover_counts, [(2, 2)].into());
        assert_eq!(index.live_handles_sorted(), [0, 2]);

        let mut copied = index.clone();
        assert!(index.remove_handle(2).expect("remove periodic row"));
        assert_eq!(index.live_handles_sorted(), [0]);
        assert!(index.cover_counts.is_empty());
        assert_eq!(index.bulk.entry_count(), 1);
        assert_eq!(index.bulk_dead_entries, 0);
        assert_eq!(copied.live_handles_sorted(), [0, 2]);
        assert_eq!(copied.cover_counts, [(2, 2)].into());
        assert!(copied.remove_handle(2).expect("remove copied periodic row"));
        assert_eq!(copied.live_handles_sorted(), [0]);
        assert!(copied.cover_counts.is_empty());

        assert!(index.remove_handle(0).expect("remove remaining row"));
        assert_eq!(index.bulk.entry_count(), 0);
        let appended = PyGeometry::with_frame(
            ShapeData::new(Shape::Point(Point::new_raw_xy(30.0, 0.0))),
            frame,
        );
        assert_eq!(
            index
                .insert_one(&appended)
                .expect("append after compaction"),
            3
        );
        assert_eq!(index.live_handles_sorted(), [3]);
    }

    #[test]
    fn planar_longitude_crossing_does_not_create_periodic_covers() {
        let frame = Space::new_planar(Some(frame::crs_arc_static("EPSG:4326")), None)
            .expect("geographic CRS with planar model");
        let coordinates = CoordSeq::try_from_vecs(vec![170.0, -170.0], vec![0.0, 0.0], None, None)
            .expect("crossing coordinates");
        let line = PyGeometry::with_frame(
            ShapeData::new(Shape::LineString(LineSeq::try_new(coordinates).unwrap())),
            frame,
        );
        let index = spatial_index(vec![line], None).expect("planar index");
        assert_eq!(index.live_handles_sorted(), [0]);
        assert!(index.cover_counts.is_empty());
        assert_eq!(index.bulk.entry_count(), 1);
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[test]
    fn only_admitted_live_rows_install_boxed_plans() {
        let geom =
            |wkt| PyGeometry::with_frame(crate::io::parse_wkt(wkt).unwrap(), Space::default());
        let empty = geom("POINT EMPTY");
        let live = geom("POINT (1 2)");
        let mut index = spatial_index(vec![empty.clone(), live.clone()], None).unwrap();
        assert!(live.cached_prepared_plan().is_some());
        assert!(empty.cached_prepared_plan().is_none());
        let fresh = geom("POINT (3 4)");
        drop(
            index
                .insert_items(vec![fresh.clone(), empty.clone()])
                .expect_err("incompatible item batch must fail"),
        );
        assert!(fresh.cached_prepared_plan().is_none());
        assert!(empty.cached_prepared_plan().is_none());
        let mixed = PyGeometryArray::mixed_shapes(
            vec![fresh.shape.shape().clone(), empty.shape.shape().clone()],
            Space::default(),
        )
        .unwrap();
        drop(
            index
                .insert_array(&mixed)
                .expect_err("incompatible array batch must fail"),
        );
        assert_eq!(mixed.row_products.initialized_counts(), (0, 0, 0));
    }
}
