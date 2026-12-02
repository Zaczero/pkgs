//! Owning scalar and array pickle payloads, including complete Space.
//!
//! Native snapshots preserve stored values independently of coordinate
//! interchange. Packed payloads preserve selected rows and polygon interpretation
//! through typed little-endian columns; Python buffer ownership ends after restore.

use std::sync::Arc;

use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};

use crate::geometry::storage::admission::CheckedRingWindow;
use crate::geometry::storage::areal::PolygonRegions;
use crate::geometry::storage::{
    ArrayRows, GeometryArrayStorage, LogicalRow, PackedStorage, RowSelectionRef, ValidityMask,
};
use crate::geometry::{CsrOffsetColumn, SharedSlice};
use crate::py::space::PySpace;
use crate::{CoordSeq, PyGeometry, PyGeometryArray, ShapeData, Space, Typed};

mod snapshot;

type EncodedPointColumns<T = Vec<u8>> = (T, T, Option<T>, Option<T>);
type EncodedRegions<T = Vec<u8>> = Option<(T, T)>;

#[pyfunction(name = "_unpickle_coordinates_v1")]
pub(crate) fn unpickle_coordinates_v1(
    owner: &Bound<'_, PyAny>,
    layout: Option<&str>,
) -> PyResult<Py<PyAny>> {
    let coordinates = owner.getattr(pyo3::intern!(owner.py(), "coords"))?;
    match layout {
        Some(layout) => Ok(coordinates.call_method1("select", (layout,))?.unbind()),
        None => Ok(coordinates.unbind()),
    }
}

fn pickle_error(message: impl Into<Box<str>>) -> crate::error::Error {
    crate::geometry::GeometryErrorKind::pickle_payload(message)
}

fn pickle_size_overflow(message: &'static str) -> crate::error::Error {
    crate::error::ResourceError::SizeOverflowContext(message).into()
}

fn pickle_bytes_like<'py>(
    py: Python<'py>,
    value: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyBytes>> {
    if let Ok(bytes) = value.cast::<PyBytes>() {
        return Ok(bytes.clone());
    }
    Ok(py.get_type::<PyBytes>().call1((value,))?.cast_into()?)
}

// --- Pickle support ----------------------------------------------------------
//
// Owning snapshots retain stored value structure and complete Space. Packed
// arrays retain typed columns, CSR offsets and selected polygon state. Derived
// operation products are rebuilt rather than serialized.

fn extend_f64_le_bytes(out: &mut Vec<u8>, values: &[f64]) {
    if cfg!(target_endian = "little") {
        use zerocopy::IntoBytes as _;
        out.extend_from_slice(values.as_bytes());
    } else {
        for &value in values {
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
}

/// One selected point coordinate column in logical row order.
fn selected_f64_column_le_bytes(
    values: &[f64],
    selection: RowSelectionRef<'_>,
) -> crate::error::Result<Vec<u8>> {
    let len = selection.len(values.len());
    let byte_len = len
        .checked_mul(size_of::<f64>())
        .ok_or_else(|| pickle_size_overflow("coordinate byte length overflows usize"))?;
    let mut out = Vec::with_capacity(byte_len);
    match selection {
        RowSelectionRef::Identity => extend_f64_le_bytes(&mut out, values),
        RowSelectionRef::Window { start, len } => {
            let end = start.wrapping_add(len);
            let slice = values
                .get(start..end)
                .expect("pickle row selection is admitted against the coordinate column");
            extend_f64_le_bytes(&mut out, slice);
        },
        RowSelectionRef::Gather(_) => {
            for logical in 0..len {
                let value = values
                    .get(selection.physical(logical))
                    .expect("pickle row selection is admitted against the coordinate column");
                out.extend_from_slice(&value.to_le_bytes());
            }
        },
    }
    Ok(out)
}

fn selected_f64_windows_le_bytes(
    values: &[f64],
    windows: impl Iterator<Item = std::ops::Range<usize>>,
    value_count: usize,
) -> crate::error::Result<Vec<u8>> {
    let byte_len = value_count
        .checked_mul(size_of::<f64>())
        .ok_or_else(|| pickle_size_overflow("coordinate byte length overflows usize"))?;
    let mut out = Vec::with_capacity(byte_len);
    for window in windows {
        let selected = values
            .get(window)
            .expect("pickle CSR windows are admitted against the coordinate column");
        extend_f64_le_bytes(&mut out, selected);
    }
    Ok(out)
}

fn rebased_i32_offsets_le_bytes(
    lengths: impl Iterator<Item = usize>,
    row_count: usize,
) -> crate::error::Result<Vec<u8>> {
    let offset_count = row_count
        .checked_add(1)
        .ok_or_else(|| pickle_size_overflow("offset count overflows usize"))?;
    let byte_len = offset_count
        .checked_mul(size_of::<i32>())
        .ok_or_else(|| pickle_size_overflow("offset byte length overflows usize"))?;
    let mut out = Vec::with_capacity(byte_len);
    out.extend_from_slice(&0_i32.to_le_bytes());
    let mut total = 0_usize;
    for length in lengths {
        total = total
            .checked_add(length)
            .ok_or_else(|| pickle_size_overflow("offset value overflows usize"))?;
        let offset = i32::try_from(total)
            .map_err(|_| pickle_size_overflow("offset value does not fit in i32"))?;
        out.extend_from_slice(&offset.to_le_bytes());
    }
    Ok(out)
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled `Geometry` from its owning snapshot (internal; see
/// ``Geometry.__reduce__``).
#[pyfunction]
pub(crate) fn _unpickle_geometry_v2(
    py: Python<'_>,
    state: &Bound<'_, PyAny>,
    space: &PySpace,
) -> PyResult<Typed> {
    let snapshot = snapshot::Snapshot::<pyo3::pybacked::PyBackedBytes>::extract(state)?;
    let space = space.value.clone();
    let geometry = py
        .detach(move || {
            Ok::<_, crate::error::Error>(PyGeometry::with_frame(snapshot.restore()?, space))
        })
        .map_err(PyErr::from)?;
    Ok(Typed(geometry))
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled mixed-storage `GeometryArray` from owning rows (internal;
/// see ``GeometryArray.__reduce__``).
#[pyfunction]
pub(crate) fn _unpickle_geometry_array_v2(
    py: Python<'_>,
    rows: &Bound<'_, PyAny>,
    space: &PySpace,
) -> PyResult<PyGeometryArray> {
    let rows = crate::collect_py_iter(rows, |row| {
        if row.is_none() {
            Ok(None)
        } else {
            snapshot::Snapshot::<pyo3::pybacked::PyBackedBytes>::extract(&row).map(Some)
        }
    })?;
    let space = space.value.clone();
    py.detach(move || unpickle_geometry_array_detached(rows, space))
        .map_err(PyErr::from)
}

#[expect(
    clippy::used_underscore_items,
    reason = "the leading underscore is the Python convention for a module-private helper, and pickle stores these names in its stream, so the name is a wire contract rather than a Rust style choice"
)]
/// Rebuild a pickled packed `GeometryArray` from little-endian `f64` columns
/// and the `i32` CSR offset levels of its kind: none for points, one for
/// lines, ring then polygon offsets for polygons (internal; see
/// ``GeometryArray.__reduce__``).
///
/// The payload carries only present rows; an optional missing mask restores
/// their logical positions. Surface selection supplies Full-row and ring-side
/// columns aligned with those present rows. Space has already been restored;
/// coordinate-reference and epoch admission are not repeated.
#[pyfunction]
#[pyo3(signature = (xs, ys, zs, ms, offsets, regions, space, missing))]
pub(crate) fn _unpickle_packed_array_v2(
    py: Python<'_>,
    xs: &Bound<'_, PyAny>,
    ys: &Bound<'_, PyAny>,
    zs: Option<&Bound<'_, PyAny>>,
    ms: Option<&Bound<'_, PyAny>>,
    offsets: &Bound<'_, PyTuple>,
    regions: Option<&Bound<'_, PyTuple>>,
    space: &PySpace,
    missing: Option<&Bound<'_, PyAny>>,
) -> PyResult<PyGeometryArray> {
    let xs = pickle_bytes_like(py, xs)?;
    let ys = pickle_bytes_like(py, ys)?;
    let zs = zs.map(|value| pickle_bytes_like(py, value)).transpose()?;
    let ms = ms.map(|value| pickle_bytes_like(py, value)).transpose()?;
    let missing = missing
        .map(|value| pickle_bytes_like(py, value))
        .transpose()?;
    let region_owners = regions
        .map(|regions| -> PyResult<_> {
            if regions.len() != 2 {
                return Err(
                    pickle_error("packed surface snapshot requires full and side columns").into(),
                );
            }
            Ok((
                pickle_bytes_like(py, &regions.get_item(0)?)?,
                pickle_bytes_like(py, &regions.get_item(1)?)?,
            ))
        })
        .transpose()?;
    let regions = region_owners
        .as_ref()
        .map(|(full, sides)| (full.as_bytes(), sides.as_bytes()));
    let space = space.value.clone();
    let level = |index: usize| -> PyResult<Bound<'_, PyBytes>> {
        pickle_bytes_like(py, &offsets.get_item(index)?)
    };
    let owners = match offsets.len() {
        0 => OffsetLevels::Points,
        1 => OffsetLevels::Lines(level(0)?),
        2 => OffsetLevels::Polygons {
            rings: level(0)?,
            polygons: level(1)?,
        },
        _ => return Err(pickle_error("packed pickle has at most two offset levels").into()),
    };
    let levels = match &owners {
        OffsetLevels::Points => OffsetLevels::Points,
        OffsetLevels::Lines(bytes) => OffsetLevels::Lines(bytes.as_bytes()),
        OffsetLevels::Polygons { rings, polygons } => OffsetLevels::Polygons {
            rings: rings.as_bytes(),
            polygons: polygons.as_bytes(),
        },
    };
    let columns = (
        xs.as_bytes(),
        ys.as_bytes(),
        zs.as_ref().map(pyo3::types::PyBytesMethods::as_bytes),
        ms.as_ref().map(pyo3::types::PyBytesMethods::as_bytes),
    );
    let missing = missing.as_ref().map(pyo3::types::PyBytesMethods::as_bytes);
    py.detach(move || unpickle_packed_array_detached(columns, levels, regions, space, missing))
        .map_err(PyErr::from)
}

/// The CSR offset levels of one packed geometry kind.
#[derive(Clone, Copy)]
enum OffsetLevels<T = Vec<u8>> {
    Points,
    Lines(T),
    Polygons { rings: T, polygons: T },
}

/// Decode a missing mask; any nonzero byte marks a missing row.
fn pickled_missing_mask(bytes: &[u8]) -> Option<ValidityMask> {
    ValidityMask::from_missing_iter(bytes.len(), bytes.iter().map(|&byte| byte != 0))
}

fn pickled_packed_missing_mask(
    bytes: &[u8],
    present_rows: usize,
) -> crate::error::Result<Option<ValidityMask>> {
    let present_count = bytes
        .iter()
        .map(|&byte| usize::from(byte == 0))
        .sum::<usize>();
    if present_count != present_rows {
        return Err(pickle_error(
            "packed-array pickle missing mask present count differs from its payload",
        ));
    }
    Ok(pickled_missing_mask(bytes))
}

/// Decode little-endian `i32` CSR offsets through the owning validator, which
/// keeps every row window inside `end_cap`.
fn pickled_csr_offsets<Level>(
    bytes: &[u8],
    end_cap: usize,
) -> crate::error::Result<CsrOffsetColumn<Level>> {
    if !bytes.len().is_multiple_of(std::mem::size_of::<i32>()) {
        return Err(pickle_error(
            "packed-array pickle offset byte length is not a multiple of four",
        ));
    }
    let count = bytes.len() / 4;
    let offsets = if cfg!(target_endian = "little") {
        use zerocopy::IntoBytes as _;
        let mut offsets = vec![0_i32; count];
        offsets.as_mut_bytes().copy_from_slice(bytes);
        offsets
    } else {
        let chunks = bytes.as_chunks::<4>().0;
        let mut offsets = Vec::with_capacity(count);
        offsets.extend(chunks.iter().map(|chunk| i32::from_le_bytes(*chunk)));
        offsets
    };
    CsrOffsetColumn::try_from_shared_i32(SharedSlice::from_vec(offsets), end_cap).map_err(|error| {
        match error.kind() {
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::MalformedCsrOffsets,
            ) => pickle_error(format!("packed-array pickle {error}")),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::OffsetCapacityExceeded,
            ) => pickle_error("packed-array pickle offset exceeds its payload bounds"),
            crate::error::ErrorKind::Geometry(_)
            | crate::error::ErrorKind::Crs(_)
            | crate::error::ErrorKind::Io(_)
            | crate::error::ErrorKind::Frame(_)
            | crate::error::ErrorKind::Resource(_)
            | crate::error::ErrorKind::IntegrationIncomplete { .. }
            | crate::error::ErrorKind::SelectionPolicyChanged => error,
        }
    })
}

/// Decode the little-endian `f64` columns of a packed payload.
fn pickled_coordseq(
    xs: &[u8],
    ys: &[u8],
    zs: Option<&[u8]>,
    ms: Option<&[u8]>,
) -> crate::error::Result<CoordSeq> {
    let column = |bytes: &[u8]| -> crate::error::Result<Vec<f64>> {
        if !bytes.len().is_multiple_of(std::mem::size_of::<f64>()) {
            return Err(pickle_error(
                "packed-array pickle coordinate byte length is not a multiple of eight",
            ));
        }
        let count = bytes.len() / 8;
        let values = if cfg!(target_endian = "little") {
            use zerocopy::IntoBytes as _;
            let mut values = vec![0.0_f64; count];
            values.as_mut_bytes().copy_from_slice(bytes);
            values
        } else {
            let chunks = bytes.as_chunks::<8>().0;
            let mut values = Vec::with_capacity(count);
            values.extend(chunks.iter().map(|chunk| f64::from_le_bytes(*chunk)));
            values
        };
        Ok(values)
    };
    let xs = column(xs)?;
    let ys = column(ys)?;
    let zs = zs.map(column).transpose()?;
    let ms = ms.map(column).transpose()?;
    // Preserve the packed writer's raw ordinates while rejecting malformed
    // column lengths before constructing the coordinate sequence.
    if xs.len() != ys.len()
        || zs.as_ref().is_some_and(|column| column.len() != xs.len())
        || ms.as_ref().is_some_and(|column| column.len() != xs.len())
    {
        return Err(pickle_error("packed-array pickle columns differ in length"));
    }
    CoordSeq::try_from_vecs(xs, ys, zs, ms)
}

fn unpickle_geometry_array_detached<B: AsRef<[u8]>>(
    rows: Vec<Option<snapshot::Snapshot<B>>>,
    space: Space,
) -> crate::error::Result<PyGeometryArray> {
    let missing = ValidityMask::from_missing_iter(rows.len(), rows.iter().map(Option::is_none));
    let mut shapes = Vec::with_capacity(
        missing
            .as_ref()
            .map_or(rows.len(), ValidityMask::present_count),
    );
    for row in rows.into_iter().flatten() {
        shapes.push(row.restore()?);
    }
    PyGeometryArray::from_result_storage(
        Arc::new(GeometryArrayStorage::Mixed(shapes)),
        space,
        missing,
        crate::array::StorageLayout::PresentOnly,
        crate::array::ComputedCaches::fresh(),
    )
}

/// Packed rows are read through constructors that assert their shape, so
/// the structural checks here stop a panic on a corrupt payload.
fn unpickle_packed_array_detached(
    (xs, ys, zs, ms): EncodedPointColumns<&[u8]>,
    levels: OffsetLevels<&[u8]>,
    regions: EncodedRegions<&[u8]>,
    space: Space,
    missing: Option<&[u8]>,
) -> crate::error::Result<PyGeometryArray> {
    let seq = pickled_coordseq(xs, ys, zs, ms)?;
    let present = match levels {
        OffsetLevels::Points => PyGeometryArray::packed_points(seq, space)?,
        OffsetLevels::Lines(offsets) => {
            let offsets = pickled_csr_offsets(offsets, seq.len())?;
            if offsets
                .array_windows::<2>()
                .any(|[start, end]| (*end).wrapping_sub(*start) == 1)
            {
                return Err(pickle_error("line-array pickle row has a single vertex"));
            }
            PyGeometryArray::packed_lines(seq, offsets, space)?
        },
        OffsetLevels::Polygons { rings, polygons } => {
            let rings = pickled_csr_offsets(rings, seq.len())?;
            for [start, end] in rings.array_windows::<2>() {
                CheckedRingWindow::checked(&seq, *start as usize..*end as usize)
                    .map_err(|error| pickle_error(format!("polygon-array pickle {error}")))?;
            }
            let polygons = pickled_csr_offsets(polygons, rings.len().wrapping_sub(1))?;
            let regions = match regions {
                None => PolygonRegions::Planar,
                Some((full, sides)) => PolygonRegions::try_surface(
                    full.iter().map(|&value| value != 0).collect(),
                    sides
                        .iter()
                        .copied()
                        .map(snapshot::tag_side)
                        .collect::<crate::error::Result<_>>()?,
                    seq.axes(),
                    &rings,
                    &polygons,
                )?,
            };
            PyGeometryArray::packed_polygons(seq, rings, polygons, regions, space)?
        },
    };
    let Some(bytes) = missing else {
        return Ok(present);
    };
    let Some(mask) = pickled_packed_missing_mask(bytes, present.len())? else {
        return Ok(present);
    };
    PyGeometryArray::scatter_present_rows(&present, mask)
}

struct GeometryPicklePayload {
    snapshot: snapshot::Snapshot,
    space: Space,
}

fn geometry_pickle_payload_detached(
    shape: &ShapeData,
    space: Space,
) -> crate::error::Result<GeometryPicklePayload> {
    Ok(GeometryPicklePayload {
        snapshot: snapshot::Snapshot::capture(shape.shape())?,
        space,
    })
}

/// Owning mixed snapshots or typed packed columns with their missing positions.
enum PickleRows {
    Mixed(Vec<Option<snapshot::Snapshot>>),
    Packed {
        columns: EncodedPointColumns,
        levels: OffsetLevels,
        regions: EncodedRegions,
        missing: Option<Vec<u8>>,
    },
}

struct ArrayPicklePayload {
    rows: PickleRows,
    space: Space,
}

/// Detached payload planning for `Geometry.__reduce__`.
pub(crate) fn reduce_geometry(
    py: Python<'_>,
    geometry: &PyGeometry,
) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
    let shape = Arc::clone(&geometry.shape);
    let space = geometry.frame.clone();
    let payload = py
        .detach(move || geometry_pickle_payload_detached(&shape, space))
        .map_err(PyErr::from)?;
    let callable = crate::gometry_lib_module(py)?
        .getattr(pyo3::intern!(py, "_unpickle_geometry_v2"))?
        .unbind();
    let state = payload.snapshot.into_python(py, &|bytes| {
        Ok(PyBytes::new(py, &bytes).unbind().into_any())
    })?;
    let space = Bound::new(py, PySpace {
        value: payload.space,
    })?;
    let args = (state, space).into_py_any(py)?;
    Ok((callable, args))
}

/// Detached payload planning for `GeometryArray.__reduce__`.
pub(crate) fn reduce_geometry_array(
    py: Python<'_>,
    array: &PyGeometryArray,
    protocol: i32,
) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
    let rows = array.row_owner().clone();
    let space = array.frame.clone();
    let payload = py
        .detach(move || -> crate::error::Result<ArrayPicklePayload> {
            Ok(ArrayPicklePayload {
                rows: pickle_rows(&rows)?,
                space,
            })
        })
        .map_err(PyErr::from)?;
    materialize_array_pickle_payload(py, payload, protocol >= 5)
}

/// Packed payloads retain present coordinate records without format admission.
fn pickle_rows(rows: &ArrayRows) -> crate::error::Result<PickleRows> {
    let storage = rows.storage();
    let missing = rows.missing();
    match (storage, missing) {
        (GeometryArrayStorage::Mixed(_), _) => Ok(PickleRows::Mixed(snapshot_rows_for_mask(rows)?)),
        (GeometryArrayStorage::Packed(PackedStorage::Points { coords, row_map }), mask) => {
            let selection = row_map.as_deref();
            Ok(PickleRows::Packed {
                columns: encode_points_selection(coords, selection)?,
                levels: OffsetLevels::Points,
                regions: None,
                missing: mask.map(missing_bytes),
            })
        },
        (
            GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords,
                offsets,
                row_map,
            }),
            mask,
        ) => {
            let windows = selected_line_windows(offsets, row_map.as_deref(), mask);
            Ok(PickleRows::Packed {
                columns: encode_windows(coords, &windows)?,
                levels: OffsetLevels::Lines(rebased_i32_offsets_le_bytes(
                    windows.iter().map(std::ops::Range::len),
                    windows.len(),
                )?),
                regions: None,
                missing: mask.map(missing_bytes),
            })
        },
        (
            GeometryArrayStorage::Packed(PackedStorage::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                regions,
                row_map,
            }),
            mask,
        ) => {
            let rows = selected_storage_rows(
                row_map.as_deref(),
                polygon_offsets.len().saturating_sub(1),
                mask,
            );
            let mut windows = Vec::with_capacity(rows.len());
            for &row in &rows {
                let ring_indices = row_map.as_deref().csr_window(polygon_offsets, row);
                let ring_ends = ring_offsets
                    .as_slice()
                    .get(ring_indices.start..=ring_indices.end)
                    .expect("admitted polygon offsets select admitted ring offsets");
                for [start, end] in ring_ends.array_windows::<2>() {
                    windows.push(*start as usize..*end as usize);
                }
            }
            let regions = encode_regions(
                regions,
                polygon_offsets,
                row_map.as_deref(),
                &rows,
                windows.len(),
            );
            Ok(PickleRows::Packed {
                columns: encode_windows(coords, &windows)?,
                levels: OffsetLevels::Polygons {
                    rings: rebased_i32_offsets_le_bytes(
                        windows.iter().map(std::ops::Range::len),
                        windows.len(),
                    )?,
                    polygons: rebased_i32_offsets_le_bytes(
                        rows.iter()
                            .map(|&row| row_map.as_deref().csr_window(polygon_offsets, row).len()),
                        rows.len(),
                    )?,
                },
                regions,
                missing: mask.map(missing_bytes),
            })
        },
    }
}

fn encode_regions(
    regions: &PolygonRegions,
    polygon_offsets: &[i32],
    selection: RowSelectionRef<'_>,
    rows: &[usize],
    ring_count: usize,
) -> EncodedRegions {
    match regions {
        PolygonRegions::Planar => None,
        PolygonRegions::Uniform(side) => Some((vec![0; rows.len()], vec![
            snapshot::side_tag(*side);
            ring_count
        ])),
        PolygonRegions::Surface { full, sides } => {
            let mut full_bytes = Vec::with_capacity(rows.len());
            let mut side_bytes = Vec::with_capacity(ring_count);
            for &row in rows {
                let physical = selection.physical(row);
                full_bytes.push(u8::from(
                    *full
                        .get(physical)
                        .expect("selected surface row was admitted"),
                ));
                let rings = selection.csr_window(polygon_offsets, row);
                side_bytes.extend(
                    sides
                        .get(rings)
                        .expect("selected surface rings were admitted")
                        .iter()
                        .copied()
                        .map(snapshot::side_tag),
                );
            }
            Some((full_bytes, side_bytes))
        },
    }
}

fn missing_bytes(mask: &ValidityMask) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(mask.len());
    for missing in mask.iter() {
        bytes.push(u8::from(missing));
    }
    bytes
}

fn selected_storage_rows(
    row_map: RowSelectionRef<'_>,
    physical_rows: usize,
    missing: Option<&ValidityMask>,
) -> Vec<usize> {
    let logical_rows = row_map.len(physical_rows);
    let mut rows = Vec::with_capacity(logical_rows);
    for logical in 0..logical_rows {
        if missing.is_some_and(|mask| mask.is_missing(logical)) {
            continue;
        }
        rows.push(logical);
    }
    rows
}

fn selected_line_windows(
    offsets: &[i32],
    row_map: RowSelectionRef<'_>,
    missing: Option<&ValidityMask>,
) -> Vec<std::ops::Range<usize>> {
    let logical_rows = row_map.len(offsets.len().saturating_sub(1));
    let mut windows = Vec::with_capacity(logical_rows);
    for logical in 0..logical_rows {
        if missing.is_some_and(|mask| mask.is_missing(logical)) {
            continue;
        }
        windows.push(row_map.csr_window(offsets, logical));
    }
    windows
}

fn encode_points_selection(
    coords: &CoordSeq,
    selection: RowSelectionRef<'_>,
) -> crate::error::Result<EncodedPointColumns> {
    let xs = selected_f64_column_le_bytes(coords.xs(), selection)?;
    let ys = selected_f64_column_le_bytes(coords.ys(), selection)?;
    let zs = coords
        .zs()
        .map(|values| selected_f64_column_le_bytes(values, selection))
        .transpose()?;
    let ms = coords
        .ms()
        .map(|values| selected_f64_column_le_bytes(values, selection))
        .transpose()?;
    Ok((xs, ys, zs, ms))
}

fn encode_windows(
    coords: &CoordSeq,
    windows: &[std::ops::Range<usize>],
) -> crate::error::Result<EncodedPointColumns> {
    let value_count = windows.iter().try_fold(0_usize, |total, window| {
        total
            .checked_add(window.len())
            .ok_or_else(|| pickle_size_overflow("coordinate count overflows usize"))
    })?;
    let xs = selected_f64_windows_le_bytes(coords.xs(), windows.iter().cloned(), value_count)?;
    let ys = selected_f64_windows_le_bytes(coords.ys(), windows.iter().cloned(), value_count)?;
    let zs = coords
        .zs()
        .map(|values| selected_f64_windows_le_bytes(values, windows.iter().cloned(), value_count))
        .transpose()?;
    let ms = coords
        .ms()
        .map(|values| selected_f64_windows_le_bytes(values, windows.iter().cloned(), value_count))
        .transpose()?;
    Ok((xs, ys, zs, ms))
}

fn snapshot_rows_for_mask(
    rows: &ArrayRows,
) -> crate::error::Result<Vec<Option<snapshot::Snapshot>>> {
    rows.logical_rows()
        .map(|row| match row {
            LogicalRow::Missing { .. } => Ok(None),
            LogicalRow::Present { row, .. } => {
                row.try_with_shape(snapshot::Snapshot::capture).map(Some)
            },
        })
        .collect()
}

fn materialize_array_pickle_payload(
    py: Python<'_>,
    payload: ArrayPicklePayload,
    out_of_band: bool,
) -> PyResult<(Py<PyAny>, Py<PyAny>)> {
    let ArrayPicklePayload { rows, space } = payload;
    let pickle_buffer = out_of_band
        .then(|| -> PyResult<&Bound<'_, PyAny>> {
            static PICKLE_BUFFER: pyo3::sync::PyOnceLock<Py<PyAny>> = pyo3::sync::PyOnceLock::new();
            Ok(PICKLE_BUFFER
                .get_or_try_init(py, || {
                    py.import("pickle")?
                        .getattr(pyo3::intern!(py, "PickleBuffer"))
                        .map(Bound::unbind)
                })?
                .bind(py))
        })
        .transpose()?;
    let bytes = |payload: Vec<u8>| -> PyResult<Py<PyAny>> {
        let bytes = PyBytes::new(py, &payload);
        drop(payload);
        match &pickle_buffer {
            Some(pickle_buffer) => Ok(pickle_buffer.call1((bytes,))?.unbind()),
            None => Ok(bytes.unbind().into_any()),
        }
    };
    let space = Bound::new(py, PySpace { value: space })?;
    let (name, args) = match rows {
        PickleRows::Mixed(rows) => {
            let mut py_rows = Vec::with_capacity(rows.len());
            for row in rows {
                py_rows.push(row.map(|row| row.into_python(py, &bytes)).transpose()?);
            }
            (
                "_unpickle_geometry_array_v2",
                (py_rows, space).into_py_any(py)?,
            )
        },
        PickleRows::Packed {
            columns: (xs, ys, zs, ms),
            levels,
            regions,
            missing,
        } => {
            let offsets = match levels {
                OffsetLevels::Points => PyTuple::empty(py),
                OffsetLevels::Lines(offsets) => PyTuple::new(py, [bytes(offsets)?])?,
                OffsetLevels::Polygons { rings, polygons } => {
                    PyTuple::new(py, [bytes(rings)?, bytes(polygons)?])?
                },
            };
            let regions = regions
                .map(|(full, sides)| -> PyResult<_> {
                    PyTuple::new(py, [bytes(full)?, bytes(sides)?])
                })
                .transpose()?;
            let missing = missing.map(bytes).transpose()?;
            (
                "_unpickle_packed_array_v2",
                (
                    bytes(xs)?,
                    bytes(ys)?,
                    zs.map(bytes).transpose()?,
                    ms.map(bytes).transpose()?,
                    offsets,
                    regions,
                    space,
                    missing,
                )
                    .into_py_any(py)?,
            )
        },
    };
    let callable = crate::gometry_lib_module(py)?.getattr(name)?.unbind();
    Ok((callable, args))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{CoordinateAxes, GeometryKind, Shape};

    fn f64_bytes(values: &[f64]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect()
    }

    fn i32_bytes(values: &[i32]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect()
    }

    fn restore_packed_payload(payload: PickleRows, space: Space) -> PyGeometryArray {
        let PickleRows::Packed {
            columns: (xs, ys, zs, ms),
            levels,
            regions,
            missing,
        } = payload
        else {
            panic!("homogeneous stored rows stay packed");
        };
        let levels = match &levels {
            OffsetLevels::Points => OffsetLevels::Points,
            OffsetLevels::Lines(offsets) => OffsetLevels::Lines(offsets.as_slice()),
            OffsetLevels::Polygons { rings, polygons } => OffsetLevels::Polygons {
                rings: rings.as_slice(),
                polygons: polygons.as_slice(),
            },
        };
        unpickle_packed_array_detached(
            (xs.as_slice(), ys.as_slice(), zs.as_deref(), ms.as_deref()),
            levels,
            regions
                .as_ref()
                .map(|(full, sides)| (full.as_slice(), sides.as_slice())),
            space,
            missing.as_deref(),
        )
        .expect("packed owning snapshot restores")
    }

    fn assert_mask_count_error(
        columns: EncodedPointColumns<&[u8]>,
        levels: OffsetLevels<&[u8]>,
        missing: &[u8],
    ) {
        let error =
            unpickle_packed_array_detached(columns, levels, None, Space::default(), Some(missing))
                .expect_err("mask present count must match packed payload rows");
        assert!(
            error.to_string().contains("present count"),
            "unexpected packed mask error: {error}"
        );
    }

    #[rstest::rstest]
    #[case::empty_mask_as_slice(&[])]
    #[case::long_mask_as_slice(&[0, 0, 0])]
    fn packed_pickle_checks_present_mask_count_for_each_packed_family(#[case] missing: &[u8]) {
        let point_x = f64_bytes(&[1.0]);
        let point_y = f64_bytes(&[2.0]);
        let line_x = f64_bytes(&[0.0, 1.0]);
        let line_y = f64_bytes(&[0.0, 1.0]);
        let line_offsets = i32_bytes(&[0, 2]);
        let empty_ring_offsets = i32_bytes(&[0]);
        let empty_polygon_offsets = i32_bytes(&[0, 0]);

        assert_mask_count_error(
            (point_x.as_slice(), point_y.as_slice(), None, None),
            OffsetLevels::Points,
            missing,
        );
        assert_mask_count_error(
            (line_x.as_slice(), line_y.as_slice(), None, None),
            OffsetLevels::Lines(line_offsets.as_slice()),
            missing,
        );
        assert_mask_count_error(
            (b"", b"", None, None),
            OffsetLevels::Polygons {
                rings: empty_ring_offsets.as_slice(),
                polygons: empty_polygon_offsets.as_slice(),
            },
            missing,
        );
    }

    #[test]
    fn packed_pickle_decoders_reject_partial_coordinate_values() {
        let xy = f64_bytes(&[0.0, 1.0]);
        for axis in 0..4 {
            for tail in 1..8 {
                let mut x = xy.clone();
                let mut y = xy.clone();
                let mut z = None;
                let mut m = None;
                let mut bytes = vec![0; tail];
                match axis {
                    0 => x.append(&mut bytes),
                    1 => y.append(&mut bytes),
                    2 => z = Some([xy.as_slice(), bytes.as_slice()].concat()),
                    3 => m = Some([xy.as_slice(), bytes.as_slice()].concat()),
                    _ => unreachable!("axis table is bounded"),
                }
                assert!(
                    pickled_coordseq(&x, &y, z.as_deref(), m.as_deref()).is_err(),
                    "axis {axis} accepted a {tail}-byte coordinate suffix"
                );
            }
        }
    }

    #[test]
    fn packed_pickle_decoders_reject_partial_offset_values() {
        let offsets = i32_bytes(&[0, 2]);
        for tail in 1..4 {
            let mut malformed = offsets.clone();
            malformed.extend(std::iter::repeat_n(0, tail));
            assert!(
                pickled_csr_offsets::<()>(&malformed, 2).is_err(),
                "CSR offsets accepted a {tail}-byte suffix"
            );
        }
    }

    #[test]
    fn packed_polygon_pickle_preserves_present_typed_empty() {
        let array = crate::test_support::nullable_polygon_typed_empty_fixture();
        let restored = restore_packed_payload(
            pickle_rows(array.row_owner()).expect("admitted polygon fixture packs"),
            array.frame.clone(),
        );

        assert_eq!(restored.len(), array.len());
        let mask = restored.missing().expect("restored rows retain validity");
        assert!(mask.is_missing(0));
        assert!(!mask.is_missing(1));
        assert!(mask.is_missing(2));
        assert!(!mask.is_missing(3));

        let shape_at = |array: &PyGeometryArray, logical| {
            let Some(LogicalRow::Present { row, .. }) = array.logical_row(logical) else {
                panic!("logical row {logical} is present");
            };
            row.with_shape(Clone::clone)
                .expect("present polygon row has a shape")
        };
        assert_eq!(
            shape_at(&restored, 1),
            Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY)
        );
        assert_eq!(shape_at(&restored, 3), shape_at(&array, 3));
    }

    #[rstest::rstest]
    #[case::left(SurfaceSide::Left, 0)]
    #[case::right(SurfaceSide::Right, 1)]
    fn uniform_region_snapshot_uses_existing_explicit_tags(
        #[case] side: SurfaceSide,
        #[case] tag: u8,
    ) {
        let encoded = encode_regions(
            &PolygonRegions::Uniform(side),
            &[0, 1, 3, 4],
            RowSelectionRef::Identity,
            &[1, 1, 0],
            5,
        );
        assert_eq!(encoded, Some((vec![0, 0, 0], vec![tag; 5])));
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    fn snapshot_preserves_selected_rows_and_space_after_owner_drop(#[case] model: GeometryModel) {
        use crate::geometry::types::{PolygonRegion, SurfaceRing};
        use crate::geometry::{Point, Polygon, Ring};

        let ring = Ring::closed(vec![
            Point::new_raw_xy(-0.0, 0.0),
            Point::new_raw_xy(4.0, 0.0),
            Point::new_raw_xy(0.0, 4.0),
        ])
        .unwrap();
        let surface = Polygon::surface(SurfaceRing::new(ring, SurfaceSide::Right), Vec::new());
        let space = Space::restored(
            crate::Frame::CrsEpoch("urn:gometry:test:retired-frame".into(), 2016.75),
            model,
        );
        let mut stream = crate::array::StreamingShapes::new();
        stream.try_push_missing().unwrap();
        stream.try_push(Shape::Polygon(Polygon::full())).unwrap();
        stream
            .try_push(Shape::typed_empty(
                GeometryKind::Polygon,
                CoordinateAxes::XY,
            ))
            .unwrap();
        stream.try_push(Shape::Polygon(surface.clone())).unwrap();
        let source = stream.finish(space.clone()).unwrap();
        let gathered = source
            .gather_logical_rows(&[3, 0, 2, 1, 3])
            .unwrap()
            .gather_logical_rows(&[4, 2, 1, 3, 0])
            .unwrap();
        let payload = pickle_rows(gathered.row_owner()).unwrap();
        drop(source);
        drop(gathered);
        let restored = match payload {
            PickleRows::Mixed(rows) => unpickle_geometry_array_detached(rows, space.clone())
                .expect("owning snapshot restores"),
            packed @ PickleRows::Packed { .. } => restore_packed_payload(packed, space.clone()),
        };
        assert_eq!(restored.frame, space);
        assert_eq!(restored.len(), 5);
        assert!(restored.is_row_missing(2));
        assert!(matches!(
            restored.geometry_at(1).unwrap().shape.shape(),
            Shape::Empty(GeometryKind::Polygon, _)
        ));
        assert!(
            matches!(restored.geometry_at(3).unwrap().shape.shape(), Shape::Polygon(polygon) if polygon.is_full())
        );
        for row in [0, 4] {
            let value = restored.geometry_at(row).unwrap();
            let Shape::Polygon(polygon) = value.shape.shape() else {
                panic!("surface polygon")
            };
            assert_eq!(polygon, &surface);
            let PolygonRegion::Surface { shell, .. } = &polygon.region else {
                panic!("retained selection")
            };
            assert_eq!(shell.interior, SurfaceSide::Right);
            assert_eq!(
                shell.ring.coords().point_at(0).x.to_bits(),
                (-0.0_f64).to_bits()
            );
        }
    }

    #[test]
    fn packed_snapshot_retains_present_nonfinite_ordinates() {
        let source = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(
                vec![f64::NAN, f64::INFINITY, -0.0],
                vec![5.0, f64::NEG_INFINITY, 7.0],
                None,
                Some(vec![11.0, f64::NAN, 13.0]),
            )
            .unwrap(),
            Space::default(),
        )
        .unwrap();
        let restored = restore_packed_payload(
            pickle_rows(source.row_owner()).unwrap(),
            source.frame.clone(),
        );
        assert_eq!(restored.len(), 3);
        assert!(restored.missing().is_none());
        for row in 0..3 {
            let original = source.geometry_at(row).unwrap();
            let output = restored.geometry_at(row).unwrap();
            let (Shape::Point(original), Shape::Point(output)) =
                (original.shape.shape(), output.shape.shape())
            else {
                panic!("nonfinite coordinates must not turn present points into Empty");
            };
            assert_eq!(output.x.to_bits(), original.x.to_bits());
            assert_eq!(output.y.to_bits(), original.y.to_bits());
            assert_eq!(output.m().map(f64::to_bits), original.m().map(f64::to_bits));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn mixed_snapshot_reader_retains_missing_full_and_complete_space() {
        use crate::geometry::{Point, Polygon};

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let originals = [
                None,
                Some(Shape::Point(Point::new_raw_xy(-0.0, 19.0))),
                Some(Shape::Polygon(Polygon::full())),
                Some(Shape::typed_empty(
                    GeometryKind::Polygon,
                    CoordinateAxes::XY,
                )),
                None,
            ];
            let states = originals
                .iter()
                .map(|shape| {
                    shape.as_ref().map(|shape| {
                        snapshot::Snapshot::capture(shape)
                            .unwrap()
                            .into_python(py, &|bytes| {
                                Ok(PyBytes::new(py, &bytes).unbind().into_any())
                            })
                            .unwrap()
                    })
                })
                .collect::<Vec<_>>();
            let states = states.into_py_any(py).unwrap();
            let space = PySpace {
                value: Space::restored(
                    crate::Frame::CrsEpoch("urn:gometry:test:retired-frame".into(), 2007.5),
                    GeometryModel::Spherical,
                ),
            };
            let restored = _unpickle_geometry_array_v2(py, states.bind(py), &space).unwrap();
            drop(states);
            assert_eq!(restored.frame, space.value);
            assert_eq!(restored.len(), originals.len());
            for (row, original) in originals.iter().enumerate() {
                match original {
                    None => assert!(restored.is_row_missing(row)),
                    Some(original) => {
                        assert_eq!(restored.geometry_at(row).unwrap().shape.shape(), original);
                    },
                }
            }
            let Shape::Point(point) = restored.geometry_at(1).unwrap().shape.shape().clone() else {
                panic!("point")
            };
            assert_eq!(point.x.to_bits(), (-0.0_f64).to_bits());
        });
    }
}
