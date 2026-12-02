//! Attached row acquisition, detached parsing and shared-frame admission.
//!
//! An acquisition failure stays pending while its already-owned prefix is
//! parsed, preserving the earlier row's error precedence.

use std::num::NonZeroU32;

use pyo3::prelude::*;

use crate::crs::frame;
use crate::crs::frame::FrameError;
use crate::error::{BatchError, BatchResult};
use crate::geometry::space::{ModelConstraint, SpaceRequest, SpaceResolver, WireConvention};
use crate::py::support::{own_geometry_item, parse_owned_geometry_item};
use crate::py::wire_crs::{InputNamespace, SharedRowCrs, SridFrameAdmission};
use crate::{Crs, PyGeometryArray, Shape, Space, guard_epoch_frame};

const DETACHED_BATCH_ROWS: usize = 0x4000;

/// One present, fully interpreted row. The stream owns publication and derives
/// model constraints from this payload rather than trusting parallel metadata.
pub(crate) struct StreamedRow {
    pub(crate) shape: Shape,
    pub(crate) space: Space,
}

/// The attached half of a streamed row owns all data that detached parsing
/// needs. A sum type keeps missing rows from carrying a shape and present rows
/// from carrying absent metadata.
pub(crate) enum StreamedShape {
    Missing,
    Present {
        shape: Shape,
        crs: Option<Crs>,
        epoch: Option<f64>,
    },
}

/// Bulk stream row carrying a normalized SRID (`None` = CRS-free).
pub(crate) struct StreamedSridRow {
    pub(crate) shape: Shape,
    pub(crate) srid: Option<NonZeroU32>,
    pub(crate) namespace_srids: Option<crate::io::WkbNamespaceSrids>,
}

struct BulkState {
    rows: crate::array::StreamingShapes,
    first_crs: SharedRowCrs,
    epoch: EpochAgreement,
    fallback: Option<Crs>,
}

/// A first present row establishes epoch absence as well as epoch presence.
enum EpochAgreement {
    Unseen,
    Established(Option<f64>),
}

impl EpochAgreement {
    /// The agreed epoch for publication; an all-missing input has none.
    const fn value(self) -> Option<f64> {
        match self {
            Self::Unseen => None,
            Self::Established(epoch) => epoch,
        }
    }
}

impl BulkState {
    fn admit_present(
        &mut self,
        row_crs: Option<Crs>,
        epoch: Option<f64>,
        explicit_epoch: Option<f64>,
        row: usize,
        crs_context: Option<&str>,
    ) -> crate::error::Result<()> {
        if let Some(context) = crs_context {
            self.first_crs
                .admit(row_crs, self.fallback.as_ref(), row, context)?;
        }
        if let Some(explicit) = explicit_epoch
            && let Some(row_epoch) = epoch
            && !frame::epochs_equal(row_epoch, explicit)
        {
            return Err(FrameError::SharedEpoch {
                context: crs_context.unwrap_or("GeometryArray").to_owned().into(),
                index: row,
                first: Some(explicit),
                other: Some(row_epoch),
            }
            .into());
        }
        if explicit_epoch.is_none() {
            match &mut self.epoch {
                EpochAgreement::Unseen => self.epoch = EpochAgreement::Established(epoch),
                EpochAgreement::Established(first) if *first != epoch => {
                    return Err(FrameError::SharedEpoch {
                        context: crs_context.unwrap_or("GeometryArray").to_owned().into(),
                        index: row,
                        first: *first,
                        other: epoch,
                    }
                    .into());
                },
                EpochAgreement::Established(_) => {},
            }
        }
        Ok(())
    }
}

/// Consume geometry-like rows once, retaining complete native interpretation.
///
/// Python iteration and foreign snapshots stay attached. Parsing, admission
/// and payload publication run detached; missing rows impose no constraints.
pub(crate) fn stream_geometry_values<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    selected: Option<&Space>,
    declared: Option<&Space>,
) -> PyResult<PyGeometryArray> {
    let py = values.py();
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut rows = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let mut resolver = SpaceResolver::default();
    if let Some(space) = declared {
        resolver.push(space, ModelConstraint::Declared, 0, "GeometryArray source")?;
    }
    let policy = crate::io::LegacyGeoJsonCrsPolicy::Adopt(selected.and_then(Space::crs_str));
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(item.py(), row)?;
        if item.is_none() {
            rows.try_push_missing()?;
            continue;
        }
        let owned =
            own_geometry_item(&item, policy).map_err(|error| crate::note_array_row(error, row))?;
        py.detach(|| -> crate::error::Result<()> {
            let geometry = parse_owned_geometry_item(&owned, policy, selected)?;
            resolver.push(
                &geometry.frame,
                ModelConstraint::of(geometry.shape.shape()),
                row,
                "GeometryArray",
            )?;
            let shape = match std::sync::Arc::try_unwrap(geometry.shape) {
                Ok(data) => data.into_shape(),
                Err(data) => data.shape().clone(),
            };
            rows.try_push(shape)
        })
        .map_err(|error| crate::note_array_row(error.into(), row))?;
    }
    Ok(py.detach(|| rows.finish(resolver.finish(SpaceRequest::from(selected), "GeometryArray")?))?)
}

pub(crate) fn stream_bulk<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    empty_space: Space,
    declared: Option<&Space>,
    mut parse_row: impl FnMut(&Bound<'py, PyAny>, usize) -> PyResult<StreamedRow>,
) -> PyResult<PyGeometryArray> {
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut rows = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let mut resolver = SpaceResolver::default();
    if let Some(space) = declared {
        resolver.push(space, ModelConstraint::Declared, 0, "GeometryArray source")?;
    }
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(item.py(), row)?;
        if item.is_none() {
            rows.try_push_missing()?;
            continue;
        }
        let StreamedRow { shape, space } =
            parse_row(&item, row).map_err(|err| crate::note_array_row(err, row))?;
        resolver
            .push(&space, ModelConstraint::of(&shape), row, "GeometryArray")
            .map_err(|error| crate::note_array_row(error.into(), row))?;
        rows.try_push(shape)
            .map_err(|error| crate::note_array_row(error.into(), row))?;
    }
    Ok(rows.finish(resolver.finish_or_default(empty_space, "GeometryArray")?)?)
}

fn iter_detach_finalize(
    rows: crate::array::StreamingShapes,
    first_crs: SharedRowCrs,
    first_epoch: Option<f64>,
    fallback: Option<Crs>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&str>,
) -> crate::error::Result<PyGeometryArray> {
    let crs = if crs_context.is_some() {
        first_crs.into_crs(fallback)
    } else {
        fallback
    };
    let epoch = explicit_epoch.or(first_epoch);
    guard_epoch_frame(epoch, crs.as_ref())?;
    let frame = Space::new_planar(crs, epoch)?;
    rows.finish(frame)
}

struct SridBulkState {
    rows: crate::array::StreamingShapes,
    frame: SridFrameAdmission,
}

struct AcquiredChunk<T> {
    rows: Vec<(usize, T)>,
    boundary: ChunkBoundary,
}

/// What follows the owned prefix, observed before detached parsing begins.
enum ChunkBoundary {
    /// The chunk is full; acquisition may continue after parsing it.
    More,
    /// The source iterator is exhausted.
    End,
    /// This acquisition failed at the logical row after the owned prefix.
    Failed { row: usize, error: PyErr },
}

fn acquire_owned_chunk<'py, T>(
    iter: &mut impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    own_row: &mut impl FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    first_row: usize,
) -> AcquiredChunk<T> {
    let mut rows = Vec::with_capacity(DETACHED_BATCH_ROWS);
    for row in first_row..first_row.wrapping_add(DETACHED_BATCH_ROWS) {
        let Some(item) = iter.next() else {
            return AcquiredChunk {
                rows,
                boundary: ChunkBoundary::End,
            };
        };
        let item = match item {
            Ok(item) => item,
            Err(error) => {
                return AcquiredChunk {
                    rows,
                    boundary: ChunkBoundary::Failed { row, error },
                };
            },
        };
        if let Err(error) = crate::check_python_signals(item.py(), row) {
            return AcquiredChunk {
                rows,
                boundary: ChunkBoundary::Failed { row, error },
            };
        }
        let owned = match own_row(&item, row) {
            Ok(owned) => owned,
            Err(error) => {
                return AcquiredChunk {
                    rows,
                    boundary: ChunkBoundary::Failed { row, error },
                };
            },
        };
        rows.push((row, owned));
    }
    AcquiredChunk {
        rows,
        boundary: ChunkBoundary::More,
    }
}

fn process_owned_chunks<'py, T, S, Own, Parse, E>(
    py: Python<'py>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    mut own_row: Own,
    mut state: S,
    parse_chunk: Parse,
) -> PyResult<S>
where
    T: pyo3::marker::Ungil,
    S: pyo3::marker::Ungil,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(S, Vec<(usize, T)>) -> Result<S, E> + pyo3::marker::Ungil,
    E: Into<PyErr> + pyo3::marker::Ungil,
{
    let mut iter = iter;
    let mut first_row = 0;
    loop {
        let AcquiredChunk { rows, boundary } =
            acquire_owned_chunk(&mut iter, &mut own_row, first_row);
        let acquired = rows.len();
        // A failed next acquisition stays pending until this prefix has had its
        // chance to produce the earlier row error.
        if !rows.is_empty() {
            let parse = &parse_chunk;
            state = py.detach(move || parse(state, rows)).map_err(Into::into)?;
        }
        match boundary {
            ChunkBoundary::Failed { row, error } => {
                return Err(crate::note_array_row(error, row));
            },
            ChunkBoundary::End => return Ok(state),
            ChunkBoundary::More => {},
        }
        // Both callers retain every source row in `StreamingShapes`, whose
        // addressable storage bounds this ordinal before it can wrap.
        first_row = first_row.wrapping_add(acquired);
    }
}

fn parse_srid_chunk<T, Parse>(
    mut state: SridBulkState,
    chunk: Vec<(usize, T)>,
    context: &'static str,
    source: &'static str,
    parse_row: &Parse,
) -> PyResult<SridBulkState>
where
    Parse: Fn(T) -> crate::error::Result<Option<StreamedSridRow>>,
{
    for (row, owned) in chunk {
        let Some(parsed) = parse_row(owned).map_err(|error| BatchError::Row { row, error })? else {
            state
                .rows
                .try_push_missing()
                .map_err(|error| BatchError::Row { row, error })?;
            continue;
        };
        state
            .frame
            .admit_parsed_srids(
                parsed.srid,
                parsed.namespace_srids.as_deref(),
                row,
                context,
                source,
            )
            .map_err(|error| crate::note_array_row(error, row))?;
        state
            .rows
            .try_push(parsed.shape)
            .map_err(|error| BatchError::Row { row, error })?;
    }
    Ok(state)
}

fn parse_geometry_chunk<T, Parse>(
    mut state: BulkState,
    chunk: Vec<(usize, T)>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&str>,
    parse_row: &Parse,
) -> BatchResult<BulkState>
where
    Parse: Fn(T, usize) -> crate::error::Result<StreamedShape>,
{
    for (row, owned) in chunk {
        let parsed = parse_row(owned, row).map_err(|error| BatchError::Row { row, error })?;
        match parsed {
            StreamedShape::Present { shape, crs, epoch } => {
                state
                    .rows
                    .try_push(shape)
                    .map_err(|error| BatchError::Row { row, error })?;
                state
                    .admit_present(crs, epoch, explicit_epoch, row, crs_context)
                    .map_err(|error| BatchError::Row { row, error })?;
            },
            StreamedShape::Missing => {
                state
                    .rows
                    .try_push_missing()
                    .map_err(|error| BatchError::Row { row, error })?;
            },
        }
    }
    Ok(state)
}

/// One numeric-SRID import's interpretation and error context, shared by
/// concrete batches and iterators. Row SRIDs are admitted by the reader.
pub(crate) struct SridBulkImport {
    /// Fallback CRS used when the input rows do not establish one.
    pub(crate) fallback: Option<Crs>,
    /// Caller-supplied SRID meanings for the selected wire format.
    pub(crate) namespace: Option<InputNamespace>,
    /// Convention that also interprets a row's wire SRID.
    pub(crate) convention: Option<WireConvention>,
    /// Coordinate epoch required of the final frame.
    pub(crate) epoch: Option<f64>,
    /// Operation context used when a row fails admission.
    pub(crate) context: &'static str,
    /// Name of the wire SRID source in a conflict diagnostic.
    pub(crate) source: &'static str,
}

/// Acquire and parse a concrete batch in bounded detached regions.
pub(crate) fn batch_bulk_srid<'py, T, Own, Parse>(
    py: Python<'py>,
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    own_row: Own,
    import: SridBulkImport,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(T) -> crate::error::Result<Option<StreamedSridRow>> + pyo3::marker::Ungil,
{
    let SridBulkImport {
        fallback,
        namespace,
        convention,
        epoch,
        context,
        source,
    } = import;
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let state = SridBulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        frame: SridFrameAdmission::with_convention(fallback, None, namespace, convention),
    };
    let state = process_owned_chunks(py, iter, own_row, state, move |state, chunk| {
        parse_srid_chunk(state, chunk, context, source, &parse_row)
    })?;
    py.detach(move || item_detach_finalize(state.rows, state.frame, epoch))
}

/// Acquire and parse a concrete GeoJSON/polyline batch in bounded detached
/// regions. `None` rows represent missing array slots.
pub(crate) fn batch_bulk<'py, T, Own, Parse>(
    py: Python<'py>,
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    own_row: Own,
    fallback: Option<Crs>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&str>,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(T, usize) -> crate::error::Result<StreamedShape> + pyo3::marker::Ungil,
{
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let state = BulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        first_crs: SharedRowCrs::Unseen,
        epoch: EpochAgreement::Unseen,
        fallback,
    };
    let state = process_owned_chunks(py, iter, own_row, state, move |state, chunk| {
        parse_geometry_chunk(state, chunk, explicit_epoch, crs_context, &parse_row)
    })?;
    py.detach(move || {
        iter_detach_finalize(
            state.rows,
            state.first_crs,
            state.epoch.value(),
            state.fallback,
            explicit_epoch,
            crs_context,
        )
    })
    .map_err(PyErr::from)
}

/// Bulk WKT/WKB stream with numeric SRID admission. Python rows are traversed
/// attached, while owned payload parsing, SRID admission, and packing are
/// detached one row at a time.
pub(crate) fn stream_bulk_srid<'py, T, Own, Parse>(
    py: Python<'py>,
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    import: SridBulkImport,
    own_row: Own,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(T) -> crate::error::Result<StreamedSridRow> + pyo3::marker::Ungil,
{
    let SridBulkImport {
        fallback,
        namespace,
        convention,
        epoch,
        context,
        source,
    } = import;
    let mut own_row = own_row;
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut state = SridBulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        frame: SridFrameAdmission::with_convention(fallback, None, namespace, convention),
    };
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(item.py(), row)?;
        if item.is_none() {
            let SridBulkState { mut rows, frame } = state;
            let result = item
                .py()
                .detach(move || -> crate::error::Result<SridBulkState> {
                    rows.try_push_missing()?;
                    Ok(SridBulkState { rows, frame })
                });
            state = match result {
                Ok(state) => state,
                Err(error) => return Err(crate::note_array_row(error.into(), row)),
            };
            continue;
        }

        let owned = match own_row(&item, row) {
            Ok(owned) => owned,
            Err(error) => return Err(crate::note_array_row(error, row)),
        };
        let parse_row_ref = &parse_row;
        let SridBulkState {
            mut rows,
            mut frame,
        } = state;
        let result = item.py().detach(move || -> PyResult<SridBulkState> {
            let parsed = parse_row_ref(owned)?;
            frame.admit_parsed_srids(
                parsed.srid,
                parsed.namespace_srids.as_deref(),
                row,
                context,
                source,
            )?;
            rows.try_push(parsed.shape)?;
            Ok(SridBulkState { rows, frame })
        });
        state = match result {
            Ok(state) => state,
            Err(error) => return Err(crate::note_array_row(error, row)),
        };
    }

    let SridBulkState { rows, frame } = state;
    py.detach(move || item_detach_finalize(rows, frame, epoch))
}

fn item_detach_finalize(
    rows: crate::array::StreamingShapes,
    frame: SridFrameAdmission,
    epoch: Option<f64>,
) -> PyResult<PyGeometryArray> {
    let crs = frame.finish()?;
    guard_epoch_frame(epoch, crs.as_ref())?;
    let frame = Space::new_planar(crs, epoch)?;
    Ok(rows.finish(frame)?)
}
