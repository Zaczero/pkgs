//! Attached row acquisition, detached parsing and shared-frame admission.
//!
//! An acquisition failure stays pending while its already-owned prefix is
//! parsed, preserving the earlier row's error precedence.

use std::num::NonZeroU32;

use pyo3::prelude::*;

use crate::crs::frame;
use crate::crs::frame::FrameError;
use crate::error::{BatchError, BatchResult};
use crate::py::wire_crs::{SharedRowCrs, SridFrameAdmission};
use crate::{Crs, Frame, PyGeometryArray, Shape, guard_epoch_frame};

const DETACHED_BATCH_ROWS: usize = 0x4000;

pub(crate) struct StreamedRow {
    pub(crate) crs: Option<Crs>,
    pub(crate) epoch: Option<f64>,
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
}

/// Unified sink for detached row/chunk ingestion, parameterized by how each
/// format admits per-row frame metadata (`SharedRowCrs` vs `SridFrameAdmission`).
trait ChunkSink: pyo3::marker::Ungil {
    type Parsed;

    fn admit_row(&mut self, row: usize, parsed: Self::Parsed) -> crate::error::Result<()>;
    fn finish(self) -> crate::error::Result<PyGeometryArray>;
}

struct BulkState {
    rows: crate::array::StreamingShapes,
    first_crs: SharedRowCrs,
    epoch: EpochAgreement,
    fallback: Option<Crs>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&'static str>,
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
    fn new(
        row_capacity: usize,
        fallback: Option<Crs>,
        explicit_epoch: Option<f64>,
        crs_context: Option<&'static str>,
    ) -> Self {
        Self {
            rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
            first_crs: SharedRowCrs::Unseen,
            epoch: EpochAgreement::Unseen,
            fallback,
            explicit_epoch,
            crs_context,
        }
    }

    fn admit_present(
        &mut self,
        row_crs: Option<Crs>,
        epoch: Option<f64>,
        row: usize,
    ) -> crate::error::Result<()> {
        if let Some(context) = self.crs_context {
            self.first_crs
                .admit(row_crs, self.fallback.as_ref(), row, context)?;
        }
        if let Some(explicit) = self.explicit_epoch
            && let Some(row_epoch) = epoch
            && !frame::epochs_equal(row_epoch, explicit)
        {
            return Err(FrameError::SharedEpoch {
                context: self
                    .crs_context
                    .unwrap_or("GeometryArray")
                    .to_owned()
                    .into(),
                index: row,
                first: Some(explicit),
                other: Some(row_epoch),
            }
            .into());
        }
        if self.explicit_epoch.is_none() {
            match &mut self.epoch {
                EpochAgreement::Unseen => self.epoch = EpochAgreement::Established(epoch),
                EpochAgreement::Established(first) if *first != epoch => {
                    return Err(FrameError::SharedEpoch {
                        context: self
                            .crs_context
                            .unwrap_or("GeometryArray")
                            .to_owned()
                            .into(),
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

impl ChunkSink for BulkState {
    type Parsed = StreamedShape;

    fn admit_row(&mut self, row: usize, parsed: StreamedShape) -> crate::error::Result<()> {
        match parsed {
            StreamedShape::Present { shape, crs, epoch } => {
                self.rows.try_push(shape)?;
                self.admit_present(crs, epoch, row)?;
            },
            StreamedShape::Missing => {
                self.rows.try_push_missing()?;
            },
        }
        Ok(())
    }

    fn finish(self) -> crate::error::Result<PyGeometryArray> {
        iter_detach_finalize(
            self.rows,
            self.first_crs,
            self.epoch.value(),
            self.fallback,
            self.explicit_epoch,
            self.crs_context,
        )
    }
}

struct SridBulkState {
    rows: crate::array::StreamingShapes,
    frame: SridFrameAdmission,
    epoch: Option<f64>,
    context: &'static str,
    source: &'static str,
}

impl ChunkSink for SridBulkState {
    type Parsed = Option<StreamedSridRow>;

    fn admit_row(
        &mut self,
        row: usize,
        parsed: Option<StreamedSridRow>,
    ) -> crate::error::Result<()> {
        let Some(parsed) = parsed else {
            self.rows.try_push_missing()?;
            return Ok(());
        };
        self.frame
            .admit_srid(parsed.srid, row, self.context, self.source)?;
        self.rows.try_push(parsed.shape)?;
        Ok(())
    }

    fn finish(self) -> crate::error::Result<PyGeometryArray> {
        item_detach_finalize(self.rows, self.frame, self.epoch)
    }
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

fn fill_owned_chunk<'py, T>(
    iter: &mut impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    own_row: &mut impl FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    first_row: usize,
    batch_size: usize,
    chunk: &mut Vec<(usize, T)>,
) -> ChunkBoundary {
    for row in first_row..first_row.wrapping_add(batch_size) {
        let Some(item) = iter.next() else {
            return ChunkBoundary::End;
        };
        let item = match item {
            Ok(item) => item,
            Err(error) => return ChunkBoundary::Failed { row, error },
        };
        if let Err(error) = crate::check_python_signals(item.py(), row) {
            return ChunkBoundary::Failed { row, error };
        }
        let owned = match own_row(&item, row) {
            Ok(owned) => owned,
            Err(error) => return ChunkBoundary::Failed { row, error },
        };
        chunk.push((row, owned));
    }
    ChunkBoundary::More
}

/// Acquire owned Python payloads in bounded chunks, parse each chunk detached
/// by borrowing `&T`, and drop the acquired `T` values (e.g. `PyBackedBytes`/
/// `PyBackedStr`) back under the GIL while reusing the chunk `Vec` allocation.
fn run_bulk_chunks<'py, T, S, Own, Parse>(
    py: Python<'py>,
    mut iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    batch_size: usize,
    mut own_row: Own,
    mut sink: S,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil + Sync,
    S: ChunkSink,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(&T, usize) -> crate::error::Result<S::Parsed> + pyo3::marker::Ungil + Sync,
{
    let mut chunk: Vec<(usize, T)> = Vec::with_capacity(batch_size);
    let mut first_row = 0_usize;
    loop {
        let boundary = fill_owned_chunk(&mut iter, &mut own_row, first_row, batch_size, &mut chunk);
        let acquired = chunk.len();
        // A failed next acquisition stays pending until this prefix has had its
        // chance to produce the earlier row error.
        if !chunk.is_empty() {
            let slice = chunk.as_slice();
            let parse = &parse_row;
            let result = py.detach(move || -> BatchResult<S> {
                let mut sink = sink;
                for (row, owned) in slice {
                    let parsed =
                        parse(owned, *row).map_err(|error| BatchError::Row { row: *row, error })?;
                    sink.admit_row(*row, parsed)
                        .map_err(|error| BatchError::Row { row: *row, error })?;
                }
                Ok(sink)
            });
            // Drop Python-backed payloads back under the GIL while retaining capacity.
            chunk.clear();
            sink = result?;
        }
        match boundary {
            ChunkBoundary::Failed { row, error } => {
                return Err(crate::note_array_row(error, row));
            },
            ChunkBoundary::End => return py.detach(move || sink.finish()).map_err(PyErr::from),
            ChunkBoundary::More => {},
        }
        first_row = first_row.wrapping_add(acquired);
    }
}

/// Stream rows while keeping Python iteration attached and all native parsing,
/// frame admission, and storage growth detached one row at a time. `own_row`
/// must snapshot any Python-backed payload before `parse_row` receives it.
pub(crate) fn stream_bulk_owned<'py, T, Own, Parse>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    fallback: Option<Crs>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&'static str>,
    mut own_row: Own,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil + Sync,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(&T, usize) -> crate::error::Result<StreamedShape> + pyo3::marker::Ungil + Sync,
{
    let py = values.py();
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let sink = BulkState::new(row_capacity, fallback, explicit_epoch, crs_context);
    run_bulk_chunks(
        py,
        iter,
        1,
        move |item, row| {
            if item.is_none() {
                Ok(None)
            } else {
                own_row(item, row).map(Some)
            }
        },
        sink,
        move |owned, row| {
            owned
                .as_ref()
                .map_or(Ok(StreamedShape::Missing), |owned| parse_row(owned, row))
        },
    )
}

pub(crate) fn stream_bulk<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    fallback: Option<Crs>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&'static str>,
    mut parse_row: impl FnMut(
        &Bound<'py, PyAny>,
        &mut crate::array::StreamingShapes,
        usize,
    ) -> PyResult<StreamedRow>,
) -> PyResult<PyGeometryArray> {
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut state = BulkState::new(row_capacity, fallback, explicit_epoch, crs_context);
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(item.py(), row)?;
        if item.is_none() {
            state.rows.try_push_missing()?;
            continue;
        }
        let StreamedRow {
            crs: row_crs,
            epoch,
        } = parse_row(&item, &mut state.rows, row)
            .map_err(|err| crate::note_array_row(err, row))?;
        state
            .admit_present(row_crs, epoch, row)
            .map_err(|error| crate::note_array_row(error.into(), row))?;
    }
    state.finish().map_err(PyErr::from)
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
    let frame = Frame::new(crs, epoch)?;
    rows.finish(frame)
}

/// Acquire and parse a concrete batch in bounded detached regions.
pub(crate) fn batch_bulk_srid<'py, T, Own, Parse>(
    py: Python<'py>,
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    own_row: Own,
    fallback: Option<Crs>,
    epoch: Option<f64>,
    context: &'static str,
    source: &'static str,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil + Sync,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(&T) -> crate::error::Result<Option<StreamedSridRow>> + pyo3::marker::Ungil + Sync,
{
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let sink = SridBulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        frame: SridFrameAdmission::new(fallback, None),
        epoch,
        context,
        source,
    };
    run_bulk_chunks(
        py,
        iter,
        DETACHED_BATCH_ROWS,
        own_row,
        sink,
        move |owned, _row| parse_row(owned),
    )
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
    crs_context: Option<&'static str>,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil + Sync,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(&T, usize) -> crate::error::Result<StreamedShape> + pyo3::marker::Ungil + Sync,
{
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let sink = BulkState::new(row_capacity, fallback, explicit_epoch, crs_context);
    run_bulk_chunks(py, iter, DETACHED_BATCH_ROWS, own_row, sink, parse_row)
}

/// Bulk WKT/WKB stream with numeric SRID admission. Python rows are traversed
/// attached, while owned payload parsing, SRID admission, and packing are
/// detached one row at a time.
pub(crate) fn stream_bulk_srid<'py, T, Own, Parse>(
    py: Python<'py>,
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    fallback: Option<Crs>,
    epoch: Option<f64>,
    context: &'static str,
    source: &'static str,
    mut own_row: Own,
    parse_row: Parse,
) -> PyResult<PyGeometryArray>
where
    T: pyo3::marker::Ungil + Sync,
    Own: FnMut(&Bound<'py, PyAny>, usize) -> PyResult<T>,
    Parse: Fn(&T) -> crate::error::Result<StreamedSridRow> + pyo3::marker::Ungil + Sync,
{
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let sink = SridBulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        frame: SridFrameAdmission::new(fallback, None),
        epoch,
        context,
        source,
    };
    run_bulk_chunks(
        py,
        iter,
        1,
        move |item, row| {
            if item.is_none() {
                Ok(None)
            } else {
                own_row(item, row).map(Some)
            }
        },
        sink,
        move |owned, _row| owned.as_ref().map(&parse_row).transpose(),
    )
}

fn item_detach_finalize(
    rows: crate::array::StreamingShapes,
    frame: SridFrameAdmission,
    epoch: Option<f64>,
) -> crate::error::Result<PyGeometryArray> {
    let crs = frame.finish()?;
    guard_epoch_frame(epoch, crs.as_ref())?;
    let frame = Frame::new(crs, epoch)?;
    rows.finish(frame)
}
