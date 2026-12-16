//! Attached row acquisition, detached parsing and shared-frame admission.
//!
//! An acquisition failure stays pending while its already-owned prefix is
//! parsed, preserving the earlier row's error precedence.

use std::sync::Arc;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;

use crate::boundary::metadata;
use crate::crs::frame;
use crate::crs::frame::FrameError;
use crate::error::{BatchError, BatchResult};
use crate::geometry::space::{ModelConstraint, SpaceRequest, SpaceResolver};
use crate::geometry::storage::ValidityBuilder;
use crate::py::space::declared_space;
use crate::py::support::{FeaturePolicy, GeometryRow, geometry_inputs};
use crate::py::wire_crs::SharedRowCrs;
use crate::{Crs, PyGeometry, PyGeometryArray, Shape, Space, guard_epoch_frame};

pub(crate) const DETACHED_BATCH_ROWS: usize = 0x4000;

/// One present, fully interpreted row. The stream owns publication and derives
/// model constraints from this payload rather than trusting parallel metadata.
pub(crate) struct StreamedRow {
    pub(crate) shape: Shape,
    pub(crate) space: Space,
}

impl From<PyGeometry> for StreamedRow {
    fn from(geometry: PyGeometry) -> Self {
        let shape = match Arc::try_unwrap(geometry.shape) {
            Ok(data) => data.into_shape(),
            Err(data) => data.shape().clone(),
        };
        Self {
            shape,
            space: geometry.frame,
        }
    }
}

impl From<StreamedRow> for PyGeometry {
    fn from(row: StreamedRow) -> Self {
        Self::with_frame(row.shape, row.space)
    }
}

fn push_geometry_row(
    rows: &mut crate::array::StreamingShapes,
    resolver: &mut SpaceResolver,
    row: usize,
    parsed: GeometryRow<StreamedRow>,
) -> crate::error::Result<()> {
    match parsed {
        GeometryRow::Present(StreamedRow { shape, space }) => {
            resolver.push(&space, ModelConstraint::of(&shape), row, "GeometryArray")?;
            rows.try_push(shape)
        },
        GeometryRow::Missing(space) => {
            if let Some(space) = space {
                resolver.push(&space, ModelConstraint::Declared, row, "GeometryArray")?;
            }
            rows.try_push_missing()
        },
    }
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

/// Capture each Python value before advancing its provider. Only concrete
/// batches may read ahead; an arbitrary iterator stops on the first bad row.
/// Both routes admit metadata and payloads in logical order, including nulls.
pub(crate) fn consume_geometry_rows<'py, S, T>(
    py: Python<'_>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    batch_capacity: Option<usize>,
    policy: FeaturePolicy,
    selected: Option<&Space>,
    state: S,
    admit: impl Fn(&mut S, usize, GeometryRow<T>) -> crate::error::Result<()> + pyo3::marker::Ungil,
) -> PyResult<S>
where
    S: pyo3::marker::Ungil,
    T: From<PyGeometry> + From<StreamedRow>,
{
    let mut srids = crate::io::EpsgSrids::default();
    consume_owned_rows(
        py,
        geometry_inputs(iter, batch_capacity),
        batch_capacity,
        |item| item.capture(policy),
        state,
        move |state, row, owned| {
            let geometry = match owned {
                Some(owned) => owned.parse_row(selected, &mut srids)?,
                None => GeometryRow::Missing(None),
            };
            Ok(admit(state, row, geometry)?)
        },
    )
}

/// Acquire payloads while attached. Both streams and concrete batches publish
/// to the same consumer in logical row order, including gaps between payloads.
pub(crate) fn consume_owned_rows<'py, I, T, S>(
    py: Python<'_>,
    iter: impl Iterator<Item = PyResult<I>>,
    batch_capacity: Option<usize>,
    capture: impl Fn(&I) -> PyResult<Option<T>>,
    mut state: S,
    mut admit: impl FnMut(&mut S, usize, Option<&mut T>) -> PyResult<()> + pyo3::marker::Ungil,
) -> PyResult<S>
where
    I: AsRef<Bound<'py, PyAny>>,
    T: pyo3::marker::Ungil,
    S: pyo3::marker::Ungil,
{
    let mut push = move |state: &mut S, row, owned: Option<&mut T>| {
        admit(state, row, owned).map_err(|error| crate::note_array_row(error, row))
    };
    if let Some(capacity) = batch_capacity {
        return process_owned_chunks(
            py,
            iter,
            capacity,
            |item, _| capture(item),
            state,
            move |mut state, first, chunk| -> PyResult<S> {
                for (row, owned) in (first..).zip(chunk) {
                    push(&mut state, row, owned.as_mut())?;
                }
                Ok(state)
            },
        );
    }
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(py, row)?;
        let owned = capture(&item).map_err(|error| crate::note_array_row(error, row))?;
        match owned {
            Some(mut owned) => py.detach(|| push(&mut state, row, Some(&mut owned)))?,
            None => push(&mut state, row, None)?,
        }
    }
    Ok(state)
}

pub(crate) fn stream_geometry_values<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    selected: Option<&Space>,
    declared: Option<&Space>,
    policy: FeaturePolicy,
) -> PyResult<PyGeometryArray> {
    let py = values.py();
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let rows = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let resolver = metadata::member_resolver(
        SpaceRequest::from(selected),
        declared,
        "GeometryArray source",
    )?;
    let (rows, resolver) = consume_geometry_rows(
        py,
        iter,
        crate::is_concrete_batch(values)?.then_some(row_capacity),
        policy,
        selected,
        (rows, resolver),
        |(rows, resolver), row, parsed| push_geometry_row(rows, resolver, row, parsed),
    )?;
    Ok(py.detach(|| rows.finish(resolver.finish("GeometryArray")?))?)
}

/// Native operands admit only geometry values and missing rows. Resolve
/// each constraint before asking a provider for the next row. Retain only
/// present shape owners, then pack once without Python attached.
pub(crate) fn native_geometry_rows<'py>(
    values: &Bound<'py, PyAny>,
    iter: impl Iterator<Item = PyResult<Bound<'py, PyAny>>>,
    validate: impl Fn(&Shape, usize) -> PyResult<()>,
) -> PyResult<PyGeometryArray> {
    let capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut resolver = metadata::member_resolver(
        SpaceRequest::Infer,
        declared_space(values),
        "GeometryArray source",
    )?;
    let mut present = Vec::with_capacity(capacity);
    let mut validity = ValidityBuilder::with_capacity(capacity);
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(values.py(), row)?;
        if item.is_none() {
            validity.push(false);
            continue;
        }
        let geometry = crate::exact_geometry(&item).ok_or_else(|| {
            crate::note_array_row(
                PyTypeError::new_err("iterable rows must be Geometry or None"),
                row,
            )
        })?;
        let shape = geometry.shape.shape();
        validate(shape, row).map_err(|error| crate::note_array_row(error, row))?;
        metadata::admit_member(&mut resolver, geometry, row, "GeometryArray")?;
        present.push(Arc::clone(&geometry.shape));
        validity.push(true);
    }
    let space = resolver.finish("GeometryArray")?;
    Ok(values.py().detach(move || {
        let mut rows = crate::array::StreamingShapes::with_capacity(0, present.len());
        for data in present {
            rows.try_push_shape_ref(data.shape())?;
        }
        let dense = rows.finish(space)?;
        match validity.finish() {
            Some(mask) => PyGeometryArray::scatter_present_rows(&dense, mask),
            None => Ok(dense),
        }
    })?)
}

pub(crate) fn stream_bulk<'py, I: AsRef<Bound<'py, PyAny>>>(
    row_capacity: usize,
    iter: impl Iterator<Item = PyResult<I>>,
    empty_space: Space,
    declared: Option<&Space>,
    mut parse_row: impl FnMut(&I, usize) -> PyResult<GeometryRow<StreamedRow>>,
) -> PyResult<PyGeometryArray> {
    let mut rows = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let mut resolver =
        metadata::member_resolver(SpaceRequest::Infer, declared, "GeometryArray source")?;
    for (row, item) in iter.enumerate() {
        let item = item?;
        crate::check_python_signals(item.as_ref().py(), row)?;
        let parsed = if item.as_ref().is_none() {
            GeometryRow::Missing(None)
        } else {
            parse_row(&item, row).map_err(|err| crate::note_array_row(err, row))?
        };
        push_geometry_row(&mut rows, &mut resolver, row, parsed)
            .map_err(|error| BatchError::Row { row, error })?;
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

/// Each slot represents one logical row, including missing values. Capture a
/// bounded prefix and parse it before reporting any later acquisition error.
fn process_owned_chunks<'py, I: AsRef<Bound<'py, PyAny>>, T, S, Own, Parse, E>(
    py: Python<'_>,
    iter: impl Iterator<Item = PyResult<I>>,
    capacity: usize,
    mut own_row: Own,
    mut state: S,
    mut parse_chunk: Parse,
) -> PyResult<S>
where
    T: pyo3::marker::Ungil,
    S: pyo3::marker::Ungil,
    Own: FnMut(&I, usize) -> PyResult<T>,
    Parse: FnMut(S, usize, &mut Vec<T>) -> Result<S, E> + pyo3::marker::Ungil,
    E: Into<PyErr> + pyo3::marker::Ungil,
{
    let mut iter = iter.enumerate();
    let mut rows = Vec::with_capacity(capacity.min(DETACHED_BATCH_ROWS));
    let mut first = 0;
    loop {
        let prefix = iter
            .by_ref()
            .take(DETACHED_BATCH_ROWS)
            .try_for_each(|(row, item)| {
                let captured = item.and_then(|item| {
                    crate::check_python_signals(item.as_ref().py(), row)?;
                    own_row(&item, row)
                });
                rows.push(captured.map_err(|error| (row, error))?);
                Ok::<_, (usize, PyErr)>(())
            });
        let count = rows.len();
        if count != 0 {
            // Borrow so Python-backed payloads drop while attached, not via
            // the deferred reference pool on every decoded row.
            state = py
                .detach(|| parse_chunk(state, first, &mut rows))
                .map_err(Into::into)?;
        }
        prefix.map_err(|(row, error)| crate::note_array_row(error, row))?;
        if count < DETACHED_BATCH_ROWS {
            return Ok(state);
        }
        rows.clear();
        first = first.wrapping_add(count);
    }
}

fn parse_geometry_chunk<T, Parse>(
    mut state: BulkState,
    first: usize,
    chunk: &mut Vec<T>,
    explicit_epoch: Option<f64>,
    crs_context: Option<&str>,
    parse_row: &Parse,
) -> BatchResult<BulkState>
where
    Parse: Fn(T, usize) -> crate::error::Result<StreamedShape>,
{
    for (row, owned) in (first..).zip(chunk.drain(..)) {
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

/// Acquire and parse a concrete GeoJSON/polyline batch in bounded detached
/// regions. `None` rows represent missing array slots.
pub(crate) fn batch_bulk<'py, T, Own, Parse>(
    py: Python<'py>,
    row_capacity: usize,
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
    let state = BulkState {
        rows: crate::array::StreamingShapes::with_capacity(0, row_capacity),
        first_crs: SharedRowCrs::Unseen,
        epoch: EpochAgreement::Unseen,
        fallback,
    };
    let state = process_owned_chunks(
        py,
        iter,
        row_capacity,
        own_row,
        state,
        move |state, first, chunk| {
            parse_geometry_chunk(state, first, chunk, explicit_epoch, crs_context, &parse_row)
        },
    )?;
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
