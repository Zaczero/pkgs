//! Immutable chunked Arrow columns and composed row selections.

use std::sync::Arc;

use arrow_array::types::{ArrowPrimitiveType, Float16Type};
use arrow_buffer::ArrowNativeType;
use arrow_data::ArrayData;
use arrow_schema::DataType;
use numpy::{Element, IntoPyArray as _};
use pyo3::IntoPyObjectExt as _;
use pyo3::exceptions::{PyIndexError, PyTypeError};
use pyo3::marker::Ungil;
use pyo3::prelude::*;
use pyo3::types::PyTuple;

use super::admitted::{AdmittedArrowSchema, AdmittedDictionary};
use super::attribute_values;
use super::values::{OwnedArrowArray, arrow_error, normalize_offset};
use crate::geometry::storage::{RowSelection, row_selection_from_logical_rows};
use crate::py::errors::GeometryError;
use crate::py::numpy::bool_array;
use crate::py::row::{RowIndexOrSlice, parse_row_index_or_slice, slice_row_indices};

mod encoded;
mod selection;

/// Select one admitted cell without expanding its encoded descendants.
pub(super) fn scalar_window(data: &ArrayData, index: usize, detach: bool) -> PyResult<ArrayData> {
    if !detach && selection::can_slice(data, index) {
        return Ok(data.slice(index, 1));
    }
    let rows = index..index.saturating_add(1);
    let normalized = normalize_offset(data).map_err(|error| arrow_error(&error))?;
    encoded::gather(&normalized, std::slice::from_ref(&rows), detach)
        .map_err(|error| arrow_error(&error))
}

type PyArrowChunks = (Vec<Py<OwnedArrowArray>>, Vec<selection::ChunkSlice>);
type NumericBuffers = (Py<PyAny>, Py<PyAny>);

#[pyclass(
    name = "_ArrowColumn",
    module = "gometry._lib",
    frozen,
    sequence,
    immutable_type
)]
#[derive(Clone)]
pub(crate) struct OwnedArrowColumn {
    schema: Arc<AdmittedArrowSchema>,
    chunks: Arc<[ArrayData]>,
    ends: Arc<[usize]>,
    selection: RowSelection,
}

impl OwnedArrowColumn {
    pub(super) fn from_chunks(
        schema: Arc<AdmittedArrowSchema>,
        chunks: Vec<ArrayData>,
    ) -> PyResult<Self> {
        let mut length = 0_usize;
        let mut ends = Vec::with_capacity(chunks.len());
        for chunk in &chunks {
            length = length
                .checked_add(chunk.len())
                .ok_or_else(|| GeometryError::new_err("Arrow column length overflow"))?;
            ends.push(length);
        }
        Ok(Self {
            schema,
            chunks: chunks.into(),
            ends: ends.into(),
            selection: RowSelection::Identity,
        })
    }

    /// Columns freshly extracted from an owned record batch have no row selection.
    pub(super) fn batch(&self) -> PyResult<(&Arc<AdmittedArrowSchema>, &[ArrayData])> {
        if !self.selection.is_identity() {
            return Err(PyTypeError::new_err("expected an unselected Arrow batch"));
        }
        Ok((&self.schema, &self.chunks))
    }

    fn physical_len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    fn selected(&self, rows: impl IntoIterator<Item = usize>) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            chunks: Arc::clone(&self.chunks),
            ends: Arc::clone(&self.ends),
            selection: row_selection_from_logical_rows(
                self.selection.as_deref(),
                self.physical_len(),
                rows,
            ),
        }
    }

    pub(crate) fn select(&self, selection: &RowSelection) -> Self {
        let selection = if selection.is_identity() {
            self.selection.clone()
        } else if self.selection.is_identity() {
            selection.clone()
        } else {
            row_selection_from_logical_rows(
                self.selection.as_deref(),
                self.physical_len(),
                (0..selection.as_deref().len(self.__len__()))
                    .map(|index| selection.as_deref().physical(index)),
            )
        };
        Self {
            schema: Arc::clone(&self.schema),
            chunks: Arc::clone(&self.chunks),
            ends: Arc::clone(&self.ends),
            selection,
        }
    }

    pub(crate) fn materialize(&self) -> PyResult<Self> {
        let chunks = self
            .detached_chunks()
            .map_err(|error| arrow_error(&error))?;
        Self::from_chunks(Arc::clone(&self.schema), chunks)
    }

    /// Read a logical cell without Python index conversion. The caller's row
    /// count need not match this column's length.
    pub(crate) fn get_cell(&self, py: Python<'_>, index: usize) -> PyResult<Py<PyAny>> {
        if index >= self.__len__() {
            return Err(PyIndexError::new_err("Arrow column index out of range"));
        }
        self.cell(py, index)
    }

    #[expect(
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        reason = "the admitted selection maps the checked logical index into a nonempty chunk range"
    )]
    fn chunk_index(&self, physical: usize) -> (usize, usize) {
        let chunk_index = self.ends.partition_point(|end| *end <= physical);
        let start = if chunk_index == 0 {
            0
        } else {
            self.ends[chunk_index - 1]
        };
        (chunk_index, physical - start)
    }

    fn location(&self, index: usize) -> (&ArrayData, usize) {
        let (chunk, offset) = self.chunk_index(self.selection.as_deref().physical(index));
        (
            self.chunks.get(chunk).expect("admitted Arrow chunk"),
            offset,
        )
    }

    fn cell(&self, py: Python<'_>, index: usize) -> PyResult<Py<PyAny>> {
        let (data, offset) = self.location(index);
        attribute_values::cell(py, data, &self.schema, offset, true)
    }

    fn publish_chunks(
        slf: &Bound<'_, Self>,
        slices: Option<&mut Vec<selection::ChunkSlice>>,
    ) -> PyResult<Vec<Py<OwnedArrowArray>>> {
        let py = slf.py();
        let owner = slf.clone().unbind();
        let chunk = |py: Python<'_>, data| {
            Py::new(py, OwnedArrowArray {
                schema: Arc::clone(&owner.get().schema),
                data,
            })
        };
        if owner.get().selection.is_identity() {
            return owner
                .get()
                .chunks
                .iter()
                .map(|data| chunk(py, data.clone()))
                .collect();
        }
        py.detach(|| {
            let chunks = owner
                .get()
                .export_chunks(slices)
                .map_err(|error| arrow_error(&error))?;
            Python::attach(|py| chunks.into_iter().map(|data| chunk(py, data)).collect())
        })
    }

    /// Give a writable dataframe its own selected values and missing mask.
    /// Never expose unselected rows or the payload hidden behind a null bit.
    fn numbers<T: ArrowNativeType + Element + Ungil>(
        slf: &Bound<'_, Self>,
    ) -> PyResult<NumericBuffers> {
        let py = slf.py();
        let owner = slf.clone().unbind();
        let (values, missing) = py.detach(|| {
            let column = owner.get();
            let len = column.__len__();
            let mut values = Vec::with_capacity(len);
            let mut missing = Vec::with_capacity(len);
            for row in 0..len {
                let (data, offset) = column.location(row);
                let null = data.is_null(offset);
                missing.push(null);
                values.push(if null {
                    T::default()
                } else {
                    *data
                        .buffer::<T>(0)
                        .get(offset)
                        .expect("admitted primitive value")
                });
            }
            (values, missing)
        });
        Ok((
            values.try_into_pyarray(py)?.into_any().unbind(),
            bool_array(py, missing)?,
        ))
    }
}

#[pymethods]
impl OwnedArrowColumn {
    fn __len__(&self) -> usize {
        self.selection.as_deref().len(self.physical_len())
    }

    fn __getitem__(&self, py: Python<'_>, index: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        match parse_row_index_or_slice(index, self.__len__(), "Arrow column")? {
            RowIndexOrSlice::Index(index) => self.cell(py, index),
            RowIndexOrSlice::Slice {
                start, step, count, ..
            } => Ok(Py::new(py, self.selected(slice_row_indices(start, step, count)))?.into_any()),
        }
    }

    #[pyo3(name = "_take")]
    fn take(&self, indices: &Bound<'_, PyTuple>) -> PyResult<Self> {
        let len = self.__len__();
        let rows = indices
            .iter()
            .map(|value| {
                let index = value.extract::<usize>()?;
                if index >= len {
                    return Err(PyIndexError::new_err("Arrow column index out of range"));
                }
                Ok(index)
            })
            .collect::<PyResult<Vec<_>>>()?;
        Ok(self.selected(rows))
    }

    #[pyo3(name = "_materialize")]
    fn materialize_python(slf: &Bound<'_, Self>) -> PyResult<Py<Self>> {
        let owner = slf.clone().unbind();
        slf.py().detach(|| {
            let output = owner.get().materialize()?;
            Python::attach(|py| Py::new(py, output))
        })
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let detached = Self::materialize_python(slf)?;
        let detached = detached.get();
        let schema = super::state::schema_to_python(py, &detached.schema)?;
        let chunks = super::state::chunks_to_python(py, &detached.chunks)?;
        let restore = py
            .import("gometry._lib")?
            .getattr("_restore_arrow_column")?;
        (restore, (schema, PyTuple::new(py, chunks)?)).into_py_any(py)
    }

    /// Expose rows in logical order. Consumers never need a second index vector.
    #[pyo3(name = "_chunks")]
    fn chunks(slf: &Bound<'_, Self>) -> PyResult<Vec<Py<OwnedArrowArray>>> {
        Self::publish_chunks(slf, None)
    }

    /// Empty slices mean the arrays are already in logical order.
    #[pyo3(name = "_pyarrow_chunks")]
    fn pyarrow_chunks(slf: &Bound<'_, Self>) -> PyResult<PyArrowChunks> {
        let mut slices = Vec::new();
        let arrays = Self::publish_chunks(slf, Some(&mut slices))?;
        Ok((arrays, slices))
    }

    #[pyo3(name = "_validate_feature_type")]
    fn validate_feature_type(&self, path: &str) -> PyResult<()> {
        validate_feature_schema(&self.schema, path)
    }

    #[pyo3(name = "_numeric_buffers")]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only primitive types supported by nullable pandas number arrays use these buffers"
    )]
    fn numeric_buffers(slf: &Bound<'_, Self>) -> PyResult<Option<NumericBuffers>> {
        let data = slf.get().chunks.first().expect("Arrow column has a schema");
        let buffers = match data.data_type() {
            DataType::Int8 => Self::numbers::<i8>(slf),
            DataType::Int16 => Self::numbers::<i16>(slf),
            DataType::Int32 => Self::numbers::<i32>(slf),
            DataType::Int64 => Self::numbers::<i64>(slf),
            DataType::UInt8 => Self::numbers::<u8>(slf),
            DataType::UInt16 => Self::numbers::<u16>(slf),
            DataType::UInt32 => Self::numbers::<u32>(slf),
            DataType::UInt64 => Self::numbers::<u64>(slf),
            DataType::Float32 => Self::numbers::<f32>(slf),
            DataType::Float64 => Self::numbers::<f64>(slf),
            _ => return Ok(None),
        }?;
        Ok(Some(buffers))
    }

    #[pyo3(name = "_validate_ids")]
    fn validate_ids(&self) -> PyResult<()> {
        validate_feature_schema(&self.schema, "ids")?;
        let data_type = self
            .chunks
            .first()
            .expect("Arrow column has an admitted schema")
            .data_type();
        validate_id_type(data_type)?;
        validate_id_values(data_type, (0..self.__len__()).map(|row| self.location(row)))
    }
}

pub(super) fn validate_id_type(data_type: &DataType) -> PyResult<()> {
    if !id_type(data_type) {
        return Err(PyTypeError::new_err(
            "Arrow feature IDs must be strings, numbers, or null",
        ));
    }
    Ok(())
}

pub(super) fn validate_id_values<'a>(
    data_type: &DataType,
    mut cells: impl Iterator<Item = (&'a ArrayData, usize)>,
) -> PyResult<()> {
    if id_float_type(data_type) && cells.any(|(data, offset)| !finite_id(data, offset)) {
        return Err(GeometryError::new_err("numeric feature IDs must be finite"));
    }
    Ok(())
}

pub(super) fn validate_feature_schema(schema: &AdmittedArrowSchema, path: &str) -> PyResult<()> {
    if schema.extension_name()?.is_some() {
        return Err(PyTypeError::new_err(format!(
            "{path}: unsupported Arrow extension value"
        )));
    }
    if let AdmittedDictionary::Captured(dictionary) = &schema.dictionary {
        validate_feature_schema(dictionary, path)?;
    }
    for child in schema.children.iter() {
        validate_feature_schema(child, &format!("{path}.{}", child.name()))?;
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only the enumerated scalar Arrow families can represent feature IDs"
)]
fn id_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => true,
        DataType::Dictionary(_, values) => id_type(values),
        _ => false,
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "non-floating Arrow types need no finite-value scan"
)]
fn id_float_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::Dictionary(_, values) => id_float_type(values),
        _ => false,
    }
}

#[expect(
    clippy::indexing_slicing,
    clippy::wildcard_enum_match_arm,
    reason = "bounds are checked before reading validated buffers; only floating and dictionary values need further inspection"
)]
fn finite_id(data: &ArrayData, index: usize) -> bool {
    if index >= data.len() {
        return false;
    }
    if data.is_null(index) {
        return true;
    }
    match data.data_type() {
        DataType::Float16 => data.buffer::<<Float16Type as ArrowPrimitiveType>::Native>(0)[index]
            .to_f32()
            .is_finite(),
        DataType::Float32 => data.buffer::<f32>(0)[index].is_finite(),
        DataType::Float64 => data.buffer::<f64>(0)[index].is_finite(),
        DataType::Dictionary(key, _) => {
            let index = match key.as_ref() {
                DataType::Int8 => usize::try_from(data.buffer::<i8>(0)[index]).ok(),
                DataType::Int16 => usize::try_from(data.buffer::<i16>(0)[index]).ok(),
                DataType::Int32 => usize::try_from(data.buffer::<i32>(0)[index]).ok(),
                DataType::Int64 => usize::try_from(data.buffer::<i64>(0)[index]).ok(),
                DataType::UInt8 => Some(usize::from(data.buffer::<u8>(0)[index])),
                DataType::UInt16 => Some(usize::from(data.buffer::<u16>(0)[index])),
                DataType::UInt32 => usize::try_from(data.buffer::<u32>(0)[index]).ok(),
                DataType::UInt64 => usize::try_from(data.buffer::<u64>(0)[index]).ok(),
                _ => None,
            };
            index.is_some_and(|index| {
                data.child_data()
                    .first()
                    .is_some_and(|values| finite_id(values, index))
            })
        },
        _ => true,
    }
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_classes!(module; OwnedArrowColumn);
    Ok(())
}
