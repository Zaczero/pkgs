//! Ownership transfer for fresh Arrow capsules and visibility of nested column values.
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use arrow_array::{Array as _, ArrayRef, BooleanArray, UInt64Array, make_array};
use arrow_schema::{ArrowError, Field};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

pub(crate) fn take_schema(capsule: &Bound<'_, PyCapsule>) -> PyResult<FFI_ArrowSchema> {
    let ptr = capsule
        .pointer_checked(Some(c"arrow_schema"))?
        .cast::<FFI_ArrowSchema>();
    // SAFETY: a conforming producer supplied a fresh, exclusively owned shell. Moving it
    // clears the capsule's release callback; the returned RAII owner releases on this thread.
    unsafe {
        if ptr.as_ref().release().is_none() {
            return Err(PyValueError::new_err("Arrow schema already consumed"));
        }
        Ok(FFI_ArrowSchema::from_raw(ptr.as_ptr()))
    }
}

/// Move an Arrow export into an owning array. The producer's shell stays released even on failure.
/// The live shell must describe buffers matching `schema` under the Arrow C Data Interface.
unsafe fn import_array(
    shell: &mut FFI_ArrowArray,
    schema: &FFI_ArrowSchema,
) -> Result<ArrayRef, ArrowError> {
    if shell.is_released() {
        return Err(ArrowError::CDataInterface(
            "Arrow array already consumed".into(),
        ));
    }
    let owner = std::mem::replace(shell, FFI_ArrowArray::empty());
    // SAFETY: the caller establishes ABI validity and matching layout; owner now holds the release callback.
    unsafe { from_ffi(owner, schema) }.map(make_array)
}

pub(super) type Capsules<'py> = (Bound<'py, PyCapsule>, Bound<'py, PyCapsule>);

pub(crate) fn take_column(
    schema: &Bound<'_, PyCapsule>,
    array: &Bound<'_, PyCapsule>,
) -> PyResult<(FFI_ArrowSchema, ArrayRef)> {
    let s = take_schema(schema)?;
    let a = array
        .pointer_checked(Some(c"arrow_array"))?
        .cast::<FFI_ArrowArray>();
    // SAFETY: the caller supplied a fresh pair from one conforming exporter and keeps its buffers quiescent.
    let arr = unsafe { import_array(&mut *a.as_ptr(), &s) }
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok((s, arr))
}
pub(super) fn capsules<'py>(
    py: Python<'py>,
    array: &dyn arrow_array::Array,
) -> PyResult<Capsules<'py>> {
    let schema = FFI_ArrowSchema::try_from(&Field::new("", array.data_type().clone(), true))
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok((
        PyCapsule::new_with_value(py, schema, c"arrow_schema")?,
        PyCapsule::new_with_value(py, FFI_ArrowArray::new(&array.to_data()), c"arrow_array")?,
    ))
}
/// A parent mask for rebuilding the container, and indices for selecting only logically visible child slots.
/// No selector is needed for a parent without NULLs. Index width does not limit the column length.
#[pyfunction]
pub(crate) fn parent_selection<'py>(
    py: Python<'py>,
    schema: &Bound<'py, PyCapsule>,
    array: &Bound<'py, PyCapsule>,
) -> PyResult<Option<(Capsules<'py>, Capsules<'py>)>> {
    let (_, values) = take_column(schema, array)?;
    let Some(nulls) = values.nulls().filter(|n| n.null_count() != 0) else {
        return Ok(None);
    };
    let mask = BooleanArray::new(!nulls.inner(), None);
    let indices = UInt64Array::new((0..values.len() as u64).collect(), Some(nulls.clone()));
    Ok(Some((capsules(py, &mask)?, capsules(py, &indices)?)))
}
#[cfg(test)]
mod tests {
    use arrow_array::LargeStringArray;

    use super::*;

    #[test]
    fn imported_slice_outlives_both_export_shells() {
        let imported = {
            let values =
                LargeStringArray::from(vec![Some("discard"), None, Some("kept")]).slice(1, 2);
            let schema = FFI_ArrowSchema::try_from(values.data_type()).expect("string schema");
            let mut shell = FFI_ArrowArray::new(&values.to_data());
            // SAFETY: both exports are from `values`, which no caller mutates.
            let imported = unsafe { import_array(&mut shell, &schema) }.expect("matching pair");
            assert!(shell.is_released());
            // SAFETY: a released shell has no live buffers and must not be consumed again.
            let reuse = unsafe { import_array(&mut shell, &schema) }.expect_err("one-shot import");
            assert!(matches!(reuse, ArrowError::CDataInterface(_)));
            imported
        };
        let array = imported
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .expect("string layout");
        assert_eq!(array.len(), 2);
        assert!(array.is_null(0));
        assert_eq!(array.value(1), "kept");
    }
}
