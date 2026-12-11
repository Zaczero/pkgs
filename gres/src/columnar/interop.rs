//! Ownership transfer for fresh Arrow capsules and visibility of nested column values.
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use arrow_array::{Array as _, ArrayRef, BooleanArray, UInt64Array, make_array};
use arrow_schema::Field;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use pyo3_extra::capsule::take_if_live;

pub(crate) fn take_schema(capsule: &Bound<'_, PyCapsule>) -> PyResult<FFI_ArrowSchema> {
    // SAFETY: the named capsule from a conforming producer holds a stable Arrow
    // schema. Inspection and replacement are callback-free; empty has no owner.
    unsafe {
        take_if_live(
            capsule,
            c"arrow_schema",
            |s| s.release().is_some(),
            FFI_ArrowSchema::empty(),
        )
    }?
    .ok_or_else(|| PyValueError::new_err("Arrow schema already consumed"))
}

pub(super) type Capsules<'py> = (Bound<'py, PyCapsule>, Bound<'py, PyCapsule>);

pub(crate) fn take_column(
    schema: &Bound<'_, PyCapsule>,
    array: &Bound<'_, PyCapsule>,
) -> PyResult<(FFI_ArrowSchema, ArrayRef)> {
    let s = take_schema(schema)?;
    // SAFETY: same ownership contract as the schema; empty is a released shell.
    let owner = unsafe {
        take_if_live(
            array,
            c"arrow_array",
            |a| !a.is_released(),
            FFI_ArrowArray::empty(),
        )
    }?
    .ok_or_else(|| PyValueError::new_err("C Data interface error: Arrow array already consumed"))?;
    // SAFETY: the pair comes from one conforming exporter with quiescent buffers.
    // Conversion (including release on failure) runs after the transfer unlocks.
    let arr = unsafe { from_ffi(owner, &s) }.map(make_array)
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
        Python::initialize();
        let imported = Python::attach(|py| {
            let values =
                LargeStringArray::from(vec![Some("discard"), None, Some("kept")]).slice(1, 2);
            let (schema, array) = capsules(py, &values).expect("export");
            let (_, imported) = take_column(&schema, &array).expect("matching pair");
            drop(take_schema(&schema).expect_err("consumed schema capsule must fail"));
            let (fresh_schema, _) = capsules(py, &values).expect("fresh schema");
            drop(take_column(&fresh_schema, &array).expect_err("consumed array capsule must fail"));
            imported
        });
        let array = imported
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .expect("string layout");
        assert_eq!(array.len(), 2);
        assert!(array.is_null(0));
        assert_eq!(array.value(1), "kept");
    }
}
