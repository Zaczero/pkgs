//! Borrow an existing memoryview or acquire a fresh export from a buffer provider.
use std::borrow::Cow;

use pyo3::prelude::*;
use pyo3::types::PyMemoryView;

pub(crate) fn view<'a, 'py>(
    value: &'a Bound<'py, PyAny>,
) -> PyResult<Cow<'a, Bound<'py, PyMemoryView>>> {
    // An existing view already holds the export. Avoid creating a sibling view:
    // concurrent sibling creation can fail on free-threaded CPython.
    value.cast_exact::<PyMemoryView>().map_or_else(
        |_| PyMemoryView::from(value).map(Cow::Owned),
        |view| Ok(Cow::Borrowed(view)),
    )
}
