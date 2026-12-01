//! Admit flat carriers and traverse rectangular Python lists without staging their elements.
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyList, PyTuple, PyType};

use super::{MAX_DIMENSIONS, Shape, input_error};

enum Storage<'py> {
    Flat(Bound<'py, PyTuple>),
    Nested(Bound<'py, PyList>),
}
pub(crate) struct ArrayInput<'py> {
    pub(crate) dimensions: Vec<i32>,
    pub(crate) bounds: Vec<i32>,
    storage: Storage<'py>,
}
const ARRAY_INPUT: &str = "array input requires a list, tuple, set, NumPy array or gres.Array";

impl<'py> ArrayInput<'py> {
    pub(crate) fn admit(value: &Bound<'py, PyAny>) -> PyResult<Self> {
        static ARRAY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        if let Ok(list) = value.cast::<PyList>() {
            let dimensions = list_dimensions(list)?;
            let bounds = vec![1; dimensions.len()];
            Ok(Self {
                dimensions,
                bounds,
                storage: Storage::Nested(list.clone()),
            })
        } else if value.is_instance(ARRAY.import(value.py(), "gres._array", "Array")?)? {
            let values = value
                .getattr(pyo3::intern!(value.py(), "values"))?
                .cast_into::<PyTuple>()?;
            let shape = Shape::new(
                value
                    .getattr(pyo3::intern!(value.py(), "dimensions"))?
                    .extract()?,
                value
                    .getattr(pyo3::intern!(value.py(), "lower_bounds"))?
                    .extract()?,
                values.len(),
            )
            .map_err(input_error)?;
            Ok(Self {
                dimensions: shape.dimensions,
                bounds: shape.bounds,
                storage: Storage::Flat(values),
            })
        } else if value.is_instance_of::<PyTuple>()
            || value.is_instance_of::<pyo3::types::PySet>()
            || value.is_instance_of::<pyo3::types::PyFrozenSet>()
        {
            // A tuple or set supplies the outer dimension as a list would.
            let items = value.try_iter()?.collect::<PyResult<Vec<_>>>()?;
            Self::admit(PyList::new(value.py(), items)?.as_any())
        } else if !value.is_instance_of::<pyo3::types::PyString>()
            && let Ok(tolist) = value.getattr(pyo3::intern!(value.py(), "tolist"))
        {
            // NumPy arrays and pandas Series convert to nested lists of Python scalars.
            let list = tolist.call0()?;
            if list.is_instance_of::<PyList>() {
                Self::admit(&list)
            } else {
                Err(input_error(ARRAY_INPUT))
            }
        } else {
            Err(input_error(ARRAY_INPUT))
        }
    }
    pub(crate) fn visit(
        &self,
        mut visit: impl FnMut(&Bound<'py, PyAny>) -> PyResult<()>,
    ) -> PyResult<()> {
        match &self.storage {
            Storage::Flat(values) => {
                for v in values.iter() {
                    visit(&v)?;
                }
                Ok(())
            },
            Storage::Nested(list) => visit_list(list, &self.dimensions, &mut visit),
        }
    }
}
/// Identify rectangular list dimensions along the first branch; every other branch must match.
fn list_dimensions(root: &Bound<'_, PyList>) -> PyResult<Vec<i32>> {
    let mut dimensions = Vec::new();
    let mut list = root.clone();
    loop {
        if dimensions.len() == MAX_DIMENSIONS {
            return Err(input_error("array exceeds PostgreSQL's maximum rank"));
        }
        let len = list.len();
        dimensions.push(i32::try_from(len).map_err(|_| input_error("array axis exceeds int32"))?);
        if len == 0 {
            break;
        }
        let item = list.get_item(0).map_err(|_| changed_axis())?;
        let Ok(child) = item.cast_into::<PyList>() else {
            break;
        };
        list = child;
    }
    Ok(dimensions)
}
fn visit_list<'py>(
    list: &Bound<'py, PyList>,
    dimensions: &[i32],
    visit: &mut impl FnMut(&Bound<'py, PyAny>) -> PyResult<()>,
) -> PyResult<()> {
    let (&n, tail) = dimensions.split_first().expect("list has a dimension");
    let n = usize::try_from(n).expect("dimensions were read from list lengths");
    if list.len() != n {
        return Err(input_error("PostgreSQL arrays must be rectangular"));
    }
    // Checks before callbacks cannot establish the count after them. Read exactly
    // the admitted number of entries using owned references (no lock held across
    // a converter), and treat a shortened axis as an input error, not end of input.
    for i in 0..n {
        let value = list.get_item(i).map_err(|_| changed_axis())?;
        if tail.is_empty() {
            if value.is_instance_of::<PyList>() {
                return Err(input_error("PostgreSQL arrays must be rectangular"));
            }
            visit(&value)?;
        } else {
            visit_list(
                value
                    .cast::<PyList>()
                    .map_err(|_| input_error("PostgreSQL arrays must be rectangular"))?,
                tail,
                visit,
            )?;
        }
    }
    if list.len() == n {
        Ok(())
    } else {
        Err(changed_axis())
    }
}

fn changed_axis() -> PyErr {
    input_error("PostgreSQL array length changed during encoding")
}
