//! Admit Python array carriers and traverse their shape without staging list or tuple elements.

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyFrozenSet, PyList, PySet, PyString, PyTuple, PyType};

use super::{MAX_DIMENSIONS, Shape, input_error};

#[derive(Clone, Copy)]
enum Axis<'a, 'py> {
    List(&'a Bound<'py, PyList>),
    Tuple(&'a Bound<'py, PyTuple>),
}
impl<'a, 'py> Axis<'a, 'py> {
    fn of(value: &'a Bound<'py, PyAny>, tuples: bool) -> Option<Self> {
        value.cast::<PyList>().map_or_else(
            |_| {
                if tuples {
                    value.cast::<PyTuple>().ok().map(Self::Tuple)
                } else {
                    None
                }
            },
            |list| Some(Self::List(list)),
        )
    }
    fn len(self) -> usize {
        match self {
            Self::List(list) => list.len(),
            Self::Tuple(tuple) => tuple.len(),
        }
    }
    fn first(self) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::List(list) => list.get_item(0).map_err(|_| changed_axis()),
            Self::Tuple(tuple) => tuple.get_item(0),
        }
    }
    fn visit(
        self,
        n: usize,
        mut item: impl FnMut(&Bound<'py, PyAny>) -> PyResult<()>,
    ) -> PyResult<()> {
        match self {
            Self::List(list) => {
                // A free-threaded caller or a converter can mutate the list. Hold one
                // strong reference at a time; don't hold its lock across a callback.
                for i in 0..n {
                    item(&list.get_item(i).map_err(|_| changed_axis())?)?;
                }
                if list.len() != n {
                    return Err(changed_axis());
                }
            },
            Self::Tuple(tuple) => {
                for value in tuple.iter_borrowed() {
                    item(&value)?;
                }
            },
        }
        Ok(())
    }
}

enum Storage<'py> {
    Flat(Bound<'py, PyTuple>),
    Nested(Bound<'py, PyAny>),
}
pub(crate) struct ArrayInput<'py> {
    pub(crate) dimensions: Vec<i32>,
    pub(crate) bounds: Vec<i32>,
    pub(crate) count: usize,
    storage: Storage<'py>,
    tuple_axes: bool,
}
const ARRAY_INPUT: &str =
    "array input requires a list, tuple, gres.Array or supported array provider";

impl<'py> ArrayInput<'py> {
    /// A declared tuple-valued element keeps the existing tuple-as-element meaning at
    /// inner levels. Lists still express its axes; Array expresses an explicit shape.
    pub(crate) fn admit(value: &Bound<'py, PyAny>, tuple_axes: bool) -> PyResult<Self> {
        static ARRAY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        let py = value.py();
        if Axis::of(value, true).is_some() {
            return Self::nested(value.clone(), tuple_axes);
        }
        if value.is_instance(ARRAY.import(py, "gres._array", "Array")?)? {
            let values = value
                .getattr(pyo3::intern!(py, "values"))?
                .cast_into::<PyTuple>()?;
            let count = values.len();
            let shape = Shape::new(
                value.getattr(pyo3::intern!(py, "dimensions"))?.extract()?,
                value
                    .getattr(pyo3::intern!(py, "lower_bounds"))?
                    .extract()?,
                count,
            )
            .map_err(input_error)?;
            return Ok(Self {
                dimensions: shape.dimensions,
                bounds: shape.bounds,
                count,
                storage: Storage::Flat(values),
                tuple_axes,
            });
        }
        // Preserve the existing top-level conversions. Neither an unordered set nor
        // a generic Python sequence is recursively mistaken for an array axis.
        if value.is_instance_of::<PySet>() || value.is_instance_of::<PyFrozenSet>() {
            let items = value.try_iter()?.collect::<PyResult<Vec<_>>>()?;
            return Self::nested(PyTuple::new(py, items)?.into_any(), tuple_axes);
        }
        if !value.is_instance_of::<PyString>()
            && let Some(tolist) = value.getattr_opt(pyo3::intern!(py, "tolist"))?
        {
            let list = tolist.call0()?;
            if list.is_instance_of::<PyList>() {
                return Self::nested(list, tuple_axes);
            }
        }
        Err(input_error(ARRAY_INPUT))
    }
    /// Snapshot application conversions before deciding the wire format. Keep axes and
    /// bounds from admission; a lowered list/tuple can itself be a scalar value.
    pub(crate) fn lower(mut self, py: Python<'py>, adapt: &Bound<'py, PyAny>) -> PyResult<Self> {
        let mut values = Vec::new();
        self.visit(|v| {
            values.push(if v.is_none() {
                v.clone()
            } else {
                adapt.call1((v,))?
            });
            Ok(())
        })?;
        self.storage = Storage::Flat(PyTuple::new(py, values)?);
        Ok(self)
    }
    fn nested(value: Bound<'py, PyAny>, tuple_axes: bool) -> PyResult<Self> {
        let dimensions = axis_dimensions(&value, tuple_axes)?;
        let count = dimensions.iter().try_fold(1_usize, |n, &axis| {
            n.checked_mul(usize::try_from(axis).expect("dimension from len"))
                .ok_or_else(|| input_error("array size exceeds the supported range"))
        })?;
        let bounds = vec![1; dimensions.len()];
        Ok(Self {
            dimensions,
            bounds,
            count,
            storage: Storage::Nested(value),
            tuple_axes,
        })
    }
    pub(crate) fn wire_axes(&self) -> (&[i32], &[i32]) {
        if self.count == 0 {
            (&[], &[])
        } else {
            (&self.dimensions, &self.bounds)
        }
    }
    pub(crate) fn visit(
        &self,
        mut visit: impl FnMut(&Bound<'py, PyAny>) -> PyResult<()>,
    ) -> PyResult<()> {
        let mut offset = 0_usize;
        let mut leaf = |value: &Bound<'py, PyAny>| {
            visit(value).map_err(|err| self.label_element(value.py(), err, offset))?;
            offset = offset.wrapping_add(1);
            Ok(())
        };
        match &self.storage {
            Storage::Flat(values) => Axis::Tuple(values).visit(self.count, leaf),
            Storage::Nested(root) => visit_axes(
                Axis::of(root, true).expect("admitted array axis"),
                &self.dimensions,
                self.tuple_axes,
                1,
                &mut leaf,
            ),
        }
    }

    /// Use one-based input coordinates in traversal order, not PostgreSQL lower bounds.
    fn label_element(&self, py: Python<'_>, err: PyErr, mut offset: usize) -> PyErr {
        crate::failure::label_input(err, py, |_| {
            let mut labels = [0; MAX_DIMENSIONS];
            let path = labels
                .get_mut(..self.dimensions.len())
                .expect("admitted array rank");
            for (&n, position) in self.dimensions.iter().zip(path.iter_mut()).rev() {
                let size = usize::try_from(n).expect("nonnegative dimension");
                *position = offset
                    .checked_rem(size)
                    .expect("visited axis is nonempty")
                    .wrapping_add(1);
                offset = offset.checked_div(size).expect("visited axis is nonempty");
            }
            let mut label = String::from("array element");
            for position in path {
                use std::fmt::Write as _;
                write!(label, "[{position}]").expect("String formatting");
            }
            Ok(label)
        })
    }
}

/// The first branch supplies the expected shape; every visited axis must match it.
fn axis_dimensions(root: &Bound<'_, PyAny>, tuple_axes: bool) -> PyResult<Vec<i32>> {
    let mut dimensions = Vec::new();
    let mut node = root.clone();
    while let Some(axis) = Axis::of(&node, dimensions.is_empty() || tuple_axes) {
        if dimensions.len() == MAX_DIMENSIONS {
            return Err(input_error("array exceeds PostgreSQL's maximum rank"));
        }
        let len = axis.len();
        dimensions.push(i32::try_from(len).map_err(|_| input_error("array axis exceeds int32"))?);
        if len == 0 {
            break;
        }
        node = axis.first()?;
    }
    Ok(dimensions)
}
fn visit_axes<'py>(
    axis: Axis<'_, 'py>,
    dimensions: &[i32],
    tuple_axes: bool,
    depth: usize,
    leaf: &mut impl FnMut(&Bound<'py, PyAny>) -> PyResult<()>,
) -> PyResult<()> {
    let (&n, tail) = dimensions.split_first().expect("axis has a dimension");
    let n = usize::try_from(n).expect("dimension from len");
    if axis.len() != n {
        return Err(ragged(depth));
    }
    axis.visit(n, |value| {
        let axis = Axis::of(value, tuple_axes);
        match (axis, tail.is_empty()) {
            (None, true) => leaf(value),
            (Some(axis), false) => visit_axes(axis, tail, tuple_axes, depth.wrapping_add(1), leaf),
            _ => Err(ragged(depth.wrapping_add(1))),
        }
    })
}
fn ragged(depth: usize) -> PyErr {
    Python::attach(|py| {
        let err = input_error("PostgreSQL arrays must be rectangular");
        let result = err.value(py).setattr(
            pyo3::intern!(py, "args"),
            (format!(
                "PostgreSQL arrays must be rectangular at dimension {depth}"
            ),),
        );
        result.err().unwrap_or(err)
    })
}
fn changed_axis() -> PyErr {
    input_error("PostgreSQL array length changed during encoding")
}
