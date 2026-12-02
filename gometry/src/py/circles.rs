//! Retained circle solutions and their scalar/column projections.

use std::ops::Range;
use std::sync::Arc;

use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3_extra::types::initialize_sequence;

use crate::broadcast::BulkElement as _;
use crate::crs::local::{CircleContext, CircleContextStateV1, SolvedCircle, SolvedCircleStateV1};
use crate::geometry::Shape;
use crate::geometry::constructive::metric_disk::DiskAccuracy;
use crate::geometry::storage::ValidityMask;
use crate::py::metric::PySphere;
use crate::py::numpy::{bool_array, float64_array};
use crate::py::row::{
    RowContainer, RowGetItemContainer, RowIterState, array_getitem, slice_row_indices,
};
use crate::py::space::PySpace;
use crate::{PyGeometry, Typed};

type CirclePickleArgs = (Py<pyo3::types::PyBytes>, Py<PySpace>);

#[derive(serde::Deserialize, serde::Serialize)]
struct CircleState {
    context: CircleContextStateV1,
    disk: SolvedCircleStateV1,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct CircleArrayState {
    context: CircleContextStateV1,
    disks: Vec<Option<SolvedCircleStateV1>>,
}

fn pickle_error(error: &serde_json::Error) -> PyErr {
    crate::geometry::GeometryErrorKind::pickle_payload(error.to_string()).into()
}

fn circle_reduce<T: serde::Serialize>(
    py: Python<'_>,
    reader: &str,
    state: &T,
    context: &CircleContext,
) -> PyResult<(Py<PyAny>, CirclePickleArgs)> {
    let payload = serde_json::to_vec(state).map_err(|error| pickle_error(&error))?;
    Ok((
        crate::gometry_lib_module(py)?.getattr(reader)?.unbind(),
        (
            pyo3::types::PyBytes::new(py, &payload).unbind(),
            Py::new(py, PySpace {
                value: context.space.clone(),
            })?,
        ),
    ))
}

#[pyfunction(name = "_unpickle_circle_v2")]
fn unpickle_circle_v2(py: Python<'_>, payload: &[u8], space: &PySpace) -> PyResult<PyCircle> {
    let state: CircleState =
        serde_json::from_slice(payload).map_err(|error| pickle_error(&error))?;
    let space = space.value.clone();
    let (context, disk) = py.detach(|| {
        Ok::<_, crate::error::Error>((state.context.restore(space)?, state.disk.restore()))
    })?;
    Ok(PyCircle {
        disk: Arc::new(disk),
        context: Arc::new(context),
    })
}

#[pyfunction(name = "_unpickle_circle_array_v2")]
fn unpickle_circle_array_v2(
    py: Python<'_>,
    payload: &[u8],
    space: &PySpace,
) -> PyResult<PyCircleArray> {
    let state: CircleArrayState =
        serde_json::from_slice(payload).map_err(|error| pickle_error(&error))?;
    let space = space.value.clone();
    let (context, values) = py.detach(|| {
        let context = state.context.restore(space)?;
        let values = state
            .disks
            .into_iter()
            .map(|disk| CircleOutput(disk.map(|disk| Arc::new(disk.restore()))))
            .collect::<Vec<_>>();
        Ok::<_, crate::error::Error>((context, values))
    })?;
    let rows = 0..values.len();
    Ok(PyCircleArray {
        values: values.into(),
        rows,
        context: Arc::new(context),
    })
}

#[derive(Clone)]
pub(crate) struct CircleOutput(pub(crate) Option<Arc<SolvedCircle>>);

impl CircleOutput {
    pub(crate) fn into_py(
        self,
        py: Python<'_>,
        context: &Arc<CircleContext>,
    ) -> PyResult<Py<PyAny>> {
        self.0.map_or_else(
            || Ok(py.None()),
            |disk| {
                PyCircle {
                    disk,
                    context: Arc::clone(context),
                }
                .into_py_any(py)
            },
        )
    }

    pub(crate) fn bulk_into_py(
        values: Vec<Self>,
        py: Python<'_>,
        context: Arc<CircleContext>,
    ) -> PyResult<Py<PyAny>> {
        let rows = 0..values.len();
        PyCircleArray {
            values: values.into(),
            rows,
            context,
        }
        .into_py_any(py)
    }
}

fn metric_to_py(py: Python<'_>, context: &CircleContext) -> PyResult<Py<PyAny>> {
    match context.selection() {
        crate::crs::MetricSelection::Default => Ok(py.None()),
        crate::crs::MetricSelection::Cartesian => "cartesian".into_py_any(py),
        crate::crs::MetricSelection::Sphere(Some(radius)) => {
            PySphere::resolved(radius).into_py_any(py)
        },
        crate::crs::MetricSelection::Sphere(None) => {
            unreachable!("a retained sphere has a resolved radius")
        },
    }
}

/// A solved circle with its source Space and resolved measurement context.
///
/// ``to_geometry`` realizes the retained numerical disk without repeating its
/// optimization or changing its center, radius, metric or Space.
#[pyclass(
    name = "Circle",
    module = "gometry",
    frozen,
    immutable_type,
    freelist = 8
)]
#[derive(Clone)]
pub(crate) struct PyCircle {
    disk: Arc<SolvedCircle>,
    context: Arc<CircleContext>,
}

#[pymethods]
impl PyCircle {
    /// Whether the circle has no points. A zero-radius circle is not empty.
    ///
    /// Returns
    /// -------
    /// bool
    ///     True for an empty circle; false for a solved disk or source point.
    #[getter]
    fn is_empty(&self) -> bool {
        self.disk.is_empty()
    }

    fn __bool__(&self) -> bool {
        !self.is_empty()
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        let other = other.get();
        let equal = self.context.same_interpretation(&other.context)
            && (Arc::ptr_eq(&self.disk, &other.disk)
                || py.detach(|| self.disk.same_disk(&other.disk)));
        equal.into_py_any(py)
    }

    /// Circle center in the input CRS, retaining its coordinate epoch.
    /// Computed centers are XY; selected zero-radius source points retain Z/M.
    ///
    /// Returns
    /// -------
    /// Point
    ///     Center in the source CRS and epoch. Empty circles return POINT EMPTY.
    #[getter]
    fn center(&self) -> Typed {
        let center = self
            .disk
            .center()
            .map_or_else(Shape::empty_point, Shape::Point);
        Typed(PyGeometry::with_frame(center, self.context.space.clone()))
    }

    /// Radius in the selected metric units; NaN for an empty circle.
    ///
    /// Returns
    /// -------
    /// float
    ///     Radius in the selected units; NaN for an empty circle. A finite
    ///     radius can display as zero or infinity when unit conversion falls
    ///     outside the representable float range.
    #[getter]
    fn radius(&self) -> f64 {
        self.disk.radius(&self.context.metric)
    }

    /// ``meters`` for SI radii, or None for native coordinate units.
    ///
    /// Returns
    /// -------
    /// str or None
    ///     Effective radius units.
    #[getter]
    fn unit(&self) -> Option<&'static str> {
        self.context.unit.map(|_| "meters")
    }

    /// Complete source Space retained by this circle.
    ///
    /// Returns
    /// -------
    /// Space
    ///     Coordinate reference system, geometry model and epoch.
    #[getter]
    fn space(&self) -> PySpace {
        PySpace {
            value: self.context.space.clone(),
        }
    }

    /// Selected measuring surface, with an authalic sphere resolved.
    ///
    /// Returns
    /// -------
    /// str, Sphere, or None
    ///     The retained metric selection.
    #[getter]
    fn metric(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metric_to_py(py, &self.context)
    }

    /// Realize the retained disk as a polygon, or a Point for a zero radius.
    ///
    /// The result preserves the retained Space and measuring surface. Empty
    /// circles return POLYGON EMPTY; a Full disk returns a Full Polygon.
    ///
    /// Parameters
    /// ----------
    /// tolerance : float, optional
    ///     Nonnegative positional target in the circle's radius units. Zero
    ///     requests the highest useful fidelity.
    ///
    /// Returns
    /// -------
    /// Polygon or Point
    ///     Polygonal realization in the source CRS and epoch; a Point for a
    ///     degenerate disk and POLYGON EMPTY for an empty disk.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If tolerance is invalid or the disk cannot be represented in its Space.
    #[pyo3(signature = (*, tolerance=None))]
    fn to_geometry(&self, py: Python<'_>, tolerance: Option<f64>) -> PyResult<Typed> {
        let accuracy = DiskAccuracy::new(tolerance, true)?;
        let shape = py.detach(|| self.disk.geometry(&self.context, accuracy))?;
        Ok(Typed(PyGeometry::with_frame(
            shape,
            self.context.space.clone(),
        )))
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let center = self
            .center()
            .into_pyobject(py)?
            .repr()?
            .to_str()?
            .to_owned();
        let unit = self.unit().into_pyobject(py)?.repr()?.to_str()?.to_owned();
        Ok(format!(
            "Circle(center={center}, radius={:?}, unit={unit})",
            self.radius()
        ))
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, CirclePickleArgs)> {
        circle_reduce(
            py,
            "_unpickle_circle_v2",
            &CircleState {
                context: CircleContextStateV1::from(self.context.as_ref()),
                disk: SolvedCircleStateV1::from(self.disk.as_ref()),
            },
            &self.context,
        )
    }

    fn __copy__<'py>(slf: &Bound<'py, Self>) -> Bound<'py, Self> {
        slf.clone()
    }

    fn __deepcopy__<'py>(slf: &Bound<'py, Self>, memo: &Bound<'py, PyAny>) -> Bound<'py, Self> {
        let _ = memo;
        slf.clone()
    }
}

/// An immutable sequence of solved circles with null-aware vector projections.
///
/// ``center`` returns a point GeometryArray; ``radius`` returns a read-only
/// NumPy array with NaN for empty or missing rows. ``is_missing`` distinguishes
/// missing rows from empty circles. Scalar indexing returns Circle or None;
/// slices, integer gathers, and boolean masks retain the circle solutions
/// without repeating their optimization.
#[pyclass(
    name = "CircleArray",
    module = "gometry",
    frozen,
    sequence,
    generic,
    freelist = 4
)]
#[cfg_attr(not(Py_3_14), pyo3(immutable_type))]
#[derive(Clone)]
pub(crate) struct PyCircleArray {
    values: Arc<[CircleOutput]>,
    rows: Range<usize>,
    context: Arc<CircleContext>,
}

impl PyCircleArray {
    fn gather(&self, rows: impl Iterator<Item = usize>) -> Self {
        let values: Arc<[_]> = rows
            .map(|row| self.values().get(row).expect("admitted circle row").clone())
            .collect();
        let rows = 0..values.len();
        Self {
            values,
            rows,
            context: Arc::clone(&self.context),
        }
    }

    fn row_matches(&self, value: &CircleOutput, needle: Option<&PyCircle>) -> bool {
        match (&value.0, needle) {
            (None, None) => true,
            (Some(disk), Some(needle)) => {
                self.context.same_interpretation(&needle.context)
                    && (Arc::ptr_eq(disk, &needle.disk) || disk.same_disk(&needle.disk))
            },
            (None, Some(_)) | (Some(_), None) => false,
        }
    }

    fn find_row(&self, needle: Option<&PyCircle>, mut rows: Range<usize>) -> Option<usize> {
        rows.find(|&row| {
            self.row_matches(
                self.values().get(row).expect("search rows are bounded"),
                needle,
            )
        })
    }

    fn values(&self) -> &[CircleOutput] {
        self.values
            .get(self.rows.clone())
            .expect("circle rows belong to their owner")
    }

    fn shapes(
        &self,
        py: Python<'_>,
        kernel: impl Fn(&SolvedCircle) -> crate::error::Result<Shape> + pyo3::marker::Ungil,
    ) -> PyResult<Py<PyAny>> {
        let shapes = py.detach(|| {
            self.values()
                .iter()
                .enumerate()
                .map(|(row, value)| {
                    value
                        .0
                        .as_ref()
                        .map_or(Ok(Shape::empty_point()), |disk| kernel(disk))
                        .map_err(|error| crate::rows_err((row, error)))
                })
                .collect::<PyResult<Vec<_>>>()
        })?;
        let missing = ValidityMask::from_missing_iter(
            self.rows.len(),
            self.values().iter().map(|row| row.0.is_none()),
        );
        Shape::bulk_into_py_masked(shapes, py, &self.context.space, missing.as_ref())
    }
}

impl RowContainer for PyCircleArray {
    const LABEL: &'static str = "CircleArray";

    fn row_count(&self) -> usize {
        self.rows.len()
    }

    fn scalar_row(&self, py: Python<'_>, row: usize) -> PyResult<Py<PyAny>> {
        self.values()
            .get(row)
            .expect("admitted circle row")
            .clone()
            .into_py(py, &self.context)
    }
}

impl RowGetItemContainer for PyCircleArray {
    fn gather_rows(&self, rows: &[usize]) -> PyResult<Self> {
        Ok(self.gather(rows.iter().copied()))
    }

    fn slice_rows(&self, start: isize, stop: isize, step: isize, count: usize) -> PyResult<Self> {
        Ok(if step == 1 {
            Self {
                values: Arc::clone(&self.values),
                rows: self.rows.start.wrapping_add(start as usize)
                    ..self.rows.start.wrapping_add(stop.max(start) as usize),
                context: Arc::clone(&self.context),
            }
        } else {
            self.gather(slice_row_indices(start, step, count))
        })
    }

    fn empty(&self) -> PyResult<Self> {
        self.slice_rows(0, 0, 1, 0)
    }

    fn container_to_py(py: Python<'_>, value: Self) -> PyResult<Py<PyAny>> {
        value.into_py_any(py)
    }
}

#[pymethods]
impl PyCircleArray {
    fn __contains__(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> bool {
        let needle = if value.is_none() {
            None
        } else if let Ok(circle) = value.cast::<PyCircle>() {
            Some(circle.get())
        } else {
            return false;
        };
        py.detach(|| self.find_row(needle, 0..self.rows.len()))
            .is_some()
    }

    /// Number of rows equal to a Circle, or missing rows when value is None.
    ///
    /// Parameters
    /// ----------
    /// value : Circle or None
    ///     Circle value to count; None counts missing rows.
    ///
    /// Returns
    /// -------
    /// int
    ///     Number of matching rows.
    fn count(&self, py: Python<'_>, value: &Bound<'_, PyAny>) -> usize {
        let needle = if value.is_none() {
            None
        } else if let Ok(circle) = value.cast::<PyCircle>() {
            Some(circle.get())
        } else {
            return 0;
        };
        py.detach(|| {
            let mut count = 0_usize;
            for value in self.values() {
                if self.row_matches(value, needle) {
                    count = count.wrapping_add(1);
                }
            }
            count
        })
    }

    /// First matching row within start:stop, with normal negative-index bounds.
    ///
    /// Parameters
    /// ----------
    /// value : Circle or None
    ///     Circle value to find; None finds a missing row.
    /// start : int, default 0
    ///     Start of the search window; negative indices count from the end.
    /// stop : int or None, default None
    ///     End of the search window; None searches through the end.
    ///
    /// Returns
    /// -------
    /// int
    ///     Index of the first matching row.
    ///
    /// Raises
    /// ------
    /// ValueError
    ///     If the selected window contains no equal Circle or missing row.
    #[pyo3(signature = (value, start=0, stop=None))]
    fn index(
        &self,
        py: Python<'_>,
        value: &Bound<'_, PyAny>,
        #[pyo3(from_py_with = crate::strict_i64)] start: i64,
        #[pyo3(from_py_with = crate::strict_optional_i64)] stop: Option<i64>,
    ) -> PyResult<usize> {
        let not_found = || pyo3::exceptions::PyValueError::new_err("value is not in CircleArray");
        let needle = if value.is_none() {
            None
        } else if let Ok(circle) = value.cast::<PyCircle>() {
            Some(circle.get())
        } else {
            return Err(not_found());
        };
        let len = i64::try_from(self.rows.len()).expect("circle length fits in i64");
        let clamp = |bound: i64| {
            let bound = if bound < 0 {
                bound.saturating_add(len)
            } else {
                bound
            };
            usize::try_from(bound.max(0))
                .expect("nonnegative index bound")
                .min(self.rows.len())
        };
        let start = clamp(start);
        let stop = stop.map_or_else(|| self.rows.len(), clamp);
        py.detach(|| self.find_row(needle, start..stop))
            .ok_or_else(not_found)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        let other = other.get();
        let equal = self.context.same_interpretation(&other.context)
            && self.rows.len() == other.rows.len()
            && py.detach(|| {
                for (left, right) in self.values().iter().zip(other.values()) {
                    match (&left.0, &right.0) {
                        (None, None) => {},
                        (Some(left), Some(right)) => {
                            if !Arc::ptr_eq(left, right) && !left.same_disk(right) {
                                return false;
                            }
                        },
                        (None, Some(_)) | (Some(_), None) => return false,
                    }
                }
                true
            });
        equal.into_py_any(py)
    }

    /// Circle centers as a point GeometryArray in the source CRS and epoch.
    /// Empty circles have empty Points; missing rows remain missing.
    ///
    /// Returns
    /// -------
    /// GeometryArray of Point
    ///     One center per row, in the source CRS and epoch.
    #[getter]
    fn center(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.shapes(py, |disk| {
            Ok(disk.center().map_or_else(Shape::empty_point, Shape::Point))
        })
    }

    /// Read-only float64 radii in each circle's selected units.
    /// Empty and missing rows are NaN. Finite radii can display as zero or
    /// infinity when conversion falls outside the representable float range.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray of float
    ///     Read-only radius per row; NaN for empty and missing rows.
    #[getter]
    fn radius(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let values = py.detach(|| {
            self.values()
                .iter()
                .map(|value| {
                    value
                        .0
                        .as_ref()
                        .map_or(f64::NAN, |disk| disk.radius(&self.context.metric))
                })
                .collect()
        });
        float64_array(py, values)
    }

    /// Read-only boolean mask identifying empty circles.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray of bool
    ///     True for empty circles; false for nonempty and missing rows.
    #[getter]
    fn is_empty(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        bool_array(
            py,
            self.values()
                .iter()
                .map(|value| value.0.as_ref().is_some_and(|disk| disk.is_empty()))
                .collect(),
        )
    }

    /// Read-only boolean mask distinguishing missing rows from empty circles.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray of bool
    ///     True for missing rows; false for present rows, including empty circles.
    #[getter]
    fn is_missing(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        bool_array(
            py,
            self.values()
                .iter()
                .map(|value| value.0.is_none())
                .collect(),
        )
    }

    /// Shared radius unit: meters, or None for native coordinate units.
    ///
    /// Returns
    /// -------
    /// str or None
    ///     The unit shared by all rows.
    #[getter]
    fn unit(&self) -> Option<&'static str> {
        self.context.unit.map(|_| "meters")
    }

    /// Complete source Space shared by all rows.
    ///
    /// Returns
    /// -------
    /// Space
    ///     Coordinate reference system, geometry model and epoch.
    #[getter]
    fn space(&self) -> PySpace {
        PySpace {
            value: self.context.space.clone(),
        }
    }

    /// Shared selected measuring surface, with an authalic sphere resolved.
    ///
    /// Returns
    /// -------
    /// str, Sphere, or None
    ///     The retained metric shared by all rows.
    #[getter]
    fn metric(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metric_to_py(py, &self.context)
    }

    /// Realize each retained disk without repeating its optimization.
    ///
    /// Parameters
    /// ----------
    /// tolerance : float, optional
    ///     Nonnegative positional target in the shared radius units. Zero
    ///     requests the highest useful fidelity.
    ///
    /// Returns
    /// -------
    /// GeometryArray
    ///     Polygon or degenerate Point per row, in the source CRS and epoch.
    ///     Empty disks yield empty polygons; missing rows remain missing.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If tolerance is invalid or a disk cannot be represented in its Space.
    #[pyo3(signature = (*, tolerance=None))]
    fn to_geometry(&self, py: Python<'_>, tolerance: Option<f64>) -> PyResult<Py<PyAny>> {
        let accuracy = DiskAccuracy::new(tolerance, true)?;
        self.shapes(py, |disk| disk.geometry(&self.context, accuracy))
    }

    fn __len__(&self) -> usize {
        self.rows.len()
    }

    /// Select circles by integer, slice, integer gather, or boolean mask.
    ///
    /// Returns
    /// -------
    /// Circle, None, or CircleArray
    ///     A circle or missing value for a scalar index; an array retaining
    ///     the selected solutions for a slice, gather, or mask.
    fn __getitem__(&self, py: Python<'_>, index: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        array_getitem(self, py, index)
    }

    fn __iter__(&self) -> PyCircleArrayIter {
        PyCircleArrayIter {
            array: self.clone(),
            cursor: RowIterState::new(false),
        }
    }

    fn __reversed__(&self) -> PyCircleArrayIter {
        PyCircleArrayIter {
            array: self.clone(),
            cursor: RowIterState::new(true),
        }
    }

    fn __repr__(&self) -> String {
        format!("CircleArray(len={})", self.rows.len())
    }

    fn __reduce__(&self, py: Python<'_>) -> PyResult<(Py<PyAny>, CirclePickleArgs)> {
        let state = CircleArrayState {
            context: CircleContextStateV1::from(self.context.as_ref()),
            disks: self
                .values()
                .iter()
                .map(|row| row.0.as_deref().map(SolvedCircleStateV1::from))
                .collect(),
        };
        circle_reduce(py, "_unpickle_circle_array_v2", &state, &self.context)
    }

    fn __copy__<'py>(slf: &Bound<'py, Self>) -> Bound<'py, Self> {
        slf.clone()
    }

    fn __deepcopy__<'py>(slf: &Bound<'py, Self>, memo: &Bound<'py, PyAny>) -> Bound<'py, Self> {
        let _ = memo;
        slf.clone()
    }
}

/// Iterator over circle-array rows, preserving missing values.
#[pyclass(
    name = "CircleArrayIterator",
    module = "gometry",
    frozen,
    immutable_type,
    generic,
    freelist = 4
)]
pub(crate) struct PyCircleArrayIter {
    array: PyCircleArray,
    cursor: RowIterState,
}

#[pymethods]
impl PyCircleArrayIter {
    const fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.cursor
            .next_row(self.array.rows.len())
            .map(|row| {
                self.array
                    .values()
                    .get(row)
                    .expect("iterator row")
                    .clone()
                    .into_py(py, &self.array.context)
            })
            .transpose()
    }

    fn __length_hint__(&self) -> usize {
        self.cursor.length_hint(self.array.rows.len())
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(module; unpickle_circle_v2, unpickle_circle_array_v2);
    crate::add_classes!(module; PyCircle, PyCircleArray, PyCircleArrayIter);
    initialize_sequence::<PyCircleArray>(module)
}
