//! PostgreSQL's built-in two-dimensional geometric values. Their coordinates carry no reference system.
//!
//! Every value is frozen, compares and hashes by its fields (with `0.0 == -0.0`), matches
//! positionally, and supports `copy.replace()` through its validating constructor. Values whose
//! fields share one type also unpack (`x, y = point`, `lower, upper = box`); a circle mixes a
//! point and a radius, so it matches instead of unpacking to imprecisely typed names. Paths and
//! polygons are sequences of their points.
mod text;
mod wire;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyIterator, PyTuple};

use crate::value_protocol::{float_key, replace_fields, unpack};

/// A PostgreSQL point: two float8 ordinates, without an SRID or an implicit transformation.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct PgPoint {
    /// First coordinate.
    pub(crate) x: f64,
    /// Second coordinate.
    pub(crate) y: f64,
}
impl Hash for PgPoint {
    fn hash<H: Hasher>(&self, state: &mut H) {
        float_key(self.x).hash(state);
        float_key(self.y).hash(state);
    }
}
#[pymethods]
impl PgPoint {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows Python method receivers."
    )]
    fn __repr__(&self) -> String {
        format!(
            "PgPoint({}, {})",
            crate::value_protocol::float(self.x),
            crate::value_protocol::float(self.y)
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("x", "y")
    }
    /// Unpack as `x, y`.
    fn __iter__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyIterator>> {
        let point = slf.get();
        unpack(slf.py(), [point.x, point.y])
    }
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows Python method receivers."
    )]
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self { mut x, mut y } = *self;
        replace_fields!("PgPoint", changes, { "x" => x, "y" => y });
        Ok(Self::new(x, y))
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 borrows the Python-owned instance"
    )]
    const fn __getnewargs__(&self) -> (f64, f64) {
        (self.x, self.y)
    }
    /// Build a point without attaching a coordinate reference system.
    ///
    /// Args:
    ///     x: First coordinate.
    ///     y: Second coordinate.
    #[new]
    const fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }
}
impl PgPoint {
    /// Admit a `PgPoint` or an `(x, y)` pair.
    fn from_python(v: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(point) = v.cast::<Self>() {
            return Ok(*point.get());
        }
        let (x, y) = v.extract()?;
        Ok(Self { x, y })
    }
}
impl fmt::Display for PgPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "({:?},{:?})", self.x, self.y)
    }
}
/// A PostgreSQL line: coefficients of Ax + By + C = 0, stored without rescaling.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct PgLine {
    /// Coefficient of x.
    pub(crate) a: f64,
    /// Coefficient of y.
    pub(crate) b: f64,
    /// Constant term.
    pub(crate) c: f64,
}
impl Hash for PgLine {
    fn hash<H: Hasher>(&self, state: &mut H) {
        float_key(self.a).hash(state);
        float_key(self.b).hash(state);
        float_key(self.c).hash(state);
    }
}
impl PgLine {
    /// PostgreSQL uses FPzero (geo_decls.h) for both coefficients on text and binary input.
    pub(crate) fn coefficients(a: f64, b: f64, c: f64) -> Result<Self, &'static str> {
        const EPSILON: f64 = 1e-6;
        if a.abs() <= EPSILON && b.abs() <= EPSILON {
            return Err("line coefficients a and b cannot both be within 1e-6 of zero");
        }
        Ok(Self { a, b, c })
    }
}
#[pymethods]
impl PgLine {
    fn __repr__(&self) -> String {
        format!(
            "PgLine({}, {}, {})",
            crate::value_protocol::float(self.a),
            crate::value_protocol::float(self.b),
            crate::value_protocol::float(self.c)
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str, &'static str) {
        ("a", "b", "c")
    }
    /// Unpack as `a, b, c`.
    fn __iter__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyIterator>> {
        let line = slf.get();
        unpack(slf.py(), [line.a, line.b, line.c])
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self {
            mut a,
            mut b,
            mut c,
        } = *self;
        replace_fields!("PgLine", changes, { "a" => a, "b" => b, "c" => c });
        Self::new(a, b, c)
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (f64, f64, f64) {
        (self.a, self.b, self.c)
    }
    /// Build a line from the coefficients of Ax + By + C = 0.
    ///
    /// Args:
    ///     a: Coefficient of x.
    ///     b: Coefficient of y.
    ///     c: Constant term.
    #[new]
    fn new(a: f64, b: f64, c: f64) -> PyResult<Self> {
        Self::coefficients(a, b, c).map_err(PyValueError::new_err)
    }
}
/// A PostgreSQL lseg: ordered endpoints. Coincident points still represent a segment.
#[derive(Clone, Copy, PartialEq, Hash)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct PgLineSegment {
    /// First endpoint.
    pub(crate) start: PgPoint,
    /// Last endpoint.
    pub(crate) end: PgPoint,
}
#[pymethods]
impl PgLineSegment {
    fn __repr__(&self) -> String {
        format!(
            "PgLineSegment({}, {})",
            self.start.__repr__(),
            self.end.__repr__()
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("start", "end")
    }
    /// Unpack as `start, end`.
    fn __iter__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyIterator>> {
        let segment = slf.get();
        unpack(slf.py(), [segment.start, segment.end])
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self { mut start, mut end } = *self;
        replace_fields!("PgLineSegment", changes, {
            "start" => start via PgPoint::from_python,
            "end" => end via PgPoint::from_python,
        });
        Ok(Self { start, end })
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, PgPoint) {
        (self.start, self.end)
    }
    /// Build a directed pair of endpoints without reordering them.
    ///
    /// Args:
    ///     start: First endpoint.
    ///     end: Last endpoint.
    #[new]
    fn new(start: &Bound<'_, PyAny>, end: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            start: PgPoint::from_python(start)?,
            end: PgPoint::from_python(end)?,
        })
    }
}
/// A PostgreSQL box: opposite corners, ordered independently on each axis with `NaN` above finite ordinates.
#[derive(Clone, Copy, PartialEq, Hash)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct PgBox {
    /// Corner with the smaller coordinate on each axis.
    pub(crate) lower: PgPoint,
    /// Corner with the larger coordinate on each axis.
    pub(crate) upper: PgPoint,
}
impl PgBox {
    pub(crate) fn corners(mut lower: PgPoint, mut upper: PgPoint) -> Self {
        fn order(lo: &mut f64, hi: &mut f64) {
            if !hi.is_nan() && (lo.is_nan() || *lo > *hi) {
                std::mem::swap(lo, hi);
            }
        }
        order(&mut lower.x, &mut upper.x);
        order(&mut lower.y, &mut upper.y);
        Self { lower, upper }
    }
}
#[pymethods]
impl PgBox {
    fn __repr__(&self) -> String {
        format!(
            "PgBox({}, {})",
            self.lower.__repr__(),
            self.upper.__repr__()
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("lower", "upper")
    }
    /// Unpack as `lower, upper`.
    fn __iter__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyIterator>> {
        let corners = slf.get();
        unpack(slf.py(), [corners.lower, corners.upper])
    }
    /// Replace corners, then order each axis again as the constructor does.
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self {
            mut lower,
            mut upper,
        } = *self;
        replace_fields!("PgBox", changes, {
            "lower" => lower via PgPoint::from_python,
            "upper" => upper via PgPoint::from_python,
        });
        Ok(Self::corners(lower, upper))
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, PgPoint) {
        (self.lower, self.upper)
    }
    /// Build a bounding box, sorting the two coordinates on each axis.
    ///
    /// Args:
    ///     lower: One corner of the box.
    ///     upper: Opposite corner of the box.
    #[new]
    fn new(lower: &Bound<'_, PyAny>, upper: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self::corners(
            PgPoint::from_python(lower)?,
            PgPoint::from_python(upper)?,
        ))
    }
}
/// A PostgreSQL circle: center and nonnegative radius in the native coordinate units.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, hash, get_all, module = "gres")]
pub(crate) struct PgCircle {
    /// Center point.
    pub(crate) center: PgPoint,
    /// Distance from center to circumference; cannot be negative.
    pub(crate) radius: f64,
}
impl Hash for PgCircle {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.center.hash(state);
        float_key(self.radius).hash(state);
    }
}
impl PgCircle {
    fn checked(center: PgPoint, radius: f64) -> PyResult<Self> {
        if radius < 0. {
            return Err(PyValueError::new_err("circle radius cannot be negative"));
        }
        Ok(Self { center, radius })
    }
}
#[pymethods]
impl PgCircle {
    fn __repr__(&self) -> String {
        format!(
            "PgCircle({}, {})",
            self.center.__repr__(),
            crate::value_protocol::float(self.radius)
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("center", "radius")
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self {
            mut center,
            mut radius,
        } = *self;
        replace_fields!("PgCircle", changes, {
            "center" => center via PgPoint::from_python,
            "radius" => radius,
        });
        Self::checked(center, radius)
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, f64) {
        (self.center, self.radius)
    }
    /// Build a circle in the coordinate units of its center.
    ///
    /// Args:
    ///     center: Center point.
    ///     radius: Distance from center to circumference; cannot be negative.
    #[new]
    fn new(center: &Bound<'_, PyAny>, radius: f64) -> PyResult<Self> {
        Self::checked(PgPoint::from_python(center)?, radius)
    }
}
fn point_sequence(v: &Bound<'_, PyAny>) -> PyResult<Arc<[PgPoint]>> {
    let p = crate::value_protocol::collect_items(v, PgPoint::from_python)?;
    if p.is_empty() {
        return Err(PyValueError::new_err(
            "a PostgreSQL path or polygon requires at least one point",
        ));
    }
    Ok(p)
}
/// The sequence protocol over a path's or polygon's stored vertices. A slice is a tuple of points:
/// part of a closed path is not itself closed, and a run of polygon vertices is not a polygon.
mod vertices {
    use pyo3::exceptions::{PyIndexError, PyValueError};
    use pyo3::prelude::*;
    use pyo3::types::{PyIterator, PySlice, PyTuple};

    use super::PgPoint;

    pub(super) fn item<'py>(
        py: Python<'py>,
        points: &[PgPoint],
        key: &Bound<'py, PyAny>,
        kind: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let len = points.len().cast_signed();
        if let Ok(slice) = key.cast::<PySlice>() {
            let s = slice.indices(len)?;
            let selected = crate::value_protocol::slice_items(points, &s);
            return Ok(PyTuple::new(py, selected)?.into_any());
        }
        let i = key.extract::<isize>()?;
        let index = if i < 0 { i.checked_add(len) } else { Some(i) };
        let point = index
            .and_then(|i| points.get(usize::try_from(i).ok()?))
            .ok_or_else(|| PyIndexError::new_err(format!("{kind} index out of range")))?;
        Ok(Bound::new(py, *point)?.into_any())
    }
    pub(super) fn iter<'py>(
        py: Python<'py>,
        points: &[PgPoint],
    ) -> PyResult<Bound<'py, PyIterator>> {
        PyTuple::new(py, points.iter().copied())?.try_iter()
    }
    /// Only a `PgPoint` can equal a stored vertex; an `(x, y)` tuple compares unequal, as with `==`.
    fn point(value: &Bound<'_, PyAny>) -> Option<PgPoint> {
        value.cast::<PgPoint>().ok().map(|p| *p.get())
    }
    pub(super) fn contains(points: &[PgPoint], value: &Bound<'_, PyAny>) -> bool {
        point(value).is_some_and(|p| points.contains(&p))
    }
    pub(super) fn count(points: &[PgPoint], value: &Bound<'_, PyAny>) -> usize {
        point(value).map_or(0, |p| points.iter().filter(|q| **q == p).count())
    }
    pub(super) fn index(
        points: &[PgPoint],
        value: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
        kind: &str,
    ) -> PyResult<usize> {
        let bounds = value
            .py()
            .get_type::<PySlice>()
            .call1((start, stop))?
            .cast_into::<PySlice>()?
            .indices(points.len().cast_signed())?;
        let (start, stop) = (bounds.start.cast_unsigned(), bounds.stop.cast_unsigned());
        point(value)
            .and_then(|p| {
                points
                    .get(start..stop.max(start))?
                    .iter()
                    .position(|q| *q == p)
            })
            .map(|i| i.wrapping_add(start))
            .ok_or_else(|| PyValueError::new_err(format!("point is not in {kind}")))
    }
}
/// A PostgreSQL path: an ordered point sequence. Closed does not imply a repeated endpoint.
///
/// A sequence of its points; a slice is a `tuple` of points, since part of a closed path is not closed.
#[derive(Clone, PartialEq, Hash)]
#[pyclass(frozen, eq, hash, sequence, module = "gres")]
pub(crate) struct PgPath {
    pub(crate) points: Arc<[PgPoint]>,
    /// Whether the last vertex connects back to the first.
    #[pyo3(get)]
    pub(crate) closed: bool,
}
#[pymethods]
impl PgPath {
    fn __repr__(&self) -> String {
        let points = crate::value_protocol::items(self.points.iter(), PgPoint::__repr__);
        format!(
            "PgPath([{points}], closed={})",
            if self.closed { "True" } else { "False" }
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("points", "closed")
    }
    fn __len__(&self) -> usize {
        self.points.len()
    }
    fn __getitem__<'py>(&self, key: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        vertices::item(key.py(), &self.points, key, "path")
    }
    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyIterator>> {
        vertices::iter(py, &self.points)
    }
    fn __contains__(&self, value: &Bound<'_, PyAny>) -> bool {
        vertices::contains(&self.points, value)
    }
    /// Count vertices equal to `value`; only a `PgPoint` can match.
    #[pyo3(signature=(value,/))]
    fn count(&self, value: &Bound<'_, PyAny>) -> usize {
        vertices::count(&self.points, value)
    }
    /// Return the first matching vertex in the half-open slice; negative bounds count from the end.
    #[pyo3(signature=(value,start=None,stop=None,/))]
    fn index(
        &self,
        value: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        vertices::index(&self.points, value, start, stop, "path")
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let (mut points, mut closed) = (Arc::clone(&self.points), self.closed);
        replace_fields!("PgPath", changes, {
            "points" => points via point_sequence,
            "closed" => closed,
        });
        Ok(Self { points, closed })
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
        crate::value_protocol::sizeof(slf.as_any(), size_of_val(slf.get().points.as_ref()))
    }
    fn __reduce__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, PyAny>, (Bound<'py, pyo3::types::PyBytes>,))> {
        let mut bytes =
            bytes::BytesMut::with_capacity(size_of_val(self.points.as_ref()).saturating_add(5));
        Geometry::Path(self.clone())
            .wire(&mut bytes, None)
            .map_err(|e| e.python(false, false))?;
        Ok((
            py.get_type::<Self>().getattr("_from_binary")?,
            (pyo3::types::PyBytes::new(py, &bytes),),
        ))
    }
    #[staticmethod]
    fn _from_binary(data: &[u8]) -> PyResult<Self> {
        let Geometry::Path(value) = Kind::Path
            .unpack(data)
            .map_err(|e| PyValueError::new_err(e.to_string()))?
        else {
            unreachable!("decoder follows the requested kind")
        };
        Ok(value)
    }
    /// Build a path from its ordered vertices.
    ///
    /// Args:
    ///     points: Nonempty iterable of points or coordinate pairs.
    ///     closed: Whether the last vertex connects back to the first.
    #[new]
    #[pyo3(signature=(points,*,closed=false))]
    fn new(points: &Bound<'_, PyAny>, closed: bool) -> PyResult<Self> {
        Ok(Self {
            points: point_sequence(points)?,
            closed,
        })
    }
    /// Tuple of vertices in stored order.
    #[getter]
    fn points<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.points.iter().copied())
    }
}
/// A PostgreSQL polygon's stored vertices, not an OGC topology or a normalized ring.
///
/// A sequence of its vertices; a slice is a `tuple` of points, not a polygon.
#[derive(Clone, PartialEq, Hash)]
#[pyclass(frozen, eq, hash, sequence, module = "gres")]
pub(crate) struct PgPolygon {
    pub(crate) points: Arc<[PgPoint]>,
}
#[pymethods]
impl PgPolygon {
    fn __repr__(&self) -> String {
        let points = crate::value_protocol::items(self.points.iter(), PgPoint::__repr__);
        format!("PgPolygon([{points}])")
    }
    #[classattr]
    const fn __match_args__() -> (&'static str,) {
        ("points",)
    }
    fn __len__(&self) -> usize {
        self.points.len()
    }
    fn __getitem__<'py>(&self, key: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        vertices::item(key.py(), &self.points, key, "polygon")
    }
    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyIterator>> {
        vertices::iter(py, &self.points)
    }
    fn __contains__(&self, value: &Bound<'_, PyAny>) -> bool {
        vertices::contains(&self.points, value)
    }
    /// Count vertices equal to `value`; only a `PgPoint` can match.
    #[pyo3(signature=(value,/))]
    fn count(&self, value: &Bound<'_, PyAny>) -> usize {
        vertices::count(&self.points, value)
    }
    /// Return the first matching vertex in the half-open slice; negative bounds count from the end.
    #[pyo3(signature=(value,start=None,stop=None,/))]
    fn index(
        &self,
        value: &Bound<'_, PyAny>,
        start: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        vertices::index(&self.points, value, start, stop, "polygon")
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let mut points = Arc::clone(&self.points);
        replace_fields!("PgPolygon", changes, { "points" => points via point_sequence });
        Ok(Self { points })
    }
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    fn __sizeof__(slf: &Bound<'_, Self>) -> PyResult<usize> {
        crate::value_protocol::sizeof(slf.as_any(), size_of_val(slf.get().points.as_ref()))
    }
    fn __reduce__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, PyAny>, (Bound<'py, pyo3::types::PyBytes>,))> {
        let mut bytes =
            bytes::BytesMut::with_capacity(size_of_val(self.points.as_ref()).saturating_add(5));
        Geometry::Polygon(self.clone())
            .wire(&mut bytes, None)
            .map_err(|e| e.python(false, false))?;
        Ok((
            py.get_type::<Self>().getattr("_from_binary")?,
            (pyo3::types::PyBytes::new(py, &bytes),),
        ))
    }
    #[staticmethod]
    fn _from_binary(data: &[u8]) -> PyResult<Self> {
        let Geometry::Polygon(value) = Kind::Polygon
            .unpack(data)
            .map_err(|e| PyValueError::new_err(e.to_string()))?
        else {
            unreachable!("decoder follows the requested kind")
        };
        Ok(value)
    }
    /// Build a polygon without normalizing or closing the vertex sequence.
    ///
    /// Args:
    ///     points: Nonempty iterable of points or coordinate pairs.
    #[new]
    fn new(points: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            points: point_sequence(points)?,
        })
    }
    /// Tuple of vertices in stored order.
    #[getter]
    fn points<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.points.iter().copied())
    }
}

/// Map each built-in type to its owning carrier, SQL name and database-independent catalog OID.
macro_rules! families {($(($kind:ident,$ty:ident,$name:literal,$oid:literal)),+)=>{
    #[derive(Clone,Copy,PartialEq,Eq)] pub(crate) enum Kind{$($kind),+}
    pub(crate) enum Geometry{$($kind($ty)),+}
    impl<'py> IntoPyObject<'py> for Geometry {
        type Target=PyAny;
        type Output=Bound<'py,PyAny>;
        type Error=PyErr;
        fn into_pyobject(self,py:Python<'py>)->PyResult<Self::Output>{match self{$(Self::$kind(v)=>Ok(Bound::new(py,v)?.into_any())),+}}
    }
    impl Kind {
        pub(crate) const fn codec(oid:u32)->Option<crate::rows::Codec>{match oid{$($oid=>Some(crate::rows::Codec::Geometry(Self::$kind)),)+ _=>None}}
        pub(crate) const fn name(self)->&'static str{match self{$(Self::$kind=>$name),+}}
        pub(crate) fn python_class(self,py:Python<'_>)->Bound<'_,pyo3::types::PyType>{match self{$(Self::$kind=>py.get_type::<$ty>()),+}}
        pub(crate) fn bind(self,v:&Bound<'_,PyAny>)->PyResult<Geometry>{match self{$(Self::$kind=>Ok(Geometry::$kind(v.cast::<$ty>()?.get().clone()))),+}}
    }
    impl Geometry{
        pub(crate) fn extract(v:&Bound<'_,PyAny>)->Option<Self>{$(if let Ok(v)=v.cast::<$ty>(){return Some(Self::$kind(v.get().clone()));})+ None}
        pub(crate) const fn kind(&self)->Kind{match self{$(Self::$kind(_)=>Kind::$kind),+}}
    }
    pub(crate) fn register(m:&Bound<'_,PyModule>)->PyResult<()>{$(m.add_class::<$ty>()?;)+ Ok(())}
}}
families!(
    (Point, PgPoint, "point", 600),
    (Segment, PgLineSegment, "lseg", 601),
    (Path, PgPath, "path", 602),
    (Box, PgBox, "box", 603),
    (Polygon, PgPolygon, "polygon", 604),
    (Line, PgLine, "line", 628),
    (Circle, PgCircle, "circle", 718)
);
