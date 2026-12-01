//! PostgreSQL's built-in two-dimensional geometric values. Their coordinates carry no reference system.
mod text;
mod wire;
use std::fmt;
use std::sync::Arc;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyTuple;

/// A PostgreSQL point: two float8 ordinates, without an SRID or an implicit transformation.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, get_all, module = "gres")]
pub(crate) struct PgPoint {
    pub(crate) x: f64,
    pub(crate) y: f64,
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
    #[new]
    const fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }
}
impl PgPoint {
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
#[pyclass(frozen, eq, get_all, module = "gres")]
pub(crate) struct PgLine {
    pub(crate) a: f64,
    pub(crate) b: f64,
    pub(crate) c: f64,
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
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (f64, f64, f64) {
        (self.a, self.b, self.c)
    }
    #[new]
    fn new(a: f64, b: f64, c: f64) -> PyResult<Self> {
        Self::coefficients(a, b, c).map_err(PyValueError::new_err)
    }
}
/// A PostgreSQL lseg: ordered endpoints. Coincident points still represent a segment.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, get_all, module = "gres")]
pub(crate) struct PgLineSegment {
    pub(crate) start: PgPoint,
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
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, PgPoint) {
        (self.start, self.end)
    }
    #[new]
    fn new(start: &Bound<'_, PyAny>, end: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            start: PgPoint::from_python(start)?,
            end: PgPoint::from_python(end)?,
        })
    }
}
/// A PostgreSQL box: opposite corners, ordered independently on each axis with `NaN` above finite ordinates.
#[derive(Clone, Copy, PartialEq)]
#[pyclass(frozen, eq, get_all, module = "gres")]
pub(crate) struct PgBox {
    pub(crate) lower: PgPoint,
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
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, PgPoint) {
        (self.lower, self.upper)
    }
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
#[pyclass(frozen, eq, get_all, module = "gres")]
pub(crate) struct PgCircle {
    pub(crate) center: PgPoint,
    pub(crate) radius: f64,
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
    const fn __copy__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    const fn __deepcopy__(slf: Py<Self>, _memo: &Bound<'_, PyAny>) -> Py<Self> {
        slf
    }
    const fn __getnewargs__(&self) -> (PgPoint, f64) {
        (self.center, self.radius)
    }
    #[new]
    fn new(center: &Bound<'_, PyAny>, radius: f64) -> PyResult<Self> {
        if radius < 0. {
            return Err(PyValueError::new_err("circle radius cannot be negative"));
        }
        Ok(Self {
            center: PgPoint::from_python(center)?,
            radius,
        })
    }
}
fn point_sequence(v: &Bound<'_, PyAny>) -> PyResult<Arc<[PgPoint]>> {
    let p: Arc<[_]> = v
        .try_iter()?
        .map(|v| PgPoint::from_python(&v?))
        .collect::<PyResult<_>>()?;
    if p.is_empty() {
        return Err(PyValueError::new_err(
            "a PostgreSQL path or polygon requires at least one point",
        ));
    }
    Ok(p)
}
/// A PostgreSQL path: an ordered point sequence. Closed does not imply a repeated endpoint.
#[derive(Clone, PartialEq)]
#[pyclass(frozen, eq, module = "gres")]
pub(crate) struct PgPath {
    pub(crate) points: Arc<[PgPoint]>,
    #[pyo3(get)]
    pub(crate) closed: bool,
}
#[pymethods]
impl PgPath {
    fn __repr__(&self) -> String {
        let points = crate::value_protocol::items(self.points.iter().map(PgPoint::__repr__));
        format!(
            "PgPath([{points}], closed={})",
            if self.closed { "True" } else { "False" }
        )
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
    #[new]
    #[pyo3(signature=(points,*,closed=false))]
    fn new(points: &Bound<'_, PyAny>, closed: bool) -> PyResult<Self> {
        Ok(Self {
            points: point_sequence(points)?,
            closed,
        })
    }
    #[getter]
    fn points<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
        PyTuple::new(py, self.points.iter().copied())
    }
}
/// A PostgreSQL polygon's stored vertices, not an OGC topology or a normalized ring.
#[derive(Clone, PartialEq)]
#[pyclass(frozen, eq, module = "gres")]
pub(crate) struct PgPolygon {
    pub(crate) points: Arc<[PgPoint]>,
}
#[pymethods]
impl PgPolygon {
    fn __repr__(&self) -> String {
        let points = crate::value_protocol::items(self.points.iter().map(PgPoint::__repr__));
        format!("PgPolygon([{points}])")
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
    #[new]
    fn new(points: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self {
            points: point_sequence(points)?,
        })
    }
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
