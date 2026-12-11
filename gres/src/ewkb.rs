//! Structural WKB/EWKB admission for exact transport. Never interpret, round, or transform ordinates.
use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyType};
use wkb::{BodyLayout, ByteOrder, HeaderError, Kind, PREFIX_LEN, Prefix, TypeWord, WITH_SRID_LEN};
type Check<T> = Result<T, &'static str>;
struct Cursor<'a>(&'a [u8]);
impl Cursor<'_> {
    const fn word(&mut self, order: ByteOrder) -> Check<u32> {
        match order.read_u32(&mut self.0) {
            Some(word) => Ok(word),
            None => Err("truncated WKB integer"),
        }
    }
    fn points(&mut self, count: u32, stride: usize) -> Check<()> {
        let bytes = (count as usize)
            .checked_mul(stride)
            .ok_or("WKB coordinate count exceeds input")?;
        self.0 = self.0.get(bytes..).ok_or("truncated WKB coordinates")?;
        Ok(())
    }
    fn header(&mut self) -> Check<Header> {
        let prefix = Prefix::read(&mut self.0).map_err(|error| match error {
            HeaderError::MissingOrder => "missing WKB byte order",
            HeaderError::InvalidOrder => "invalid WKB byte order",
            HeaderError::TruncatedWord => "truncated WKB integer",
        })?;
        let base = prefix.ty.base();
        if prefix.ty.unknown_flags() {
            return Err("unknown WKB type flags");
        }
        let kind = Kind::from_code(base)
            .filter(|k| !matches!(k, Kind::Curve | Kind::Surface))
            .ok_or("unsupported WKB geometry type")?;
        let id = prefix
            .read_srid(&mut self.0)
            .map_err(|_| "truncated WKB integer")?;
        Ok(Header { prefix, kind, id })
    }
}
#[derive(Clone, Copy)]
struct Header {
    prefix: Prefix,
    kind: Kind,
    id: Option<u32>,
}
/// Read just the header of a present geometry; a present unframed value has SRID zero.
pub(crate) fn srid(bytes: &[u8]) -> PyResult<u32> {
    Cursor(bytes)
        .header()
        .map(|header| header.id.unwrap_or(0))
        .map_err(|why| crate::failure::Failure::Decoding(why).python(true, false))
}
/// Empty schema template for Gometry's native or WKB exporter.
#[pyfunction]
pub(crate) fn empty_ewkb(
    py: Python<'_>,
    kind: u32,
    z: bool,
    m: bool,
    srid: u32,
) -> PyResult<Bound<'_, PyBytes>> {
    let kind = Kind::from_code(kind)
        .filter(|k| (*k as u32) <= 7)
        .ok_or_else(|| PyValueError::new_err("expected a simple geometry kind"))?;
    let prefix = Prefix {
        order: ByteOrder::LittleEndian,
        ty: TypeWord::new(kind, z, m, true),
    };
    let mut bytes = prefix
        .encode((srid != 0).then_some(srid))
        .as_slice()
        .to_vec();
    if kind == Kind::Point {
        let dimensions = match (z, m) {
            (true, true) => 4,
            (false, false) => 2,
            _ => 3,
        };
        for _ in 0..dimensions {
            bytes.extend_from_slice(&f64::NAN.to_le_bytes());
        }
    } else {
        bytes.extend_from_slice(&0_u32.to_le_bytes());
    }
    Ok(PyBytes::new(py, &bytes))
}
/// Decode only a finite XY point carrying an explicit local SRID. A different layout,
/// empty point or malformed value goes to the full geometry reader, never to a lossy cast.
pub(crate) fn xy_point(bytes: &[u8]) -> Option<(u32, f64, f64)> {
    const XY_WITH_SRID: TypeWord = TypeWord::new(Kind::Point, false, false, true).with_srid(true);
    let mut input = bytes;
    let prefix = Prefix::read(&mut input).ok()?;
    if prefix.ty != XY_WITH_SRID {
        return None;
    }
    let id = prefix.read_srid(&mut input).ok()??;
    let ([x, y], []) = input.as_chunks::<8>() else {
        return None;
    };
    let number = if prefix.order == ByteOrder::LittleEndian {
        f64::from_le_bytes
    } else {
        f64::from_be_bytes
    };
    let (x, y) = (number(*x), number(*y));
    (x.is_finite() && y.is_finite()).then_some((id, x, y))
}
// A geometry header or a ring costs one unit regardless of its coordinate count.
const ATTACHED_FRAMING_RECORDS: u32 = 4096;

/// Validate complete framing without walking ordinates. Python callers can resume a long
/// walk detached; wire callers already control attachment and run it without a budget.
fn admit(
    mut input: Cursor<'_>,
    geography: bool,
    explicit: Option<u32>,
    py: Option<Python<'_>>,
) -> Check<Header> {
    let root = input.header()?;
    if let (Some(embedded), Some(supplied)) = (root.id, explicit)
        && embedded != 0
        && embedded != supplied
    {
        return Err("explicit SRID conflicts with embedded SRID");
    }
    let srid = explicit.or(root.id).unwrap_or(0);
    // Each framing record needs at least a word. Avoid budgeting when the input
    // is too short to exhaust it in the first place.
    let budgeted = input.0.len() >= size_of::<[u32; ATTACHED_FRAMING_RECORDS as usize]>();
    let mut walk = Walk {
        input,
        current: root,
        pending: Vec::new(),
        geography,
        srid,
    };
    if let Some(py) = py.filter(|_| budgeted) {
        if !walk.run::<true>()? {
            py.detach(|| walk.run::<false>())?;
        }
    } else {
        walk.run::<false>()?;
    }
    Ok(root)
}

/// The cursor is immediately after the current header, which has not been consumed.
struct Walk<'a> {
    input: Cursor<'a>,
    current: Header,
    pending: Vec<(Kind, u32)>,
    geography: bool,
    srid: u32,
}
impl Walk<'_> {
    /// Return false at a geometry boundary if the attached budget would be exceeded.
    fn run<const LIMITED: bool>(&mut self) -> Check<bool> {
        let mut left = ATTACHED_FRAMING_RECORDS;
        let mut input = Cursor(self.input.0);
        let mut current = self.current;
        let pending = &mut self.pending;
        loop {
            let Header { prefix, kind, id } = current;
            if LIMITED {
                let Some(remaining) = left.checked_sub(1) else {
                    break;
                };
                left = remaining;
            }
            let order = prefix.order;
            if self.geography && kind as u32 > Kind::GeometryCollection as u32 {
                return Err("this geometry family is not supported by PostGIS geography");
            }
            if id.is_some_and(|i| i != 0 && i != self.srid) {
                return Err("inconsistent nested EWKB SRID");
            }
            let stride = match (prefix.ty.has_z(), prefix.ty.has_m()) {
                (false, false) => size_of::<[f64; 2]>(),
                (true, true) => size_of::<[f64; 4]>(),
                _ => size_of::<[f64; 3]>(),
            };
            match kind.body_layout() {
                BodyLayout::Point => input.points(1, stride)?,
                BodyLayout::PointRun => {
                    let n = input.word(order)?;
                    input.points(n, stride)?;
                },
                BodyLayout::RingList => {
                    let mut rings = Cursor(input.0);
                    let count = rings.word(order)?;
                    if LIMITED {
                        let Some(remaining) = left.checked_sub(count) else {
                            break;
                        };
                        left = remaining;
                    }
                    input = rings;
                    for _ in 0..count {
                        let n = input.word(order)?;
                        input.points(n, stride)?;
                    }
                },
                BodyLayout::Abstract => {
                    unreachable!("abstract WKB types were rejected at admission")
                },
                BodyLayout::Collection => {
                    let n = input.word(order)?;
                    if n != 0 {
                        pending.push((kind, n));
                    }
                },
            }
            while pending.last().is_some_and(|&(_, n)| n == 0) {
                pending.pop();
            }
            let Some((parent, n)) = pending.last_mut() else {
                if !input.0.is_empty() {
                    return Err("trailing data after WKB value");
                }
                return Ok(true);
            };
            *n = n.wrapping_sub(1);
            current = input.header()?;
            if !parent.allows_child(current.kind) {
                return Err("invalid member type for WKB collection");
            }
        }
        self.input = input;
        self.current = current;
        Ok(false)
    }
}
/// A checked record owns exact bytes independently of the session or geometry engine.
struct Record {
    data: Py<PyBytes>,
    header: Header,
}
impl Record {
    fn new(wkb: &Bound<'_, PyAny>, geography: bool, srid: Option<u32>) -> PyResult<Self> {
        let data = if let Ok(data) = wkb.cast_exact::<PyBytes>() {
            data.clone()
        } else {
            crate::buffer::Buffer::new(wkb)?.bytes()?
        };
        let py = data.py();
        let data = data.unbind();
        let bytes = data.as_bytes(py);
        // The owned, immutable bytes live through any detached framing walk.
        let mut h =
            admit(Cursor(bytes), geography, srid, Some(py)).map_err(PyValueError::new_err)?;
        let Some(id) = srid.filter(|&id| id != h.id.unwrap_or(0)) else {
            return Ok(Self { data, header: h });
        };
        let suffix = bytes
            .get(
                if h.id.is_some() {
                    WITH_SRID_LEN
                } else {
                    PREFIX_LEN
                }..,
            )
            .expect("admitted header");
        let header = h.prefix.encode(Some(id));
        h.id = Some(id);
        Ok(Self {
            data: PyBytes::from_slices(py, [header.as_slice(), suffix])?.unbind(),
            header: h,
        })
    }
}
macro_rules! ewkb_value {
    ($name:ident,$geo:expr,$doc:literal,$kind_doc:literal) => {
        #[doc=$doc]
        #[pyclass(frozen, module = "gres")]
        pub(crate) struct $name(Record);
        #[pymethods]
        impl $name {
            fn __repr__(&self) -> String {
                format!(
                    concat!("<gres.", stringify!($name), " {}{}{} srid={}>"),
                    self.geometry_type(),
                    if self.has_z() { " Z" } else { "" },
                    if self.has_m() { " M" } else { "" },
                    self.srid()
                )
            }
            /// Construct an exact PostGIS carrier from EWKB or ISO WKB bytes.
            ///
            /// Args:
            ///     wkb: EWKB or ISO WKB bytes, any byte buffer, or another carrier.
            ///     srid: SRID to record when `wkb` has none or has SRID 0.
            ///
            /// Raises:
            ///     ValueError: The bytes are not a well-formed PostGIS value, nested
            ///         parts carry different SRIDs, or `srid` conflicts with a nonzero
            ///         SRID already in `wkb`.
            #[new]
            #[pyo3(signature=(wkb,/,*,srid=None))]
            fn new(wkb: &Bound<'_, PyAny>, srid: Option<u32>) -> PyResult<Self> {
                Record::new(wkb, $geo, srid).map(Self)
            }
            /// The EWKB bytes, including the SRID when it is nonzero.
            #[getter]
            fn ewkb(&self, py: Python<'_>) -> Py<PyBytes> {
                self.0.data.clone_ref(py)
            }
            /// The database SRID, or 0 when unspecified. Not necessarily an EPSG code.
            #[getter]
            fn srid(&self) -> u32 {
                self.0.header.id.unwrap_or(0)
            }
            #[doc=$kind_doc]
            #[getter]
            const fn geometry_type(&self) -> &'static str {
                self.0.header.kind.name()
            }
            /// Whether coordinates carry a Z ordinate.
            #[getter]
            const fn has_z(&self) -> bool {
                self.0.header.prefix.ty.has_z()
            }
            /// Whether coordinates carry an M ordinate.
            #[getter]
            const fn has_m(&self) -> bool {
                self.0.header.prefix.ty.has_m()
            }
            fn __eq__(&self, other: &Self, py: Python<'_>) -> bool {
                self.0.data.as_bytes(py) == other.0.data.as_bytes(py)
            }
            fn __hash__(&self, py: Python<'_>) -> PyResult<isize> {
                self.0.data.bind(py).hash()
            }
            fn __reduce__<'py>(&self, py: Python<'py>) -> (Bound<'py, PyType>, (Py<PyBytes>,)) {
                (py.get_type::<Self>(), (self.ewkb(py),))
            }
            unsafe fn __getbuffer__(
                &self,
                py: Python<'_>,
                view: *mut ffi::Py_buffer,
                flags: std::ffi::c_int,
            ) -> PyResult<()> {
                // SAFETY: CPython supplies the output view. The immutable bytes exporter validates
                // flags and owns the view's reference, including after this wrapper is dropped.
                if unsafe { ffi::PyObject_GetBuffer(self.0.data.as_ptr(), view, flags) } < 0 {
                    Err(PyErr::fetch(py))
                } else {
                    Ok(())
                }
            }
        }
    };
}
ewkb_value!(
    EwkbGeometry,
    false,
    "A PostGIS `geometry` value as stored, in extended well-known binary (EWKB).\n\nResults use this carrier for `geometry` columns under `Decoding(geometry='exact')`, and it binds only to `geometry` parameters and columns. Every PostGIS geometry kind is accepted, including curves and polyhedral surfaces.",
    "The PostGIS shape kind, such as `'Point'` or `'CircularString'`."
);
ewkb_value!(
    EwkbGeography,
    true,
    "A PostGIS `geography` value as stored, in extended well-known binary (EWKB).\n\nResults use this carrier for `geography` columns under `Decoding(geometry='exact')`, and it binds only to `geography` parameters and columns. Kinds that PostGIS geography does not support, such as curves, are rejected.",
    "The PostGIS shape kind, such as `'Point'` or `'MultiPolygon'`."
);

/// Admit an exact wire field for its SQL family without constructing a Python geometry.
pub(crate) fn check_wire(bytes: &[u8], geography: bool) -> Result<(), &'static str> {
    admit(Cursor(bytes), geography, None, None).map(|_| ())
}
