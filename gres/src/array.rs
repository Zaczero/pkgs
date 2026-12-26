//! PostgreSQL array shape, including the zero-dimensional empty value and signed lower bounds.
mod input;
mod opaque;
pub(crate) mod text;
pub(crate) mod write;
use bytes::BufMut as _;
pub(crate) use input::ArrayInput;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyTuple};

use crate::failure::Failure;
use crate::query::{self, Boundary, ResultMode, Statement};
use crate::rows::field::{admit_size, encode_python_binary, remaining};
use crate::rows::{Codec, Integer};
use crate::wire::Wire;
/// These built-in PostgreSQL array OIDs can bind a SQL NULL without a catalog plan.
/// Bind encodes a NULL with no payload, but its format still needs a receiver on the
/// server. Keep custom types, pseudotypes, and non-NULL arrays in catalog admission.
pub(crate) const fn builtin_binary_null(oid: u32) -> bool {
    // pg_type.dat: text[], int8[], float8[] (not their scalar element OIDs).
    matches!(oid, 1009 | 1016 | 1022)
}

/// A standalone CALL must be the first Execute in its implicit transaction. Parse a
/// constant witness without executing a query. In an explicit transaction the backend
/// is pinned: read the setting normally so refusing it does not abort the caller's work.
pub(crate) async fn require_array_nulls(
    wire: &mut Wire,
    preserve_target: bool,
) -> Result<(), Failure> {
    let disabled = || {
        Failure::Encoding("array_nulls is off; use binary array input to preserve NULL elements")
    };
    if preserve_target || wire.in_transaction() {
        let rows = query::catalog(
            wire,
            "SELECT pg_catalog.current_setting('array_nulls',true)",
            &[],
            preserve_target,
        )
        .await?;
        match rows.as_slice() {
            [row]
                if matches!(row.as_slice(), [None])
                    || matches!(row.as_slice(),[Some(v)] if v=="on") =>
            {
                Ok(())
            },
            [row] if matches!(row.as_slice(),[Some(v)] if v=="off") => Err(disabled()),
            _ => Err(Failure::Protocol("invalid array_nulls setting")),
        }
    } else {
        match query::describe(
            wire,
            Statement::Unnamed("SELECT '{NULL}'::pg_catalog.int4[]"),
            ResultMode::Discard,
            Boundary::Dependent,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(Failure::Server { code, .. }) if code == "22P02" => Err(disabled()),
            Err(e) => Err(e),
        }
    }
}
// PostgreSQL's MAXDIM, not a driver-specific depth budget.
pub(crate) const MAX_DIMENSIONS: usize = 6;
struct Shape {
    dimensions: Vec<i32>,
    bounds: Vec<i32>,
}
pub(crate) fn check_shape(
    dimensions: &[i32],
    bounds: &[i32],
    count: usize,
) -> Result<(), &'static str> {
    if dimensions.len() > MAX_DIMENSIONS || bounds.len() != dimensions.len() {
        return Err("invalid PostgreSQL array rank or lower-bound count");
    }
    let mut size = usize::from(!dimensions.is_empty());
    for (&len, &lo) in dimensions.iter().zip(bounds) {
        let length = usize::try_from(len).map_err(|_| "array dimensions must be nonnegative")?;
        lo.checked_add(len)
            .ok_or("array upper bound exceeds the PostgreSQL index range")?;
        size = size
            .checked_mul(length)
            .ok_or("array size exceeds the supported range")?;
    }
    if size != count {
        return Err("array dimensions do not match the number of flat values");
    }
    Ok(())
}
impl Shape {
    fn new(dimensions: Vec<i32>, bounds: Vec<i32>, count: usize) -> Result<Self, &'static str> {
        check_shape(&dimensions, &bounds, count)?;
        // PostgreSQL stores a single empty array, with neither axes nor an origin.
        if count == 0 {
            Ok(Self {
                dimensions: Vec::new(),
                bounds: Vec::new(),
            })
        } else {
            Ok(Self { dimensions, bounds })
        }
    }
}
#[pyfunction(signature=(count,dimensions=None,lower_bounds=None))]
pub(crate) fn array_dimensions(
    py: Python<'_>,
    count: usize,
    dimensions: Option<Vec<i32>>,
    lower_bounds: Option<Vec<i32>>,
) -> PyResult<(Bound<'_, PyTuple>, Bound<'_, PyTuple>)> {
    let dimensions = match dimensions {
        Some(d) => d,
        None => vec![i32::try_from(count).map_err(|_| {
            PyValueError::new_err("one-dimensional array exceeds PostgreSQL index range")
        })?],
    };
    let bounds = lower_bounds.unwrap_or_else(|| vec![1; dimensions.len()]);
    let shape = Shape::new(dimensions, bounds, count).map_err(PyValueError::new_err)?;
    Ok((
        PyTuple::new(py, shape.dimensions)?,
        PyTuple::new(py, shape.bounds)?,
    ))
}
#[pyfunction]
pub(crate) fn array_to_list<'py>(
    values: &Bound<'py, PyTuple>,
    dimensions: Vec<i32>,
) -> PyResult<Bound<'py, PyList>> {
    let bounds = vec![0; dimensions.len()];
    let shape = Shape::new(dimensions, bounds, values.len()).map_err(PyValueError::new_err)?;
    if shape.dimensions.is_empty() {
        return Ok(PyList::empty(values.py()));
    }
    nested(values.py(), &mut values.iter(), &shape.dimensions)
}

fn nested<'py>(
    py: Python<'py>,
    values: &mut impl ExactSizeIterator<Item = Bound<'py, PyAny>>,
    dims: &[i32],
) -> PyResult<Bound<'py, PyList>> {
    let (&n, tail) = dims.split_first().expect("validated shape");
    let n = usize::try_from(n).expect("validated length");
    if tail.is_empty() {
        return PyList::new(py, values.take(n));
    }
    let out = PyList::empty(py);
    for _ in 0..n {
        out.append(nested(py, values, tail)?)?;
    }
    Ok(out)
}

#[derive(Clone, Copy)]
pub(crate) enum SpatialFamily {
    Geometry,
    Geography,
}
impl SpatialFamily {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Geometry => "geometry",
            Self::Geography => "geography",
        }
    }
}
/// The array header names the declared element, even when the payload uses a domain's base type.
#[derive(Clone, Copy)]
pub(crate) struct ElementType {
    pub(crate) spatial: Option<SpatialFamily>,
    pub(crate) extension: Option<crate::catalog::Extension>,
    pub(crate) declared: u32,
    pub(crate) base: u32,
    pub(crate) delimiter: char,
}
impl ElementType {
    /// None when the element is unknown or its native representation requires server text I/O.
    pub(crate) const fn binary_codec(self) -> Option<crate::rows::Codec> {
        match self.codec() {
            Some(codec) if codec.text_only() || matches!(codec, crate::rows::Codec::Search(_)) => {
                None
            },
            other => other,
        }
    }
    pub(crate) const fn codec(self) -> Option<crate::rows::Codec> {
        if self.spatial.is_some() {
            Some(crate::rows::Codec::Bytea)
        } else if let Some(e) = self.extension {
            Some(e.codec())
        } else {
            crate::rows::Codec::from_oid(self.base)
        }
    }
}
/// Catalog facts for the declared element, independent of the selected transfer format.
#[derive(Clone)]
#[pyclass(frozen, from_py_object, module = "gres._lib")]
pub(crate) struct ArrayElement {
    pub(crate) wire: ElementType,
    pub(crate) modifier: i32,
    pub(crate) name: std::sync::Arc<(String, String)>,
    pub(crate) own_temp_schema: bool,
    /// Compiled native element shape, including record storage beneath domains.
    pub(crate) tuple_axes: bool,
    #[pyo3(get)]
    pub(crate) kind: String,
    #[pyo3(get)]
    pub(crate) io: crate::catalog::TypeIo,
}
#[pymethods]
impl ArrayElement {
    #[getter]
    const fn oid(&self) -> u32 {
        self.wire.declared
    }
    #[getter]
    fn scalar_oid(&self) -> Option<u32> {
        self.wire.codec().map(|_| self.wire.base)
    }
    #[getter]
    fn parts(&self) -> (String, String) {
        (*self.name).clone()
    }
    #[getter]
    fn temporary_alias(&self) -> Option<(&'static str, &str)> {
        self.own_temp_schema.then_some(("pg_temp", &self.name.1))
    }
    #[getter]
    fn opaque_name(&self) -> Option<(String, String)> {
        self.wire.codec().is_none().then(|| (*self.name).clone())
    }
    /// Capture transformed leaves once when native encoding or CRS discovery needs their values.
    /// A leaf adapter must receive tuple values before deciding how to lower them.
    #[pyo3(signature=(value,carrier,convert,*,tuple_axes=false))]
    fn map_values<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        carrier: &Bound<'py, PyAny>,
        convert: &Bound<'py, PyAny>,
        tuple_axes: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let input = ArrayInput::admit(value, tuple_axes && self.tuple_axes)?;
        input.visit(|_| Ok(()))?;
        let mut values = Vec::with_capacity(input.count);
        input.visit(|v| {
            values.push(if v.is_none() {
                v.clone()
            } else {
                convert.call1((v,))?
            });
            Ok(())
        })?;
        result_array(
            value.py(),
            &input.dimensions,
            &input.bounds,
            values,
            true,
            carrier,
        )
    }
    #[pyo3(signature=(value,carrier,limit=None))]
    fn encode_opaque<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        carrier: &Bound<'py, pyo3::types::PyType>,
        limit: Option<u32>,
    ) -> PyResult<(Bound<'py, PyAny>, bool, bool)> {
        opaque::encode(self, value, carrier, false, limit)
    }
    #[pyo3(signature=(value,carrier,limit=None))]
    fn copy_opaque<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        carrier: &Bound<'py, pyo3::types::PyType>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        opaque::encode(self, value, carrier, true, limit).map(|(v, ..)| v)
    }
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "private Python binding exposes independent array, wire, temporal, and NULL policies"
    )]
    #[pyo3(signature=(payload,exact,carrier,convert=None,raw=false,temporal_exact=false,*,reject_null=false))]
    fn decode_text<'py>(
        &self,
        py: Python<'py>,
        payload: &[u8],
        exact: bool,
        carrier: &Bound<'py, PyAny>,
        convert: Option<&Bound<'py, PyAny>>,
        raw: bool,
        temporal_exact: bool,
        reject_null: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let mut values = Vec::new();
        let shape = text::read(
            payload,
            self.wire.delimiter as u8,
            |item| -> PyResult<()> {
                use pyo3::IntoPyObjectExt as _;
                let value = if let Some(b) = item {
                    let v = if raw {
                        pyo3::types::PyBytes::new(py, b).into_any()
                    } else if let Some(codec) = self.wire.codec() {
                        codec
                            .decode_text(self.wire.base, b)
                            .map_err(|e| e.python(true, true))?
                            .project(py, temporal_exact)?
                    } else {
                        str::from_utf8(b)
                            .map_err(|_| {
                                crate::failure::Failure::Protocol(
                                    "invalid opaque array element UTF-8",
                                )
                                .python(true, true)
                            })?
                            .into_bound_py_any(py)?
                    };
                    if let Some(f) = convert {
                        f.call1((v,))?
                    } else {
                        v
                    }
                } else {
                    null_item(py, reject_null)?
                };
                values.push(value);
                Ok(())
            },
            |e| e.python(true, true),
        )?;
        check_bounds(exact, &shape.bounds)?;
        result_array(py, &shape.dimensions, &shape.bounds, values, exact, carrier)
    }
    /// Frame callback-produced elements without interpreting a provider's binary representation.
    #[pyo3(signature=(limit=None,*,tuple_axes=None))]
    const fn wire_codec(&self, limit: Option<u32>, tuple_axes: Option<bool>) -> ArrayCodec {
        ArrayCodec {
            element: self.wire,
            tuple_axes: match tuple_axes {
                Some(axes) => axes,
                None => self.tuple_axes,
            },
            limit,
            codec: crate::rows::Codec::Bytea,
        }
    }
    #[pyo3(signature=(value,convert=None,adapt=None,limit=None,*,tuple_axes=None))]
    fn encode_text<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        convert: Option<&Bound<'py, PyAny>>,
        adapt: Option<&Bound<'py, PyAny>>,
        limit: Option<u32>,
        tuple_axes: Option<bool>,
    ) -> PyResult<(String, bool)> {
        let input = ArrayInput::admit(
            value,
            tuple_axes.unwrap_or(self.tuple_axes) && adapt.is_none(),
        )?;
        encode_text(&input, self.wire, convert, adapt, limit)
    }
    #[pyo3(signature=(limit=None))]
    fn codec(&self, limit: Option<u32>) -> Option<ArrayCodec> {
        Some(ArrayCodec {
            element: self.wire,
            tuple_axes: self.tuple_axes,
            limit,
            codec: self.wire.binary_codec()?,
        })
    }
}
/// Native conversion for an array whose element uses a known binary scalar codec.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct ArrayCodec {
    element: ElementType,
    tuple_axes: bool,
    limit: Option<u32>,
    codec: crate::rows::Codec,
}
fn input_error(message: &'static str) -> PyErr {
    crate::failure::Failure::Encoding(message).python(false, false)
}

fn encode_text<'py>(
    input: &ArrayInput<'py>,
    element: ElementType,
    convert: Option<&Bound<'py, PyAny>>,
    adapt: Option<&Bound<'py, PyAny>>,
    limit: Option<u32>,
) -> PyResult<(String, bool)> {
    let mut out = write::TextWriter::new(input, element.delimiter, limit)?;
    let mut scratch = String::new();
    input.visit(|v| {
        let lowered;
        let v = if let Some(f) = adapt
            && !v.is_none()
        {
            lowered = f.call1((v,))?;
            &lowered
        } else {
            v
        };
        if v.is_none() {
            out.push(None)?;
        } else if let Some(f) = convert {
            let bytes = f.call1((v,))?;
            let b = bytes.cast::<pyo3::types::PyBytes>()?.as_bytes();
            out.push(Some(
                str::from_utf8(b).map_err(|_| input_error("text codec did not produce UTF-8"))?,
            ))?;
        } else {
            scratch.clear();
            crate::literal::element_text(v, element.base, element.codec(), &mut scratch)?;
            out.push(Some(&scratch))?;
        }
        Ok(())
    })?;
    let nulls = out.nulls;
    Ok((out.finish(), nulls))
}

impl ArrayCodec {
    fn encode_binary<'py>(
        &self,
        py: Python<'py>,
        input: &ArrayInput<'py>,
        convert: Option<&Bound<'py, PyAny>>,
        adapt: Option<&Bound<'py, PyAny>>,
        defer_text: bool,
    ) -> PyResult<Option<Bound<'py, pyo3::types::PyBytes>>> {
        let defer_text = defer_text && !self.codec.text_payload();
        let native = adapt.is_none() && convert.is_none();
        // A flat int4 axis has an exact cell count and a fixed maximum cell width.
        // With no byte budget to check, validating range and shape in the writer
        // avoids a second pass over Python objects. NULLs use only the length word.
        let size = if native
            && self.limit.is_none()
            && input.dimensions.len() == 1
            && matches!(self.codec, Codec::Integer(Integer::I32))
        {
            write::fixed_payload_capacity(input, 4)
        } else {
            None
        };
        let size = if size.is_some() {
            size
        } else {
            self.measure(input, native)?
        };
        let binary_only = size.is_some() || !defer_text;
        // A byte-limited native value can fall back to text with less framing.
        // Avoid applying the binary budget to a prefix of that value.
        if !binary_only && (self.limit.is_some() || convert.is_some()) {
            let mut text = false;
            input.visit(|v| {
                text |= v.is_instance_of::<PyString>();
                Ok(())
            })?;
            if text {
                return Ok(None);
            }
        }
        let mut out =
            write::binary_header(input, self.element.declared, self.limit, size, binary_only)?;
        let mut null = false;
        let mut deferred = false;
        let mut scratch = Default::default();
        let visited = input.visit(|v| {
            let lowered;
            let v = if let Some(f) = adapt
                && !v.is_none()
            {
                lowered = f.call1((v,))?;
                &lowered
            } else {
                v
            };
            if defer_text && v.is_instance_of::<PyString>() {
                deferred = true;
                return Err(input_error("array element is PostgreSQL text"));
            }
            let available = remaining(self.limit, out.len().saturating_add(4))?;
            if let Some(convert) = convert
                && !v.is_none()
            {
                let bytes = convert.call1((v,))?;
                let b = bytes.cast::<pyo3::types::PyBytes>()?.as_bytes();
                admit_size(b.len(), available).map_err(|e| e.python(false, false))?;
                out.put_i32(
                    i32::try_from(b.len())
                        .map_err(|_| input_error("array element exceeds PostgreSQL wire length"))?,
                );
                out.extend_from_slice(b);
            } else {
                null |= self.element(v, &mut out, available, &mut scratch)?;
                remaining(self.limit, out.len())?;
            }
            Ok(())
        });
        if deferred {
            return Ok(None);
        }
        visited?;
        write::finish_binary(&mut out, null);
        Ok(Some(pyo3::types::PyBytes::new(py, &out)))
    }
    // Native int4 and text have sizes that can be obtained without detaching any
    // Python objects. For converters and other variable-sized codecs, reserve the
    // framing and encode once: sizing by running a converter twice is not safe.
    fn measure(&self, input: &ArrayInput<'_>, native: bool) -> PyResult<Option<usize>> {
        let mut size = Some(0_usize);
        input.visit(|v| {
            if v.is_none() || size.is_none() {
                return Ok(());
            }
            let len = if native
                && matches!(self.codec, Codec::Integer(Integer::I32))
                && v.cast_exact::<pyo3::types::PyInt>().is_ok()
            {
                v.extract::<i32>()
                    .map_err(|_| input_error("integer exceeds integer (int4) range"))?;
                4
            } else if native && matches!(self.codec, Codec::Text) {
                let Ok(text) = v.cast_exact::<PyString>() else {
                    size = None;
                    return Ok(());
                };
                text.to_str()
                    .map_err(|_| input_error("string contains an unpaired surrogate"))?
                    .len()
            } else {
                size = None;
                return Ok(());
            };
            size = Some(
                size.and_then(|n| n.checked_add(len))
                    .ok_or_else(|| input_error("array exceeds PostgreSQL wire length"))?,
            );
            Ok(())
        })?;
        Ok(size)
    }
    fn element(
        &self,
        value: &Bound<'_, PyAny>,
        out: &mut bytes::BytesMut,
        remaining: Option<u32>,
        scratch: &mut (String, Vec<u8>),
    ) -> PyResult<bool> {
        if value.is_none() {
            out.put_i32(-1);
            return Ok(true);
        }
        if matches!(self.codec, Codec::Integer(Integer::I32))
            && let Ok(v) = value.cast_exact::<pyo3::types::PyInt>()
        {
            let n = v
                .extract::<i32>()
                .map_err(|_| input_error("integer exceeds integer (int4) range"))?;
            admit_size(4, remaining).map_err(|e| e.python(false, false))?;
            out.put_i32(4);
            out.put_i32(n);
            return Ok(false);
        }
        if matches!(self.codec, Codec::Text)
            && let Ok(v) = value.cast_exact::<PyString>()
        {
            let b = v
                .to_str()
                .map_err(|_| input_error("string contains an unpaired surrogate"))?
                .as_bytes();
            admit_size(b.len(), remaining).map_err(|e| e.python(false, false))?;
            out.put_i32(
                i32::try_from(b.len())
                    .map_err(|_| input_error("array element exceeds PostgreSQL wire length"))?,
            );
            out.extend_from_slice(b);
            return Ok(false);
        }
        let start = out.len();
        out.put_i32(0);
        encode_python_binary(self.codec, value, out, remaining, scratch, false).map_err(|err| {
            if err.is_instance_of::<pyo3::exceptions::PyTypeError>(value.py()) {
                let wrapped = input_error("value does not match the declared array element type");
                wrapped.set_cause(value.py(), Some(err));
                wrapped
            } else {
                err
            }
        })?;
        let end = start.wrapping_add(4);
        let size = i32::try_from(out.len().wrapping_sub(end))
            .map_err(|_| input_error("array element exceeds PostgreSQL wire length"))?;
        out.get_mut(start..end)
            .expect("reserved field length")
            .copy_from_slice(&size.to_be_bytes());
        Ok(false)
    }
}

#[pymethods]
impl ArrayCodec {
    #[classattr]
    const MAX_DIMENSIONS: usize = MAX_DIMENSIONS;

    #[getter]
    const fn json_elements(&self) -> bool {
        self.codec.json_document()
    }
    /// Collect only the CRS inputs not already represented by exact EWKB, without Python iteration over cells.
    fn spatial_inputs(
        &self,
        value: &Bound<'_, PyAny>,
        explicit: &Bound<'_, pyo3::types::PyType>,
    ) -> PyResult<(bool, Vec<i32>)> {
        let input = ArrayInput::admit(value, self.tuple_axes)?;
        let mut lookup = false;
        let mut ids = std::collections::BTreeSet::new();
        input.visit(|v| {
            if v.is_none()
                || v.is_instance_of::<PyString>()
                || v.is_instance_of::<crate::ewkb::EwkbGeometry>()
                || v.is_instance_of::<crate::ewkb::EwkbGeography>()
            {
                return Ok(());
            }
            if v.is_instance(explicit)? {
                ids.insert(v.getattr(pyo3::intern!(v.py(), "srid"))?.extract()?);
            } else {
                lookup = true;
            }
            Ok(())
        })?;
        Ok((lookup, ids.into_iter().collect()))
    }
    #[pyo3(signature=(value,convert=None,adapt=None))]
    fn encode<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        convert: Option<&Bound<'py, PyAny>>,
        adapt: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, pyo3::types::PyBytes>> {
        let input = ArrayInput::admit(value, self.tuple_axes && adapt.is_none())?;
        self.encode_binary(value.py(), &input, convert, adapt, false)
            .map(|encoded| encoded.expect("text elements are parsed, not deferred"))
    }
    /// Lower each application element once and return the final payload, binary flag,
    /// and whether the PostgreSQL text reader must recognize unquoted NULL elements.
    #[pyo3(signature=(value,convert=None,adapt=None,text_convert=None))]
    fn encode_parameter<'py>(
        &self,
        value: &Bound<'py, PyAny>,
        convert: Option<&Bound<'py, PyAny>>,
        adapt: Option<&Bound<'py, PyAny>>,
        text_convert: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<(Bound<'py, PyAny>, bool, bool)> {
        let py = value.py();
        let input = ArrayInput::admit(value, self.tuple_axes && adapt.is_none())?;
        let (input, adapt) = match adapt {
            Some(f) if !self.codec.text_payload() => (input.lower(py, f)?, None),
            _ => (input, adapt),
        };
        if let Some(bytes) = self.encode_binary(py, &input, convert, adapt, true)? {
            return Ok((bytes.into_any(), true, false));
        }
        let (literal, nulls) = encode_text(&input, self.element, text_convert, None, self.limit)?;
        Ok((PyString::new(py, &literal).into_any(), false, nulls))
    }

    #[pyo3(signature=(payload,exact,carrier,convert=None,temporal_exact=false,*,reject_null=false))]
    fn decode<'py>(
        &self,
        py: Python<'py>,
        payload: &[u8],
        exact: bool,
        carrier: &Bound<'py, PyAny>,
        convert: Option<&Bound<'py, PyAny>>,
        temporal_exact: bool,
        reject_null: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let view =
            WireArray::read(payload, self.element.declared).map_err(|e| e.python(true, true))?;
        let dims = view.dimensions();
        let bounds = view.lower_bounds();
        let count = view.count;
        check_bounds(exact, bounds)?;
        let mut values = Vec::with_capacity(count);
        let json = crate::json::JsonDecoder::for_field(self.codec, convert);
        view.elements(
            |item| -> PyResult<()> {
                let v = match item {
                    None => null_item(py, reject_null)?,
                    Some(b) if let Some((format, decoder)) = json => {
                        decoder.parse(py, format.text(b).map_err(|e| e.python(true, true))?)?
                    },
                    Some(b) => {
                        let v = self
                            .codec
                            .decode_binary(b)
                            .map_err(|e| e.python(true, true))?
                            .project(py, temporal_exact)?;
                        if let Some(f) = convert {
                            f.call1((v,))?
                        } else {
                            v
                        }
                    },
                };
                values.push(v);
                Ok(())
            },
            |e| e.python(true, true),
        )?;
        result_array(py, dims, bounds, values, exact, carrier)
    }
}

fn null_item(py: Python<'_>, reject: bool) -> PyResult<Bound<'_, PyAny>> {
    if reject {
        Err(crate::failure::Failure::Decoding(
            "composite array contains NULL for a nonnullable element; use T | None",
        )
        .python(true, false))
    } else {
        Ok(py.None().into_bound(py))
    }
}

fn check_bounds(exact: bool, bounds: &[i32]) -> PyResult<()> {
    if !exact && bounds.iter().any(|&n| n != 1) {
        return Err(crate::failure::Failure::Decoding(
            "array has nonstandard lower bounds; use Decoding(arrays='exact')",
        )
        .python(true, false));
    }
    Ok(())
}
fn result_array<'py>(
    py: Python<'py>,
    dims: &[i32],
    bounds: &[i32],
    values: Vec<Bound<'py, PyAny>>,
    exact: bool,
    carrier: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    if exact {
        let kwargs = pyo3::types::PyDict::new(py);
        kwargs.set_item("dimensions", dims)?;
        kwargs.set_item("lower_bounds", bounds)?;
        carrier.call((PyTuple::new(py, values)?,), Some(&kwargs))
    } else if dims.is_empty() {
        Ok(PyList::empty(py).into_any())
    } else {
        nested(py, &mut values.into_iter(), dims).map(Bound::into_any)
    }
}
/// A checked binary array header with borrowed length-prefixed fields. No allocation per dimension.
pub(crate) struct WireArray<'a> {
    rank: usize,
    dims: [i32; MAX_DIMENSIONS],
    bounds: [i32; MAX_DIMENSIONS],
    pub(crate) count: usize,
    fields: &'a [u8],
}
impl<'a> WireArray<'a> {
    pub(crate) fn read(payload: &'a [u8], element: u32) -> Result<Self, crate::failure::Failure> {
        use crate::failure::Failure::Protocol;
        let mut fields = crate::rows::Fields(payload);
        let rank = fields.oid()? as usize;
        if rank > MAX_DIMENSIONS || fields.oid()? > 1 || fields.oid()? != element {
            return Err(Protocol("invalid PostgreSQL array header"));
        }
        let mut dims = [0; MAX_DIMENSIONS];
        let mut bounds = [0; MAX_DIMENSIONS];
        let mut count = usize::from(rank != 0);
        for (len, lower) in dims.iter_mut().zip(&mut bounds).take(rank) {
            *len = fields.oid()?.cast_signed();
            *lower = fields.oid()?.cast_signed();
            if *len <= 0 || lower.checked_add(*len).is_none() {
                return Err(Protocol("invalid PostgreSQL array dimension"));
            }
            let Some(next) = count.checked_mul(*len as usize) else {
                return Err(Protocol("invalid PostgreSQL array size"));
            };
            count = next;
        }
        if count > fields.0.len() / 4 {
            return Err(Protocol("truncated PostgreSQL array elements"));
        }
        Ok(Self {
            rank,
            dims,
            bounds,
            count,
            fields: fields.0,
        })
    }
    pub(crate) fn dimensions(&self) -> &[i32] {
        self.dims.get(..self.rank).expect("admitted rank")
    }
    pub(crate) fn lower_bounds(&self) -> &[i32] {
        self.bounds.get(..self.rank).expect("admitted rank")
    }
    pub(crate) fn elements<E>(
        &self,
        mut visit: impl FnMut(Option<&'a [u8]>) -> Result<(), E>,
        error: impl Fn(crate::failure::Failure) -> E,
    ) -> Result<(), E> {
        let mut fields = crate::rows::Fields(self.fields);
        for _ in 0..self.count {
            visit(fields.value().map_err(&error)?)?;
        }
        fields.finish().map_err(error)
    }
}
