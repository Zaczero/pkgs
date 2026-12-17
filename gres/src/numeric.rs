//! Exact decimal interchange. Query text comes from PostgreSQL's numeric output routine;
//! binary COPY uses the same decimal coefficient and scale, grouped into base-10000 digits.
use std::fmt::Write as _;

use arrow_schema::DataType;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString, PyType};

use crate::failure::Failure;

pub(crate) const OID: u32 = 1700;
const NAN: u16 = 0xC000;
const POS_INF: u16 = 0xD000;
const NEG_INF: u16 = 0xF000;
const NEG: u16 = 0x4000;

/// With the default rounding mode Rust and CPython both round to nearest,
/// ties to even. Leave other spellings and range errors to the caller.
pub(crate) fn finite_float(token: &str) -> Option<f64> {
    // Include JSONB's fixed-point spelling of subnormal doubles, but not
    // coefficients long enough to cancel a saturated exponent in from_str.
    if token.len() > 512 {
        return None;
    }
    let number = token.parse::<f64>().ok()?;
    if !number.is_finite() {
        return None;
    }
    if number == 0.0 {
        let coefficient = match token.split_once(['e', 'E']) {
            Some((c, e)) => {
                e.parse::<i16>().ok()?;
                c
            },
            None => token,
        };
        if coefficient.bytes().any(|b| matches!(b, b'1'..=b'9')) {
            return None;
        }
    }
    Some(number)
}

fn decimal_class(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    DECIMAL.import(py, "decimal", "Decimal")
}

/// Built-in integers only, excluding bool and subclasses. Wider values still use Decimal.
pub(crate) fn exact_i64(value: &Bound<'_, PyAny>) -> Option<i64> {
    value.cast_exact::<PyInt>().ok()?.extract().ok()
}

/// Use Python's shortest round-trip spelling, not a subclass's display format.
pub(crate) fn float_text<'py>(value: &Bound<'py, PyFloat>) -> PyResult<Bound<'py, PyString>> {
    if value.is_exact_instance_of::<PyFloat>() {
        value.repr()
    } else {
        PyFloat::new(value.py(), value.value()).repr()
    }
}

/// Canonical decimal spelling, detached from Python. Constructing Decimal from a string
/// or int is exact even when the active arithmetic context has low precision.
pub(crate) struct DecimalText(pub(crate) String);
impl DecimalText {
    pub(crate) fn extract(value: &Bound<'_, PyAny>, integers: bool) -> PyResult<Option<Self>> {
        if integers && let Some(n) = exact_i64(value) {
            return Ok(Some(Self(n.to_string())));
        }
        let cls = decimal_class(value.py())?;
        let decimal = if value.is_instance(cls)? {
            value.clone()
        } else if integers && value.is_instance_of::<PyInt>() && !value.is_instance_of::<PyBool>() {
            cls.call1((value,))?
        } else if integers && let Ok(float) = value.cast::<PyFloat>() {
            cls.call1((float_text(float)?,))?
        } else {
            return Ok(None);
        };
        let spelling = cls
            .call_method1(pyo3::intern!(value.py(), "__str__"), (decimal,))?
            .cast_into::<PyString>()?
            .to_str()?
            .to_owned();
        if spelling.contains("NaN") && spelling != "NaN" {
            return Err(Failure::Encoding(
                "PostgreSQL numeric does not preserve a NaN sign, payload or signalling state",
            )
            .python(false, false));
        }
        Ok(Some(Self(spelling)))
    }
}
impl<'py> IntoPyObject<'py> for DecimalText {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        decimal_class(py)?.call1((self.0,))
    }
}

/// Select a stable column type even when the result is empty. PostgreSQL encodes a
/// signed 11-bit scale, offsetting the entire type modifier by its four-byte varlena header.
pub(crate) fn arrow_type(typmod: i32) -> DataType {
    if typmod >= 4 {
        let modifier = typmod.wrapping_sub(4);
        let precision = modifier >> 16;
        let scale = ((modifier & 0x7FF) ^ 0x400).wrapping_sub(0x400);
        let p = if scale < 0 {
            precision.wrapping_sub(scale)
        } else {
            precision.max(scale)
        };
        if (1..=38).contains(&p) {
            return DataType::Decimal128(
                u8::try_from(p).expect("precision <= 38"),
                i8::try_from(scale.max(0)).expect("scale <= precision"),
            );
        }
    }
    DataType::LargeUtf8
}

/// Encode a finite Arrow coefficient without multiplying it into a larger integer.
/// Decimal groups and implicit leading/trailing zeros are derived from the decimal point.
pub(crate) fn pack_digits(text: &str, scale: i32, out: &mut Vec<u8>) -> Result<(), Failure> {
    let (sign, abs) = text.strip_prefix('-').map_or((0_u16, text), |s| (NEG, s));
    let digits = abs.as_bytes();
    let point = i32::try_from(digits.len())
        .map_err(|_| Failure::Encoding("numeric coefficient exceeds PostgreSQL range"))?
        .checked_sub(scale)
        .ok_or(Failure::Encoding(
            "numeric exponent exceeds PostgreSQL range",
        ))?;
    let display = u16::try_from(scale.max(0))
        .ok()
        .filter(|&s| s <= 0x3FFF)
        .ok_or(Failure::Encoding("numeric scale exceeds PostgreSQL range"))?;
    let first = digits.iter().position(|&d| d != b'0');
    let (weight, count, leading, used) = if let Some(first) = first {
        let last = digits
            .iter()
            .rposition(|&d| d != b'0')
            .expect("nonzero digit");
        let top = point
            .checked_sub(i32::try_from(first).expect("length fits i32"))
            .and_then(|v| v.checked_sub(1))
            .ok_or(Failure::Encoding(
                "numeric magnitude exceeds PostgreSQL range",
            ))?;
        let weight = i16::try_from(top.div_euclid(4))
            .map_err(|_| Failure::Encoding("numeric magnitude exceeds PostgreSQL range"))?;
        let leading = usize::try_from(3_i32.wrapping_sub(top.rem_euclid(4))).expect("0..4");
        let used = digits.get(first..=last).expect("nonzero digit span");
        (
            weight,
            u16::try_from(leading.wrapping_add(used.len()).div_ceil(4))
                .map_err(|_| Failure::Encoding("numeric coefficient exceeds PostgreSQL range"))?,
            leading,
            used,
        )
    } else {
        (0, 0, 0, &[][..])
    };
    out.clear();
    out.reserve(8_usize.wrapping_add(usize::from(count).wrapping_mul(2)));
    for word in [
        count.to_be_bytes(),
        weight.to_be_bytes(),
        (if count == 0 { 0 } else { sign }).to_be_bytes(),
        display.to_be_bytes(),
    ] {
        out.extend(word);
    }
    let mut values = std::iter::repeat_n(b'0', leading)
        .chain(used.iter().copied())
        .chain(std::iter::repeat(b'0'));
    for _ in 0..count {
        let mut group = 0_u16;
        for d in values.by_ref().take(4) {
            group = group
                .wrapping_mul(10)
                .wrapping_add(u16::from(d.wrapping_sub(b'0')));
        }
        out.extend(group.to_be_bytes());
    }
    Ok(())
}

/// Admit decimal text to binary COPY without ever interpreting a payload as float.
pub(crate) fn pack_text(
    text: &str,
    scratch: &mut String,
    out: &mut Vec<u8>,
) -> Result<(), Failure> {
    let special = match text {
        "NaN" => Some(NAN),
        "Infinity" | "+Infinity" => Some(POS_INF),
        "-Infinity" => Some(NEG_INF),
        _ => None,
    };
    if let Some(sign) = special {
        out.clear();
        out.extend([0; 4]);
        out.extend(sign.to_be_bytes());
        out.extend([0; 2]);
        return Ok(());
    }
    let bad = || Failure::Encoding("invalid numeric input");
    let (mantissa, exp) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().map_err(|_| bad())?),
        None => (text, 0),
    };
    let (negative, number) = mantissa.strip_prefix('-').map_or_else(
        || (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
        |n| (true, n),
    );
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|d| d.is_ascii_digit())
    {
        return Err(bad());
    }
    scratch.clear();
    if negative {
        scratch.push('-');
    }
    scratch.push_str(whole);
    scratch.push_str(fraction);
    let scale = i32::try_from(fraction.len())
        .ok()
        .and_then(|s| s.checked_sub(exp))
        .ok_or_else(bad)?;
    pack_digits(scratch, scale, out)
}

/// Expand a binary numeric element to exact decimal text, retaining its display scale.
/// The wire stores a signed power of 10,000 for the first group; omitted groups are zero.
pub(crate) fn unpack(payload: &[u8], out: &mut String) -> Result<(), Failure> {
    let bad = || Failure::Protocol("invalid binary numeric element");
    let (words, rest) = payload.as_chunks::<2>();
    let [count, weight, sign, scale, groups @ ..] = words else {
        return Err(bad());
    };
    let scale = usize::from(u16::from_be_bytes(*scale));
    if !rest.is_empty() || usize::from(u16::from_be_bytes(*count)) != groups.len() || scale > 0x3FFF
    {
        return Err(bad());
    }
    out.clear();
    match u16::from_be_bytes(*sign) {
        NAN | POS_INF | NEG_INF if groups.is_empty() => {
            out.push_str(match u16::from_be_bytes(*sign) {
                NAN => "NaN",
                POS_INF => "Infinity",
                _ => "-Infinity",
            });
            return Ok(());
        },
        NEG => out.push('-'),
        0 => {},
        _ => return Err(bad()),
    }
    // At most 65,535 stored groups, an int16 weight and a 14-bit decimal scale.
    // Place the splice point in units of four decimal digits, not floating-point powers.
    let integral = i32::from(i16::from_be_bytes(*weight)).wrapping_add(1);
    let whole = usize::try_from(integral).unwrap_or(0);
    let split = whole.min(groups.len());
    let (integer, fractional) = groups.split_at(split);
    let group = |word: [u8; 2]| {
        let digit = u16::from_be_bytes(word);
        (digit < 10_000).then_some(digit).ok_or_else(bad)
    };
    if let Some((first, rest)) = integer.split_first() {
        write!(out, "{}", group(*first)?).expect("String formatting");
        for &word in rest {
            write!(out, "{:04}", group(word)?).expect("String formatting");
        }
        out.extend(std::iter::repeat_n(
            '0',
            whole.wrapping_sub(split).wrapping_mul(4),
        ));
    } else {
        out.push('0');
    }
    if scale != 0 {
        out.push('.');
    }
    let start = out.len();
    if !fractional.is_empty() {
        let leading = usize::try_from(integral.wrapping_neg())
            .unwrap_or(0)
            .wrapping_mul(4);
        if leading >= scale {
            return Err(bad());
        }
        out.extend(std::iter::repeat_n('0', leading));
        for &word in fractional {
            write!(out, "{:04}", group(word)?).expect("String formatting");
        }
    }
    let end = start.wrapping_add(scale);
    if let Some(excess) = out.get(end..) {
        if excess.len() > 3 || !excess.bytes().all(|b| b == b'0') {
            return Err(bad());
        }
        out.truncate(end);
    } else {
        out.extend(std::iter::repeat_n('0', end.wrapping_sub(out.len())));
    }
    Ok(())
}

/// Rescale server numeric text exactly; reducing the scale may remove zeros, never round.
pub(crate) fn coefficient(
    text: &str,
    precision: u8,
    scale: i8,
    scratch: &mut String,
) -> Result<(), Failure> {
    let bad = || {
        Failure::Decoding(
            "numeric value cannot be represented exactly in the requested Arrow decimal type",
        )
    };
    let (negative, number) = text.strip_prefix('-').map_or((false, text), |n| (true, n));
    let (integer, fraction) = number.split_once('.').unwrap_or((number, ""));
    if integer.is_empty()
        || !integer
            .bytes()
            .chain(fraction.bytes())
            .all(|d| d.is_ascii_digit())
    {
        return Err(bad());
    }
    scratch.clear();
    if negative {
        scratch.push('-');
    }
    let start = scratch.len();
    scratch.push_str(integer);
    scratch.push_str(fraction);
    let change = i64::from(scale)
        .checked_sub(i64::try_from(fraction.len()).map_err(|_| bad())?)
        .ok_or_else(bad)?;
    if change < 0 {
        let remove = usize::try_from(change.unsigned_abs()).map_err(|_| bad())?;
        let keep = scratch.len().saturating_sub(remove).max(start);
        if !scratch
            .get(keep..)
            .expect("ASCII digits")
            .bytes()
            .all(|b| b == b'0')
        {
            return Err(bad());
        }
        scratch.truncate(keep);
    } else {
        scratch.extend(std::iter::repeat_n(
            '0',
            usize::try_from(change).expect("nonnegative scale difference"),
        ));
    }
    let n = scratch
        .get(start..)
        .expect("sign prefix")
        .trim_start_matches('0')
        .len();
    if n > usize::from(precision) {
        return Err(bad());
    }
    if n == 0 {
        scratch.clear();
        scratch.push('0');
    }
    Ok(())
}

pub(crate) fn literal(out: &mut String, value: &DecimalText, typed: bool) {
    write!(out, "'{}'", value.0).expect("String formatting");
    if !typed {
        out.push_str("::pg_catalog.numeric");
    }
}
