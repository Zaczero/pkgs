#![deny(unsafe_code)]
#![feature(ascii_char)]
#![feature(const_index)]
#![feature(const_trait_impl)]

mod algorithm;
mod base32;
mod errors;
mod secret;
mod time;
mod totp;

use std::ascii::Char;
use std::num::{NonZeroU8, NonZeroU32, NonZeroUsize};

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyInt, PyString};

use crate::algorithm::parse_algorithm;
use crate::errors::TotpError;
use crate::secret::Secret;
use crate::time::{TimeInput, counter_from_time, resolve_counter};
use crate::totp::{totp_code, verify as verify_code};

impl From<TotpError> for PyErr {
    fn from(error: TotpError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for TimeInput {
    type Error = PyErr;

    fn extract(ob: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(int_obj) = ob.cast::<PyInt>() {
            return match int_obj.extract::<i64>() {
                Ok(seconds) => Ok(Self::Whole(seconds)),
                Err(err) if err.is_instance_of::<PyOverflowError>(ob.py()) => Ok(Self::OutOfRange),
                Err(err) => Err(err),
            };
        }
        Ok(Self::Fractional(ob.extract::<f64>()?))
    }
}

#[expect(
    unsafe_code,
    reason = "CPython buffer-slot detection preserves exporter errors"
)]
fn parse_secret<'a>(py: Python<'_>, secret: &'a Bound<'_, PyAny>) -> PyResult<Secret<'a>> {
    if let Ok(value) = secret.cast::<PyBytes>() {
        return Ok(Secret::Raw(value.as_bytes()));
    }
    if let Ok(value) = secret.cast::<PyString>() {
        return Ok(Secret::Base32(value.to_str()?));
    }
    // SAFETY: `secret` is a live object bound to the attached Python thread.
    if unsafe { ffi::PyObject_CheckBuffer(secret.as_ptr()) } == 0 {
        return Err(PyTypeError::new_err(
            "secret must be a bytes-like object or a Base32 string",
        ));
    }
    Ok(Secret::Owned(PyBuffer::<u8>::get(secret)?.to_vec(py)?))
}

const MODULUS_BY_DIGITS: [NonZeroU32; 9] = {
    let mut table = [NonZeroU32::MIN; 9];
    let mut value = 10;
    let mut index = 0;
    while let Some(slot) = table.get_mut(index) {
        *slot = NonZeroU32::new(value).expect("decimal modulus must be non-zero");
        index += 1;
        if index < table.len() {
            value *= 10;
        }
    }
    table
};

#[derive(Clone, Copy)]
struct Digits {
    count: NonZeroU8,
    modulus: NonZeroU32,
}

const fn admit_digits(count: u8) -> Result<Digits, TotpError> {
    let Some(nonzero) = NonZeroU8::new(count) else {
        return Err(TotpError::DigitsOutOfRange { digits: count });
    };
    let Some(index) = count.checked_sub(1) else {
        return Err(TotpError::DigitsOutOfRange { digits: count });
    };
    let Some(&modulus) = MODULUS_BY_DIGITS.get(index as usize) else {
        return Err(TotpError::DigitsOutOfRange { digits: count });
    };
    Ok(Digits {
        count: nonzero,
        modulus,
    })
}

fn format_code_py(py: Python<'_>, mut code: u32, digits: Digits) -> PyResult<Py<PyString>> {
    // The finite decimal alphabet carries ASCII validity into the direct writer.
    const DECIMAL: &[Char; 10] = b"0123456789".as_ascii().unwrap();
    PyString::new_ascii_with(py, NonZeroUsize::from(digits.count).get(), |characters| {
        for character in characters.iter_mut().rev() {
            *character = *DECIMAL
                .get((code % 10) as usize)
                .expect("decimal remainder is below ten");
            code /= 10;
        }
        Ok(())
    })
    .map(Bound::unbind)
}

fn parse_code_str(code: &str, digits: Digits) -> Option<u32> {
    let mut value = 0_u32;
    let mut decimal = code.bytes().filter(u8::is_ascii_digit);
    for _ in 0..digits.count.get() {
        let digit = decimal
            .next()?
            .checked_sub(b'0')
            .expect("ASCII decimal digit");
        value = value.checked_mul(10)?.checked_add(u32::from(digit))?;
    }
    decimal.next().is_none().then_some(value)
}

enum Code<'a> {
    Text(&'a str),
    Value(u32),
    Invalid,
}

impl Code<'_> {
    fn parse(self, digits: Digits) -> Option<u32> {
        match self {
            Self::Text(text) => parse_code_str(text, digits),
            Self::Value(value) => Some(value),
            Self::Invalid => None,
        }
    }
}

fn parse_code_py<'a>(code: &'a Bound<'_, PyAny>, digits: Digits) -> PyResult<Code<'a>> {
    if let Ok(value) = code.cast::<PyString>() {
        return Ok(value.to_str().map_or(Code::Invalid, Code::Text));
    }

    if let Ok(value) = code.cast::<PyInt>() {
        return Ok(value
            .extract::<u32>()
            .ok()
            .filter(|&value| value < digits.modulus.get())
            .map_or(Code::Invalid, Code::Value));
    }

    Err(PyTypeError::new_err("code must be a string or an integer"))
}

/// Return the TOTP counter for a Unix timestamp in seconds.
///
/// Finite ``time`` values are floored to whole seconds. If ``time`` is omitted,
/// the current system time is used. The counter is
/// ``floor((floor(time) - t0) / step_seconds)``. Negative timestamps are
/// supported.
///
/// Parameters
/// ----------
/// time : float or None, default None
///     Unix timestamp in seconds, or ``None`` to use the current system time.
/// step_seconds : int, default 30
///     Positive time-step duration in seconds.
/// t0 : int, default 0
///     Unix time origin in signed 64-bit seconds.
///
/// Returns
/// -------
/// int
///     The derived signed 64-bit TOTP counter.
///
/// Raises
/// ------
/// ValueError
///     If ``step_seconds`` is nonpositive, ``time`` is nonfinite or out of
///     range, or the derived counter does not fit a signed 64-bit integer.
/// TypeError
///     If a typed time or integer argument has an incompatible Python type.
/// OverflowError
///     If ``step_seconds`` or ``t0`` is outside the signed 64-bit integer
///     range.
#[pyfunction]
#[pyo3(signature = (time = None, *, step_seconds = 30, t0 = 0))]
fn counter(time: Option<TimeInput>, step_seconds: i64, t0: i64) -> PyResult<i64> {
    Ok(counter_from_time(time, step_seconds, t0)?)
}

/// Generate a zero-padded TOTP code for the supplied counter or time.
///
/// ``secret`` may be a bytes-like buffer or Base32 text. Base32 text is
/// case-insensitive; ASCII whitespace and ``=`` are ignored. ``time`` and
/// ``counter`` are mutually exclusive. If ``counter`` is supplied,
/// ``step_seconds`` and ``t0`` are unused. When neither is supplied, the
/// current system time is used with ``step_seconds`` and ``t0``.
///
/// Parameters
/// ----------
/// secret : Buffer or str
///     Raw secret bytes (any C-contiguous or strided unsigned 1-byte buffer) or a
///     Base32-encoded string.
/// digits : int, default 6
///     Number of decimal digits in the generated code (1 through 9).
/// algorithm : {'sha1', 'sha256', 'sha512'}, default 'sha1'
///     HMAC digest algorithm.
/// time : float or None, default None
///     Unix timestamp in seconds; mutually exclusive with ``counter``.
/// counter : int or None, optional
///     Explicit signed 64-bit counter; mutually exclusive with ``time``.
/// step_seconds : int, default 30
///     Positive time-step duration in seconds when deriving a counter.
/// t0 : int, default 0
///     Unix time origin in signed 64-bit seconds when deriving a counter.
///
/// Returns
/// -------
/// str
///     Zero-padded decimal TOTP code of length ``digits``.
///
/// Raises
/// ------
/// ValueError
///     If the secret contains invalid Base32 text, the algorithm or digit
///     count is unsupported, ``time`` and ``counter`` are both set, a derived
///     counter uses a nonpositive step, a time or derived counter is out of
///     range or nonfinite, or a memoryview secret has been released.
/// TypeError
///     If the secret is not a bytes-like object or string, or a typed option
///     has an incompatible Python type.
/// BufferError
///     If a buffer secret cannot be viewed as unsigned bytes.
/// OverflowError
///     If ``digits`` is outside the unsigned-byte range or an ``i64``
///     time/counter option is outside its signed range.
#[pyfunction]
#[pyo3(signature = (secret, *, digits = 6, algorithm = "sha1", time = None, counter = None, step_seconds = 30, t0 = 0))]
fn generate(
    py: Python<'_>,
    secret: &Bound<'_, PyAny>,
    digits: u8,
    algorithm: &str,
    time: Option<TimeInput>,
    counter: Option<i64>,
    step_seconds: i64,
    t0: i64,
) -> PyResult<Py<PyString>> {
    let digits = admit_digits(digits)?;
    let algorithm = parse_algorithm(algorithm)?;
    let counter = resolve_counter(time, counter, step_seconds, t0)?;

    let secret = parse_secret(py, secret)?;
    let code = py.detach(|| {
        let secret = secret.decode()?;
        Ok::<_, TotpError>(totp_code(
            secret.as_ref(),
            counter,
            digits.modulus,
            algorithm,
        ))
    })?;

    format_code_py(py, code, digits)
}

/// Verify a candidate TOTP code against the supplied counter or time.
///
/// ``secret`` may be a bytes-like buffer or Base32 text. Base32 text is
/// case-insensitive; ASCII whitespace and ``=`` are ignored. ``time`` and
/// ``counter`` are mutually exclusive. String codes use their ASCII decimal
/// digits; other bytes are ignored, and exactly ``digits`` decimal digits are
/// required. Integer codes must satisfy ``0 <= code < 10**digits``. With valid
/// secret and configuration arguments, a malformed or nonmatching candidate
/// returns ``False``. An invalid secret raises an exception even when the
/// candidate is malformed.
///
/// The candidate code comparison uses a constant-time comparison. Complete
/// verification is not constant-time: validation and counter search can return
/// early. Verification is stateless and does not prevent replay or limit
/// attempts.
///
/// Parameters
/// ----------
/// secret : Buffer or str
///     Raw secret bytes (any C-contiguous or strided unsigned 1-byte buffer) or a
///     Base32-encoded string.
/// code : str or int
///     Candidate TOTP code to verify.
/// digits : int, default 6
///     Number of decimal digits in the expected code (1 through 9).
/// algorithm : {'sha1', 'sha256', 'sha512'}, default 'sha1'
///     HMAC digest algorithm.
/// time : float or None, default None
///     Unix timestamp in seconds; mutually exclusive with ``counter``.
/// counter : int or None, optional
///     Explicit signed 64-bit counter; mutually exclusive with ``time``.
/// step_seconds : int, default 30
///     Positive time-step duration in seconds when deriving a counter.
/// t0 : int, default 0
///     Unix time origin in signed 64-bit seconds when deriving a counter.
/// window : int, default 1
///     Allowed counter drift in steps (checked in order T, T-1, T+1, ...).
///
/// Returns
/// -------
/// bool
///     ``True`` if ``code`` matches within ``window``, ``False`` otherwise.
///
/// Raises
/// ------
/// ValueError
///     If the secret contains invalid Base32 text, the algorithm or digit
///     count is unsupported, ``time`` and ``counter`` are both set, a derived
///     counter uses a nonpositive step, a time or derived counter is out of
///     range or nonfinite, or a memoryview secret has been released.
/// TypeError
///     If the secret is not a bytes-like object or string, the code is not a
///     string or integer, or a typed option has an incompatible Python type.
/// BufferError
///     If a buffer secret cannot be viewed as unsigned bytes.
/// OverflowError
///     If ``digits`` or ``window`` is outside the unsigned-byte range or an
///     ``i64`` time/counter option is outside its signed range.
#[pyfunction]
#[pyo3(signature = (secret, code, *, digits = 6, algorithm = "sha1", time = None, counter = None, step_seconds = 30, t0 = 0, window = 1))]
fn verify(
    py: Python<'_>,
    secret: &Bound<'_, PyAny>,
    code: &Bound<'_, PyAny>,
    digits: u8,
    algorithm: &str,
    time: Option<TimeInput>,
    counter: Option<i64>,
    step_seconds: i64,
    t0: i64,
    window: u8,
) -> PyResult<bool> {
    let digits = admit_digits(digits)?;
    let algorithm = parse_algorithm(algorithm)?;
    let counter = resolve_counter(time, counter, step_seconds, t0)?;

    let secret = parse_secret(py, secret)?;
    let code = parse_code_py(code, digits)?;
    py.detach(|| {
        let secret = secret.decode()?;
        Ok::<_, TotpError>(code.parse(digits).is_some_and(|code| {
            verify_code(
                secret.as_ref(),
                counter,
                window,
                digits.modulus,
                code,
                algorithm,
            )
        }))
    })
    .map_err(PyErr::from)
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(counter, m)?)?;
    m.add_function(wrap_pyfunction!(generate, m)?)?;
    m.add_function(wrap_pyfunction!(verify, m)?)?;
    Ok(())
}
