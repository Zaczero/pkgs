#![deny(unsafe_code)]
#![feature(ascii_char)]
#![feature(likely_unlikely)]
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

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyInt, PyString};

use crate::algorithm::parse_algorithm;
use crate::errors::TotpError;
use crate::secret::Secret;
use crate::time::{resolve_counter, time_window_from_time};
use crate::totp::{totp_code, verify};

impl From<TotpError> for PyErr {
    fn from(error: TotpError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

fn parse_secret<'a>(secret: &'a Bound<'_, PyAny>) -> PyResult<Secret<'a>> {
    if let Ok(value) = secret.cast::<PyBytes>() {
        return Ok(Secret::Raw(value.as_bytes()));
    }
    if let Ok(value) = secret.cast::<PyString>() {
        return Ok(Secret::Base32(value.to_str()?));
    }
    Err(PyTypeError::new_err(
        "secret must be bytes or a Base32 string",
    ))
}

const MODULUS_BY_DIGITS: [NonZeroU32; 9] = {
    let mut table = [NonZeroU32::MIN; 9];
    let mut value = 10;
    let mut index = 0;
    while let Some(slot) = table.get_mut(index) {
        *slot = match NonZeroU32::new(value) {
            Some(value) => value,
            None => panic!("decimal modulus must be non-zero"),
        };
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

#[pyfunction]
#[pyo3(signature = (time = None, *, step_seconds = 30, t0 = 0))]
fn totp_time_window(time: Option<f64>, step_seconds: i64, t0: i64) -> PyResult<i64> {
    Ok(time_window_from_time(time, step_seconds, t0)?)
}

#[pyfunction]
#[pyo3(signature = (secret, *, digits = 6, algorithm = "sha1", time = None, time_window = None, step_seconds = 30, t0 = 0))]
fn totp_generate(
    py: Python<'_>,
    secret: &Bound<'_, PyAny>,
    digits: u8,
    algorithm: &str,
    time: Option<f64>,
    time_window: Option<i64>,
    step_seconds: i64,
    t0: i64,
) -> PyResult<Py<PyString>> {
    let digits = admit_digits(digits)?;
    let algorithm = parse_algorithm(algorithm)?;
    let counter = resolve_counter(time, time_window, step_seconds, t0)?;

    let secret = parse_secret(secret)?;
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

#[pyfunction]
#[pyo3(signature = (secret, code, *, digits = 6, algorithm = "sha1", time = None, time_window = None, step_seconds = 30, t0 = 0, window = 1))]
fn totp_verify(
    py: Python<'_>,
    secret: &Bound<'_, PyAny>,
    code: &Bound<'_, PyAny>,
    digits: u8,
    algorithm: &str,
    time: Option<f64>,
    time_window: Option<i64>,
    step_seconds: i64,
    t0: i64,
    window: u8,
) -> PyResult<bool> {
    let digits = admit_digits(digits)?;
    let algorithm = parse_algorithm(algorithm)?;
    let counter = resolve_counter(time, time_window, step_seconds, t0)?;

    let secret = parse_secret(secret)?;
    let code = parse_code_py(code, digits)?;
    py.detach(|| {
        let secret = secret.decode()?;
        Ok::<_, TotpError>(code.parse(digits).is_some_and(|code| {
            verify(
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
    m.add_function(wrap_pyfunction!(totp_time_window, m)?)?;
    m.add_function(wrap_pyfunction!(totp_generate, m)?)?;
    m.add_function(wrap_pyfunction!(totp_verify, m)?)?;
    Ok(())
}
