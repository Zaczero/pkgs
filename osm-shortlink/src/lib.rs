#![deny(unsafe_code)]
#![feature(ascii_char)]
#![feature(ascii_char_variants)]
#![feature(likely_unlikely)]
#![feature(portable_simd)]
#![feature(const_index)]
#![feature(const_trait_impl)]

mod codec;
mod constants;
mod errors;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyString;

impl From<errors::DecodeError> for PyErr {
    fn from(error: errors::DecodeError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

impl From<errors::EncodeError> for PyErr {
    fn from(error: errors::EncodeError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

/// Encode a coordinate pair and zoom level into an OpenStreetMap shortlink code.
///
/// Longitude and latitude must be finite. Longitude wraps around the world;
/// latitude reflects across the poles with a corresponding 180-degree
/// longitude shift. The north pole maps to the highest latitude cell.
/// Coordinate values are quantized to the selected shortlink cell. After
/// Python argument conversion, zoom range is checked before coordinate
/// finiteness.
///
/// Parameters
/// ----------
/// lon : float
///     Longitude in degrees.
/// lat : float
///     Latitude in degrees.
/// zoom : int, default 16
///     Zoom level from 0 through 22 inclusive.
///
/// Returns
/// -------
/// str
///     The encoded ASCII shortlink code.
///
/// Raises
/// ------
/// ValueError
///     If a coordinate is not finite or ``zoom`` is greater than 22.
/// TypeError
///     If an argument has an incompatible Python type.
/// OverflowError
///     If a coordinate cannot be converted to a float or ``zoom`` cannot be
///     extracted as an unsigned byte.
///
/// Examples
/// --------
/// >>> encode(0.055, 51.511, zoom=9)
/// '0EEQjE--'
#[pyfunction]
#[pyo3(signature = (lon, lat, *, zoom = 16))]
fn encode(py: Python<'_>, lon: f64, lat: f64, zoom: u8) -> PyResult<Py<PyString>> {
    let encoded = codec::encode(lon, lat, zoom)?;
    PyString::new_ascii_with(py, encoded.len(), |characters| {
        encoded.write(characters);
        Ok(())
    })
    .map(Bound::unbind)
}

/// Decode a shortlink code into a quantized (longitude, latitude, zoom) tuple.
///
/// The decoded coordinate identifies the encoded grid cell; it is not
/// necessarily the original coordinate supplied to ``encode``. Characters
/// outside the shortlink alphabet are ignored, and legacy ``@`` and ``=``
/// spellings remain accepted. This function decodes a code, not a complete
/// URL.
///
/// Parameters
/// ----------
/// code : str
///     The OpenStreetMap shortlink code.
///
/// Returns
/// -------
/// tuple[float, float, int]
///     Quantized ``(lon, lat, zoom)`` tuple.
///
/// Raises
/// ------
/// ValueError
///     If the token has too few or too many encoded coordinate bits.
/// TypeError
///     If ``code`` is not a string.
///
/// Examples
/// --------
/// >>> decode('0EEQjE--')
/// (0.054931640625, 51.510772705078125, 9)
#[pyfunction]
#[pyo3(signature = (code, /))]
fn decode(py: Python<'_>, code: &str) -> PyResult<(f64, f64, u8)> {
    if code.len() <= 256 {
        codec::decode(code).map_err(PyErr::from)
    } else {
        py.detach(|| codec::decode(code)).map_err(PyErr::from)
    }
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(encode, m)?)?;
    m.add_function(wrap_pyfunction!(decode, m)?)?;
    Ok(())
}
