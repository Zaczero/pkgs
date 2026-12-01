#![deny(unsafe_code)]
#![feature(ascii_char)]

mod constants;
mod decode;
mod encode;
mod errors;
mod zigzag;

use std::ascii::Char;

use constants::precision_scale;
use encode::Encoder;
use errors::PolylineError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyTuple};

impl From<errors::PolylineError> for PyErr {
    fn from(error: errors::PolylineError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

fn parse_order(order: &str) -> Result<bool, PolylineError> {
    match order {
        "lonlat" => Ok(false),
        "latlon" => Ok(true),
        _ => Err(PolylineError::InvalidOrder),
    }
}

fn extract_coord_pair(coord: &Bound<'_, PyAny>, index: usize) -> PyResult<(f64, f64)> {
    if let Ok(tuple) = coord.cast_exact::<PyTuple>() {
        let mut items = tuple.iter_borrowed();
        let (Some(first), Some(second)) = (items.next(), items.next()) else {
            return Err(PolylineError::CoordinateMustContain2Values { index }.into());
        };
        return Ok((first.extract()?, second.extract()?));
    }
    if let Ok(list) = coord.cast_exact::<PyList>() {
        let (Ok(first), Ok(second)) = (list.get_item(0), list.get_item(1)) else {
            return Err(PolylineError::CoordinateMustContain2Values { index }.into());
        };
        return Ok((first.extract()?, second.extract()?));
    }
    let mut it = coord.try_iter()?;
    let first = it
        .next()
        .ok_or(PolylineError::CoordinateMustContain2Values { index })??;
    let second = it
        .next()
        .ok_or(PolylineError::CoordinateMustContain2Values { index })??;
    Ok((first.extract()?, second.extract()?))
}

fn encode_with<const LATLON: bool>(
    coordinates: &Bound<'_, PyAny>,
    precision: i32,
) -> PyResult<Vec<Char>> {
    let scale =
        precision_scale(precision).ok_or(PolylineError::PrecisionOutOfRange { precision })?;
    if let Ok(tuple) = coordinates.cast_exact::<PyTuple>() {
        let mut encoder = Encoder::new(&scale, tuple.len().checked_mul(12).unwrap_or(0));
        for (index, coord) in tuple.iter_borrowed().enumerate() {
            encoder.push::<LATLON>(extract_coord_pair(&coord, index)?, index)?;
        }
        return Ok(encoder.finish());
    }
    let iter = coordinates.try_iter()?;
    let capacity = pyo3_extra::iter::optional_len(coordinates)?
        .and_then(|n| n.checked_mul(12))
        .unwrap_or(0);
    let mut encoder = Encoder::new(&scale, capacity);
    for (index, coord) in iter.enumerate() {
        encoder.push::<LATLON>(extract_coord_pair(&coord?, index)?, index)?;
    }
    Ok(encoder.finish())
}

/// Encode coordinate pairs into a Google Encoded Polyline string.
///
/// Extra values in each coordinate row are ignored. Coordinates are rounded
/// half away from zero after scaling. The rounded scaled coordinates and their
/// successive deltas must fit signed 32-bit integers. Precision is accepted
/// when its decimal scale and inverse are finite and positive and the decoded
/// signed 32-bit coordinate range remains finite.
///
/// Parameters
/// ----------
/// coordinates : Iterable[Iterable[float]]
///     Sequence or iterable of coordinate pairs ordered according to ``order``.
/// precision : int, default 5
///     Decimal precision (typically ``5`` for Google Polylines or ``6`` for
///     OSRM/Valhalla).
/// order : {'lonlat', 'latlon'}, default 'lonlat'
///     Axis order of each input coordinate pair.
///
/// Returns
/// -------
/// str
///     The ASCII-encoded polyline string.
///
/// Raises
/// ------
/// ValueError
///     If ``order`` is invalid, a row has fewer than two values, a coordinate
///     or delta is not representable, or ``precision`` cannot be represented
///     by the codec.
/// TypeError
///     If ``coordinates`` or a coordinate row is not iterable, a value cannot
///     be converted to a float, or a typed option has an incompatible Python
///     type. Exceptions raised by user-defined iterators propagate.
/// OverflowError
///     If ``precision`` or a coordinate value is outside its supported
///     Python-to-native numeric range.
#[pyfunction(name = "encode")]
#[pyo3(signature = (coordinates, *, precision = 5, order = "lonlat"))]
fn py_encode(coordinates: &Bound<'_, PyAny>, precision: i32, order: &str) -> PyResult<Vec<Char>> {
    if parse_order(order)? {
        encode_with::<true>(coordinates, precision)
    } else {
        encode_with::<false>(coordinates, precision)
    }
}

/// Decode a Google Encoded Polyline string into coordinate pairs.
///
/// Surrounding whitespace is stripped. The decoder accepts only the encoded
/// ASCII value range and rejects malformed or overflowing values.
///
/// Parameters
/// ----------
/// polyline : str
///     The encoded polyline string.
/// precision : int, default 5
///     Decimal precision matching the encoder.
/// order : {'lonlat', 'latlon'}, default 'lonlat'
///     Axis order of each returned coordinate pair.
///
/// Returns
/// -------
/// list[tuple[float, float]]
///     Decoded coordinate pairs ordered according to ``order``.
///
/// Raises
/// ------
/// ValueError
///     If ``order`` is invalid, ``precision`` is not representable, or the
///     encoded values are invalid, incomplete, or overflow signed 32-bit
///     coordinates.
/// TypeError
///     If ``polyline`` or ``order`` is not a string, or ``precision`` is not
///     an integer.
/// OverflowError
///     If ``precision`` is outside the signed 32-bit integer range.
#[pyfunction(name = "decode")]
#[pyo3(signature = (polyline, *, precision = 5, order = "lonlat"))]
fn py_decode<'py>(
    py: Python<'py>,
    polyline: &str,
    precision: i32,
    order: &str,
) -> PyResult<Bound<'py, PyList>> {
    let latlon = parse_order(order)?;
    let coordinates = py.detach(|| {
        if latlon {
            decode::decode::<true>(polyline, precision)
        } else {
            decode::decode::<false>(polyline, precision)
        }
    })?;
    PyList::new(py, coordinates)
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_extra::add_functions!(m; py_encode, py_decode);
    Ok(())
}
