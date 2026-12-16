//! Google Encoded Polyline codec: `from_polyline`/`to_polyline`.
//!
//! The classic compact lat/lon line encoding (Google's Encoded Polyline
//! Algorithm Format): scale to `10^precision`, delta-encode, zig-zag the
//! sign, and emit 5-bit chunks offset by 63. Rounding follows the reference
//! `JavaScript` `Math.round` (half toward +infinity) so encodings are
//! byte-identical with the canonical implementations. Coordinates are
//! WGS84 latitude/longitude by definition — and the format stores LAT
//! first, while gometry is always `(x, y)` = `(lon, lat)`.

use pyo3::prelude::*;

use crate::geographic::lonlat::{MAX_LATITUDE, MAX_LONGITUDE, MIN_LATITUDE, MIN_LONGITUDE};
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission, Space};
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, CoordinateAxes, GeometryKind, LineSeq, Point, storage,
};
use crate::py::errors::InvalidGeometryError;
use crate::py::functions::bulk_rows::{StreamedRow, stream_bulk};
use crate::py::space::PySpace;
use crate::py::support::GeometryRow;
use crate::py::{errors, support};
use crate::{
    CRSError, Coordinates, GeometryError, PyGeometry, PyGeometryArray, PyTypeError, Shape,
    ShapeRow, Typed, Wgs84DefaultCrs, coordinate_epoch_option, is_wgs84_family_crs, note_array_row,
};

/// Decimal digits kept per ordinate; 5 is the classic default, 6 the
/// high-resolution variant (OSRM/Valhalla). `10^11` still fits the scaled
/// domain in `i64` with headroom.
pub(crate) fn polyline_precision_factor(precision: i32) -> PyResult<f64> {
    if !(0..=11).contains(&precision) {
        return Err(GeometryError::new_err(format!(
            "from_polyline/to_polyline precision must be between 0 and 11, got {precision}"
        )));
    }
    Ok(10_f64.powi(precision))
}

fn admit_polyline_model(shape: &Shape, space: &Space) -> PyResult<()> {
    if space.model() == GeometryModel::Planar {
        return Ok(());
    }
    let planar = Space::new_planar(space.frame().crs_owned(), space.epoch())?;
    if let Some(admission) = ReinterpretationAdmission::new(&planar, space)? {
        admission.row(ShapeRow::Shape(shape))?;
    }
    Ok(())
}

fn resolve_polyline_space(
    crs: Wgs84DefaultCrs,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    requested_space: Option<&PySpace>,
) -> PyResult<Space> {
    let space = if let Some(space) = requested_space {
        if matches!(&crs, Wgs84DefaultCrs::Resolved(Some(_))) || epoch.is_some() || model.is_some()
        {
            return Err(PyTypeError::new_err(
                "space cannot be combined with non-None crs, epoch, or model arguments",
            ));
        }
        space.value.clone()
    } else {
        let crs = crs.into_crs();
        let epoch = coordinate_epoch_option("epoch", epoch)?;
        let model = match model.unwrap_or("planar") {
            "planar" => GeometryModel::Planar,
            "chart" => GeometryModel::Chart,
            "spherical" => GeometryModel::Spherical,
            _ => {
                return Err(GeometryError::new_err(
                    "model must be 'planar', 'chart', or 'spherical'",
                ));
            },
        };
        Space::new(crate::Frame::new(crs, epoch)?, model)?
    };
    require_polyline_crs(space.frame().crs_str())?;
    Ok(space)
}

/// Scale one ordinate with the format's `Math.round` rule (half toward
/// +infinity), not Rust's half-away-from-zero.
fn scale(value: f64, factor: f64) -> i64 {
    let scaled = value * factor;
    let lower = scaled.floor();
    let fraction = scaled - lower;
    // Inspect the original fraction so adding 0.5 cannot round a value just
    // below a tie up to the next integer.
    let rounded = if fraction < 0.5 { lower } else { lower + 1.0 };
    rounded as i64
}

/// Append one signed value as zig-zag 5-bit ASCII chunks offset by 63.
fn encode_value(value: i64, out: &mut Vec<u8>) {
    let mut bits = (value.wrapping_shl(1) ^ (value >> 63)).cast_unsigned();
    let mut buf = [0_u8; 13];
    let mut len = 0_usize;
    while bits >= 0x20 {
        let digit = (0x20 | (bits & 0x1F)) as u8;
        *buf.get_mut(len)
            .expect("64-bit zig-zag fits in 13 5-bit chunks") = digit.wrapping_add(63);
        len = len.wrapping_add(1);
        bits >>= 5;
    }
    *buf.get_mut(len)
        .expect("64-bit zig-zag fits in 13 5-bit chunks") = (bits as u8).wrapping_add(63);
    len = len.wrapping_add(1);
    out.extend_from_slice(
        buf.get(..len)
            .expect("encoded chunk count fits stack buffer"),
    );
}

fn encode_xy(
    x: f64,
    y: f64,
    factor: f64,
    out: &mut Vec<u8>,
    previous: &mut (i64, i64),
) -> PyResult<()> {
    // The format is WGS84 by definition: out-of-domain coordinates
    // would encode as silent nonsense.
    if !(MIN_LONGITUDE..=MAX_LONGITUDE).contains(&x) || !(MIN_LATITUDE..=MAX_LATITUDE).contains(&y)
    {
        return Err(InvalidGeometryError::new_err(format!(
            "to_polyline coordinate (lon {x}, lat {y}) is outside the longitude/latitude \
             domain",
        )));
    }
    let lat = scale(y, factor);
    let lon = scale(x, factor);
    encode_value(lat.wrapping_sub(previous.0), out);
    encode_value(lon.wrapping_sub(previous.1), out);
    *previous = (lat, lon);
    Ok(())
}

fn encode_line<C: Coordinates + ?Sized>(points: &C, factor: f64) -> PyResult<String> {
    let mut out = Vec::with_capacity(points.coord_count().saturating_mul(8));
    let mut previous = (0_i64, 0_i64);
    for point in points.iter_coords() {
        encode_xy(point.x, point.y, factor, &mut out, &mut previous)?;
    }
    Ok(String::from_utf8(out).expect("encoded polyline chunks are ASCII"))
}

fn encode_point(point: Point, factor: f64) -> PyResult<String> {
    // Construct the encoding directly — no Point→Vec→CoordSeq detour.
    let mut out = Vec::with_capacity(16);
    let mut previous = (0_i64, 0_i64);
    encode_xy(point.x, point.y, factor, &mut out, &mut previous)?;
    Ok(String::from_utf8(out).expect("encoded polyline chunks are ASCII"))
}

fn encode_shape(shape: &Shape, factor: f64) -> PyResult<String> {
    match shape {
        Shape::LineString(points) => encode_line(points, factor),
        Shape::Point(point) => encode_point(*point, factor),
        Shape::Empty(GeometryKind::LineString | GeometryKind::Point, axes)
            if *axes == CoordinateAxes::XY =>
        {
            Ok(String::new())
        },
        Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => Err(errors::geometry_type_err_with(
            "to_polyline requires a LineString or Point",
            "LineString or Point",
            Some(shape.geometry_type()),
        )),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", extended.kind())
                .into(),
        ),
    }
}

/// Decode polyline bytes straight into SoA columns (no intermediate
/// `Vec<Point>` staging). Returns the sealed coordinate sequence.
fn decode_line(data: &str, factor: f64) -> PyResult<CoordSeq> {
    // Each vertex needs at least one byte for latitude and one for longitude.
    let capacity = (data.len() / 2).max(2);
    let mut builder = CoordSeqBuilder::with_capacity(CoordinateAxes::XY, capacity);
    let mut pos = 0_usize;
    let bytes = data.as_bytes();
    let (mut lat, mut lon) = (0_i64, 0_i64);
    // Hoist constant domain bounds once for the whole stream.
    let lat_bound = (90.0 * factor) as i64;
    let lon_bound = (180.0 * factor) as i64;
    let out_of_domain = |offset: usize| {
        errors::parse_error_at(
            "polyline coordinate is outside the longitude/latitude domain",
            crate::error::ParseFormat::Polyline,
            offset,
        )
    };
    loop {
        let pair_start = pos;
        let Some(delta_lat) = decode_value(bytes, &mut pos, data)? else {
            break;
        };
        let Some(delta_lon) = decode_value(bytes, &mut pos, data)? else {
            return Err(errors::parse_error_at(
                "polyline data ended between a latitude and its longitude",
                crate::error::ParseFormat::Polyline,
                pos,
            ));
        };
        // The accumulated scaled coordinates must stay in the WGS84 domain
        // — the output is tagged OGC:CRS84, so a wrapped or absurd stream
        // is malformed input, not data.
        lat = lat
            .checked_add(delta_lat)
            .ok_or_else(|| out_of_domain(pair_start))?;
        lon = lon
            .checked_add(delta_lon)
            .ok_or_else(|| out_of_domain(pair_start))?;
        if lat.abs() > lat_bound || lon.abs() > lon_bound {
            return Err(out_of_domain(pair_start));
        }
        let x = lon as f64 / factor;
        let y = lat as f64 / factor;
        // Point::new validates finiteness; polyline domain gates above keep
        // values finite, so the builder path matches the prior error surface.
        Point::new(x, y).map_err(|error| {
            errors::parse_error_at(
                error.to_string(),
                crate::error::ParseFormat::Polyline,
                pair_start,
            )
        })?;
        builder.push_xyzm(x, y, None, None);
    }
    builder.finish().map_err(PyErr::from)
}

fn shape_from_decoded_polyline(coords: CoordSeq) -> Shape {
    match coords.len() {
        0 => Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY),
        1 => Shape::Point(coords.point_at(0)),
        _ => Shape::LineString(LineSeq::from_proven(coords)),
    }
}

/// Python-style single-quoted char for parse messages (`'\x01'`, not Rust
/// `Debug`'s `'\u{1}'`).
fn python_char_repr(byte: u8) -> String {
    match byte {
        b'\'' => r"'\''".to_owned(),
        b'\\' => r"'\\'".to_owned(),
        b'\n' => r"'\n'".to_owned(),
        b'\r' => r"'\r'".to_owned(),
        b'\t' => r"'\t'".to_owned(),
        0x20..=0x7E => format!("'{}'", char::from(byte)),
        _ => format!("'\\x{byte:02x}'"),
    }
}

/// Double-quoted string with Python-style `\xNN` for non-printables, matching
/// sibling codec messages that echo the offending input.
fn python_str_repr(value: &str) -> String {
    let capacity = value.len().wrapping_mul(4).wrapping_add(2);
    let mut out = String::with_capacity(capacity);
    out.push('"');
    for byte in value.bytes() {
        match byte {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x20..=0x7E => out.push(char::from(byte)),
            _ => {
                use std::fmt::Write as _;
                write!(out, "\\x{byte:02x}").expect("writing hexadecimal to String");
            },
        }
    }
    out.push('"');
    out
}

/// One zig-zag value from the byte stream; `None` at clean end-of-input.
fn decode_value(bytes: &[u8], pos: &mut usize, source: &str) -> PyResult<Option<i64>> {
    let mut bits = 0_i64;
    let mut shift = 0_u32;
    loop {
        // Reject before applying: a chunk at bit 60+ could wrap the
        // accumulator through the sign bit.
        if shift >= 60 {
            return Err(errors::parse_error_at(
                "polyline value overflows",
                crate::error::ParseFormat::Polyline,
                *pos,
            ));
        }
        let Some(&byte) = bytes.get(*pos) else {
            return if shift == 0 {
                Ok(None)
            } else {
                Err(errors::parse_error_at(
                    "polyline data ends mid-value",
                    crate::error::ParseFormat::Polyline,
                    *pos,
                ))
            };
        };
        let byte_pos = *pos;
        *pos = pos.wrapping_add(1);
        let Some(chunk) = byte.checked_sub(63).filter(|chunk| *chunk < 0x40) else {
            return Err(errors::parse_error_at(
                format!(
                    "invalid polyline character {} in {}",
                    python_char_repr(byte),
                    python_str_repr(source),
                ),
                crate::error::ParseFormat::Polyline,
                byte_pos,
            ));
        };
        bits |= i64::from(chunk & 0x1F) << shift;
        shift = shift.wrapping_add(5);
        if chunk < 0x20 {
            let value = if bits & 1 != 0 {
                !(bits >> 1)
            } else {
                bits >> 1
            };
            return Ok(Some(value));
        }
    }
}

/// `to_polyline` is WGS84 by definition: a bare-coordinate geometry is
/// trusted to be lon/lat; only the shared WGS84-family frames (same set as
/// GeoJSON: EPSG:4326/4979 and OGC:CRS84/h) are accepted without reproject.
fn require_polyline_crs(crs: Option<&str>) -> PyResult<()> {
    if is_wgs84_family_crs(crs) {
        Ok(())
    } else {
        Err(CRSError::new_err(
            "to_polyline requires WGS84 longitude/latitude coordinates (EPSG:4326, \
             EPSG:4979, OGC:CRS84, or OGC:CRS84h; polylines are WGS84 by definition); \
             use to_space(...) first",
        ))
    }
}

/// Encode every present row of an array (each must be a `LineString` or `Point`).
pub(crate) fn present_polylines_of(
    array: &PyGeometryArray,
    factor: f64,
) -> PyResult<Vec<(usize, String)>> {
    require_polyline_crs(array.crs_str())?;
    let present_count = array
        .missing()
        .map_or(array.len(), storage::ValidityMask::present_count);
    let mut output = Vec::with_capacity(present_count);
    for row in array.row_operation().present_rows() {
        let logical = row.logical();
        let encoded = row
            .row()
            .with_shape(|shape| {
                if shape.has_z() || shape.has_m() {
                    return Err(crate::geometry::GeometryErrorKind::ordinate_dropped(
                        "to_polyline",
                    )
                    .into());
                }
                encode_shape(shape, factor)
            })
            .map_err(PyErr::from)?
            .map_err(|error| note_array_row(error, logical))?;
        output.push((logical, encoded));
    }
    Ok(output)
}

/// Encode one geometry (must be a `LineString` or `Point`).
pub(crate) fn polyline_of(geometry: &PyGeometry, factor: f64) -> PyResult<String> {
    require_polyline_crs(geometry.crs_str())?;
    if geometry.shape.has_z() || geometry.shape.has_m() {
        return Err(crate::geometry::GeometryErrorKind::ordinate_dropped("to_polyline").into());
    }
    encode_shape(geometry.shape.shape(), factor)
}

/// Decode polyline text into ``LineString``/``Point`` geometries.
///
/// The Google Encoded Polyline Algorithm Format — the compact lat/lon
/// route encoding used by Google Maps, OSRM, and Valhalla. Accepts one
/// string (returns a ``Point`` for one coordinate, otherwise a ``LineString``)
/// or an iterable/dataframe/Arrow column of strings/``None`` rows (returns a
/// `GeometryArray` with missing rows). Polylines are WGS84 by definition, so results carry OGC:CRS84
/// unless ``crs=None`` explicitly requests a CRS-free result;
/// ``epoch`` restores coordinate-epoch metadata on round-trip.
///
/// Parameters
/// ----------
/// data : str, iterable of str, or dataframe/Arrow column
///     Encoded polyline text or a pandas/Polars Series or PyArrow
///     Array/ChunkedArray. Missing column values become missing rows.
/// precision : int, default 5
///     Decimal digits encoded per ordinate (``0`` to ``11``); 5 is the
///     classic default, 6 the high-resolution variant.
/// crs : CRS-like or None
///     Space for the decoded longitude/latitude coordinates. Only WGS84
///     longitude/latitude CRS are valid. When neither ``crs`` nor ``space``
///     is supplied, use ``OGC:CRS84``. Pass ``crs=None`` for CRS-free output.
/// epoch : numeric scalar or 0-D numeric array, optional
///     Coordinate epoch (decimal year) to attach as frame metadata.
/// model : {"planar", "chart", "spherical"}, optional
///     Curve model for the decoded coordinates. Omission uses Planar.
/// space : Space, optional
///     Complete WGS84 coordinate interpretation. It cannot be combined with
///     separate ``crs``, ``epoch``, or ``model`` values.
///
/// Returns
/// -------
/// Point, LineString, or GeometryArray
///     A ``Point`` when the encoding has one coordinate, a ``LineString``
///     for two or more, or a `GeometryArray` for iterable input.
///
/// Raises
/// ------
/// ParseError
///     If the text is not valid polyline data.
/// GeometryError
///     If ``precision`` is out of range or the curve model is incompatible
///     with the decoded coordinates.
/// CRSError
///     If ``epoch`` is set without ``crs``, ``crs`` is not a WGS84-family CRS,
///     or the selected Space cannot be constructed for the frame.
/// TypeError
///     If ``space`` is combined with non-None ``crs``, ``epoch``, or ``model``
///     values, or ``model`` is not supported.
///
/// See Also
/// --------
/// Geometry.to_polyline : Encode a LineString or Point as a polyline.
///
/// Examples
/// --------
/// >>> import gometry as gm
/// >>> gm.from_polyline('_p~iF~ps|U_ulLnnqC_mqNvxq`@').to_wkt()
/// 'LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252)'
#[pyfunction]
#[pyo3(
    signature = (data, *, precision = 5, crs = Wgs84DefaultCrs::Default, epoch = None, model = None, space = None),
    text_signature = "(data, *, precision=5, crs=..., epoch=None, model=None, space=None)"
)]
pub(crate) fn from_polyline(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    #[pyo3(from_py_with = crate::strict_i32)] precision: i32,
    crs: Wgs84DefaultCrs,
    epoch: Option<&Bound<'_, PyAny>>,
    model: Option<&str>,
    space: Option<&PySpace>,
) -> PyResult<Py<PyAny>> {
    let factor = polyline_precision_factor(precision)?;
    let space = resolve_polyline_space(crs, epoch, model, space)?;
    let column = support::normalize_column(data, support::ColumnReader::Rows)?;
    let data = column.as_ref().map_or(data, |column| column.as_any());
    let decode_tagged = |text: &str| -> PyResult<Shape> {
        let points = decode_line(text, factor)
            .map_err(|err| errors::tag_parse_format(err, crate::error::ParseFormat::Polyline))?;
        let shape = shape_from_decoded_polyline(points);
        admit_polyline_model(&shape, &space)?;
        Ok(shape)
    };
    if let Ok(text) = data.cast::<pyo3::types::PyString>() {
        let text = text.to_cow()?.into_owned();
        let shape = py.detach(move || decode_tagged(&text))?;
        return Ok(Typed(PyGeometry::with_frame(shape, space))
            .into_pyobject(py)?
            .unbind());
    }
    let error = || PyTypeError::new_err("expected polyline string or iterable of strings");
    let iter = crate::py_iter_or_error(data, error)?;
    let array = stream_bulk(
        crate::optional_len(data)?.unwrap_or_default(),
        iter,
        space.clone(),
        None,
        |item, _row| {
            let text = item
                .cast::<pyo3::types::PyString>()
                .map_err(|_| error())?
                .to_cow()?;
            Ok(GeometryRow::Present(StreamedRow {
                shape: decode_tagged(text.as_ref())?,
                space: space.clone(),
            }))
        },
    )?;
    Ok(array.into_pyobject(py)?.unbind().into())
}
