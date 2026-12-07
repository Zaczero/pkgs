//! MapLibre Tile v2 encoding of admitted, tile-local integer feature geometry.

mod attributes;
mod decode;
mod ordinates;
mod rich;
mod topology;

use mlt_core::encoder::{EncoderConfig, Profile, WireVersion};
use mlt_core::geo_types::Coord;
use mlt_core::{FeatureWriter, GeometryType, LayerWriter, MltError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::PyGeometryArray;
use crate::array::ArrayRow;
use crate::geometry::{Point, Polygon, Shape};
use crate::py::errors::{CRSError, GeometryError};
use crate::py::feature_views::FeaturePropertyRows;
use crate::py::space::PySpace;
use crate::vector_tile::feature_id;

fn codec_error(error: &MltError) -> PyErr {
    GeometryError::new_err(error.to_string())
}

fn config() -> EncoderConfig {
    EncoderConfig::from_profile(Profile::FastEncoding).with_wire_version(WireVersion::V02)
}
fn check_extent(extent: u32) -> PyResult<()> {
    if !extent.is_power_of_two() || !(64..=(1 << 21)).contains(&extent) {
        return Err(GeometryError::new_err(
            "MLT v2 extent must be a power of two from 64 to 2097152",
        ));
    }
    Ok(())
}

/// The upstream row writer elides a zero-row layer. A named empty layer is observable:
/// selecting it must return an empty result, not a missing-layer error. This is the single
/// empty plain-XY production of the pinned v2 grammar, not a second geometry encoder.
fn empty_xy(name: &str, extent: u32) -> PyResult<Vec<u8>> {
    if name.is_empty() {
        return Err(GeometryError::new_err(
            "an MLT layer name must not be empty",
        ));
    }
    let name_len = u32::try_from(name.len())
        .map_err(|_| GeometryError::new_err("MLT layer name exceeds uint32"))?;
    // Uniform Point, zero rows, plain layout; Predicted XY stream with its one-byte
    // predictor header, then zero columns. Six is the exponent of the minimum extent.
    let geometry = [
        0x10 | (extent.ilog2() as u8).wrapping_sub(6),
        0,
        0,
        0x10,
        1,
        0,
        0,
    ];
    // A name is a uint32; its varint plus these eight fixed bytes fit comfortably in u64.
    let body_len = u64::from(name_len)
        .wrapping_add(prost::length_delimiter_len(name.len()) as u64)
        .wrapping_add(1)
        .wrapping_add(geometry.len() as u64);
    let frame_len =
        u32::try_from(body_len).map_err(|_| GeometryError::new_err("MLT frame exceeds uint32"))?;
    let size = (frame_len as usize)
        .checked_add(prost::length_delimiter_len(frame_len as usize))
        .ok_or_else(|| GeometryError::new_err("MLT frame exceeds the addressable size"))?;
    let mut out = Vec::with_capacity(size);
    prost::encoding::encode_varint(u64::from(frame_len), &mut out);
    out.push(2);
    prost::encoding::encode_varint(u64::from(name_len), &mut out);
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(&geometry);
    Ok(out)
}

fn local_coord(p: Point) -> Option<Coord<i32>> {
    let admitted =
        |x: f64| x.fract() == 0.0 && (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&x);
    (admitted(p.x) && admitted(p.y)).then_some(Coord {
        x: p.x as i32,
        y: p.y as i32,
    })
}

/// Feed checked coordinates to the codec without allocating a temporary ring.
/// If a coordinate is inadmissible the caller discards the unfinished feature.
fn path<I, F>(points: I, row: usize, emit: F) -> PyResult<()>
where
    I: IntoIterator<Item = Point>,
    F: FnOnce(&mut dyn Iterator<Item = Coord<i32>>) -> Result<(), MltError>,
{
    let mut invalid = false;
    let mut coords = points.into_iter().map_while(|p| {
        let c = local_coord(p);
        invalid |= c.is_none();
        c
    });
    let result = emit(&mut coords);
    if invalid {
        return Err(GeometryError::new_err(format!(
            "feature {row}: local MLT coordinates must be signed 32-bit integers"
        )));
    }
    result.map_err(|e| codec_error(&e))
}

fn polygon(feature: &mut FeatureWriter<'_, '_>, value: &Polygon, row: usize) -> PyResult<()> {
    let shell = value.shell().ok_or_else(|| {
        GeometryError::new_err(format!(
            "feature {row}: a full surface has no tile-local outline"
        ))
    })?;
    path(shell.iter(), row, |points| {
        feature.exterior_ring(points).map(|_| ())
    })?;
    for hole in value.holes() {
        path(hole.iter(), row, |points| feature.hole(points).map(|_| ()))?;
    }
    Ok(())
}

fn write_feature<'a>(
    layer: &mut LayerWriter<'a>,
    shape: &Shape,
    id: Option<u64>,
    row: usize,
    attributes: &mut attributes::Bindings<'a>,
) -> PyResult<()> {
    if shape.has_z() || shape.has_m() {
        return Err(GeometryError::new_err(format!(
            "feature {row}: local XY encoding cannot discard Z or M"
        )));
    }
    let mut feature = match shape {
        Shape::Point(p) => {
            let mut f = layer.feature(GeometryType::Point);
            path([*p], row, |c| f.points(c).map(|_| ()))?;
            f
        },
        Shape::MultiPoint(p) if p.member_count() == p.len() => {
            let mut f = layer.feature(GeometryType::MultiPoint);
            path(p.points(), row, |c| f.points(c).map(|_| ()))?;
            f
        },
        Shape::LineString(l) => {
            let mut f = layer.feature(GeometryType::LineString);
            path(l.iter(), row, |c| f.line(c).map(|_| ()))?;
            f
        },
        Shape::MultiLineString(ls) if ls.member_count() == ls.len() => {
            let mut f = layer.feature(GeometryType::MultiLineString);
            for l in ls.iter() {
                path(l.iter(), row, |c| f.line(c).map(|_| ()))?;
            }
            f
        },
        Shape::Polygon(p) => {
            let mut f = layer.feature(GeometryType::Polygon);
            polygon(&mut f, p, row)?;
            f
        },
        Shape::MultiPolygon(ps) if ps.member_count() == ps.len() => {
            let mut f = layer.feature(GeometryType::MultiPolygon);
            for p in ps.iter() {
                polygon(&mut f, p, row)?;
            }
            f
        },
        Shape::MultiPoint(_) | Shape::MultiLineString(_) | Shape::MultiPolygon(_) => {
            return Err(GeometryError::new_err(format!(
                "feature {row}: cannot discard empty members"
            )));
        },
        Shape::GeometryCollection(_) | Shape::Empty(..) | Shape::Extended(_) => {
            return Err(GeometryError::new_err(format!(
                "feature {row}: expected nonempty tile-local simple features"
            )));
        },
    };
    feature.id(id);
    attributes.row(&mut feature)?;
    feature.finish().map_err(|e| codec_error(&e))
}

fn admit_local(array: &PyGeometryArray, extent: u32) -> PyResult<()> {
    check_extent(extent)?;
    if array.crs_str().is_some() || array.epoch().is_some() {
        return Err(CRSError::new_err(
            "tile-local MLT coordinates must not have a CRS or epoch",
        ));
    }
    Ok(())
}

#[pyfunction(name = "_mlt_encode_local")]
fn encode_local<'py>(
    py: Python<'py>,
    name: &str,
    geometries: &Bound<'py, PyGeometryArray>,
    properties: &Bound<'py, FeaturePropertyRows>,
    ids: &Bound<'py, PyAny>,
    extent: u32,
) -> PyResult<Bound<'py, PyBytes>> {
    let array = geometries.get();
    admit_local(array, extent)?;
    if array.len() == 0 {
        return PyBytes::from_slices(py, [empty_xy(name, extent)?.as_slice()]);
    }
    let mut attrs = attributes::Attributes::admit(py, &properties.borrow(), array.len())?;
    let feature_ids = (0..array.len())
        .map(|row| feature_id(&ids.get_item(row)?, row))
        .collect::<PyResult<Vec<_>>>()?;
    let bytes = py.detach(|| -> PyResult<Vec<u8>> {
        let mut layer = LayerWriter::new(name, extent).map_err(|e| codec_error(&e))?;
        let mut attributes = attrs.bind(&mut layer)?;
        for (row, (id, geom)) in feature_ids
            .into_iter()
            .zip(array.row_operation().rows_with_missing(|| ()))
            .enumerate()
        {
            crate::check_detached_python_signals(row)?;
            let ArrayRow::Present(g) = geom else {
                return Err(GeometryError::new_err(format!(
                    "feature {row}: missing geometry cannot be encoded as an MLT feature"
                )));
            };
            g.row().try_with_shape(|shape| {
                write_feature(&mut layer, shape, id, row, &mut attributes)
            })?;
        }
        layer.encode(config()).map_err(|e| codec_error(&e))
    })?;
    PyBytes::from_slices(py, [bytes.as_slice()])
}

/// Prepare ordinary XY features without allocating or validating Mapbox geometry commands.
#[pyfunction(name = "_mlt_prepare_xy_grid")]
#[pyo3(signature=(geometries,target,bounds,tile,extent,buffer,clip,raise_on_collapse,tolerance,douglas_peucker))]
#[expect(
    clippy::too_many_arguments,
    reason = "private bridge for tile selection and grid policies"
)]
fn prepare_xy(
    py: Python<'_>,
    geometries: &Bound<'_, PyGeometryArray>,
    target: &PySpace,
    bounds: Option<(f64, f64, f64, f64)>,
    tile: Option<(u32, u32, u32)>,
    extent: u32,
    buffer: &Bound<'_, PyBytes>,
    clip: bool,
    raise_on_collapse: bool,
    tolerance: f64,
    douglas_peucker: bool,
) -> PyResult<(Py<PyGeometryArray>, Vec<usize>)> {
    if geometries.get().has_z() || geometries.get().has_m() {
        return Err(GeometryError::new_err(
            "XY grid preparation cannot discard Z or M",
        ));
    }
    crate::vector_tile::prepare_xy_grid(
        py,
        geometries.as_any(),
        bounds,
        tile,
        extent,
        buffer,
        clip,
        raise_on_collapse,
        tolerance,
        douglas_peucker,
        0,
        Some(target),
        |_, shape| Ok(!shape.is_empty()),
    )
}

#[pyfunction(name = "_mlt_validate_properties")]
fn validate_properties(
    py: Python<'_>,
    rows: &Bound<'_, FeaturePropertyRows>,
    count: usize,
) -> PyResult<()> {
    let mut attrs = attributes::Attributes::admit(py, &rows.borrow(), count)?;
    let mut schema = LayerWriter::new("validation", 4096).map_err(|e| codec_error(&e))?;
    attrs.bind(&mut schema)?;
    Ok(())
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<topology::Topology>()?;
    module.add_function(wrap_pyfunction!(validate_properties, module)?)?;
    module.add_function(wrap_pyfunction!(ordinates::encode, module)?)?;
    module.add_function(wrap_pyfunction!(rich::encode, module)?)?;
    module.add_function(wrap_pyfunction!(prepare_xy, module)?)?;
    module.add_function(wrap_pyfunction!(encode_local, module)?)?;
    module.add_function(wrap_pyfunction!(decode::decode_local, module)?)?;
    Ok(())
}
