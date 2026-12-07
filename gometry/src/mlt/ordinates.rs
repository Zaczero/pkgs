//! Author outlined tile-local XYZ/M features without separating a vertex from its ordinates.
//! TileFeatureBuilder winds each polygon and permutes its per-vertex values together.
use mlt_core::geo_types::{
    Coord, Geometry, LineString, MultiLineString, MultiPoint, MultiPolygon, Polygon as GeoPolygon,
};
use mlt_core::{HeightMode, MValue, PropKind, TileLayer, ZAxis, ZStep};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::attributes::Attributes;
use super::codec_error;
use crate::PyGeometryArray;
use crate::array::ArrayRow;
use crate::geometry::{Point, Polygon, Ring, Shape};
use crate::py::errors::GeometryError;
use crate::py::feature_views::FeaturePropertyRows;

struct OrdinateRow<'a> {
    row: usize,
    axis: Option<ZAxis>,
    m_name: Option<&'a str>,
    z: Vec<i32>,
    m: Vec<f64>,
}
impl OrdinateRow<'_> {
    fn coord(&mut self, p: Point) -> PyResult<Coord<i32>> {
        let c = super::local_coord(p).ok_or_else(|| {
            GeometryError::new_err(format!(
                "feature {}: local XY coordinates must be signed 32-bit integers",
                self.row
            ))
        })?;
        match (self.axis, p.z()) {
            (Some(axis), Some(height)) => {
                // This is a lossless admission check, not a closeness test. A grid has
                // one zero, so both signed input zeros describe that same elevation.
                let z=axis.step.z(height).filter(|&z| (axis.step.elevation(z)-height).abs().to_bits()==0).ok_or_else(||
                    GeometryError::new_err(format!("feature {}: elevation {height} m is not exactly representable at the requested Z step", self.row))
                )?;
                self.z.push(z);
            },
            (None, None) => {},
            (Some(_), None) => {
                return Err(GeometryError::new_err(format!(
                    "feature {} has no Z; every vertex on a Z layer must have elevation",
                    self.row
                )));
            },
            (None, Some(_)) => {
                return Err(GeometryError::new_err(format!(
                    "feature {}: Z requires an explicit z_exponent and height_reference",
                    self.row
                )));
            },
        }
        if let Some(m) = p.m() {
            if self.m_name.is_none() {
                return Err(GeometryError::new_err(format!(
                    "feature {}: M requires an explicit m_name",
                    self.row
                )));
            }
            self.m.push(m);
        }
        Ok(c)
    }
    fn ring(&mut self, ring: &Ring) -> PyResult<LineString<i32>> {
        // Gometry rings close on all active axes. MLT stores the first vertex once.
        let mut coords = ring
            .iter()
            .take(ring.len().wrapping_sub(1))
            .map(|p| self.coord(p))
            .collect::<PyResult<Vec<_>>>()?;
        coords.push(
            *coords
                .first()
                .expect("admitted ring has at least three corners"),
        );
        Ok(LineString(coords))
    }
    fn polygon(&mut self, p: &Polygon) -> PyResult<GeoPolygon<i32>> {
        let shell = p.shell().ok_or_else(|| {
            GeometryError::new_err(format!(
                "feature {}: full surface has no tile-local outline",
                self.row
            ))
        })?;
        Ok(GeoPolygon::new(
            self.ring(shell)?,
            p.holes().map(|r| self.ring(r)).collect::<PyResult<_>>()?,
        ))
    }
    fn geometry(&mut self, s: &Shape) -> PyResult<Geometry<i32>> {
        Ok(match s {
            Shape::Point(p) => Geometry::Point(self.coord(*p)?.into()),
            Shape::MultiPoint(ps) if ps.member_count() == ps.len() => {
                Geometry::MultiPoint(MultiPoint(
                    ps.points()
                        .map(|p| self.coord(p).map(Into::into))
                        .collect::<PyResult<_>>()?,
                ))
            },
            Shape::LineString(l) => Geometry::LineString(LineString(
                l.iter().map(|p| self.coord(p)).collect::<PyResult<_>>()?,
            )),
            Shape::MultiLineString(ls) if ls.member_count() == ls.len() => {
                Geometry::MultiLineString(MultiLineString(
                    ls.iter()
                        .map(|l| {
                            Ok(LineString(
                                l.iter().map(|p| self.coord(p)).collect::<PyResult<_>>()?,
                            ))
                        })
                        .collect::<PyResult<_>>()?,
                ))
            },
            Shape::Polygon(p) => Geometry::Polygon(self.polygon(p)?),
            Shape::MultiPolygon(ps) if ps.member_count() == ps.len() => {
                Geometry::MultiPolygon(MultiPolygon(
                    ps.iter()
                        .map(|p| self.polygon(p))
                        .collect::<PyResult<_>>()?,
                ))
            },
            Shape::MultiPoint(_) | Shape::MultiLineString(_) | Shape::MultiPolygon(_) => {
                return Err(GeometryError::new_err(format!(
                    "feature {}: cannot discard empty members",
                    self.row
                )));
            },
            Shape::GeometryCollection(_) | Shape::Extended(_) | Shape::Empty(..) => {
                return Err(GeometryError::new_err(format!(
                    "feature {}: expected a nonempty tile-local simple feature",
                    self.row
                )));
            },
        })
    }
}

#[pyfunction(name = "_mlt_encode_ordinates")]
#[pyo3(signature=(name,geometries,properties,ids,extent,z_axis,m_name))]
pub(super) fn encode<'py>(
    py: Python<'py>,
    name: &str,
    geometries: &Bound<'py, PyGeometryArray>,
    properties: &Bound<'py, FeaturePropertyRows>,
    ids: &Bound<'py, PyAny>,
    extent: u32,
    z_axis: Option<(i8, bool)>,
    m_name: Option<&str>,
) -> PyResult<Bound<'py, PyBytes>> {
    let array = geometries.get();
    super::admit_local(array, extent)?;
    if array.len() == 0 {
        return Err(GeometryError::new_err(
            "cannot preserve declared ordinate metadata on an empty MLT layer",
        ));
    }
    let axis = z_axis
        .map(|(exponent, relative)| {
            Ok::<_, PyErr>(ZAxis {
                step: ZStep::new(exponent).map_err(|e| codec_error(&e))?,
                mode: if relative {
                    HeightMode::RelativeToGround
                } else {
                    HeightMode::Absolute
                },
            })
        })
        .transpose()?;
    let attrs = Attributes::admit(py, &properties.borrow(), array.len())?;
    let ids = (0..array.len())
        .map(|row| crate::vector_tile::feature_id(&ids.get_item(row)?, row))
        .collect::<PyResult<Vec<_>>>()?;
    let bytes = py.detach(|| -> PyResult<Vec<u8>> {
        let mut b = TileLayer::builder(name, extent).map_err(|e| codec_error(&e))?;
        if let Some(axis) = axis {
            b.set_z_axis(axis).map_err(|e| codec_error(&e))?;
        }
        let mk = m_name
            .map(|name| b.add_m_value(name, PropKind::F64))
            .transpose()
            .map_err(|e| codec_error(&e))?;
        let mut attrs = attrs.into_rich(&mut b)?;
        for (row, (id, geom)) in ids
            .into_iter()
            .zip(array.row_operation().rows_with_missing(|| ()))
            .enumerate()
        {
            crate::check_detached_python_signals(row)?;
            let ArrayRow::Present(g) = geom else {
                return Err(GeometryError::new_err(format!(
                    "feature {row}: missing geometry cannot be encoded"
                )));
            };
            g.row().try_with_shape(|s| -> PyResult<()> {
                let mut state = OrdinateRow {
                    row,
                    axis,
                    m_name,
                    z: Vec::new(),
                    m: Vec::new(),
                };
                let mut feature = b.feature(state.geometry(s)?);
                feature.id(id);
                if axis.is_some() {
                    feature.z(state.z).map_err(|e| codec_error(&e))?;
                }
                if let Some(key) = mk
                    && s.has_m()
                {
                    feature
                        .m_value(key, MValue::F64(Some(state.m)))
                        .map_err(|e| codec_error(&e))?;
                }
                attrs.row(&mut feature)?;
                feature.finish().map_err(|e| codec_error(&e))
            })?;
        }
        b.finish()
            .encode(super::config())
            .map_err(|e| codec_error(&e))
    })?;
    PyBytes::from_slices(py, [bytes.as_slice()])
}
