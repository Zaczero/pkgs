//! The decoded integer grid owns its columns. Renderers borrow them as read-only arrays;
//! callers only pay for Gometry shapes when requesting a simple-features conversion.
use std::convert::Infallible;

use mlt_core::geo_types::{Coord, Geometry, LineString, Polygon as GeoPolygon};
use mlt_core::{GeometryLayout, GeometryValues};
use numpy::{Element, PyArray1, PyArrayMethods as _};
use pyo3::prelude::*;

use crate::array::StreamingShapes;
use crate::geometry::{CoordSeq, CoordinateAxes, LineSeq, Point, Polygon, Ring, Shape};
use crate::py::errors::{GeometryError, RepresentabilityError};
use crate::py::numpy::{
    FrozenSliceOr, ImmutableSliceOwner, frozen_i64_owner, frozen_slice_view_or, reject_masked_array,
};
use crate::{PyGeometryArray, Space};

#[pyclass(frozen, immutable_type, name = "_MLTTopology", module = "gometry._lib")]
pub(super) struct Topology(pub(super) GeometryValues);
impl frozen_i64_owner::Sealed for Topology {}
// Both types are heap columns in the immutable GeometryValues; none of our methods mutate them.
impl ImmutableSliceOwner<i32> for Topology {}
impl ImmutableSliceOwner<u32> for Topology {}

fn view<'py, E: Element>(
    owner: &Bound<'py, Topology>,
    get: impl for<'a> FnOnce(&'a GeometryValues) -> &'a [E],
) -> PyResult<Bound<'py, PyArray1<E>>>
where
    Topology: ImmutableSliceOwner<E>,
{
    frozen_slice_view_or(
        owner,
        |t| Ok(FrozenSliceOr::Borrowed(get(&t.0))),
        |_, never: Infallible| match never {},
    )?
    .into_bound(owner.py())
    .cast_into()
    .map_err(Into::into)
}
fn optional<'py>(
    owner: &Bound<'py, Topology>,
    pick: fn(&GeometryValues) -> Option<&[u32]>,
) -> PyResult<Option<Bound<'py, PyArray1<u32>>>> {
    if pick(&owner.get().0).is_none() {
        return Ok(None);
    }
    view(owner, |g| pick(g).expect("admitted immutable column")).map(Some)
}

fn coordinates(points: impl ExactSizeIterator<Item = Coord<i32>>) -> PyResult<CoordSeq> {
    let (x, y) = points.map(|p| (f64::from(p.x), f64::from(p.y))).unzip();
    Ok(CoordSeq::try_from_vecs(x, y, None, None)?)
}
fn line(value: &LineString<i32>) -> PyResult<LineSeq> {
    Ok(LineSeq::try_new(coordinates(value.0.iter().copied())?)?)
}
fn polygon(value: &GeoPolygon<i32>) -> PyResult<Polygon> {
    let ring = |r: &LineString<i32>| {
        Ok::<_, PyErr>(Ring::try_from_closed(coordinates(r.0.iter().copied())?)?)
    };
    Ok(Polygon::new(
        ring(value.exterior())?,
        value
            .interiors()
            .iter()
            .map(ring)
            .collect::<PyResult<_>>()?,
    ))
}
fn shape(g: &Geometry<i32>) -> PyResult<Shape> {
    Ok(match g {
        Geometry::Point(p) => Shape::Point(Point::new_raw_xy(f64::from(p.x()), f64::from(p.y()))),
        Geometry::LineString(l) => Shape::LineString(line(l)?),
        Geometry::Polygon(p) => Shape::Polygon(polygon(p)?),
        Geometry::MultiPoint(v) => {
            Shape::multi_point(CoordinateAxes::XY, coordinates(v.0.iter().map(|p| p.0))?)
        },
        Geometry::MultiLineString(v) => Shape::multi_line_string(
            CoordinateAxes::XY,
            v.0.iter().map(line).collect::<PyResult<_>>()?,
        ),
        Geometry::MultiPolygon(v) => Shape::multi_polygon(
            CoordinateAxes::XY,
            v.0.iter().map(polygon).collect::<PyResult<_>>()?,
        ),
        Geometry::Line(_)
        | Geometry::Rect(_)
        | Geometry::Triangle(_)
        | Geometry::GeometryCollection(_) => {
            return Err(GeometryError::new_err("unrepresentable local MLT geometry"));
        },
    })
}

/// Keep the outer iterable one-pass. Read each triple without per-row temporary storage;
/// the scalar admission is shared with other Gometry integer-input boundaries.
fn integer_triples<T: pyo3::buffer::Element>(
    values: &Bound<'_, PyAny>,
    what: &str,
    swap: fn(T) -> T,
    integer: impl Fn(&Bound<'_, PyAny>) -> PyResult<T>,
) -> PyResult<Vec<[T; 3]>> {
    use crate::boundary::buffer_endian::{
        buffer_format_is_native_endian, buffer_item_count, try_typed_buffer,
    };
    reject_masked_array(values)?;
    if let Some(buffer) = try_typed_buffer::<T>(values)? {
        let count = buffer_item_count(&buffer)?;
        if !matches!(buffer.shape(), [_, 3]) {
            return Err(GeometryError::new_err(format!(
                "{what} matrix must have shape (n, 3)"
            )));
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        // CPython snapshots logical element order even for strided buffers; release
        // the exporter after this finite capture, before building the topology.
        let mut words = buffer.to_vec(values.py())?;
        if !buffer_format_is_native_endian(buffer.format()) {
            for v in &mut words {
                *v = swap(*v);
            }
        }
        return Ok(words.into_chunks::<3>());
    }
    crate::collect_py_iter(values, |row| {
        let len = row.len()?;
        if len != 3 {
            return Err(GeometryError::new_err(format!(
                "each {what} must contain three integers, got {len}"
            )));
        }
        Ok([
            integer(&row.get_item(0)?)?,
            integer(&row.get_item(1)?)?,
            integer(&row.get_item(2)?)?,
        ])
    })
}

#[pymethods]
impl Topology {
    #[staticmethod]
    fn mesh(
        py: Python<'_>,
        vertices: &Bound<'_, PyAny>,
        triangles: &Bound<'_, PyAny>,
        exponent: i8,
        relative_to_ground: bool,
    ) -> PyResult<Self> {
        let step = mlt_core::ZStep::new(exponent).map_err(|e| super::codec_error(&e))?;
        let axis = mlt_core::ZAxis {
            step,
            mode: if relative_to_ground {
                mlt_core::HeightMode::RelativeToGround
            } else {
                mlt_core::HeightMode::Absolute
            },
        };
        let vertices = integer_triples(
            vertices,
            "vertex",
            i32::swap_bytes,
            crate::strict_i32_overflow,
        )?;
        let triangles = integer_triples(triangles, "triangle", u32::swap_bytes, |v| {
            crate::py_index_object("vertex index", v)?.extract::<u32>()
        })?;
        py.detach(|| {
            let count = u32::try_from(vertices.len())
                .map_err(|_| GeometryError::new_err("too many MLT vertices"))?;
            u32::try_from(triangles.len())
                .map_err(|_| GeometryError::new_err("too many MLT triangles"))?;
            if vertices.is_empty() || triangles.is_empty() {
                return Err(GeometryError::new_err(
                    "a mesh requires vertices and triangles",
                ));
            }
            if let Some((i, _)) = triangles
                .iter()
                .enumerate()
                .find(|(_, face)| face.iter().any(|&v| v >= count))
            {
                return Err(GeometryError::new_err(format!(
                    "triangle {i} references a vertex outside the mesh"
                )));
            }
            let mut geometry = GeometryValues::new_meshes();
            geometry.push_mesh(vertices.iter().map(|&[x, y, _]| Coord { x, y }), &triangles);
            drop(triangles);
            let z = vertices.into_iter().map(|v| v[2]).collect::<Vec<_>>();
            geometry
                .add_z(axis, &z)
                .map_err(|e| super::codec_error(&e))?;
            Ok(Self(geometry))
        })
    }
    fn __len__(&self) -> usize {
        self.0.feature_count()
    }
    #[getter]
    fn layout(&self) -> &'static str {
        match self.0.layout() {
            GeometryLayout::Plain => "plain",
            GeometryLayout::Tessellated => "tessellated",
            GeometryLayout::Meshes => "mesh",
        }
    }
    #[getter]
    fn z_axis(&self) -> Option<(i8, &'static str)> {
        self.0.z_axis().map(|z| {
            (z.step.exponent(), match z.mode {
                mlt_core::HeightMode::Absolute => "absolute",
                mlt_core::HeightMode::RelativeToGround => "relative to ground",
            })
        })
    }
    #[getter]
    fn geometry_types<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyArray1<u8>>> {
        PyArray1::try_from_vec(py, self.0.vector_types().iter().map(|&v| v as u8).collect())
    }
    #[getter]
    fn vertices<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, numpy::PyArray2<i32>>> {
        let g = &slf.get().0;
        let stride = g.stride();
        let coords = g.vertices().unwrap_or_default();
        view(slf, |g| g.vertices().unwrap_or_default())?
            .reshape([coords.chunks_exact(stride).len(), stride])
    }
    #[getter]
    fn triangles<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<Option<Bound<'py, numpy::PyArray2<u32>>>> {
        let Some(indices) = slf.get().0.index_buffer() else {
            return Ok(None);
        };
        view(slf, |g| g.index_buffer().unwrap_or_default())?
            .reshape([indices.len() / 3, 3])
            .map(Some)
    }
    #[getter]
    fn geometry_offsets<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<Option<Bound<'py, PyArray1<u32>>>> {
        optional(slf, GeometryValues::geometry_offsets)
    }
    #[getter]
    fn part_offsets<'py>(slf: &Bound<'py, Self>) -> PyResult<Option<Bound<'py, PyArray1<u32>>>> {
        optional(slf, GeometryValues::part_offsets)
    }
    #[getter]
    fn ring_offsets<'py>(slf: &Bound<'py, Self>) -> PyResult<Option<Bound<'py, PyArray1<u32>>>> {
        optional(slf, GeometryValues::ring_offsets)
    }
    #[getter]
    fn triangle_offsets<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<Option<Bound<'py, PyArray1<u32>>>> {
        optional(slf, GeometryValues::triangle_offsets)
    }

    fn geometries(&self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        materialize_xy(py, &self.0)
    }
}

/// Convert parsed XY directly when the consumer did not request a render layer.
pub(super) fn materialize_xy(
    py: Python<'_>,
    geometry: &GeometryValues,
) -> PyResult<PyGeometryArray> {
    if geometry.layout() != GeometryLayout::Plain || geometry.z_axis().is_some() {
        return Err(RepresentabilityError::new_err(
            "Features cannot retain tile triangles or a vertical reference; use the layer's vertex and topology columns",
        ));
    }
    py.detach(|| {
        let mut rows = StreamingShapes::with_capacity(0, geometry.feature_count());
        // Refill native XY paths; no encoded GeoJSON or Python row objects are created.
        let mut geom = Geometry::Point(mlt_core::geo_types::Point::new(0, 0));
        for i in 0..geometry.feature_count() {
            crate::check_detached_python_signals(i)?;
            geometry
                .to_geojson_into(i, &mut geom)
                .map_err(|e| super::decode::invalid(&e))?;
            rows.try_push(shape(&geom)?)?;
        }
        rows.finish(Space::default()).map_err(Into::into)
    })
}
