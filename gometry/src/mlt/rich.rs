//! Rebuild a decoded local layer through checked codec builders, retaining measure associations.
use std::ops::Range;

use mlt_core::{GeometryLayout, MValue, MValueKey, MValueScope, PropKind, PropValue, TileLayer};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyString};

use super::attributes::Attributes;
use super::codec_error;
use super::decode::invalid;
use super::topology::Topology;
use crate::py::errors::{GeometryError, RepresentabilityError};
use crate::py::feature_views::FeaturePropertyRows;

/// Owned, type-preserving admission for numeric feature properties and measures.
/// The Python boundary submits native-endian, row-ordered data; a strided or
/// mutable exporter is captured before we detach. The type list defines both
/// scalar and run publication, so they cannot silently choose different widths.
macro_rules! column_cells {
    ($( $kind:ident : $ty:ty => $name:literal ),+ $(,)?) => {
        enum Cells { Bool(std::vec::IntoIter<bool>), $( $kind(std::vec::IntoIter<$ty>), )+ Str(std::vec::IntoIter<String>) }
        impl Cells {
            fn admit(obj: &Bound<'_,PyAny>)->PyResult<(Self,PropKind)> {
                if obj.cast::<pyo3::types::PyTuple>().is_ok(){return Ok((Self::Str(obj.extract::<Vec<String>>()?.into_iter()),PropKind::Str));}
                let dtype=obj.getattr("dtype")?;
                match dtype.getattr("name")?.cast::<PyString>()?.to_str()? {
                    "bool"=>Ok((Self::Bool(bool_values(obj)?.into_iter()),PropKind::Bool)),
                    $( $name=>Ok((Self::$kind(typed_values::<$ty>(obj)?.into_iter()),PropKind::$kind)), )+
                    other=>Err(PyTypeError::new_err(format!("unsupported MLT numeric dtype {other}")))
                }
            }
            fn take(&mut self,n:usize)->MValue { match self {
                Self::Bool(v)=>MValue::Bool(Some(v.by_ref().take(n).collect())),
                $(Self::$kind(v)=>MValue::$kind(Some(v.by_ref().take(n).collect())),)+
                Self::Str(v)=>MValue::Str(Some(v.by_ref().take(n).map(Into::into).collect())),
            }}
            fn cell(&mut self)->Option<PropValue> {match self {
                Self::Bool(v)=>v.next().map(|x|PropValue::Bool(Some(x))),
                $(Self::$kind(v)=>v.next().map(|x|PropValue::$kind(Some(x))),)+
                Self::Str(v)=>v.next().map(|x|PropValue::Str(Some(x.into()))),
            }}
        }
    }
}
column_cells!(I8:i8=>"int8",U8:u8=>"uint8",I32:i32=>"int32",U32:u32=>"uint32",I64:i64=>"int64",U64:u64=>"uint64",F32:f32=>"float32",F64:f64=>"float64");
fn bool_values(obj: &Bound<'_, PyAny>) -> PyResult<Vec<bool>> {
    // NumPy bool stores a byte, not necessarily canonical 0/1 in foreign arrays.
    let bytes = obj.call_method1("view", ("uint8",))?;
    Ok(typed_values::<u8>(&bytes)?
        .into_iter()
        .map(|x| x != 0)
        .collect())
}
fn typed_values<T: pyo3::buffer::Element>(obj: &Bound<'_, PyAny>) -> PyResult<Vec<T>> {
    use crate::boundary::buffer_endian::{
        buffer_format_is_native_endian, buffer_item_count, try_typed_buffer,
    };
    let buffer = try_typed_buffer::<T>(obj)?
        .ok_or_else(|| PyTypeError::new_err("MLT storage does not match its declared dtype"))?;
    let count = buffer_item_count(&buffer)?;
    if buffer.dimensions() != 1 || !buffer_format_is_native_endian(buffer.format()) {
        return Err(PyTypeError::new_err(
            "MLT column input must be a native-endian 1D buffer",
        ));
    }
    if count == 0 {
        return Ok(Vec::new());
    }
    buffer.to_vec(obj.py())
}

struct Measures {
    key: MValueKey,
    cells: Cells,
    runs: std::vec::IntoIter<Option<usize>>,
}

#[pyfunction(name = "_mlt_encode_layer")]
pub(super) fn encode<'py>(
    py: Python<'py>,
    name: &str,
    extent: u32,
    topology: &Topology,
    props: &Bound<'py, FeaturePropertyRows>,
    numeric: &Bound<'py, PyDict>,
    ids: &Bound<'py, PyAny>,
    measures: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyBytes>> {
    let g = &topology.0;
    if g.layout() == GeometryLayout::Tessellated {
        return Err(RepresentabilityError::new_err(
            "the MLT writer cannot preserve stored polygon tessellation; rewriting it would change triangle indices or invent outlines",
        ));
    }
    super::check_extent(extent)?;
    let count = g.feature_count();
    if count == 0 {
        if g.z_axis().is_some() || !measures.is_empty() {
            return Err(RepresentabilityError::new_err(
                "cannot preserve a declared vertical axis or measures on an empty MLT layer",
            ));
        }
        return PyBytes::from_slices(py, [super::empty_xy(name, extent)?.as_slice()]);
    }
    let mut b = TileLayer::builder(name, extent).map_err(|e| codec_error(&e))?;
    if g.layout() == GeometryLayout::Meshes {
        b.set_meshes(
            g.z_axis()
                .ok_or_else(|| GeometryError::new_err("mesh has no vertical reference"))?,
        )
        .map_err(|e| codec_error(&e))?;
    } else if let Some(axis) = g.z_axis() {
        b.set_z_axis(axis).map_err(|e| codec_error(&e))?;
    }
    let mut attrs = Attributes::admit(py, &props.borrow(), count)?.into_rich(&mut b)?;
    let mut typed = Vec::with_capacity(numeric.len());
    for (name, pair) in numeric {
        let name = name.extract::<String>()?;
        let (data, missing) = pair.extract::<(Bound<'_, PyAny>, Option<Bound<'_, PyAny>>)>()?;
        if data.len()? != count {
            return Err(GeometryError::new_err(format!(
                "column {name:?} length must match the layer"
            )));
        }
        let mask = missing.as_ref().map(bool_values).transpose()?;
        if let Some(mask) = mask.as_ref() {
            if mask.len() != count {
                return Err(GeometryError::new_err(format!(
                    "mask for {name:?} must match the layer"
                )));
            }
            if mask.iter().all(|&missing| missing) {
                return Err(RepresentabilityError::new_err(format!(
                    "the MLT writer cannot retain the declared all-null column {name:?}"
                )));
            }
        }
        let (cells, kind) = Cells::admit(&data)?;
        let key = b.add_property(name, kind).map_err(|e| codec_error(&e))?;
        typed.push((key, cells, mask.map(Vec::into_iter)));
    }
    let ids = (0..count)
        .map(|row| crate::vector_tile::feature_id(&ids.get_item(row)?, row))
        .collect::<PyResult<Vec<_>>>()?;
    let mut columns = Vec::with_capacity(measures.len());
    for (name, column) in measures {
        let name = name.extract::<String>()?;
        let (scope, data, ranges) =
            column.extract::<(String, Bound<'_, PyAny>, Vec<Option<(usize, usize)>>)>()?;
        let scope = match scope.as_str() {
            "vertex" => MValueScope::Vertex,
            "triangle" => MValueScope::Triangle,
            _ => {
                return Err(PyValueError::new_err(
                    "measure scope must be vertex or triangle",
                ));
            },
        };
        if ranges.len() != count {
            return Err(GeometryError::new_err(format!(
                "measure {name:?} must have one run per feature"
            )));
        }
        let mut next = 0;
        let mut runs = Vec::with_capacity(count);
        for (i, span) in ranges.into_iter().enumerate() {
            if let Some((a, z)) = span {
                let size = g.value_count(i, scope).map_err(|e| invalid(&e))?;
                if a != next || z.checked_sub(a) != Some(size) {
                    return Err(GeometryError::new_err(format!(
                        "feature {i} measure {name:?} does not match the stored vertices or faces"
                    )));
                }
                next = z;
                runs.push(Some(size));
            } else {
                runs.push(None);
            }
        }
        if next != data.len()? {
            return Err(GeometryError::new_err(format!(
                "measure {name:?} values do not match its spans"
            )));
        }
        let (cells, kind) = Cells::admit(&data)?;
        let key = b
            .add_scoped_m_value(name, kind, scope)
            .map_err(|e| codec_error(&e))?;
        columns.push(Measures {
            key,
            cells,
            runs: runs.into_iter(),
        });
    }
    let bytes = py.detach(|| -> PyResult<Vec<u8>> {
        for (i, id) in ids.into_iter().enumerate() {
            crate::check_detached_python_signals(i)?;
            let mut row = b.feature(g.to_geojson(i).map_err(|e| invalid(&e))?);
            row.id(id);
            if g.z_axis().is_some() {
                row.z(g.z(i).map_err(|e| invalid(&e))?)
                    .map_err(|e| codec_error(&e))?;
            }
            if let Some(triangles) = g.mesh_triangles(i).map_err(|e| invalid(&e))? {
                let vr: Range<usize> = g.vertex_range(i).map_err(|e| invalid(&e))?;
                let local = |v: u32| {
                    let v = v as usize;
                    if !vr.contains(&v) {
                        return Err(GeometryError::new_err(format!(
                            "mesh {i}: triangle index outside its vertex run"
                        )));
                    }
                    u32::try_from(v.wrapping_sub(vr.start)).map_err(Into::<PyErr>::into)
                };
                let faces = triangles
                    .iter()
                    .map(|&[a, b, c]| Ok([local(a)?, local(b)?, local(c)?]))
                    .collect::<PyResult<_>>()?;
                row.triangles(faces).map_err(|e| codec_error(&e))?;
            }
            attrs.row(&mut row)?;
            for (key, col, mask) in &mut typed {
                let value = col.cell().expect("column length equals feature count");
                if mask.as_mut().is_none_or(|m| m.next() != Some(true)) {
                    row.property(*key, value).map_err(|e| codec_error(&e))?;
                }
            }
            for col in &mut columns {
                if let Some(n) = col.runs.next().expect("one run per feature") {
                    row.m_value(col.key, col.cells.take(n))
                        .map_err(|e| codec_error(&e))?;
                }
            }
            row.finish().map_err(|e| codec_error(&e))?;
        }
        b.finish()
            .encode(super::config())
            .map_err(|e| codec_error(&e))
    })?;
    PyBytes::from_slices(py, [bytes.as_slice()])
}
