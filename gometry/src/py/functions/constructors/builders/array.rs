use super::*;
use crate::boundary::reserve::PYTHON_SIGNAL_STRIDE;
use crate::geometry::space::{GeometryModel, ModelConstraint, SpaceResolver};
use crate::py::space::declared_space;

/// Publish factory coordinates after the common Space admits all native rows.
///
/// Only unresolved coordinate payloads receive directed-left admission; native
/// Surface/Full selections have already passed the resolver and are retained.
fn finish_coordinate_rows(
    rows: crate::array::StreamingShapes,
    frame: Space,
) -> crate::error::Result<PyGeometryArray> {
    use crate::geometry::storage::areal::PolygonRegions;
    use crate::geometry::storage::{GeometryArrayStorage, PackedStorage};

    let (storage, missing, layout) = rows.finish_parts()?;
    let storage = if matches!(frame.model(), GeometryModel::Planar) {
        storage
    } else {
        match storage {
            GeometryArrayStorage::Packed(PackedStorage::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                regions: PolygonRegions::Planar,
                row_map,
            }) => {
                let regions = PolygonRegions::directed_input();
                GeometryArrayStorage::Packed(PackedStorage::Polygons {
                    coords,
                    ring_offsets,
                    polygon_offsets,
                    regions,
                    row_map,
                })
            },
            GeometryArrayStorage::Mixed(shapes) => {
                let shapes = shapes
                    .into_iter()
                    .map(|shape| data::admit_coordinate_polygons(shape, &frame))
                    .collect();
                PyGeometryArray::storage_from_shapes(shapes)?
            },
            GeometryArrayStorage::Packed(
                packed @ (PackedStorage::Points { .. }
                | PackedStorage::Lines { .. }
                | PackedStorage::Polygons { .. }),
            ) => GeometryArrayStorage::Packed(packed),
        }
    };
    PyGeometryArray::from_result_storage(
        std::sync::Arc::new(storage),
        frame,
        missing,
        layout,
        crate::array::ComputedCaches::fresh(),
    )
}

pub(in crate::py::functions::constructors) fn build_geometry_array(
    values: &Bound<'_, PyAny>,
    request: SpaceRequest,
    kind: GeometryKind,
) -> PyResult<PyGeometryArray> {
    let structure = match kind {
        GeometryKind::LineString | GeometryKind::MultiPoint => crate::CoordSeqStructure::Sequence,
        GeometryKind::Polygon => crate::CoordSeqStructure::Polygon,
        GeometryKind::MultiLineString => crate::CoordSeqStructure::MultiLineString,
        GeometryKind::MultiPolygon => crate::CoordSeqStructure::MultiPolygon,
        GeometryKind::Point | GeometryKind::GeometryCollection => {
            unreachable!("coordinate-array factories construct sequences or polygons")
        },
        kind @ crate::geometry::extended_kind!() => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                kind,
            )
            .into());
        },
    };
    numpy::reject_masked_array(values)?;
    // Field parsing and iterator acquisition precede the exact size query.
    // Context inference waits for native rows; raw coordinates do not masquerade
    // as existing unreferenced geometry values.
    let iter = values.try_iter()?;
    let row_capacity = crate::optional_len(values)?.unwrap_or_default();
    let mut rows = crate::array::StreamingShapes::with_capacity(0, row_capacity);
    let first_signal_checked =
        row_capacity > 0 && values.cast_exact::<::numpy::PyUntypedArray>().is_ok();
    if first_signal_checked {
        crate::check_python_signals(values.py(), 0)?;
    }

    if let Some(buffer) = crate::try_coordseq_from_nd_buffer(
        values,
        None,
        None,
        crate::CoordSeqBufferMode::GeometryArray(structure),
    )? {
        let &[row_count, ..] = buffer.shape.as_slice() else {
            unreachable!("a geometry-array buffer has an outer row dimension");
        };
        let frame = request.into_raw();
        if row_count == 0 {
            return Ok(finish_coordinate_rows(rows, frame)?);
        }
        return Ok(values
            .py()
            .detach(|| -> PyResult<crate::error::Result<_>> {
                for row in 0..row_count {
                    if row.is_multiple_of(PYTHON_SIGNAL_STRIDE)
                        && (row != 0 || !first_signal_checked)
                    {
                        pyo3::Python::attach(|py| crate::check_python_signals(py, row))?;
                    }
                    if let Err(error) = buffer
                        .row(row)
                        .and_then(|buffer| data::geometry_from_buffer(buffer, kind))
                        .and_then(|shape| rows.try_push(shape))
                    {
                        return Ok(Err(error));
                    }
                }
                Ok(finish_coordinate_rows(rows, frame))
            })??);
    }

    let mut resolver = SpaceResolver::default();
    if let Some(space) = declared_space(values) {
        resolver.push(space, ModelConstraint::Declared, 0, "GeometryArray source")?;
    }
    for (row, item_value) in iter.enumerate() {
        let item_value = item_value?;
        if row != 0 || !first_signal_checked {
            crate::check_python_signals(item_value.py(), row)?;
        }
        let buffer = if item_value.cast_exact::<::numpy::PyUntypedArray>().is_ok() {
            crate::try_coordseq_from_nd_buffer(
                &item_value,
                None,
                None,
                crate::CoordSeqBufferMode::Geometry(structure),
            )?
        } else {
            None
        };
        let shape = if let Some(buffer) = buffer {
            data::geometry_from_buffer(buffer, kind)?
        } else {
            data::geometry_from_data_item(&item_value, kind, &mut resolver, row)
                .map_err(|error| crate::note_array_row(error, row))?
        };
        rows.try_push(shape)?;
    }
    Ok(values.py().detach(|| -> crate::error::Result<_> {
        let frame = resolver.finish(request, "GeometryArray")?;
        finish_coordinate_rows(rows, frame)
    })?)
}

/// One member of a composite curve or surface: an existing geometry, whose Space
/// takes part in resolution, or a bare coordinate value that adopts the result.
enum CompositeMember {
    Existing(PyGeometry),
    Bare(Shape),
}

/// Build a composite curve or surface kind from its members.
///
/// Members are existing geometries or bare coordinate values, which `bare`
/// builds into the kind's simple member. The result must use a planar Space.
pub(crate) fn build_composite(
    kind: GeometryKind,
    members: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
    mut bare: impl FnMut(&Bound<'_, PyAny>) -> PyResult<Shape>,
) -> PyResult<PyGeometry> {
    let Some(members) = members else {
        let frame = request.into_raw();
        require_planar(kind, &frame)?;
        return Ok(PyGeometry::with_frame(
            Shape::typed_empty(kind, CoordinateAxes::XY),
            frame,
        ));
    };
    let mut row = 0_usize;
    let items = crate::collect_py_iter(members, |item| {
        let this_row = row;
        row = row.wrapping_add(1);
        if item.is_none() {
            return Err(crate::missing_geometry_items_error());
        }
        exact_geometry(&item).map_or_else(
            || {
                bare(&item)
                    .map(CompositeMember::Bare)
                    .map_err(|error| crate::note_array_row(error, this_row))
            },
            |geometry| Ok(CompositeMember::Existing(geometry.clone())),
        )
    })?;
    let existing: Vec<PyGeometry> = items
        .iter()
        .filter_map(|item| match item {
            CompositeMember::Existing(geometry) => Some(geometry.clone()),
            CompositeMember::Bare(_) => None,
        })
        .collect();
    let frame = metadata::resolve_geometry_spaces(
        &existing,
        declared_space(members),
        request,
        kind.geometry_type(),
    )?;
    require_planar(kind, &frame)?;
    drop(existing);
    let shapes: Vec<Shape> = items
        .into_iter()
        .map(|item| match item {
            CompositeMember::Existing(geometry) => match std::sync::Arc::try_unwrap(geometry.shape)
            {
                Ok(data) => data.into_shape(),
                Err(shared) => shared.shape().clone(),
            },
            CompositeMember::Bare(shape) => shape,
        })
        .collect();
    let axes = shapes.first().map_or(CoordinateAxes::XY, Shape::axes);
    if kind == GeometryKind::CurvePolygon
        && matches!(
            shapes.first(),
            Some(Shape::Empty(
                GeometryKind::LineString
                    | GeometryKind::CircularString
                    | GeometryKind::CompoundCurve,
                _,
            ))
        )
    {
        // The exterior accessor of an empty curve polygon returns an empty
        // ring. Treat that constructor input as no ring, not as a stored hole
        // or a new on-wire representation of an empty curve polygon.
        if shapes.len() != 1 {
            return Err(InvalidGeometryError::new_err(
                "an empty curve polygon cannot have holes",
            ));
        }
        return Ok(PyGeometry::with_frame(
            Shape::typed_empty(kind, axes),
            frame,
        ));
    }
    let shape = crate::geometry::ExtendedShape::composite(kind, axes, shapes)?;
    Ok(PyGeometry::with_frame(shape, frame))
}

/// Curves and surfaces are defined on the coordinate plane only.
pub(crate) fn require_planar(kind: GeometryKind, frame: &Space) -> crate::error::Result<()> {
    if frame.model() == GeometryModel::Planar {
        return Ok(());
    }
    Err(crate::geometry::GeometryErrorKind::planar_only(kind))
}

/// Build a ``GeometryCollection`` from a sequence of geometries.
pub(crate) fn build_geometry_collection(
    geometries: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    // No members → `GEOMETRYCOLLECTION EMPTY` (Shapely-compatible
    // `GeometryCollection()`), carrying its complete Space.
    let Some(geometries) = geometries else {
        return Ok(PyGeometry::with_frame(
            empty_geometry_collection(),
            request.into_raw(),
        ));
    };
    // Fail-fast on the first missing member: GeometryCollection cannot carry
    // None (unlike GeometryArray rows).
    // The collector retains each member, bounding this logical row counter.
    let mut row = 0_usize;
    let members = crate::collect_py_iter(geometries, |item| {
        let this_row = row;
        row = row.wrapping_add(1);
        if item.is_none() {
            return Err(crate::missing_geometry_items_error());
        }
        let Some(geometry) = exact_geometry(&item) else {
            return Err(PyTypeError::new_err(format!(
                "expected Geometry at element {this_row}; strings parse via from_wkt/from_wkb/from_geojson"
            )));
        };
        Ok(geometry.clone())
    })?;
    let declared = declared_space(geometries);
    Ok(geometries.py().detach(|| -> crate::error::Result<_> {
        let frame =
            metadata::resolve_geometry_spaces(&members, declared, request, "GeometryCollection")?;
        let items = members
            .into_iter()
            .map(
                |geometry| match std::sync::Arc::try_unwrap(geometry.shape) {
                    Ok(data) => data.into_shape(),
                    Err(shared) => shared.shape().clone(),
                },
            )
            .collect();
        Ok(PyGeometry::with_frame(
            Shape::geometry_collection(items)?,
            frame,
        ))
    })?)
}
