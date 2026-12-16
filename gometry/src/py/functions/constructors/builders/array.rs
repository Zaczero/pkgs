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
                    .map(|shape| frame.admit_coordinates(shape))
                    .collect::<crate::error::Result<Vec<_>>>()?;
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

    let mut resolver =
        metadata::member_resolver(request, declared_space(values), "GeometryArray source")?;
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
        let frame = resolver.finish("GeometryArray")?;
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
    let context = kind.geometry_type();
    let mut resolver =
        metadata::member_resolver(request, members.and_then(declared_space), context)?;
    let mut row = 0_usize;
    let items = if let Some(members) = members {
        crate::collect_py_iter(members, |item| {
            let member = composite_member(&item, row, context, &mut resolver, &mut bare)?;
            row = row.wrapping_add(1);
            Ok(member)
        })?
    } else {
        Vec::new()
    };
    finish_composite(kind, items, resolver)
}

/// The shell occupies row zero, before any holes supplied by the caller.
pub(crate) fn build_curve_polygon(
    shell: Option<&Bound<'_, PyAny>>,
    holes: Option<&Bound<'_, PyAny>>,
    request: SpaceRequest,
    mut bare: impl FnMut(&Bound<'_, PyAny>) -> PyResult<Shape>,
) -> PyResult<PyGeometry> {
    let kind = GeometryKind::CurvePolygon;
    let context = kind.geometry_type();
    let mut resolver = SpaceResolver::from(request);
    let mut items = Vec::new();
    if let Some(shell) = shell {
        items.push(composite_member(
            shell,
            0,
            context,
            &mut resolver,
            &mut bare,
        )?);
    }
    if let Some(holes) = holes {
        let iter = crate::py_iter_or_error(holes, || {
            PyTypeError::new_err("curve polygon holes must be an iterable")
        })?;
        // Admit each hole first so a conflict names the actual member. An
        // empty column still supplies a declared Space, but has no row.
        let first_hole = items.len();
        crate::visit_py_iter_from_iter(holes, iter, |hole| {
            if items.is_empty() {
                return Err(InvalidGeometryError::new_err(
                    "an empty curve polygon cannot have holes",
                ));
            }
            items.push(composite_member(
                &hole,
                items.len(),
                context,
                &mut resolver,
                &mut bare,
            )?);
            Ok(())
        })?;
        if items.len() == first_hole
            && let Some(space) = declared_space(holes)
        {
            resolver.push(space, ModelConstraint::Declared, first_hole, context)?;
        }
    }
    finish_composite(kind, items, resolver)
}

fn composite_member(
    item: &Bound<'_, PyAny>,
    row: usize,
    context: &str,
    resolver: &mut SpaceResolver,
    bare: &mut impl FnMut(&Bound<'_, PyAny>) -> PyResult<Shape>,
) -> PyResult<CompositeMember> {
    if item.is_none() {
        return Err(crate::missing_geometry_items_error());
    }
    if let Some(geometry) = exact_geometry(item) {
        metadata::admit_member(resolver, geometry, row, context)?;
        Ok(CompositeMember::Existing(geometry.clone()))
    } else {
        bare(item)
            .map(CompositeMember::Bare)
            .map_err(|error| crate::note_array_row(error, row))
    }
}

fn finish_composite(
    kind: GeometryKind,
    items: Vec<CompositeMember>,
    resolver: SpaceResolver,
) -> PyResult<PyGeometry> {
    let context = kind.geometry_type();
    let frame = resolver.finish(context)?;
    require_planar(kind, &frame)?;
    if items.is_empty() {
        return Ok(PyGeometry::with_frame(
            Shape::typed_empty(kind, CoordinateAxes::XY),
            frame,
        ));
    }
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
    let context = "GeometryCollection";
    let mut resolver = metadata::member_resolver(request, declared_space(geometries), context)?;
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
        metadata::admit_member(&mut resolver, geometry, this_row, context)?;
        Ok(geometry.clone())
    })?;
    Ok(geometries.py().detach(|| -> crate::error::Result<_> {
        let frame = resolver.finish(context)?;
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
