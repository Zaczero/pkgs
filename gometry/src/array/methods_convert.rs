use crate::array::{
    Arc, ComputedCaches, CoordSeq, F64Param, OriginSpec, PyGeometryArray, PyResult, Python, Result,
    Shape, StorageLayout, validate_densify_fraction, validate_max_segment_length,
};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::storage::kernels::{subdivide_line_columns, subdivide_polygon_columns};
use crate::geometry::storage::packed_columns::{
    LineColumns, PackedColumns, PolygonColumns, quantize_selected_columns,
};
use crate::geometry::storage::{
    GeometryArrayStorage, PackedStorage, RowSelection, reverse_coord_windows,
};
use crate::geometry::{ExpansionBudget, ShapeCountQuery};

impl PyGeometryArray {
    /// Packed `segmentize` under the resolved placement.
    ///
    /// The packed lane hands its kernels to detached workers, so the resolved
    /// placement is owned; its CRS and runtime state are shared by `Arc`.
    pub(crate) fn segmentize_unary_packed(
        &self,
        py: Python<'_>,
        max_segment_length: &F64Param,
        placement: crate::geometry::SegmentPlacementOwned,
        to_metre: f64,
    ) -> PyResult<Self> {
        let for_columns = placement.clone();
        let for_shapes = placement;
        let result = self.subdivide_unary_packed(
            py,
            "segmentize",
            "max_length",
            max_segment_length,
            |value| validate_max_segment_length(value).map(|_| ()),
            move |points, length, budget| {
                if let Some(frame) = for_columns.frame() {
                    crate::crs::ensure_geographic_columns_in_frame(
                        frame,
                        points.xs(),
                        points.ys(),
                    )?;
                }
                let (placement, limit) = for_columns.for_segmentize(length, to_metre);
                crate::geometry::segmentize_points_budgeted(points, limit, &placement, budget)
            },
            move |shape, length, budget| {
                if let Some(frame) = for_shapes.frame() {
                    crate::crs::ensure_geographic_domain_in_frame(frame, shape)?;
                }
                let (placement, limit) = for_shapes.for_segmentize(length, to_metre);
                shape.segmentize_budgeted(limit, &placement, budget)
            },
        )?;
        Ok(result)
    }

    pub(crate) fn densify_unary_packed(
        &self,
        py: Python<'_>,
        fraction: &F64Param,
        placement: crate::geometry::SegmentPlacementOwned,
    ) -> PyResult<Self> {
        let for_columns = placement.clone();
        let for_shapes = placement;
        self.subdivide_unary_packed(
            py,
            "densify",
            "fraction",
            fraction,
            |value| validate_densify_fraction(value).map(|_| ()),
            move |points, fraction, budget| {
                if let Some(frame) = for_columns.frame() {
                    crate::crs::ensure_geographic_columns_in_frame(
                        frame,
                        points.xs(),
                        points.ys(),
                    )?;
                }
                crate::geometry::densify_points_budgeted_with_placement(
                    points,
                    fraction,
                    &for_columns.as_borrowed(),
                    budget,
                )
            },
            move |shape, fraction, budget| {
                if let Some(frame) = for_shapes.frame() {
                    crate::crs::ensure_geographic_domain_in_frame(frame, shape)?;
                }
                shape.densified_budgeted_with_placement(fraction, &for_shapes.as_borrowed(), budget)
            },
        )
    }

    fn subdivide_unary_packed(
        &self,
        py: Python<'_>,
        operation: &'static str,
        parameter: &'static str,
        param: &F64Param,
        validate: impl Fn(f64) -> PyResult<()>,
        subdivide: impl Fn(&CoordSeq, f64, &mut ExpansionBudget) -> Result<CoordSeq>
        + pyo3::marker::Ungil,
        shape_fallback: impl Fn(&Shape, f64, &mut ExpansionBudget) -> Result<Shape>
        + pyo3::marker::Ungil,
    ) -> PyResult<Self> {
        param.try_validate(validate)?;
        if let Some(identity) = self.packed_points_identity() {
            return Ok(identity);
        }
        // Packed lines/polygons: one CSR window per row (or ring), columnar
        // subdivision, rebuilt offsets only when vertex counts change.
        // Per-element parameters keep the per-shape route.
        if !self.has_missing()
            && let Some(value) = param.as_scalar()
            && let Some(subdivided) = {
                self.map_packed_columns_detached(py, self.frame.clone(), move |columns| {
                    match columns {
                        PackedColumns::Lines(line_columns) => subdivide_line_columns(
                            &line_columns,
                            operation,
                            parameter,
                            |points, budget| subdivide(points, value, budget),
                        ),
                        PackedColumns::Polygons(polygon_columns) => subdivide_polygon_columns(
                            &polygon_columns,
                            operation,
                            parameter,
                            |points, budget| subdivide(points, value, budget),
                        ),
                        PackedColumns::Points(_) => unreachable!("points identity above"),
                    }
                })
            }?
        {
            return Ok(subdivided);
        }
        self.map_shapes_detached_indexed_budgeted(
            py,
            operation,
            parameter,
            move |shape, row, budget| shape_fallback(shape, param.get(row), budget),
        )
    }

    pub(crate) fn affine_transform_unary_packed(
        &self,
        py: Python<'_>,
        matrix: [f64; 6],
    ) -> Option<PyResult<Self>> {
        self.packed_affine(py, &matrix).transpose()
    }

    pub(crate) fn rotate_unary_packed(
        &self,
        py: Python<'_>,
        spec: OriginSpec,
        angle: f64,
    ) -> Option<PyResult<Self>> {
        let (sin, cos) = angle.sin_cos();
        self.packed_self_origin_affine(py, spec, [cos, -sin, sin, cos])
            .transpose()
    }

    pub(crate) fn scale_unary_packed(
        &self,
        py: Python<'_>,
        spec: OriginSpec,
        xfact: f64,
        yfact: f64,
    ) -> Option<PyResult<Self>> {
        self.packed_self_origin_affine(py, spec, [xfact, 0.0, 0.0, yfact])
            .transpose()
    }

    pub(crate) fn skew_unary_packed(
        &self,
        py: Python<'_>,
        spec: OriginSpec,
        tan_x: f64,
        tan_y: f64,
    ) -> Option<PyResult<Self>> {
        self.packed_self_origin_affine(py, spec, [1.0, tan_x, tan_y, 1.0])
            .transpose()
    }

    pub(crate) fn reverse_unary_packed(&self, py: Python<'_>) -> PyResult<Self> {
        if let Some(identity) = self.packed_points_identity() {
            return Ok(identity);
        }
        Ok(py.detach(|| -> crate::error::BatchResult<Self> {
            match self.storage() {
                GeometryArrayStorage::Packed(PackedStorage::Lines {
                    coords,
                    offsets,
                    row_map,
                }) => {
                    let (out_coords, out_offsets, out_map) = if row_map.is_identity() {
                        (
                            reverse_coord_windows(coords, offsets)?,
                            offsets.clone(),
                            row_map.clone(),
                        )
                    } else {
                        let (out_coords, out_offsets) =
                            LineColumns::from_parts(coords, offsets, row_map.as_deref())
                                .reverse_selected()?;
                        (out_coords, out_offsets, RowSelection::Identity)
                    };
                    Ok(Self::from_result_storage(
                        Arc::new(GeometryArrayStorage::Packed(PackedStorage::Lines {
                            coords: Arc::new(out_coords),
                            offsets: out_offsets,
                            row_map: out_map,
                        })),
                        self.frame.clone(),
                        self.missing().cloned(),
                        StorageLayout::LogicalRows,
                        ComputedCaches::carried(
                            Arc::clone(&self.bounds_cache),
                            Arc::clone(&self.total_bounds_cache),
                        ),
                    )?)
                },
                GeometryArrayStorage::Packed(PackedStorage::Polygons {
                    coords,
                    ring_offsets,
                    polygon_offsets,
                    regions,
                    row_map,
                }) => {
                    let (out_coords, out_rings, out_polygons, out_regions, out_map) =
                        if row_map.is_identity() {
                            (
                                reverse_coord_windows(coords, ring_offsets)?,
                                ring_offsets.clone(),
                                polygon_offsets.clone(),
                                regions.reversed(),
                                row_map.clone(),
                            )
                        } else {
                            let (out_coords, out_rings, out_polygons, out_regions) =
                                PolygonColumns::from_parts(
                                    coords,
                                    ring_offsets,
                                    polygon_offsets,
                                    regions,
                                    row_map.as_deref(),
                                )
                                .reverse_selected()?;
                            (
                                out_coords,
                                out_rings,
                                out_polygons,
                                out_regions,
                                RowSelection::Identity,
                            )
                        };
                    Ok(Self::from_result_storage(
                        Arc::new(GeometryArrayStorage::Packed(PackedStorage::Polygons {
                            coords: Arc::new(out_coords),
                            ring_offsets: out_rings,
                            polygon_offsets: out_polygons,
                            regions: out_regions,
                            row_map: out_map,
                        })),
                        self.frame.clone(),
                        self.missing().cloned(),
                        StorageLayout::LogicalRows,
                        ComputedCaches::carried(
                            Arc::clone(&self.bounds_cache),
                            Arc::clone(&self.total_bounds_cache),
                        ),
                    )?)
                },
                GeometryArrayStorage::Mixed(_) | GeometryArrayStorage::Packed(_) => {
                    self.map_shapes_native_indexed(|shape, _| shape.reverse())
                },
            }
        })?)
    }

    pub(crate) fn swap_xy_unary_packed(&self, py: Python<'_>) -> PyResult<Self> {
        self.swap_xy_packed_storage()?
            .map_or_else(|| self.map_shapes_detached(py, Shape::swap_xy), Ok)
    }

    pub(crate) fn unique_points_unary_packed(&self, py: Python<'_>) -> PyResult<Self> {
        // A packed array can still contain a million-vertex row; walk the
        // pure-Rust deduplication detached just like the packed linref lanes.
        self.map_shapes_detached(py, crate::geometry::Shape::unique_points)
    }

    pub(crate) fn orient_polygons_unary_packed(&self, py: Python<'_>, ccw: bool) -> PyResult<Self> {
        self.map_shapes_detached(py, |shape| shape.orient_polygons(!ccw))
    }

    pub(crate) fn remove_repeated_points_unary_packed(
        &self,
        py: Python<'_>,
        tolerance: &F64Param,
        metric: &crate::crs::ResolvedMetric,
        domain: crate::geometry::TopologyDomain,
    ) -> PyResult<Self> {
        self.map_shapes_shared_detached_indexed(py, move |shape, row| {
            let cleaned =
                shape.remove_repeated_points_proximity(tolerance.get(row), metric, domain)?;
            let mut counts = ShapeCountQuery::default();
            let cleaned_count = counts.coordinates(&cleaned)?;
            let source_count = counts.coordinates(shape)?;
            Ok((cleaned_count != source_count).then_some(cleaned))
        })
    }

    /// Raw snapping of packed points keeps the existing row selection and fields.
    pub(crate) fn snap_to_grid_unary_packed(
        &self,
        py: Python<'_>,
        grid: PlanarGrid,
    ) -> Option<PyResult<Self>> {
        // Lines and polygons can lose vertices or collapse entirely. The shape
        // kernel owns that cleanup; this map only preserves point row layout.
        let GeometryArrayStorage::Packed(packed @ PackedStorage::Points { .. }) = self.storage()
        else {
            return None;
        };
        self.map_packed_points_detached(py, self.frame.clone(), packed.axes(), move |point| {
            grid.snap_point(point)
        })
        .transpose()
    }

    pub(crate) fn force_2d_unary_packed(&self, py: Python<'_>) -> PyResult<Self> {
        if !self.has_z() && !self.has_m() {
            return Ok(self.clone());
        }
        if let Some(array) = self.map_packed_points_detached(
            py,
            self.frame.clone(),
            crate::CoordinateAxes::XY,
            |point| Ok(point.force_2d()),
        )? {
            return Ok(array);
        }
        self.map_shapes_shared_detached(py, |shape| {
            let forced = shape.force_2d()?;
            Ok((forced != *shape).then_some(forced))
        })
    }

    pub(crate) fn normalize_unary_packed(&self, py: Python<'_>) -> PyResult<Self> {
        if let Some(identity) = self.packed_points_identity() {
            return Ok(identity);
        }
        self.map_shapes_shared_detached(py, |shape| {
            let normalized = shape.normalize()?;
            Ok((normalized != *shape).then_some(normalized))
        })
    }

    pub(crate) fn force_3d_unary_packed(&self, py: Python<'_>, z: f64) -> PyResult<Self> {
        self.replace_z_impl(py, Some(z), false)
    }

    pub(crate) fn quantize_unary_packed(&self, py: Python<'_>, precision: i32) -> PyResult<Self> {
        if let Some(mapped) =
            self.map_packed_columns_detached(py, self.frame.clone(), move |columns| {
                quantize_selected_columns(columns, precision)
            })?
        {
            return Ok(mapped);
        }
        self.map_shapes_shared_detached(py, move |shape| {
            let quantized = shape.quantize(precision)?;
            Ok((quantized != *shape).then_some(quantized))
        })
    }
}
