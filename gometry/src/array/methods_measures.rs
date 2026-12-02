use pyo3::types::PyDict;

use crate::array::{
    Bound, DistanceUnit, GeometryError, IntoPyObject as _, Py, PyAny, PyAnyMethods as _,
    PyDictMethods as _, PyErr, PyGeometryArray, PyResult, PyTupleMethods as _, PyTypeError,
    PyTypeMethods as _, Python, Shape, SpatialCurve, crs, crs_label, pymethods, resolve_metric,
};
use crate::boundary::input::{GridOrigin, OverlaySpacing};
use crate::dispatch::{MetricOp, kernels};
use crate::error::BatchError;
use crate::geometry::operation_rows::OverlayGroups;
use crate::geometry::publication::{GeometryOutput, PublicationRows};
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission};
use crate::geometry::storage::kernels::{
    bounds_values_from_columns_masked, geodesic_line_measure, geodesic_polygon_measure,
    geographic_bounds_values_from_columns, geographic_bounds_values_from_columns_masked,
    reduce_lines_or_polygons, segmented_planar_lengths, segmented_planar_lengths_3d,
};
use crate::geometry::storage::packed_columns::{PackedColumns, XyColumns};
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, ShapeRow};
use crate::geometry::{REDUCE_LANES, ReduceSimd, TopologyDomain, storage};
use crate::py::errors;
use crate::py::functions::overlay::with_grid;
use crate::py::numpy::float64_array;

fn coordinate_payload_len(array: &PyGeometryArray) -> Option<usize> {
    match array.storage() {
        GeometryArrayStorage::Packed(PackedStorage::Points { coords, row_map }) => {
            Some(if array.is_compact_nullable() {
                coords.len()
            } else {
                row_map.as_deref().len(coords.len())
            })
        },
        GeometryArrayStorage::Packed(PackedStorage::Lines {
            offsets, row_map, ..
        }) => Some(storage::packed_lines_coord_len(
            offsets.as_slice(),
            row_map.as_deref(),
        )),
        GeometryArrayStorage::Packed(PackedStorage::Polygons {
            ring_offsets,
            polygon_offsets,
            row_map,
            ..
        }) => Some(storage::packed_polygons_coord_len(
            ring_offsets.as_slice(),
            polygon_offsets.as_slice(),
            row_map.as_deref(),
        )),
        GeometryArrayStorage::Mixed(_) => None,
    }
}

fn ring_payload_len(array: &PyGeometryArray) -> Option<usize> {
    match array.storage() {
        GeometryArrayStorage::Packed(PackedStorage::Polygons {
            polygon_offsets,
            row_map,
            ..
        }) => Some(storage::packed_polygons_ring_len(
            polygon_offsets.as_slice(),
            row_map.as_deref(),
        )),
        GeometryArrayStorage::Packed(
            PackedStorage::Points { .. } | PackedStorage::Lines { .. },
        )
        | GeometryArrayStorage::Mixed(_) => None,
    }
}

#[pymethods]
impl PyGeometryArray {
    /// Concatenate zero or more arrays sharing this array's CRS and epoch.
    /// With no arrays, return this array.
    ///
    /// Parameters
    /// ----------
    /// other : GeometryArray
    ///     First array to append; it must share this array's CRS and epoch.
    /// others : GeometryArray
    ///     Additional arrays to append in order; each must share this array's
    ///     CRS and epoch.
    ///
    /// Returns
    /// -------
    /// GeometryArray
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> a = gm.GeometryArray([gm.box(0, 0, 1, 1)])
    /// >>> a.concat(gm.GeometryArray([gm.Point(2, 2)])).to_wkt()
    /// ['POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))', 'POINT (2 2)']
    #[pyo3(signature = (*others))]
    pub fn concat(&self, others: &Bound<'_, pyo3::types::PyTuple>) -> PyResult<Self> {
        if others.is_empty() {
            return Ok(self.clone());
        }
        let mut borrowed = Vec::with_capacity(others.len());
        for (offset, item) in others.iter().enumerate() {
            let index = offset.wrapping_add(1);
            let other = item.extract::<pyo3::PyRef<'_, Self>>().map_err(|_| {
                pyo3::exceptions::PyTypeError::new_err(format!(
                    "concat arguments must be GeometryArray, got {}",
                    item.get_type()
                        .name()
                        .map_or_else(|_| "<unknown>".to_owned(), |name| name.to_string(),)
                ))
            })?;
            self.ensure_concat_frame(&other, index)?;
            borrowed.push(other);
        }
        self.concat_admitted(borrowed.iter().map(|array| &**array))
    }

    /// Per-row smallest Z ordinate (``nan`` where a geometry carries no Z).
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``nan``
    ///     where Z is absent or the row is missing.
    #[getter]
    pub fn min_z(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.z_extreme_lane(py, |low, _| low, Shape::min_z)
    }
    /// Per-row largest Z ordinate (``nan`` where a geometry carries no Z).
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``nan``
    ///     where Z is absent or the row is missing.
    #[getter]
    pub fn max_z(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.z_extreme_lane(py, |_, high| high, Shape::max_z)
    }
    /// Per-row smallest M ordinate (``nan`` where a geometry carries no M).
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``nan``
    ///     where M is absent or the row is missing.
    #[getter]
    pub fn min_m(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.m_extreme_lane(py, |low, _| low, Shape::min_m)
    }
    /// Per-row largest M ordinate (``nan`` where a geometry carries no M).
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``nan``
    ///     where M is absent or the row is missing.
    #[getter]
    pub fn max_m(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.m_extreme_lane(py, |_, high| high, Shape::max_m)
    }
    /// Per-row area, measured for the array's CRS.
    ///
    /// A geographic CRS uses its ellipsoid by default, while the complete Space
    /// still selects represented paths and polygon interiors: Planar keeps
    /// coordinate-plane topology, Chart uses straight periodic longitude/
    /// latitude edges, and Spherical uses great-circle arcs. Projected CRSs use
    /// squared native linear units; CRS-free rows use squared coordinate units.
    /// Use ``to_space`` to transform coordinates or ``with_space`` to
    /// deliberately reinterpret them.
    ///
    /// Each ``GeometryCollection`` row counts overlapping members once, as
    /// the area of their union. Parts of a valid ``MultiPolygon`` cannot
    /// overlap.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``0`` for
    ///     points and curves; ``nan`` for missing rows.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS lacks linear axis units for a metric result.
    ///
    /// See Also
    /// --------
    /// length : Length/perimeter under the same CRS-aware metric.
    #[getter]
    pub fn area(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        crate::area_natural_array(py, self)
    }
    /// Per-row length (curves) or perimeter (areal), measured for the array's
    /// CRS.
    ///
    /// A geographic CRS uses its ellipsoid by default, while the complete Space
    /// still selects represented paths: Planar keeps coordinate-plane edges,
    /// Chart uses straight periodic longitude/latitude edges, and Spherical
    /// uses great-circle arcs. Projected CRSs use native linear units; CRS-free
    /// rows use raw coordinate units. Use ``to_space`` to transform coordinates
    /// or ``with_space`` to deliberately reinterpret them.
    ///
    /// Each ``GeometryCollection`` row sums every member's length or
    /// perimeter, including overlapping members.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``0`` for
    ///     points; ``nan`` for missing rows.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS lacks linear axis units for a metric result.
    ///
    /// See Also
    /// --------
    /// area : Area under the same CRS-aware metric.
    #[getter]
    pub fn length(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        crate::length_natural_array(py, self)
    }
    /// Per-row 3D length of curves with Z, measured for the array's CRS.
    ///
    /// Geographic CRSs do not support 3D Euclidean length.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``float64`` ``numpy.ndarray`` of shape ``(n,)``; ``nan``
    ///     where Z is missing on a vertex or the row is missing.
    ///
    /// Raises
    /// ------
    /// CRSError
    ///     If the CRS lacks linear axis units for a metric result.
    #[getter]
    pub fn length_3d(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Some(mut values) = self.length_3d_unary_packed(py, None, MetricOp::Length3d)? {
            if let Some(mask) = self.missing() {
                for (value, missing) in values.iter_mut().zip(mask.iter()) {
                    if missing {
                        *value = f64::NAN;
                    }
                }
            }
            return float64_array(py, values);
        }
        crate::dispatch::unary_array(
            py,
            self,
            crate::dispatch::Operation::Metric(MetricOp::Length3d),
            None,
            None,
            kernels::unary_length_3d,
        )
    }

    /// Return the array reordered along a space-filling curve.
    ///
    /// Parameters
    /// ----------
    /// curve : {'hilbert', 'morton'}, default hilbert
    ///     ``hilbert`` prioritizes locality; ``morton`` uses Z-order.
    ///
    /// level : int, default 16
    ///     Curve depth (``1``-``32``).
    ///
    /// bounds : iterable[float], optional
    ///     Ordered ``(minx, miny, maxx, maxy)`` rectangle for keying. When
    ///     omitted, uses the present rows' minimum and maximum stored
    ///     coordinates without periodic wrapping. Geographic ``total_bounds``
    ///     may wrap, so it is not necessarily a curve frame.
    ///
    /// Returns
    /// -------
    /// GeometryArray
    ///     A new array with the same rows in curve-key order; empty and
    ///     missing rows sort last.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arr = gm.GeometryArray([gm.Point(1, 0), gm.Point(0, 0)])
    /// >>> arr.sort_by_spatial_key().to_wkt()
    /// ['POINT (0 0)', 'POINT (1 0)']
    #[pyo3(signature = (*, curve = SpatialCurve::Hilbert, level = 16, bounds = None), text_signature = "($self, *, curve='hilbert', level=16, bounds=None)")]
    pub fn sort_by_spatial_key(
        &self,
        curve: SpatialCurve,
        #[pyo3(from_py_with = crate::strict_i64)] level: i64,
        bounds: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let keys = self.curve_keys(level, bounds, curve.into())?;
        Ok(self.taken_by_keys(&keys)?)
    }

    /// Dissolve geometries into per-group unions.
    ///
    /// Planar uses straight coordinate segments. Chart and Spherical use their
    /// native geographic topology: periodic longitude/latitude segments and
    /// minor great-circle arcs, respectively.
    ///
    /// With a positive grid size, each group reconstructs its present members
    /// jointly on one lattice before union, independently of other groups.
    /// Only XY is quantized; Z and M, when present, follow source-ordinate
    /// rules. Output retains its Space, including the coordinate epoch, but no
    /// grid policy. Later grid-free operations may produce off-grid coordinates.
    ///
    /// Parameters
    /// ----------
    /// by : iterable
    ///     One grouping key per row (same length as the array).
    /// grid_size : float or pair of float, default 0.0
    ///     Zero disables the grid. A positive scalar sets both XY spacings; a pair
    ///     sets independent X and Y spacings, both strictly positive. Spacings
    ///     must be finite and are in Space coordinate units, not physical distances.
    /// origin : pair of float, default (0.0, 0.0)
    ///     Finite X and Y offsets of the lattice in the same coordinate units.
    ///     The origin does not affect grid-free results.
    ///
    /// Returns
    /// -------
    /// tuple of (GeometryArray, list)
    ///     One union per group and the parallel first-occurring key objects,
    ///     in order of first present row. Missing rows do not establish a group;
    ///     present empty geometries do. An all-missing array yields zero groups
    ///     and retains its Space.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If the requested lattice cannot represent a required coordinate or edge
    ///     (``code='precision_incompatible'``). The ``group`` attribute is the zero-based
    ///     position of the failing group in first-present key order.
    ///     Also raised if the number of keys differs from the number of rows.
    /// ResourceLimitError
    ///     If geographic grid reconstruction exceeds its work limit.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> arr = gm.GeometryArray([gm.box(0, 0, 1, 1), gm.box(1, 0, 2, 1)])
    /// >>> geoms, keys = arr.dissolve(by=[0, 0])
    /// >>> keys
    /// [0]
    /// >>> gm.equals(geoms[0], gm.box(0, 0, 2, 1))
    /// True
    #[pyo3(signature = (by, *, grid_size = OverlaySpacing::DISABLED, origin = GridOrigin::DEFAULT), text_signature = "($self, by, *, grid_size=0.0, origin=(0.0, 0.0))")]
    pub fn dissolve(
        &self,
        py: Python<'_>,
        by: &Bound<'_, PyAny>,
        grid_size: OverlaySpacing,
        origin: GridOrigin,
    ) -> PyResult<Py<PyAny>> {
        use crate::geometry::OverlayOp;
        self.reject_curves("dissolve")?;
        if let Some(grid) = grid_size.lattice(origin) {
            let groups = self.dissolve_groups(py, by, Ok)?;
            let frame = self.frame.clone();
            let (output, keys) = py
                .detach(|| -> crate::error::BatchResult<_> {
                    let (shapes, keys) =
                        with_grid(&frame, grid, OverlayOp::Union, |mut invocation| {
                            invocation.grouped(groups, self.len())
                        })??
                        .finish("dissolve", crate::geometry::PrecisionAddress::Group)?;
                    Ok((Self::from_shapes(shapes, frame)?, keys))
                })
                .map_err(|failure| match failure {
                    BatchError::Batch(error) => PyErr::from(error),
                    BatchError::Row { row, error } => {
                        let error = PyErr::from(error);
                        let _note = error
                            .value(py)
                            .call_method1("add_note", (format!("dissolve group {row}"),));
                        error
                    },
                })?;
            return Ok((output, keys).into_pyobject(py)?.into_any().unbind());
        }
        let strictness = crate::geometry::Strictness::Lenient;
        let groups = self.dissolve_groups(py, by, ShapeRow::to_shape)?;
        let frame = self.frame.clone();
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&frame, &mut metric_scratch)?;
        // One detach around the whole loop: the union of every group needs no
        // Python, and a GIL round-trip per group was the loop's fixed cost.
        let metric_access = || {
            metric.geographic_chart_metric()?.ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "geographic dissolve source ordinates require the operation's CRS metric",
                )
            })
        };
        let group_count = groups.len();
        let (output, groups) = match domain {
            TopologyDomain::Cartesian => {
                let (shapes, keys) = py.detach(move || {
                    groups.try_fold(Vec::with_capacity(group_count), |shapes, index, group| {
                        let shape = crate::geometry::overlay_all_with_metric(
                            group,
                            domain,
                            crate::geometry::OverlayOp::Union,
                            strictness,
                            &metric_access,
                        ).map_err(|error| BatchError::from((index, error)))?;
                        shapes.push(shape);
                        Ok::<_, BatchError>(())
                    })
                })?;
                (Self::from_shapes(shapes, frame)?, keys)
            },
            domain @ (TopologyDomain::Chart(_) | TopologyDomain::Spherical(_)) => py.detach(move || {
                let (output, keys) = groups.try_fold(
                    PublicationRows::with_capacity(group_count),
                    |output, index, group| {
                        let selected = match domain {
                            TopologyDomain::Chart(geographic_frame) => {
                                crate::geometry::overlay_all_geographic_output_with_metric_and_frame(
                                    group, geographic_frame, &frame,
                                    crate::geometry::OverlayOp::Union, strictness, &metric_access, index,
                                )
                            },
                            TopologyDomain::Cartesian | TopologyDomain::Spherical(_) => crate::geometry::overlay_all_with_metric(
                                group, domain, crate::geometry::OverlayOp::Union, strictness, &metric_access,
                            ).map(GeometryOutput::Shape),
                        };
                        selected.and_then(|selected| output.try_push(selected))
                            .map_err(|error| BatchError::from((index, error)))
                    },
                )?;
                Ok::<_, BatchError>((output.finish(frame)?, keys))
            })?,
        };
        drop(metric_scratch);
        Ok((output, groups).into_pyobject(py)?.into_any().unbind())
    }

    /// Number of rows (including missing rows).
    ///
    /// Returns
    /// -------
    /// int
    pub fn __len__(&self) -> usize {
        self.len()
    }

    /// ``False`` only when the array has zero rows.
    ///
    /// Returns
    /// -------
    /// bool
    pub fn __bool__(&self) -> bool {
        self.len() > 0
    }
}

impl PyGeometryArray {
    /// Fused planar polygon reducer: every row is measured as stored, like the
    /// per-row kernel ([`crate::dispatch::kernels::unary_area`]).
    pub(crate) fn area_unary_packed(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Option<Vec<f64>>> {
        if !matches!(
            self.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. })
        ) || !matches!(
            crate::geometry::topology_domain(&self.frame)?,
            TopologyDomain::Cartesian
        ) {
            return Ok(None);
        }
        let crs::MetricModel::Planar { to_metre } =
            resolve_metric(self.crs_str(), unit, MetricOp::Area)?
        else {
            return Ok(None);
        };
        let scale = to_metre.get();
        let scale_squared = scale * scale;
        self.reduce_packed_columns_detached(py, move |columns| {
            use std::simd::cmp::SimdPartialOrd as _;
            use std::simd::num::SimdFloat as _;

            let PackedColumns::Polygons(polygon_columns) = columns else {
                unreachable!("area packed lane requires polygon storage");
            };
            let XyColumns { xs, ys } = polygon_columns.physical_xy();
            let ring_offsets = polygon_columns.ring_offsets();
            let mut values = Vec::with_capacity(polygon_columns.rows());
            // Dispatch once so the ordinary polygon loop has no per-row
            // squared-factor classification.
            macro_rules! collect_areas {
                ($convert:expr) => {
                    for row in 0..polygon_columns.rows() {
                        let area = crate::geometry::polygon_area_measure_columns(
                            xs,
                            ys,
                            ring_offsets,
                            polygon_columns.polygon_rings(row),
                        );
                        values.push(($convert)(area));
                    }
                };
            }
            if scale_squared.is_normal() {
                collect_areas!(|area| area * scale_squared);
            } else {
                collect_areas!(|area| area * scale * scale);
            }
            if scale.to_bits() != 1.0_f64.to_bits() {
                let threshold = if scale < 1.0 {
                    f64::INFINITY
                } else {
                    (f64::MIN_POSITIVE * scale) * scale
                };
                let exceptional = |value: f64| {
                    if scale < 1.0 {
                        value.is_infinite()
                    } else {
                        value.abs() <= threshold
                    }
                };
                let (chunks, remainder) = values.as_chunks::<REDUCE_LANES>();
                let threshold_vector = ReduceSimd::splat(threshold);
                let needs_replay = chunks.iter().any(|chunk| {
                    let area = ReduceSimd::from_array(*chunk).abs();
                    if scale < 1.0 {
                        area.simd_ge(threshold_vector).any()
                    } else {
                        area.simd_le(threshold_vector).any()
                    }
                }) || remainder.iter().copied().any(exceptional);
                if needs_replay {
                    for (row, value) in values.iter_mut().enumerate() {
                        if exceptional(*value) {
                            *value = crate::geometry::polygon_area_columns_scaled(
                                xs,
                                ys,
                                ring_offsets,
                                polygon_columns.polygon_rings(row),
                                scale,
                            )?;
                        }
                    }
                }
            }
            Ok(values)
        })
    }

    pub(crate) fn length_unary_packed(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        op: MetricOp,
    ) -> PyResult<Option<Vec<f64>>> {
        if !matches!(
            self.storage(),
            GeometryArrayStorage::Packed(
                PackedStorage::Lines { .. } | PackedStorage::Polygons { .. }
            )
        ) {
            return Ok(None);
        }
        let missing = self.missing().cloned();
        match resolve_metric(self.crs_str(), unit, op)? {
            crs::MetricModel::Planar { to_metre } => {
                self.reduce_packed_columns_detached(py, move |columns| {
                    let values = reduce_lines_or_polygons(
                        columns,
                        |line_columns| {
                            let XyColumns { xs, ys } = line_columns.physical_xy();
                            // Dual PerRun/ColumnStream over topology-only runs.
                            segmented_planar_lengths(
                                line_columns.segmented_runs(missing.as_ref()),
                                xs,
                                ys,
                                to_metre.get(),
                            )
                        },
                        |polygon_columns| {
                            let XyColumns { xs, ys } = polygon_columns.physical_xy();
                            segmented_planar_lengths(
                                polygon_columns.segmented_runs(missing.as_ref()),
                                xs,
                                ys,
                                to_metre.get(),
                            )
                        },
                    );
                    Ok(values)
                })
            },
            model @ crs::MetricModel::Geodesic { .. } => {
                let crs::MetricModel::Geodesic { frame, .. } = &model else {
                    unreachable!("the match admitted a geodesic model");
                };
                let domain = crate::geometry::topology_domain(&self.frame)?;
                let mut needs_metric = false;
                for row in self.row_operation().present_rows() {
                    let admitted = if let TopologyDomain::Spherical(frame) = domain {
                        ReinterpretationAdmission::Spherical(frame).row(row.row())
                    } else {
                        crs::ensure_geographic_row_in_frame(*frame, row.row())
                    };
                    admitted.map_err(|error| crate::note_array_row(error.into(), row.logical()))?;
                    if !row.row().is_empty() {
                        needs_metric = true;
                        break;
                    }
                }
                if !needs_metric {
                    return Ok(None);
                }
                let crs::ResolvedMetric::Geodesic(metric) =
                    crs::ResolvedMetric::from_model(&model)?
                else {
                    unreachable!("geodesic model resolves to a geodesic metric");
                };
                if metric.geodesic.f < 0.0 {
                    // The row owner admits source geometry before rejecting a
                    // selected prolate surface.
                    return Ok(None);
                }
                let frame = metric.frame;
                let cached_bounds = self.existing_element_bounds();
                let source_model = self.frame.model();
                self.reduce_packed_columns_detached(py, move |columns| {
                    let values = match (columns, source_model) {
                        (PackedColumns::Lines(line_columns), GeometryModel::Planar) => {
                            geodesic_line_measure(&line_columns, frame, |xs, ys| {
                                crate::crs::literal_line_length_columns(&metric, xs, ys, frame)
                            })?
                        },
                        (PackedColumns::Lines(line_columns), GeometryModel::Chart) => {
                            geodesic_line_measure(&line_columns, frame, |xs, ys| {
                                crate::crs::chart_line_length_columns(&metric, xs, ys)
                            })?
                        },
                        (PackedColumns::Lines(line_columns), GeometryModel::Spherical) => {
                            geodesic_line_measure(&line_columns, frame, |xs, ys| {
                                crate::crs::normal_line_length_columns(&metric, xs, ys, frame)
                            })?
                        },
                        (PackedColumns::Polygons(polygon_columns), GeometryModel::Planar) => {
                            geodesic_polygon_measure(&polygon_columns, frame, |_, rings| {
                                crate::crs::literal_polygon_length_columns(
                                    &metric,
                                    &polygon_columns,
                                    rings,
                                    frame,
                                )
                            })?
                        },
                        (PackedColumns::Polygons(polygon_columns), GeometryModel::Chart) => {
                            geodesic_polygon_measure(&polygon_columns, frame, |logical, _| {
                                let bounds = cached_bounds
                                    .as_deref()
                                    .and_then(|bounds| bounds.get(logical))
                                    .copied()
                                    .flatten();
                                crate::geometry::geographic_packed_polygonal_perimeter(
                                    &metric,
                                    &polygon_columns,
                                    logical,
                                    frame,
                                    bounds,
                                )
                            })?
                        },
                        (PackedColumns::Polygons(polygon_columns), GeometryModel::Spherical) => {
                            geodesic_polygon_measure(&polygon_columns, frame, |_, rings| {
                                crate::crs::normal_polygon_length_columns(
                                    &metric,
                                    &polygon_columns,
                                    rings,
                                    frame,
                                )
                            })?
                        },
                        (PackedColumns::Points(_), _) => {
                            unreachable!("length packed lane requires line or polygon storage")
                        },
                    };
                    Ok(values)
                })
            },
        }
    }

    pub(crate) fn length_3d_unary_packed(
        &self,
        py: Python<'_>,
        unit: Option<DistanceUnit>,
        op: MetricOp,
    ) -> PyResult<Option<Vec<f64>>> {
        let to_metre =
            crate::broadcast::resolve_metric_3d(self.crs_str(), unit, op, None)?.coordinate_scale();
        if let GeometryArrayStorage::Packed(PackedStorage::Points { .. }) = self.storage() {
            return Ok(Some(vec![0.0; self.len()]));
        }
        if !matches!(
            self.storage(),
            GeometryArrayStorage::Packed(
                PackedStorage::Lines { .. } | PackedStorage::Polygons { .. }
            )
        ) {
            return Ok(None);
        }
        let missing = self.missing().cloned();
        self.reduce_packed_columns_detached(py, move |columns| {
            let values = reduce_lines_or_polygons(
                columns,
                |line_columns| {
                    let Some(zs) = line_columns.coords().zs() else {
                        return vec![f64::NAN; line_columns.rows()];
                    };
                    let XyColumns { xs, ys } = line_columns.physical_xy();
                    segmented_planar_lengths_3d(
                        line_columns.segmented_runs(missing.as_ref()),
                        xs,
                        ys,
                        zs,
                        to_metre,
                    )
                },
                |polygon_columns| {
                    let Some(zs) = polygon_columns.coords().zs() else {
                        return vec![f64::NAN; polygon_columns.rows()];
                    };
                    let XyColumns { xs, ys } = polygon_columns.physical_xy();
                    segmented_planar_lengths_3d(
                        polygon_columns.segmented_runs(missing.as_ref()),
                        xs,
                        ys,
                        zs,
                        to_metre,
                    )
                },
            );
            Ok(values)
        })
    }

    pub(crate) fn bounds_unary_packed(&self, py: Python<'_>) -> PyResult<Option<Vec<f64>>> {
        let domain = crate::geometry::topology_domain(&self.frame)?;
        if matches!(domain, TopologyDomain::Spherical(_)) {
            // The row kernel encloses the selected arcs, not just their vertices.
            return Ok(None);
        }
        let missing = self.missing().cloned();
        if let Some(values) = self.reduce_packed_columns_detached(py, move |columns| {
            let values = if let TopologyDomain::Chart(frame) = domain {
                missing.as_ref().map_or_else(
                    || geographic_bounds_values_from_columns(&columns, frame),
                    |missing| {
                        geographic_bounds_values_from_columns_masked(&columns, frame, Some(missing))
                    },
                )
            } else {
                Ok(bounds_values_from_columns_masked(
                    &columns,
                    missing.as_ref(),
                ))
            };
            values.map_err(BatchError::Batch)
        })? {
            return Ok(Some(values));
        }
        Ok(None)
    }
}

impl PyGeometryArray {
    /// The one frame check every `concat` entry point shares: the operands
    /// must name the same frame, and the left array's stored label wins —
    /// matching binary results and `GeometryArray` construction.
    ///
    /// `index` positions the offending operand in the caller's argument list
    /// so the error names which array disagreed.
    fn ensure_concat_frame(&self, other: &Self, index: usize) -> PyResult<()> {
        let agrees = match (self.crs_ref(), other.crs_ref()) {
            (None, None) => true,
            (Some(left), Some(right)) => crate::crs_operationally_equal(left, right)?,
            _ => false,
        };
        if !agrees {
            return Err(errors::crs_mismatch_error(
                format!(
                    "concat requires a shared CRS; left is {}, right is {}",
                    crs_label(self.crs_str()),
                    crs_label(other.crs_str()),
                ),
                self.crs_str(),
                other.crs_str(),
                Some(index),
            ));
        }
        if self.epoch() != other.epoch() {
            return Err(errors::epoch_mismatch_error(
                "concat requires a shared coordinate epoch",
                self.epoch(),
                other.epoch(),
                Some(index),
            ));
        }
        Ok(())
    }

    // The public argument loop admits frames in order so an earlier frame
    // mismatch wins over a later argument's type error.
    fn concat_admitted<'a>(
        &'a self,
        others: impl Iterator<Item = &'a Self> + Clone,
    ) -> PyResult<Self> {
        let arrays = || std::iter::once(self).chain(others.clone());
        let total_rows = arrays().map(Self::len).fold(0_usize, usize::wrapping_add);
        let coordinate_capacity = arrays()
            .filter_map(coordinate_payload_len)
            .fold(0_usize, usize::wrapping_add);
        let ring_capacity = arrays()
            .filter_map(ring_payload_len)
            .fold(0_usize, usize::wrapping_add);
        let mut builder = crate::array::StreamingShapes::with_capacity_and_rings(
            coordinate_capacity,
            total_rows,
            ring_capacity,
        );
        for array in std::iter::once(self).chain(others) {
            if builder.try_extend_array(array).map_err(PyErr::from)? {
                continue;
            }
            for row in array.row_operation().rows_with_missing(|| ()) {
                match row {
                    crate::array::ArrayRow::Missing { .. } => {
                        builder.try_push_missing().map_err(PyErr::from)?;
                    },
                    crate::array::ArrayRow::Present(row) => {
                        builder.try_push_row(Some(row.row())).map_err(PyErr::from)?;
                    },
                }
            }
        }
        builder.finish(self.frame.clone()).map_err(PyErr::from)
    }
}

#[cfg(test)]
mod geographic_masked_bounds_tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::{DirectedRegionAdmission, Space};
    use crate::geometry::storage::ValidityMask;
    use crate::geometry::{CoordSeq, LineSeq, Point, Polygon, Ring};

    fn line(points: &[(f64, f64)]) -> Shape {
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(
                    &points
                        .iter()
                        .map(|&(x, y)| Point::new_raw_xy(x, y))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        )
    }

    fn polygon(points: &[(f64, f64)]) -> Shape {
        Shape::Polygon(Polygon::new(
            Ring::closed(
                points
                    .iter()
                    .map(|&(x, y)| Point::new_raw_xy(x, y))
                    .collect(),
            )
            .unwrap(),
            Vec::new(),
        ))
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn packed_geodesic_length_applies_rule_t_and_uses_published_bounds() {
        crate::test_support::initialize_python();
        let ordinary = polygon(&[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)]);
        let cap = polygon(&[
            (-180.0, 80.0),
            (-90.0, 80.0),
            (0.0, 80.0),
            (90.0, 80.0),
            (180.0, 80.0),
            (180.0, 90.0),
            (-180.0, 90.0),
        ]);
        let selected = [ordinary, cap].map(|shape| match shape {
            Shape::Polygon(polygon) => Shape::Polygon(polygon.into_directed_surface()),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("polygon fixtures"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        });
        let array = PyGeometryArray::from_shapes(
            selected.into(),
            Space::new(
                Frame::Crs(crs_arc_static("EPSG:4326")),
                GeometryModel::Chart,
            )
            .expect("valid geographic test Space"),
        )
        .unwrap();
        assert!(matches!(
            array.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. })
        ));

        let cold = Python::attach(|py| {
            crate::length_natural_array(py, &array)
                .and_then(|result| result.bind(py).extract::<Vec<f64>>())
                .expect("packed geographic length succeeds")
        });
        assert_eq!(cold.len(), 2);
        assert!((cold[1] - 6_981_655.0).abs() < 1.0);

        assert!(array.element_bounds().is_some());
        let warm = Python::attach(|py| {
            crate::length_natural_array(py, &array)
                .and_then(|result| result.bind(py).extract::<Vec<f64>>())
                .expect("cached-bound geographic length succeeds")
        });
        assert_eq!(
            warm.iter().map(|value| value.to_bits()).collect::<Vec<_>>(),
            cold.iter().map(|value| value.to_bits()).collect::<Vec<_>>()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn packed_literal_length_does_not_require_a_pole_region_choice() {
        crate::test_support::initialize_python();
        let ambiguous = polygon(&[
            (-180.0, 20.0),
            (-90.0, -20.0),
            (0.0, 20.0),
            (90.0, -20.0),
            (180.0, 20.0),
        ]);
        let array = PyGeometryArray::from_shapes(
            vec![ambiguous],
            Space::new_planar(Some(crs_arc_static("EPSG:4326")), None).expect("valid test frame"),
        )
        .unwrap();
        let values = Python::attach(|py| {
            crate::length_natural_array(py, &array)
                .and_then(|result| result.bind(py).extract::<Vec<f64>>())
        })
        .expect("literal physical travel does not select a geographic region");
        let [length] = values.as_slice() else {
            panic!("one source row has one physical length")
        };
        // Four 90-by-40-degree slants and the literal 360-degree closing
        // parallel lie between these conservative WGS84 metric bounds.
        assert!(
            (70_000_000.0..90_000_000.0).contains(length),
            "unexpected literal travel: {length}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn geographic_missing_rows_keep_the_packed_bounds_lane() {
        crate::test_support::initialize_python();
        let array = PyGeometryArray::from_shapes(
            vec![
                line(&[(170.0, 10.0), (-170.0, 20.0)]),
                line(&[(99.0, 99.0), (100.0, 100.0)]),
                line(&[(1.0, 2.0), (3.0, 4.0)]),
            ],
            Space::new(
                crate::Frame::Crs(crs_arc_static("OGC:CRS84")),
                GeometryModel::Chart,
            )
            .expect("valid test frame"),
        )
        .unwrap()
        .with_missing_mask(ValidityMask::from_sparse(3, &[1]))
        .unwrap();

        let values = Python::attach(|py| array.bounds_unary_packed(py))
            .expect("packed bounds succeeds")
            .expect("geographic missing rows stay on the packed lane");
        assert_eq!(&values[0..4], &[170.0, 10.0, -170.0, 20.0]);
        assert!(values[4..8].iter().all(|value| value.is_nan()));
        assert_eq!(&values[8..12], &[1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn packed_bounds_keep_narrow_noncanonical_aliases_on_the_crossing_path() {
        crate::test_support::initialize_python();
        let shape = polygon(&[
            (179.0, -10.0),
            (181.0, -10.0),
            (181.0, 10.0),
            (179.0, 10.0),
            (179.0, -10.0),
        ]);
        let shape = DirectedRegionAdmission::default()
            .admit(&shape)
            .expect("chart polygon has directed sides");
        let frame = Space::new(
            crate::Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .expect("valid test frame");
        let array = PyGeometryArray::from_shapes(vec![shape.clone()], frame).unwrap();
        let values = Python::attach(|py| array.bounds_unary_packed(py))
            .expect("packed bounds succeeds")
            .expect("polygon array stays packed");
        let expected = crate::geometry::geographic_crossing_bounds(&shape)
            .expect("crossing polygon has bounds")
            .into_array();
        assert_eq!(values, expected);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn packed_centroid_keeps_narrow_noncanonical_aliases_on_the_crossing_path() {
        crate::test_support::initialize_python();
        let shape = polygon(&[
            (179.0, -10.0),
            (181.0, -10.0),
            (181.0, 10.0),
            (179.0, 10.0),
            (179.0, -10.0),
        ]);
        let frame =
            Space::new_planar(Some(crs_arc_static("OGC:CRS84")), None).expect("valid test frame");
        let array = PyGeometryArray::from_shapes(vec![shape], frame).unwrap();
        let result = Python::attach(|py| {
            array.centroid_unary_packed(py, crate::dispatch::MetricOp::Centroid.resolver())
        })
        .expect("packed centroid succeeds");
        let actual = result
            .storage()
            .iter_shapes()
            .next()
            .expect("one centroid row")
            .expect("centroid row shape");
        let Shape::Point(point) = actual.as_ref() else {
            panic!("nonempty geographic polygon must have a point centroid");
        };
        // Reflection about the antimeridian and equator fixes the radial
        // physical moment independently of the old chart-coordinate centroid.
        assert!((point.x.abs() - 180.0).abs() < 1e-9);
        assert!(point.y.abs() < 1e-9);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn geographic_nary_overlays_ignore_missing_rows_before_graph_assembly() {
        crate::test_support::initialize_python();
        let frame =
            Space::new_planar(Some(crs_arc_static("OGC:CRS84")), None).expect("valid test frame");
        let left = polygon(&[
            (170.0, 0.0),
            (-170.0, 0.0),
            (-170.0, 20.0),
            (170.0, 20.0),
            (170.0, 0.0),
        ]);
        let right = polygon(&[
            (175.0, 10.0),
            (-175.0, 10.0),
            (-175.0, 30.0),
            (175.0, 30.0),
            (175.0, 10.0),
        ]);
        let present = PyGeometryArray::from_shapes(vec![left, right], frame).unwrap();
        let masked = PyGeometryArray::scatter_present_rows(
            &present,
            ValidityMask::from_sparse(3, &[1]).expect("one row is missing"),
        )
        .unwrap();

        Python::attach(|_| {
            for _ in 0..8 {
                for kernel in [
                    Shape::intersection_all_topo,
                    Shape::symmetric_difference_all_topo,
                ] {
                    let aggregate = |array: &PyGeometryArray| {
                        let domain = crate::geometry::topology_domain(&array.frame).unwrap();
                        kernel(
                            &array.present_shapes().unwrap(),
                            domain,
                            crate::geometry::Strictness::Lenient,
                        )
                        .expect("aggregate succeeds")
                    };
                    assert_eq!(
                        crate::io::to_wkb(&aggregate(&present), None, false).expect("expected WKB"),
                        crate::io::to_wkb(&aggregate(&masked), None, false).expect("actual WKB"),
                    );
                }
            }
        });
    }
}

#[cfg(test)]
mod concat_bulk_tests {
    use super::*;
    use crate::array::streaming::{
        reset_stream_bulk_extensions, reset_stream_row_advances, stream_bulk_extensions,
        stream_bulk_rows, stream_row_advances,
    };
    use crate::geometry::space::Space;
    use crate::geometry::storage::ValidityMask;
    use crate::geometry::{CoordSeq, LineSeq, Point, Polygon, Ring};

    fn line(start: f64) -> Shape {
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(start, start + 0.25),
                    Point::new_raw_xy(start + 1.0, start + 1.25),
                ])
                .unwrap(),
            )
            .unwrap(),
        )
    }

    fn polygon(start: f64) -> Shape {
        let coords = CoordSeq::try_from_points(&[
            Point::new_raw_xy(start, 0.0),
            Point::new_raw_xy(start + 1.0, 0.0),
            Point::new_raw_xy(start + 1.0, 1.0),
            Point::new_raw_xy(start, 1.0),
            Point::new_raw_xy(start, 0.0),
        ])
        .unwrap();
        Shape::Polygon(Polygon::new(Ring::from_closed(coords).unwrap(), Vec::new()))
    }

    fn polygon_with_hole(start: f64) -> Shape {
        let shell = CoordSeq::try_from_points(&[
            Point::new_raw_xy(start, 0.0),
            Point::new_raw_xy(start + 1.0, 0.0),
            Point::new_raw_xy(start + 1.0, 1.0),
            Point::new_raw_xy(start, 1.0),
            Point::new_raw_xy(start, 0.0),
        ])
        .unwrap();
        let hole = CoordSeq::try_from_points(&[
            Point::new_raw_xy(start + 0.25, 0.25),
            Point::new_raw_xy(start + 0.75, 0.25),
            Point::new_raw_xy(start + 0.75, 0.75),
            Point::new_raw_xy(start + 0.25, 0.75),
            Point::new_raw_xy(start + 0.25, 0.25),
        ])
        .unwrap();
        Shape::Polygon(Polygon::new(Ring::from_closed(shell).unwrap(), vec![
            Ring::from_closed(hole).unwrap(),
        ]))
    }

    fn points() -> PyGeometryArray {
        PyGeometryArray::from_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(10.0, 10.25)),
                Shape::Point(Point::new_raw_xy(20.0, 20.25)),
                Shape::Point(Point::new_raw_xy(30.0, 30.25)),
            ],
            Space::default(),
        )
        .unwrap()
    }

    fn lines() -> PyGeometryArray {
        PyGeometryArray::from_shapes(vec![line(0.0), line(10.0), line(20.0)], Space::default())
            .unwrap()
    }

    fn polygons() -> PyGeometryArray {
        PyGeometryArray::from_shapes(
            vec![polygon(0.0), polygon_with_hole(10.0), polygon(20.0)],
            Space::default(),
        )
        .unwrap()
    }

    fn reset_bulk_observations() {
        reset_stream_bulk_extensions();
        reset_stream_row_advances();
        storage::reset_shape_iter_materializations();
    }

    fn assert_bulk_counts() {
        assert_eq!(stream_bulk_extensions(), 2);
        assert_eq!(stream_bulk_rows(), 5);
        assert_eq!(stream_row_advances(), 0);
        assert_eq!(storage::shape_iter_materializations(), 0);
    }

    #[test]
    fn dense_identity_and_window_concat_use_native_bulk_spans() {
        let points = points();
        let point_window = points.gather_logical_row_range(1..3).unwrap();
        reset_bulk_observations();
        let merged = points
            .concat_admitted(std::iter::once(&point_window))
            .unwrap();
        assert_bulk_counts();
        let GeometryArrayStorage::Packed(PackedStorage::Points { coords, .. }) = merged.storage()
        else {
            panic!("dense point concat must remain packed");
        };
        assert_eq!(coords.xs(), &[10.0, 20.0, 30.0, 20.0, 30.0]);

        let lines = lines();
        let line_window = lines.gather_logical_row_range(1..3).unwrap();
        reset_bulk_observations();
        let merged = lines
            .concat_admitted(std::iter::once(&line_window))
            .unwrap();
        assert_bulk_counts();
        let GeometryArrayStorage::Packed(PackedStorage::Lines {
            coords, offsets, ..
        }) = merged.storage()
        else {
            panic!("dense line concat must remain packed");
        };
        assert_eq!(coords.xs(), &[
            0.0, 1.0, 10.0, 11.0, 20.0, 21.0, 10.0, 11.0, 20.0, 21.0
        ]);
        assert_eq!(offsets.as_slice(), &[0, 2, 4, 6, 8, 10]);

        let polygons = polygons();
        let polygon_window = polygons.gather_logical_row_range(1..3).unwrap();
        reset_bulk_observations();
        let merged = polygons
            .concat_admitted(std::iter::once(&polygon_window))
            .unwrap();
        assert_bulk_counts();
        let GeometryArrayStorage::Packed(PackedStorage::Polygons {
            coords,
            ring_offsets,
            polygon_offsets,
            ..
        }) = merged.storage()
        else {
            panic!("dense polygon concat must remain packed");
        };
        assert_eq!(coords.len(), 35);
        assert_eq!(ring_offsets.as_slice(), &[0, 5, 10, 15, 20, 25, 30, 35]);
        assert_eq!(polygon_offsets.as_slice(), &[0, 1, 3, 4, 6, 7]);
    }

    #[test]
    fn empty_identity_and_window_arrays_do_not_select_a_stream_kind() {
        let empty_points = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(Vec::new(), Vec::new(), None, None).unwrap(),
            Space::default(),
        )
        .unwrap();
        let lines = lines();
        let empty_lines = lines.gather_logical_row_range(0..0).unwrap();
        reset_bulk_observations();
        let mut builder = crate::array::StreamingShapes::new();
        assert!(builder.try_extend_array(&empty_points).unwrap());
        assert!(!builder.try_extend_array(&empty_lines).unwrap());
        assert_eq!(empty_lines.logical_rows().count(), 0);
        assert!(builder.try_extend_array(&lines).unwrap());
        let result = builder.finish(Space::default()).unwrap();
        assert!(matches!(
            result.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Lines { .. })
        ));
        assert_eq!(stream_bulk_extensions(), 1);
        assert_eq!(stream_bulk_rows(), 3);
        assert_eq!(stream_row_advances(), 0);
    }

    #[test]
    fn incompatible_bulk_extension_allocates_nothing_before_mixed_fallback() {
        let points = points();
        let lines = lines();
        reset_bulk_observations();
        let mut builder = crate::array::StreamingShapes::with_capacity(0, 2);
        assert!(builder.try_extend_array(&points).unwrap());
        assert!(
            !crate::test_support::assert_no_allocations(|| { builder.try_extend_array(&lines) })
                .unwrap()
        );
        for row in lines.logical_rows() {
            match row {
                crate::array::LogicalRow::Missing { .. } => {
                    builder.try_push_missing().unwrap();
                },
                crate::array::LogicalRow::Present { row, .. } => {
                    builder.try_push_row(Some(row)).unwrap();
                },
            }
        }
        let result = builder.finish(Space::default()).unwrap();
        assert!(matches!(result.storage(), GeometryArrayStorage::Mixed(_)));
        assert_eq!(result.len(), points.len() + lines.len());
        assert_eq!(stream_bulk_extensions(), 1);
        assert_eq!(stream_row_advances(), 3);
        assert_eq!(storage::shape_iter_materializations(), 0);

        let xyz = PyGeometryArray::from_shapes(
            vec![Shape::Point(Point::new_raw_axes(
                40.0,
                40.25,
                crate::geometry::ZOrdinate(Some(1.0)),
                crate::geometry::MOrdinate(None),
            ))],
            Space::default(),
        )
        .unwrap();
        reset_bulk_observations();
        let mut builder = crate::array::StreamingShapes::with_capacity(0, 2);
        assert!(builder.try_extend_array(&points).unwrap());
        assert!(
            !crate::test_support::assert_no_allocations(|| { builder.try_extend_array(&xyz) })
                .unwrap()
        );
        for row in xyz.logical_rows() {
            let crate::array::LogicalRow::Present { row, .. } = row else {
                unreachable!("dense xyz fixture has no missing rows");
            };
            builder.try_push_row(Some(row)).unwrap();
        }
        let result = builder.finish(Space::default()).unwrap();
        assert!(matches!(result.storage(), GeometryArrayStorage::Mixed(_)));
        assert_eq!(result.len(), points.len() + xyz.len());
    }

    #[test]
    fn gathered_duplicate_concat_uses_row_fallback_with_exact_payload_capacity() {
        let lines = lines();
        let gathered = lines.gather_logical_rows(&[2, 0, 2]).unwrap();
        reset_bulk_observations();
        let merged = gathered.concat_admitted(std::iter::empty()).unwrap();
        assert_eq!(stream_bulk_extensions(), 0);
        assert_eq!(stream_bulk_rows(), 0);
        assert_eq!(stream_row_advances(), 3);
        assert_eq!(storage::shape_iter_materializations(), 0);
        let GeometryArrayStorage::Packed(PackedStorage::Lines {
            coords, offsets, ..
        }) = merged.storage()
        else {
            panic!("gathered duplicate lines must remain packed");
        };
        assert_eq!(coords.xs(), &[20.0, 21.0, 0.0, 1.0, 20.0, 21.0]);
        assert_eq!(offsets.as_slice(), &[0, 2, 4, 6]);
        assert!(coords.column_arcs().xs.capacity() >= 6);
    }

    #[test]
    fn nullable_concat_uses_logical_row_fallback() {
        let nullable = points()
            .with_missing_mask(Some(
                ValidityMask::from_vec(3, vec![false, true, false]).unwrap(),
            ))
            .unwrap();
        reset_bulk_observations();
        let merged = nullable.concat_admitted(std::iter::empty()).unwrap();
        assert_eq!(stream_bulk_extensions(), 0);
        assert_eq!(stream_bulk_rows(), 0);
        assert_eq!(stream_row_advances(), 3);
        assert_eq!(merged.missing().unwrap().iter().collect::<Vec<_>>(), [
            false, true, false
        ]);
        let GeometryArrayStorage::Packed(PackedStorage::Points { coords, .. }) = merged.storage()
        else {
            panic!("nullable point concat must remain packed");
        };
        assert_eq!(coords.xs(), &[10.0, 30.0]);

        let dense = points();
        reset_bulk_observations();
        let merged = nullable.concat_admitted(std::iter::once(&dense)).unwrap();
        assert_eq!(stream_bulk_extensions(), 1);
        assert_eq!(stream_bulk_rows(), 3);
        assert_eq!(stream_row_advances(), 3);
        assert_eq!(merged.missing().unwrap().iter().collect::<Vec<_>>(), [
            false, true, false, false, false, false
        ]);
    }
}

impl PyGeometryArray {
    /// Classify keys once, in first-present order, preserving Python equality and key identity.
    fn dissolve_groups<'a, R>(
        &'a self,
        py: Python<'_>,
        by: &Bound<'_, PyAny>,
        project: impl Fn(ShapeRow<'a>) -> crate::error::Result<R>,
    ) -> PyResult<OverlayGroups<Py<PyAny>, R>> {
        // Fixed-count alignment via keystone: fallible exact reserve + stop after
        // expected+1 so unbounded `itertools.repeat` cannot grow forever.
        let expected = self.len();
        let keys = crate::collect_py_iter_exact(by, expected, Ok, |got| {
            GeometryError::new_err(format!(
                "by must provide one key per geometry, got {} for {expected}",
                if got > expected {
                    format!(">{expected}")
                } else {
                    got.to_string()
                }
            ))
        })?;
        let mut groups = OverlayGroups::<Py<PyAny>, R>::new();
        let hash_groups = PyDict::new(py);
        let mut unhashable_groups: Vec<usize> = Vec::new();
        for (logical, row) in self.row_owner().present_rows() {
            let key = keys.get(logical).expect("keys aligned to logical rows");
            let shape =
                project(row).map_err(|error| crate::broadcast::rows_err((logical, error)))?;
            let hashable = match key.hash() {
                Ok(_) => true,
                Err(error) if error.is_instance_of::<PyTypeError>(py) => false,
                Err(error) => return Err(error),
            };
            let index = if hashable {
                let hashed = hash_groups
                    .get_item(key)?
                    .map(|index| index.extract::<usize>())
                    .transpose()?;
                if hashed.is_some() {
                    hashed
                } else {
                    let mut equal = None;
                    for &candidate in &unhashable_groups {
                        if groups.key(candidate).bind(py).eq(key)? {
                            equal = Some(candidate);
                            break;
                        }
                    }
                    equal
                }
            } else {
                let mut equal = None;
                for (candidate, existing) in groups.keys().enumerate() {
                    if existing.bind(py).eq(key)? {
                        equal = Some(candidate);
                        break;
                    }
                }
                equal
            };
            if let Some(index) = index {
                groups.append(index, shape);
            } else {
                let index = groups.insert(key.clone().unbind(), shape);
                if hashable {
                    hash_groups.set_item(key, index)?;
                } else {
                    unhashable_groups.push(index);
                }
            }
        }
        Ok(groups)
    }
}
