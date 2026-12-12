//! Internal `GeometryArray` operation helpers.
//!
//! Free `#[pyfunction]` surfaces call these instead of exposing thin method
//! delegates on `GeometryArray`.

use pyo3::types::{PyBytes, PyTuple};

use crate::array::{
    Arc, ArrayRow, Bound, CollectRows as _, DefaultedF64Input, Error, F64Param,
    InvalidGeometryError, Py, PyAny, PyAnyMethods as _, PyErr, PyGeometryArray, PyResult,
    PyValidationReport, Python, RepairMethod, Result, Shape, Space, VoronoiOutput, bool_array,
    cdt_refinement_values, exact_geometry, exact_geometry_array, expected_geometry_or_array,
    geometry, io, pair_packed_equals_exact, require_geojson_crs, rows_err,
    validate_equals_exact_tolerance, validate_subdivide_max_vertices,
};
use crate::geometry::publication::{PublicationRows, publish_split_groups};
use crate::geometry::space::{WireConvention, prepare_admitted_wire_shape};
use crate::geometry::storage;
use crate::geometry::storage::areal::PolygonRegionRow;
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, ShapeRow, ValidityMask};
use crate::py::arrow_c::values::OwnedArrowArray;
use crate::py::support;
use crate::py::vectors::Groups;

/// Apply the destination convention before appending bytes for one present logical row.
fn write_wire_row(
    buffer: &mut Vec<u8>,
    row: ShapeRow<'_>,
    space: &Space,
    convention: Option<WireConvention>,
    srid: Option<u32>,
) -> Result<()> {
    row.try_with_shape(|shape| {
        let serialized = convention
            .map(|c| prepare_admitted_wire_shape(shape, space, c))
            .transpose()?;
        io::write_wkb_to_srid(buffer, serialized.as_ref().unwrap_or(shape), srid)
    })
}

fn split_paired_rows(
    lines: &PyGeometryArray,
    cutters: &PyGeometryArray,
    mut split: impl FnMut(&Shape, &Shape) -> Result<Vec<Shape>>,
) -> std::result::Result<crate::CsrBuilder<Shape>, (usize, Error)> {
    let mut builder = crate::CsrBuilder::<Shape>::with_capacity(0, lines.len());
    for (line, cutter) in lines
        .row_operation()
        .rows_with_missing(|| ())
        .zip(cutters.row_operation().rows_with_missing(|| ()))
    {
        let (row, values) = match (line, cutter) {
            (ArrayRow::Present(line), ArrayRow::Present(cutter)) => {
                let logical = line.logical();
                let values = line
                    .row()
                    .try_with_shape(|line| {
                        cutter.row().try_with_shape(|cutter| split(line, cutter))
                    })
                    .map_err(|error| (logical, error))?;
                (logical, values)
            },
            (line, _) => {
                let logical = match line {
                    ArrayRow::Present(line) => line.logical(),
                    ArrayRow::Missing { logical, .. } => logical,
                };
                (logical, Vec::new())
            },
        };
        builder.push_row(values).map_err(|error| (row, error))?;
    }
    Ok(builder)
}

fn publish_split_group_builder(
    builder: crate::CsrBuilder<Shape>,
    frame: Space,
    missing: Option<ValidityMask>,
) -> PyResult<Groups> {
    let (shapes, offsets) = builder.finish();
    publish_split_groups(shapes, &offsets, frame, missing).map_err(PyErr::from)
}

fn split_array_groups(
    py: Python<'_>,
    lines: &PyGeometryArray,
    frame: Space,
    missing: Option<ValidityMask>,
    mut split: impl FnMut(&Shape) -> Result<Vec<Shape>> + Send + pyo3::marker::Ungil,
) -> PyResult<Groups> {
    let array = lines.clone();
    let builder = py
        .detach(move || {
            let mut builder = crate::CsrBuilder::<Shape>::with_capacity(0, array.len());
            for row in array.row_operation().rows_with_missing(Vec::new) {
                let (logical, shapes) = match row {
                    ArrayRow::Missing { logical, value } => (logical, value),
                    ArrayRow::Present(row) => {
                        let logical = row.logical();
                        let shapes = row
                            .row()
                            .try_with_shape(|shape| split(shape))
                            .map_err(|error| (logical, error))?;
                        (logical, shapes)
                    },
                };
                builder.push_row(shapes).map_err(|error| (logical, error))?;
            }
            Ok::<_, (usize, Error)>(builder)
        })
        .map_err(rows_err)?;
    publish_split_group_builder(builder, frame, missing)
}

fn publish_mesh_publication_for_domain(
    publication: crate::geometry::PreparedMeshPublication,
    domain: crate::geometry::TopologyDomain,
    metric: crate::dispatch::MetricCtx<'_>,
    source_crs: Option<&str>,
    budget: &mut crate::geometry::ExpansionBudget,
) -> Result<crate::geometry::PublishedTriangleVertices> {
    let metric_access = || {
        metric.source_chart_metric(source_crs)?.ok_or_else(|| {
            crate::crs::CrsError::invalid(
                "geographic triangulation requires the operation's CRS metric",
            )
        })
    };
    let source_context = geometry::SourceArcContext::new(domain, Some(&metric_access));
    geometry::publish_mesh_publication_for_domain(publication, domain, &source_context, budget)
}

fn region_mesh_groups_budgeted(
    array: &PyGeometryArray,
    py: Python<'_>,
    parameter: &'static str,
    mut transform: impl FnMut(
        usize,
        &Shape,
        &mut geometry::ExpansionBudget,
    ) -> Result<geometry::PreparedCdtDrawing>
    + Send
    + pyo3::marker::Ungil,
) -> PyResult<Groups> {
    let source = array.clone();
    let frame = array.frame.clone();
    let mut writer = geometry::CdtGroupsDrawingWriter::new(array.len(), array.missing().cloned())?;
    let drawing = py
        .detach(move || {
            for row in source.row_operation().rows_with_missing(|| ()) {
                match row {
                    ArrayRow::Missing { logical, .. } => {
                        writer
                            .append_row(logical, None)
                            .map_err(|error| (logical, error))?;
                    },
                    ArrayRow::Present(row) => {
                        let logical = row.logical();
                        let mut budget = geometry::ExpansionBudget::new("triangulate", parameter);
                        let drawing = row
                            .row()
                            .try_with_shape(|shape| transform(logical, shape, &mut budget))
                            .map_err(|error| (logical, error))?;
                        writer
                            .append_row(logical, Some(drawing))
                            .map_err(|error| (logical, error))?;
                    },
                }
            }
            writer
                .finish(frame)
                .map_err(|error| (source.len().saturating_sub(1), error))
        })
        .map_err(rows_err)?;
    Ok(Groups::from_finished(drawing)?)
}

fn geographic_mesh_groups_budgeted(
    array: &PyGeometryArray,
    py: Python<'_>,
    operation: &'static str,
    parameter: &'static str,
    mut transform: impl FnMut(
        usize,
        &Shape,
        &mut crate::geometry::ExpansionBudget,
    ) -> Result<crate::geometry::PublishedTriangleVertices>
    + Send
    + pyo3::marker::Ungil,
) -> PyResult<Groups> {
    let source = array.clone();
    let frame = array.frame.clone();
    let missing = array.missing().cloned();
    let rows = py
        .detach(move || {
            let mut rows = Vec::with_capacity(source.len());
            for item in source.row_operation().rows_with_missing(|| ()) {
                match item {
                    ArrayRow::Missing { .. } => rows.push(None),
                    ArrayRow::Present(row) => {
                        let logical = row.logical();
                        let mut budget =
                            crate::geometry::ExpansionBudget::new(operation, parameter);
                        let published = row
                            .row()
                            .try_with_shape(|shape| transform(logical, shape, &mut budget))
                            .map_err(|error| (logical, error))?;
                        rows.push(Some(published));
                    },
                }
            }
            Ok::<_, (usize, crate::error::Error)>(rows)
        })
        .map_err(rows_err)?;
    let finished =
        py.detach(move || geometry::finish_mesh_publication_groups(rows, frame, missing))?;
    Groups::from_finished(finished).map_err(Into::into)
}

impl PyGeometryArray {
    /// Reject an array holding a curve or surface before an operation defined only on simple
    /// features. The error names `operation` and `linearize()` as the remedy.
    pub(crate) fn reject_curves(&self, operation: &str) -> crate::error::BatchResult<()> {
        if matches!(self.storage(), GeometryArrayStorage::Mixed(_)) {
            for row in self.row_operation().present_rows() {
                if let Some(kind) = row.row().extended_kind() {
                    return Err((
                        row.logical(),
                        geometry::GeometryErrorKind::curve_or_surface(operation, kind),
                    )
                        .into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn to_wkt_impl(
        &self,
        py: Python<'_>,
        srid_selection: io::SridSelection,
        namespace: Option<io::DestinationCrs>,
        convention: Option<WireConvention>,
    ) -> PyResult<Vec<String>> {
        let array = self.clone();
        let crs = self.crs_ref().cloned();
        let space = self.frame.clone();
        py.detach(move || {
            let mut srid = None;
            let mut srid_resolved = false;
            array
                .row_operation()
                .rows_with_missing(String::new)
                .map(|row| match row {
                    ArrayRow::Missing { value, .. } => Ok(value),
                    ArrayRow::Present(row) => row.row().try_with_shape(|shape| {
                        let serialized = convention
                            .map(|convention| {
                                prepare_admitted_wire_shape(shape, &space, convention)
                            })
                            .transpose()?;
                        let output_shape = serialized.as_ref().unwrap_or(shape);
                        if srid_resolved {
                            io::to_wkt_with_srid_code(output_shape, srid)
                        } else {
                            let (text, resolved) = io::to_wkt_with_srid_selection_and_code(
                                output_shape,
                                crs.as_deref(),
                                srid_selection,
                                namespace.as_ref(),
                            )?;
                            srid = resolved;
                            srid_resolved = true;
                            Ok(text)
                        }
                    }),
                })
                .collect_rows()
        })
        .map_err(rows_err)
    }

    fn writer_srid(
        &self,
        srid_selection: io::SridSelection,
        namespace: Option<&io::DestinationCrs>,
    ) -> PyResult<Option<u32>> {
        let has_present =
            self.len() != 0 && self.missing().is_none_or(|mask| mask.present_count() != 0);
        Ok(if has_present {
            match io::resolve_output_srid(self.crs_str(), srid_selection, namespace, "EWKB") {
                Ok(srid) => srid,
                Err(error) => {
                    let row = self.missing().map_or(0, |mask| {
                        mask.iter().position(|missing| !missing).unwrap_or(0)
                    });
                    return Err(rows_err((row, error)));
                },
            }
        } else {
            None
        })
    }

    /// Encode one homogeneous column directly to Arrow's owned buffers, preserving SQL NULL.
    pub(crate) fn wkb_column(
        &self,
        py: Python<'_>,
        selection: io::SridSelection,
        namespace: Option<&io::DestinationCrs>,
        convention: Option<WireConvention>,
    ) -> PyResult<OwnedArrowArray> {
        use arrow_array::LargeBinaryArray;
        use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
        let srid = self.writer_srid(selection, namespace)?;
        let (offsets, data) = py.detach(|| -> PyResult<_> {
            let mut data = Vec::new();
            let mut offsets = Vec::with_capacity(self.len().saturating_add(1));
            offsets.push(0_i64);
            for row in self.row_operation().rows_with_missing(|| ()) {
                if let ArrayRow::Present(view) = row {
                    write_wire_row(&mut data, view.row(), &self.frame, convention, srid)
                        .map_err(|error| rows_err((view.logical(), error)))?;
                }
                // Vec byte offsets fit isize and therefore i64 on supported targets.
                offsets.push(data.len() as i64);
            }
            Ok((offsets, data))
        })?;
        let nulls = self
            .missing()
            .map(|mask| mask.iter().map(|missing| !missing).collect::<NullBuffer>());
        Ok(OwnedArrowArray::large_binary(LargeBinaryArray::new(
            OffsetBuffer::new(offsets.into()),
            Buffer::from_vec(data),
            nulls,
        )))
    }

    pub(crate) fn to_wkb_impl(
        &self,
        py: Python<'_>,
        srid_selection: io::SridSelection,
        namespace: Option<io::DestinationCrs>,
        convention: Option<WireConvention>,
    ) -> PyResult<Py<PyAny>> {
        // Peak-bounded WITHOUT row staging: each detached block encodes
        // borrowed row views straight into one chunk buffer (no per-row owned
        // `Shape` materialization — that staging measured 17-25% slower), and
        // the block's `PyBytes` materialize between detaches so the Rust
        // buffer never holds more than ~one flush of payload. Small exports
        // take exactly one block, i.e. the classic single-buffer fast path.
        const FLUSH_BYTES: usize = 32 << 20;
        type WkbChunk = (Vec<u8>, Vec<Option<usize>>);
        let len = self.len();
        let space = self.frame.clone();
        // An array CRS is uniform across present rows. Resolve it once, but
        // retain the old all-missing behavior by skipping validation when no
        // row can emit a payload. Attach the same first-present row note as
        // the row loop when resolution itself fails.
        let srid = self.writer_srid(srid_selection, namespace.as_ref())?;
        drop(namespace);
        let mut output: Vec<Py<PyAny>> = Vec::with_capacity(len);
        let mut rows = self.row_operation().rows_with_missing(|| ()).enumerate();
        while rows.len() != 0 {
            let (buffer, ends) = py
                .detach(
                    || -> Result<WkbChunk, (usize, crate::error::Error)> {
                        let mut buffer: Vec<u8> = Vec::new();
                        let mut ends: Vec<Option<usize>> = Vec::new();
                        for (row, logical_row) in rows.by_ref() {
                            match logical_row {
                                ArrayRow::Present(view) => {
                                    write_wire_row(&mut buffer, view.row(), &space, convention, srid)
                                        .map_err(|error| (row, error))?;
                                    ends.push(Some(buffer.len()));
                                },
                                ArrayRow::Missing { .. } => {
                                    ends.push(None);
                                },
                            }
                            if buffer.len() >= FLUSH_BYTES {
                                break;
                            }
                        }
                        Ok((buffer, ends))
                    },
                )
                .map_err(rows_err)?;
            let mut start = 0;
            for end in ends {
                let value = end.map_or_else(|| py.None(), |end| {
                    let bytes = PyBytes::new(
                        py,
                        buffer
                            .get(start..end)
                            .expect("WKB chunk ends match the accumulated byte buffer"),
                    )
                    .into_any()
                    .unbind();
                    start = end;
                    bytes
                });
                output.push(value);
            }
        }
        Ok(pyo3::types::PyList::new(py, output)?.into_any().unbind())
    }

    /// Admit the array's GeoJSON model after identifying unencodable Full rows.
    pub(crate) fn geojson_output_domain(&self) -> crate::error::Result<geometry::TopologyDomain> {
        if self.frame.model() != geometry::space::GeometryModel::Planar {
            for row in self.row_operation().present_rows() {
                let has_full = match row.row() {
                    ShapeRow::Handle(plan) => plan.shape().has_full_polygon(),
                    ShapeRow::Shape(shape) => shape.has_full_polygon(),
                    ShapeRow::Point(_) => false,
                    ShapeRow::Packed(packed) => {
                        matches!(packed.polygon_region(), Some(PolygonRegionRow::Full))
                    },
                };
                if has_full {
                    return Err(geometry::GeometryErrorKind::UnsupportedFullEncoding {
                        format: "GeoJSON",
                    }
                    .into());
                }
            }
        }
        io::geojson_domain_for_space(&self.frame)
    }

    pub(crate) fn to_geojson_impl(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        require_geojson_crs(self.crs_str())?;
        // O(1) axis probe off the packed columns instead of materializing every
        // row's `Shape`. M is unrepresentable in GeoJSON: refuse it by default
        // (no silent loss).
        if self.has_m() {
            return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
        }
        let domain = self.geojson_output_domain()?;
        let array = self.clone();
        py.detach(move || array.geojson_rows(domain))
            .map_err(rows_err)
    }

    fn geojson_rows(
        &self,
        domain: geometry::TopologyDomain,
    ) -> std::result::Result<Vec<String>, (usize, crate::error::Error)> {
        let mut output = Vec::with_capacity(self.len());
        for row in self.row_operation().rows_with_missing(String::new) {
            let value = match row {
                ArrayRow::Missing { value, .. } => value,
                ArrayRow::Present(row) => {
                    let logical = row.logical();
                    row.row()
                        .try_with_shape(|shape| io::to_geojson_string(shape, domain))
                        .map_err(|error| (logical, error))?
                },
            };
            output.push(value);
        }
        Ok(output)
    }

    pub(crate) fn validate_impl(
        &self,
        py: Python<'_>,
    ) -> PyResult<Vec<Option<PyValidationReport>>> {
        let domain = geometry::topology_domain(&self.frame)?;
        // Validating every row is the same native work `repair` detaches.
        py.detach(|| {
            let mut reports = Vec::with_capacity(self.len());
            let mut rows = self.row_operation();
            for row in rows.rows_with_missing(|| ()) {
                let report = match row {
                    ArrayRow::Missing { .. } => None,
                    ArrayRow::Present(row) => {
                        let geometry = rows.geometry(row).map_err(PyErr::from)?;
                        let plan = geometry.prepared_plan();
                        let issue = crate::geometry::validate_data_in_frame(&plan, domain)?;
                        Some(PyValidationReport { geometry, issue })
                    },
                };
                reports.push(report);
            }
            Ok(reports)
        })
    }

    pub(crate) fn repair_impl(&self, py: Python<'_>, method: RepairMethod) -> PyResult<Self> {
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        let metric_access = || {
            metric.geographic_chart_metric()?.ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "geographic repair source ordinates require the operation's CRS metric",
                )
            })
        };
        let repaired = py
            .detach(|| {
                let source_context =
                    crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
                let mut all_present_valid = true;
                let mut shapes = Vec::with_capacity(
                    self.missing()
                        .map_or(self.len(), storage::ValidityMask::present_count),
                );
                for logical_row in self.row_operation().rows_with_missing(|| ()) {
                    let ArrayRow::Present(row) = logical_row else {
                        continue;
                    };
                    let logical = row.logical();
                    let (shape, changed) = row
                        .row()
                        .try_with_shape(|shape| {
                            Ok::<_, crate::error::Error>(
                                geometry::repair_shape_in_frame(
                                    shape,
                                    domain,
                                    method,
                                    &source_context,
                                )?
                                .map_or_else(
                                    || (shape.clone(), false),
                                    |repaired| (repaired, true),
                                ),
                            )
                        })
                        .map_err(|error| (logical, error))?;
                    all_present_valid &= !changed;
                    shapes.push(shape);
                }
                Ok(if all_present_valid {
                    None
                } else {
                    Some(shapes)
                })
            })
            .map_err(rows_err)?;
        let output = match repaired {
            None => self.clone(),
            Some(shapes) => self
                .scatter_present_result(Self::from_shapes(shapes, self.frame.clone())?)
                .map_err(PyErr::from)?,
        };
        Ok(output)
    }

    pub(crate) fn self_intersections_impl(&self, py: Python<'_>) -> PyResult<Groups> {
        Groups::from_self_intersection_rows(py, self)
    }

    pub(crate) fn equals_exact(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        tolerance: DefaultedF64Input,
        include_z: bool,
        include_m: bool,
    ) -> PyResult<Py<PyAny>> {
        let tolerance = tolerance.resolve(py, "tolerance", self.len())?;
        tolerance.try_validate(|value| validate_equals_exact_tolerance(value).map(|_| ()))?;
        // Same preconditions as every binary op — the packed fast path used
        // to skip both, silently comparing across frames and truncating to
        // the shorter operand.
        if let Some(other_array) = exact_geometry_array(other) {
            crate::broadcast::ensure_same_len(self.len(), other_array.len())?;
            self.frame.compatible(&other_array.frame, "equals_exact")?;
        } else if let Some(geometry) = exact_geometry(other) {
            self.frame.compatible(&geometry.frame, "equals_exact")?;
        }
        if let Some(scalar_tol) = tolerance.as_scalar() {
            if let Some(other_array) = exact_geometry_array(other)
                && !self.is_compact_nullable()
                && !other_array.is_compact_nullable()
                && let Some(mut results) = pair_packed_equals_exact(
                    py,
                    self,
                    other_array,
                    scalar_tol,
                    include_z,
                    include_m,
                )?
            {
                if let Some(mask) = self.missing() {
                    for (result, is_missing) in results.iter_mut().zip(mask.iter()) {
                        if is_missing {
                            *result = false;
                        }
                    }
                }
                if let Some(mask) = &other_array.missing() {
                    for (result, is_missing) in results.iter_mut().zip(mask.iter()) {
                        if is_missing {
                            *result = false;
                        }
                    }
                }
                return bool_array(py, results);
            }
            let results = crate::geometry::dispatch_axes!((include_z, include_m), HAS_Z, HAS_M, {
                array_equals_exact_scalar_tolerance::<HAS_Z, HAS_M>(py, self, other, scalar_tol)
            })?;
            return bool_array(py, results);
        }
        let results = crate::geometry::dispatch_axes!((include_z, include_m), HAS_Z, HAS_M, {
            array_equals_exact_row_tolerance::<HAS_Z, HAS_M>(py, self, other, &tolerance)
        })?;
        bool_array(py, results)
    }

    pub(crate) fn delaunay_triangles_impl(
        &self,
        py: Python<'_>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<Groups> {
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        let source_crs = self.frame.crs_str().map(str::to_owned);
        if domain.is_geographic() {
            return geographic_mesh_groups_budgeted(
                self,
                py,
                "triangulate",
                "method",
                move |_, shape, budget| {
                    let publication =
                        shape.delaunay_mesh_publication_in_domain_budgeted(domain, budget)?;
                    publish_mesh_publication_for_domain(
                        publication,
                        domain,
                        metric,
                        source_crs.as_deref(),
                        budget,
                    )
                },
            );
        }
        if self.uniform_axes().is_none() {
            return self.flat_map_shapes_groups_budgeted(
                py,
                "triangulate",
                "method",
                move |_, shape, budget| shape.delaunay_triangles_budgeted(budget),
            );
        }
        // Mirror the scalar `Geometry::delaunay_triangles` packed builder: each
        // row's flat `[a, c, b, a]` vertex stream is concatenated into ONE
        // coords column + arithmetic CSR offsets — skipping per-triangle
        // `Polygon`/`CoordSeq` materialization. Per-row `Groups` offsets are the
        // running triangle counts, so grouping is free.
        self.flat_map_packed_triangles_groups_budgeted(
            py,
            "triangulate",
            "method",
            move |_, shape, budget| {
                let publication =
                    shape.delaunay_mesh_publication_in_domain_budgeted(domain, budget)?;
                publish_mesh_publication_for_domain(
                    publication,
                    domain,
                    metric,
                    source_crs.as_deref(),
                    budget,
                )
            },
        )
    }

    pub(crate) fn constrained_delaunay_triangles_impl(
        &self,
        py: Python<'_>,
        min_angle: Option<&Bound<'_, PyAny>>,
        max_area: Option<&Bound<'_, PyAny>>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<Groups> {
        let len = self.len();
        let min_angle = min_angle
            .map(|value| F64Param::parse(value, "min_angle", len))
            .transpose()?;
        let max_area = max_area
            .map(|value| F64Param::parse(value, "max_area", len))
            .transpose()?;
        let refinements = (0..len)
            .map(|row| {
                cdt_refinement_values(
                    min_angle.as_ref().map(|value| value.get(row)),
                    max_area.as_ref().map(|value| value.get(row)),
                )
            })
            .collect::<PyResult<Vec<_>>>()?;
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if let Some(selected) = metric.geographic_chart_metric()? {
            let source_crs = self.frame.crs_str().map(str::to_owned);
            return region_mesh_groups_budgeted(
                self,
                py,
                "min_angle/max_area",
                move |logical, shape, budget| {
                    let source_metric = || {
                        metric
                            .source_chart_metric(source_crs.as_deref())?
                            .ok_or_else(|| {
                                crate::crs::CrsError::invalid(
                                    "triangulation source ordinates require their CRS metric",
                                )
                            })
                    };
                    let context = geometry::SourceArcContext::new(domain, Some(&source_metric));
                    geometry::prepare_physical_cdt_drawing(
                        shape,
                        *refinements
                            .get(logical)
                            .expect("refinement values match admitted rows"),
                        selected,
                        &context,
                        budget,
                    )
                },
            );
        }
        // Unrefined rows preserve the selected source-site axes while refined
        // rows are XY, so a batch carrying Z/M uses the shape collector.
        // Pure-XY batches retain the packed triangle builder; both consume the
        // same constrained mesh publisher.
        if self.has_z() || self.has_m() {
            return self.flat_map_shapes_groups_budgeted(
                py,
                "triangulate",
                "min_angle/max_area",
                move |row, shape, budget| {
                    shape.constrained_delaunay_triangles_budgeted(
                        *refinements
                            .get(row)
                            .expect("refinement values match the admitted array rows"),
                        budget,
                    )
                },
            );
        }
        self.flat_map_packed_triangles_groups_budgeted(
            py,
            "triangulate",
            "min_angle/max_area",
            move |row, shape, budget| {
                let vertices = shape.constrained_delaunay_vertices_budgeted(
                    *refinements
                        .get(row)
                        .expect("refinement values match the admitted array rows"),
                    budget,
                )?;
                geometry::PublishedTriangleVertices::uniform(vertices)
            },
        )
    }

    pub(crate) fn polygon_triangles_impl(
        &self,
        py: Python<'_>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<Groups> {
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if domain.is_geographic() {
            let source_crs = self.frame.crs_str().map(str::to_owned);
            return region_mesh_groups_budgeted(self, py, "method", move |_, shape, budget| {
                let source_metric = || {
                    metric
                        .source_chart_metric(source_crs.as_deref())?
                        .ok_or_else(|| {
                            crate::crs::CrsError::invalid(
                                "triangulation source ordinates require their CRS metric",
                            )
                        })
                };
                let context = geometry::SourceArcContext::new(domain, Some(&source_metric));
                geometry::prepare_geographic_subdivision_drawing(shape, &context, budget)
            });
        }
        if self.earcut_rows_pack()? {
            return self.flat_map_packed_triangles_groups_budgeted(
                py,
                "triangulate",
                "method",
                move |_, shape, budget| {
                    let vertices = shape.polygon_triangle_vertices_budgeted(budget)?;
                    crate::geometry::PublishedTriangleVertices::uniform(vertices)
                },
            );
        }
        self.flat_map_shapes_groups_budgeted(
            py,
            "triangulate",
            "method",
            move |_, shape, budget| shape.polygon_triangles_budgeted(budget),
        )
    }

    fn earcut_rows_pack(&self) -> crate::error::Result<bool> {
        Ok(match self.storage() {
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. }) => true,
            GeometryArrayStorage::Packed(_) => false,
            GeometryArrayStorage::Mixed(_) => {
                let mut axes = None;
                for row in self.row_operation().present_rows() {
                    let Some(row) = row.row().with_shape(Shape::earcut_packed_axes)? else {
                        return Ok(false);
                    };
                    match axes {
                        None => axes = Some(row),
                        Some(prev) if prev == row => {},
                        Some(_) => return Ok(false),
                    }
                }
                axes.is_some()
            },
        })
    }

    pub(crate) fn voronoi_impl(
        &self,
        py: Python<'_>,
        output: VoronoiOutput,
        tolerance: Option<crate::NonNegative>,
        selection: crate::crs::MetricSelection,
        clip: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Groups> {
        let mut scratch = crate::dispatch::MetricScratch::default();
        let plan =
            support::VoronoiPlan::new(&self.frame, selection, tolerance, clip, &mut scratch)?;
        self.flat_map_shapes_groups_budgeted(
            py,
            "voronoi",
            "sites/clip topology",
            move |_, shape, budget| plan.outputs(shape, output, budget),
        )
    }

    /// Per-row polygonize: each input geometry's own linework → its polygons,
    /// one group per input (`= scalar polygonize per row`). Combining rows would
    /// discard that row-to-result ownership; use ``polygonize_all`` when edges
    /// from different rows should close one another.
    pub(crate) fn polygonize_impl(&self, py: Python<'_>) -> PyResult<Groups> {
        let output_frame = self.frame.clone();
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if domain.is_geographic() {
            let array = self.clone();
            let missing = self.missing().cloned();
            let groups = py
                .detach(move || {
                    let mut publication = PublicationRows::with_groups_capacity(array.len());
                    for row in array
                        .row_operation()
                        .rows_with_missing(Vec::<Shape>::new)
                    {
                        match row {
                            ArrayRow::Missing { .. } => publication.end_group(true).map_err(|error| {
                                (array.len(), error)
                            })?,
                            ArrayRow::Present(row) => {
                                let logical = row.logical();
                                let metric_access = || {
                                    metric.geographic_chart_metric()?.ok_or_else(|| {
                                        crate::crs::CrsError::invalid(
                                            "geographic polygonize source ordinates require the operation's CRS metric",
                                        )
                                    })
                                };
                                let context = crate::geometry::SourceArcContext::new(
                                    domain,
                                    Some(&metric_access),
                                );
                                row
                                    .row()
                                    .try_with_shape(|shape| {
                                        Shape::append_polygonize_rows(
                                            &[shape],
                                            false,
                                            &context,
                                            &output_frame,
                                            Some(logical),
                                            &mut publication,
                                        )
                                    })
                                    .map_err(|error| (logical, error))?;
                                publication
                                    .end_group(false)
                                    .map_err(|error| (logical, error))?;
                            },
                        }
                    }
                    publication
                        .finish_groups(output_frame, missing)
                        .map_err(|error| (array.len(), error))
                })
                .map_err(rows_err)?;
            drop(metric_scratch);
            return Ok(groups);
        }
        self.flat_map_shapes_groups(py, move |shape| {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic polygonize source ordinates require the operation's CRS metric",
                    )
                })
            };
            shape.polygonize_with_publication_frame(
                false,
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
                output_frame.clone(),
            )
        })
    }

    pub(crate) fn line_merge_impl(&self, py: Python<'_>, directed: bool) -> PyResult<Self> {
        if let Some(identity) = self.packed_lines_identity() {
            return Ok(identity);
        }
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        self.map_shapes_detached(py, move |shape| {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic line_merge source ordinates require the operation's CRS metric",
                    )
                })
            };
            shape.line_merge_with_context(
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
                directed,
            )
        })
    }

    /// `tolerance` is already validated non-negative at the free-function boundary.
    pub(crate) fn split(
        &self,
        py: Python<'_>,
        splitter: &Bound<'_, PyAny>,
        tolerance: f64,
        selection: crate::crs::MetricSelection,
        unit: Option<crate::DistanceUnit>,
    ) -> PyResult<Groups> {
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let op = crate::dispatch::MetricOp::Split;
        let (domain, metric) = op
            .resolver()
            .with_unit(unit)
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        let selected = metric.require_resolved(op)?;
        let source_crs = self.frame.crs_str();
        let split = move |line: &Shape, cutter: &Shape| {
            let metric_access = || {
                metric.source_chart_metric(source_crs)?.ok_or_else(|| {
                    crate::crs::CrsError::invalid("geographic split requires its source CRS metric")
                })
            };
            let context = geometry::SourceArcContext::new(domain, Some(&metric_access));
            line.split_proximity(&cutter.splitter_points()?, tolerance, selected, &context)
        };
        if let Some(splitter) = exact_geometry(splitter) {
            self.frame.resolve_pair(
                geometry::space::ModelConstraint::Declared,
                &splitter.frame,
                geometry::space::ModelConstraint::of(splitter.shape.shape()),
                geometry::space::SpaceUse::Construction,
                "split",
            )?;
            let splitter_shape = Arc::clone(&splitter.shape);
            return split_array_groups(
                py,
                self,
                self.frame.clone(),
                self.missing().cloned(),
                move |line| split(line, &splitter_shape),
            );
        }
        if let Some(splitters) = exact_geometry_array(splitter) {
            crate::ensure_same_len(self.len(), splitters.len())?;
            self.frame.resolve_pair(
                geometry::space::ModelConstraint::Declared,
                &splitters.frame,
                geometry::space::ModelConstraint::Points,
                geometry::space::SpaceUse::Construction,
                "split",
            )?;
            let missing = ValidityMask::from_missing_iter(
                self.len(),
                (0..self.len())
                    .map(|row| self.is_row_missing(row) || splitters.is_row_missing(row)),
            );
            let lines = self.clone();
            let cutters = splitters.clone();
            let builder = py
                .detach(move || split_paired_rows(&lines, &cutters, split))
                .map_err(rows_err)?;
            return publish_split_group_builder(builder, self.frame.clone(), missing);
        }
        Err(expected_geometry_or_array())
    }

    pub(crate) fn extremes_impl(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let constructor = support::extreme_points_type(py)?;
        // One vertex scan per present row feeds all four direction columns;
        // empty rows degrade to an empty point per column (the geometry-lane
        // sentinel) and missing rows stay missing via the scatter machinery.
        let arrays = py.detach(|| -> crate::error::Result<Vec<Self>> {
            let present_count = self
                .missing()
                .map_or(self.len(), storage::ValidityMask::present_count);
            let mut columns: [Vec<Shape>; 4] =
                std::array::from_fn(|_| Vec::with_capacity(present_count));
            for row in self.row_operation().present_rows() {
                match row.row().with_shape(Shape::extremes)? {
                    Some(points) => {
                        for (column, point) in columns.iter_mut().zip(points) {
                            column.push(Shape::Point(point));
                        }
                    },
                    None => {
                        for column in &mut columns {
                            column.push(Shape::empty_point());
                        }
                    },
                }
            }
            columns
                .into_iter()
                .map(|shapes| {
                    self.scatter_present_result(Self::from_shapes(shapes, self.frame.clone())?)
                })
                .collect()
        })?;
        Ok(constructor.call1(PyTuple::new(py, arrays)?)?.unbind())
    }

    pub(crate) fn subdivide_rows(&self, py: Python<'_>, max_vertices: i64) -> PyResult<Groups> {
        let max_vertices = validate_subdivide_max_vertices(max_vertices)?;
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        let metric_access = move || {
            metric.geographic_chart_metric()?.ok_or_else(|| {
                crate::crs::CrsError::invalid(
                    "geographic subdivision source ordinates require the operation's CRS metric",
                )
            })
        };
        // Per-row groups: each input geometry's subdivided parts stay grouped
        // under their source row. `iter_shapes` gives packed rows CSR views with
        // no Mixed boxing, so the group build is as cheap as the flat path was.
        self.flat_map_shapes_groups(py, move |shape| {
            shape.subdivide_with_context(
                max_vertices,
                false,
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
            )
        })
    }
}

fn array_equals_exact_scalar_tolerance<const Z: bool, const M: bool>(
    py: Python<'_>,
    left: &PyGeometryArray,
    right: &Bound<'_, PyAny>,
    tolerance: f64,
) -> PyResult<Vec<bool>> {
    crate::broadcast::array_binary_values_indexed(
        py,
        left,
        right,
        "equals_exact",
        move |left, right, _row| Ok(left.equals_exact_impl::<Z, M>(right, tolerance)),
    )
}

fn array_equals_exact_row_tolerance<const Z: bool, const M: bool>(
    py: Python<'_>,
    left: &PyGeometryArray,
    right: &Bound<'_, PyAny>,
    tolerance: &F64Param,
) -> PyResult<Vec<bool>> {
    crate::broadcast::array_binary_values_indexed(
        py,
        left,
        right,
        "equals_exact",
        move |left, right, row| Ok(left.equals_exact_impl::<Z, M>(right, tolerance.get(row))),
    )
}

#[cfg(test)]
mod generation_budget_tests {
    use super::*;
    use crate::Point;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn each_row_gets_its_own_generation_budget() {
        crate::test_support::initialize_python();
        let array = PyGeometryArray::from_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(0.0, 0.0)),
                Shape::Point(Point::new_raw_xy(1.0, 0.0)),
            ],
            Space::new_planar(None, None).unwrap(),
        )
        .unwrap();
        let charge = |amount: usize| {
            Python::attach(|py| {
                array.flat_map_shapes_groups_budgeted(
                    py,
                    "voronoi_cells",
                    "sites/clip topology",
                    move |_, _, budget| {
                        budget.add(amount)?;
                        Ok(Vec::new())
                    },
                )
            })
        };
        // Together the rows exceed the limit; each stays within it.
        charge(crate::geometry::GENERATED_ITEM_LIMIT / 2 + 1).unwrap();
        assert!(charge(crate::geometry::GENERATED_ITEM_LIMIT + 1).is_err());
    }
}
