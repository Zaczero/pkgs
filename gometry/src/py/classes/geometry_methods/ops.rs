//! Internal geometry operation helpers.
//!
//! Free `#[pyfunction]` surfaces call these instead of exposing thin method
//! delegates on `Geometry`.

use std::sync::Arc;

use pyo3::types::{PyBytes, PyTuple};

use crate::boundary::input::resolve_sample_seed;
use crate::geometry::publication::{PublicationRows, publish_split_parts_array};
use crate::geometry::space::{
    ModelConstraint, SpaceUse, WireConvention, prepare_admitted_wire_shape,
};
use crate::geometry::storage::replacement::{CoordinateReplacement, replace_shape_coordinates};
use crate::py::classes::geometry_methods::{
    Bound, InvalidGeometryError, Py, PyAny, PyAnyMethods as _, PyGeometry, PyResult, Python, Typed,
};
use crate::py::errors::note_scalar_geometry_type_got;
use crate::py::support;
use crate::py::support::VoronoiOutput;
use crate::{
    PyGeometryArray, PyValidationReport, RepairMethod, Shape, Space, geometry, io,
    parse_cdt_refinement, parse_sample_count, parse_sample_seed, require_geojson_crs,
    validate_subdivide_max_vertices,
};

impl PyGeometry {
    /// Reject a curve or surface before an operation defined only on simple features. The
    /// error names `operation` and `linearize()` as the remedy.
    pub(crate) fn reject_curves(&self, operation: &str) -> crate::error::Result<()> {
        crate::geometry::GeometryErrorKind::reject_curves(self.shape.extended_kind(), operation)
    }

    pub(crate) fn replace_coordinates_impl(
        &self,
        py: Python<'_>,
        replacement: CoordinateReplacement,
    ) -> PyResult<Typed> {
        let shape = if matches!(self.shape.shape(), Shape::Point(_) | Shape::Empty(..)) {
            replace_shape_coordinates(self.shape.shape(), &replacement)?
        } else {
            py.detach(move || replace_shape_coordinates(self.shape.shape(), &replacement))?
        };
        Ok(self.typed_shape(shape))
    }

    pub(crate) fn parts_to_array(
        &self,
        shapes: impl IntoIterator<Item = Shape>,
    ) -> crate::error::Result<PyGeometryArray> {
        // Shape-native sink: never stage per-part `PyGeometry` wrappers.
        PyGeometryArray::from_shapes(shapes.into_iter().collect(), self.frame.clone())
    }

    pub(crate) fn to_wkt_impl(
        &self,
        py: Python<'_>,
        srid: io::SridSelection,
        namespace: Option<io::DestinationCrs>,
        convention: Option<WireConvention>,
    ) -> PyResult<String> {
        let shape = Arc::clone(&self.shape);
        let crs = self.crs_ref().cloned();
        let space = self.frame.clone();
        py.detach(move || {
            let serialized = convention
                .map(|convention| prepare_admitted_wire_shape(shape.shape(), &space, convention))
                .transpose()?;
            Ok(io::to_wkt_with_srid_selection(
                serialized.as_ref().unwrap_or_else(|| shape.shape()),
                crs.as_deref(),
                srid,
                namespace.as_ref(),
            )?)
        })
    }

    pub(crate) fn to_wkb_impl<'py>(
        &self,
        py: Python<'py>,
        srid: io::SridSelection,
        namespace: Option<io::DestinationCrs>,
        convention: Option<WireConvention>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let shape = Arc::clone(&self.shape);
        let crs = self.crs_str().map(str::to_owned);
        let space = self.frame.clone();
        let (serialized, resolved_srid, len) = py.detach(move || -> crate::error::Result<_> {
            let serialized = convention
                .map(|convention| prepare_admitted_wire_shape(shape.shape(), &space, convention))
                .transpose()?;
            let (resolved_srid, len) = io::preflight_wkb_with_srid_selection(
                serialized.as_ref().unwrap_or_else(|| shape.shape()),
                crs.as_deref(),
                srid,
                namespace.as_ref(),
            )?;
            Ok((serialized, resolved_srid, len))
        })?;
        let target = serialized.as_ref().unwrap_or_else(|| self.shape.shape());
        PyBytes::new_with(py, len, |buffer| {
            py.detach(|| io::write_wkb_into_slice_prechecked(target, resolved_srid, buffer));
            Ok(())
        })
    }

    pub(crate) fn to_geojson_impl(&self, py: Python<'_>) -> PyResult<String> {
        require_geojson_crs(self.crs_str())?;
        if self.shape.has_m() {
            return Err(InvalidGeometryError::new_err(crate::io::GEOJSON_M_ERROR));
        }
        let shape = Arc::clone(&self.shape);
        let frame = self.frame.clone();
        py.detach(move || Ok(io::to_geojson_string_for_space(shape.shape(), &frame)?))
    }

    pub(crate) fn validate_impl(&self, py: Python<'_>) -> PyResult<PyValidationReport> {
        let geometry = self.clone();
        let plan = self.prepared_plan();
        let domain = geometry::topology_domain(&self.frame)?;
        Ok(PyValidationReport {
            geometry,
            issue: py.detach(move || geometry::validate_data_in_frame(&plan, domain))?,
        })
    }

    pub(crate) fn repair_impl(&self, py: Python<'_>, method: RepairMethod) -> PyResult<Typed> {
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
        let plan = self.prepared_plan();
        let repaired = py.detach(move || {
            let source_context =
                crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            geometry::repair_data_in_frame(&plan, domain, method, &source_context)
        })?;
        Ok(Typed(repaired.map_or_else(
            || self.clone(),
            |shape| self.with_shape(shape),
        )))
    }

    pub(crate) fn self_intersections_impl(&self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        let plan = self.prepared_plan();
        let domain = geometry::topology_domain(&self.frame)?;
        Ok(py.detach(move || {
            let points = geometry::self_intersections_data_in_frame(&plan, domain)?;
            self.parts_to_array(points.into_iter().map(Shape::Point))
        })?)
    }

    pub(crate) fn delaunay_triangles_impl(
        &self,
        py: Python<'_>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<PyGeometryArray> {
        let shape = Arc::clone(&self.shape);
        let frame = self.frame.clone();
        let source_crs = self.frame.crs_str().map(str::to_owned);
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        Ok(py.detach(move || {
            let mut budget = crate::geometry::ExpansionBudget::new("triangulate", "method");
            let publication =
                shape.delaunay_mesh_publication_in_domain_budgeted(domain, &mut budget)?;
            let metric_access = || {
                metric
                    .source_chart_metric(source_crs.as_deref())?
                    .ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "geographic triangulation requires the operation's CRS metric",
                        )
                    })
            };
            let source_context = geometry::SourceArcContext::new(domain, Some(&metric_access));
            let published = geometry::publish_mesh_publication_for_domain(
                publication,
                domain,
                &source_context,
                &mut budget,
            )?;
            if domain.is_geographic() {
                let finished = geometry::finish_mesh_publication_array(published, frame)?;
                PyGeometryArray::from_finished(finished)
            } else {
                PyGeometryArray::packed_triangles_with_ring_ends(
                    &published.points,
                    &published.ring_ends,
                    Vec::new(),
                    frame,
                )
            }
        })?)
    }

    pub(crate) fn constrained_delaunay_triangles_impl(
        &self,
        py: Python<'_>,
        min_angle: Option<&Bound<'_, PyAny>>,
        max_area: Option<&Bound<'_, PyAny>>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<PyGeometryArray> {
        let refinement = parse_cdt_refinement(min_angle, max_area)?;
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if let Some(selected) = metric.geographic_chart_metric()? {
            let shape = Arc::clone(&self.shape);
            let source_crs = self.frame.crs_str().map(str::to_owned);
            let frame = self.frame.clone();
            return Ok(py.detach(move || {
                let mut budget =
                    geometry::ExpansionBudget::new("triangulate", "min_angle/max_area");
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
                let drawing = geometry::prepare_physical_cdt_drawing(
                    &shape,
                    refinement,
                    selected,
                    &context,
                    &mut budget,
                )?;
                geometry::publish_cdt_array(drawing, frame)
            })?);
        }
        // Refinement inserts Steiner vertices, so output is XY-only. The
        // source-site mesh plan supplies the same selected points and axes to
        // both the packed and per-shape publication paths.
        Ok(py.detach(|| {
            if refinement.active() || (!self.shape.has_z() && !self.shape.has_m()) {
                let shape = Arc::clone(&self.shape);
                let vertices = shape.constrained_delaunay_vertices(refinement)?;
                return if vertices.is_empty() {
                    Ok(PyGeometryArray::from_shapes(
                        Vec::new(),
                        self.frame.clone(),
                    )?)
                } else {
                    PyGeometryArray::packed_triangles(&vertices, self.frame.clone())
                };
            }
            let shape = Arc::clone(&self.shape);
            let triangles = shape.constrained_delaunay_triangles(refinement)?;
            self.parts_to_array(triangles)
        })?)
    }

    pub(crate) fn polygon_triangles_impl(
        &self,
        py: Python<'_>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<PyGeometryArray> {
        let shape = Arc::clone(&self.shape);
        shape.polygonal().ok_or_else(|| {
            crate::error::Error::from(geometry::GeometryErrorKind::PolygonRequired)
        })?;
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if domain.is_geographic() {
            let frame = self.frame.clone();
            let source_crs = self.frame.crs_str().map(str::to_owned);
            return Ok(py.detach(move || {
                let mut budget = geometry::ExpansionBudget::new("triangulate", "method");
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
                let drawing = geometry::prepare_geographic_subdivision_drawing(
                    &shape,
                    &context,
                    &mut budget,
                )?;
                geometry::publish_cdt_array(drawing, frame)
            })?);
        }
        Ok(py.detach(move || {
            if shape.earcut_packed_axes().is_some() {
                let vertices = shape.polygon_triangle_vertices()?;
                PyGeometryArray::packed_triangles(&vertices, self.frame.clone())
            } else {
                let triangles = shape.polygon_triangles()?;
                self.parts_to_array(triangles)
            }
        })?)
    }

    pub(crate) fn sample_points_impl(
        &self,
        py: Python<'_>,
        count: &Bound<'_, PyAny>,
        seed: Option<&Bound<'_, PyAny>>,
        selection: crate::crs::MetricSelection,
    ) -> PyResult<PyGeometryArray> {
        let count = parse_sample_count(count)?;
        let seed = resolve_sample_seed(py, seed)?;
        let seed = parse_sample_seed(&seed)?;
        let model = crate::broadcast::resolve_selected_metric_at(
            &self.frame,
            selection,
            None,
            crate::dispatch::MetricOp::SamplePoints,
            None,
        )?;
        let domain = if count == 0 {
            crate::geometry::TopologyDomain::Cartesian
        } else {
            crate::geometry::topology_domain(&self.frame)?
        };
        // A scalar IS row 0: derive its stream exactly as the array lane
        // derives row 0's, so `arr.sample_points(n, seed=s)[0]` and
        // `arr[0].sample_points(n, seed=s)` agree. Using the raw seed here made
        // the two spellings of one operation disagree for the same input.
        let shape = Arc::clone(&self.shape);
        Ok(py.detach(move || {
            let mut metric = crate::geometry::SamplingMetric::new(&model);
            let prepared = shape.sample_point_receipts_in_model(
                count,
                crate::geometry::row_sample_seed(seed, 0),
                0,
                domain,
                &mut metric,
            )?;
            if domain.is_geographic() {
                geometry::publish_sampling_array(prepared, self.frame.clone())
            } else {
                let points = prepared.into_points();
                self.parts_to_array(points.into_iter().map(Shape::Point))
            }
        })?)
    }

    pub(crate) fn voronoi_impl(
        &self,
        py: Python<'_>,
        output: VoronoiOutput,
        tolerance: Option<crate::NonNegative>,
        selection: crate::crs::MetricSelection,
        clip: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyGeometryArray> {
        let mut scratch = crate::dispatch::MetricScratch::default();
        let plan =
            support::VoronoiPlan::new(&self.frame, selection, tolerance, clip, &mut scratch)?;
        let shape = Arc::clone(&self.shape);
        let shapes = py.detach(move || {
            let mut budget = geometry::ExpansionBudget::new("voronoi", "sites/clip topology");
            plan.outputs(&shape, output, &mut budget)
        })?;
        Ok(PyGeometryArray::from_shapes(shapes, self.frame.clone())?)
    }

    pub(crate) fn split_shape_detached(
        py: Python<'_>,
        shape: Arc<crate::geometry::ShapeData>,
        splitters: Vec<crate::geometry::Point>,
        frame: Space,
        tolerance: f64,
        selection: crate::crs::MetricSelection,
        unit: Option<crate::DistanceUnit>,
    ) -> PyResult<PyGeometryArray> {
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let op = crate::dispatch::MetricOp::Split;
        let (domain, metric) = op
            .resolver()
            .with_unit(unit)
            .with_metric(selection)
            .resolve_topology_ctx(&frame, &mut metric_scratch)?;
        let selected = metric.require_resolved(op)?;
        Ok(py.detach(move || {
            let metric_access = || {
                metric.source_chart_metric(frame.crs_str())?.ok_or_else(|| {
                    crate::crs::CrsError::invalid("geographic split requires its source CRS metric")
                })
            };
            let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            let shapes = shape.split_proximity(&splitters, tolerance, selected, &context)?;
            publish_split_parts_array(shapes, frame)
        })?)
    }

    pub(crate) fn polygonize_impl(&self, py: Python<'_>) -> PyResult<PyGeometryArray> {
        let shape = Arc::clone(&self.shape);
        let output_frame = self.frame.clone();
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        if domain.is_geographic() {
            let array = py.detach(move || {
                let metric_access = || {
                    metric.geographic_chart_metric()?.ok_or_else(|| {
                        crate::crs::CrsError::invalid(
                            "geographic polygonize source ordinates require the operation's CRS metric",
                        )
                    })
                };
                let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
                let mut rows = PublicationRows::with_producer_drawing_capacity(0);
                crate::geometry::Shape::append_polygonize_rows(
                    &[shape.shape()],
                    false,
                    &context,
                    &output_frame,
                    None,
                    &mut rows,
                )?;
                rows.finish(output_frame)
            })?;
            drop(metric_scratch);
            return Ok(array);
        }
        Ok(py.detach(move || {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic polygonize source ordinates require the operation's CRS metric",
                    )
                })
            };
            let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            let polygons =
                shape.polygonize_with_publication_frame(false, &context, output_frame)?;
            self.parts_to_array(polygons)
        })?)
    }

    pub(crate) fn line_merge_impl(&self, py: Python<'_>, directed: bool) -> PyResult<Typed> {
        let shape = Arc::clone(&self.shape);
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        let merged = py.detach(move || {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic line_merge source ordinates require the operation's CRS metric",
                    )
                })
            };
            let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
            shape.line_merge_with_context(&context, directed)
        })?;
        Ok(self.typed_shape(merged))
    }

    /// `tolerance` is already validated non-negative at the free-function boundary.
    pub(crate) fn split(
        &self,
        py: Python<'_>,
        splitter: &Self,
        tolerance: f64,
        selection: crate::crs::MetricSelection,
        unit: Option<crate::DistanceUnit>,
    ) -> PyResult<PyGeometryArray> {
        self.frame.resolve_pair(
            ModelConstraint::Declared,
            &splitter.frame,
            ModelConstraint::of(splitter.shape.shape()),
            SpaceUse::Construction,
            "split",
        )?;
        let splitter_points = splitter
            .shape
            .shape()
            .splitter_points()
            .map_err(|err| note_scalar_geometry_type_got(err.into(), splitter))?;
        Self::split_shape_detached(
            py,
            Arc::clone(&self.shape),
            splitter_points,
            self.frame.clone(),
            tolerance,
            selection,
            unit,
        )
        .map_err(|err| note_scalar_geometry_type_got(err, self))
    }

    pub(crate) fn extremes_impl(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        // An extent accessor describes what is THERE: `None` on an empty
        // scalar, exactly like `bounds` and `min_z`, matching the array form's
        // per-row degradation.
        let points = if matches!(self.shape.shape(), Shape::Point(_) | Shape::Empty(..)) {
            self.shape.extremes()
        } else {
            py.detach(|| self.shape.extremes())
        };
        let Some(points) = points else {
            return Ok(None);
        };
        let make = |point| Typed(Self::with_frame(Shape::Point(point), self.frame.clone()));
        let typed = [
            make(points[0]),
            make(points[1]),
            make(points[2]),
            make(points[3]),
        ];
        let result = support::extreme_points_type(py)?.call1(PyTuple::new(py, typed)?)?;
        Ok(Some(result.unbind()))
    }

    pub(crate) fn subdivide_parts(
        &self,
        py: Python<'_>,
        max_vertices: i64,
    ) -> PyResult<PyGeometryArray> {
        let max_vertices = validate_subdivide_max_vertices(max_vertices)?;
        let shape = Arc::clone(&self.shape);
        let mut metric_scratch = crate::dispatch::MetricScratch::default();
        let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
            .resolve_topology_ctx(&self.frame, &mut metric_scratch)?;
        Ok(py.detach(move || {
            let metric_access = || {
                metric.geographic_chart_metric()?.ok_or_else(|| {
                    crate::crs::CrsError::invalid(
                        "geographic subdivision source ordinates require the operation's CRS metric",
                    )
                })
            };
            let parts = shape.subdivide_with_context(
                max_vertices,
                false,
                &crate::geometry::SourceArcContext::new(domain, Some(&metric_access)),
            )?;
            self.parts_to_array(parts)
        })?)
    }
}

#[cfg(test)]
mod coordinate_replacement_tests {
    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyDict};

    use super::*;
    use crate::test_support::{boundary_probe, initialize_python};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn scalar_application_preserves_axes_and_only_detaches_shape_rebuilds() {
        initialize_python();
        Python::attach(|py| {
            for (wkt, xs, expected, attached) in [
                ("POINT ZM (1 2 3 4)", vec![10.], "POINT ZM (10 2 3 4)", true),
                ("POINT Z EMPTY", vec![], "POINT Z EMPTY", true),
                (
                    "LINESTRING ZM (0 0 3 30, 1 1 4 40)",
                    vec![10., 11.],
                    "LINESTRING ZM (10 0 3 30, 11 1 4 40)",
                    false,
                ),
                (
                    "GEOMETRYCOLLECTION (POINT ZM (1 2 3 4), LINESTRING (0 0, 1 1))",
                    vec![10., 11., 12.],
                    "GEOMETRYCOLLECTION (POINT ZM (10 2 3 4), LINESTRING (11 0, 12 1))",
                    false,
                ),
            ] {
                let geometry =
                    PyGeometry::with_frame(crate::io::parse_wkt(wkt).unwrap(), Space::default());
                let kwargs = PyDict::new(py);
                kwargs.set_item("x", xs).unwrap();
                let (result, events) = boundary_probe::capture(|| {
                    geometry.with_coordinates(py, &PyTuple::empty(py), Some(&kwargs))
                });
                assert_eq!(
                    result.unwrap().0.shape.shape(),
                    &crate::io::parse_wkt(expected).unwrap()
                );
                assert_eq!(events, [
                    ("shape replacement", attached),
                    ("shape replacement finished", attached),
                ]);
            }
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
    fn scalar_callback_precedes_detached_replacement() {
        initialize_python();
        Python::attach(|py| {
            let geometry = Py::new(
                py,
                PyGeometry::with_frame(
                    crate::io::parse_wkt("LINESTRING (0 0, 1 1)").unwrap(),
                    Space::default(),
                ),
            )
            .unwrap()
            .into_bound(py);
            let callback = PyCFunction::new_closure(py, None, None, |args, _kwargs| {
                boundary_probe::record("callback");
                args.get_item(0)?.call_method0("copy").map(Bound::unbind)
            })
            .unwrap();
            let (result, events) = boundary_probe::capture(|| {
                PyGeometry::map_coordinates(&geometry, py, callback.as_any())
            });
            assert_eq!(
                result.unwrap().0.shape.shape(),
                &crate::io::parse_wkt("LINESTRING (0 0, 1 1)").unwrap()
            );
            assert_eq!(events, [
                ("callback", true),
                ("shape replacement", false),
                ("shape replacement finished", false),
            ]);
        });
    }
}
