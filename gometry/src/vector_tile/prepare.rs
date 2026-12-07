//! Source selection, coordinate conversion and tile-local grid preparation for vector tiles.
//! The caller admits each prepared XY shape against its own wire representation.
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::source::source_row_offset;
use crate::array::{ArrayRow, StreamingShapes};
use crate::geometry::space::GeometryModel;
use crate::geometry::storage::packed_columns::PackedColumns;
use crate::py::crs::drain_accuracy_warning;
use crate::py::errors::GeometryError;
use crate::py::space::PySpace;
use crate::{PyGeometryArray, Space};

#[pyclass(
    frozen,
    immutable_type,
    name = "_MVTOriginalSource",
    module = "gometry._lib"
)]
struct MVTOriginalSource {
    source: super::source::SourceSnapshot,
}

#[pymethods]
impl MVTOriginalSource {
    #[new]
    #[pyo3(signature = (geometries, target, row_offset=0))]
    fn new(
        py: Python<'_>,
        geometries: &Bound<'_, PyGeometryArray>,
        target: &PySpace,
        row_offset: usize,
    ) -> PyResult<Self> {
        let geometries = geometries.get();
        let rows = geometries.row_owner();
        let frame = &geometries.frame;
        let target = target.value.clone();
        let source =
            py.detach(move || super::source::SourceSnapshot::new(rows, frame, target, row_offset))?;
        if let Some(execution) = source.execution() {
            drain_accuracy_warning(py, &execution)?;
        }
        Ok(Self { source })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts the Python region sequence into an owned Vec"
    )]
    fn candidates(
        &self,
        py: Python<'_>,
        regions: Vec<[f64; 4]>,
        periodic: bool,
    ) -> PyResult<Vec<usize>> {
        validate_source_query(self.source.target(), &regions, periodic)?;
        py.detach(|| self.source.candidates(&regions, periodic))
    }
}

#[pyclass(
    frozen,
    immutable_type,
    name = "_MVTCoverageSource",
    module = "gometry._lib"
)]
struct MVTCoverageSource {
    source: super::source::CoverageSnapshot,
}

#[pymethods]
impl MVTCoverageSource {
    #[new]
    fn new(
        py: Python<'_>,
        geometries: Vec<Py<PyGeometryArray>>,
        target: &PySpace,
    ) -> PyResult<Self> {
        let batches = geometries
            .into_iter()
            .map(|geometries| {
                let geometries = geometries.get();
                (geometries.row_owner().clone(), geometries.frame.clone())
            })
            .collect();
        let target = target.value.clone();
        let run = py.detach(move || super::source::CoverageSnapshot::new(batches, target));
        let source = run.result?;
        for execution in &run.executions {
            drain_accuracy_warning(py, execution)?;
        }
        Ok(Self { source })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "PyO3 extracts the Python region sequence into an owned Vec"
    )]
    fn candidates(
        &self,
        py: Python<'_>,
        regions: Vec<[f64; 4]>,
        periodic: bool,
    ) -> PyResult<Vec<usize>> {
        validate_source_query(self.source.target(), &regions, periodic)?;
        Ok(py.detach(|| self.source.candidates(&regions, periodic))?)
    }
}

/// Admit the query interpretation shared by independent and joint source indexes.
fn validate_source_query(target: &Space, regions: &[[f64; 4]], periodic: bool) -> PyResult<()> {
    if periodic && target.epoch().is_some() {
        return Err(GeometryError::new_err("source index has no periodic frame"));
    }
    if regions.iter().any(|[minx, miny, maxx, maxy]| {
        !minx.is_finite()
            || !miny.is_finite()
            || !maxx.is_finite()
            || !maxy.is_finite()
            || minx > maxx
            || miny > maxy
    }) {
        return Err(GeometryError::new_err("invalid source query bounds"));
    }
    Ok(())
}

/// Independent rows and original-global coverage retain different source owners.
enum TileSources {
    Direct(Py<PyGeometryArray>, Space),
    Independent(Vec<Py<MVTOriginalSource>>),
    Coverage(Py<MVTCoverageSource>),
}

#[expect(
    clippy::too_many_arguments,
    reason = "the two codecs share a tile preparation operation including its geometry admission policy"
)]
pub(crate) fn prepare_xy_grid(
    py: Python<'_>,
    sources: &Bound<'_, PyAny>,
    bounds: Option<(f64, f64, f64, f64)>,
    tile: Option<(u32, u32, u32)>,
    extent: u32,
    buffer: &Bound<'_, PyBytes>,
    clip: bool,
    raise_on_collapse: bool,
    tolerance: f64,
    douglas_peucker: bool,
    row_offset: usize,
    target: Option<&PySpace>,
    admit: impl Fn(usize, &crate::geometry::Shape) -> PyResult<bool> + pyo3::marker::Ungil,
) -> PyResult<(Py<PyGeometryArray>, Vec<usize>)> {
    let sources = if let Some(target) = target {
        TileSources::Direct(sources.extract()?, target.value.clone())
    } else if sources.is_instance_of::<MVTCoverageSource>() {
        TileSources::Coverage(sources.extract()?)
    } else {
        TileSources::Independent(sources.extract()?)
    };
    let coverage = matches!(&sources, TileSources::Coverage(_));
    let grid = grid(bounds, tile, extent)?;
    let buffer = crate::geometry::buffer_from_bytes(buffer.as_bytes())?;
    let (prepared, selected) = py.detach(|| {
        let mut output = StreamingShapes::with_capacity(0, 0);
        let mut selected = Vec::new();
        let mut publish = |logical: usize, shape, collapsed| -> PyResult<()> {
            if collapsed && raise_on_collapse {
                return Err(GeometryError::new_err(format!(
                    "feature {logical} collapsed on the tile grid"
                )));
            }
            if let Some(shape) = shape {
                let shape = if tolerance == 0.0 || coverage {
                    shape
                } else {
                    grid.simplify_shape(
                        shape,
                        &buffer,
                        clip,
                        tolerance,
                        if douglas_peucker {
                            crate::geometry::SimplifyMethod::Dp
                        } else {
                            crate::geometry::SimplifyMethod::Vw
                        },
                    )?
                };
                if admit(logical, &shape)? {
                    output.try_push(shape)?;
                    selected.push(logical.wrapping_sub(row_offset));
                }
            }
            Ok(())
        };
        let prepare_image = |logical, image: crate::geometry::TileShapeImage<'_>| {
            let (shape, collapsed) =
                image
                    .prepare(&buffer, clip, raise_on_collapse)
                    .map_err(|error| crate::error::BatchError::Row {
                        row: logical,
                        error,
                    })?;
            Ok::<_, PyErr>((shape, collapsed))
        };
        match &sources {
            TileSources::Direct(geometries, target) => {
                let geometries = geometries.get();
                let rows = geometries.row_owner();
                let end = source_row_offset(row_offset, rows.len())?;
                let fast = if tile.is_some()
                    && let Some(PackedColumns::Points(points)) = rows.packed_columns()
                {
                    let transform = crate::geometry::SpaceShapeTransform::new(
                        &geometries.frame,
                        target.clone(),
                        crate::crs::TransformOptions::default(),
                        None,
                        false,
                    )
                    .map_err(crate::error::BatchError::Batch)?;
                    if transform.has_mercator_window() {
                        let source_windows;
                        let wrapped;
                        let windows = if clip {
                            let geographic = geometries.frame.model() != GeometryModel::Planar;
                            let regions = super::source::projection_regions(&grid, &buffer, true)?;
                            let raw = super::source::raw_mercator_windows(&transform, &regions);
                            wrapped = if geographic {
                                Vec::new()
                            } else {
                                super::source::wrapped_mercator_overhangs(&raw)?
                            };
                            source_windows = super::source::merge_mercator_windows(raw, geographic);
                            Some((source_windows.as_slice(), wrapped.as_slice()))
                        } else {
                            None
                        };
                        transform.visit_raw_tile_points(
                            points,
                            &grid,
                            &buffer,
                            windows,
                            row_offset,
                            |logical, shape| publish(logical, Some(shape), false),
                        )?
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !fast {
                    let source = super::source::SourceSnapshot::new(
                        rows,
                        &geometries.frame,
                        target.clone(),
                        row_offset,
                    )?;
                    if let Some(execution) = source.execution() {
                        Python::attach(|py| drain_accuracy_warning(py, &execution))?;
                    }
                    source.visit_projected(
                        row_offset..end,
                        &grid,
                        &buffer,
                        tile.is_some(),
                        clip,
                        |logical, image| {
                            let (shape, collapsed) = prepare_image(logical, image)?;
                            publish(logical, shape, collapsed)
                        },
                    )?;
                }
            },
            TileSources::Coverage(source) => {
                let source = &source.get().source;
                source_row_offset(row_offset, source.len())?;
                let requested = if clip {
                    crate::geometry::RequestedImage::Bounded(
                        super::source::projection_regions(&grid, &buffer, tile.is_some())?
                            .into_boxed_slice(),
                    )
                } else {
                    crate::geometry::RequestedImage::Whole
                };
                let run = source.prepare(&grid, &requested, &buffer, clip, raise_on_collapse);
                // Coordinate and held-guard failures return directly. Completed
                // execution warnings precede simplification or output failures,
                // as on the independent source path.
                let mut prepared = run.result?;
                Python::attach(|py| {
                    for execution in &run.executions {
                        drain_accuracy_warning(py, execution)?;
                    }
                    Ok::<_, PyErr>(())
                })?;
                if tolerance != 0.0 {
                    let surviving: Vec<_> = prepared
                        .iter()
                        .filter_map(|(shape, _)| shape.clone())
                        .collect();
                    if !surviving.is_empty() {
                        let simplified = grid.simplify_coverage(
                            &surviving,
                            &buffer,
                            clip,
                            tolerance,
                            if douglas_peucker {
                                crate::geometry::SimplifyMethod::Dp
                            } else {
                                crate::geometry::SimplifyMethod::Vw
                            },
                        )?;
                        let mut simplified = simplified.into_iter();
                        for (shape, _) in &mut prepared {
                            if shape.is_some() {
                                *shape = Some(
                                    simplified
                                        .next()
                                        .expect("each surviving coverage row is simplified"),
                                );
                            }
                        }
                    }
                }
                for (logical, (shape, collapsed)) in prepared.into_iter().enumerate() {
                    publish(row_offset.wrapping_add(logical), shape, collapsed)?;
                }
            },
            TileSources::Independent(sources) => {
                let mut offset = row_offset;
                for source in sources {
                    let source = &source.get().source;
                    let end = source_row_offset(offset, source.len())?;
                    source.visit_projected(
                        offset..end,
                        &grid,
                        &buffer,
                        tile.is_some(),
                        clip,
                        |logical, image| {
                            let (shape, collapsed) = prepare_image(logical, image)?;
                            publish(logical, shape, collapsed)
                        },
                    )?;
                    offset = end;
                }
            },
        }
        Ok::<_, PyErr>((output.finish(Space::default())?, selected))
    })?;
    Ok((Py::new(py, prepared)?, selected))
}

fn grid(
    bounds: Option<(f64, f64, f64, f64)>,
    tile: Option<(u32, u32, u32)>,
    extent: u32,
) -> PyResult<crate::geometry::TileGrid> {
    Ok(match (bounds, tile) {
        (Some(bounds), None) => {
            crate::geometry::TileGrid::custom(bounds.into(), i64::from(extent))?
        },
        (None, Some((zoom, column, row))) => {
            crate::geometry::TileGrid::xyz(zoom, column, row, i64::from(extent))?
        },
        _ => return Err(PyTypeError::new_err("choose exactly one tile or frame")),
    })
}

#[pyfunction(name = "_tile_locate_grid")]
fn locate_grid(
    py: Python<'_>,
    geometries: &Bound<'_, PyGeometryArray>,
    bounds: Option<(f64, f64, f64, f64)>,
    tile: Option<(u32, u32, u32)>,
    extent: u32,
) -> PyResult<Py<PyGeometryArray>> {
    let grid = grid(bounds, tile, extent)?;
    let geometries = geometries.get();
    let output = py.detach(|| {
        let mut output = StreamingShapes::with_capacity(0, geometries.len());
        for row in geometries.row_operation().rows_with_missing(|| ()) {
            match row {
                ArrayRow::Missing { .. } => output.try_push_missing()?,
                ArrayRow::Present(row) => {
                    crate::check_detached_python_signals(row.logical())?;
                    output.try_push(row.row().try_with_shape(|shape| grid.locate_shape(shape))?)?;
                },
            }
        }
        output.finish(Space::default()).map_err(PyErr::from)
    })?;
    Py::new(py, output)
}

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<MVTOriginalSource>()?;
    module.add_class::<MVTCoverageSource>()?;
    module.add_function(wrap_pyfunction!(locate_grid, module)?)?;
    Ok(())
}
