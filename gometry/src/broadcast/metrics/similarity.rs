//! Similarity metric parameter broadcasts and scalar CRS-aware thresholds.

use pyo3::types::{PyAny, PyAnyMethods as _};

use crate::array::ArrayRow;
use crate::broadcast::metrics;
use crate::broadcast::metrics::pair::metric_hausdorff;
use crate::broadcast::metrics::{
    Arc, Bound, CollectRows as _, DistanceUnit, F64Param, GeometryInput, Py, PyGeometryArray,
    PyResult, Python, Shape, Space, crs, float64_array, rows_err,
    same_storage_similarity_metric_zeros,
};
use crate::dispatch::{MetricOp, MetricRowContext};
use crate::geometry::space::ReinterpretationAdmission;
use crate::geometry::storage::{GeometryArrayStorage, LineRows, PackedStorage, ValidityMask};
use crate::geometry::{FrechetDpScratch, PackedLineColumnView, PreparedPlan, storage};
use crate::py::errors;
use crate::py::errors::GeometryError;

#[derive(Clone, Debug)]
pub(crate) enum SimilarityOp {
    Hausdorff { max_error: Option<f64> },
    Frechet { densify: SimilarityDensify },
}

#[derive(Clone, Debug)]
pub(crate) enum SimilarityDensify {
    None,
    Scalar(f64),
    PerElement(Box<[f64]>),
}

impl SimilarityDensify {
    fn at(&self, row: usize) -> Option<f64> {
        match self {
            Self::None => None,
            Self::Scalar(fraction) => Some(*fraction),
            Self::PerElement(fractions) => Some(
                *fractions
                    .get(row)
                    .expect("densify values match the admitted array rows"),
            ),
        }
    }
}

impl SimilarityOp {
    pub(crate) fn hausdorff(value: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        Ok(Self::Hausdorff {
            max_error: parse_max_error(value)?,
        })
    }

    pub(crate) fn frechet_with_densify(
        value: Option<&Bound<'_, PyAny>>,
        len: usize,
    ) -> PyResult<Self> {
        let densify = parse_densify(value, len)?;
        Ok(Self::Frechet { densify })
    }

    pub(crate) const fn metric_op(&self) -> MetricOp {
        match self {
            Self::Hausdorff { .. } => MetricOp::HausdorffDistance,
            Self::Frechet { .. } => MetricOp::FrechetDistance,
        }
    }

    pub(crate) const fn is_undensified(&self) -> bool {
        match self {
            Self::Hausdorff { .. } => true,
            Self::Frechet { densify } => matches!(densify, SimilarityDensify::None),
        }
    }

    pub(crate) const fn is_per_element(&self) -> bool {
        match self {
            Self::Hausdorff { .. } => false,
            Self::Frechet { densify } => {
                matches!(densify, SimilarityDensify::PerElement(_))
            },
        }
    }

    pub(crate) fn eval_shapes_at(
        &self,
        model: &crs::MetricModel,
        domain: crate::geometry::TopologyDomain,
        left: &Shape,
        right: &Shape,
        row: usize,
        scratch: &mut FrechetDpScratch,
    ) -> crate::error::Result<f64> {
        self.eval_rows_at(model, domain, left.into(), right.into(), row, scratch)
    }

    pub(crate) fn eval_rows_at(
        &self,
        model: &crs::MetricModel,
        domain: crate::geometry::TopologyDomain,
        left: storage::ShapeRow<'_>,
        right: storage::ShapeRow<'_>,
        row: usize,
        scratch: &mut FrechetDpScratch,
    ) -> crate::error::Result<f64> {
        if let crs::MetricModel::Planar { to_metre } = model {
            match self {
                Self::Hausdorff { max_error } => {
                    if left.is_empty() || right.is_empty() {
                        return Ok(f64::INFINITY);
                    }
                    return crate::geometry::hausdorff_distance(
                        left,
                        right,
                        *max_error,
                        to_metre.get(),
                    );
                },
                Self::Frechet { densify } if densify.at(row).is_none() => {
                    if left.is_empty() || right.is_empty() {
                        return Ok(f64::INFINITY);
                    }
                    if let (Some(left), Some(right)) = (left.line_coords(), right.line_coords()) {
                        return Ok(crate::geometry::discrete_frechet_distance_with_scratch(
                            &left,
                            &right,
                            scratch,
                            to_metre.get(),
                        ));
                    }
                },
                Self::Frechet { .. } => {},
            }
        }
        left.try_with_shape(|left| {
            right.try_with_shape(|right| match self {
                Self::Hausdorff { max_error } => {
                    metric_hausdorff(model, domain, left, right, *max_error)
                },
                Self::Frechet { densify } => metrics::metric_frechet_densified_with_scratch(
                    model,
                    domain,
                    left,
                    right,
                    densify.at(row),
                    scratch,
                ),
            })
        })
    }

    /// Evaluate a prepared scalar or logical array row with its own parameters.
    pub(crate) fn eval_prepared(
        &self,
        left: &PreparedPlan,
        right: &PreparedPlan,
        context: &MetricRowContext<'_>,
    ) -> crate::error::Result<f64> {
        let model = context.metric.require_model(self.metric_op())?;
        let mut scratch = FrechetDpScratch::default();
        self.eval_shapes_at(
            model,
            context.domain,
            left.shape(),
            right.shape(),
            context.lane.row(),
            &mut scratch,
        )
    }

    pub(crate) fn try_same_storage_identity(
        &self,
        model: &crs::MetricModel,
        domain: crate::geometry::TopologyDomain,
        storage: &GeometryArrayStorage,
        missing: Option<&ValidityMask>,
    ) -> crate::error::Result<Option<Vec<f64>>> {
        if !matches!(self, Self::Hausdorff { .. }) {
            return Ok(None);
        }
        let identity = match storage {
            GeometryArrayStorage::Packed(PackedStorage::Lines { row_map, .. }) => {
                row_map.is_identity()
            },
            GeometryArrayStorage::Packed(
                PackedStorage::Points { .. } | PackedStorage::Polygons { .. },
            )
            | GeometryArrayStorage::Mixed(_) => true,
        };
        if !identity {
            return Ok(None);
        }
        let mut has_areal_support = false;
        let mut has_nonempty = false;
        for (row_index, row) in storage.iter_rows().enumerate() {
            if missing.is_some_and(|mask| mask.is_missing(row_index)) {
                continue;
            }
            has_nonempty |= !row.is_empty();
            let areal = row.try_with_shape(|shape| -> crate::error::Result<bool> {
                if let crs::MetricModel::Geodesic { frame, .. } = model {
                    crs::ensure_geographic_domain_in_frame(*frame, shape)?;
                }
                if let crate::geometry::TopologyDomain::Spherical(frame) = domain {
                    ReinterpretationAdmission::Spherical(frame).row(shape.into())?;
                }
                Ok(shape.has_area_parts())
            })?;
            has_areal_support |= areal;
        }
        if has_areal_support {
            return Ok(None);
        }
        if has_nonempty && matches!(model, crs::MetricModel::Geodesic { .. }) {
            crs::GeodesicMetric::from_model(model)?.ensure_measuring_surface()?;
        }
        Ok(Some(same_storage_similarity_metric_zeros(storage)))
    }

    pub(crate) fn has_empty_line(&self, left: &LineRows<'_>, right: &LineRows<'_>) -> bool {
        matches!(self, Self::Frechet { .. })
            && (0..left.len())
                .any(|row| left.row_xy(row).0.is_empty() || right.row_xy(row).0.is_empty())
    }

    pub(crate) fn packed_batch(
        &self,
        left: PackedLineColumnView<'_>,
        right: PackedLineColumnView<'_>,
        len: usize,
        scale: f64,
    ) -> crate::error::Result<Vec<f64>> {
        let mut values = vec![0.0; len];
        match self {
            Self::Hausdorff { max_error } => {
                crate::geometry::hausdorff_distance_line_columns_batch(
                    left,
                    right,
                    &mut values,
                    *max_error,
                    scale,
                )?;
            },
            Self::Frechet { .. } => {
                crate::geometry::frechet_distance_line_columns_batch(
                    left,
                    right,
                    &mut values,
                    scale,
                );
            },
        }
        Ok(values)
    }

    pub(crate) fn packed_value(
        &self,
        left_xs: &[f64],
        left_ys: &[f64],
        right_xs: &[f64],
        right_ys: &[f64],
        scale: f64,
    ) -> crate::error::Result<f64> {
        match self {
            Self::Hausdorff { max_error } => crate::geometry::hausdorff_distance_line_columns(
                left_xs, left_ys, right_xs, right_ys, *max_error, scale,
            ),
            Self::Frechet { .. } => Ok(crate::geometry::frechet_distance_line_columns(
                left_xs, left_ys, right_xs, right_ys, scale,
            )),
        }
    }
}

fn parse_max_error(value: Option<&Bound<'_, PyAny>>) -> PyResult<Option<f64>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    let Some(value) = crate::f64_scalar_named("max_error", value)? else {
        return Err(errors::parameter_error(
            "max_error must be a scalar nonnegative finite float",
            "max_error",
        ));
    };
    if !(value.is_finite() && value >= 0.0) {
        return Err(errors::float_parameter_error(
            format!("max_error must be a nonnegative finite scalar, got {value}"),
            "max_error",
            value,
        ));
    }
    Ok(Some(value))
}

fn parse_densify(value: Option<&Bound<'_, PyAny>>, len: usize) -> PyResult<SimilarityDensify> {
    let Some(value) = value else {
        return Ok(SimilarityDensify::None);
    };
    if value.is_none() {
        return Ok(SimilarityDensify::None);
    }
    let param = F64Param::parse(value, "densify", len)?;
    param.try_validate(|fraction| validate_densify(Some(fraction)).map(|_| ()))?;
    Ok(match param {
        F64Param::Scalar(fraction) => SimilarityDensify::Scalar(fraction),
        F64Param::PerElement(fractions) => SimilarityDensify::PerElement(fractions),
    })
}

fn validate_densify(densify: Option<f64>) -> PyResult<Option<f64>> {
    if let Some(fraction) = densify
        && !(fraction.is_finite() && fraction > 0.0 && fraction <= 1.0)
    {
        return Err(GeometryError::new_err(format!(
            "densify must be in (0, 1], got {fraction}"
        )));
    }
    Ok(densify)
}

/// Per-element ``densify=`` lane for array Fréchet.
pub(crate) fn array_crs_frechet_metric_per_densify(
    py: Python<'_>,
    array: &PyGeometryArray,
    other: GeometryInput<'_>,
    frame: &Space,
    operation: SimilarityOp,
    unit: Option<DistanceUnit>,
    selection: crs::MetricSelection,
) -> PyResult<Py<PyAny>> {
    let domain = crate::geometry::topology_domain(frame)?;
    match other {
        GeometryInput::One(right) => {
            let model = crate::broadcast::resolve_selected_metric_at(
                frame,
                selection,
                unit,
                operation.metric_op(),
                None,
            )?;
            let right = Arc::clone(&right.shape);
            float64_array(
                py,
                py.detach(move || {
                    let mut scratch = FrechetDpScratch::default();
                    array
                        .row_operation()
                        .rows_with_missing(|| f64::NAN)
                        .map(|left| match left {
                            ArrayRow::Missing { value, .. } => Ok(value),
                            ArrayRow::Present(left) => {
                                let logical = left.logical();
                                operation.eval_rows_at(
                                    &model,
                                    domain,
                                    left.row(),
                                    right.shape().into(),
                                    logical,
                                    &mut scratch,
                                )
                            },
                        })
                        .collect_rows()
                })
                .map_err(rows_err)?,
            )
        },
        GeometryInput::Many(right) => {
            let model = crate::broadcast::resolve_selected_metric_at(
                frame,
                selection,
                unit,
                operation.metric_op(),
                None,
            )?;
            let left = array.clone();
            let right = right.clone();
            float64_array(
                py,
                py.detach(move || {
                    let mut scratch = FrechetDpScratch::default();
                    left.row_operation()
                        .rows_with_missing(|| f64::NAN)
                        .zip(right.row_operation().rows_with_missing(|| f64::NAN))
                        .map(|(left, right)| match (left, right) {
                            (ArrayRow::Present(left), ArrayRow::Present(right)) => {
                                let logical = left.logical();
                                operation.eval_rows_at(
                                    &model,
                                    domain,
                                    left.row(),
                                    right.row(),
                                    logical,
                                    &mut scratch,
                                )
                            },
                            _ => Ok(f64::NAN),
                        })
                        .collect_rows()
                })
                .map_err(rows_err)?,
            )
        },
    }
}
