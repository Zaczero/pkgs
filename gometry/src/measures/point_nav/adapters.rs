use std::sync::{Arc, OnceLock};

use super::{GeometryInput, MetricOp, Point, PyErr, PyGeometry, PyResult, Shape, ValidityMask};

/// Acquire one provider snapshot lazily after point admission.
pub(super) fn metric_state(
    state: &OnceLock<Arc<crate::crs::RuntimeState>>,
) -> crate::error::Result<&crate::crs::RuntimeState> {
    Ok(state
        .get_or_try_init(crate::crs::runtime_state_snapshot)?
        .as_ref())
}

pub(super) fn geometry_point(geometry: &PyGeometry) -> Option<Point> {
    let Shape::Point(point) = geometry.shape.shape() else {
        return None;
    };
    Some(*point)
}

pub(super) fn row_zero(err: PyErr) -> PyErr {
    crate::note_array_row(err, 0)
}

/// The point operand of a navigation call; `None` for POINT EMPTY, which
/// every navigation answers (NaN, infinity or POINT EMPTY) instead of raising.
pub(super) fn point_operand(geometry: &PyGeometry, operation: MetricOp) -> PyResult<Option<Point>> {
    Ok(geometry.shape.shape().point_operand(operation.name())?)
}

pub(super) fn input_len(input: GeometryInput<'_>) -> Option<usize> {
    match input {
        GeometryInput::One(_) => None,
        GeometryInput::Many(array) => Some(array.len()),
    }
}

pub(super) fn is_missing(mask: Option<&ValidityMask>, row: usize) -> bool {
    mask.is_some_and(|mask| mask.is_missing(row))
}
