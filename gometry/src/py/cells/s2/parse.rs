//! S2 level admission and output-policy-bounded adaptive refinement requests.

use pyo3::types::PyAnyMethods as _;
use pyo3::{Py, PyAny, PyResult, Python};

use crate::grid::s2::cellid::S2Level;
use crate::grid::s2::projection::MAX_LEVEL as S2_MAX_LEVEL;
use crate::py::cells;
use crate::py::cells::Bound;
use crate::py::errors::{GeometryError, integer_parameter_error, parameter_error};
use crate::py_i64_required;

const DEFAULT_TARGET_CELLS: usize = 8;

#[derive(Clone, Copy)]
pub(crate) struct S2LevelBudget {
    pub(super) min_level: u8,
    pub(super) max_level: u8,
    pub(super) level_mod: u8,
    /// Hard emission cap. `None` = unlimited.
    pub(super) max_cells: Option<usize>,
    /// Adaptive refinement target.
    pub(super) target_cells: usize,
}

/// A positive adaptive target retained until the admitted grid/output bound exists.
pub(crate) enum S2TargetCells {
    /// The ordinary adaptive target of eight cells.
    Default,
    /// An integer-index request, not a native capacity or a cell identifier.
    Requested(Py<PyAny>),
}

impl S2TargetCells {
    /// Fixed-level calls accept only the unchanged adaptive default.
    pub(super) fn is_default(&self, py: Python<'_>) -> PyResult<bool> {
        match self {
            Self::Default => Ok(true),
            Self::Requested(integer) => integer.bind(py).eq(DEFAULT_TARGET_CELLS),
        }
    }

    /// Bound by the maximum-level population and the hard output policy first.
    fn bounded(
        self,
        py: Python<'_>,
        max_level: S2Level,
        max_cells: Option<usize>,
    ) -> PyResult<usize> {
        // S2 has six roots and four children per level. Its admitted 0..=30
        // range fits this entire population on the supported 64-bit platforms.
        let population = 6_usize.wrapping_shl(u32::from(max_level.get()).wrapping_mul(2));
        let limit = max_cells.map_or(population, |limit| limit.min(population));
        match self {
            Self::Default => Ok(DEFAULT_TARGET_CELLS.min(limit)),
            Self::Requested(integer) => {
                let integer = integer.bind(py);
                if integer.gt(limit)? {
                    Ok(limit)
                } else {
                    integer.extract()
                }
            },
        }
    }
}

pub(crate) fn parse_s2_level_value(value: i64) -> PyResult<S2Level> {
    u8::try_from(value)
        .ok()
        .and_then(S2Level::try_new)
        .ok_or_else(|| {
            integer_parameter_error(
                format!("S2 level must be between 0 and {S2_MAX_LEVEL}, got {value}"),
                "level",
                value,
            )
        })
}

pub(crate) fn parse_s2_min_level_value(value: i64) -> PyResult<u8> {
    cells::checked_depth(
        value,
        "S2 min_level",
        "min_level",
        0,
        i64::from(S2_MAX_LEVEL),
    )
}

/// An S2 level argument as the validated level type.
pub(crate) fn parse_s2_level_validated(value: &Bound<'_, PyAny>) -> PyResult<S2Level> {
    parse_s2_level_value(py_i64_required("S2 level", value)?)
}

/// An S2 level argument as the plain depth the grid-generic surface uses.
pub(crate) fn parse_s2_level(value: &Bound<'_, PyAny>) -> PyResult<u8> {
    parse_s2_level_validated(value).map(S2Level::get)
}

pub(crate) fn validate_s2_level_mod(level_mod: i64) -> PyResult<u8> {
    if !(1..=3).contains(&level_mod) {
        return Err(integer_parameter_error(
            format!("level_mod must be between 1 and 3, got {level_mod}"),
            "level_mod",
            level_mod,
        ));
    }
    Ok(level_mod as u8)
}
pub(crate) fn parse_s2_fixed_budget(
    level: i64,
    max_cells: Option<usize>,
) -> PyResult<S2LevelBudget> {
    let level = parse_s2_level_value(level)?.get();
    Ok(S2LevelBudget {
        min_level: level,
        max_level: level,
        level_mod: 1,
        max_cells,
        target_cells: DEFAULT_TARGET_CELLS,
    })
}

pub(crate) fn parse_s2_adaptive_budget(
    py: Python<'_>,
    target_cells: S2TargetCells,
    min_level: i64,
    max_level: i64,
    level_mod: i64,
    max_cells: Option<usize>,
) -> PyResult<S2LevelBudget> {
    let min_level = parse_s2_level_value(min_level)?.get();
    let max_level = parse_s2_level_value(max_level)?;
    if min_level > max_level.get() {
        return Err(GeometryError::new_err("min_level must be <= max_level"));
    }
    Ok(S2LevelBudget {
        min_level,
        max_level: max_level.get(),
        level_mod: validate_s2_level_mod(level_mod)?,
        max_cells,
        target_cells: target_cells.bounded(py, max_level, max_cells)?,
    })
}

/// Admit the integer-index protocol without narrowing an adaptive count request.
pub(crate) fn parse_s2_target_cells(value: &Bound<'_, PyAny>) -> PyResult<S2TargetCells> {
    let integer = crate::py_index_object("target_cells", value)?;
    if integer.le(0)? {
        let error = parameter_error("target_cells must be greater than zero", "target_cells");
        drop(error.value(value.py()).setattr("value", &integer));
        return Err(error);
    }
    Ok(S2TargetCells::Requested(integer.unbind()))
}
