//! The `Geometry` Python method surface (`#[pymethods] impl PyGeometry`).
//!
//! Extracted from the crate root as one block (PyO3 allows a single
//! `#[pymethods]` impl per type). Reaches the crate-root geometry model,
//! helpers, and sibling types via `use super::*`; the methods auto-register
//! with the `PyGeometry` class wherever the impl is compiled.
//! Unary method dedup lives in `crate::py::methods` (constructive,
//! transform, linref, ordinate, io serialization).

use pyo3::prelude::*;
use pyo3::types::{PyAny, PyDict, PyTuple};

use crate::py::errors::{CRSError, InvalidGeometryError};

mod model;
pub(crate) use model::{
    PyCircularString, PyCompoundCurve, PyCurvePolygon, PyGeometry, PyGeometryCollection,
    PyGeometryParts, PyGeometryPartsIter, PyLineString, PyMultiCurve, PyMultiLineString,
    PyMultiPoint, PyMultiPolygon, PyMultiSurface, PyPoint, PyPolygon, PyPolyhedralSurface, PyTin,
    PyTriangle, Typed,
};

mod methods_core;
mod methods_frame;
pub(crate) use methods_frame::parse_shape_transform_controls;
mod methods_io;
mod ops;
