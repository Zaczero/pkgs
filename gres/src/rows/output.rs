//! Python classes produced by native row codecs before any caller-task conversion.
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateTime, PyDict, PyFloat, PyInt, PyString, PyTime, PyTuple, PyType,
};

use super::Codec;
use crate::pgvector::{HalfVector, Precision, SparseVector, Vector};
use crate::temporal::date::PgDate;
use crate::temporal::interval::Interval;
use crate::temporal::time::PgTime;
use crate::temporal::timestamp::PgTimestamp;

impl Codec {
    pub(crate) fn python_classes(
        self,
        py: Python<'_>,
        exact: bool,
    ) -> PyResult<Vec<Bound<'_, PyType>>> {
        let ty = match self {
            Self::Bool => py.get_type::<PyBool>(),
            Self::Integer(_) => py.get_type::<PyInt>(),
            Self::Float4 | Self::Float8 => py.get_type::<PyFloat>(),
            Self::Numeric => py.import("decimal")?.getattr("Decimal")?.cast_into()?,
            Self::Text | Self::Xml | Self::Search(_) | Self::Json(_) => py.get_type::<PyString>(),
            Self::Array(_) | Self::Bytea | Self::Mac(_) => py.get_type::<PyBytes>(),
            Self::Uuid => py.import("uuid")?.getattr("UUID")?.cast_into()?,
            Self::Time(_) if exact => py.get_type::<PgTime>(),
            Self::Time(_) => py.get_type::<PyTime>(),
            Self::Timestamp(_) if exact => py.get_type::<PgTimestamp>(),
            Self::Timestamp(_) => py.get_type::<PyDateTime>(),
            Self::Date if exact => py.get_type::<PgDate>(),
            Self::Date => py.get_type::<PyDate>(),
            Self::Interval => py.get_type::<Interval>(),
            Self::Bits => py.get_type::<super::BitString>(),
            Self::Tid | Self::Vector(_) | Self::BoundingBox(_) => py.get_type::<PyTuple>(),
            Self::Geometry(kind) => kind.python_class(py),
            Self::Hstore => py.get_type::<PyDict>(),
            Self::Dense(Precision::Single) => py.get_type::<Vector>(),
            Self::Dense(Precision::Half) => py.get_type::<HalfVector>(),
            Self::Sparse => py.get_type::<SparseVector>(),
            Self::Network(kind) => return kind.python_classes(py),
        };
        let mut classes = vec![ty];
        if exact && matches!(self, Self::Date | Self::Timestamp(_) | Self::Interval) {
            classes.push(crate::temporal::infinity(py)?.clone());
        }
        Ok(classes)
    }
}
