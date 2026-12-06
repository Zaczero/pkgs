//! Temporal wire values and explicit projection into Python or full PostgreSQL ranges.
pub(crate) mod date;
pub(crate) mod interval;
pub(crate) mod time;
pub(crate) mod timestamp;
use date::PgDate;
use pyo3::IntoPyObjectExt as _;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDate, PyDateTime, PyType};

use crate::failure::Failure;

/// The two reserved SQL values are separate from all finite dates and SQL NULL.
#[derive(Clone, Copy)]
pub(crate) enum Date {
    Finite(PgDate),
    Negative,
    Positive,
}
impl Date {
    pub(crate) fn unpack(n: i32) -> Result<Self, Failure> {
        match n {
            i32::MIN => Ok(Self::Negative),
            i32::MAX => Ok(Self::Positive),
            _ => PgDate::from_days(n)
                .map(Self::Finite)
                .ok_or(Failure::Decoding("invalid PostgreSQL date count")),
        }
    }
    pub(crate) const fn arrow(self) -> Result<i32, Failure> {
        if let Self::Finite(d) = self {
            Ok(d.days().wrapping_add(date::UNIX_TO_PG_DAYS))
        } else {
            Err(Failure::Decoding(
                "Arrow date32 cannot represent date infinity",
            ))
        }
    }
    pub(crate) fn from_arrow(days: i32) -> Result<i32, Failure> {
        days.checked_sub(date::UNIX_TO_PG_DAYS)
            .and_then(PgDate::from_days)
            .map(PgDate::days)
            .ok_or(Failure::Encoding(
                "Arrow date32 exceeds the PostgreSQL date range",
            ))
    }
    pub(crate) const fn days(self) -> i32 {
        match self {
            Self::Negative => i32::MIN,
            Self::Positive => i32::MAX,
            Self::Finite(d) => d.days(),
        }
    }
    pub(crate) fn parse(s: &str) -> Result<Self, Failure> {
        match s {
            "infinity" => Ok(Self::Positive),
            "-infinity" => Ok(Self::Negative),
            _ => PgDate::parse(s)
                .map(Self::Finite)
                .ok_or(Failure::Decoding("invalid PostgreSQL ISO date")),
        }
    }
    pub(crate) fn extract(v: &Bound<'_, PyAny>, allow_infinity: bool) -> PyResult<Option<Self>> {
        if let Ok(d) = v.cast::<PgDate>() {
            return Ok(Some(Self::Finite(*d.get())));
        }
        if let Ok(d) = v.cast::<PyDate>()
            && !v.is_instance_of::<PyDateTime>()
        {
            return PgDate::from_date(d).map(|d| Some(Self::Finite(d)));
        }
        if allow_infinity && v.is_instance(infinity(v.py())?)? {
            return Ok(Some(if v.getattr("value")?.extract::<i8>()? < 0 {
                Self::Negative
            } else {
                Self::Positive
            }));
        }
        Ok(None)
    }
    pub(crate) fn project(self, py: Python<'_>, exact: bool) -> PyResult<Bound<'_, PyAny>> {
        match self {
            Self::Finite(d) if exact => d.into_bound_py_any(py),
            Self::Finite(d) => d.to_date(py).map(Bound::into_any).map_err(|_| {
                Failure::Decoding("date exceeds the Python range; use Decoding(temporal='exact')")
                    .python(true, false)
            }),
            Self::Negative | Self::Positive if exact => {
                infinity(py)?.getattr(if matches!(self, Self::Negative) {
                    "NEGATIVE"
                } else {
                    "POSITIVE"
                })
            },
            Self::Negative | Self::Positive => Err(Failure::Decoding(
                "infinite date requires Decoding(temporal='exact')",
            )
            .python(true, false)),
        }
    }
}
pub(crate) fn infinity(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static TYPE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    TYPE.import(py, "gres._temporal", "Infinity")
}
impl std::fmt::Display for Date {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Negative => f.write_str("-infinity"),
            Self::Positive => f.write_str("infinity"),
            Self::Finite(d) => d.fmt(f),
        }
    }
}
impl<'py> IntoPyObject<'py> for Date {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.project(py, false)
    }
}
