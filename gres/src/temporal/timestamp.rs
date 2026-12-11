//! Finite PostgreSQL timestamps. Normalize a zoned input before checking the database's range.
use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyDateAccess as _, PyDateTime, PyDelta, PyDeltaAccess as _, PyDict, PyTimeAccess as _, PyType,
    PyTzInfo, PyTzInfoAccess as _,
};

use super::date::PgDate;
use super::time::{Clock, END_OF_DAY, PgTime, USECS_PER_SECOND};

/// Inclusive and exclusive finite limits from PostgreSQL's datatype/timestamp.h, in epoch microseconds.
const FIRST: i64 = -211_813_488_000_000_000;
const END: i64 = 9_223_371_331_200_000_000;
/// A finite PostgreSQL `timestamp` or `timestamptz` outside or inside Python's `datetime` range.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(frozen, module = "gres", eq, hash)]
pub(crate) struct PgTimestamp {
    micros: i64,
    utc: bool,
}
impl PgTimestamp {
    pub(crate) fn extract(value: &Bound<'_, PyAny>) -> PyResult<Option<Self>> {
        if let Ok(t) = value.cast::<Self>() {
            return Ok(Some(*t.get()));
        }
        value
            .cast::<PyDateTime>()
            .ok()
            .map(Self::from_datetime)
            .transpose()
    }
    fn normalized(day: PgDate, clock: PgTime, offset: Option<i64>) -> PyResult<Self> {
        Self::rotated(day.days(), clock, offset).ok_or_else(|| {
            PyOverflowError::new_err("timestamp is outside the finite PostgreSQL range")
        })
    }
    fn rotated(days: i32, clock: PgTime, offset: Option<i64>) -> Option<Self> {
        // The local date can lie outside the timestamp domain before rotation.
        let us = i128::from(days)
            .wrapping_mul(i128::from(END_OF_DAY))
            .wrapping_add(i128::from(clock.micros()))
            .wrapping_sub(i128::from(offset.unwrap_or(0)));
        let micros = i64::try_from(us)
            .ok()
            .filter(|n| (FIRST..END).contains(n))?;
        Some(Self {
            micros,
            utc: offset.is_some(),
        })
    }
}
#[pymethods]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "PyO3 borrows Python method receivers."
)]
impl PgTimestamp {
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        Ok(format!(
            "PgTimestamp({}, {})",
            Bound::new(py, self.date())?.repr()?,
            Bound::new(py, self.time())?.repr()?
        ))
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str) {
        ("date", "time")
    }
    /// Combine a date and time, normalizing a zoned reading to UTC.
    ///
    /// Args:
    ///     date: Calendar date of the reading.
    ///     time: Clock reading, with or without an offset.
    #[new]
    fn new(date: &PgDate, time: &PgTime) -> PyResult<Self> {
        Self::normalized(
            *date,
            *time,
            time.offset()
                .map(|s| i64::from(s).wrapping_mul(USECS_PER_SECOND)),
        )
    }
    /// Calendar date, in UTC for a zoned timestamp.
    #[getter]
    const fn date(&self) -> PgDate {
        PgDate::from_days(self.micros.div_euclid(END_OF_DAY) as i32).expect("finite timestamp date")
    }
    /// Clock reading, in UTC for a zoned timestamp.
    #[getter]
    fn time(&self) -> PgTime {
        PgTime::from_counts(self.micros.rem_euclid(END_OF_DAY), self.utc.then_some(0))
            .expect("normalized time")
    }
    /// Construct from a `datetime.datetime`. Aware values are normalized to UTC; naive values stay naive.
    #[staticmethod]
    #[pyo3(signature=(value,/))]
    fn from_datetime(value: &Bound<'_, PyDateTime>) -> PyResult<Self> {
        let day = PgDate::civil(value.get_year(), value.get_month(), value.get_day())
            .expect("datetime date");
        let clock = PgTime::checked_components(
            value.get_hour(),
            value.get_minute(),
            value.get_second(),
            value.get_microsecond(),
            None,
        )
        .expect("datetime clock");
        if value.is_exact_instance_of::<PyDateTime>() && value.get_tzinfo().is_none() {
            return Self::normalized(day, clock, None);
        }
        // A subclass can provide an offset even without tzinfo. datetime.utcoffset
        // also accounts for the date and fold of aware values.
        let delta = value.call_method0(pyo3::intern!(value.py(), "utcoffset"))?;
        let offset = if delta.is_none() {
            None
        } else {
            let d = delta.cast::<PyDelta>()?;
            let us = i128::from(d.get_days())
                .wrapping_mul(i128::from(END_OF_DAY))
                .wrapping_add(
                    i128::from(d.get_seconds()).wrapping_mul(i128::from(USECS_PER_SECOND)),
                )
                .wrapping_add(i128::from(d.get_microseconds()));
            if us.unsigned_abs() >= END_OF_DAY as u128 {
                return Err(PyValueError::new_err(
                    "datetime offset must be less than one day",
                ));
            }
            Some(us as i64)
        };
        Self::normalized(day, clock, offset)
    }
    /// Convert to a `datetime.datetime` (UTC-aware when zoned, naive otherwise). Raises `OverflowError` outside years 1-9999.
    #[expect(
        clippy::wrong_self_convention,
        reason = "Public Python conversion method on borrowed receiver."
    )]
    fn to_datetime<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDateTime>> {
        let (y, m, d) = self.date().components();
        if !(1..=9999).contains(&y) {
            return Err(PyOverflowError::new_err(
                "timestamp exceeds datetime.datetime range",
            ));
        }
        let t = self.time();
        let tz = self.utc.then(|| PyTzInfo::utc(py)).transpose()?;
        PyDateTime::new(
            py,
            y,
            m,
            d,
            t.hour(),
            t.minute(),
            t.second(),
            t.microsecond(),
            tz.as_deref(),
        )
    }
    fn __reduce__<'py>(&self, py: Python<'py>) -> (Bound<'py, PyType>, (PgDate, PgTime)) {
        (py.get_type::<Self>(), (self.date(), self.time()))
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let (mut d, mut t) = (self.date(), self.time());
        crate::value_protocol::replace_fields!("PgTimestamp", changes, {
            "date" => d via |v: &Bound<'_, PyAny>| -> PyResult<_> { Ok(*v.cast::<PgDate>()?.get()) },
            "time" => t via |v: &Bound<'_, PyAny>| -> PyResult<_> { Ok(*v.cast::<PgTime>()?.get()) },
        });
        Self::new(&d, &t)
    }
}

/// A validated PostgreSQL timestamp field, including both infinity discriminators.
#[derive(Clone, Copy)]
pub(crate) enum Timestamp {
    Finite(PgTimestamp),
    Negative,
    Positive,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StampKind {
    Naive,
    Utc,
}
impl StampKind {
    pub(crate) const fn sql_name(self) -> &'static str {
        match self {
            Self::Naive => "timestamp",
            Self::Utc => "timestamptz",
        }
    }
    pub(crate) const fn unpack(self, n: i64) -> Result<Timestamp, Failure> {
        match n {
            i64::MIN => Ok(Timestamp::Negative),
            i64::MAX => Ok(Timestamp::Positive),
            FIRST..END => Ok(Timestamp::Finite(PgTimestamp {
                micros: n,
                utc: matches!(self, Self::Utc),
            })),
            _ => Err(Failure::Decoding("invalid PostgreSQL timestamp count")),
        }
    }
    /// Read ISO timestamp text in the session zone, normalizing after decoding the local date.
    pub(crate) fn parse(self, text: &str) -> Result<Timestamp, Failure> {
        let bad = || Failure::Decoding("invalid PostgreSQL ISO timestamp");
        match text {
            "infinity" => return Ok(Timestamp::Positive),
            "-infinity" => return Ok(Timestamp::Negative),
            _ => {},
        }
        let (text, bc) = text
            .strip_suffix(" BC")
            .map_or((text, false), |v| (v, true));
        let (date, time) = text.split_once(' ').ok_or_else(bad)?;
        let days = PgDate::parse_days(date, bc).ok_or_else(bad)?;
        let clock = match self {
            Self::Naive => Clock::Local,
            Self::Utc => Clock::WithOffset,
        }
        .parse(time)?;
        PgTimestamp::rotated(
            days,
            clock,
            clock
                .offset()
                .map(|s| i64::from(s).wrapping_mul(USECS_PER_SECOND)),
        )
        .map(Timestamp::Finite)
        .ok_or_else(bad)
    }
    pub(crate) fn bind(self, v: &Bound<'_, PyAny>) -> PyResult<Timestamp> {
        if let Some(t) = PgTimestamp::extract(v)?
            && t.kind() == self
        {
            return Ok(Timestamp::Finite(t));
        }
        if v.is_instance(super::infinity(v.py())?)? {
            return Ok(if v.getattr("value")?.extract::<i8>()? < 0 {
                Timestamp::Negative
            } else {
                Timestamp::Positive
            });
        }
        Err(Failure::Encoding(match self {
            Self::Naive => "timestamp requires a naive datetime or PgTimestamp",
            Self::Utc => "timestamptz requires a datetime or PgTimestamp with a UTC offset",
        })
        .python(false, false))
    }
}
use std::fmt;

use crate::failure::Failure;
impl PgTimestamp {
    pub(crate) const fn kind(self) -> StampKind {
        if self.utc {
            StampKind::Utc
        } else {
            StampKind::Naive
        }
    }
}
impl Timestamp {
    pub(crate) const fn count(self) -> i64 {
        match self {
            Self::Negative => i64::MIN,
            Self::Positive => i64::MAX,
            Self::Finite(t) => t.micros,
        }
    }
    pub(crate) fn project(self, py: Python<'_>, exact: bool) -> PyResult<Bound<'_, PyAny>> {
        match self {
            Self::Finite(t) if exact => Ok(Bound::new(py, t)?.into_any()),
            Self::Finite(t) => t.to_datetime(py).map(Bound::into_any).map_err(|e| {
                if e.is_instance_of::<PyOverflowError>(py) {
                    Failure::Decoding(
                        "timestamp exceeds the Python range; use Decoding(temporal='exact')",
                    )
                    .python(true, false)
                } else {
                    e
                }
            }),
            Self::Negative | Self::Positive if exact => {
                super::infinity(py)?.getattr(if matches!(self, Self::Negative) {
                    "NEGATIVE"
                } else {
                    "POSITIVE"
                })
            },
            Self::Negative | Self::Positive => Err(Failure::Decoding(
                "infinite timestamp requires Decoding(temporal='exact')",
            )
            .python(true, false)),
        }
    }
}
impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Negative => f.write_str("-infinity"),
            Self::Positive => f.write_str("infinity"),
            Self::Finite(t) => {
                let (y, m, d) = t.date().components();
                let bc = y <= 0;
                let year = if bc { 1_i32.wrapping_sub(y) } else { y };
                write!(
                    f,
                    "{year:04}-{m:02}-{d:02} {}{}",
                    t.time(),
                    if bc { " BC" } else { "" }
                )
            },
        }
    }
}
impl<'py> IntoPyObject<'py> for Timestamp {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        self.project(py, false)
    }
}

const UNIX_TO_PG_US: i64 = super::date::UNIX_TO_PG_DAYS as i64 * END_OF_DAY;
impl Timestamp {
    pub(crate) fn unix_micros(self) -> Result<i64, Failure> {
        match self {
            Self::Finite(t) => t.micros.checked_add(UNIX_TO_PG_US).ok_or(Failure::Decoding(
                "timestamp exceeds Arrow microsecond range; use exact temporal storage",
            )),
            Self::Negative | Self::Positive => Err(Failure::Decoding(
                "infinite timestamp requires exact Arrow temporal storage",
            )),
        }
    }
}
impl StampKind {
    pub(crate) fn decode_unix(self, us: i64) -> Result<Timestamp, Failure> {
        us.checked_sub(UNIX_TO_PG_US)
            .and_then(|n| self.finite(n))
            .ok_or(Failure::Encoding(
                "Arrow timestamp exceeds the finite PostgreSQL range",
            ))
    }
    pub(crate) const fn finite(self, n: i64) -> Option<Timestamp> {
        if n >= FIRST && n < END {
            Some(Timestamp::Finite(PgTimestamp {
                micros: n,
                utc: matches!(self, Self::Utc),
            }))
        } else {
            None
        }
    }
}
