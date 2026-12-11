//! Proleptic Gregorian dates over PostgreSQL's entire finite domain. Astronomical year zero is 1 BC.
use std::fmt;

use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDate, PyDateAccess as _, PyDateTime, PyDict, PyType};

/// Julian day numbers fixed by PostgreSQL's datatype/timestamp.h; the upper bound is exclusive.
const PG_EPOCH: i32 = 2_451_545;
const END_JULIAN: i32 = 2_147_483_494;
const DAYS_PER_ERA: i64 = 146_097;
const MARCH_2000: i64 = 60;
pub(crate) const UNIX_TO_PG_DAYS: i32 = PG_EPOCH - 2_440_588;

/// A finite PostgreSQL date, independent of Python's year limits.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(frozen, module = "gres", eq, hash)]
pub(crate) struct PgDate(i32);
impl PgDate {
    pub(crate) const fn days(self) -> i32 {
        self.0
    }
    pub(crate) const fn from_days(days: i32) -> Option<Self> {
        if days >= -PG_EPOCH && days < END_JULIAN - PG_EPOCH {
            Some(Self(days))
        } else {
            None
        }
    }
    /// Count complete 400-year eras with March as the first month, so leap day ends the year.
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "The input year is i32 and is widened before multiplication by at most 366; the month and day are validated."
    )]
    fn civil_days(year: i32, month: u8, day: u8) -> Option<i32> {
        if !(1..=12).contains(&month) {
            return None;
        }
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let limit = match month {
            2 => {
                if leap {
                    29
                } else {
                    28
                }
            },
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        if day == 0 || day > limit {
            return None;
        }
        let year = i64::from(year) - i64::from(month <= 2);
        let m = (i64::from(month) + 9) % 12;
        let y = year.rem_euclid(400);
        let ordinal = (year.div_euclid(400) - 5) * DAYS_PER_ERA + y * 365 + y / 4 - y / 100
            + (153 * m + 2) / 5
            + i64::from(day)
            - 1
            + MARCH_2000;
        ordinal.try_into().ok()
    }
    pub(super) fn civil(year: i32, month: u8, day: u8) -> Option<Self> {
        Self::from_days(Self::civil_days(year, month, day)?)
    }
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "A finite i32 date is widened to i64; within an era d is 0..146097, and the resulting year is in the PostgreSQL finite domain."
    )]
    pub(super) fn components(self) -> (i32, u8, u8) {
        let days = i64::from(self.0) - MARCH_2000;
        let era = days.div_euclid(DAYS_PER_ERA) + 5;
        let d = days.rem_euclid(DAYS_PER_ERA);
        let y = (d - d / 1_460 + d / 36_524 - d / 146_096) / 365;
        let ordinal = d - (365 * y + y / 4 - y / 100);
        let m = (5 * ordinal + 2) / 153;
        let day = ordinal - (153 * m + 2) / 5 + 1;
        let month = (m + 2) % 12 + 1;
        (
            (400 * era + y + i64::from(month <= 2)) as i32,
            month as u8,
            day as u8,
        )
    }
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (text, bc) = text
            .strip_suffix(" BC")
            .map_or((text, false), |t| (t, true));
        Self::from_days(Self::parse_days(text, bc)?)
    }
    /// A zone-rendered timestamp may locally precede the first SQL date by one day.
    pub(super) fn parse_days(text: &str, bc: bool) -> Option<i32> {
        let mut parts = text.split('-');
        let year = parts.next()?.parse::<i32>().ok()?;
        if year < 1 {
            return None;
        }
        let result = Self::civil_days(
            if bc { 1_i32.wrapping_sub(year) } else { year },
            parts.next()?.parse().ok()?,
            parts.next()?.parse().ok()?,
        );
        if parts.next().is_none() { result } else { None }
    }
}
impl fmt::Display for PgDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d) = self.components();
        if y <= 0 {
            write!(f, "{:04}-{m:02}-{d:02} BC", 1_i32.wrapping_sub(y))
        } else {
            write!(f, "{y:04}-{m:02}-{d:02}")
        }
    }
}
#[pymethods]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "PyO3 borrows method receivers from their owning Python objects."
)]
impl PgDate {
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str, &'static str) {
        ("year", "month", "day")
    }
    /// Build a finite date in the proleptic Gregorian calendar.
    ///
    /// Args:
    ///     year: Astronomical year; zero denotes 1 BC.
    ///     month: Calendar month from 1 to 12.
    ///     day: Day of the month, starting at 1.
    #[new]
    fn new(year: i32, month: u8, day: u8) -> PyResult<Self> {
        Self::civil(year, month, day)
            .ok_or_else(|| PyValueError::new_err("invalid or out-of-range PostgreSQL date"))
    }
    /// Astronomical year; zero denotes 1 BC.
    #[getter]
    fn year(&self) -> i32 {
        self.components().0
    }
    /// Calendar month from 1 to 12.
    #[getter]
    fn month(&self) -> u8 {
        self.components().1
    }
    /// Day of the month, starting at 1.
    #[getter]
    fn day(&self) -> u8 {
        self.components().2
    }
    /// Construct from a `datetime.date`. Rejects `datetime.datetime` with `TypeError` to avoid silent truncation.
    #[staticmethod]
    #[pyo3(signature=(value,/))]
    pub(crate) fn from_date(value: &Bound<'_, PyDate>) -> PyResult<Self> {
        if value.is_instance_of::<PyDateTime>() {
            return Err(PyTypeError::new_err(
                "use datetime.date(), not implicit datetime truncation",
            ));
        }
        Self::new(value.get_year(), value.get_month(), value.get_day())
    }
    /// Convert to a `datetime.date`. Raises `OverflowError` outside years 1-9999.
    #[expect(
        clippy::wrong_self_convention,
        reason = "Public Python conversion method on a borrowed receiver."
    )]
    pub(super) fn to_date<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDate>> {
        let (y, m, d) = self.components();
        if !(1..=9999).contains(&y) {
            return Err(PyOverflowError::new_err(
                "date is outside datetime.date range",
            ));
        }
        PyDate::new(py, y, m, d)
    }
    fn __repr__(&self) -> String {
        let (y, m, d) = self.components();
        format!("PgDate({y}, {m}, {d})")
    }
    fn __reduce__<'py>(&self, py: Python<'py>) -> (Bound<'py, PyType>, (i32, u8, u8)) {
        (py.get_type::<Self>(), self.components())
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let (mut y, mut m, mut d) = self.components();
        crate::value_protocol::replace_fields!("PgDate", changes, {
            "year" => y,
            "month" => m,
            "day" => d,
        });
        Self::new(y, m, d)
    }
}
