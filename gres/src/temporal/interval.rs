//! Calendar months, calendar days and elapsed microseconds are independent PostgreSQL interval fields.
use std::fmt;

use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDelta, PyDeltaAccess as _, PyDict};

use crate::failure::Failure;

/// A finite PostgreSQL interval of months, days, and microseconds, with no normalization between them.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(frozen, module = "gres", eq, hash, get_all)]
pub(crate) struct Interval {
    /// Signed calendar months.
    pub(crate) months: i32,
    /// Signed calendar days.
    pub(crate) days: i32,
    /// Signed elapsed microseconds.
    pub(crate) microseconds: i64,
}
impl Interval {
    pub(crate) const fn sign(self) -> i8 {
        match (self.months, self.days, self.microseconds) {
            (i32::MIN, i32::MIN, i64::MIN) => -1,
            (i32::MAX, i32::MAX, i64::MAX) => 1,
            _ => 0,
        }
    }
    pub(crate) const fn parts(months: i32, days: i32, microseconds: i64) -> Self {
        Self {
            months,
            days,
            microseconds,
        }
    }
    pub(crate) const NEGATIVE: Self = Self::parts(i32::MIN, i32::MIN, i64::MIN);
    pub(crate) const POSITIVE: Self = Self::parts(i32::MAX, i32::MAX, i64::MAX);
    pub(crate) const fn wire(self) -> [u8; 16] {
        let mut out = [0; 16];
        let (us, calendar) = out.split_at_mut(8);
        let (days, months) = calendar.split_at_mut(4);
        us.copy_from_slice(&self.microseconds.to_be_bytes());
        days.copy_from_slice(&self.days.to_be_bytes());
        months.copy_from_slice(&self.months.to_be_bytes());
        out
    }
    pub(crate) fn unpack(b: &[u8]) -> Result<Self, Failure> {
        let bad = || Failure::Protocol("invalid binary interval length");
        let (us, b) = b.split_first_chunk::<8>().ok_or_else(bad)?;
        let (days, months) = b.split_first_chunk::<4>().ok_or_else(bad)?;
        Ok(Self::parts(
            i32::from_be_bytes(months.try_into().map_err(|_| bad())?),
            i32::from_be_bytes(*days),
            i64::from_be_bytes(*us),
        ))
    }
    pub(crate) fn extract(v: &Bound<'_, PyAny>, allow_infinity: bool) -> PyResult<Option<Self>> {
        if let Ok(i) = v.cast::<Self>() {
            return Ok(Some(*i.get()));
        }
        if let Ok(d) = v.cast::<PyDelta>() {
            return Self::elapsed(d).map(Some);
        }
        if allow_infinity && v.is_instance(super::infinity(v.py())?)? {
            return Ok(Some(if v.getattr("value")?.extract::<i8>()? < 0 {
                Self::NEGATIVE
            } else {
                Self::POSITIVE
            }));
        }
        Ok(None)
    }
    /// A `timedelta` is elapsed time, so it travels as microseconds with no calendar days:
    /// PostgreSQL's `'1 day'` and `'24 hours'` differ across a daylight-saving change.
    fn elapsed(d: &Bound<'_, PyDelta>) -> PyResult<Self> {
        let secs = i128::from(d.get_days())
            .wrapping_mul(86_400)
            .wrapping_add(i128::from(d.get_seconds()));
        let us = secs
            .wrapping_mul(1_000_000)
            .wrapping_add(i128::from(d.get_microseconds()));
        let us = i64::try_from(us).map_err(|_| {
            PyOverflowError::new_err(
                "elapsed timedelta exceeds PostgreSQL's int64 microsecond field",
            )
        })?;
        Ok(Self::parts(0, 0, us))
    }
    pub(crate) fn project(self, py: Python<'_>, exact: bool) -> PyResult<Bound<'_, PyAny>> {
        match self.sign() {
            0 => Ok(Bound::new(py, self)?.into_any()),
            s if exact => super::infinity(py)?.getattr(if s < 0 { "NEGATIVE" } else { "POSITIVE" }),
            _ => Err(
                Failure::Decoding("infinite interval requires Decoding(temporal='exact')")
                    .python(true, false),
            ),
        }
    }
}
#[pymethods]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "PyO3 borrows Python method receivers."
)]
impl Interval {
    /// Build an interval without converting between calendar and elapsed units.
    ///
    /// Args:
    ///     months: Signed calendar months.
    ///     days: Signed calendar days.
    ///     microseconds: Signed elapsed microseconds.
    #[new]
    #[pyo3(signature=(*,months=0,days=0,microseconds=0))]
    fn new(months: i32, days: i32, microseconds: i64) -> PyResult<Self> {
        let v = Self::parts(months, days, microseconds);
        if v.sign() != 0 {
            Err(PyValueError::new_err(
                "reserved infinite interval; use Infinity",
            ))
        } else {
            Ok(v)
        }
    }
    fn __repr__(&self) -> String {
        format!(
            "Interval(months={}, days={}, microseconds={})",
            self.months, self.days, self.microseconds
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str, &'static str) {
        ("months", "days", "microseconds")
    }
    fn __getnewargs_ex__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(Bound<'py, pyo3::types::PyTuple>, Bound<'py, PyDict>)> {
        let kw = PyDict::new(py);
        kw.set_item("months", self.months)?;
        kw.set_item("days", self.days)?;
        kw.set_item("microseconds", self.microseconds)?;
        Ok((pyo3::types::PyTuple::empty(py), kw))
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let Self {
            mut months,
            mut days,
            mut microseconds,
        } = *self;
        crate::value_protocol::replace_fields!("Interval", changes, {
            "months" => months,
            "days" => days,
            "microseconds" => microseconds,
        });
        Self::new(months, days, microseconds)
    }
    /// Construct from a `datetime.timedelta`, as a bound `timedelta` parameter is sent: elapsed
    /// microseconds with `months` and `days` zero. `to_timedelta()` converts back.
    ///
    /// Raises `OverflowError` beyond PostgreSQL's signed 64-bit microsecond field.
    #[staticmethod]
    fn from_timedelta(value: &Bound<'_, PyDelta>) -> PyResult<Self> {
        Self::elapsed(value)
    }
    /// Convert to an elapsed duration, counting each day as 24 hours.
    ///
    /// Months have no fixed length, so an interval with months raises `ValueError`.
    #[expect(
        clippy::wrong_self_convention,
        reason = "PyO3 borrows Python method receivers."
    )]
    fn to_timedelta<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDelta>> {
        if self.months != 0 {
            return Err(PyValueError::new_err(
                "an interval with months has no fixed duration",
            ));
        }
        Ok(py
            .get_type::<PyDelta>()
            .call1((self.days, 0, self.microseconds))?
            .cast_into()?)
    }
}
impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.sign() {
            -1 => f.write_str("-infinity"),
            1 => f.write_str("infinity"),
            _ => write!(
                f,
                "{} months {} days {} microseconds",
                self.months, self.days, self.microseconds
            ),
        }
    }
}

impl Interval {
    /// Read the server's IntervalStyle=postgres output for a field of a text-format container.
    pub(crate) fn parse(text: &str) -> Result<Self, Failure> {
        let bad = || Failure::Decoding("invalid PostgreSQL interval text");
        if text == "infinity" {
            return Ok(Self::POSITIVE);
        }
        if text == "-infinity" {
            return Ok(Self::NEGATIVE);
        }
        let mut words = text.split_ascii_whitespace();
        let mut months = 0_i64;
        let mut days = 0;
        let mut us = 0;
        if text.is_empty() {
            return Err(bad());
        }
        while let Some(word) = words.next() {
            if word.contains(':') {
                let negative = word.starts_with('-');
                let mut clock = word.trim_start_matches(['-', '+']).split(':');
                let hour = clock
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(bad)?;
                let min = clock
                    .next()
                    .and_then(|s| s.parse::<u8>().ok())
                    .ok_or_else(bad)?;
                let sec = clock.next().ok_or_else(bad)?;
                let (sec, frac) = sec.split_once('.').unwrap_or((sec, ""));
                let sec = sec.parse::<u8>().map_err(|_| bad())?;
                if min >= 60
                    || sec >= 60
                    || frac.len() > 6
                    || clock.next().is_some()
                    || words.next().is_some()
                {
                    return Err(bad());
                }
                let micros = if frac.is_empty() {
                    0
                } else {
                    frac.parse::<u32>()
                        .map_err(|_| bad())?
                        .wrapping_mul(10_u32.pow(6_u32.wrapping_sub(frac.len() as u32)))
                };
                let total = i128::from(hour)
                    .wrapping_mul(3600)
                    .wrapping_add(i128::from(min).wrapping_mul(60))
                    .wrapping_add(sec.into())
                    .wrapping_mul(1_000_000)
                    .wrapping_add(micros.into());
                us = i64::try_from(if negative {
                    total.wrapping_neg()
                } else {
                    total
                })
                .map_err(|_| bad())?;
                break;
            }
            let n = word.parse::<i32>().map_err(|_| bad())?;
            match words.next() {
                Some("year" | "years") => {
                    months = months
                        .checked_add(i64::from(n).wrapping_mul(12))
                        .ok_or_else(bad)?;
                },
                Some("mon" | "mons") => months = months.checked_add(n.into()).ok_or_else(bad)?,
                Some("day" | "days") => days = n,
                _ => return Err(bad()),
            }
        }
        Ok(Self::parts(months.try_into().map_err(|_| bad())?, days, us))
    }
}
