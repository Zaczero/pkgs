//! PostgreSQL wall-clock times. The last microsecond count denotes 24:00, not midnight.
use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyDelta, PyDeltaAccess as _, PyDict, PyTime, PyTimeAccess as _, PyTzInfo, PyTzInfoAccess as _,
};

type ClockComponents = (u8, u8, u8, u32);

pub(super) const USECS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
pub(super) const END_OF_DAY: i64 = USECS_PER_SECOND * SECONDS_PER_DAY;
const MAX_OFFSET: i64 = 16 * 3600 - 1;

/// A PostgreSQL `time` or `timetz`: a clock reading, including `24:00:00`, with an optional UTC offset.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[pyclass(frozen, module = "gres", eq, hash)]
pub(crate) struct PgTime {
    micros: i64,
    offset: Option<i32>,
}

fn offset_seconds(delta: &Bound<'_, PyDelta>) -> PyResult<i32> {
    let seconds = i64::from(delta.get_days())
        .wrapping_mul(SECONDS_PER_DAY)
        .wrapping_add(i64::from(delta.get_seconds()));
    if delta.get_microseconds() != 0 || !(-MAX_OFFSET..=MAX_OFFSET).contains(&seconds) {
        return Err(PyValueError::new_err(
            "timetz offset must be whole seconds between -15:59:59 and +15:59:59",
        ));
    }
    Ok(seconds as i32)
}
impl PgTime {
    fn components(h: u8, m: u8, s: u8, us: u32, offset: Option<i32>) -> PyResult<Self> {
        Self::checked_components(h, m, s, us, offset).ok_or_else(|| {
            PyValueError::new_err("invalid clock reading; hour 24 is valid only at 24:00:00")
        })
    }
    pub(super) fn checked_components(
        h: u8,
        m: u8,
        s: u8,
        us: u32,
        offset: Option<i32>,
    ) -> Option<Self> {
        if h > 24
            || m >= 60
            || s >= 60
            || us >= 1_000_000
            || (h == 24 && (m != 0 || s != 0 || us != 0))
        {
            return None;
        }
        let seconds = i64::from(h)
            .wrapping_mul(3600)
            .wrapping_add(i64::from(m).wrapping_mul(60))
            .wrapping_add(i64::from(s));
        Some(Self {
            micros: seconds
                .wrapping_mul(USECS_PER_SECOND)
                .wrapping_add(i64::from(us)),
            offset,
        })
    }
}
#[pymethods]
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "PyO3 borrows Python method receivers."
)]
impl PgTime {
    fn __repr__(&self) -> String {
        let clock = format!(
            "{}, {}, {}, {}",
            self.hour(),
            self.minute(),
            self.second(),
            self.microsecond()
        );
        self.offset.map_or_else(
            || format!("PgTime({clock})"),
            |seconds| format!("PgTime({clock}, utc_offset=datetime.timedelta(seconds={seconds}))"),
        )
    }
    #[classattr]
    const fn __match_args__() -> (&'static str, &'static str, &'static str, &'static str) {
        ("hour", "minute", "second", "microsecond")
    }
    /// Build a wall-clock reading, optionally with a fixed offset.
    ///
    /// Args:
    ///     hour: Hour from 0 to 24; hour 24 requires zero minutes, seconds and microseconds.
    ///     minute: Minute within the hour.
    ///     second: Second within the minute.
    ///     microsecond: Microsecond within the second.
    ///     utc_offset: Fixed offset east of UTC, or None for a time without a zone.
    #[new]
    #[pyo3(signature=(hour=0,minute=0,second=0,microsecond=0,*,utc_offset=None))]
    fn new(
        hour: u8,
        minute: u8,
        second: u8,
        microsecond: u32,
        utc_offset: Option<&Bound<'_, PyDelta>>,
    ) -> PyResult<Self> {
        Self::components(
            hour,
            minute,
            second,
            microsecond,
            utc_offset.map(offset_seconds).transpose()?,
        )
    }
    /// Hour from 0 to 24; hour 24 requires zero minutes, seconds and microseconds.
    #[getter]
    pub(super) const fn hour(&self) -> u8 {
        (self.micros / (3600 * USECS_PER_SECOND)) as u8
    }
    /// Minute within the hour.
    #[getter]
    pub(super) const fn minute(&self) -> u8 {
        ((self.micros / (60 * USECS_PER_SECOND)) % 60) as u8
    }
    /// Second within the minute.
    #[getter]
    pub(super) const fn second(&self) -> u8 {
        ((self.micros / USECS_PER_SECOND) % 60) as u8
    }
    /// Microsecond within the second.
    #[getter]
    pub(super) const fn microsecond(&self) -> u32 {
        (self.micros % USECS_PER_SECOND) as u32
    }
    /// Fixed offset east of UTC, or None for a time without a zone.
    #[getter]
    fn utc_offset<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDelta>>> {
        self.offset
            .map(|s| PyDelta::new(py, 0, s, 0, true))
            .transpose()
    }
    /// Construct from a `datetime.time`. A fixed-offset `tzinfo` becomes `utc_offset`; a zone without a fixed offset raises `ValueError`.
    #[staticmethod]
    #[pyo3(signature=(value,/))]
    fn from_time(value: &Bound<'_, PyTime>) -> PyResult<Self> {
        let offset = if let Some(tz) = value.get_tzinfo() {
            let py = value.py();
            let delta = tz.call_method1(pyo3::intern!(py, "utcoffset"), (py.None(),))?;
            if delta.is_none() {
                return Err(PyValueError::new_err(
                    "time zone has no fixed offset without a date",
                ));
            }
            Some(offset_seconds(delta.cast::<PyDelta>()?)?)
        } else {
            None
        };
        Self::components(
            value.get_hour(),
            value.get_minute(),
            value.get_second(),
            value.get_microsecond(),
            offset,
        )
    }
    /// Convert to a `datetime.time`. Raises `OverflowError` for `24:00:00`.
    #[expect(
        clippy::wrong_self_convention,
        reason = "Public Python conversion method on a borrowed receiver."
    )]
    fn to_time<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTime>> {
        if self.micros == END_OF_DAY {
            return Err(PyOverflowError::new_err(
                "datetime.time cannot represent 24:00",
            ));
        }
        let tz = self
            .utc_offset(py)?
            .map(|d| PyTzInfo::fixed_offset(py, d))
            .transpose()?;
        PyTime::new(
            py,
            self.hour(),
            self.minute(),
            self.second(),
            self.microsecond(),
            tz.as_ref(),
        )
    }
    fn __getnewargs_ex__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<(ClockComponents, Bound<'py, PyDict>)> {
        let kw = PyDict::new(py);
        kw.set_item("utc_offset", self.utc_offset(py)?)?;
        Ok((
            (
                self.hour(),
                self.minute(),
                self.second(),
                self.microsecond(),
            ),
            kw,
        ))
    }
    #[pyo3(signature=(**changes))]
    fn __replace__(&self, changes: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let (mut h, mut m, mut s, mut us, mut offset) = (
            self.hour(),
            self.minute(),
            self.second(),
            self.microsecond(),
            self.offset,
        );
        crate::value_protocol::replace_fields!("PgTime", changes, {
            "hour" => h,
            "minute" => m,
            "second" => s,
            "microsecond" => us,
            "utc_offset" => offset via |v: &Bound<'_, PyAny>| -> PyResult<_> {
                if v.is_none() {
                    Ok(None)
                } else {
                    Ok(Some(offset_seconds(v.cast::<PyDelta>()?)?))
                }
            },
        });
        Self::components(h, m, s, us, offset)
    }
}

/// PostgreSQL's two clock types share the time count; only timetz carries an offset.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Clock {
    Local,
    WithOffset,
}
fn decimal(s: &str) -> Option<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}
impl Clock {
    pub(crate) const fn sql_name(self) -> &'static str {
        match self {
            Self::Local => "time",
            Self::WithOffset => "timetz",
        }
    }
    pub(crate) fn unpack(self, bytes: &[u8]) -> Result<PgTime, Failure> {
        let bad = || Failure::Protocol("invalid PostgreSQL binary time");
        let (us, zone) = bytes.split_first_chunk::<8>().ok_or_else(bad)?;
        let offset = match self {
            Self::Local if zone.is_empty() => None,
            Self::Local => return Err(bad()),
            Self::WithOffset => Some(
                i32::from_be_bytes(zone.try_into().map_err(|_| bad())?)
                    .checked_neg()
                    .ok_or_else(bad)?,
            ),
        };
        PgTime::from_counts(i64::from_be_bytes(*us), offset).ok_or_else(bad)
    }
    /// Decode PostgreSQL ISO output: an offset is east-positive and may omit zero minutes or seconds.
    pub(crate) fn parse(self, text: &str) -> Result<PgTime, Failure> {
        let bad = || Failure::Decoding("invalid PostgreSQL time text");
        let (local, offset) = if let Some(at) = text.find(['+', '-']) {
            let (local, zone) = text.split_at(at);
            let (sign, zone) = zone.split_at(1);
            let mut z = zone.split(':');
            let h = z.next().and_then(decimal).ok_or_else(bad)?;
            let m = z.next().map_or(Some(0), decimal).ok_or_else(bad)?;
            let s = z.next().map_or(Some(0), decimal).ok_or_else(bad)?;
            if h > 15 || m >= 60 || s >= 60 || z.next().is_some() {
                return Err(bad());
            }
            let east = h
                .wrapping_mul(3600)
                .wrapping_add(m.wrapping_mul(60))
                .wrapping_add(s) as i32;
            (
                local,
                Some(if sign == "-" {
                    east.wrapping_neg()
                } else {
                    east
                }),
            )
        } else {
            (text, None)
        };
        let (clock, us) = if let Some((clock, f)) = local.split_once('.') {
            if f.len() > 6 {
                return Err(bad());
            }
            (
                clock,
                decimal(f)
                    .ok_or_else(bad)?
                    .wrapping_mul(10_u32.pow(6_u32.wrapping_sub(f.len() as u32))),
            )
        } else {
            (local, 0)
        };
        let mut parts = clock.split(':');
        let mut next = || {
            parts
                .next()
                .and_then(decimal)
                .and_then(|n| u8::try_from(n).ok())
                .ok_or_else(bad)
        };
        let (h, m, s) = (next()?, next()?, next()?);
        if parts.next().is_some() || (self == Self::WithOffset) != offset.is_some() {
            return Err(bad());
        }
        PgTime::checked_components(h, m, s, us, offset).ok_or_else(bad)
    }
    pub(crate) fn bind(self, value: &Bound<'_, PyAny>) -> PyResult<PgTime> {
        PgTime::extract(value)?
            .filter(|t| t.kind() == self)
            .ok_or_else(|| {
                Failure::Encoding(match self {
                    Self::Local => "time requires a clock reading without a UTC offset",
                    Self::WithOffset => "timetz requires a fixed UTC offset",
                })
                .python(false, false)
            })
    }
}
use std::fmt;

use crate::failure::Failure;
impl PgTime {
    pub(crate) const fn from_counts(micros: i64, offset: Option<i32>) -> Option<Self> {
        if micros < 0 || micros > END_OF_DAY {
            return None;
        }
        if let Some(s) = offset
            && (s.unsigned_abs() > MAX_OFFSET as u32)
        {
            return None;
        }
        Some(Self { micros, offset })
    }
    pub(crate) const fn micros(self) -> i64 {
        self.micros
    }
    pub(crate) const fn offset(self) -> Option<i32> {
        self.offset
    }
    pub(crate) const fn standard_micros(self) -> Result<i64, Failure> {
        if self.micros == END_OF_DAY {
            Err(Failure::Decoding(
                "24:00 requires exact Arrow temporal storage",
            ))
        } else {
            Ok(self.micros)
        }
    }
    pub(crate) const fn kind(self) -> Clock {
        if self.offset.is_some() {
            Clock::WithOffset
        } else {
            Clock::Local
        }
    }
    pub(crate) fn extract(v: &Bound<'_, PyAny>) -> PyResult<Option<Self>> {
        if let Ok(t) = v.cast::<Self>() {
            return Ok(Some(*t.get()));
        }
        v.cast::<PyTime>().ok().map(Self::from_time).transpose()
    }
    pub(crate) fn project(self, py: Python<'_>, exact: bool) -> PyResult<Bound<'_, PyAny>> {
        if exact {
            Ok(Bound::new(py, self)?.into_any())
        } else if self.micros == END_OF_DAY {
            Err(Failure::Decoding("24:00 requires Decoding(temporal='exact')").python(true, false))
        } else {
            self.to_time(py).map(Bound::into_any)
        }
    }
    /// Timetz stores seconds west of UTC; expose the two wire pieces without staging a row.
    pub(crate) fn wire<T>(self, write: impl FnOnce(&[u8], &[u8]) -> T) -> T {
        let count = self.micros.to_be_bytes();
        if let Some(east) = self.offset {
            write(&count, &east.wrapping_neg().to_be_bytes())
        } else {
            write(&count, &[])
        }
    }
}
impl fmt::Display for PgTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:02}:{:02}:{:02}.{:06}",
            self.hour(),
            self.minute(),
            self.second(),
            self.microsecond()
        )?;
        if let Some(s) = self.offset {
            let n = s.unsigned_abs();
            write!(
                f,
                "{}{:02}:{:02}:{:02}",
                if s < 0 { '-' } else { '+' },
                n / 3600,
                n / 60 % 60,
                n % 60
            )?;
        }
        Ok(())
    }
}
