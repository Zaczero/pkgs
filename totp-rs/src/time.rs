use std::hint::cold_path;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::errors::TotpError;

#[derive(Clone, Copy)]
pub(crate) enum TimeInput {
    Whole(i64),
    Fractional(f64),
    OutOfRange,
}

fn time_seconds_or_default(time: Option<TimeInput>) -> Result<i64, TotpError> {
    match time {
        Some(TimeInput::Whole(seconds)) => Ok(seconds),
        Some(TimeInput::OutOfRange) => Err(TotpError::TimeSecondsOutOfRange),
        Some(TimeInput::Fractional(value)) => {
            // i64::MAX rounds up to 2^63 in binary64, so the upper bound is exclusive.
            if !(i64::MIN as f64..-(i64::MIN as f64)).contains(&value) {
                return Err(TotpError::TimeSecondsOutOfRange);
            }
            Ok(value.floor() as i64)
        },
        None => {
            let seconds = match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(duration) => i128::from(duration.as_secs()),
                Err(error) => {
                    let duration = error.duration();
                    i128::from(duration.as_secs())
                        .checked_neg()
                        .and_then(|seconds| {
                            seconds.checked_sub(i128::from(duration.subsec_nanos() != 0))
                        })
                        .expect("negative u64 seconds and a fractional-second adjustment fit i128")
                },
            };
            i64::try_from(seconds).map_err(|_| TotpError::TimeSecondsOutOfRange)
        },
    }
}

pub(crate) fn counter_from_time(
    time: Option<TimeInput>,
    step_seconds: i64,
    t0: i64,
) -> Result<i64, TotpError> {
    if step_seconds <= 0 {
        cold_path();
        return Err(TotpError::StepSecondsMustBePositive);
    }

    let diff = i128::from(time_seconds_or_default(time)?)
        .checked_sub(i128::from(t0))
        .expect("the difference of two i64 timestamps fits i128");
    let counter = diff.div_euclid(i128::from(step_seconds));
    i64::try_from(counter).map_err(|_| TotpError::CounterOutOfRange)
}

pub(crate) fn resolve_counter(
    time: Option<TimeInput>,
    counter: Option<i64>,
    step_seconds: i64,
    t0: i64,
) -> Result<i64, TotpError> {
    match (time, counter) {
        (Some(_), Some(_)) => Err(TotpError::TimeAndCounterBothSet),
        (None, Some(counter)) => Ok(counter),
        (time, None) => counter_from_time(time, step_seconds, t0),
    }
}
