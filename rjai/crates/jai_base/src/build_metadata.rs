use std::ffi::OsStr;

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const SOURCE_DATE_EPOCH_FORMAT: &str =
    "set SOURCE_DATE_EPOCH to ASCII signed decimal Unix seconds within the i64 range";

pub fn build_date(
    source_date_epoch: Option<&OsStr>,
    now: impl FnOnce() -> Result<i64, String>,
) -> Result<String, String> {
    let timestamp = match source_date_epoch {
        Some(value) => parse_source_date_epoch(value)?,
        None => now()?,
    };
    Ok(format_utc_date(timestamp))
}

fn parse_source_date_epoch(value: &OsStr) -> Result<i64, String> {
    let Some(value) = value.to_str() else {
        return Err(format!(
            "invalid SOURCE_DATE_EPOCH: {SOURCE_DATE_EPOCH_FORMAT}"
        ));
    };
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!(
            "invalid SOURCE_DATE_EPOCH {value:?}: {SOURCE_DATE_EPOCH_FORMAT}"
        ));
    }
    value
        .parse::<i64>()
        .map_err(|_| format!("invalid SOURCE_DATE_EPOCH {value:?}: {SOURCE_DATE_EPOCH_FORMAT}"))
}

fn format_utc_date(timestamp: i64) -> String {
    let days = i128::from(timestamp).div_euclid(86_400);
    let (year, month, day) = civil_date_from_days(days);
    format!(
        "{day} {} {}",
        MONTHS[(month - 1) as usize],
        format_year(year)
    )
}

fn format_year(year: i128) -> String {
    if (0..=9_999).contains(&year) {
        format!("{year:04}")
    } else if year < 0 {
        // Use astronomical year numbering with a sign outside the four digits.
        format!("-{:04}", -year)
    } else {
        year.to_string()
    }
}

// March-based years put leap day at the end of the 400-year cycle; Euclidean
// division keeps negative epochs in the same cycle arithmetic.
fn civil_date_from_days(days_since_epoch: i128) -> (i128, i128, i128) {
    let shifted_days = days_since_epoch + 719_468;
    let era = shifted_days.div_euclid(146_097);
    let day_of_era = shifted_days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_date_uses_one_clock_read_only_when_no_epoch_is_supplied() {
        let mut clock_reads = 0;
        assert_eq!(
            build_date(None, || {
                clock_reads += 1;
                Ok(0)
            })
            .unwrap(),
            "1 January 1970"
        );
        assert_eq!(clock_reads, 1);

        assert_eq!(
            build_date(Some(OsStr::new("-1")), || {
                clock_reads += 1;
                Ok(0)
            })
            .unwrap(),
            "31 December 1969"
        );
        assert_eq!(clock_reads, 1);
    }

    #[test]
    fn compiled_build_date_matches_the_supplied_source_epoch() {
        if let Some(epoch) = std::env::var_os("SOURCE_DATE_EPOCH") {
            let expected = build_date(Some(&epoch), || {
                panic!("SOURCE_DATE_EPOCH must not read the system clock")
            })
            .expect("parse build-time SOURCE_DATE_EPOCH");
            assert_eq!(crate::COMPILER_BUILD_DATE_UTC, expected);
            match epoch.to_str() {
                Some("0") => assert_eq!(crate::COMPILER_BUILD_DATE_UTC, "1 January 1970"),
                Some("86400") => {
                    assert_eq!(crate::COMPILER_BUILD_DATE_UTC, "2 January 1970")
                },
                _ => {},
            }
        }
    }

    #[test]
    fn build_date_formats_proleptic_gregorian_dates_across_leap_centuries() {
        assert_eq!(format_utc_date(86_400), "2 January 1970");
        assert_eq!(format_utc_date(951_782_400), "29 February 2000");
        assert_eq!(format_utc_date(-2_203_977_600), "28 February 1900");
        assert_eq!(format_utc_date(-2_203_891_200), "1 March 1900");
    }

    #[test]
    fn epoch_parser_checks_valid_and_malformed_values() {
        assert_eq!(parse_source_date_epoch(OsStr::new("0")).unwrap(), 0);
        assert_eq!(parse_source_date_epoch(OsStr::new("-1")).unwrap(), -1);
        assert_eq!(
            parse_source_date_epoch(OsStr::new("9223372036854775807")).unwrap(),
            i64::MAX
        );
        assert_eq!(
            parse_source_date_epoch(OsStr::new("-9223372036854775808")).unwrap(),
            i64::MIN
        );

        for invalid in ["", "-", "+1", " 1", "1 ", "1.0", "１２"] {
            let error = parse_source_date_epoch(OsStr::new(invalid))
                .expect_err("reject malformed source date");
            assert!(
                error.contains("SOURCE_DATE_EPOCH") && error.contains("set SOURCE_DATE_EPOCH"),
                "invalid input did not explain the required format: {error}"
            );
        }
        for out_of_range in ["9223372036854775808", "-9223372036854775809"] {
            let error = parse_source_date_epoch(OsStr::new(out_of_range))
                .expect_err("reject source date outside i64 range");
            assert!(error.contains("i64 range"), "range error: {error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn epoch_parser_rejects_non_utf8_input() {
        use std::os::unix::ffi::OsStrExt;

        assert!(parse_source_date_epoch(OsStr::from_bytes(b"1\xff")).is_err());
    }

    #[test]
    fn extreme_epoch_values_convert_without_overflow_or_year_cutoff() {
        assert_eq!(format_utc_date(i64::MIN), "27 January -292277022657");
        assert_eq!(format_utc_date(i64::MAX), "4 December 292277026596");
    }
}
