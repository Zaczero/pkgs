use std::num::NonZeroUsize;

use jai_base::WorkerCap;

/// Resolve the bound for a bulk test that reserves every Nextest test slot.
///
/// Nextest supplies the invocation capacity. Outside Nextest, work stays
/// serial. `JAI_CORPUS_WORKERS` may only tighten the resolved capacity.
pub fn reserved_worker_cap() -> Result<WorkerCap, String> {
    let nextest_threads = optional_worker_override(
        "NEXTEST_TEST_THREADS",
        std::env::var("NEXTEST_TEST_THREADS"),
    )?;
    let corpus_workers =
        optional_worker_override("JAI_CORPUS_WORKERS", std::env::var("JAI_CORPUS_WORKERS"))?;
    reserved_worker_cap_from(nextest_threads.as_deref(), corpus_workers.as_deref())
}

pub fn reserved_worker_cap_from(
    nextest_threads: Option<&str>,
    corpus_workers: Option<&str>,
) -> Result<WorkerCap, String> {
    let nextest_threads = nextest_threads
        .map(|value| parse_worker_count("NEXTEST_TEST_THREADS", value))
        .transpose()?;
    let corpus_workers = corpus_workers
        .map(|value| parse_worker_count("JAI_CORPUS_WORKERS", value))
        .transpose()?;
    let invocation = nextest_threads.unwrap_or(NonZeroUsize::MIN);
    let workers = corpus_workers.map_or(invocation, |override_cap| invocation.min(override_cap));
    Ok(WorkerCap::limited(workers))
}

fn optional_worker_override(
    name: &str,
    value: Result<String, std::env::VarError>,
) -> Result<Option<String>, String> {
    match value {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(value)) => Err(format!(
            "{name} must be a positive integer, got non-Unicode value {value:?}"
        )),
    }
}

fn parse_worker_count(name: &str, value: &str) -> Result<NonZeroUsize, String> {
    value
        .parse::<usize>()
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| format!("{name} must be a positive integer, got {value:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_worker_cap_uses_only_tighter_explicit_selection() {
        assert_eq!(
            reserved_worker_cap_from(Some("2"), None).unwrap(),
            WorkerCap::limited(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(
            reserved_worker_cap_from(Some("2"), Some("1")).unwrap(),
            WorkerCap::single()
        );
        assert_eq!(
            reserved_worker_cap_from(Some("2"), Some("8")).unwrap(),
            WorkerCap::limited(NonZeroUsize::new(2).unwrap())
        );
        assert_eq!(
            reserved_worker_cap_from(None, Some("3")).unwrap(),
            WorkerCap::single()
        );
        assert_eq!(
            reserved_worker_cap_from(None, None).unwrap(),
            WorkerCap::single()
        );
    }

    #[test]
    fn reserved_worker_cap_rejects_malformed_and_zero_values() {
        for value in ["", "0", "threads", "-1"] {
            assert!(reserved_worker_cap_from(Some(value), None).is_err());
            assert!(reserved_worker_cap_from(None, Some(value)).is_err());
        }
    }

    #[test]
    fn reserved_worker_cap_rejects_non_unicode_overrides() {
        let error = optional_worker_override(
            "JAI_CORPUS_WORKERS",
            Err(std::env::VarError::NotUnicode(std::ffi::OsString::from(
                "invalid",
            ))),
        )
        .unwrap_err();
        assert!(error.contains("JAI_CORPUS_WORKERS"));
    }
}
