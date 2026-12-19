use std::num::NonZeroUsize;

/// Maximum compiler workers for one preparation operation.
///
/// The host default remains the compiler's ordinary production policy. Callers
/// that own a tighter resource budget pass `Limited`; per-operation limits may
/// tighten it further.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WorkerCap {
    #[default]
    HostDefault,
    Limited(NonZeroUsize),
}

impl WorkerCap {
    pub const fn single() -> Self {
        Self::Limited(NonZeroUsize::MIN)
    }

    pub const fn limited(workers: NonZeroUsize) -> Self {
        Self::Limited(workers)
    }

    /// Resolve the available width for an item population and optional local cap.
    /// Empty work needs no worker, regardless of the configured limits.
    pub fn workers_for(self, items: usize, local_cap: Option<usize>) -> usize {
        let limit = local_cap.map_or(items, |cap| items.min(cap));
        if limit <= 1 {
            return limit;
        }
        let budget = match self {
            Self::HostDefault => std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
            Self::Limited(workers) => workers.get(),
        };
        budget.min(limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_width_respects_item_and_local_limits() {
        assert_eq!(
            WorkerCap::limited(NonZeroUsize::new(4).unwrap()).workers_for(7, Some(3)),
            3
        );
        assert_eq!(
            WorkerCap::limited(NonZeroUsize::new(4).unwrap()).workers_for(2, Some(8)),
            2
        );
        assert_eq!(WorkerCap::single().workers_for(7, Some(8)), 1);
        assert_eq!(WorkerCap::single().workers_for(0, Some(8)), 0);
        assert_eq!(WorkerCap::single().workers_for(7, Some(0)), 0);
        assert_eq!(
            WorkerCap::limited(NonZeroUsize::new(4).unwrap()).workers_for(7, None),
            4
        );
    }

    #[test]
    fn host_default_remains_parallel_subject_to_the_local_cap() {
        let host = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        assert_eq!(
            WorkerCap::HostDefault.workers_for(100, Some(3)),
            host.min(3)
        );
    }
}
