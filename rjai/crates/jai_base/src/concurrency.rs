//! Bounded, ordered-group parallel execution on compiler stacks.

use std::any::Any;
use std::fmt;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::stack::try_spawn_compiler_thread;

/// Panic captured from one logical group inside [`compiler_ranges`].
pub struct GroupPanic {
    pub range: Range<usize>,
    pub payload: Box<dyn Any + Send>,
}

impl fmt::Debug for GroupPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GroupPanic")
            .field("range", &self.range)
            .finish_non_exhaustive()
    }
}

/// Partition `0..n` into at most `width` contiguous non-empty ranges. The
/// caller runs the final group and any groups denied a worker. Callers that
/// require a compiler stack must enter it first. Empty input does nothing.
///
/// `split` and `consume` run in order on the caller. Every group runs once,
/// even if optional threads are refused or a sibling panics. Join all workers,
/// deliver the successful prefix, then return the lowest-ordinal group panic.
pub fn compiler_ranges<G: Send, R: Send>(
    n: usize,
    width: NonZeroUsize,
    split: impl FnMut(Range<usize>) -> G,
    work: impl Fn(G) -> R + Sync,
    consume: impl FnMut(R),
) -> Result<(), GroupPanic> {
    run_ranges(n, width, split, &work, consume, |_| Ok(()))
}

fn run_ranges<G: Send, R: Send>(
    n: usize,
    width: NonZeroUsize,
    mut split: impl FnMut(Range<usize>) -> G,
    work: &(impl Fn(G) -> R + Sync),
    mut consume: impl FnMut(R),
    mut admit: impl FnMut(usize) -> std::io::Result<()>,
) -> Result<(), GroupPanic> {
    let count = width.get().min(n);
    if count == 0 {
        return Ok(());
    }
    let run = |group| catch_unwind(AssertUnwindSafe(|| work(group)));
    if count == 1 {
        return run(split(0..n)).map(consume).map_err(|payload| GroupPanic {
            range: 0..n,
            payload,
        });
    }

    let boundary = |i: usize| (n / count) * i + i.min(n % count);
    let ranges = (0..count).map(|i| boundary(i)..boundary(i + 1));
    // A refused spawn drops its closure. Lend it the slot, not the group:
    // splitting again would drain the lowering builders a second time.
    let mut groups: Vec<_> = ranges.clone().map(|range| Some(split(range))).collect();
    let (last, prefix) = groups.split_last_mut().unwrap();
    let mut outcomes = Vec::with_capacity(count);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(prefix.len());
        for (index, slot) in prefix.iter_mut().enumerate() {
            let worker = admit(index).and_then(move |()| {
                try_spawn_compiler_thread(scope, move || {
                    work(slot.take().expect("unique group slot"))
                })
            });
            let Ok(handle) = worker else { break };
            handles.push(handle);
        }
        // In the normal case keep the coordinator busy alongside workers.
        let tail = (handles.len() == count - 1).then(|| run(last.take().unwrap()));
        outcomes.extend(handles.into_iter().map(|handle| handle.join()));
        outcomes.extend(tail);
    });
    if outcomes.len() < count {
        // The rejected slot and every later slot are still ours. Keep the
        // original boundaries: each LLVM group identifies exactly one CGU.
        outcomes.extend(groups.into_iter().flatten().map(run));
    }
    for (range, outcome) in ranges.zip(outcomes) {
        consume(outcome.map_err(|payload| GroupPanic { range, payload })?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::compiler_ranges;
    use crate::stack_floor_is_configured;

    #[test]
    fn empty_input_does_not_invoke_callbacks() {
        let mut split_called = false;
        let mut consume_called = false;
        let result = compiler_ranges(
            0,
            NonZeroUsize::new(4).unwrap(),
            |_| {
                split_called = true;
            },
            |()| (),
            |()| {
                consume_called = true;
            },
        );
        assert!(result.is_ok());
        assert!(!split_called);
        assert!(!consume_called);
    }

    #[test]
    fn delivers_ordered_groups_on_configured_compiler_stacks() {
        crate::run_on_compiler_stack(|| {
            let mut observed = Vec::new();
            let result = compiler_ranges(
                10,
                NonZeroUsize::new(4).unwrap(),
                |range| range,
                |range| {
                    assert!(stack_floor_is_configured());
                    (range.clone(), range.sum::<usize>())
                },
                |item| observed.push(item),
            );
            assert!(result.is_ok());
            assert_eq!(observed, vec![
                (0..3, 3),
                (3..6, 12),
                (6..8, 13),
                (8..10, 17)
            ]);
        });
    }

    #[test]
    fn refused_workers_preserve_each_owned_group_and_caller_delivery() {
        crate::run_on_compiler_stack(|| {
            use std::cell::Cell;
            use std::{io, thread};

            struct Group(Cell<usize>);
            for admitted in [0, 1] {
                for panics in [false, true] {
                    let caller = thread::current().id();
                    let mut split = Vec::new();
                    let mut consumed = Vec::new();
                    let calls = [const { AtomicUsize::new(0) }; 4];
                    let attempts = AtomicUsize::new(0);
                    let result = super::run_ranges(
                        4,
                        NonZeroUsize::new(4).unwrap(),
                        |range| {
                            assert_eq!(thread::current().id(), caller);
                            split.push(range.clone());
                            Group(Cell::new(range.start))
                        },
                        &|Group(index)| {
                            assert!(stack_floor_is_configured());
                            let index = index.get();
                            calls[index].fetch_add(1, Ordering::Relaxed);
                            if panics && matches!(index, 0 | 2) {
                                panic!("group-{index}");
                            }
                            (index, thread::current().id())
                        },
                        |item| {
                            assert_eq!(thread::current().id(), caller);
                            consumed.push(item);
                        },
                        |index| {
                            attempts.fetch_add(1, Ordering::Relaxed);
                            if index < admitted {
                                Ok(())
                            } else {
                                Err(io::ErrorKind::WouldBlock.into())
                            }
                        },
                    );
                    assert_eq!(attempts.into_inner(), admitted + 1);
                    assert_eq!(calls.map(AtomicUsize::into_inner), [1; 4]);
                    assert_eq!(split, [0..1, 1..2, 2..3, 3..4]);
                    if panics {
                        assert!(consumed.is_empty());
                        let err = result.unwrap_err();
                        assert_eq!(err.range, 0..1);
                        assert_eq!(*err.payload.downcast::<String>().unwrap(), "group-0");
                    } else {
                        result.unwrap();
                        let coordinator = consumed[3].1;
                        assert_eq!(coordinator, caller);
                        for (expected, (index, thread)) in consumed.into_iter().enumerate() {
                            assert_eq!(index, expected);
                            assert_eq!(thread == coordinator, expected >= admitted);
                        }
                    }
                }
            }
        });
    }

    #[test]
    fn joins_all_workers_and_reports_lowest_ordinal_panic() {
        let completed = AtomicUsize::new(0);
        let mut consumed = Vec::new();
        let err = compiler_ranges(
            8,
            NonZeroUsize::new(4).unwrap(),
            |range| range,
            |range| {
                if range.start == 2 || range.start == 6 {
                    completed.fetch_add(1, Ordering::Relaxed);
                    panic!("group-{}", range.start);
                }
                completed.fetch_add(1, Ordering::Relaxed);
                range
            },
            |range| consumed.push(range),
        )
        .unwrap_err();

        assert_eq!(completed.load(Ordering::Relaxed), 4);
        assert_eq!(consumed, vec![0..2]);
        assert_eq!(err.range, 2..4);
        let message = err.payload.downcast_ref::<String>().expect("panic string");
        assert_eq!(message, "group-2");
    }
}
