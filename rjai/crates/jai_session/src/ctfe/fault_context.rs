//! Execution context retained by VM faults, shared by diagnostic producers.

use jai_jir::InlineKind;
use jai_vm::machine::ExecutionSite;

pub(crate) fn inline_note(kind: InlineKind) -> &'static str {
    match kind {
        InlineKind::Expansion => "expanded here",
        InlineKind::Insertion => "inserted here",
        InlineKind::ArgumentDefault => "default argument requested here",
        InlineKind::ResultDefault => "default result requested here",
    }
}

/// The operation in a suspended caller entered the next frame. Fold only
/// adjacent repetitions of that instruction and callee body, not positions
/// that happen to render the same way.
pub(crate) fn live_calls(
    trace: &[ExecutionSite],
    visible: impl Fn(&ExecutionSite) -> bool,
) -> impl Iterator<Item = LiveCall<'_>> {
    let mut pairs = trace.windows(2).rev().peekable();
    let mut calls: Vec<_> = std::iter::from_fn(move || {
        let pair = pairs.next()?;
        let mut count = 1;
        while pairs
            .next_if(|next| next[0] == pair[0] && next[1].body() == pair[1].body())
            .is_some()
        {
            count += 1;
        }
        Some(LiveCall {
            caller: &pair[0],
            callee: &pair[1],
            count,
            omitted: None,
        })
    })
    .collect();

    // Keep the first and last complete cycles in order, including their
    // inline context. Never hide a repetition behind a note that won't render.
    let mut read = 0;
    let mut kept = 0;
    while read < calls.len() {
        if let Some((width, copies)) = repeated_cycle(&calls[read..], &visible) {
            let length = calls[read..read + width]
                .iter()
                .map(|call| call.count)
                .sum();
            calls.copy_within(read..read + width, kept);
            kept += width;
            calls[kept - 1].omitted = Some(OmittedCycles {
                length,
                copies: copies - 2,
            });
            read += (copies - 1) * width;
            calls.copy_within(read..read + width, kept);
            kept += width;
            read += width;
        } else {
            calls[kept] = calls[read];
            kept += 1;
            read += 1;
        }
    }
    calls.truncate(kept);
    calls.into_iter()
}

fn repeated_cycle(
    calls: &[LiveCall<'_>],
    visible: &impl Fn(&ExecutionSite) -> bool,
) -> Option<(usize, usize)> {
    // Bound lookahead on deep, nonrepeating stacks. Longer cycles are
    // reported in full rather than guessing which calls can be dropped.
    const MAX_WIDTH: usize = 32;
    for width in 2..=MAX_WIDTH.min(calls.len() / 3) {
        let (first, rest) = calls.split_at(width);
        let matches = |chunk: &[LiveCall<'_>]| {
            first.iter().zip(chunk).all(|(a, b)| {
                a.count == b.count && a.caller == b.caller && a.callee.body() == b.callee.body()
            })
        };
        if matches(&rest[..width]) && first.iter().all(|call| visible(call.caller)) {
            let copies = rest
                .chunks_exact(width)
                .take_while(|chunk| matches(chunk))
                .count()
                + 1;
            if copies >= 3 {
                return Some((width, copies));
            }
        }
    }
    None
}

#[derive(Clone, Copy)]
struct OmittedCycles {
    length: usize,
    copies: usize,
}

#[derive(Clone, Copy)]
pub(crate) struct LiveCall<'a> {
    pub(crate) caller: &'a ExecutionSite,
    pub(crate) callee: &'a ExecutionSite,
    pub(crate) count: usize,
    omitted: Option<OmittedCycles>,
}

impl LiveCall<'_> {
    pub(crate) fn callee_name(&self) -> Option<&str> {
        self.callee.function()?.debug_name.as_deref()
    }

    pub(crate) fn append_repetitions(&self, message: &mut String) {
        use std::fmt::Write as _;
        if self.count > 1 {
            write!(message, " ({} consecutive calls)", self.count).expect("writing to String");
        }
        if let Some(OmittedCycles { length, copies }) = self.omitted {
            write!(
                message,
                " ({} calls omitted: {copies} × this {length}-call sequence)",
                copies * length
            )
            .expect("writing to String");
        }
    }
}
