//! Metered ownership of live alternatives between native candidate reviews.
//!
//! A review can nominate descendants without discarding earlier alternatives.
//! Exhausting the supplied cursors says nothing about unrepresented routes.

use std::collections::VecDeque;

use crate::error::Result;
use crate::work::Work;

/// A local candidate decision, not a conclusion about the original inputs.
pub(super) enum Review<T> {
    Accept(T),
    Decline,
}

/// One metered cursor advance. Draining a cursor does not prove that no
/// unrepresented drawing can work.
pub(super) enum CursorStep<T> {
    Proposal(T),
    Yield,
    Drained,
}

pub(super) struct RetryFrontier<C>(VecDeque<C>);

impl<C> RetryFrontier<C> {
    pub(super) const fn new() -> Self {
        Self(VecDeque::new())
    }

    pub(super) fn push(&mut self, cursor: C, work: &mut impl Work) -> Result<()> {
        work.charge_into_error(1)?;
        self.0.push_back(cursor);
        Ok(())
    }

    /// Advance one cursor per turn. Requeue it before reviewing a candidate
    /// so a declined drawing or a newly nominated branch cannot erase its
    /// siblings. A yield consumes a turn without proposing a candidate.
    /// The native review transfers its accepted graph; errors abort the search.
    pub(super) fn resolve<W: Work, K, S, T>(
        &mut self,
        work: &mut W,
        mut step: impl FnMut(&mut C, &mut W) -> Result<CursorStep<S>>,
        key: impl Fn(&C) -> K,
        mut review: impl FnMut((K, S), &mut Self, &mut W) -> Result<Review<T>>,
    ) -> Result<Option<T>> {
        while let Some(mut cursor) = self.0.pop_front() {
            work.charge_into_error(1)?;
            let candidate = match step(&mut cursor, work)? {
                CursorStep::Proposal(site) => Some((key(&cursor), site)),
                CursorStep::Yield => None,
                CursorStep::Drained => continue,
            };
            self.push(cursor, work)?;
            if let Some(candidate) = candidate
                && let Review::Accept(proof) = review(candidate, self, work)?
            {
                return Ok(Some(proof));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::{CursorStep, RetryFrontier, Review};
    use crate::work::Unmetered;

    #[test]
    fn yielded_cursor_resumes_after_a_sibling_is_reviewed() {
        let mut frontier = RetryFrontier::new();
        let mut work = Unmetered;
        for (name, steps) in [
            ('a', [CursorStep::Yield, CursorStep::Proposal(1)]),
            ('b', [CursorStep::Proposal(0), CursorStep::Drained]),
        ] {
            frontier.push((name, steps.into_iter()), &mut work).unwrap();
        }
        let mut reviewed = Vec::new();
        let result = frontier
            .resolve(
                &mut work,
                |(_, steps), _| Ok(steps.next().unwrap_or(CursorStep::Drained)),
                |(name, _)| *name,
                |proposal, _, _| {
                    reviewed.push(proposal);
                    Ok(if proposal.1 == 0 {
                        Review::Decline
                    } else {
                        Review::Accept(proposal)
                    })
                },
            )
            .unwrap();
        assert_eq!(reviewed, [('b', 0), ('a', 1)]);
        assert_eq!(result, Some(('a', 1)));
    }
}
