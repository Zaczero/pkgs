//! Bound queued response payloads without letting a large FIFO waiter
//! strand the first bytes of every independent HTTP response.

use std::sync::Arc;

use tokio::sync::{AcquireError, Semaphore, SemaphorePermit, TryAcquireError};

#[derive(Debug)]
struct Capacity {
    ordinary: Semaphore,
    reserve: Semaphore,
    ordinary_limit: u32,
    reserve_limit: u32,
}

/// Shared by the connection, not per stream. Most sends touch only the
/// ordinary semaphore. The reserve comes out of the same total byte budget.
#[derive(Clone, Debug)]
pub(crate) struct ResponseByteBudget(Arc<Capacity>);

impl ResponseByteBudget {
    #[cfg(test)]
    pub(crate) fn new(capacity: u32) -> Self {
        Self::with_prefix(capacity, 0)
    }

    /// Protect two short prefixes. A stalled stream might already hold its
    /// own prefix when it takes over the ordinary pool from another stream.
    pub(crate) fn with_prefix(capacity: u32, prefix: u32) -> Self {
        let reserve = prefix.checked_mul(2).expect("bounded response prefixes");
        let ordinary = capacity
            .checked_sub(reserve)
            .expect("reserve fits the response budget");
        assert!(
            prefix <= ordinary && ordinary != 0,
            "ordinary credit must cover a full prefix"
        );
        Self(Arc::new(Capacity {
            ordinary: Semaphore::new(ordinary as usize),
            reserve: Semaphore::new(reserve as usize),
            ordinary_limit: ordinary,
            reserve_limit: reserve,
        }))
    }

    pub(crate) fn try_acquire(
        &self,
        len: usize,
    ) -> Result<Option<ResponseBytePermit>, TryAcquireError> {
        if len == 0 {
            return Ok(None);
        }
        let (ordinary, excess) = self.0.split(len);
        let main = self.0.ordinary.try_acquire_many(ordinary)?;
        if excess != 0 {
            self.0.reserve.try_acquire_many(excess)?.forget();
        }
        Ok(Some(self.permit(main, len)))
    }

    /// An indivisible event larger than the ordinary pool needs both.
    /// Queue for ordinary capacity first, leaving the reserve available
    /// until then. Cancelling during the second wait rolls back the first.
    pub(crate) async fn acquire(
        &self,
        len: usize,
    ) -> Result<Option<ResponseBytePermit>, AcquireError> {
        if len == 0 {
            return Ok(None);
        }
        let (ordinary, excess) = self.0.split(len);
        let main = self.0.ordinary.acquire_many(ordinary).await?;
        if excess != 0 {
            self.0.reserve.acquire_many(excess).await?.forget();
        }
        Ok(Some(self.permit(main, len)))
    }

    /// Only after ordinary admission blocked. Wait for either pool: even a
    /// short reply can stall, so it must not prevent reuse of ordinary credit.
    pub(crate) async fn acquire_body(
        &self,
        len: usize,
        prior: u32,
    ) -> Result<Option<ResponseBytePermit>, AcquireError> {
        if len == 0 || !self.0.fits_prefix(prior, len) {
            return self.acquire(len).await;
        }
        let n = u32::try_from(len).expect("body fits the reserve");
        tokio::select! {
            biased;
            credit = self.acquire(len) => credit,
            credit = self.0.reserve.acquire_many(n) => {
                credit?.forget();
                Ok(Some(ResponseBytePermit {
                    pool: Arc::clone(&self.0),
                    credit: Credit::Prefix(n),
                }))
            }
        }
    }

    fn permit(&self, main: SemaphorePermit<'_>, len: usize) -> ResponseBytePermit {
        // Transfer credit only once both acquisitions have succeeded. The
        // writer releases it incrementally, not at the end of this scope.
        main.forget();
        let credit = if len > self.0.total() as usize {
            Credit::WholeBody
        } else {
            Credit::Bytes(u32::try_from(len).expect("length fits budget"))
        };
        ResponseBytePermit {
            pool: Arc::clone(&self.0),
            credit,
        }
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.0
            .ordinary
            .available_permits()
            .checked_add(self.0.reserve.available_permits())
            .unwrap()
    }
}

impl Capacity {
    const fn total(&self) -> u32 {
        self.ordinary_limit
            .checked_add(self.reserve_limit)
            .expect("split from a single capacity")
    }

    fn split(&self, len: usize) -> (u32, u32) {
        let n = u32::try_from(len).unwrap_or(u32::MAX);
        (
            n.min(self.ordinary_limit),
            n.saturating_sub(self.ordinary_limit)
                .min(self.reserve_limit),
        )
    }

    const fn fits_prefix(&self, prior: u32, len: usize) -> bool {
        len <= (self.reserve_limit / 2).saturating_sub(prior) as usize
    }

    // Return the excess first so a nearly full-size body restores the
    // short-response path as soon as its first DATA reaches the wire.
    fn release(&self, previous: u32, remaining: u32) {
        if previous == remaining {
            return;
        }
        let main = if previous > self.ordinary_limit {
            let end = remaining.max(self.ordinary_limit);
            self.reserve
                .add_permits(previous.checked_sub(end).expect("excess shrinks") as usize);
            end
        } else {
            previous
        };
        if main > remaining {
            self.ordinary
                .add_permits(main.checked_sub(remaining).expect("charge shrinks") as usize);
        }
    }
}

/// Credit travels with a body from ASGI admission until written or dropped.
#[derive(Debug)]
pub(crate) struct ResponseBytePermit {
    pool: Arc<Capacity>,
    credit: Credit,
}

#[derive(Debug)]
enum Credit {
    Bytes(u32),
    Prefix(u32),
    // Clamping loses the length. Never return credit partway through an
    // oversized body: that would admit a second such body behind it.
    WholeBody,
}

impl ResponseBytePermit {
    pub(crate) fn valid_after(&self, prior: u32) -> bool {
        match self.credit {
            Credit::Prefix(n) => self.pool.fits_prefix(prior, n as usize),
            Credit::Bytes(_) | Credit::WholeBody => true,
        }
    }

    pub(crate) fn release_written(&mut self, len: usize) {
        match &mut self.credit {
            Credit::WholeBody => {},
            Credit::Bytes(n) => {
                let remaining = n.saturating_sub(u32::try_from(len).unwrap_or(u32::MAX));
                self.pool.release(*n, remaining);
                *n = remaining;
            },
            Credit::Prefix(n) => {
                let released = (*n).min(u32::try_from(len).unwrap_or(u32::MAX));
                if released != 0 {
                    self.pool.reserve.add_permits(released as usize);
                    *n = n.checked_sub(released).expect("bounded by remaining");
                }
            },
        }
    }
}

impl Drop for ResponseBytePermit {
    fn drop(&mut self) {
        match self.credit {
            Credit::WholeBody => self.pool.release(self.pool.total(), 0),
            Credit::Bytes(n) => self.pool.release(n, 0),
            Credit::Prefix(n) => {
                if n != 0 {
                    self.pool.reserve.add_permits(n as usize);
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use super::ResponseByteBudget;

    #[tokio::test]
    async fn waiting_full_body_leaves_prefix_credit_until_ordinary_capacity_is_free() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let ordinary = budget.try_acquire(8).unwrap().unwrap();
        let mut giant = std::pin::pin!(budget.acquire(17));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(giant.as_mut().poll(&mut cx).is_pending());
        // A slow prefix and a ready prefix can coexist. Returning the
        // short reply must not let it jump the ordinary FIFO.
        let slow = budget.acquire_body(4, 0).await.unwrap().unwrap();
        for _ in 0..3 {
            let short = budget.acquire_body(4, 0).await.unwrap().unwrap();
            assert_eq!(budget.available(), 0);
            drop(short);
        }
        drop(ordinary);
        assert!(giant.as_mut().poll(&mut cx).is_pending());
        budget.try_acquire(1).unwrap_err();
        drop(slow);
        let Poll::Ready(Ok(Some(mut held))) = giant.as_mut().poll(&mut cx) else {
            panic!("the full-budget waiter has priority")
        };
        held.release_written(16);
        assert_eq!(budget.available(), 0);
        drop(held);
        assert_eq!(budget.available(), 16);
    }

    #[tokio::test]
    async fn cancelled_split_acquisition_returns_both_parts() {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let ordinary = budget.try_acquire(8).unwrap();
        let prefix = budget.acquire_body(4, 0).await.unwrap();
        drop(ordinary);
        budget.try_acquire(16).unwrap_err();
        assert_eq!(budget.available(), 12);
        let mut blocked = Box::pin(budget.acquire(16));
        assert!(
            blocked
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(blocked);
        assert_eq!(budget.available(), 12);
        drop(prefix);
        let mut body = budget.try_acquire(16).unwrap().unwrap();
        body.release_written(3);
        assert_eq!(budget.available(), 3);
        budget.try_acquire(1).unwrap_err();
        let mut short = budget.acquire_body(3, 1).await.unwrap().unwrap();
        assert!(!short.valid_after(2));
        short.release_written(1);
        assert_eq!(budget.available(), 1);
        body.release_written(7);
        assert_eq!(budget.available(), 8);
        drop(short);
        drop(body);
        assert_eq!(budget.available(), 16);
    }

    #[rstest::rstest]
    #[case::ordinary(0)]
    #[case::reserve(1)]
    #[tokio::test]
    async fn short_waiter_can_resume_from_either_pool(#[case] release: usize) {
        let budget = ResponseByteBudget::with_prefix(16, 4);
        let mut held = [
            budget.try_acquire(8).unwrap(),
            budget.acquire_body(4, 0).await.unwrap(),
            budget.acquire_body(4, 0).await.unwrap(),
        ];
        let mut pending = std::pin::pin!(budget.acquire_body(4, 0));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        drop(held.get_mut(release).unwrap().take());
        assert!(matches!(
            pending.as_mut().poll(&mut cx),
            Poll::Ready(Ok(Some(_)))
        ));
        drop(held);
        assert_eq!(budget.available(), 16);
    }

    #[tokio::test]
    async fn an_oversized_body_holds_the_whole_budget_until_it_is_written() {
        // The charge is clamped to the capacity, so releasing it one-for-one
        // returned everything after the first `capacity` bytes and left the
        // rest of the body queued against a fully available budget -- the next
        // body was then admitted for `capacity` bytes of drain while adding a
        // whole body to the queue.
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(640)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 0);

        credit.release_written(64);
        assert_eq!(
            budget.available(),
            0,
            "an oversized body's charge says nothing about its length, so no \
             part of it can be earned back mid-body"
        );

        credit.release_written(576);
        assert_eq!(
            budget.available(),
            0,
            "still not while the body is in flight"
        );

        drop(credit);
        assert_eq!(
            budget.available(),
            64,
            "the charge returns when the body is written or abandoned"
        );
    }

    #[tokio::test]
    async fn an_enormous_body_is_bounded_like_any_other() {
        // Lengths past u32 must not be clamped into an early release: a
        // hundreds-of-gigabytes response is rare, not a special case.
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(300 * 1024 * 1024 * 1024)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 0);

        credit.release_written(64 * 1024 * 1024 * 1024);
        assert_eq!(
            budget.available(),
            0,
            "writing more bytes than the whole budget must not free it"
        );

        drop(credit);
        assert_eq!(budget.available(), 64);
    }

    #[tokio::test]
    async fn a_body_within_the_budget_still_releases_one_credit_per_byte() {
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(40)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 24);

        credit.release_written(10);
        assert_eq!(budget.available(), 34);
        credit.release_written(30);
        assert_eq!(budget.available(), 64);
    }
}
