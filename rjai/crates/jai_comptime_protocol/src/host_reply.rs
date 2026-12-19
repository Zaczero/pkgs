use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError, TryLockResult};

use crate::HostCompletion;

/// The in-process completion shared by a host wait, its provider, and the VM.
#[derive(Clone, Debug, Default)]
pub struct HostReplySlot(Arc<RwLock<Option<HostCompletion>>>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostReplyBusy;

impl HostReplySlot {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn same_slot(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Read completion without waiting for a provider or VM writer.
    pub fn try_read(&self) -> Result<RwLockReadGuard<'_, Option<HostCompletion>>, HostReplyBusy> {
        recover_completion_access(self.0.try_read())
    }

    /// Replace completion only when no provider or VM access is active.
    pub fn try_write(&self) -> Result<RwLockWriteGuard<'_, Option<HostCompletion>>, HostReplyBusy> {
        recover_completion_access(self.0.try_write())
    }
}

fn recover_completion_access<T>(result: TryLockResult<T>) -> Result<T, HostReplyBusy> {
    match result {
        Ok(completion) => Ok(completion),
        Err(TryLockError::WouldBlock) => Err(HostReplyBusy),
        // An unknown-outcome marker must remain observable after unwinding.
        Err(TryLockError::Poisoned(error)) => Ok(error.into_inner()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HostEffectResult;

    #[test]
    fn completion_crosses_threads_and_busy_access_never_waits() {
        let slot = HostReplySlot::new();
        let producer = slot.clone();
        let (ready, entered) = std::sync::mpsc::sync_channel(0);
        let (release, resume) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            let mut completion = producer.try_write().unwrap();
            *completion = Some(HostCompletion::Returned(Ok(HostEffectResult::Output {
                bytes_written: 37,
            })));
            ready.send(()).unwrap();
            resume.recv().unwrap();
        });
        entered.recv().unwrap();
        assert_eq!(slot.try_read().unwrap_err(), HostReplyBusy);
        assert_eq!(slot.try_write().unwrap_err(), HostReplyBusy);
        release.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(
            slot.try_read().unwrap().as_ref(),
            Some(&HostCompletion::Returned(Ok(HostEffectResult::Output {
                bytes_written: 37,
            })))
        );
    }

    #[test]
    fn unknown_outcome_survives_provider_unwind() {
        let slot = HostReplySlot::new();
        let producer = slot.clone();
        assert!(
            std::thread::spawn(move || {
                let mut completion = producer.try_write().unwrap();
                *completion = Some(HostCompletion::Unwound);
                panic!("provider interrupted after admission");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            slot.try_read().unwrap().as_ref(),
            Some(&HostCompletion::Unwound)
        );
    }
}
