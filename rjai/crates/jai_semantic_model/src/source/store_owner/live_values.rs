//! Nonblocking by-ID reads of an owner's immutable canonical value records.
//! The store lease remains the only writer and the source of snapshot cuts.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::{ConstId, ConstantValue, SemanticSourceStores, Type, TypeId};

const FIRST_SEGMENT: usize = 64;
// Slot numbers are in the lower half of a u32. Geometric segments cover that
// range with a small fixed directory and no movement of installed cells.
const SEGMENTS: usize = u32::BITS as usize - FIRST_SEGMENT.ilog2() as usize;

type Segment<T> = Box<[OnceLock<Arc<T>>]>;

struct ValueLog<T> {
    segments: [OnceLock<Segment<T>>; SEGMENTS],
}

impl<T> Default for ValueLog<T> {
    fn default() -> Self {
        Self {
            segments: std::array::from_fn(|_| OnceLock::new()),
        }
    }
}

impl<T> ValueLog<T> {
    fn locate(index: u32) -> (usize, usize, usize) {
        let index = index as usize;
        let level = (index / FIRST_SEGMENT + 1).ilog2() as usize;
        let width = FIRST_SEGMENT << level;
        let base = width - FIRST_SEGMENT;
        (level, index - base, width)
    }

    fn get(&self, index: u32) -> Option<Arc<T>> {
        let (level, offset, _) = Self::locate(index);
        self.segments[level].get()?[offset].get().cloned()
    }

    fn append(&self, index: u32, record: Arc<T>) {
        let (level, offset, width) = Self::locate(index);
        let segment = self.segments[level]
            .get_or_init(|| std::iter::repeat_with(OnceLock::new).take(width).collect());
        assert!(
            segment[offset].set(record).is_ok(),
            "a live value record changed"
        );
    }
}

/// A read index over the *same* immutable record allocations as the store.
/// One release of the paired prefix ends publishes a complete writer lease:
/// no reader can observe half an alias knot or the start of a mixed batch.
#[derive(Default)]
pub(super) struct LiveValueRecords {
    cut: AtomicU64,
    types: ValueLog<Type>,
    constants: ValueLog<ConstantValue>,
    #[cfg(any(test, feature = "test-fixtures"))]
    fixture: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for LiveValueRecords {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveValueRecords")
            .field("cut", &self.cut.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl LiveValueRecords {
    pub(super) fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        let end = (self.cut.load(Ordering::Acquire) >> 32) as u32;
        if id.0 < end {
            self.types.get(id.0)
        } else {
            None
        }
    }

    pub(super) fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        let index = id.interned_index()?;
        let end = self.cut.load(Ordering::Acquire) as u32;
        if index < end {
            self.constants.get(index)
        } else {
            None
        }
    }

    /// Raw fixtures are the only live backing that can replace an ID's record.
    pub(super) fn is_canonical_read_backing(&self) -> bool {
        #[cfg(any(test, feature = "test-fixtures"))]
        {
            !self.raw_fixture()
        }
        #[cfg(not(any(test, feature = "test-fixtures")))]
        {
            true
        }
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(super) fn disable_for_fixture(&self) {
        self.fixture.store(true, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(super) fn raw_fixture(&self) -> bool {
        self.fixture.load(Ordering::Relaxed)
    }

    /// Only the exclusive store writer may advance the cut. Incomplete writes
    /// never install records into the published log.
    pub(super) fn publish(&self, stores: &SemanticSourceStores) {
        #[cfg(any(test, feature = "test-fixtures"))]
        if self.raw_fixture() {
            return;
        }
        let before = self.cut.load(Ordering::Relaxed);
        let types = stores.types.record_cut() as u32;
        let constants = stores.constants.record_cut() as u32;
        let ends = (u64::from(types) << 32) | u64::from(constants);
        if ends == before {
            return;
        }
        let old_types = (before >> 32) as u32;
        let old_constants = before as u32;
        assert!(
            types >= old_types && constants >= old_constants,
            "live value cut went backwards"
        );
        assert!(
            types.max(constants) <= jai_base::PRIVATE_SEMANTIC_RECORD_BIT,
            "a live writer allocated a private ID"
        );
        for id in old_types..types {
            let record = stores
                .types
                .get_shared(TypeId(id))
                .expect("dense live type slots");
            self.types.append(id, record);
        }
        for id in old_constants..constants {
            let record = stores
                .constants
                .get_shared(ConstId::Interned(id))
                .expect("dense live constant slots");
            self.constants.append(id, record);
        }
        self.cut.store(ends, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        NominalDefinitionIdentity, PrimitiveType, RecursivePointerAlias, SemanticStoreOwner,
    };

    #[test]
    fn value_log_preserves_slots_across_segment_edges() {
        let log = ValueLog::default();
        for id in [63, 64, 191, 192, 447, 448, 32767, 32768] {
            let record = Arc::new(id);
            log.append(id, Arc::clone(&record));
            assert!(Arc::ptr_eq(&log.get(id).unwrap(), &record));
        }
        assert!(log.get(17).is_none());
    }

    #[test]
    fn live_value_reader_does_not_wait_or_observe_a_partial_writer_lease() {
        let owner = SemanticStoreOwner::new();
        let scalar = owner.intern_type(Type::Primitive(PrimitiveType::S32));
        let before = owner.snapshot();
        let [NominalDefinitionIdentity::Source(identity)] =
            crate::test_support::source_nominal_identities([91; 32])
        else {
            unreachable!()
        };
        let mut writer = owner.write();
        let root = writer.intern_type(RecursivePointerAlias {
            identity,
            name: "Live_Knot".into(),
            depth: std::num::NonZeroU32::new(4).unwrap(),
        });
        let value = writer.intern_constant(ConstantValue::Type(root));
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let owner = &owner;
            scope.spawn(move || {
                send.send((
                    owner.current_type(scalar),
                    owner.current_type(root),
                    owner.current_constant(value),
                ))
                .unwrap();
            });
            let observed = receive.recv_timeout(std::time::Duration::from_secs(8));
            drop(writer);
            let (existing, pending_type, pending_constant) =
                observed.expect("a live value read waited on the writer");
            assert!(Arc::ptr_eq(
                &existing.unwrap(),
                &before.types().get_shared(scalar).unwrap()
            ));
            assert!(pending_type.is_none() && pending_constant.is_none());
        });
        let mut id = root;
        for _ in 0..4 {
            id = owner.current_type(id).unwrap().pointer_parts().unwrap().0;
        }
        assert_eq!(id, root);
        assert_eq!(
            owner.current_constant(value).as_deref(),
            Some(&ConstantValue::Type(root))
        );
        assert!(before.types().get(root).is_none() && before.constants().get(value).is_none());
    }

    #[test]
    fn unwind_keeps_the_last_committed_value_cut() {
        let owner = SemanticStoreOwner::new();
        let committed = owner.intern_constant(ConstantValue::Integer(3.into()));
        let mut abandoned = committed;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut writer = owner.write();
            abandoned = writer.intern_constant(ConstantValue::Integer(17.into()));
            panic!("abandon the current writer");
        }));
        assert!(result.is_err());
        assert_ne!(abandoned, committed);
        assert!(owner.current_constant(abandoned).is_none());
        assert_eq!(
            owner.current_constant(committed).as_deref(),
            Some(&ConstantValue::Integer(3.into()))
        );
        assert!(matches!(
            owner.try_write(),
            Err(crate::SemanticStoreWriteRefusal::OwnerPoisoned)
        ));
    }
}
