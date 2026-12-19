use super::*;

#[derive(Clone, Debug, Default)]
pub(super) struct AggregateAllocations(Arc<[Arc<AggregateDef>]>);

impl AggregateAllocations {
    pub(super) fn new(mut records: Vec<Arc<AggregateDef>>) -> Self {
        records.sort_unstable_by_key(|record| Arc::as_ptr(record).addr());
        records.dedup_by(|a, b| Arc::ptr_eq(a, b));
        Self(records.into())
    }

    pub(super) fn contains(&self, record: &AggregateDef) -> bool {
        self.0
            .binary_search_by_key(&std::ptr::from_ref(record).addr(), |item| {
                Arc::as_ptr(item).addr()
            })
            .is_ok()
    }
}

impl Deref for AggregateAllocations {
    type Target = [Arc<AggregateDef>];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// Branches split on the highest differing ID bit. Descending split bits bound
// a path to 32 branches; only the leaf's retained allocations grant coverage.
#[derive(Clone, Debug)]
enum AggregateCoverageNode {
    Leaf {
        id: AggregateId,
        allocations: AggregateAllocations,
    },
    Branch {
        representative: AggregateId,
        bit: std::num::NonZeroU32,
        left: Arc<Self>,
        right: Arc<Self>,
    },
}

impl AggregateCoverageNode {
    fn representative(&self) -> AggregateId {
        match self {
            Self::Leaf { id, .. } => *id,
            Self::Branch { representative, .. } => *representative,
        }
    }

    fn allocations(&self, id: AggregateId) -> Option<&AggregateAllocations> {
        let mut node = self;
        loop {
            match node {
                Self::Leaf {
                    id: existing,
                    allocations,
                } => return (*existing == id).then_some(allocations),
                Self::Branch {
                    bit, left, right, ..
                } => node = if id.0 & bit.get() == 0 { left } else { right },
            }
        }
    }

    fn insert(node: &mut Arc<Self>, id: AggregateId, allocations: AggregateAllocations) -> bool {
        let representative = node.representative();
        let bit = (representative.0 ^ id.0).checked_ilog2().map(|shift| {
            std::num::NonZeroU32::new(1 << shift).expect("a differing ID bit is nonzero")
        });
        if let Some(bit) = bit
            && match node.as_ref() {
                Self::Leaf { .. } => true,
                Self::Branch { bit: current, .. } => bit > *current,
            }
        {
            let previous = Arc::clone(node);
            let next = Arc::new(Self::Leaf { id, allocations });
            let (left, right) = if id.0 & bit.get() == 0 {
                (next, previous)
            } else {
                (previous, next)
            };
            *node = Arc::new(Self::Branch {
                representative,
                bit,
                left,
                right,
            });
            return true;
        }
        match Arc::make_mut(node) {
            Self::Leaf {
                id: existing,
                allocations: previous,
            } => {
                debug_assert_eq!(*existing, id);
                *previous = allocations;
                false
            },
            Self::Branch {
                bit, left, right, ..
            } => Self::insert(
                if id.0 & bit.get() == 0 { left } else { right },
                id,
                allocations,
            ),
        }
    }

    fn for_each(&self, visitor: &mut impl FnMut(AggregateId, &AggregateAllocations)) {
        match self {
            Self::Leaf { id, allocations } => visitor(*id, allocations),
            Self::Branch { left, right, .. } => {
                left.for_each(visitor);
                right.for_each(visitor);
            },
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct AggregateCoverage {
    root: Option<Arc<AggregateCoverageNode>>,
    aggregate_count: usize,
    aggregate_filter: u64,
}

impl AggregateCoverage {
    pub(super) fn aggregate_count(&self) -> usize {
        self.aggregate_count
    }

    pub(super) fn insert(&mut self, record: Arc<AggregateDef>) {
        let Some(previous) = self.allocations(record.id) else {
            self.insert_allocations(record.id, AggregateAllocations(Arc::new([record])));
            return;
        };
        let Err(index) = previous.binary_search_by_key(&Arc::as_ptr(&record).addr(), |item| {
            Arc::as_ptr(item).addr()
        }) else {
            return;
        };
        let mut records = previous.to_vec();
        let id = record.id;
        records.insert(index, record);
        self.insert_allocations(id, AggregateAllocations(records.into()));
    }

    pub(super) fn allocations(&self, id: AggregateId) -> Option<&AggregateAllocations> {
        self.root.as_ref().and_then(|node| node.allocations(id))
    }

    pub(super) fn contains(&self, id: AggregateId, record: &AggregateDef) -> bool {
        // The filter only rejects misses; authority still requires a retained allocation.
        self.aggregate_filter & Self::filter_bit(id) != 0
            && self
                .allocations(id)
                .is_some_and(|records| records.contains(record))
    }

    pub(super) fn extend(&mut self, other: &Self) {
        let Some(root) = &other.root else {
            return;
        };
        if self
            .root
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, root))
        {
            return;
        }
        root.for_each(&mut |id, records| match self.allocations(id) {
            None => self.insert_allocations(id, records.clone()),
            Some(previous) if Arc::ptr_eq(&previous.0, &records.0) => {},
            Some(_) => {
                for record in records.iter() {
                    self.insert(Arc::clone(record));
                }
            },
        });
    }

    fn insert_allocations(&mut self, id: AggregateId, allocations: AggregateAllocations) {
        self.aggregate_filter |= Self::filter_bit(id);
        if let Some(root) = &mut self.root {
            self.aggregate_count +=
                usize::from(AggregateCoverageNode::insert(root, id, allocations));
        } else {
            self.root = Some(Arc::new(AggregateCoverageNode::Leaf { id, allocations }));
            self.aggregate_count = 1;
        }
    }

    fn filter_bit(id: AggregateId) -> u64 {
        1 << (id.0 % u64::BITS)
    }
}
