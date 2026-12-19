use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{FileId, SourceRevision};

thread_local! {
    static ACTIVE_BUILD_COUNTERS: RefCell<Vec<BuildCounters>> = const { RefCell::new(Vec::new()) };
    static ACTIVE_OWNER_COUNTERS: RefCell<Vec<ActiveOwnerCounters>> = const { RefCell::new(Vec::new()) };
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(usize)]
pub enum BuildWorld {
    #[default]
    Shared,
    Host,
    Target,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(usize)]
pub enum BuildPhase {
    #[default]
    Driver,
    SourcePreparation,
    Hir,
    Imports,
    SemanticFacts,
    Jir,
    Comptime,
    NativeLowering,
    LlvmText,
    LlvmParse,
    LlvmObject,
    Link,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BuildCounterOwner {
    pub world: BuildWorld,
    pub phase: BuildPhase,
}

impl BuildCounterOwner {
    pub const fn new(world: BuildWorld, phase: BuildPhase) -> Self {
        Self { world, phase }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum BuildCounter {
    HirLowerings,
    ImportMembershipComparisons,
    StoreCaptures,
    /// Image-construction attempts, including refusals.
    ImageConstructions,
    /// Attempts to build shared source-member facets for an aggregate revision.
    SourceFacetBuilds,
    /// Source-member publications visited while building facets.
    SourceFacetEntries,
    RecordReadTrackerConstructions,
    InternHits,
    InternKeyWidthBytes,
    FingerprintCalls,
    FingerprintBytesHashed,
    RequestedFacts,
    EmittedBodies,
    EmittedSpecializations,
    RequiredCompileTimeProducerExecutions,
    LlvmTextBytes,
    LlvmParsePhases,
    LlvmObjectPhases,
    LinkPhases,
}

impl BuildCounter {
    pub const ALL: [Self; 19] = [
        Self::HirLowerings,
        Self::ImportMembershipComparisons,
        Self::StoreCaptures,
        Self::ImageConstructions,
        Self::SourceFacetBuilds,
        Self::SourceFacetEntries,
        Self::RecordReadTrackerConstructions,
        Self::InternHits,
        Self::InternKeyWidthBytes,
        Self::FingerprintCalls,
        Self::FingerprintBytesHashed,
        Self::RequestedFacts,
        Self::EmittedBodies,
        Self::EmittedSpecializations,
        Self::RequiredCompileTimeProducerExecutions,
        Self::LlvmTextBytes,
        Self::LlvmParsePhases,
        Self::LlvmObjectPhases,
        Self::LinkPhases,
    ];

    const COUNT: usize = Self::ALL.len();

    pub const fn name(self) -> &'static str {
        match self {
            Self::HirLowerings => "HIR-lowerings",
            Self::ImportMembershipComparisons => "import-membership-comparisons",
            Self::StoreCaptures => "store-captures",
            Self::ImageConstructions => "image-constructions",
            Self::SourceFacetBuilds => "source-facet-builds",
            Self::SourceFacetEntries => "source-facet-entries",
            Self::RecordReadTrackerConstructions => "record-read-tracker-constructions",
            Self::InternHits => "intern-hits",
            Self::InternKeyWidthBytes => "intern-key-width-bytes",
            Self::FingerprintCalls => "fingerprint-calls",
            Self::FingerprintBytesHashed => "fingerprint-bytes-hashed",
            Self::RequestedFacts => "requested-facts",
            Self::EmittedBodies => "emitted-bodies",
            Self::EmittedSpecializations => "emitted-specializations",
            Self::RequiredCompileTimeProducerExecutions => {
                "required-compile-time-producer-executions"
            },
            Self::LlvmTextBytes => "LLVM-text-bytes",
            Self::LlvmParsePhases => "LLVM-parse-phases",
            Self::LlvmObjectPhases => "LLVM-object-phases",
            Self::LinkPhases => "link-phases",
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct BuildSourceKey {
    pub source_path: Arc<str>,
    pub file: FileId,
    pub revision: SourceRevision,
    /// Build-local ID for the exact HIR conditional environment; `None` for
    /// parsing, which is independent of that environment.
    pub environment_id: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum BuildSourceCounter {
    FreshParse,
    AdoptedParse,
    HirLowering,
}

#[derive(Clone, PartialEq, Eq)]
pub struct BuildSourceCounts {
    pub owner: BuildCounterOwner,
    pub key: BuildSourceKey,
    pub fresh_parses: u64,
    pub adopted_parses: u64,
    pub hir_lowerings: u64,
}

impl BuildSourceCounts {
    fn add(&mut self, counter: BuildSourceCounter, amount: u64) {
        match counter {
            BuildSourceCounter::FreshParse => self.fresh_parses += amount,
            BuildSourceCounter::AdoptedParse => self.adopted_parses += amount,
            BuildSourceCounter::HirLowering => self.hir_lowerings += amount,
        }
    }

    fn merge(&mut self, other: &Self) {
        self.fresh_parses += other.fresh_parses;
        self.adopted_parses += other.adopted_parses;
        self.hir_lowerings += other.hir_lowerings;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BuildCounterValues {
    counts: [u64; BuildCounter::COUNT],
}

impl Default for BuildCounterValues {
    fn default() -> Self {
        Self {
            counts: [0; BuildCounter::COUNT],
        }
    }
}

impl BuildCounterValues {
    pub fn get(&self, counter: BuildCounter) -> u64 {
        self.counts[counter as usize]
    }

    fn add(&mut self, counter: BuildCounter, amount: u64) {
        self.counts[counter as usize] += amount;
    }

    fn is_zero(&self) -> bool {
        self.counts.iter().all(|count| *count == 0)
    }

    fn merge(&mut self, other: Self) {
        for (count, other_count) in self.counts.iter_mut().zip(other.counts) {
            *count += other_count;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BuildCounterBucket {
    pub owner: BuildCounterOwner,
    pub values: BuildCounterValues,
}

struct ActiveOwnerCounters {
    collector_depth: usize,
    owner: BuildCounterOwner,
    values: BuildCounterValues,
}

#[derive(Clone, Default)]
pub struct BuildCounterSnapshot {
    buckets: Vec<BuildCounterBucket>,
    source_counts: Vec<BuildSourceCounts>,
}

impl BuildCounterSnapshot {
    pub fn buckets(&self) -> &[BuildCounterBucket] {
        &self.buckets
    }

    pub fn source_counts(&self) -> &[BuildSourceCounts] {
        &self.source_counts
    }

    fn bucket_mut(&mut self, owner: BuildCounterOwner) -> &mut BuildCounterBucket {
        if let Some(index) = self.buckets.iter().position(|bucket| bucket.owner == owner) {
            return &mut self.buckets[index];
        }
        self.buckets.push_mut(BuildCounterBucket {
            owner,
            values: BuildCounterValues::default(),
        })
    }
}

/// Detailed, build-local work counts. Callers keep hot-loop totals in local
/// integers, then add them here at the owning phase boundary.
#[derive(Default)]
pub struct BuildCounters {
    buckets: Vec<BuildCounterBucket>,
    source_counts: BTreeMap<(BuildCounterOwner, BuildSourceKey), BuildSourceCounts>,
    owner_stack: Vec<BuildCounterOwner>,
    next_environment_id: u64,
}

impl BuildCounters {
    /// Activate this workspace's local counters on the current thread.
    ///
    /// Nested builds install their own collector and restore the caller's
    /// collector on return, including during unwinding.
    pub fn with_active<R>(&mut self, operation: impl FnOnce() -> R) -> R {
        let counters = std::mem::take(self);
        ACTIVE_BUILD_COUNTERS.with(|active| active.borrow_mut().push(counters));
        let guard = ActiveCountersGuard { destination: self };
        let result = operation();
        drop(guard);
        result
    }

    pub fn with_current_owner<R>(owner: BuildCounterOwner, operation: impl FnOnce() -> R) -> R {
        let collector_depth = ACTIVE_BUILD_COUNTERS.with(|active| {
            let mut active = active.borrow_mut();
            let collector_depth = active.len();
            if let Some(counters) = active.last_mut() {
                counters.owner_stack.push(owner);
                Some(collector_depth)
            } else {
                None
            }
        });
        if let Some(collector_depth) = collector_depth {
            ACTIVE_OWNER_COUNTERS.with(|frames| {
                frames.borrow_mut().push(ActiveOwnerCounters {
                    collector_depth,
                    owner,
                    values: BuildCounterValues::default(),
                });
            });
        }
        let guard = ActiveOwnerGuard {
            owner,
            collector_depth,
        };
        let result = operation();
        drop(guard);
        result
    }

    pub fn with_current_world<R>(world: BuildWorld, operation: impl FnOnce() -> R) -> R {
        let phase = Self::active_owner().map_or(BuildPhase::Driver, |owner| owner.phase);
        Self::with_current_owner(BuildCounterOwner::new(world, phase), operation)
    }

    pub fn with_current_phase<R>(phase: BuildPhase, operation: impl FnOnce() -> R) -> R {
        let world = Self::active_owner().map_or(BuildWorld::Shared, |owner| owner.world);
        Self::with_current_owner(BuildCounterOwner::new(world, phase), operation)
    }

    pub fn is_active() -> bool {
        ACTIVE_BUILD_COUNTERS.with(|active| !active.borrow().is_empty())
    }

    pub fn add_current(counter: BuildCounter, amount: u64) {
        if amount == 0 {
            return;
        }
        let collector_depth = ACTIVE_BUILD_COUNTERS.with(|active| active.borrow().len());
        if collector_depth == 0 {
            return;
        }
        let accumulated = ACTIVE_OWNER_COUNTERS.with(|frames| {
            let mut frames = frames.borrow_mut();
            if let Some(frame) = frames
                .last_mut()
                .filter(|frame| frame.collector_depth == collector_depth)
            {
                frame.values.add(counter, amount);
                true
            } else {
                false
            }
        });
        if !accumulated {
            ACTIVE_BUILD_COUNTERS.with(|active| {
                if let Some(counters) = active.borrow_mut().last_mut() {
                    counters.add(counter, amount);
                }
            });
        }
    }

    pub fn add_current_source(key: BuildSourceKey, counter: BuildSourceCounter, amount: u64) {
        ACTIVE_BUILD_COUNTERS.with(|active| {
            if let Some(counters) = active.borrow_mut().last_mut() {
                counters.add_source(key, counter, amount);
            }
        });
    }

    pub fn next_source_environment_id() -> u64 {
        ACTIVE_BUILD_COUNTERS.with(|active| {
            let mut active = active.borrow_mut();
            let Some(counters) = active.last_mut() else {
                return 0;
            };
            let id = counters.next_environment_id;
            counters.next_environment_id = counters
                .next_environment_id
                .checked_add(1)
                .expect("build source-environment identity space exhausted");
            id
        })
    }

    /// Merge worker-local counts after its work has joined.
    pub fn merge_current(counters: &Self) {
        ACTIVE_BUILD_COUNTERS.with(|active| {
            if let Some(active) = active.borrow_mut().last_mut() {
                active.merge(counters);
            }
        });
    }

    pub fn current_snapshot() -> Option<BuildCounterSnapshot> {
        let (collector_depth, mut snapshot) = ACTIVE_BUILD_COUNTERS.with(|active| {
            let active = active.borrow();
            Some((active.len(), active.last()?.snapshot()))
        })?;
        ACTIVE_OWNER_COUNTERS.with(|frames| {
            for frame in frames
                .borrow()
                .iter()
                .filter(|frame| frame.collector_depth == collector_depth && !frame.values.is_zero())
            {
                snapshot.bucket_mut(frame.owner).values.merge(frame.values);
            }
        });
        Some(snapshot)
    }

    /// Snapshot and clear accumulated counts while retaining active owner scopes.
    pub fn take_current_snapshot() -> Option<BuildCounterSnapshot> {
        ACTIVE_BUILD_COUNTERS.with(|active| {
            let mut active = active.borrow_mut();
            let collector_depth = active.len();
            let counters = active.last_mut()?;
            ACTIVE_OWNER_COUNTERS.with(|frames| {
                for frame in frames
                    .borrow_mut()
                    .iter_mut()
                    .filter(|frame| frame.collector_depth == collector_depth)
                {
                    if frame.values != BuildCounterValues::default() {
                        counters.bucket_mut(frame.owner).values.merge(frame.values);
                        frame.values = BuildCounterValues::default();
                    }
                }
            });
            Some(BuildCounterSnapshot {
                buckets: std::mem::take(&mut counters.buckets),
                source_counts: std::mem::take(&mut counters.source_counts)
                    .into_values()
                    .collect(),
            })
        })
    }

    pub fn with_owner<R>(
        &mut self,
        owner: BuildCounterOwner,
        operation: impl FnOnce(&mut Self) -> R,
    ) -> R {
        self.owner_stack.push(owner);
        let result = operation(self);
        let popped = self.owner_stack.pop();
        debug_assert_eq!(popped, Some(owner));
        result
    }

    pub fn add(&mut self, counter: BuildCounter, amount: u64) {
        if amount == 0 {
            return;
        }
        let owner = self.current_owner();
        self.bucket_mut(owner).values.add(counter, amount);
    }

    pub fn add_source(&mut self, key: BuildSourceKey, counter: BuildSourceCounter, amount: u64) {
        if amount == 0 {
            return;
        }
        let owner = self.current_owner();
        self.source_counts
            .entry((owner, key.clone()))
            .and_modify(|counts| counts.add(counter, amount))
            .or_insert_with(|| {
                let mut counts = BuildSourceCounts {
                    owner,
                    key,
                    fresh_parses: 0,
                    adopted_parses: 0,
                    hir_lowerings: 0,
                };
                counts.add(counter, amount);
                counts
            });
    }

    /// Merge a worker-local counter set at its join or phase boundary.
    pub fn merge(&mut self, other: &Self) {
        for bucket in &other.buckets {
            self.bucket_mut(bucket.owner).values.merge(bucket.values);
        }
        for (key, counts) in &other.source_counts {
            self.source_counts
                .entry(key.clone())
                .and_modify(|existing| existing.merge(counts))
                .or_insert_with(|| counts.clone());
        }
    }

    pub fn buckets(&self) -> &[BuildCounterBucket] {
        &self.buckets
    }

    pub fn source_counts(&self) -> impl Iterator<Item = &BuildSourceCounts> {
        self.source_counts.values()
    }

    pub fn snapshot(&self) -> BuildCounterSnapshot {
        BuildCounterSnapshot {
            buckets: self.buckets.clone(),
            source_counts: self.source_counts.values().cloned().collect(),
        }
    }

    fn current_owner(&self) -> BuildCounterOwner {
        self.owner_stack
            .last()
            .copied()
            .unwrap_or_else(|| BuildCounterOwner::new(BuildWorld::Shared, BuildPhase::Driver))
    }

    fn active_owner() -> Option<BuildCounterOwner> {
        ACTIVE_BUILD_COUNTERS.with(|active| {
            active
                .borrow()
                .last()
                .and_then(|counters| counters.owner_stack.last().copied())
        })
    }

    fn bucket_mut(&mut self, owner: BuildCounterOwner) -> &mut BuildCounterBucket {
        if let Some(index) = self.buckets.iter().position(|bucket| bucket.owner == owner) {
            return &mut self.buckets[index];
        }
        self.buckets.push_mut(BuildCounterBucket {
            owner,
            values: BuildCounterValues::default(),
        })
    }
}

struct ActiveCountersGuard<'a> {
    destination: &'a mut BuildCounters,
}

impl Drop for ActiveCountersGuard<'_> {
    fn drop(&mut self) {
        let counters = ACTIVE_BUILD_COUNTERS.with(|active| {
            active
                .borrow_mut()
                .pop()
                .expect("an active counter scope retains its collector")
        });
        *self.destination = counters;
    }
}

struct ActiveOwnerGuard {
    owner: BuildCounterOwner,
    collector_depth: Option<usize>,
}

impl Drop for ActiveOwnerGuard {
    fn drop(&mut self) {
        if let Some(collector_depth) = self.collector_depth {
            let frame = ACTIVE_OWNER_COUNTERS.with(|frames| {
                let frame = frames
                    .borrow_mut()
                    .pop()
                    .expect("an active owner scope retains its local counters");
                debug_assert_eq!(frame.collector_depth, collector_depth);
                debug_assert_eq!(frame.owner, self.owner);
                frame
            });
            ACTIVE_BUILD_COUNTERS.with(|active| {
                let mut active = active.borrow_mut();
                let counters = active
                    .last_mut()
                    .expect("an active owner scope retains its collector");
                let owner = counters.owner_stack.pop();
                debug_assert_eq!(owner, Some(self.owner));
                if !frame.values.is_zero() {
                    counters.bucket_mut(self.owner).values.merge(frame.values);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_boundary_counts() {
        let owner = BuildCounterOwner::new(BuildWorld::Host, BuildPhase::SemanticFacts);
        let mut first = BuildCounters::default();
        first.with_owner(owner, |counters| {
            counters.add(BuildCounter::RequestedFacts, 3);
        });

        let mut worker = BuildCounters::default();
        worker.with_owner(owner, |counters| {
            counters.add(BuildCounter::RequestedFacts, 5);
        });
        first.merge(&worker);

        let values = first.buckets()[0].values;
        assert_eq!(values.get(BuildCounter::RequestedFacts), 8);
    }

    #[test]
    fn nested_owners_attribute_exclusively_and_restore_the_parent() {
        let host = BuildCounterOwner::new(BuildWorld::Host, BuildPhase::Comptime);
        let target = BuildCounterOwner::new(BuildWorld::Target, BuildPhase::LlvmText);
        let mut counters = BuildCounters::default();
        counters.with_owner(host, |counters| {
            counters.add(BuildCounter::RequiredCompileTimeProducerExecutions, 1);
            counters.with_owner(target, |counters| {
                counters.add(BuildCounter::LlvmTextBytes, 4096);
            });
            counters.add(BuildCounter::RequiredCompileTimeProducerExecutions, 2);
        });

        assert_eq!(
            counters
                .buckets()
                .iter()
                .find(|bucket| bucket.owner == host)
                .unwrap()
                .values
                .get(BuildCounter::RequiredCompileTimeProducerExecutions),
            3
        );
        assert_eq!(
            counters
                .buckets()
                .iter()
                .find(|bucket| bucket.owner == target)
                .unwrap()
                .values
                .get(BuildCounter::LlvmTextBytes),
            4096
        );
        assert!(
            counters.buckets().iter().all(|bucket| bucket.owner
                != BuildCounterOwner::new(BuildWorld::Host, BuildPhase::LlvmText))
        );
    }

    #[test]
    fn source_counts_keep_revision_and_environment_dimensions_when_merged() {
        let owner = BuildCounterOwner::new(BuildWorld::Host, BuildPhase::Hir);
        let key = BuildSourceKey {
            source_path: Arc::from("source.jai"),
            file: FileId(3),
            revision: SourceRevision(7),
            environment_id: Some(9),
        };
        let mut first = BuildCounters::default();
        first.with_owner(owner, |counters| {
            counters.add_source(key.clone(), BuildSourceCounter::FreshParse, 1);
            counters.add_source(key.clone(), BuildSourceCounter::HirLowering, 2);
            counters.add_source(
                BuildSourceKey {
                    environment_id: Some(10),
                    ..key.clone()
                },
                BuildSourceCounter::HirLowering,
                1,
            );
        });
        let mut worker = BuildCounters::default();
        worker.with_owner(owner, |counters| {
            counters.add_source(key.clone(), BuildSourceCounter::AdoptedParse, 3);
        });
        first.merge(&worker);

        let mut source_counts = first.source_counts();
        let counts = source_counts
            .next()
            .expect("source work should be grouped by revision and environment");
        let second = source_counts
            .next()
            .expect("different HIR environments retain separate counts");
        assert!(source_counts.next().is_none());
        assert_eq!(counts.owner, owner);
        assert_eq!(counts.key.source_path.as_ref(), "source.jai");
        assert_eq!(counts.key.file, key.file);
        assert_eq!(counts.key.revision, key.revision);
        assert_eq!(counts.key.environment_id, key.environment_id);
        assert_eq!(counts.fresh_parses, 1);
        assert_eq!(counts.adopted_parses, 3);
        assert_eq!(counts.hir_lowerings, 2);
        assert_eq!(second.key.environment_id, Some(10));
        assert_eq!(second.hir_lowerings, 1);
    }

    #[test]
    fn nested_active_builds_restore_the_outer_owner_without_double_counting() {
        let host = BuildCounterOwner::new(BuildWorld::Host, BuildPhase::Comptime);
        let target = BuildCounterOwner::new(BuildWorld::Target, BuildPhase::LlvmText);
        let mut host_counters = BuildCounters::default();
        let mut target_counters = BuildCounters::default();

        host_counters.with_active(|| {
            BuildCounters::with_current_owner(host, || {
                BuildCounters::add_current(BuildCounter::RequiredCompileTimeProducerExecutions, 1);
                target_counters.with_active(|| {
                    BuildCounters::with_current_owner(target, || {
                        BuildCounters::add_current(BuildCounter::LlvmTextBytes, 4096);
                    });
                });
                BuildCounters::add_current(BuildCounter::RequiredCompileTimeProducerExecutions, 2);
            });
        });

        let host_bucket = host_counters
            .buckets()
            .iter()
            .find(|bucket| bucket.owner == host)
            .unwrap();
        let target_bucket = target_counters
            .buckets()
            .iter()
            .find(|bucket| bucket.owner == target)
            .unwrap();
        assert_eq!(
            host_bucket
                .values
                .get(BuildCounter::RequiredCompileTimeProducerExecutions),
            3
        );
        assert_eq!(target_bucket.values.get(BuildCounter::LlvmTextBytes), 4096);
        assert_eq!(
            host_counters
                .buckets()
                .iter()
                .map(|bucket| bucket.values.get(BuildCounter::LlvmTextBytes))
                .sum::<u64>(),
            0
        );
    }

    #[test]
    fn active_snapshot_flushes_current_phase_counts_and_keeps_later_work_separate() {
        let owner = BuildCounterOwner::new(BuildWorld::Target, BuildPhase::Imports);
        let mut counters = BuildCounters::default();
        let mut snapshots = Vec::new();

        counters.with_active(|| {
            BuildCounters::with_current_owner(owner, || {
                BuildCounters::add_current(BuildCounter::ImportMembershipComparisons, 4);
                snapshots.push(BuildCounters::take_current_snapshot().unwrap());
                BuildCounters::add_current(BuildCounter::ImportMembershipComparisons, 3);
                snapshots.push(BuildCounters::take_current_snapshot().unwrap());
            });
        });

        for (snapshot, expected) in snapshots.iter().zip([4, 3]) {
            let bucket = snapshot
                .buckets()
                .iter()
                .find(|bucket| bucket.owner == owner)
                .expect("the active phase count is visible in its snapshot");
            assert_eq!(
                bucket.values.get(BuildCounter::ImportMembershipComparisons),
                expected
            );
        }
        assert!(counters.buckets().is_empty());
    }
}
