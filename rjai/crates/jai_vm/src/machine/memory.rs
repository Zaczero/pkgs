//! The machine's address space: one arena holding run stacks and a heap.
//! Before native entry, tracked references mark reachable allocation metadata
//! foreign-writable without reading guest bytes. Native-use receipts retain
//! backing through the call or escaped callback result; a return does not prove
//! that native code discarded a pointer. Image placement, registration, and
//! failure cancellation share one memory transaction so another allocation
//! cannot invalidate a pending image reservation.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use jai_base::HashMap;
use jai_jir::{GlobalKey, StorageScopeId};
use jai_memory::{Arena, ArenaRepresentation, MemoryError, RawSpan, Representation};
use jai_semantic_model::{
    AllocationIdentity as ValueAllocationIdentity, AllocationReferenceKey, AllocationReservation,
};

use super::binder_inputs::ReadInterrupt;
use super::constants::DataPointerSlot;
use super::{Fault, GlobalStorage, ProgramBehaviorKind, ReferenceInterpretation};

mod capture;
mod channel;
pub(super) use channel::{ChannelPlace, ChannelRegistration};
mod compiler_data;
mod globals;
mod observation;
mod owner;
mod placement;
mod replies;
mod waits;
mod window;

pub(in crate::machine) use capture::FrozenAllocationSnapshot;
#[cfg(test)]
pub(crate) use capture::capture_data_image;
pub(crate) use capture::{
    CapturedDataImage, FrozenAllocationGraph, ImageBacking, ImageCaptureError, MetadataProjection,
    OrderedImageRoot, OrdinaryImageKind, OrdinaryImageValue, RetainedAllocationRoot,
    RetainedImageRoot, RetainedImageValue, StaticBinding, capture_data_image_ordered,
    retained_machine_extent,
};
pub use capture::{NativeCallableOccurrence, RetainedTargets};
pub(super) use capture::{placed_dependencies, procedure_dependencies};
pub(crate) use compiler_data::CompilerCaptureRoot;
pub(super) use compiler_data::CompilerDataDraft;
pub use compiler_data::{CompilerBacking, CompilerDataBinding, CompilerDataToken};
pub(super) use globals::{GlobalInitialValue, GlobalPlacement};
pub(in crate::machine) use observation::ObservationSegment;
pub(super) use owner::MemoryAccess;
pub use replies::WorkspaceMessages;

/// Addresses below this are never mapped; touching one is a null dereference.
const NULL_PAGE: u64 = 4096;
/// Each run's stack; the arena reserves address space without backing it,
/// so untouched stack pages cost nothing.
const STACK_BYTES: usize = 64 << 20;
/// Heap blocks up to this size come from power-of-two size classes.
const LARGEST_CLASS: u64 = 1 << 16;
const SMALLEST_CLASS_SHIFT: u32 = 4;

#[derive(Clone)]
pub(super) struct Memory(Arc<MemoryDomain>);

pub(super) struct MemoryDomain {
    identity: MemoryIdentity,
    // Foreign resources in state may access the mapping during destruction.
    state: Mutex<MemoryState>,
    // Monotone fast rejection only; `state` alone authenticates accesses.
    channel_floor: std::sync::atomic::AtomicU64,
    arena: Arc<Arena>,
}

/// Mapping custody for an issued descriptor root. It exposes neither mutable
/// memory nor execution services and does not imply descriptor readiness.
#[derive(Clone)]
pub(super) struct TypeRootCustody {
    _arena: Arc<Arena>,
}

/// A VM transaction serializes naturally aligned scalar accesses to private storage.
#[derive(Clone, Copy, Debug)]
pub(super) enum AtomicAccess<T> {
    Load,
    Store(T),
    CompareExchange { expected: T, desired: T },
}

impl MemoryDomain {
    pub(super) fn retain_type_root(
        &self,
        root: &StorageReference,
    ) -> Result<TypeRootCustody, Fault> {
        self.transact(|transaction| {
            if root.type_value_authority_in(transaction).is_none() {
                return Err(Fault::new(
                    "descriptor custody requires an issued live Type root",
                ));
            }
            Ok(TypeRootCustody {
                _arena: Arc::clone(&self.arena),
            })
        })
    }
}

const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Memory>();
    shared::<MemoryDomain>();
    shared::<MemoryAccess>();
    shared::<StorageReference>();
    shared::<ReturnedStackRoot>();
    shared::<NativeStorageUse>();
};

/// An uncommitted image extent inside one memory transaction.
#[must_use = "register the image storage or cancel within its memory transaction"]
struct BumpReservation {
    address: u64,
    size: u64,
    previous_bump: usize,
}

struct PendingStack {
    stack: Stack,
    pinned_frames: usize,
}

struct MemoryState {
    waiters: Vec<waits::Waiter>,
    arena: Arc<Arena>,
    /// Bump-owned addressable prefix. Arena owns only the immutable mapping.
    bump: usize,
    /// Exclusive limit of ordinary bump allocations; channel handles grow down.
    limit: usize,
    channels: BTreeMap<u64, channel::View>,
    /// Base address and whether the previous owner left retired native pins.
    free_stacks: Vec<(u64, bool)>,
    returned_stacks: BTreeMap<ReturnedStackIdentity, ReturnedStack>,
    pending_stacks: BTreeMap<u64, PendingStack>,
    /// Known allocation regions by base. Persistent image storage shares this
    /// index with allocator blocks but is not freeable through the allocator.
    blocks: BTreeMap<u64, AllocationBlock>,
    /// Address-ordered subset of live blocks bound to Compiler data. Retain
    /// exact identities so an address reused after retirement is not a candidate.
    compiler_blocks: BTreeMap<u64, AllocationIdentity>,
    /// Address lookup for nonempty native exposures, including ordinary frame
    /// roots. Unlike `blocks`, this grants no storage reference or capacity.
    /// Keep it until the last pin drains; empty roots can share a base.
    foreign_allocations: BTreeMap<u64, AllocationIdentity>,
    /// Freed blocks by size class (index = log2(class) - SMALLEST_CLASS_SHIFT).
    free_classes: Vec<Vec<u64>>,
    /// Freed blocks larger than every class, by exact size.
    free_large: BTreeMap<u64, Vec<u64>>,
    /// Whether the program has entered native code or bound external storage.
    /// Only then can a disjoint address name memory from a native provider.
    pub(super) foreign: bool,
    /// Exact compiler-issued non-data addresses that native code may store in
    /// typed pointer fields and capture may need to reconstruct.
    issued: BTreeMap<u64, Option<ReferenceInterpretation>>,
    facts: ArenaRepresentation<ReferenceInterpretation>,
    observations: Option<Box<observation::Observations>>,
    domain: Weak<MemoryDomain>,
    /// Only exact lifetime lookups, including every scalar window admission.
    /// Address order belongs to `blocks`; a reused address is not a lifetime.
    allocations: HashMap<AllocationIdentity, AllocationLifetime>,
    /// Disjoint nonempty retired frames, by start -> exclusive end. Stack
    /// placement skips these until the final native use releases the frame.
    retired_frames: BTreeMap<u64, u64>,
    /// Multiple zero-sized frames may share an address, including an endpoint.
    retired_points: BTreeMap<u64, usize>,
    /// Nonempty frames coalesced across 16-byte alignment padding.
    retired_pin_runs: BTreeMap<u64, u64>,
    #[cfg(test)]
    pin_run_insertions: usize,
    globals: HashMap<GlobalKey, GlobalStorage>,
    hosted_argv: Option<(Vec<Vec<u8>>, u64)>,
    retired: DeferredOwners,
}

type RetiredReferences = jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>;

// A scalar window ends at its first displacement. Only a compound edit or
// a non-reference owner needs queues. All three states move out as a unit
// before unlocking, with the same destruction order even on unwind.
#[derive(Default)]
enum DeferredOwners {
    #[default]
    Empty,
    References(RetiredReferences),
    Batch(Box<OwnerBatch>),
}

#[derive(Default)]
struct OwnerBatch {
    authorities: Vec<TypeValueAuthority>,
    // Transfer only the original boxes. Unboxing would move their entire
    // payload under the lock and deallocate its backing before unlocking.
    #[expect(clippy::vec_box, reason = "retain existing owners until after unlock")]
    attachments: Vec<Box<AllocationAttachments>>,
    references: Vec<RetiredReferences>,
    interpretations: Vec<ReferenceInterpretation>,
    globals: Vec<GlobalStorage>,
}

impl DeferredOwners {
    fn retire_references(&mut self, retired: RetiredReferences) -> bool {
        if retired.is_empty() {
            return false;
        }
        if matches!(self, Self::Empty) {
            *self = Self::References(retired);
        } else {
            self.batch().references.push(retired);
        }
        true
    }

    fn batch(&mut self) -> &mut OwnerBatch {
        if !matches!(self, Self::Batch(_)) {
            let mut owners = Box::<OwnerBatch>::default();
            if let Self::References(first) = std::mem::take(self) {
                owners.references.push(first);
            }
            *self = Self::Batch(owners);
        }
        let Self::Batch(owners) = self else {
            unreachable!()
        };
        owners
    }
}

struct MemoryTransaction<'a> {
    // Field order releases the mutex before destroying displaced resource owners,
    // including during unwinding.
    state: MutexGuard<'a, MemoryState>,
    retired: DeferredOwners,
    owner: &'a MemoryDomain,
}

impl Drop for MemoryTransaction<'_> {
    fn drop(&mut self) {
        if !matches!(self.state.retired, DeferredOwners::Empty) {
            self.retired = std::mem::take(&mut self.state.retired);
        }
    }
}

fn same_issued_reference(left: &ReferenceInterpretation, right: &ReferenceInterpretation) -> bool {
    match (left, right) {
        (ReferenceInterpretation::Procedure(left), ReferenceInterpretation::Procedure(right)) => {
            std::sync::Arc::ptr_eq(left.product(), right.product())
        },
        (
            ReferenceInterpretation::ForeignProcedure(left),
            ReferenceInterpretation::ForeignProcedure(right),
        ) => left.same_binding(right),
        (ReferenceInterpretation::Code(left), ReferenceInterpretation::Code(right)) => {
            left.value() == right.value()
        },
        _ => false,
    }
}

pub(super) fn interpreted_reference(
    value: &Representation<ReferenceInterpretation>,
    range: Range<usize>,
) -> Result<
    jai_memory::ReferenceObservation<'_, ReferenceInterpretation>,
    jai_memory::RepresentationError,
> {
    use jai_memory::ReferenceObservation::Complete;
    // Equivalent fragments may come from two aliases at exactly the same
    // address. Keep the strongest placement evidence regardless of lane order.
    let mut stronger = false;
    let observed = value.reference_with(range.clone(), |a, b, same, bytes| {
        if let (ReferenceInterpretation::Storage(a), ReferenceInterpretation::Storage(b)) = (a, b) {
            stronger |= b.carrier_log2 > a.carrier_log2;
        }
        equivalent_reference_fragments(a, b, same, bytes)
    })?;
    if stronger && matches!(observed, Complete(_)) {
        return Ok(Complete(
            value
                .interpretations(range)?
                .map(|(r, _)| r)
                .max_by_key(|r| r.storage().map(|s| s.carrier_log2))
                .expect("a complete split pointer has donors"),
        ));
    }
    Ok(observed)
}

// Donor issuance is not pointer identity. Matching lanes still
// require the original allocation generation, displacement and authority.
fn equivalent_reference_fragments(
    left: &ReferenceInterpretation,
    right: &ReferenceInterpretation,
    same_original: bool,
    bytes: &[u8],
) -> bool {
    let address = bytes.try_into().ok().map(u64::from_le_bytes);
    match (left, right) {
        (ReferenceInterpretation::Storage(left), ReferenceInterpretation::Storage(right)) => {
            left.same_allocation(right)
                && left.offset == right.offset
                && left.view_origin == right.view_origin
                && Some(left.address()) == address
        },
        (ReferenceInterpretation::Reflection(left), ReferenceInterpretation::Reflection(right)) => {
            left.storage.same_allocation(&right.storage)
                && left.storage.offset == right.storage.offset
                && Some(left.storage.address()) == address
                && left.record == right.record
                && left.kind == right.kind
        },
        (ReferenceInterpretation::Procedure(left), ReferenceInterpretation::Procedure(right)) => {
            std::sync::Arc::ptr_eq(left.product(), right.product())
                && left.value_key() == right.value_key()
                && left.source_signature() == right.source_signature()
        },
        (
            ReferenceInterpretation::ForeignProcedure(_),
            ReferenceInterpretation::ForeignProcedure(_),
        )
        | (ReferenceInterpretation::Code(_), ReferenceInterpretation::Code(_)) => {
            same_issued_reference(left, right)
        },
        (ReferenceInterpretation::NativePointer, ReferenceInterpretation::NativePointer)
        | (ReferenceInterpretation::OpaqueAddress, ReferenceInterpretation::OpaqueAddress)
        | (
            ReferenceInterpretation::UnavailableProcedure(_),
            ReferenceInterpretation::UnavailableProcedure(_),
        ) => same_original,
        _ => false,
    }
}

/// Bounds relative to an already established live allocation.
pub(super) fn checked_allocation_offset(
    offset: i128,
    size: u64,
    extent: u64,
) -> Result<u64, Fault> {
    let relative = u64::try_from(offset)
        .map_err(|_| Fault::new("a memory reference precedes its allocation"))?;
    if relative > extent || size > extent - relative {
        return Err(Fault::new("a memory reference exceeds its allocation"));
    }
    Ok(relative)
}

#[derive(Clone)]
pub struct StorageReference {
    domain: MemoryIdentity,
    allocation: AllocationIdentity,
    offset: i128,
    view_origin: Option<jai_semantic_model::ArrayViewOriginKey>,
    // Preserve the allocation base modulo this power of two if this value
    // escapes. Not pointer identity, access authority or a claim that the
    // *current* offset is aligned: the alias may now name a header or field.
    carrier_log2: u8,
}

impl std::fmt::Debug for StorageReference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StorageReference")
            .field("address", &self.address())
            .field("world", &self.domain)
            .field("allocation", &self.allocation)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MemoryIdentity(NonZeroU64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ReturnedStackIdentity(NonZeroU64);

struct ReturnedStack {
    stack: Stack,
    references: usize,
    dependencies: Vec<ReturnedStackIdentity>,
}

pub(super) struct ReturnedStackRoot {
    owner: Weak<MemoryDomain>,
    identity: Option<ReturnedStackIdentity>,
}

impl ReturnedStackRoot {
    pub(super) fn into_dependency(mut self) -> ReturnedStackIdentity {
        self.identity
            .take()
            .expect("an admitted argument transfers its stack root once")
    }
}

impl Drop for ReturnedStackRoot {
    fn drop(&mut self) {
        if let Some(identity) = self.identity.take()
            && let Some(owner) = self.owner.upgrade()
        {
            owner.release_returned_stack(identity);
        }
    }
}

fn next_identity() -> NonZeroU64 {
    static IDENTITIES: jai_base::TicketSource = jai_base::TicketSource::new();
    IDENTITIES
        .try_issue()
        .expect("memory identities are never reused")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct AllocationIdentity {
    value: ValueAllocationIdentity,
    address: u64,
}

/// A descriptor's constant form may copy private backing, but must not
/// substitute its contents for a separately identified allocation.
pub(super) enum DescriptorConstantBacking {
    Original,
    Contents { remaining: Option<u64> },
}

/// One entry per live allocation, including every addressable frame root.
/// The common case owns no resources that need to outlive the memory lock.
struct AllocationLifetime {
    size: u64,
    alignment: u64,
    origin: jai_semantic_model::DataImageAllocationOrigin,
    foreign_writable: bool,
    native_uses: usize,
    /// Returned stack retaining this still-live frame until all pins drain.
    pending_stack: Option<std::num::NonZeroU64>,
    phase: AllocationPhase,
    attachments: Option<Box<AllocationAttachments>>,
}

// Keep ordinary storage independent of the size of compiler-owned values.
const _: () = assert!(size_of::<AllocationLifetime>() <= 64);

/// These attachments can coexist (for example a reflection receipt and its
/// metadata). Install only on a real attachment, never on a read or a write
/// that merely checks whether an input is still pending.
#[derive(Default)]
struct AllocationAttachments {
    metadata: Option<MetadataAllocation>,
    symbolic: Option<SymbolicAllocation>,
    /// The exact global whose placement created this allocation, before aliases.
    global_origin: Option<GlobalKey>,
    input: Option<InputRegion>,
    type_value: Option<TypeValueAuthority>,
}

impl AllocationLifetime {
    fn attach(&mut self) -> &mut AllocationAttachments {
        self.attachments.get_or_insert_default()
    }

    fn metadata(&self) -> Option<&MetadataAllocation> {
        self.attachments.as_deref()?.metadata.as_ref()
    }

    fn symbolic(&self) -> Option<&SymbolicAllocation> {
        self.attachments.as_deref()?.symbolic.as_ref()
    }

    fn global_origin(&self) -> Option<&GlobalKey> {
        self.attachments.as_deref()?.global_origin.as_ref()
    }

    fn input(&self) -> Option<&InputRegion> {
        self.attachments.as_deref()?.input.as_ref()
    }

    fn type_value(&self) -> Option<&TypeValueAuthority> {
        self.attachments.as_deref()?.type_value.as_ref()
    }
}

pub(super) enum SymbolicAllocation {
    Message(Box<super::IssuedMessage>),
    Compiler {
        authority: std::sync::Weak<jai_engine::CompilerDataAuthority>,
        /// Owned here, not by the workspace provider: initial references can
        /// themselves retain executable inputs. They retire with this allocation.
        initial: Option<Arc<Representation<ReferenceInterpretation>>>,
    },
    Global(String),
}

#[derive(Clone, Copy)]
enum AllocationPhase {
    Live,
    RetiredFrame,
    RetiredHeap { capacity: u64 },
}

#[derive(Clone)]
pub(super) struct MetadataAllocation {
    pub(super) record: crate::TypeInfoHandle,
    pub(super) suffix: String,
}

pub(super) struct InputRegion {
    key: jai_jir::BinderInputKey,
    body: jai_jir::ExecutableBodyKey,
    universe: jai_semantic_model::SemanticUniverseId,
    ty: jai_semantic_model::TypeId,
    remaining: Vec<Range<u64>>,
}

#[derive(Debug)]
pub(super) struct StorageInputDemand {
    pub(in crate::machine) key: jai_jir::BinderInputKey,
    pub(in crate::machine) body: jai_jir::ExecutableBodyKey,
    pub(in crate::machine) universe: jai_semantic_model::SemanticUniverseId,
    pub(in crate::machine) ty: jai_semantic_model::TypeId,
    pub(in crate::machine) root: StorageReference,
    pub(in crate::machine) read: StorageReference,
    pub(in crate::machine) size: usize,
    extent: u64,
}

impl StorageInputDemand {
    pub(in crate::machine) fn extent(&self) -> u64 {
        self.extent
    }

    pub(in crate::machine) fn read_offset(&self) -> u64 {
        self.read.offset as u64
    }
}

#[derive(Clone, Debug)]
pub(super) enum TypeValueAuthority {
    Nominal(crate::RetainedTypeValue),
    Failed {
        value: crate::RetainedTypeValue,
        fault: Fault,
    },
    Reflected {
        value: crate::RetainedTypeValue,
        reflection: Box<TypeValueAuthority>,
    },
    Static {
        record: crate::TypeInfoHandle,
        source: jai_semantic_model::TypeInfoSource,
        receipt: jai_semantic_model::SemanticTypeReceipt,
    },
    Owned(Box<crate::OwnedTypeValue>),
}

impl TypeValueAuthority {
    pub(super) fn target(&self) -> &jai_semantic_model::TargetSpec {
        match self {
            Self::Nominal(value) | Self::Failed { value, .. } => value.target(),
            Self::Reflected { value, .. } => value.target(),
            Self::Static { source, .. } => &source.target,
            Self::Owned(value) => value.target(),
        }
    }
    pub(super) fn reflection_receipt(&self) -> Option<&jai_semantic_model::SemanticTypeReceipt> {
        match self {
            Self::Nominal(_) | Self::Failed { .. } => None,
            Self::Reflected { reflection, .. } => reflection.reflection_receipt(),
            Self::Static { receipt, .. } => Some(receipt),
            Self::Owned(value) => Some(value.receipt()),
        }
    }

    pub(super) fn source(&self) -> jai_semantic_model::TypeInfoSource {
        match self {
            Self::Nominal(value) | Self::Failed { value, .. } => {
                jai_semantic_model::TypeInfoSource {
                    ty: value.reference(),
                    target: *value.target(),
                }
            },
            Self::Reflected { value, .. } => jai_semantic_model::TypeInfoSource {
                ty: value.reference(),
                target: *value.target(),
            },
            Self::Static { source, .. } => *source,
            Self::Owned(value) => {
                value
                    .reflection_graph()
                    .get(value.root())
                    .expect("an owned reflection value retains its root")
                    .source
            },
        }
    }

    pub(super) fn nominal(&self) -> Option<&crate::RetainedTypeValue> {
        match self {
            Self::Nominal(value) | Self::Failed { value, .. } => Some(value),
            Self::Reflected { value, .. } => Some(value),
            Self::Owned(value) => Some(value.type_value()),
            Self::Static { .. } => None,
        }
    }

    pub(super) fn pending_nominal(&self) -> Option<&crate::RetainedTypeValue> {
        match self {
            Self::Nominal(value) => Some(value),
            _ => None,
        }
    }

    pub(super) fn failure(&self) -> Option<&Fault> {
        match self {
            Self::Failed { fault, .. } => Some(fault),
            _ => None,
        }
    }

    pub(super) fn reflection_handle(&self) -> Option<crate::TypeInfoHandle> {
        match self {
            Self::Nominal(_) | Self::Failed { .. } => None,
            Self::Reflected { reflection, .. } => reflection.reflection_handle(),
            Self::Static { record, .. } => Some(record.clone()),
            Self::Owned(value) => Some(crate::TypeInfoHandle::image(value.root())),
        }
    }

    pub(super) fn owned(&self) -> Option<&crate::OwnedTypeValue> {
        match self {
            Self::Nominal(_) | Self::Failed { .. } | Self::Static { .. } => None,
            Self::Reflected { reflection, .. } => reflection.owned(),
            Self::Owned(value) => Some(value),
        }
    }
}

#[derive(Clone)]
pub struct Allocation {
    value: AllocationValue,
    _memory: Memory,
    world: Arc<super::MachineWorld>,
}

#[derive(Clone)]
pub(super) struct AllocationValue {
    pub(super) address: u64,
    pub(super) reference: StorageReference,
    pointer: std::sync::Arc<Representation<ReferenceInterpretation>>,
}

/// Aliases retain this original object, not another birth token.
/// Physical custody remains here even if return decoding or publication refuses.
#[derive(Debug)]
pub struct OriginalBacking {
    storage: RefCell<Option<BackingStorage>>,
    pointer: Representation<jai_semantic_model::ReferenceValueKey>,
    origin: jai_semantic_model::DataImageAllocationOrigin,
}

#[derive(Debug)]
enum BackingStorage {
    Reserved(AllocationReservation),
    Materialized(Allocation),
}

impl OriginalBacking {
    pub fn reserve(
        origin: jai_semantic_model::DataImageAllocationOrigin,
        size: u64,
    ) -> Result<Self, Fault> {
        let reservation =
            AllocationReservation::fresh().map_err(|error| Fault::new(error.to_string()))?;
        let pointer = Representation::from_reference(
            [0; 8],
            jai_semantic_model::ReferenceValueKey::Storage(AllocationReferenceKey {
                view_origin: Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                    start: 0,
                    element_size: 1,
                    length: size.max(1),
                }),
                allocation: reservation.identity(),
                displacement: 0,
            }),
        );
        Ok(Self {
            storage: RefCell::new(Some(BackingStorage::Reserved(reservation))),
            pointer,
            origin,
        })
    }

    pub fn identity(&self) -> ValueAllocationIdentity {
        match self
            .pointer
            .reference(0..8)
            .expect("promised pointer extent")
        {
            jai_memory::ReferenceObservation::Complete(
                jai_semantic_model::ReferenceValueKey::Storage(reference),
            ) => reference.allocation,
            _ => unreachable!("a promised pointer retains its original storage identity"),
        }
    }

    /// Logical and physical pointer copies keep one original
    /// reference correlation class, distinct from the backing lifetime key.
    pub fn logical_pointer(&self) -> &Representation<jai_semantic_model::ReferenceValueKey> {
        &self.pointer
    }
}

impl std::fmt::Debug for Allocation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Allocation")
            .field("address", &self.value.address)
            .finish_non_exhaustive()
    }
}

impl Allocation {
    pub(super) fn into_value(self) -> AllocationValue {
        self.value
    }

    pub(super) fn value(&self) -> AllocationValue {
        self.value.clone()
    }

    pub fn address(&self) -> u64 {
        self.value.address
    }

    pub(super) fn belongs_to(&self, machine: &super::Machine) -> bool {
        Arc::ptr_eq(&self.world, &machine.world)
    }

    pub(super) fn into_representation(
        self,
    ) -> std::sync::Arc<Representation<ReferenceInterpretation>> {
        self.value.into_representation()
    }
}

impl std::fmt::Debug for AllocationValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AllocationValue")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl AllocationValue {
    pub(super) fn address(&self) -> u64 {
        self.address
    }

    pub(super) fn into_representation(
        self,
    ) -> std::sync::Arc<Representation<ReferenceInterpretation>> {
        self.pointer
    }

    pub(super) fn retain(self, machine: &super::Machine) -> Allocation {
        debug_assert_eq!(self.reference.domain, machine.memory.domain().identity);
        Allocation {
            value: self,
            _memory: machine.memory.clone(),
            world: Arc::clone(&machine.world),
        }
    }
}

impl StorageReference {
    pub fn value_key(&self) -> AllocationReferenceKey {
        AllocationReferenceKey {
            allocation: self.allocation.value,
            displacement: self.offset,
            view_origin: self.view_origin,
        }
    }

    /// Project only the facts needed outside the transaction. The projection
    /// runs with the domain locked; it must not reenter the owner.
    fn allocation<T>(
        &self,
        owner: &MemoryDomain,
        project: impl FnOnce(&AllocationLifetime) -> T,
    ) -> Result<T, Fault> {
        owner.transact(|transaction| self.allocation_in(transaction).map(project))
    }

    fn is_live(&self, owner: &MemoryDomain) -> bool {
        owner.transact(|transaction| self.is_live_in(transaction))
    }

    pub(super) fn address(&self) -> u64 {
        self.allocation.address.wrapping_add(self.offset as u64)
    }

    pub(super) fn foreign_writable(&self, owner: &MemoryDomain) -> bool {
        owner.transact(|transaction| self.foreign_writable_in(transaction))
    }

    pub(super) fn pointer_representation(&self) -> Representation<ReferenceInterpretation> {
        let address = self.address();
        Representation::from_reference(
            address.to_le_bytes(),
            ReferenceInterpretation::Storage(self.clone()),
        )
    }

    pub(super) fn same_allocation(&self, other: &Self) -> bool {
        self.domain == other.domain && self.allocation == other.allocation
    }

    pub(super) fn same_location(&self, other: &Self) -> bool {
        self.same_allocation(other) && self.offset == other.offset
    }

    /// Reflection may borrow an existing writable image array, never a
    /// descriptor, its private children, compiler storage or a file global.
    pub(in crate::machine) fn is_literal_array(
        &self,
        owner: &MemoryDomain,
        size: u64,
    ) -> Result<bool, Fault> {
        self.allocation(owner, |live| {
            self.view_origin
                == Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                    start: 0,
                    element_size: 1,
                    length: size,
                })
                && self.offset == 0
                && live.metadata().is_none()
                && live.type_value().is_none()
                && live.symbolic().is_none()
                && live.global_origin().is_none()
                && live.input().is_none()
        })
    }

    /// Validate a whole allocation, not an addressable prefix or suffix. Return
    /// the alignment already guaranteed by its lifetime, apart from any views.
    pub(super) fn validate_image_allocation(
        &self,
        owner: &MemoryDomain,
        allocation: &jai_semantic_model::DataImageAllocation,
    ) -> Result<u64, Fault> {
        let address = self.address();
        if allocation.place_after(address) != Some(address) {
            return Err(Fault::new(
                "data image allocation has invalid placement alignment",
            ));
        }
        owner.transact(|transaction| {
            let (live, _) = transaction.checked_region(self, allocation.size)?;
            if self.offset != 0 || live.size != allocation.size {
                return Err(Fault::new(
                    "data image allocation conflicts with its original base or extent",
                ));
            }
            if live.origin != allocation.origin {
                return Err(Fault::new(
                    "data image allocation conflicts with its original provenance",
                ));
            }
            Ok(live.alignment)
        })
    }

    pub(in crate::machine) fn validate_view_extent(
        &self,
        owner: &MemoryDomain,
        size: u64,
        alignment: u64,
    ) -> Result<(), Fault> {
        if !self.address().is_multiple_of(alignment) {
            return Err(Fault::new("array-view data pointer is not element-aligned"));
        }
        owner.transact(|transaction| transaction.reference_range(self, size).map(|_| ()))
    }

    pub(super) fn offset_bytes(&self, bytes: i128) -> Result<Self, Fault> {
        Ok(Self {
            domain: self.domain,
            allocation: self.allocation,
            view_origin: self.view_origin,
            carrier_log2: self.carrier_log2,
            offset: self
                .offset
                .checked_add(bytes)
                .ok_or_else(|| Fault::new("a pointer byte displacement overflows"))?,
        })
    }

    /// `p & mask` displaces the original pointer by the cleared bits, in
    /// bytes. Only a contiguous low-bit clear expresses alignment.
    pub(super) fn masked(&self, mask: u64) -> Result<Self, Fault> {
        let result = self.offset_bytes(-i128::from(self.address() & !mask))?;
        let alignment = mask.wrapping_neg();
        // Rounding down past this generation cannot witness alignment in it.
        Ok(if result.offset >= 0 && alignment.is_power_of_two() {
            result.with_carrier(alignment)
        } else {
            result
        })
    }

    /// Import a proven modulus, including for a nonzero base residue.
    pub(super) fn with_carrier(mut self, alignment: u64) -> Self {
        debug_assert!(alignment.is_power_of_two());
        self.carrier_log2 = self.carrier_log2.max(alignment.ilog2() as u8);
        self
    }

    pub(super) fn carrier_align(&self) -> u64 {
        1 << self.carrier_log2
    }

    pub(super) fn declared_extent(&self, size: u64) -> Self {
        if self.view_origin.is_some() {
            return self.array_data(size, 1);
        }
        Self {
            view_origin: Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                start: self.offset,
                element_size: 1,
                length: size,
            }),
            ..self.clone()
        }
    }

    pub(super) fn array_data(&self, count: u64, stride: u64) -> Self {
        // Selected-view admission preserves the immediate parent,
        // without turning pointer extraction into a bounds-checking operation.
        use jai_semantic_model::ArrayViewOriginKey;
        if self.view_origin.is_none() {
            return self.clone();
        }
        let interval = count
            .checked_mul(stride)
            .filter(|_| count <= i64::MAX as u64)
            .and_then(|byte_length| {
                let end = self.offset.checked_add(i128::from(byte_length))?;
                match self.view_origin {
                    Some(ArrayViewOriginKey::OutsideParent) => return None,
                    Some(ArrayViewOriginKey::Interval {
                        start,
                        element_size,
                        length,
                    }) => {
                        let byte_length = length.checked_mul(element_size)?;
                        if self.offset < start
                            || end > start.checked_add(i128::from(byte_length))?
                        {
                            return None;
                        }
                        if stride == 0 && element_size == 0 && count > length {
                            return None;
                        }
                    },
                    None => {},
                }
                Some(ArrayViewOriginKey::Interval {
                    start: self.offset,
                    element_size: stride,
                    length: count,
                })
            })
            .unwrap_or(ArrayViewOriginKey::OutsideParent);
        Self {
            view_origin: Some(interval),
            ..self.clone()
        }
    }

    pub(super) fn without_array_origin(&self) -> Self {
        Self {
            view_origin: None,
            ..self.clone()
        }
    }

    pub(super) fn type_value_authority(&self, owner: &MemoryDomain) -> Option<TypeValueAuthority> {
        owner.transact(|transaction| self.type_value_authority_in(transaction))
    }
}

impl StorageReference {
    /// Only the original record pointer names the event; record bytes are editable.
    pub(super) fn published_message(
        &self,
        owner: &MemoryDomain,
        bytes: &[u8],
    ) -> Result<super::IssuedMessage, Fault> {
        owner.transact(|transaction| {
            let allocation = self.allocation_in(transaction)?;
            // Placement returns the full byte extent; the workspace reply carries
            // an ordinary storage pointer. Neither represents an array subview.
            let record_root = match self.view_origin {
                None => true,
                Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                    start: 0,
                    element_size: 1,
                    length,
                }) => length == allocation.size,
                _ => false,
            };
            if self.offset == 0
                && record_root
                && bytes == self.address().to_le_bytes()
                && let Some(SymbolicAllocation::Message(identity)) = allocation.symbolic()
            {
                return Ok((**identity).clone());
            }
            Err(Fault::new(
                "add_build_string target is not an issued compiler message",
            ))
        })
    }

    fn allocation_in<'a>(
        &self,
        transaction: &'a MemoryTransaction<'_>,
    ) -> Result<&'a AllocationLifetime, Fault> {
        self.allocation_in_or(transaction, || {
            Fault::new("a memory reference names expired storage")
        })
    }

    fn allocation_in_or<'a>(
        &self,
        transaction: &'a MemoryTransaction<'_>,
        expired: impl FnOnce() -> Fault,
    ) -> Result<&'a AllocationLifetime, Fault> {
        if self.domain != transaction.owner.identity {
            return Err(Fault::new(
                "a memory reference belongs to another execution world",
            ));
        }
        transaction
            .state
            .allocations
            .get(&self.allocation)
            .filter(|allocation| matches!(allocation.phase, AllocationPhase::Live))
            .ok_or_else(expired)
    }

    fn is_live_in(&self, transaction: &MemoryTransaction<'_>) -> bool {
        self.domain == transaction.owner.identity
            && transaction
                .state
                .allocations
                .get(&self.allocation)
                .is_some_and(|allocation| matches!(allocation.phase, AllocationPhase::Live))
    }

    fn foreign_writable_in(&self, transaction: &MemoryTransaction<'_>) -> bool {
        self.allocation_in(transaction)
            .is_ok_and(|allocation| allocation.foreign_writable)
    }

    fn type_value_authority_in(
        &self,
        transaction: &MemoryTransaction<'_>,
    ) -> Option<TypeValueAuthority> {
        if self.offset != 0 {
            return None;
        }
        self.allocation_in(transaction).ok()?.type_value().cloned()
    }
}

#[derive(Debug)]
pub(super) enum HeapFailure {
    /// The requested heap extent does not fit in the machine's reserved arena.
    OutOfMemory,
    /// An invalid address or other failed VM invariant; not allocator failure.
    Fault(Fault),
}

impl HeapFailure {
    fn from_memory_error(error: MemoryError) -> Self {
        match error {
            MemoryError::OutOfMemory => Self::OutOfMemory,
            error => Self::Fault(Fault::new(error.to_string())),
        }
    }

    pub(super) fn into_fault(self) -> Fault {
        match self {
            Self::OutOfMemory => memory_fault(MemoryError::OutOfMemory),
            Self::Fault(fault) => fault,
        }
    }
}

#[derive(Clone)]
struct AllocationBlock {
    size: u64,
    /// Physical size class retained across logical shrink.
    capacity: u64,
    /// Whether the VM allocator may release this region.
    freeable: bool,
    lifetime: AllocationIdentity,
}

/// One addressable root within the compact shared prefix of a frame.
pub(super) struct StackAllocation {
    pub offset: u64,
    pub size: u64,
    pub align: u64,
}

enum FrameBacking<'a> {
    Addressable {
        bytes: u64,
        allocations: &'a [StackAllocation],
    },
    Private,
}

/// Dynamic objects share physical stack order, but packs form a separate
/// LIFO chain and each lexical scope owns its own chain per call depth.
/// A depth is reusable only after return retires all of its objects.
struct Temporary {
    root: usize,
    top: u64,
    activation: usize,
    owner: TemporaryOwner,
}

enum TemporaryOwner {
    Pack(Option<usize>),
    // Circular list: only the tail names the group, for whole-frame unwind.
    // Its successor is the head. Singletons point to themselves.
    Scope {
        next: usize,
        tail_of: Option<StorageScopeId>,
    },
    Released,
}

/// One run's stack: frames are pushed at `top` and popped back to where
/// they started.
pub(super) struct Stack {
    base: u64,
    top: u64,
    // Stable indices in address order. Native lookup validates liveness:
    // an interior released object keeps its index, not its identity.
    frames: Vec<StorageReference>,
    temporaries: Vec<Temporary>,
    pack: Option<usize>,
    // Tail indices; no secondary index or list walk for promotion.
    scopes: HashMap<(usize, StorageScopeId), usize>,
    // Only the owner of this reservation can retire its live frames. A
    // native user can release a retired pin asynchronously, but not add one.
    may_have_retired_pins: bool,
    domain: Weak<MemoryDomain>,
}

impl Stack {
    fn frame_start(&self, align: u64) -> Result<u64, Fault> {
        checked_align_up_absolute(self.top, align.max(16))
            .ok_or_else(|| Fault::new("compile-time stack overflow"))
    }

    fn frame_end(&self, start: u64, size: u64) -> Result<u64, Fault> {
        let limit = self
            .base
            .checked_add(STACK_BYTES as u64)
            .ok_or_else(|| Fault::new("compile-time stack overflow"))?;
        start
            .checked_add(size)
            .filter(|end| *end <= limit)
            .ok_or_else(|| Fault::new("compile-time stack overflow"))
    }

    /// A proved-private empty frame owns no shared byte facts or allocation
    /// identity. Advance the real cursor so a fallback's children start at
    /// the same address. When a retired native pin may affect placement, the
    /// caller must use the shared reservation instead.
    pub(super) fn try_push_empty_private(&mut self, align: u64) -> Result<Option<u64>, Fault> {
        if self.may_have_retired_pins {
            return Ok(None);
        }
        let start = self.frame_start(align)?;
        self.top = self.frame_end(start, 0)?;
        Ok(Some(start))
    }

    pub(super) fn pop_empty_private(&mut self, start: u64, activation: usize) {
        // No fixed allocation to retire descendants through in this case.
        if self
            .temporaries
            .last()
            .is_some_and(|mark| mark.activation == activation)
        {
            let first = self
                .temporaries
                .partition_point(|mark| mark.activation < activation);
            let domain = self.domain.upgrade().expect("an executing stack owner");
            self.retire_from(&domain, self.temporaries[first].root, start);
        }
        debug_assert!(start <= self.top);
        // Match ordinary retirement, which retains the alignment padding.
        self.top = start;
    }

    pub(super) fn allocations(&self) -> &[StorageReference] {
        &self.frames
    }

    pub(super) fn frame_reference(&self) -> StorageReference {
        self.frames
            .last()
            .expect("a frame was just entered")
            .clone()
    }

    fn innermost_temporary(
        &self,
        activation: usize,
        storage: &StorageReference,
    ) -> Result<usize, Fault> {
        let Some(index) = self.pack else {
            return Err(Fault::new("no live compile-time temporary"));
        };
        let mark = &self.temporaries[index];
        if mark.activation != activation || !self.frames[mark.root].same_location(storage) {
            return Err(Fault::new("expected the innermost compile-time temporary"));
        }
        Ok(index)
    }

    pub(super) fn retain_temporary(
        &mut self,
        activation: usize,
        storage: &StorageReference,
        scope: StorageScopeId,
    ) -> Result<(), Fault> {
        let index = self.innermost_temporary(activation, storage)?;
        self.unlink(index);
        let owner = self.link_scope(activation, scope, index, index);
        self.temporaries[index].owner = owner;
        Ok(())
    }

    /// Append a singleton or an entire detached list. Only the two tails
    /// change links. The caller installs the returned owner on the new tail.
    fn link_scope(
        &mut self,
        activation: usize,
        scope: StorageScopeId,
        head: usize,
        tail: usize,
    ) -> TemporaryOwner {
        let next = if let Some(previous) = self.scopes.insert((activation, scope), tail) {
            let TemporaryOwner::Scope { next, tail_of } = &mut self.temporaries[previous].owner
            else {
                unreachable!("scope tail must be live");
            };
            *tail_of = None;
            std::mem::replace(next, head)
        } else {
            head
        };
        TemporaryOwner::Scope {
            next,
            tail_of: Some(scope),
        }
    }

    pub(super) fn promote_scope(
        &mut self,
        activation: usize,
        from: StorageScopeId,
        to: StorageScopeId,
    ) {
        let Some(tail) = self.scopes.remove(&(activation, from)) else {
            return;
        };
        let TemporaryOwner::Scope { next: head, .. } = self.temporaries[tail].owner else {
            unreachable!("scope tail must be live");
        };
        let owner = self.link_scope(activation, to, head, tail);
        self.temporaries[tail].owner = owner;
    }

    pub(super) fn release_temporary(
        &mut self,
        activation: usize,
        storage: &StorageReference,
    ) -> Result<(), Fault> {
        let index = self.innermost_temporary(activation, storage)?;
        self.release(index)
    }

    pub(super) fn release_scope(
        &mut self,
        activation: usize,
        scope: StorageScopeId,
    ) -> Result<(), Fault> {
        let Some(&tail) = self.scopes.get(&(activation, scope)) else {
            return Ok(());
        };
        let TemporaryOwner::Scope { next: head, .. } = self.temporaries[tail].owner else {
            unreachable!("scope tail must be live");
        };
        self.release(head)
    }

    fn release(&mut self, mut index: usize) -> Result<(), Fault> {
        let domain = self
            .domain
            .upgrade()
            .ok_or_else(|| Fault::new("the stack memory owner has expired"))?;
        domain.transact(|transaction| {
            loop {
                let root = self.temporaries[index].root;
                let previous = self.unlink(index);
                self.retire_root(transaction, root);
                match previous {
                    Some(next) => index = next,
                    None => break,
                }
            }
        });
        // Restore padding and skipped pins, but never through a live root.
        while let Some(mark) = self.temporaries.last()
            && matches!(mark.owner, TemporaryOwner::Released)
        {
            debug_assert_eq!(self.frames.len(), mark.root + 1);
            self.frames.pop();
            self.top = mark.top;
            self.temporaries.pop();
        }
        Ok(())
    }

    /// Remove a live head during explicit release or transfer.
    /// Only a scope releases more than one object in a single instruction.
    fn unlink(&mut self, index: usize) -> Option<usize> {
        let mark = &mut self.temporaries[index];
        match std::mem::replace(&mut mark.owner, TemporaryOwner::Released) {
            TemporaryOwner::Pack(previous) => {
                self.pack = previous;
                None
            },
            TemporaryOwner::Scope {
                next,
                tail_of: None,
            } => Some(next),
            TemporaryOwner::Scope {
                tail_of: Some(scope),
                ..
            } => {
                self.scopes.remove(&(mark.activation, scope));
                None
            },
            TemporaryOwner::Released => unreachable!("a released temporary has no chain"),
        }
    }

    fn retire_root(&mut self, transaction: &mut MemoryTransaction<'_>, root: usize) {
        let frame = self.frames[root].allocation;
        self.may_have_retired_pins |= transaction.state.retire_allocation(frame);
        transaction.state.blocks.remove(&frame.address);
    }

    /// Faults and cancellation bypass guest releases. Retire from the oldest
    /// temporary, including all intervening callee storage. The stopped run
    /// may retain diagnostic frames but cannot execute them again.
    pub(super) fn unwind_temporaries(&mut self) {
        if let Some(mark) = self.temporaries.first()
            && let Some(domain) = self.domain.upgrade()
        {
            self.retire_from(&domain, mark.root, mark.top);
        }
    }

    /// Retire this exact entered frame and its descendants.
    pub(super) fn pop_frame(&mut self, storage: &StorageReference) -> Result<(), Fault> {
        let domain = self
            .domain
            .upgrade()
            .ok_or_else(|| Fault::new("the stack memory owner has expired"))?;
        if domain.identity != storage.domain || storage.offset != 0 {
            return Err(Fault::new("a stack frame belongs to another storage owner"));
        }
        let index = self
            .frames
            .iter()
            .rposition(|frame| frame.same_allocation(storage))
            .ok_or_else(|| Fault::new("a stack frame has already retired"))?;
        self.retire_from(&domain, index, storage.allocation.address);
        Ok(())
    }

    fn retire_from(&mut self, domain: &MemoryDomain, index: usize, top: u64) {
        domain.transact(|transaction| {
            for root in (index..self.frames.len()).rev() {
                if let Some(mark) = self.temporaries.pop_if(|mark| mark.root == root) {
                    // This retires whole activations. Pack links follow physical
                    // order across calls. Scope links can cross arbitrarily;
                    // only each current tail owns a dictionary entry.
                    match mark.owner {
                        TemporaryOwner::Released => continue,
                        TemporaryOwner::Pack(previous) => self.pack = previous,
                        TemporaryOwner::Scope { tail_of: None, .. } => (),
                        TemporaryOwner::Scope {
                            tail_of: Some(scope),
                            ..
                        } => {
                            self.scopes.remove(&(mark.activation, scope));
                        },
                    }
                }
                self.retire_root(transaction, root);
            }
        });
        self.frames.truncate(index);
        self.top = top;
    }
}

impl Memory {
    pub(super) fn new(arena: Arena) -> Result<Self, Fault> {
        let arena = Arc::new(arena);
        let identity = MemoryIdentity(next_identity());
        Ok(Self(Arc::new_cyclic(|domain| MemoryDomain {
            identity,
            arena: Arc::clone(&arena),
            state: Mutex::new(MemoryState::new(arena, domain.clone())),
            channel_floor: std::sync::atomic::AtomicU64::new(u64::MAX),
        })))
    }

    #[cfg(test)]
    pub(super) fn retained_domain(&self) -> Arc<MemoryDomain> {
        Arc::clone(&self.0)
    }

    /// Transfer fresh reply storage to the compiler after all fallible reply preparation.
    /// Until this commit the reply allocator can reclaim it on failure.
    pub(super) fn publish_message(
        &self,
        reference: &StorageReference,
        identity: super::IssuedMessage,
    ) {
        self.0.transact(|transaction| {
            debug_assert_eq!(reference.domain, transaction.owner.identity);
            let block = transaction
                .state
                .blocks
                .get_mut(&reference.allocation.address)
                .expect("fresh reply storage");
            assert_eq!(
                block.lifetime, reference.allocation,
                "reply allocation changed before publication"
            );
            block.freeable = false;
            let lifetime = transaction
                .state
                .allocations
                .get_mut(&reference.allocation)
                .expect("live reply allocation");
            debug_assert!(lifetime.symbolic().is_none());
            lifetime.attach().symbolic = Some(SymbolicAllocation::Message(Box::new(identity)));
        });
    }

    pub(super) fn domain(&self) -> &MemoryDomain {
        &self.0
    }
}

impl std::ops::Deref for Memory {
    type Target = MemoryDomain;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl MemoryTransaction<'_> {
    pub(super) fn register_issued_reference(
        &mut self,
        address: u64,
        interpretation: ReferenceInterpretation,
    ) {
        match self.state.issued.entry(address) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(Some(interpretation));
            },
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let same = entry
                    .get()
                    .as_ref()
                    .is_some_and(|existing| same_issued_reference(existing, &interpretation));
                let replaced = if same { None } else { entry.insert(None) };
                let batch = self.state.retired.batch();
                batch.interpretations.extend(replaced);
                batch.interpretations.push(interpretation);
            },
        }
    }

    pub(super) fn issued_reference(&self, address: u64) -> Option<ReferenceInterpretation> {
        self.state.issued.get(&address).and_then(Clone::clone)
    }

    pub(super) fn take_stack(&mut self) -> Result<Stack, Fault> {
        self.state.take_stack()
    }

    pub(super) fn return_stack(&mut self, stack: Stack) {
        self.state.return_stack(stack);
    }

    pub(super) fn retain_returned_stack(
        &mut self,
        stack: Stack,
        dependencies: Vec<ReturnedStackIdentity>,
    ) -> ReturnedStackIdentity {
        let identity = ReturnedStackIdentity(next_identity());
        self.state.returned_stacks.insert(identity, ReturnedStack {
            stack,
            references: 1,
            dependencies,
        });
        identity
    }

    pub(super) fn retain_returned_stack_root(
        &mut self,
        identity: ReturnedStackIdentity,
    ) -> ReturnedStackRoot {
        let stack = self
            .state
            .returned_stacks
            .get_mut(&identity)
            .expect("a returned argument retains its live stack receipt");
        stack.references = stack
            .references
            .checked_add(1)
            .expect("returned stack references are addressable");
        ReturnedStackRoot {
            owner: self.state.domain.clone(),
            identity: Some(identity),
        }
    }

    pub(super) fn push_frame(
        &mut self,
        stack: &mut Stack,
        size: u64,
        align: u64,
    ) -> Result<u64, Fault> {
        self.state
            .push_frame(stack, size, align, FrameBacking::Addressable {
                bytes: size,
                allocations: &[StackAllocation {
                    offset: 0,
                    size,
                    align: align.max(16),
                }],
            })
    }

    pub(super) fn push_stack_region(
        &mut self,
        stack: &mut Stack,
        size: u64,
        alignment: u64,
    ) -> Result<StorageReference, Fault> {
        self.push_frame(stack, size.max(1), alignment)?;
        let reference = stack.frame_reference();
        self.state
            .blocks
            .insert(reference.address(), AllocationBlock {
                size: size.max(1),
                capacity: size.max(1),
                freeable: false,
                lifetime: reference.allocation,
            });
        Ok(reference)
    }

    pub(in crate::machine) fn initialize_input(
        &mut self,
        reference: &StorageReference,
        key: jai_jir::BinderInputKey,
        body: jai_jir::ExecutableBodyKey,
        universe: jai_semantic_model::SemanticUniverseId,
        ty: jai_semantic_model::TypeId,
        size: u64,
        ranges: &[Range<u64>],
    ) -> Result<(), Fault> {
        self.zero_reference(reference, size)?;
        for range in ranges {
            if range.start > range.end || range.end > size {
                return Err(Fault::new(
                    "a binder input has an invalid initialized range",
                ));
            }
        }
        self.state
            .allocations
            .get_mut(&reference.allocation)
            .expect("the input allocation was validated")
            .attach()
            .input = Some(InputRegion {
            key,
            body,
            universe,
            ty,
            remaining: ranges.to_vec(),
        });
        Ok(())
    }

    pub(in crate::machine) fn input_demand(
        &mut self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<Option<Arc<StorageInputDemand>>, Fault> {
        self.reference_range(reference, size as u64)?;
        Ok(Self::region_input_demand(
            reference,
            reference.allocation_in(self)?,
            size,
        ))
    }

    /// The caller validated the read against this live allocation under the same lock.
    fn region_input_demand(
        reference: &StorageReference,
        allocation: &AllocationLifetime,
        size: usize,
    ) -> Option<Arc<StorageInputDemand>> {
        let input = allocation.input()?;
        let start = reference.offset as u64;
        let end = start + size as u64;
        input
            .remaining
            .iter()
            .any(|range| range.start < end && start < range.end)
            .then(|| {
                Arc::new(StorageInputDemand {
                    key: input.key,
                    body: input.body.clone(),
                    universe: input.universe,
                    ty: input.ty,
                    root: StorageReference {
                        offset: 0,
                        ..reference.clone()
                    },
                    read: reference.clone(),
                    size,
                    extent: allocation.size,
                })
            })
    }

    fn observe_input(
        &mut self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.reference_range(reference, size as u64)?;
        let remaining = reference
            .allocation_in(self)?
            .input()
            .map(|input| input.remaining.clone())
            .unwrap_or_default();
        let start = u64::try_from(reference.offset)
            .map_err(|_| Fault::new("binder observation precedes its allocation"))?;
        let end = start
            .checked_add(size as u64)
            .ok_or_else(|| Fault::new("binder observation extent overflows"))?;
        let mut value = self.read_reference(reference, size as u64)?;
        for range in remaining {
            let begin = start.max(range.start);
            let finish = end.min(range.end);
            if begin >= finish {
                continue;
            }
            let offset = usize::try_from(begin - start)
                .map_err(|_| Fault::new("binder observation offset is not addressable"))?;
            let len = usize::try_from(finish - begin)
                .map_err(|_| Fault::new("binder observation extent is not addressable"))?;
            let missing = Representation::uninitialized(len).map_err(representation_fault)?;
            drop(
                value
                    .replace(offset..offset + len, &missing, 0..len)
                    .map_err(representation_fault)?,
            );
        }
        Ok(value)
    }

    pub(in crate::machine) fn input_value(
        &mut self,
        demand: &StorageInputDemand,
        answer: &Representation<ReferenceInterpretation>,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let extent = demand.extent();
        if answer.len() as u64 != extent {
            return Err(Fault::new(
                "a binder input value has the wrong storage extent",
            ));
        }
        let mut current = self.read_reference(&demand.root, extent)?;
        let allocation = demand.root.allocation_in(self)?;
        let input = allocation
            .input()
            .ok_or_else(|| Fault::new("the binder input was overwritten"))?;
        if input.key != demand.key
            || input.body != demand.body
            || input.universe != demand.universe
            || input.ty != demand.ty
        {
            return Err(Fault::new("the binder input allocation changed"));
        }
        for range in &input.remaining {
            let start = usize::try_from(range.start)
                .map_err(|_| Fault::new("a binder input range is not addressable"))?;
            let end = usize::try_from(range.end)
                .map_err(|_| Fault::new("a binder input range is not addressable"))?;
            let range = start..end;
            answer
                .initialized_bytes(range.clone())
                .map_err(representation_fault)?;
            drop(
                current
                    .replace(range.clone(), answer, range)
                    .map_err(representation_fault)?,
            );
        }
        Ok(current)
    }

    pub(super) fn allocate(
        &mut self,
        size: u64,
        align: u64,
    ) -> Result<AllocationValue, HeapFailure> {
        self.allocate_with_origin(
            size,
            align,
            jai_semantic_model::DataImageAllocationOrigin::DefaultIssued,
        )
    }

    pub(super) fn allocate_with_origin(
        &mut self,
        size: u64,
        align: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
    ) -> Result<AllocationValue, HeapFailure> {
        let address = self.state.allocate_with_origin(size, align, origin)?;
        let lifetime = self.state.blocks[&address].lifetime;
        Ok(self.allocation_value(address, lifetime))
    }

    pub(super) fn owns(&mut self, address: u64) -> bool {
        self.state.owns(address)
    }

    #[cfg(test)]
    pub(super) fn allocation_extent(&mut self, address: u64) -> Option<u64> {
        self.state.allocation_extent(address)
    }

    pub(super) fn validate_allocator_pointer(
        &mut self,
        address: u64,
        reference: Option<&StorageReference>,
    ) -> Result<(), Fault> {
        let Some(block) = self.state.blocks.get(&address) else {
            return Ok(());
        };
        if let Some(reference) = reference {
            if reference.domain != self.owner.identity {
                return Err(Fault::new(
                    "an allocator pointer belongs to another memory domain",
                ));
            }
            if !reference.is_live_in(self) {
                return Err(Fault::new("an allocator pointer names expired storage"));
            }
            if reference.offset != 0 || reference.allocation != block.lifetime {
                return Err(Fault::new(
                    "an allocator pointer no longer names its original allocation",
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn register_permanent_allocations(
        &mut self,
        allocations: &[(u64, u64)],
    ) -> Result<(), Fault> {
        self.state.register_permanent_allocations(allocations)
    }

    pub(super) fn reserve_pending(
        &mut self,
        size: u64,
        align: u64,
    ) -> Result<BumpReservation, Fault> {
        let previous_bump = self.state.bump;
        let address = self
            .state
            .extend(size, align)
            .map_err(HeapFailure::into_fault)?;
        Ok(BumpReservation {
            address,
            size,
            previous_bump,
        })
    }

    pub(super) fn cancel_reservation(&mut self, reservation: BumpReservation) -> Result<(), Fault> {
        let start = reservation
            .address
            .checked_sub(self.state.arena.base())
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(|| self.state.invalid(reservation.address, reservation.size))?;
        let size = usize::try_from(reservation.size)
            .map_err(|_| self.state.invalid(reservation.address, reservation.size))?;
        let end = start
            .checked_add(size)
            .ok_or_else(|| self.state.invalid(reservation.address, reservation.size))?;
        if end != self.state.bump || reservation.previous_bump > start {
            return Err(Fault::new(
                "cannot cancel a physical reservation after later storage was placed",
            ));
        }
        let extent = self.state.bump;
        let retired = self
            .state
            .facts
            .forget(start..end, extent)
            .map_err(representation_fault)?;
        self.state.bump = reservation.previous_bump;

        self.state.retired.retire_references(retired);
        Ok(())
    }

    pub(super) fn free(&mut self, address: u64) -> Result<(), Fault> {
        let retired = self.state.free(address)?;
        self.state.retired.retire_references(retired);
        Ok(())
    }

    pub(super) fn reallocate(
        &mut self,
        address: u64,
        size: u64,
        align: u64,
    ) -> Result<AllocationValue, HeapFailure> {
        let (address, retired) = self.state.reallocate(address, size, align)?;
        if let Some(retired) = retired {
            self.state.retired.retire_references(retired);
        }
        let lifetime = self.state.blocks[&address].lifetime;
        Ok(self.allocation_value(address, lifetime))
    }

    fn allocation_value(&self, address: u64, lifetime: AllocationIdentity) -> AllocationValue {
        self.allocation_value_with_origin(address, lifetime, None)
    }

    fn allocation_value_with_origin(
        &self,
        address: u64,
        lifetime: AllocationIdentity,
        origin: Option<jai_memory::ReferenceOrigin>,
    ) -> AllocationValue {
        let reference = StorageReference {
            view_origin: None,
            carrier_log2: 0,
            domain: self.owner.identity,
            allocation: lifetime,
            offset: 0,
        }
        .declared_extent(self.state.blocks[&address].size);
        let interpretation = ReferenceInterpretation::Storage(reference.clone());
        let pointer = match origin {
            Some(origin) => Representation::from_reference_with_origin(
                address.to_le_bytes(),
                interpretation,
                origin,
            ),
            None => Representation::from_reference(address.to_le_bytes(), interpretation),
        };
        AllocationValue {
            address,
            pointer: Arc::new(pointer),
            reference,
        }
    }

    pub(super) fn bytes(&mut self, address: u64, size: u64) -> Result<Vec<u8>, Fault> {
        self.state.bytes(address, size)
    }

    pub(super) fn project_storage(
        &mut self,
        address: u64,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.state.arena_span(address, size)?;
        let offset = usize::try_from(address - self.owner.arena.base())
            .map_err(|_| self.state.invalid(address, size as u64))?;
        let span = self
            .owner
            .arena
            .span(0, self.owner.arena.reserved())
            .map_err(memory_fault)?;
        let range = offset..offset + size;
        // SAFETY: the owner validated this range. The transaction mutex
        // serializes VM transactions only; raw native accesses on other threads
        // require program native synchronization.
        // NativeCustody in foreign.rs retains backing during synchronous calls;
        // callback admission in jai_ffi/src/callback.rs protects route lifetime,
        // not byte access.
        let value = if self.state.foreign_writable(address, size as u64) {
            // SAFETY: the checked range and execution synchronization above
            // apply; foreign access requires the foreign representation load.
            unsafe { self.state.facts.load_foreign_repr(&span, range) }
        } else {
            // SAFETY: the checked range and execution synchronization above
            // apply, and this range has not been marked foreign-writable.
            unsafe { self.state.facts.load_repr(&span, range) }
        };
        value.map_err(representation_fault)
    }

    #[cfg(test)]
    pub(super) fn read(&mut self, address: u64, out: &mut [u8]) -> Result<(), Fault> {
        self.state.read(address, out)
    }

    pub(super) fn write(&mut self, address: u64, bytes: &[u8]) -> Result<(), Fault> {
        self.state.write(address, bytes)
    }

    pub(super) fn fill(&mut self, address: u64, size: u64, byte: u8) -> Result<(), Fault> {
        self.state.fill(address, size, byte)
    }

    /// # Safety
    /// The caller supplies pointer validity, initialization and synchronization.
    pub(super) unsafe fn read_pointer(
        &mut self,
        address: u64,
        out: &mut [u8],
    ) -> Result<(), Fault> {
        if let Some(reference) = self.storage_reference(address) {
            self.require_reflection_contents(&reference, out.len() as u64)?;
        }
        // SAFETY: this forwards the caller's pointer and synchronization
        // obligations unchanged to the state operation.
        unsafe { self.state.read_pointer(address, out) }
    }

    /// # Safety
    /// The caller supplies the exact readable place lifetime and excludes
    /// conflicting native access. Padding need not be initialized.
    pub(super) unsafe fn read_pointer_representation(
        &mut self,
        address: u64,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        if let Some(reference) = self.storage_reference(address) {
            self.require_reflection_contents(&reference, size as u64)?;
        }
        self.state.check(address, size as u64)?;
        if self.state.pointer_span(address, size)?.is_some() {
            let offset = usize::try_from(address - self.state.arena.base())
                .map_err(|_| self.state.invalid(address, size as u64))?;
            let span = self
                .owner
                .arena
                .span(0, self.owner.arena.reserved())
                .map_err(memory_fault)?;
            let range = offset..offset + size;
            let value = if self.state.foreign_writable(address, size as u64) {
                // SAFETY: the caller supplies live place custody and excludes
                // conflicting access; unknown foreign lanes remain opaque.
                unsafe { self.state.facts.load_foreign_repr(&span, range) }
            } else {
                // SAFETY: the caller supplies live place custody and excludes
                // conflicting access; the range is not foreign-writable.
                unsafe { self.state.facts.load_repr(&span, range) }
            };
            value.map_err(representation_fault)
        } else {
            // SAFETY: the caller supplies the live readable requested range and
            // synchronization. No initialization of aggregate padding is assumed.
            unsafe { Representation::load_external_repr(address, size) }
                .map_err(representation_fault)
        }
    }

    /// # Safety
    /// The caller supplies the exact writable place lifetime and excludes
    /// conflicting native access. `value` must be detached from the destination.
    pub(super) unsafe fn write_pointer_representation(
        &mut self,
        address: u64,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let arena = Arc::clone(&self.owner.arena);
        let retired = {
            self.state.check(address, value.len() as u64)?;
            if self.state.pointer_span(address, value.len())?.is_some() {
                let offset = usize::try_from(address - self.state.arena.base())
                    .map_err(|_| self.state.invalid(address, value.len() as u64))?;
                let owner_span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
                let range = offset..offset + value.len();
                let retired = if self.state.foreign_writable(address, value.len() as u64) {
                    // SAFETY: the caller supplies destination custody and
                    // exclusion, and the source is detached from that range.
                    unsafe {
                        self.state.facts.write_foreign_repr(
                            &owner_span,
                            range,
                            value,
                            ReferenceInterpretation::NativePointer,
                        )
                    }
                } else {
                    // SAFETY: the caller supplies destination custody and
                    // exclusion, and the source is detached from that range.
                    unsafe { self.state.facts.write_repr(&owner_span, range, value) }
                }
                .map_err(representation_fault)?;
                self.state.did_write(address, value.len() as u64, None);
                Some(retired)
            } else {
                self.state.observations = None;
                // SAFETY: source lanes are detached from the live writable
                // destination, whose lifetime and synchronization the caller owns.
                unsafe { Arena::write_external_repr(address, value.lanes()) }
                    .map_err(memory_fault)?;
                None
            }
        };
        if let Some(retired) = retired {
            self.state.retired.retire_references(retired);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn read_word(&mut self, address: u64, size: u64) -> Result<u64, Fault> {
        self.state.read_word(address, size)
    }

    #[cfg(test)]
    pub(super) fn write_word(&mut self, address: u64, size: u64, value: u64) -> Result<(), Fault> {
        self.state.write_word(address, size, value)
    }

    pub(super) fn reserve(&mut self, size: u64, align: u64) -> Result<u64, Fault> {
        self.state.reserve(size, align)
    }

    #[cfg(test)]
    pub(super) fn intern(&mut self, bytes: &[u8], align: u64) -> Result<u64, Fault> {
        self.state.intern(bytes, align)
    }

    pub(super) fn intern_representation(
        &mut self,
        value: &Representation<ReferenceInterpretation>,
        align: u64,
    ) -> Result<AllocationValue, Fault> {
        let allocation = {
            let size = (value.len() as u64).max(1);
            let address = self.state.reserve(size, align)?;
            self.state
                .register_permanent_allocations(&[(address, size)])?;
            let identity = self.state.blocks[&address].lifetime;
            self.state
                .allocations
                .get_mut(&identity)
                .expect("registered allocation")
                .alignment = align.max(1);
            let reference = StorageReference {
                view_origin: None,
                carrier_log2: 0,
                domain: self.owner.identity,
                allocation: self.state.blocks[&address].lifetime,
                offset: 0,
            };
            AllocationValue {
                address,
                pointer: std::sync::Arc::new(Representation::from_reference(
                    address.to_le_bytes(),
                    ReferenceInterpretation::Storage(reference.clone()),
                )),
                reference,
            }
        };
        self.write_reference(&allocation.reference, value)?;
        Ok(allocation)
    }

    pub(super) fn fill_reference(
        &mut self,
        reference: &StorageReference,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        self.require_reflection_contents(reference, size as u64)?;
        let range = self.reference_range(reference, size as u64)?;
        let foreign = reference.foreign_writable_in(self);
        self.fill_arena_range(range, byte, foreign, Some(reference.allocation.value))
    }

    /// # Safety
    /// The caller supplies raw destination lifetime and synchronization.
    pub(super) unsafe fn fill_pointer(
        &mut self,
        address: u64,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        self.state.check(address, size as u64)?;
        if self.state.pointer_span(address, size)?.is_some() {
            let start = (address - self.owner.arena.base()) as usize;
            let foreign = self.state.foreign_writable(address, size as u64);
            self.fill_arena_range(start..start + size, byte, foreign, None)
        } else {
            self.state.observations = None;
            // SAFETY: caller supplies a live writable external range and excludes races.
            unsafe { Arena::fill_external(address, size, byte) }.map_err(memory_fault)
        }
    }

    fn fill_arena_range(
        &mut self,
        range: Range<usize>,
        byte: u8,
        foreign: bool,
        destination: Option<ValueAllocationIdentity>,
    ) -> Result<(), Fault> {
        let arena = &self.owner.arena;
        let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
        let address = arena.base() + range.start as u64;
        let size = range.len() as u64;
        // SAFETY: checked live arena range; transaction excludes conflicting VM access.
        // Native writers require source-level synchronization.
        let retired = unsafe {
            self.state
                .facts
                .fill_initialized_with_origin(&span, range, byte, foreign)
        }
        .map_err(representation_fault)?;
        self.state.retired.retire_references(retired);
        self.state.did_write(address, size, destination);
        Ok(())
    }

    pub(super) fn zero_reference(
        &mut self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<(), Fault> {
        self.reference_range(reference, size)?;
        self.state.zero_bytes(reference.address(), size)?;
        self.state
            .did_write(reference.address(), size, Some(reference.allocation.value));
        Ok(())
    }

    /// Store a NUL-terminated copy of `bytes` as permanent compile-time
    /// storage. The returned reference lets a reply that hands the address
    /// to Jai code keep naming that storage instead of a bare word.
    pub(super) fn intern_c_string(&mut self, bytes: &[u8]) -> Result<AllocationValue, Fault> {
        let mut text = Vec::with_capacity(bytes.len() + 1);
        text.extend_from_slice(bytes);
        text.push(0);
        let value = Representation::initialized(&text).map_err(representation_fault)?;
        self.intern_representation(&value, 1)
    }

    fn release_returned_stack(&mut self, identity: ReturnedStackIdentity) {
        let mut pending = vec![identity];

        while let Some(identity) = pending.pop() {
            let stack = self
                .state
                .returned_stacks
                .get_mut(&identity)
                .expect("a returned stack root names live retained storage");
            stack.references = stack
                .references
                .checked_sub(1)
                .expect("a returned stack root is released once");
            if stack.references == 0 {
                let stack = self
                    .state
                    .returned_stacks
                    .remove(&identity)
                    .expect("the final stack root retains its entry");
                self.state.return_stack(stack.stack);
                pending.extend(stack.dependencies);
            }
        }
    }

    pub(super) fn storage_reference(&self, address: u64) -> Option<StorageReference> {
        let (base, block) = self.state.block_containing(address)?;
        Some(StorageReference {
            view_origin: None,
            carrier_log2: 0,
            domain: self.owner.identity,
            allocation: block.lifetime,
            offset: i128::from(address) - i128::from(base),
        })
    }

    fn reference_range(
        &mut self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<std::ops::Range<usize>, Fault> {
        Ok(self.checked_region(reference, size)?.1)
    }

    fn checked_region(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<(&AllocationLifetime, Range<usize>), Fault> {
        let allocation = reference.allocation_in(self)?;
        let relative = checked_allocation_offset(reference.offset, size, allocation.size)?;
        let address = reference
            .allocation
            .address
            .checked_add(relative)
            .ok_or_else(|| Fault::new("a memory reference address overflows"))?;
        let offset = address
            .checked_sub(self.owner.arena.base())
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(|| Fault::new("a memory reference lies outside its owner"))?;
        let size = usize::try_from(size)
            .map_err(|_| Fault::new("a memory reference extent is not addressable"))?;
        let end = offset
            .checked_add(size)
            .ok_or_else(|| Fault::new("a memory reference extent overflows"))?;
        allocation.compiler_authority()?;
        Ok((allocation, offset..end))
    }

    pub(super) fn require_reflection_contents(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<(), Fault> {
        if size == 0 {
            return Ok(());
        }
        Self::reflection_readable(reference.allocation_in(self)?)
    }

    fn reflection_readable(allocation: &AllocationLifetime) -> Result<(), Fault> {
        if let Some(fault) = allocation
            .type_value()
            .and_then(TypeValueAuthority::failure)
        {
            return Err(fault.clone());
        }
        if let Some(value) = allocation
            .type_value()
            .and_then(TypeValueAuthority::pending_nominal)
        {
            return Err(Fault::reflection_required(value));
        }
        Ok(())
    }

    fn checked_read_region(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<(&AllocationLifetime, Range<usize>), Fault> {
        let (allocation, range) = self.checked_region(reference, size)?;
        if size != 0 {
            Self::reflection_readable(allocation)?;
        }
        Ok((allocation, range))
    }

    pub(super) fn read_reference(
        &mut self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let (allocation, range) = self.checked_read_region(reference, size)?;
        self.read_region(range, allocation.foreign_writable)
    }

    /// Copy the representation while the same transaction holds the allocation
    /// lifetime, reflection, range, and foreign visibility proofs.
    fn read_region(
        &self,
        range: Range<usize>,
        foreign: bool,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let span = self
            .owner
            .arena
            .span(0, self.owner.arena.reserved())
            .map_err(memory_fault)?;

        // SAFETY: reference_range establishes a live extent; unknown lanes stay
        // opaque. VM transactions serialize with each other, but raw native
        // accesses on other threads require program native synchronization.
        // NativeCustody retains call backing; callback
        // admission protects route lifetime, not byte access.
        let value = if foreign {
            // SAFETY: the live extent and execution synchronization above
            // apply; foreign access requires the foreign representation load.
            unsafe { self.state.facts.load_foreign_repr(&span, range) }
        } else {
            // SAFETY: the live extent and execution synchronization above
            // apply, and this reference is not marked foreign-writable.
            unsafe { self.state.facts.load_repr(&span, range) }
        };
        value.map_err(representation_fault)
    }

    fn checked_input_region(
        &self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<(Range<usize>, bool), ReadInterrupt> {
        use super::binder_inputs::GlobalInitializerRequired;
        let (allocation, range) = self.checked_region(reference, size as u64)?;
        if let Some((key, ticket, root)) = self.pending_initializer(allocation, reference) {
            return Err(ReadInterrupt::GlobalRequired(Box::new(
                GlobalInitializerRequired {
                    key,
                    ticket,
                    allocation: root,
                },
            )));
        }
        if let Some(demand) = Self::region_input_demand(reference, allocation, size) {
            return Err(ReadInterrupt::Required(demand));
        }
        if size != 0 {
            Self::reflection_readable(allocation)?;
        }
        Ok((range, allocation.foreign_writable))
    }

    fn read_input_region(
        &self,
        reference: &StorageReference,
        size: usize,
        scalar: bool,
    ) -> Result<Loaded, super::binder_inputs::ReadInterrupt> {
        let (range, foreign) = self.checked_input_region(reference, size)?;
        if scalar
            && size <= 16
            && !foreign
            && self
                .state
                .facts
                .is_plain_initialized(range.clone(), self.state.bump)
                .map_err(representation_fault)?
        {
            let mut word = [0; 16];
            let span = self
                .owner
                .arena
                .span(range.start, size)
                .map_err(memory_fault)?;
            // SAFETY: checked_region proves lifetime/extent, is_plain_initialized
            // proves every lane initialized, and this lock excludes VM writers.
            unsafe { span.read_bytes(&mut word[..size]) }.map_err(memory_fault)?;
            Ok(Loaded::Plain(word))
        } else {
            Ok(Loaded::Value(self.read_region(range, foreign)?))
        }
    }

    /// Validate the complete descriptor before any byte access. A raw pointer
    /// can select an arena block but never replace an issued allocation identity.
    /// None denotes an admitted external range, not a failed arena check.
    fn descriptor_span(
        &self,
        pointer: DataPointerSlot<'_>,
        size: usize,
    ) -> Result<Option<RawSpan<'_>>, ReadInterrupt> {
        let address = pointer.address();
        let raw;
        let reference = if let Some(issued) = pointer.storage() {
            Some(issued)
        } else {
            raw = self.storage_reference(address);
            raw.as_ref()
        };
        let (range, foreign) = if let Some(reference) = reference {
            self.checked_input_region(reference, size)?
        } else {
            // Ordinary frames and some machine-lifetime bytes are not blocks.
            // Native exposure is independent of address-based recovery.
            self.state.check(address, size as u64)?;
            if !self.state.touches_arena(address, size) {
                if self.state.foreign {
                    return Ok(None);
                }
                return Err(self.state.invalid(address, size as u64).into());
            }
            self.state.arena_span(address, size)?;
            let start = (address - self.state.arena.base()) as usize;
            (
                start..start + size,
                self.state.foreign_writable(address, size as u64),
            )
        };
        let span = self
            .owner
            .arena
            .span(range.start, size)
            .map_err(memory_fault)?;
        if !foreign {
            self.state
                .facts
                .check_private_initialized(range, self.state.bump)
                .map_err(representation_fault)?;
        }
        Ok(Some(span))
    }

    pub(super) fn read_capture_value(
        &mut self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.require_reflection_contents(reference, size)?;
        let range = self.reference_range(reference, size)?;
        let span = self
            .owner
            .arena
            .span(0, self.owner.arena.reserved())
            .map_err(memory_fault)?;
        let (mut value, pointer_slots) = {
            if !reference.foreign_writable_in(self) {
                // SAFETY: the source owns the live allocation and capture is its
                // stable-value boundary.
                let value = unsafe { self.state.facts.load_repr(&span, range) }
                    .map_err(representation_fault)?;
                (value, Vec::new())
            } else {
                // VM references occupy at most one execution address. Use
                // that bound to find slots crossing either end of this view.
                let pointer_slots = self
                    .state
                    .facts
                    .reference_ranges_up_to(range.clone(), self.state.bump, size_of::<u64>())
                    .map_err(representation_fault)?;
                // SAFETY: capture reads a stable value; the foreign load drops
                // old interpretations and initializedness facts.
                let value = unsafe { self.state.facts.load_foreign_repr(&span, range) }
                    .map_err(representation_fault)?;
                (value, pointer_slots)
            }
        };

        for slot in pointer_slots {
            // Keep only the known slot shape, never its old target or guessed
            // initializedness. Typed capture must prove its bytes before
            // resolution; untyped export must not silently smuggle the address.
            drop(
                value
                    .attach_interpretation(slot, ReferenceInterpretation::NativePointer)
                    .map_err(|refused| representation_fault(refused.error))?,
            );
        }
        self.resolve_foreign_pointer_edges(&mut value)?;
        Ok(value)
    }

    pub(super) fn resolve_foreign_pointer_edges(
        &mut self,
        value: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let slots = value.reference_ranges().map_err(representation_fault)?;
        for slot in slots {
            if slot.len() != 8 {
                continue;
            }
            if value.initialized_bytes(slot.clone()).is_err() {
                continue;
            }
            if !matches!(
                interpreted_reference(value, slot.clone()).map_err(representation_fault)?,
                jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::NativePointer)
            ) {
                continue;
            }
            let bytes = value
                .initialized_bytes(slot.clone())
                .map_err(representation_fault)?
                .to_vec();
            let address = u64::from_ne_bytes(bytes.as_slice().try_into().expect("pointer width"));
            if address == 0 {
                // A proved null has no target to relocate. Remove only the
                // non-authorizing slot marker, using these checked zero bytes.
                drop(
                    value
                        .write_initialized(slot, &bytes)
                        .map_err(representation_fault)?,
                );
                continue;
            }
            let issued = self.state.issued.get(&address).and_then(Clone::clone);
            let interpretation = issued.or_else(|| {
                self.storage_reference(address)
                    .map(ReferenceInterpretation::Storage)
            });
            if let Some(interpretation) = interpretation {
                drop(
                    value
                        .write_reference(slot, &bytes, interpretation)
                        .map_err(|refused| representation_fault(refused.error))?,
                );
            }
        }
        Ok(())
    }

    pub(super) fn write_reference(
        &mut self,
        reference: &StorageReference,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.require_reflection_contents(reference, value.len() as u64)?;
        let range = self.reference_range(reference, value.len() as u64)?;
        let span = self
            .owner
            .arena
            .span(0, self.owner.arena.reserved())
            .map_err(memory_fault)?;
        let retired = {
            let retired = if reference.foreign_writable_in(self) {
                // SAFETY: the issued reference establishes the live range;
                // the transaction excludes VM access and the program must
                // synchronize conflicting native access.
                unsafe {
                    self.state.facts.write_foreign_repr(
                        &span,
                        range,
                        value,
                        ReferenceInterpretation::NativePointer,
                    )
                }
            } else {
                // SAFETY: the issued reference establishes the live range;
                // the transaction excludes VM access and the program must
                // synchronize conflicting native access.
                unsafe { self.state.facts.write_repr(&span, range, value) }
            }
            .map_err(representation_fault)?;
            self.state.did_write(
                reference.address(),
                value.len() as u64,
                Some(reference.allocation.value),
            );
            retired
        };
        self.state.retired.retire_references(retired);
        Ok(())
    }
}
pub(super) enum Loaded {
    Plain([u8; 16]),
    Value(Representation<ReferenceInterpretation>),
}

impl MemoryDomain {
    /// Attach an issued nominal selection to an already completed descriptor.
    /// This preserves its original reflection authority and observed bytes.
    pub(super) fn retain_type_meaning(
        &self,
        root: &StorageReference,
        value: &crate::RetainedTypeValue,
    ) -> Result<(), Fault> {
        self.transact(|transaction| {
            let authority = root
                .type_value_authority_in(transaction)
                .ok_or_else(|| Fault::new("a Type root has no original semantic authority"))?;
            if authority.source()
                != (jai_semantic_model::TypeInfoSource {
                    ty: value.reference(),
                    target: *value.target(),
                })
            {
                return Err(Fault::new(
                    "a Type root belongs to another original meaning",
                ));
            }
            if authority.nominal().is_none() {
                transaction
                    .state
                    .allocations
                    .get_mut(&root.allocation)
                    .expect("the authority authenticated this live allocation")
                    .attach()
                    .type_value = Some(TypeValueAuthority::Reflected {
                    value: value.clone(),
                    reflection: Box::new(authority),
                });
            }
            Ok(())
        })
    }

    /// Publish an actual terminal producer answer without changing its reserved
    /// bytes or revoking the nominal meaning held by existing Type slots.
    pub(super) fn fail_type_reservation(
        &self,
        root: &StorageReference,
        source: jai_semantic_model::TypeInfoSource,
        fault: Fault,
    ) -> Result<(), Fault> {
        self.transact(|transaction| {
            let authority = root.type_value_authority_in(transaction).ok_or_else(|| {
                Fault::new("a failed Type reservation lost its original authority")
            })?;
            if authority.source() != source {
                return Err(Fault::new(
                    "a failed Type reservation belongs to another source",
                ));
            }
            match authority {
                TypeValueAuthority::Nominal(value) => {
                    transaction
                        .state
                        .allocations
                        .get_mut(&root.allocation)
                        .expect("the authority authenticated this live allocation")
                        .attach()
                        .type_value = Some(TypeValueAuthority::Failed { value, fault });
                    Ok(())
                },
                TypeValueAuthority::Failed { .. } => Ok(()),
                _ => Err(Fault::new(
                    "completed reflection cannot be replaced by a failure",
                )),
            }
        })
    }

    fn transaction(&self) -> MemoryTransaction<'_> {
        MemoryTransaction {
            state: jai_ffi::lock_preserving_errno(&self.state)
                .unwrap_or_else(PoisonError::into_inner),
            retired: DeferredOwners::default(),
            owner: self,
        }
    }

    fn transact<T>(&self, operation: impl FnOnce(&mut MemoryTransaction<'_>) -> T) -> T {
        operation(&mut self.transaction())
    }

    /// Content-only decoding cannot express externally identified backing,
    /// even when the descriptor has no elements. For raw bytes a live address
    /// match can only veto folding; it never grants an issued reference.
    pub(super) fn descriptor_constant_backing(
        &self,
        issued: Option<&StorageReference>,
        address: u64,
        content_alignment: u64,
    ) -> Result<DescriptorConstantBacking, Fault> {
        self.transact(|transaction| {
            let (allocation, remaining) = if let Some(reference) = issued {
                let allocation = reference.allocation_in(transaction)?;
                // A reference to a stack allocation or to one-past a private
                // block cannot acquire the capacity of a neighbouring block.
                let remaining = transaction
                    .state
                    .blocks
                    .get(&reference.allocation.address)
                    .filter(|block| block.lifetime == reference.allocation)
                    .and_then(|block| {
                        block
                            .size
                            .checked_sub(u64::try_from(reference.offset).ok()?)
                    });
                (allocation, remaining)
            } else {
                let Some((base, block)) = transaction.state.block_containing(address) else {
                    return Ok(DescriptorConstantBacking::Contents { remaining: None });
                };
                let allocation = &transaction.state.allocations[&block.lifetime];
                (allocation, Some(block.size - (address - base)))
            };
            allocation.compiler_authority()?;
            // Folding moves data to offset zero in an element-aligned
            // constant. This must preserve even the phase of a subview.
            if issued.is_some_and(|reference| {
                let alignment = reference.carrier_align();
                alignment > content_alignment || !address.is_multiple_of(alignment)
            }) || allocation.symbolic().is_some()
                || matches!(allocation.global_origin(), Some(GlobalKey::File { .. }))
            {
                return Ok(DescriptorConstantBacking::Original);
            }
            Ok(DescriptorConstantBacking::Contents { remaining })
        })
    }

    /// Compare initialized byte ranges without releasing either lifetime.
    ///
    /// # Safety
    /// As for `read_descriptor_bytes`, the program must keep raw backing live,
    /// initialize native-origin bytes (including copies) and synchronize all native accesses.
    pub(super) unsafe fn compare_bytes(
        &self,
        left: DataPointerSlot<'_>,
        right: DataPointerSlot<'_>,
        size: usize,
        authorized: impl Fn(super::ActivationIdentity) -> bool,
    ) -> Result<Ordering, ReadInterrupt> {
        if size == 0 {
            return Ok(Ordering::Equal);
        }
        self.transact(|transaction| {
            // Channel views use guest-only addresses. Validate each whole
            // range before reading either, keeping both live under this lock.
            let select = |pointer: DataPointerSlot<'_>| -> Result<_, ReadInterrupt> {
                if pointer.storage().is_none()
                    && let Some(host) = transaction.state.channel_host(
                        pointer.address(),
                        pointer.address(),
                        size,
                        &authorized,
                    )?
                {
                    return Ok((None, Some(host)));
                }
                Ok((transaction.descriptor_span(pointer, size)?, None))
            };
            let (a, left_view) = select(left)?;
            let (b, right_view) = select(right)?;
            if let (Some(a), Some(b)) = (a, b) {
                // SAFETY: descriptor_span checked the live ranges and private
                // initialization under this transaction. It excludes VM writes;
                // the caller covers raw lifetimes and native access as above.
                return Ok(unsafe { a.compare_bytes(&b) });
            }
            // External memory has no arena span. Keep native reads bounded and
            // detached, and never construct a reference to provider memory.
            const CHUNK: usize = 256;
            let mut a = [0; CHUNK];
            let mut b = [0; CHUNK];
            for offset in (0..size).step_by(CHUNK) {
                let n = CHUNK.min(size - offset);
                let read = |address: u64, view: Option<u64>, out: &mut [u8]| {
                    // SAFETY: both full extents passed admission above; host
                    // addresses come only from the locked live view table.
                    unsafe {
                        match view {
                            Some(host) => Arena::read_external(host + offset as u64, out)
                                .map_err(memory_fault),
                            None => transaction.state.read_pointer(address + offset as u64, out),
                        }
                    }
                };
                read(left.address(), left_view, &mut a[..n])?;
                read(right.address(), right_view, &mut b[..n])?;
                let order = a[..n].cmp(&b[..n]);
                if order != Ordering::Equal {
                    return Ok(order);
                }
            }
            Ok(Ordering::Equal)
        })
    }

    /// # Safety
    /// The caller holds the byte-buffer lifetime and synchronization contract
    /// for the entire initialized output extent, including for raw pointers.
    pub(super) unsafe fn read_descriptor_bytes(
        &self,
        issued: Option<&StorageReference>,
        address: u64,
        bytes: &mut [u8],
        access: super::native_resources::ChannelAccess,
    ) -> Result<(), Fault> {
        self.transact(|transaction| {
            if let Some(reference) = issued {
                transaction.reference_range(reference, bytes.len() as u64)?;
                transaction.require_reflection_contents(reference, bytes.len() as u64)?;
                // SAFETY: reference_range checked original allocation custody;
                // the caller establishes synchronization and initialized bytes.
                unsafe { transaction.state.read_pointer(reference.address(), bytes) }
            } else if !bytes.is_empty()
                && let Some(host) =
                    transaction
                        .state
                        .channel_host(address, address, bytes.len(), |owner| access.owns(owner))?
            {
                // SAFETY: the transaction pins the exact range until copied;
                // the typed descriptor requires initialized synchronized bytes.
                unsafe { Arena::read_external(host, bytes) }.map_err(memory_fault)
            } else {
                // SAFETY: raw reads retain the caller's byte-buffer contract.
                unsafe { transaction.read_pointer(address, bytes) }
            }
        })
    }

    pub(super) fn register_issued_reference(
        &self,
        address: u64,
        interpretation: ReferenceInterpretation,
    ) {
        self.transact(|transaction| transaction.register_issued_reference(address, interpretation))
    }

    pub(super) fn issued_reference(&self, address: u64) -> Option<ReferenceInterpretation> {
        self.transact(|transaction| transaction.issued_reference(address))
    }

    pub(super) fn take_stack(&self) -> Result<Stack, Fault> {
        self.transact(|transaction| transaction.take_stack())
    }

    pub(super) fn return_stack(&self, mut stack: Stack) {
        // A cancelled run can still own open temporaries. End their lifetimes
        // even if native pins defer recycling the rest of the stack.
        stack.unwind_temporaries();
        self.transact(|transaction| transaction.return_stack(stack))
    }

    pub(super) fn retain_returned_stack(
        &self,
        mut stack: Stack,
        dependencies: Vec<ReturnedStackIdentity>,
    ) -> ReturnedStackIdentity {
        // Also used for detached storage when its execution owner goes away.
        stack.unwind_temporaries();
        self.transact(|transaction| transaction.retain_returned_stack(stack, dependencies))
    }

    pub(super) fn retain_returned_stack_root(
        &self,
        identity: ReturnedStackIdentity,
    ) -> ReturnedStackRoot {
        self.transact(|transaction| transaction.retain_returned_stack_root(identity))
    }

    pub(super) fn release_returned_stack(&self, identity: ReturnedStackIdentity) {
        self.transact(|transaction| transaction.release_returned_stack(identity))
    }

    #[cfg(test)]
    pub(super) fn push_frame(
        &self,
        stack: &mut Stack,
        size: u64,
        align: u64,
    ) -> Result<u64, Fault> {
        self.transact(|transaction| transaction.push_frame(stack, size, align))
    }

    /// Charge the complete frame to the guest stack, but issue provenance only
    /// over its compact addressable prefix. Private locals live in FrameArena.
    pub(super) fn push_mixed_frame(
        &self,
        stack: &mut Stack,
        total: u64,
        shared: u64,
        allocations: &[StackAllocation],
        align: u64,
    ) -> Result<u64, Fault> {
        self.transact(|transaction| {
            transaction
                .state
                .push_frame(stack, total, align, FrameBacking::Addressable {
                    bytes: shared,
                    allocations,
                })
        })
    }

    /// Keep private storage inside the same stack budget and nesting order,
    /// without touching the corresponding pages of the shared arena.
    pub(super) fn reserve_private_frame(
        &self,
        stack: &mut Stack,
        size: u64,
        align: u64,
    ) -> Result<u64, Fault> {
        self.transact(|transaction| {
            transaction
                .state
                .push_frame(stack, size, align, FrameBacking::Private)
        })
    }

    pub(super) fn push_stack_region(
        &self,
        stack: &mut Stack,
        size: u64,
        alignment: u64,
    ) -> Result<StorageReference, Fault> {
        self.transact(|transaction| transaction.push_stack_region(stack, size, alignment))
    }

    pub(super) fn acquire_temporary(
        &self,
        stack: &mut Stack,
        activation: usize,
        scope: Option<StorageScopeId>,
        size: u64,
        alignment: u64,
    ) -> Result<StorageReference, Fault> {
        let root = stack.frames.len();
        let top = stack.top;
        let reference = self.push_stack_region(stack, size, alignment)?;
        let index = stack.temporaries.len();
        let owner = match scope {
            Some(id) => stack.link_scope(activation, id, index, index),
            None => TemporaryOwner::Pack(stack.pack.replace(index)),
        };
        stack.temporaries.push(Temporary {
            root,
            top,
            activation,
            owner,
        });
        Ok(reference)
    }

    pub(in crate::machine) fn initialize_input(
        &self,
        reference: &StorageReference,
        key: jai_jir::BinderInputKey,
        body: jai_jir::ExecutableBodyKey,
        universe: jai_semantic_model::SemanticUniverseId,
        ty: jai_semantic_model::TypeId,
        size: u64,
        ranges: &[Range<u64>],
    ) -> Result<(), Fault> {
        self.transact(|transaction| {
            transaction.initialize_input(reference, key, body, universe, ty, size, ranges)
        })
    }

    pub(in crate::machine) fn input_value(
        &self,
        demand: &StorageInputDemand,
        answer: &Representation<ReferenceInterpretation>,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| transaction.input_value(demand, answer))
    }

    pub(in crate::machine) fn observe_input(
        &self,
        reference: &StorageReference,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| transaction.observe_input(reference, size))
    }

    pub(super) fn allocate(&self, size: u64, align: u64) -> Result<AllocationValue, HeapFailure> {
        self.transact(|transaction| transaction.allocate(size, align))
    }

    pub(super) fn allocate_with_origin(
        &self,
        size: u64,
        align: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
    ) -> Result<AllocationValue, HeapFailure> {
        self.transact(|transaction| transaction.allocate_with_origin(size, align, origin))
    }

    pub(super) fn owns(&self, address: u64) -> bool {
        self.transact(|transaction| transaction.owns(address))
    }

    #[cfg(test)]
    pub(super) fn allocation_extent(&self, address: u64) -> Option<u64> {
        self.transact(|transaction| transaction.allocation_extent(address))
    }

    pub(super) fn validate_allocator_pointer(
        &self,
        address: u64,
        reference: Option<&StorageReference>,
    ) -> Result<(), Fault> {
        self.transact(|transaction| transaction.validate_allocator_pointer(address, reference))
    }

    pub(super) fn storage_reference(&self, address: u64) -> Option<StorageReference> {
        self.transact(|transaction| transaction.storage_reference(address))
    }

    #[cfg(test)]
    pub(super) fn register_permanent_allocations(
        &self,
        allocations: &[(u64, u64)],
    ) -> Result<(), Fault> {
        self.transact(|transaction| transaction.register_permanent_allocations(allocations))
    }

    pub(super) fn free(&self, address: u64) -> Result<(), Fault> {
        self.transact(|transaction| transaction.free(address))
    }

    pub(super) fn reallocate(
        &self,
        address: u64,
        size: u64,
        align: u64,
    ) -> Result<AllocationValue, HeapFailure> {
        self.transact(|transaction| transaction.reallocate(address, size, align))
    }

    pub(super) fn bytes(&self, address: u64, size: u64) -> Result<Vec<u8>, Fault> {
        self.transact(|transaction| transaction.bytes(address, size))
    }

    /// Keep the issued allocation through admission, even when its end
    /// shares an address with the next allocation. Unlike a representation
    /// load, raw bytes must be initialized and not foreign-writable.
    pub(super) fn reference_bytes(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<Vec<u8>, Fault> {
        self.transact(|transaction| {
            transaction.checked_read_region(reference, size)?;
            transaction.bytes(reference.address(), size)
        })
    }

    pub(super) fn project_storage(
        &self,
        address: u64,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| transaction.project_storage(address, size))
    }

    #[cfg(test)]
    pub(super) fn read(&self, address: u64, out: &mut [u8]) -> Result<(), Fault> {
        self.transact(|transaction| transaction.read(address, out))
    }

    pub(super) fn write(&self, address: u64, bytes: &[u8]) -> Result<(), Fault> {
        self.transact(|transaction| transaction.write(address, bytes))
    }

    /// Publish the complete NUL-terminated contents of newly allocated text
    /// under one transaction, retaining its checked lifetime for both writes.
    pub(super) fn initialize_text(
        &self,
        storage: &StorageReference,
        bytes: &[u8],
    ) -> Result<(), Fault> {
        self.transact(|tx| {
            let len = bytes.len() as u64;
            tx.reference_range(storage, len + 1)?;
            let destination = Some(storage.allocation.value);
            tx.state
                .write_bytes(storage.address(), bytes, destination)?;
            tx.state
                .write_bytes(storage.address() + len, &[0], destination)
        })
    }

    pub(super) fn fill_reference(
        &self,
        reference: &StorageReference,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        self.transact(|tx| tx.fill_reference(reference, size, byte))
    }

    /// # Safety
    /// The caller supplies raw destination lifetime and synchronization.
    pub(super) unsafe fn fill_pointer(
        &self,
        address: u64,
        size: usize,
        byte: u8,
    ) -> Result<(), Fault> {
        self.transact(|tx| {
            // SAFETY: forward the caller's raw place obligations unchanged.
            unsafe { tx.fill_pointer(address, size, byte) }
        })
    }

    pub(super) fn fill(&self, address: u64, size: u64, byte: u8) -> Result<(), Fault> {
        self.transact(|transaction| transaction.fill(address, size, byte))
    }

    /// # Safety
    /// The caller supplies pointer validity, initialization and synchronization.
    #[cfg(test)]
    pub(super) unsafe fn read_pointer(&self, address: u64, out: &mut [u8]) -> Result<(), Fault> {
        self.transact(|transaction| {
            // SAFETY: the caller supplies the same pointer and synchronization
            // obligations required by the transaction operation.
            unsafe { transaction.read_pointer(address, out) }
        })
    }

    /// # Safety
    /// The caller supplies the exact readable place lifetime and excludes
    /// conflicting native access. Padding need not be initialized.
    pub(super) unsafe fn read_pointer_representation(
        &self,
        address: u64,
        size: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| {
            // SAFETY: the caller supplies the same place and synchronization
            // obligations required by the transaction operation.
            unsafe { transaction.read_pointer_representation(address, size) }
        })
    }

    /// # Safety
    /// The caller supplies the exact writable place lifetime and excludes
    /// conflicting native access. `value` must be detached from the destination.
    pub(super) unsafe fn write_pointer_representation(
        &self,
        address: u64,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.transact(|transaction| {
            // SAFETY: the caller supplies destination custody, exclusion and
            // a source detached from that destination.
            unsafe { transaction.write_pointer_representation(address, value) }
        })
    }

    #[cfg(test)]
    pub(super) fn read_word(&self, address: u64, size: u64) -> Result<u64, Fault> {
        self.transact(|transaction| transaction.read_word(address, size))
    }

    #[cfg(test)]
    pub(super) fn write_word(&self, address: u64, size: u64, value: u64) -> Result<(), Fault> {
        self.transact(|transaction| transaction.write_word(address, size, value))
    }

    pub(super) fn reserve(&self, size: u64, align: u64) -> Result<u64, Fault> {
        self.transact(|transaction| transaction.reserve(size, align))
    }

    #[cfg(test)]
    pub(super) fn intern(&self, bytes: &[u8], align: u64) -> Result<u64, Fault> {
        self.transact(|transaction| transaction.intern(bytes, align))
    }

    pub(super) fn intern_representation(
        &self,
        value: &Representation<ReferenceInterpretation>,
        align: u64,
    ) -> Result<AllocationValue, Fault> {
        self.transact(|transaction| transaction.intern_representation(value, align))
    }

    pub(super) fn intern_c_string(&self, bytes: &[u8]) -> Result<AllocationValue, Fault> {
        self.transact(|transaction| transaction.intern_c_string(bytes))
    }

    pub(super) fn read_input_region(
        &self,
        reference: &StorageReference,
        size: usize,
        scalar: bool,
    ) -> Result<Loaded, super::binder_inputs::ReadInterrupt> {
        self.transact(|transaction| transaction.read_input_region(reference, size, scalar))
    }

    pub(super) fn read_reference(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| transaction.read_reference(reference, size))
    }

    /// Transfer the representation within the managed arena, without staging
    /// the payload. If either allocation is native-visible the caller needs
    /// the ordinary foreign load and publication path instead. The caller has
    /// already demanded the destination global, just as for a typed store.
    pub(super) fn try_copy_private_input(
        &self,
        dest: &StorageReference,
        source: &StorageReference,
        size: usize,
    ) -> Result<bool, ReadInterrupt> {
        self.transact(|tx| {
            let (src, foreign) = tx.checked_input_region(source, size)?;
            if foreign || dest.foreign_writable_in(tx) {
                return Ok(false);
            }
            tx.require_reflection_contents(dest, size as u64)?;
            let dst = tx.reference_range(dest, size as u64)?;
            let arena = &tx.owner.arena;
            let span = arena.span(0, arena.reserved()).map_err(memory_fault)?;
            // SAFETY: both ranges name live allocations of this arena under
            // the same transaction. Neither is exposed to native writers.
            let retired = unsafe { tx.state.facts.copy_within(&span, src, dst) }
                .map_err(representation_fault)?;
            tx.state.retired.retire_references(retired);
            tx.state
                .did_write(dest.address(), size as u64, Some(dest.allocation.value));
            Ok(true)
        })
    }

    /// Read directly into detached execution slots, returning displaced owners
    /// outside the lock. A native-visible allocation still requires the normal
    /// foreign representation load; initializedness is never inferred here.
    pub(super) fn copy_reference_into(
        &self,
        reference: &StorageReference,
        target: jai_memory::WordDestination<'_, ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let retired = self.transact(|tx| {
            let size = target.len();
            let (allocation, range) = tx.checked_region(reference, size as u64)?;
            if size != 0 {
                MemoryTransaction::reflection_readable(allocation)?;
            }
            if allocation.foreign_writable {
                let value = tx.read_region(range, true)?;
                return target
                    .replace(&value, 0..size)
                    .map_err(representation_fault);
            }
            let span = tx
                .owner
                .arena
                .span(0, tx.owner.arena.reserved())
                .map_err(memory_fault)?;
            // SAFETY: checked_region proves the source is live under this transaction;
            // the target is separate, exclusively borrowed slot storage.
            unsafe { target.read_from(&tx.state.facts, &span, range) }.map_err(representation_fault)
        })?;
        drop(retired);
        Ok(())
    }

    /// Native writers do not take the VM transaction lock. Never simulate
    /// an atomic operation with ordinary reads/writes on native-visible storage.
    pub(super) fn atomic_access(
        &self,
        reference: &StorageReference,
        size: usize,
        access: AtomicAccess<Representation<ReferenceInterpretation>>,
    ) -> Result<
        Option<Representation<ReferenceInterpretation>>,
        Box<super::binder_inputs::ReadInterrupt>,
    > {
        use super::binder_inputs::{GlobalInitializerRequired, ReadInterrupt};
        let failed = |fault| Box::new(ReadInterrupt::Fault(fault));
        self.transact(|transaction| {
            transaction.state.observations = None;
            if !matches!(size, 1 | 2 | 4 | 8) || !reference.address().is_multiple_of(size as u64) {
                return Err(failed(Fault::new(
                    "atomic access needs naturally aligned scalar storage",
                )));
            }
            if reference.foreign_writable_in(transaction) {
                return Err(failed(Fault::new(
                    "CTFE atomic access requires VM-owned storage not exposed to native writes",
                )));
            }
            if let Some((key, ticket, allocation)) = transaction
                .pending_global_access(reference, size)
                .map_err(failed)?
            {
                return Err(Box::new(ReadInterrupt::GlobalRequired(Box::new(
                    GlobalInitializerRequired {
                        key,
                        ticket,
                        allocation,
                    },
                ))));
            }
            if let AtomicAccess::Store(value) = access {
                transaction
                    .write_reference(reference, &value)
                    .map_err(failed)?;
                return Ok(None);
            }
            if let Some(demand) = transaction.input_demand(reference, size).map_err(failed)? {
                return Err(Box::new(ReadInterrupt::Required(demand)));
            }
            let observed = transaction
                .read_reference(reference, size as u64)
                .map_err(failed)?;
            if let AtomicAccess::CompareExchange { expected, desired } = access
                && observed
                    .initialized_bytes(0..size)
                    .map_err(representation_fault)
                    .map_err(failed)?
                    == expected
                        .initialized_bytes(0..size)
                        .map_err(representation_fault)
                        .map_err(failed)?
            {
                transaction
                    .write_reference(reference, &desired)
                    .map_err(failed)?;
            }
            Ok(Some(observed))
        })
    }

    pub(super) fn read_capture_value(
        &self,
        reference: &StorageReference,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        self.transact(|transaction| transaction.read_capture_value(reference, size))
    }

    pub(super) fn resolve_foreign_pointer_edges(
        &self,
        value: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.transact(|transaction| transaction.resolve_foreign_pointer_edges(value))
    }

    pub(super) fn write_reference(
        &self,
        reference: &StorageReference,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.transact(|transaction| transaction.write_reference(reference, value))
    }
}

impl MemoryState {
    fn prepared_allocation_lifetime(
        size: u64,
        alignment: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
    ) -> AllocationLifetime {
        AllocationLifetime {
            size,
            alignment,
            origin,
            foreign_writable: false,
            attachments: None,
            native_uses: 0,
            pending_stack: None,
            phase: AllocationPhase::Live,
        }
    }

    fn allocation_lifetime(
        &mut self,
        address: u64,
        size: u64,
        alignment: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
    ) -> AllocationIdentity {
        self.allocation_lifetime_with_identity(
            address,
            size,
            alignment,
            origin,
            ValueAllocationIdentity::fresh().expect("allocation identities are never reused"),
        )
    }

    fn allocation_lifetime_with_identity(
        &mut self,
        address: u64,
        size: u64,
        alignment: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
        value: ValueAllocationIdentity,
    ) -> AllocationIdentity {
        let identity = AllocationIdentity { value, address };
        self.allocations.insert(
            identity,
            Self::prepared_allocation_lifetime(size, alignment, origin),
        );
        identity
    }

    fn new(arena: Arc<Arena>, domain: Weak<MemoryDomain>) -> Self {
        let classes = (LARGEST_CLASS.trailing_zeros() - SMALLEST_CLASS_SHIFT + 1) as usize;
        Self {
            waiters: Vec::new(),
            limit: arena.reserved(),
            channels: BTreeMap::new(),
            arena,
            bump: 0,
            free_stacks: Vec::new(),
            returned_stacks: BTreeMap::new(),
            pending_stacks: BTreeMap::new(),
            blocks: BTreeMap::new(),
            compiler_blocks: BTreeMap::new(),
            foreign_allocations: BTreeMap::new(),
            free_classes: vec![Vec::new(); classes],
            free_large: BTreeMap::new(),
            foreign: false,
            issued: BTreeMap::new(),
            facts: ArenaRepresentation::default(),
            observations: None,
            domain,
            allocations: HashMap::default(),
            retired_frames: BTreeMap::new(),
            retired_points: BTreeMap::new(),
            retired_pin_runs: BTreeMap::new(),
            #[cfg(test)]
            pin_run_insertions: 0,
            globals: HashMap::default(),
            hosted_argv: None,
            retired: DeferredOwners::default(),
        }
    }

    /// A stack for a new run, reusing one a finished run gave back.
    pub(super) fn take_stack(&mut self) -> Result<Stack, Fault> {
        let (base, may_have_retired_pins) = match self.free_stacks.pop() {
            Some((base, maybe)) => {
                let limit = base.saturating_add(STACK_BYTES as u64);
                let has_pins = maybe
                    && (self.retired_frames.range(base..limit).next().is_some()
                        || self.retired_points.range(base..limit).next().is_some());
                (base, has_pins)
            },
            None => (
                self.extend_stack(STACK_BYTES as u64, 16)
                    .map_err(HeapFailure::into_fault)?,
                false,
            ),
        };
        Ok(Stack {
            base,
            top: base,
            frames: Vec::new(),
            temporaries: Vec::new(),
            pack: None,
            scopes: HashMap::default(),
            may_have_retired_pins,
            domain: self.domain.clone(),
        })
    }

    pub(super) fn return_stack(&mut self, stack: Stack) {
        let pinned_frames = stack
            .frames
            .iter()
            .filter(|frame| {
                self.allocations
                    .get(&frame.allocation)
                    .is_some_and(|allocation| allocation.native_uses != 0)
            })
            .count();
        if pinned_frames != 0 {
            let owner = std::num::NonZeroU64::new(stack.base).expect("mapped stack base");
            for frame in &stack.frames {
                if let Some(allocation) = self.allocations.get_mut(&frame.allocation) {
                    allocation.pending_stack = Some(owner);
                }
            }
            let old = self.pending_stacks.insert(stack.base, PendingStack {
                stack,
                pinned_frames,
            });
            debug_assert!(old.is_none(), "one owner returns a stack once");
            return;
        }
        self.recycle_stack(stack);
    }

    fn recycle_stack(&mut self, stack: Stack) {
        for frame in &stack.frames {
            self.retire_allocation(frame.allocation);
            self.blocks.remove(&frame.address());
        }
        // The first (lowest) stack has the dense prefix. Once returned, keep
        // it next in line even when another activation finishes later. Never
        // prefer an earlier reservation that might still have pinned holes.
        let mut next = (stack.base, stack.may_have_retired_pins);
        if let Some(top) = self.free_stacks.last_mut()
            && top.0 < next.0
            && !top.1
        {
            std::mem::swap(top, &mut next);
        }
        self.free_stacks.push(next);
    }

    /// Reserve `size` bytes on `stack`; only addressable frames need physical zeroing.
    fn push_frame(
        &mut self,
        stack: &mut Stack,
        size: u64,
        align: u64,
        backing: FrameBacking<'_>,
    ) -> Result<u64, Fault> {
        let align = align.max(16);
        let mut start = stack.frame_start(align)?;
        if stack.may_have_retired_pins {
            // Only retiring a frame on this stack (or taking a stack back
            // from the pool) can introduce a pinned interval in this slot.
            if self.retired_frames.is_empty() && self.retired_points.is_empty() {
                stack.may_have_retired_pins = false;
            } else {
                loop {
                    let candidate_end = start
                        .checked_add(size)
                        .ok_or_else(|| Fault::new("compile-time stack overflow"))?;
                    let pinned = if size != 0 {
                        let mut overlap = self
                            .retired_pin_runs
                            .range(..candidate_end)
                            .next_back()
                            .and_then(|(_, &run_end)| (run_end > start).then_some(run_end));
                        if overlap.is_none() && !self.retired_points.is_empty() {
                            overlap = self
                                .retired_points
                                .range((
                                    std::ops::Bound::Excluded(start),
                                    std::ops::Bound::Excluded(candidate_end),
                                ))
                                .next()
                                .map(|(&point, _)| point);
                        }
                        overlap
                    } else {
                        self.retired_frames
                            .range(..start)
                            .next_back()
                            .and_then(|(_, &end)| (start < end).then_some(end))
                    };
                    let Some(end) = pinned else {
                        break;
                    };
                    start = checked_align_up_absolute(end, align)
                        .ok_or_else(|| Fault::new("compile-time stack overflow"))?;
                }
            }
        }
        let end = stack.frame_end(start, size)?;
        let owner = stack.domain.upgrade().expect("a live stack owner");
        let mut record = |allocation| {
            stack.frames.push(StorageReference {
                allocation,
                domain: owner.identity,
                view_origin: None,
                carrier_log2: 0,
                offset: 0,
            })
        };
        match backing {
            FrameBacking::Addressable { bytes, allocations } if !allocations.is_empty() => {
                self.zero_bytes(start, bytes)?;
                for root in allocations {
                    record(self.allocation_lifetime(
                        start + root.offset,
                        root.size,
                        root.align,
                        jai_semantic_model::DataImageAllocationOrigin::Borrowed,
                    ));
                }
            },
            FrameBacking::Private | FrameBacking::Addressable { .. } => {
                // The VM owns the contents in its local buffer. Discard facts
                // left by any prior addressable frame at this stack interval.
                let offset = (start - self.arena.base()) as usize;
                let retired = self
                    .facts
                    .forget(offset..offset + size as usize, self.bump)
                    .map_err(representation_fault)?;
                self.retired.retire_references(retired);
                // A stack reservation, not an allocation whose address can be
                // recovered by an ordinary storage or native reference.
                record(AllocationIdentity {
                    value: ValueAllocationIdentity::fresh()
                        .expect("allocation identities are never reused"),
                    address: start,
                });
            },
        }
        stack.top = end;
        Ok(start)
    }

    pub(super) fn allocate(&mut self, size: u64, align: u64) -> Result<u64, HeapFailure> {
        let reservation = AllocationReservation::fresh()
            .map_err(|error| HeapFailure::Fault(Fault::new(error.to_string())))?;
        self.allocate_reserved(size, align, reservation)
            .map_err(|(failure, _)| failure)
    }

    pub(super) fn allocate_with_origin(
        &mut self,
        size: u64,
        align: u64,
        origin: jai_semantic_model::DataImageAllocationOrigin,
    ) -> Result<u64, HeapFailure> {
        let address = self.allocate(size, align)?;
        let identity = self.blocks[&address].lifetime;
        self.allocations
            .get_mut(&identity)
            .expect("new allocation")
            .origin = origin;
        Ok(address)
    }

    fn allocate_reserved(
        &mut self,
        size: u64,
        align: u64,
        reservation: AllocationReservation,
    ) -> Result<u64, (HeapFailure, AllocationReservation)> {
        let (address, size, capacity) = match self.prepare_heap_storage(size, align) {
            Ok(storage) => storage,
            Err(failure) => return Err((failure, reservation)),
        };
        let lifetime = self.allocation_lifetime_with_identity(
            address,
            size,
            align.max(16),
            jai_semantic_model::DataImageAllocationOrigin::DefaultIssued,
            reservation.into_identity(),
        );
        self.blocks.insert(address, AllocationBlock {
            size,
            capacity,
            freeable: true,
            lifetime,
        });
        Ok(address)
    }

    fn prepare_heap_storage(
        &mut self,
        size: u64,
        align: u64,
    ) -> Result<(u64, u64, u64), HeapFailure> {
        let size = size.max(1);
        let align = align.max(16);
        if !align.is_power_of_two() {
            return Err(HeapFailure::Fault(memory_fault(
                MemoryError::InvalidAlignment(align as usize),
            )));
        }
        let (address, capacity) = match class_index(size) {
            Some(index) => {
                let capacity = class_size(index);
                let reusable = self.free_classes[index]
                    .iter()
                    .rposition(|address| address.is_multiple_of(align));
                if let Some(position) = reusable {
                    let address = self.free_classes[index].remove(position);
                    if let Err(fault) = self.zero_bytes(address, capacity) {
                        self.free_classes[index].insert(position, address);
                        return Err(HeapFailure::Fault(fault));
                    }
                    (address, capacity)
                } else {
                    (
                        self.extend(capacity, align.max(capacity.min(4096)))?,
                        capacity,
                    )
                }
            },
            None => {
                let reusable = self.free_large.get(&size).and_then(|addresses| {
                    addresses
                        .iter()
                        .rposition(|address| address.is_multiple_of(align))
                });
                if let Some(position) = reusable {
                    let addresses = self
                        .free_large
                        .get_mut(&size)
                        .expect("the selected free class exists");
                    let address = addresses.remove(position);
                    if let Err(fault) = self.zero_bytes(address, size) {
                        self.free_large
                            .get_mut(&size)
                            .expect("the selected free class remains")
                            .insert(position, address);
                        return Err(HeapFailure::Fault(fault));
                    }
                    (address, size)
                } else {
                    (self.extend(size, align)?, size)
                }
            },
        };
        Ok((address, size, capacity))
    }

    pub(super) fn owns(&self, address: u64) -> bool {
        self.blocks
            .get(&address)
            .is_some_and(|block| block.freeable)
    }

    fn block_containing(&self, address: u64) -> Option<(u64, &AllocationBlock)> {
        let (&base, block) = self.blocks.range(..=address).next_back()?;
        (address - base < block.size).then_some((base, block))
    }

    #[cfg(test)]
    pub(super) fn allocation_extent(&self, address: u64) -> Option<u64> {
        let (base, block) = self.block_containing(address)?;
        Some(block.size - (address - base))
    }

    fn mark_foreign_writable(&mut self, identity: AllocationIdentity) {
        let allocation = self
            .allocations
            .get_mut(&identity)
            .expect("validated native root");
        allocation.foreign_writable = true;
        if allocation.size != 0 {
            let old = self.foreign_allocations.insert(identity.address, identity);
            debug_assert!(
                old.is_none(),
                "native exposure is recorded once per allocation"
            );
        }
    }

    fn foreign_writable(&self, address: u64, size: u64) -> bool {
        let Some((&base, identity)) = self.foreign_allocations.range(..=address).next_back() else {
            return false;
        };
        // In-place resize changes the extent, not the exposure or identity.
        self.allocations[identity]
            .size
            .checked_sub(address - base)
            .is_some_and(|remaining| size <= remaining)
    }

    /// Track persistent image or constant storage without making it freeable.
    pub(super) fn register_permanent_allocations(
        &mut self,
        allocations: &[(u64, u64)],
    ) -> Result<(), Fault> {
        let prepared = self.prepare_permanent_blocks(allocations)?;
        for (address, block, lifetime) in prepared {
            self.allocations.insert(block.lifetime, lifetime);
            self.blocks.insert(address, block);
        }
        Ok(())
    }

    fn prepare_permanent_blocks(
        &self,
        allocations: &[(u64, u64)],
    ) -> Result<Vec<(u64, AllocationBlock, AllocationLifetime)>, Fault> {
        let mut new_ranges = Vec::new();
        jai_memory::metadata_allocation(new_ranges.try_reserve_exact(allocations.len()));
        for &(address, size) in allocations {
            if size == 0 {
                continue;
            }
            let size_usize = usize::try_from(size).map_err(|_| self.invalid(address, size))?;
            {
                let _span = self.arena_span(address, size_usize)?;
            }
            let end = address
                .checked_add(size)
                .ok_or_else(|| self.invalid(address, size))?;
            if let Some(existing) = self.blocks.get(&address) {
                if existing.freeable || size > existing.size {
                    return Err(Fault::new(format!(
                        "permanent allocation at {address:#x} conflicts with its existing owner"
                    )));
                }
                continue;
            }

            if let Some((&previous_address, previous)) = self.blocks.range(..address).next_back() {
                let previous_end = previous_address
                    .checked_add(previous.capacity)
                    .ok_or_else(|| self.invalid(previous_address, previous.capacity))?;
                if address < previous_end {
                    return Err(Fault::new(format!(
                        "permanent allocation at {address:#x} overlaps an existing allocation"
                    )));
                }
            }
            if let Some((&next_address, _)) = self.blocks.range(address..).next()
                && next_address < end
            {
                return Err(Fault::new(format!(
                    "permanent allocation at {address:#x} overlaps an existing allocation"
                )));
            }
            new_ranges.push((address, size));
        }
        new_ranges.sort_unstable_by_key(|(address, _)| *address);
        for pair in new_ranges.windows(2) {
            let (address, size) = pair[0];
            let end = address
                .checked_add(size)
                .ok_or_else(|| self.invalid(address, size))?;
            if pair[1].0 < end {
                return Err(Fault::new(format!(
                    "permanent allocations overlap at {:#x}",
                    pair[1].0
                )));
            }
        }

        let mut prepared = Vec::new();
        jai_memory::metadata_allocation(prepared.try_reserve_exact(new_ranges.len()));
        for (address, size) in new_ranges {
            let identity =
                ValueAllocationIdentity::fresh().map_err(|error| Fault::new(error.to_string()))?;
            prepared.push((
                address,
                AllocationBlock {
                    size,
                    capacity: size,
                    freeable: false,
                    lifetime: AllocationIdentity {
                        value: identity,
                        address,
                    },
                },
                // Only the enclosing image is arena-aligned. Each allocation
                // starts byte-aligned until its own description is published.
                Self::prepared_allocation_lifetime(
                    size,
                    1,
                    jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                ),
            ));
        }
        Ok(prepared)
    }

    pub(super) fn free(
        &mut self,
        address: u64,
    ) -> Result<jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>, Fault> {
        if address == 0 {
            return self
                .facts
                .forget(0..0, self.arena.reserved())
                .map_err(representation_fault);
        }
        if !self.owns(address) {
            return Err(Fault::new(format!(
                "free of {address:#x}, which is not a live heap allocation"
            )));
        }
        let capacity = self
            .blocks
            .get(&address)
            .expect("owned allocation has a block record")
            .capacity;
        let start = address
            .checked_sub(self.arena.base())
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(|| self.invalid(address, capacity))?;
        let length = usize::try_from(capacity).map_err(|_| self.invalid(address, capacity))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| self.invalid(address, capacity))?;
        let retired = self
            .facts
            .forget(start..end, self.arena.reserved())
            .map_err(representation_fault)?;
        self.release_block_record(address);
        Ok(retired)
    }

    fn release_block_record(&mut self, address: u64) {
        let block = self
            .blocks
            .remove(&address)
            .expect("a released allocation has a block record");
        let allocation = self
            .allocations
            .get_mut(&block.lifetime)
            .expect("a live heap block has canonical metadata");
        if matches!(
            allocation.symbolic(),
            Some(SymbolicAllocation::Compiler { .. })
        ) {
            let removed = self.compiler_blocks.remove(&address);
            debug_assert_eq!(removed, Some(block.lifetime));
        }
        if allocation.native_uses != 0 {
            allocation.phase = AllocationPhase::RetiredHeap {
                capacity: block.capacity,
            };
            self.observe_retirement(block.lifetime);
        } else {
            self.retire_allocation(block.lifetime);
            self.recycle_block(address, block.capacity);
        }
    }

    fn recycle_block(&mut self, address: u64, capacity: u64) {
        let addresses = match class_index(capacity) {
            Some(index) => &mut self.free_classes[index],
            None => self.free_large.entry(capacity).or_default(),
        };
        jai_memory::metadata_allocation(addresses.try_reserve(1));
        addresses.push(address);
    }

    /// Resize a heap block, moving it when it cannot grow in place. A null
    /// address allocates; the bytes both sizes share are preserved.
    pub(super) fn reallocate(
        &mut self,
        address: u64,
        size: u64,
        align: u64,
    ) -> Result<
        (
            u64,
            Option<jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>>,
        ),
        HeapFailure,
    > {
        if address == 0 {
            return self.allocate(size, align).map(|address| (address, None));
        }
        let old = self
            .blocks
            .get(&address)
            .filter(|block| block.freeable)
            .cloned()
            .ok_or_else(|| {
                HeapFailure::Fault(Fault::new(format!(
                    "resize of {address:#x}, which is not a live heap allocation"
                )))
            })?;
        let requested_alignment = align.max(16);
        if !requested_alignment.is_power_of_two() {
            return Err(HeapFailure::Fault(memory_fault(
                MemoryError::InvalidAlignment(requested_alignment as usize),
            )));
        }
        if size <= old.capacity && address.is_multiple_of(requested_alignment) {
            self.observe_retirement(old.lifetime);
            let retired = if size < old.size {
                let start = usize::try_from(address - self.arena.base())
                    .map_err(|_| HeapFailure::OutOfMemory)?;
                let from = start
                    .checked_add(size.max(1) as usize)
                    .ok_or(HeapFailure::OutOfMemory)?;
                let to = start
                    .checked_add(old.size as usize)
                    .ok_or(HeapFailure::OutOfMemory)?;
                Some(
                    self.facts
                        .forget(from..to, self.arena.reserved())
                        .map_err(|error| HeapFailure::Fault(representation_fault(error)))?,
                )
            } else {
                None
            };
            if size > old.size {
                self.zero_bytes(address + old.size, size - old.size)
                    .map_err(HeapFailure::Fault)?;
            }
            self.blocks.insert(address, AllocationBlock {
                size: size.max(1),
                capacity: old.capacity,
                freeable: true,
                lifetime: old.lifetime,
            });
            self.allocations
                .get_mut(&old.lifetime)
                .expect("live resized allocation")
                .size = size.max(1);
            return Ok((address, retired));
        }
        let moved = self.allocate(size, align)?;
        match self.copy_and_forget_reallocation(address, moved, old.size.min(size), old.capacity) {
            Ok(retired) => {
                self.release_block_record(address);
                Ok((moved, Some(retired)))
            },
            Err(error) => {
                self.release_block_record(moved);
                Err(HeapFailure::Fault(error))
            },
        }
    }

    fn copy_and_forget_reallocation(
        &mut self,
        source: u64,
        destination: u64,
        copy_size: u64,
        expired_size: u64,
    ) -> Result<jai_memory::RetiredRepresentationReferences<ReferenceInterpretation>, Fault> {
        let expired_length =
            usize::try_from(expired_size).map_err(|_| self.invalid(source, expired_size))?;
        self.arena_span(source, expired_length)?;
        let copy_length =
            usize::try_from(copy_size).map_err(|_| self.invalid(source, copy_size))?;
        self.arena_span(source, copy_length)?;
        self.arena_span(destination, copy_length)?;
        let source_start = usize::try_from(source - self.arena.base())
            .map_err(|_| self.invalid(source, copy_size))?;
        let destination_start = usize::try_from(destination - self.arena.base())
            .map_err(|_| self.invalid(destination, copy_size))?;
        let expired_end = source_start
            .checked_add(expired_length)
            .ok_or_else(|| self.invalid(source, expired_size))?;
        let copied_end = source_start
            .checked_add(copy_length)
            .ok_or_else(|| self.invalid(source, copy_size))?;
        let destination_end = destination_start
            .checked_add(copy_length)
            .ok_or_else(|| self.invalid(destination, copy_size))?;
        let arena = Arc::clone(&self.arena);
        let span = arena.span(0, self.bump).map_err(memory_fault)?;
        // SAFETY: the allocator blocks are disjoint and guest access is excluded.
        unsafe {
            self.facts.copy_and_forget(
                &span,
                source_start..copied_end,
                destination_start..destination_end,
                source_start..expired_end,
            )
        }
        .map_err(representation_fault)
    }

    fn extend(&mut self, size: u64, align: u64) -> Result<u64, HeapFailure> {
        self.extend_reservation(size, align, true)
    }

    fn extend_stack(&mut self, size: u64, align: u64) -> Result<u64, HeapFailure> {
        let address = self.extend_reservation(size, align, false)?;
        let start = (address - self.arena.base()) as usize;
        // This is a new reservation, not a frame push or a recycled stack.
        self.facts.prefer_dense_prefix(start..self.bump);
        Ok(address)
    }

    fn extend_reservation(
        &mut self,
        size: u64,
        align: u64,
        zero: bool,
    ) -> Result<u64, HeapFailure> {
        let size = usize::try_from(size).map_err(|_| HeapFailure::OutOfMemory)?;
        let align = usize::try_from(align).map_err(|_| HeapFailure::OutOfMemory)?;
        if !align.is_power_of_two() {
            return Err(HeapFailure::Fault(memory_fault(
                MemoryError::InvalidAlignment(align),
            )));
        }
        let base = self.arena.base();
        let cursor = base
            .checked_add(u64::try_from(self.bump).map_err(|_| HeapFailure::OutOfMemory)?)
            .ok_or(HeapFailure::OutOfMemory)?;
        let address =
            checked_align_up_absolute(cursor, align as u64).ok_or(HeapFailure::OutOfMemory)?;
        let start = usize::try_from(address.checked_sub(base).ok_or(HeapFailure::OutOfMemory)?)
            .map_err(|_| HeapFailure::OutOfMemory)?;
        let end = start.checked_add(size).ok_or(HeapFailure::OutOfMemory)?;
        if end > self.limit {
            return Err(HeapFailure::OutOfMemory);
        }
        if zero {
            let span = self
                .arena
                .commit(start, size)
                .map_err(HeapFailure::from_memory_error)?;
            // SAFETY: fresh bump bytes have no prior guest owner and this
            // sequential Memory operation excludes conflicting access.
            unsafe { span.fill(0) };
        }
        self.bump = end;
        Ok(address)
    }

    /// Physical initialization before placement (or after resize notification).
    /// Overwriting live storage through zero_reference also requires did_write.
    fn zero_bytes(&mut self, address: u64, size: u64) -> Result<(), Fault> {
        if size == 0 {
            return Ok(());
        }
        let length = usize::try_from(size).map_err(|_| self.invalid(address, size))?;
        self.arena_span(address, length)?;
        let offset = usize::try_from(address - self.arena.base())
            .map_err(|_| self.invalid(address, size))?;
        let arena = Arc::clone(&self.arena);
        let storage = arena.span(0, self.bump).map_err(memory_fault)?;
        // SAFETY: allocator ownership excludes access; physical zeros leave source lanes unknown.
        let retired = unsafe {
            self.facts
                .fill_unknown(&storage, offset..offset + length, 0)
        }
        .map_err(representation_fault)?;
        self.retired.retire_references(retired);
        Ok(())
    }

    /// Commit the effects common to overwriting managed storage. Fast scalar
    /// windows exclude pending inputs, but still notify observers.
    fn did_write(&mut self, address: u64, size: u64, destination: Option<ValueAllocationIdentity>) {
        if size == 0 {
            return;
        }
        self.observe_write(address, size, destination);
        let end = address.saturating_add(size);
        for (&base, block) in self.blocks.range(..end).rev() {
            if base.saturating_add(block.size) <= address {
                break;
            }
            let lifetime = self
                .allocations
                .get_mut(&block.lifetime)
                .expect("live input allocation");
            let Some(attachments) = lifetime.attachments.as_deref_mut() else {
                continue;
            };
            let Some(region) = attachments.input.as_mut() else {
                continue;
            };
            let start = address.saturating_sub(base);
            let relative_end = end.saturating_sub(base);
            let mut remaining = Vec::new();
            for range in &region.remaining {
                if range.start < start {
                    remaining.push(range.start..range.end.min(start));
                }
                if relative_end < range.end {
                    remaining.push(range.start.max(relative_end)..range.end);
                }
            }
            region.remaining = remaining;
            if region.remaining.is_empty() {
                attachments.input = None;
            }
        }
    }

    pub(super) fn bytes(&self, address: u64, size: u64) -> Result<Vec<u8>, Fault> {
        if size == 0 {
            return Ok(Vec::new());
        }
        let size = usize::try_from(size).map_err(|_| self.invalid(address, size))?;
        let mut bytes = vec![0; size];
        self.read(address, &mut bytes)?;
        Ok(bytes)
    }

    fn arena_span(&self, address: u64, size: usize) -> Result<RawSpan<'_>, Fault> {
        let size_u64 = u64::try_from(size).map_err(|_| self.invalid(address, u64::MAX))?;
        self.check(address, size_u64)?;
        let offset = address
            .checked_sub(self.arena.base())
            .and_then(|offset| usize::try_from(offset).ok())
            .ok_or_else(|| self.invalid(address, size_u64))?;
        if offset > self.bump || size > self.bump - offset {
            return Err(self.invalid(address, size_u64));
        }
        // The bump includes alignment gaps and whole reserved stacks. Back
        // only the concrete bytes, including new addressable frame storage
        // before zero_bytes publishes any roots to native code.
        self.arena.commit(offset, size).map_err(memory_fault)
    }

    /// Only a disjoint provider range may bypass arena admission. In
    /// particular a failed page commit must retain its native error.
    fn pointer_span(&self, address: u64, size: usize) -> Result<Option<RawSpan<'_>>, Fault> {
        match self.arena_span(address, size) {
            Ok(span) => Ok(Some(span)),
            Err(_) if self.foreign && !self.touches_arena(address, size) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Read an owned arena range into caller-owned scratch.
    pub(super) fn read(&self, address: u64, out: &mut [u8]) -> Result<(), Fault> {
        let size = out.len() as u64;
        if size == 0 {
            return Ok(());
        }
        self.check(address, size)?;
        let span = self.arena_span(address, out.len())?;
        if self.foreign_writable(address, size) {
            return Err(Fault::new(
                "foreign-writable bytes require a typed native read",
            ));
        }
        let offset = usize::try_from(address - self.arena.base())
            .map_err(|_| self.invalid(address, size))?;
        self.facts
            .check_initialized(offset..offset + out.len(), self.bump)
            .map_err(representation_fault)?;
        // SAFETY: sequential VM ownership excludes conflicting access and
        // `out` is caller-owned scratch. This legacy byte-copy path assumes
        // the requested bytes are initialized; 381 owns exact byte validity.
        unsafe { span.read_bytes(out) }.map_err(memory_fault)
    }

    pub(super) fn write(&mut self, address: u64, bytes: &[u8]) -> Result<(), Fault> {
        self.write_bytes(address, bytes, None)
    }

    fn write_bytes(
        &mut self,
        address: u64,
        bytes: &[u8],
        destination: Option<ValueAllocationIdentity>,
    ) -> Result<(), Fault> {
        let size = bytes.len() as u64;
        if size == 0 {
            return Ok(());
        }
        self.check(address, size)?;
        self.arena_span(address, bytes.len())?;
        let offset = usize::try_from(address - self.arena.base())
            .map_err(|_| self.invalid(address, size))?;
        let arena = Arc::clone(&self.arena);
        let storage = arena.span(0, self.bump).map_err(memory_fault)?;
        // SAFETY: sequential VM ownership excludes conflicting access and
        // `bytes` is caller-owned scratch, not a guest span.
        let retired = unsafe {
            self.facts
                .write_initialized_bytes(&storage, offset..offset + bytes.len(), bytes)
        }
        .map_err(representation_fault)?;
        self.did_write(address, size, destination);
        self.retired.retire_references(retired);
        Ok(())
    }

    pub(super) fn fill(&mut self, address: u64, size: u64, byte: u8) -> Result<(), Fault> {
        if size == 0 {
            return Ok(());
        }
        self.check(address, size)?;
        let size_usize = usize::try_from(size).map_err(|_| self.invalid(address, size))?;
        self.arena_span(address, size_usize)?;
        let offset = usize::try_from(address - self.arena.base())
            .map_err(|_| self.invalid(address, size))?;
        let arena = Arc::clone(&self.arena);
        let storage = arena.span(0, self.bump).map_err(memory_fault)?;
        // SAFETY: sequential VM ownership excludes conflicting access.
        let retired = unsafe {
            self.facts
                .fill_initialized(&storage, offset..offset + size_usize, byte)
        }
        .map_err(representation_fault)?;
        self.did_write(address, size, None);
        self.retired.retire_references(retired);
        Ok(())
    }

    /// Read a Jai/native pointer into owned scratch.
    ///
    /// # Safety
    /// The caller must establish that the requested bytes are initialized and
    /// source-level synchronized. For provider-owned addresses, they must also
    /// be live and readable. The `foreign` flag only preserves the existing
    /// sequential admission gate; it is not pointer provenance.
    pub(super) unsafe fn read_pointer(&self, address: u64, out: &mut [u8]) -> Result<(), Fault> {
        if out.is_empty() {
            return Ok(());
        }
        let size = out.len() as u64;
        self.check(address, size)?;
        if let Some(span) = self.pointer_span(address, out.len())? {
            if !self.foreign_writable(address, size) {
                let start = (address - self.arena.base()) as usize;
                self.facts
                    .check_private_initialized(start..start + out.len(), self.bump)
                    .map_err(representation_fault)?;
            }
            // SAFETY: this typed byte read requires initialized native data,
            // including native bytes copied into a private buffer. The shadow
            // check covers the remaining lanes; the caller excludes races.
            return unsafe { span.read_bytes(out) }.map_err(memory_fault);
        }
        // SAFETY: the caller supplies provider validity, lifetime,
        // initializedness and synchronization.
        unsafe { Arena::read_external(address, out) }.map_err(memory_fault)
    }

    /// Read an integer of `size` bytes (at most 8), zero-extended.
    #[cfg(test)]
    pub(super) fn read_word(&self, address: u64, size: u64) -> Result<u64, Fault> {
        if size > 8 {
            return Err(Fault::new("a scalar memory read cannot exceed 8 bytes"));
        }
        let mut buffer = [0u8; 8];
        self.read(address, &mut buffer[..size as usize])?;
        Ok(u64::from_le_bytes(buffer))
    }

    #[cfg(test)]
    pub(super) fn write_word(&mut self, address: u64, size: u64, value: u64) -> Result<(), Fault> {
        self.write(address, &value.to_le_bytes()[..size as usize])
    }

    /// Claim `size` bytes outside every allocator and return their address.
    pub(super) fn reserve(&mut self, size: u64, align: u64) -> Result<u64, Fault> {
        self.extend(size, align).map_err(HeapFailure::into_fault)
    }

    /// Store `bytes` in machine-lifetime data storage.
    #[cfg(test)]
    pub(super) fn intern(&mut self, bytes: &[u8], align: u64) -> Result<u64, Fault> {
        let size = bytes.len().max(1) as u64;
        let address = self
            .extend(size, align.max(1))
            .map_err(HeapFailure::into_fault)?;
        self.write(address, bytes)?;
        Ok(address)
    }

    fn check(&self, address: u64, size: u64) -> Result<(), Fault> {
        if address < NULL_PAGE {
            return Err(Fault::program_behavior(
                ProgramBehaviorKind::NullDereference,
                format!("null pointer dereference (address {address:#x})"),
            ));
        }
        if address.checked_add(size).is_none() {
            return Err(self.invalid(address, size));
        }
        Ok(())
    }

    fn touches_arena(&self, address: u64, size: usize) -> bool {
        let base = self.arena.base();
        let Some(size) = u64::try_from(size).ok() else {
            return true;
        };
        let Some(end) = address.checked_add(size) else {
            return true;
        };
        let arena_end = base.saturating_add(self.arena.reserved() as u64);
        address < arena_end && end > base
    }

    fn invalid(&self, address: u64, size: u64) -> Fault {
        Fault::program_behavior(
            ProgramBehaviorKind::MemoryAccess,
            format!("invalid memory access of {size} bytes at {address:#x}"),
        )
    }

    fn insert_retired_pin_run(&mut self, addr: u64, end: u64) {
        #[cfg(test)]
        {
            self.pin_run_insertions += 1;
        }
        if end <= addr {
            return;
        }
        let mut new_start = addr;
        let mut new_end = end;
        if let Some((&prev_start, &prev_end)) =
            self.retired_pin_runs.range(..=new_start).next_back()
            && checked_align_up_absolute(prev_end, 16).is_some_and(|aligned| aligned >= new_start)
        {
            self.retired_pin_runs.remove(&prev_start);
            new_start = prev_start;
            new_end = new_end.max(prev_end);
        }
        while let Some((&next_start, &next_end)) = self.retired_pin_runs.range(new_start..).next() {
            if !checked_align_up_absolute(new_end, 16).is_some_and(|aligned| aligned >= next_start)
            {
                break;
            }
            self.retired_pin_runs.remove(&next_start);
            new_end = new_end.max(next_end);
        }
        self.retired_pin_runs.insert(new_start, new_end);
    }

    fn remove_retired_frame(&mut self, start: u64, end: u64) {
        if start == end {
            let count = self.retired_points.get_mut(&start).expect("retired point");
            *count -= 1;
            if *count == 0 {
                self.retired_points.remove(&start);
            }
            return;
        }
        let removed = self.retired_frames.remove(&start);
        debug_assert_eq!(removed, Some(end));
        let (&first, &last) = self
            .retired_pin_runs
            .range(..=start)
            .next_back()
            .expect("retired frame belongs to a run");
        self.retired_pin_runs.remove(&first);
        // Placement forbids overlapping nonempty frames. Removing one makes
        // its aligned start reusable; trim only the two bordering intervals,
        // excluding any alignment padding after the left neighbor's true end.
        if first < start {
            let (_, &left_end) = self
                .retired_frames
                .range(..start)
                .next_back()
                .expect("left neighbor");
            self.retired_pin_runs.insert(first, left_end);
        }
        if end < last {
            let (&right_start, _) = self
                .retired_frames
                .range(end..)
                .next()
                .expect("right neighbor");
            self.retired_pin_runs.insert(right_start, last);
        }
    }

    /// Returns whether a native use still pins this retired frame's storage.
    fn retire_allocation(&mut self, identity: AllocationIdentity) -> bool {
        self.observe_retirement(identity);
        let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.allocations.entry(identity)
        else {
            // A private stack reservation has no addressable lifetime.
            return false;
        };
        let allocation = entry.get_mut();
        if allocation.native_uses != 0 {
            if !matches!(allocation.phase, AllocationPhase::RetiredFrame) {
                allocation.phase = AllocationPhase::RetiredFrame;
                let start = identity.address;
                let end = start
                    .checked_add(allocation.size)
                    .expect("placed frame extent");
                if start == end {
                    *self.retired_points.entry(start).or_default() += 1;
                } else {
                    let previous = self.retired_frames.insert(start, end);
                    debug_assert!(previous.is_none());
                    self.insert_retired_pin_run(start, end);
                }
            }
            return true;
        }
        let allocation = entry.remove();
        if allocation.foreign_writable && allocation.size != 0 {
            let removed = self.foreign_allocations.remove(&identity.address);
            debug_assert_eq!(removed, Some(identity));
        }
        if matches!(allocation.phase, AllocationPhase::RetiredFrame) {
            self.remove_retired_frame(identity.address, identity.address + allocation.size);
        }
        if let Some(attachments) = allocation.attachments {
            self.retired.batch().attachments.push(attachments);
        }
        false
    }

    fn release_native_use(&mut self, identity: AllocationIdentity) {
        let allocation = self
            .allocations
            .get_mut(&identity)
            .expect("a native use retains its allocation record");
        allocation.native_uses = allocation
            .native_uses
            .checked_sub(1)
            .expect("a native call owns one use");
        if allocation.native_uses == 0 {
            let pending = allocation.pending_stack;
            let phase = allocation.phase;
            match phase {
                AllocationPhase::Live => {},
                AllocationPhase::RetiredFrame => {
                    self.retire_allocation(identity);
                },
                AllocationPhase::RetiredHeap { capacity } => {
                    self.retire_allocation(identity);
                    self.recycle_block(identity.address, capacity);
                },
            }
            if let Some(base) = pending {
                let stack = self
                    .pending_stacks
                    .get_mut(&base.get())
                    .expect("frame belongs to pending stack");
                stack.pinned_frames -= 1;
                if stack.pinned_frames == 0 {
                    let pending = self
                        .pending_stacks
                        .remove(&base.get())
                        .expect("completed pending stack");
                    self.recycle_stack(pending.stack);
                }
            }
        }
    }
}

fn class_index(size: u64) -> Option<usize> {
    if size > LARGEST_CLASS {
        return None;
    }
    let class = size.next_power_of_two().max(1 << SMALLEST_CLASS_SHIFT);
    Some((class.trailing_zeros() - SMALLEST_CLASS_SHIFT) as usize)
}

fn class_size(index: usize) -> u64 {
    1 << (index as u32 + SMALLEST_CLASS_SHIFT)
}

fn memory_fault(error: MemoryError) -> Fault {
    match error {
        MemoryError::OutOfMemory => Fault::new(format!(
            "compile-time memory exhausted: {}",
            MemoryError::OutOfMemory
        )),
        error => Fault::new(error.to_string()),
    }
}

pub(super) fn representation_fault(error: jai_memory::RepresentationError) -> Fault {
    match error {
        // Register and arena offsets are not byte offsets into the user's object.
        jai_memory::RepresentationError::Uninitialized(_) => Fault::program_behavior(
            super::ProgramBehaviorKind::MemoryAccess,
            "read of memory that is not initialized",
        ),
        error => Fault::new(error.to_string()),
    }
}

fn checked_align_up_absolute(address: u64, alignment: u64) -> Option<u64> {
    if alignment == 0 {
        return None;
    }
    let remainder = address % alignment;
    if remainder == 0 {
        Some(address)
    } else {
        address.checked_add(alignment - remainder)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_alias_keeps_placement_without_changing_authority() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let raw = memory.allocate(256, 64).unwrap().reference;
        let aligned = raw.offset_bytes(63).unwrap().masked(!63).unwrap();
        assert_eq!(aligned.value_key(), raw.value_key());
        assert_eq!(raw.carrier_align(), 1);
        assert_eq!(raw.masked(0).unwrap().carrier_align(), 1);
        assert_eq!(raw.masked(!32).unwrap().carrier_align(), 1);
        assert!(raw.offset_bytes(i128::MIN).unwrap().masked(0).is_err());
        let next = aligned.offset_bytes(1).unwrap();
        assert_eq!(next.carrier_align(), 64);
        assert_eq!(next.address() % 64, 1);
        assert_eq!(next.masked(!7).unwrap().carrier_align(), 64);
        let mut mixed = raw.pointer_representation();
        drop(
            mixed
                .replace(4..8, &aligned.pointer_representation(), 4..8)
                .unwrap(),
        );
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(joined)) =
            interpreted_reference(&mixed, 0..8).unwrap()
        else {
            panic!("the two halves still have the same authority");
        };
        assert_eq!(joined.carrier_align(), 64);
        let backing = |p: &StorageReference, align| {
            memory
                .domain()
                .descriptor_constant_backing(Some(p), p.address(), align)
                .unwrap()
        };
        assert!(matches!(
            backing(&raw, 1),
            DescriptorConstantBacking::Contents { .. }
        ));
        assert!(matches!(
            backing(&aligned, 64),
            DescriptorConstantBacking::Contents { .. }
        ));
        assert!(matches!(
            backing(&aligned, 1),
            DescriptorConstantBacking::Original
        ));
        assert!(matches!(
            backing(&next, 64),
            DescriptorConstantBacking::Original
        ));
    }

    #[test]
    fn refused_birth_returns_the_original_move_only_reservation() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let reservation = AllocationReservation::fresh().unwrap();
        let identity = reservation.identity();
        let (failure, reservation) = memory
            .allocate_reserved(19, 24, reservation, None)
            .unwrap_err();
        assert!(matches!(failure, HeapFailure::Fault(_)));
        assert_eq!(reservation.identity(), identity);
        let allocation = memory.allocate_reserved(19, 1, reservation, None).unwrap();
        assert_eq!(allocation.reference.value_key().allocation, identity);
    }

    #[test]
    fn original_backing_reuses_the_materialized_lifetime_across_invocations() {
        let machine = crate::machine::Machine::new().unwrap();
        let memory = &machine.memory;
        let backing = OriginalBacking::reserve(
            jai_semantic_model::DataImageAllocationOrigin::DefaultIssued,
            23,
        )
        .unwrap();
        let identity = backing.identity();
        assert!(
            memory
                .materialize_original_backing(&machine, &backing, 22, 1)
                .is_err()
        );
        let (first, initialize) = memory
            .materialize_original_backing(&machine, &backing, 23, 1)
            .unwrap();
        assert!(initialize);
        let Ok(jai_memory::ReferenceObservation::Complete(
            jai_semantic_model::ReferenceValueKey::Storage(promised),
        )) = backing.logical_pointer().reference(0..8)
        else {
            panic!("original backing retains its promised storage key");
        };
        assert_eq!(*promised, first.value.reference.value_key());
        memory.write(first.address(), b"retained").unwrap();
        let (second, initialize) = memory
            .materialize_original_backing(&machine, &backing, 23, 1)
            .unwrap();
        assert!(!initialize);
        assert_eq!(first.address(), second.address());
        assert_eq!(
            first.value.reference.value_key(),
            second.value.reference.value_key()
        );
        assert_eq!(second.value.reference.value_key().allocation, identity);
        let mut bytes = [0; 8];
        memory.read(second.address(), &mut bytes).unwrap();
        assert_eq!(&bytes, b"retained");
    }

    #[test]
    fn a_retired_original_backing_never_births_another_lifetime() {
        let machine = crate::machine::Machine::new().unwrap();
        let memory = &machine.memory;
        let backing = OriginalBacking::reserve(
            jai_semantic_model::DataImageAllocationOrigin::DefaultIssued,
            23,
        )
        .unwrap();
        let (allocation, _) = memory
            .materialize_original_backing(&machine, &backing, 23, 1)
            .unwrap();
        let original = allocation.value.reference.value_key();
        memory.free(allocation.address()).unwrap();
        assert!(
            memory
                .materialize_original_backing(&machine, &backing, 23, 1)
                .is_err()
        );
        let replacement = memory.allocate(23, 1).unwrap();
        assert_ne!(
            replacement.reference.value_key().allocation,
            original.allocation
        );
    }

    #[test]
    fn permanent_placement_publishes_bytes_references_and_lifetimes_together() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let (base, prepared) = memory
            .domain()
            .prepare_image_allocations(24, 16, &[(0, 16), (16, 8)])
            .unwrap();
        let first = prepared.reference(0).clone();
        let second = prepared.reference(1).clone();
        assert_ne!(first.value_key(), second.value_key());
        assert!(
            memory.domain().state.try_lock().is_err(),
            "readers cannot observe a placement before bytes and lifetimes commit"
        );
        let mut value = Representation::initialized(&[0x37; 24]).unwrap();
        drop(
            value
                .write_reference(
                    0..8,
                    &(base + 16).to_le_bytes(),
                    ReferenceInterpretation::Storage(second.clone()),
                )
                .map_err(|refusal| representation_fault(refusal.error))
                .unwrap(),
        );
        let references = prepared.commit(base, &value).unwrap();
        assert_eq!(references[0].value_key(), first.value_key());
        assert_eq!(references[1].value_key(), second.value_key());
        let observed = memory.retained_domain().read_reference(&first, 16).unwrap();
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(pointer)) =
            observed.reference(0..8).unwrap()
        else {
            panic!("the committed image must preserve its pointer interpretation");
        };
        assert_eq!(pointer.value_key(), second.value_key());
        assert_eq!(
            memory
                .retained_domain()
                .read_reference(&second, 8)
                .unwrap()
                .initialized_bytes(0..8)
                .unwrap(),
            &[0x37; 8],
        );
    }

    #[test]
    fn empty_permanent_objects_at_one_address_have_distinct_lifetimes() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let (base, prepared) = memory
            .domain()
            .prepare_image_allocations(1, 16, &[(0, 0), (0, 0)])
            .unwrap();
        let first = prepared.reference(0).clone();
        let second = prepared.reference(1).clone();
        assert_ne!(first.value_key(), second.value_key());
        prepared
            .commit(base, &Representation::initialized(&[]).unwrap())
            .unwrap();
        assert!(memory.retained_domain().read_reference(&first, 0).is_ok());
        assert!(memory.retained_domain().read_reference(&second, 0).is_ok());
        assert!(memory.retained_domain().read_reference(&first, 1).is_err());
    }

    #[test]
    fn abandoned_permanent_placement_does_not_publish_or_revive_its_references() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let (base, prepared) = memory
            .domain()
            .prepare_image_allocations(16, 16, &[(0, 16)])
            .unwrap();
        let abandoned = prepared.reference(0).clone();
        drop(prepared);
        let replacement = memory.allocate(16, 16).unwrap();
        assert_eq!(replacement.address(), base);
        assert_ne!(abandoned.value_key(), replacement.reference.value_key());
        assert!(
            memory
                .retained_domain()
                .read_reference(&abandoned, 8)
                .is_err()
        );
    }

    #[test]
    fn native_custody_defers_heap_reuse_without_reviving_a_freed_reference() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = memory.allocate(8, 8).unwrap();
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![allocation.reference.clone()])
            .unwrap()
        else {
            panic!("the allocation has no pending binder input");
        };
        memory.free(allocation.address()).unwrap();
        assert!(!allocation.reference.is_live(memory.domain()));
        assert!(memory.read_reference(&allocation.reference, 8).is_err());
        let other = memory.allocate(8, 8).unwrap();
        assert_ne!(
            other.address(),
            allocation.address(),
            "native custody prevents physical reuse"
        );
        drop(uses);
        let replacement = memory.allocate(8, 8).unwrap();
        assert_eq!(replacement.address(), allocation.address());
        assert!(!replacement.reference.same_allocation(&allocation.reference));
        assert!(memory.read_reference(&allocation.reference, 8).is_err());
    }

    #[test]
    fn native_custody_rejects_another_memory_world() {
        let first = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let second = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = first.allocate(8, 8).unwrap();
        let error = second
            .prepare_native_visibility(vec![allocation.reference.clone()])
            .err()
            .expect("another world's storage cannot be retained by this native call");
        assert!(
            error.to_string().contains("another execution world"),
            "{error}"
        );
        assert!(allocation.reference.is_live(first.domain()));
    }

    #[test]
    fn native_address_recovery_uses_allocation_base_for_interior_roots() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let address = memory.push_frame(&mut stack, 32, 8).unwrap();
        let interior = stack.frame_reference().offset_bytes(8).unwrap();
        let recovered = memory
            .native_pointer_reference(address + 16, &[interior])
            .expect("address belongs to the retained frame");
        assert_eq!(recovered.address(), address + 16);
        assert_eq!(recovered.value_key().displacement, 16);
    }

    #[test]
    fn out_of_order_returns_keep_the_first_unpinned_stack_available() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let first = memory.take_stack().unwrap();
        let second = memory.take_stack().unwrap();
        let base = first.base;
        memory.return_stack(first);
        memory.return_stack(second);
        let next = memory.take_stack().unwrap();
        assert_eq!(next.base, base);
        memory.return_stack(next);
    }

    #[test]
    fn descriptor_bytes_consume_copied_native_data_but_not_private_holes() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let source = memory.allocate(3, 1).unwrap();
        memory.write(source.address, b"abc").unwrap();
        let _custody = memory
            .prepare_native_visibility(vec![source.reference.clone()])
            .unwrap();
        let copied = memory.read_reference(&source.reference, 3).unwrap();
        let mut text = Representation::uninitialized(5).unwrap();
        drop(text.write_initialized(0..1, b"[").unwrap());
        drop(text.replace(1..4, &copied, 0..3).unwrap());
        let dest = memory.allocate(5, 1).unwrap();
        memory.write_reference(&dest.reference, &text).unwrap();
        let data = DataPointerSlot::decode(&dest.pointer, 0).unwrap();
        memory.transact(|tx| {
            assert!(
                matches!(tx.descriptor_span(data, 5), Err(ReadInterrupt::Fault(fault))
                if fault.message.ends_with("is not initialized"))
            );
        });
        memory.write(dest.address + 4, b"]").unwrap();
        let expected = memory.allocate(5, 1).unwrap();
        memory.write(expected.address, b"[abc]").unwrap();
        let other = DataPointerSlot::decode(&expected.pointer, 0).unwrap();
        let mut out = [0; 5];
        // SAFETY: the copied bytes came from initialized text. Both strings
        // are live and exclusively owned by this test.
        unsafe {
            memory
                .read_descriptor_bytes(data.storage(), data.address(), &mut out, Default::default())
                .unwrap();
            assert!(
                memory
                    .compare_bytes(data, other, out.len(), |_| false)
                    .unwrap()
                    .is_eq()
            );
        }
        assert_eq!(&out, b"[abc]");
        assert!(
            memory.bytes(dest.address, 5).is_err(),
            "typed reads must not promote shadow facts"
        );
    }

    #[test]
    fn native_custody_retains_returned_stack_until_its_last_native_use_finishes() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let address = memory.push_frame(&mut stack, 8, 8).unwrap();
        let reference = stack.frame_reference();
        memory.write(address, b"retained").unwrap();
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![reference.clone()])
            .unwrap()
        else {
            panic!("the frame has no pending binder input");
        };
        let returned = memory.retain_returned_stack(stack, Vec::new());
        memory.release_returned_stack(returned);
        assert!(
            reference.is_live(memory.domain()),
            "the native use retains the returned allocation identity"
        );
        // Both views read the same native-visible storage, but a raw descriptor
        // must not acquire an issued frame reference by address alone.
        assert!(memory.storage_reference(address).is_none());
        let raw = Representation::initialized(&address.to_le_bytes()).unwrap();
        let issued = reference.pointer_representation();
        let raw = DataPointerSlot::decode(&raw, 0).unwrap();
        let issued = DataPointerSlot::decode(&issued, 0).unwrap();
        // SAFETY: the pin keeps all eight initialized bytes live and this test
        // owns the only access to them.
        let order = unsafe { memory.compare_bytes(raw, issued, 8, |_| false) }.unwrap();
        assert!(order.is_eq());
        let other = memory.take_stack().unwrap();
        assert_ne!(other.base, address);
        memory.return_stack(other);
        drop(uses);
        assert!(!reference.is_live(memory.domain()));
        let mut recycled = memory.take_stack().unwrap();
        assert_eq!(memory.push_frame(&mut recycled, 8, 8).unwrap(), address);
        assert!(!recycled.frame_reference().same_allocation(&reference));
        memory.write(address, b"recycled").unwrap();
        assert_eq!(memory.bytes(address, 8).unwrap(), b"recycled");
        memory.return_stack(recycled);
    }

    #[test]
    fn native_visibility_marks_metadata_closure_and_reads_fresh_foreign_bytes() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let root = memory.allocate(8, 8).unwrap();
        let first = memory.allocate(8, 8).unwrap();
        let second = memory.allocate(8, 8).unwrap();
        let other = memory.allocate(8, 8).unwrap();
        memory
            .retained_domain()
            .write_reference(&root.reference, &first.clone().into_representation())
            .unwrap();
        assert!(matches!(
            memory
                .prepare_native_visibility(vec![root.reference.clone()])
                .unwrap(),
            NativeVisibilityPreparation::Ready(_)
        ));
        assert!(root.reference.foreign_writable(memory.domain()));
        assert!(first.reference.foreign_writable(memory.domain()));
        assert!(!second.reference.foreign_writable(memory.domain()));
        assert!(!other.reference.foreign_writable(memory.domain()));

        // SAFETY: this test owns the live allocations and performs the native
        // pointer store sequentially before the VM reads the field.
        unsafe { (root.address as *mut u64).write(second.address) };
        let mut root_value = memory
            .retained_domain()
            .read_reference(&root.reference, 8)
            .unwrap();
        assert!(root_value.initialized_bytes(0..8).is_err());
        // SAFETY: the native store above initialized exactly this pointer field.
        unsafe { root_value.mark_foreign_initialized(0..8) }.unwrap();
        assert_eq!(
            u64::from_ne_bytes(
                root_value
                    .initialized_bytes(0..8)
                    .unwrap()
                    .try_into()
                    .unwrap()
            ),
            second.address
        );
        assert!(root_value.has_foreign_origin(0..8).unwrap());
        assert!(matches!(
            root_value.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Absent
        ));
    }

    #[test]
    fn native_capture_keeps_unknown_pointer_slots_until_typed_null_resolution() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let pointer = memory.allocate(8, 8).unwrap();
        memory
            .domain()
            .write_reference(
                &pointer.reference,
                &Representation::from_reference(
                    0_u64.to_le_bytes(),
                    ReferenceInterpretation::NativePointer,
                ),
            )
            .unwrap();
        let _uses = memory
            .prepare_native_visibility(vec![pointer.reference.clone()])
            .unwrap();
        // SAFETY: the test exclusively owns this live pointer field, and the
        // native store completes before capture and typed interpretation.
        unsafe { (pointer.address() as *mut u64).write(0) };
        let mut captured = memory
            .domain()
            .read_capture_value(&pointer.reference, 8)
            .unwrap();
        assert!(captured.initialized_bytes(0..8).is_err());
        assert!(matches!(
            captured.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::NativePointer)
        ));
        // SAFETY: the exact pointer field was initialized to null above.
        unsafe { captured.mark_foreign_initialized(0..8) }.unwrap();
        memory
            .domain()
            .resolve_foreign_pointer_edges(&mut captured)
            .unwrap();
        assert_eq!(captured.initialized_bytes(0..8).unwrap(), &[0; 8]);
        assert!(matches!(
            captured.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Absent
        ));
    }

    #[test]
    fn foreign_writable_allocation_resizes_without_waiting_and_retires_its_incarnation() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let root = memory.allocate(16, 8).unwrap();
        let child = memory.allocate(8, 8).unwrap();
        memory
            .write(child.address(), &909_i64.to_le_bytes())
            .unwrap();
        memory
            .retained_domain()
            .write_reference(&root.reference, &child.clone().into_representation())
            .unwrap();
        assert!(matches!(
            memory
                .prepare_native_visibility(vec![root.reference.clone()])
                .unwrap(),
            NativeVisibilityPreparation::Ready(_)
        ));

        let old_address = root.address;
        let shrunk = memory.reallocate(old_address, 8, 8).unwrap();
        assert_eq!(
            shrunk.address(),
            old_address,
            "in-place resize keeps the address"
        );
        assert!(
            root.reference.foreign_writable(memory.domain()),
            "in-place resize preserves the allocation's foreign-writable state"
        );
        assert!(
            memory
                .retained_domain()
                .read_reference(&root.reference, 8)
                .unwrap()
                .has_foreign_origin(0..8)
                .unwrap()
        );

        let moved = memory.reallocate(old_address, 32, 8).unwrap();
        assert_ne!(
            moved.address(),
            old_address,
            "growth beyond capacity moves storage"
        );
        assert!(
            !root.reference.is_live(memory.domain()),
            "successful movement retires the old allocation identity"
        );
        assert!(
            root.reference.read_value(memory.domain(), 8).is_err(),
            "old aliases cannot read the replacement allocation"
        );
        let replacement = memory.storage_reference(moved.address()).unwrap();
        assert!(
            !replacement.foreign_writable(memory.domain()),
            "the new allocation has not been exposed to native code"
        );
        let value = memory
            .retained_domain()
            .read_reference(&replacement, 8)
            .unwrap();
        assert!(
            value.has_foreign_origin(0..8).unwrap(),
            "moved foreign bytes remain detached foreign-origin data"
        );
        assert!(matches!(
            value.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::NativePointer)
        ));
    }

    #[test]
    fn retiring_a_zero_size_child_keeps_the_equal_address_parent_live() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let parent_address = memory.push_frame(&mut stack, 0, 16).unwrap();
        let parent = stack.frame_reference();
        let child_address = memory.push_frame(&mut stack, 0, 16).unwrap();
        let child = stack.frame_reference();
        assert_eq!(parent_address, child_address);
        stack.pop_frame(&child).unwrap();
        assert!(parent.is_live(memory.domain()));
        assert!(!child.is_live(memory.domain()));
        assert_eq!(stack.frames.len(), 1);
        memory.retained_domain().read_reference(&parent, 0).unwrap();
        assert_eq!(
            memory
                .retained_domain()
                .read_reference(&child, 0)
                .unwrap_err()
                .message,
            "a memory reference names expired storage"
        );
        stack.pop_frame(&parent).unwrap();
        assert!(!parent.is_live(memory.domain()));
        memory.return_stack(stack);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fresh_stack_leaves_its_unused_remainder_untouched_and_uninitialized() {
        use std::ffi::c_void;
        use std::os::raw::c_int;

        unsafe extern "C" {
            fn getpagesize() -> c_int;
            fn mincore(address: *mut c_void, length: usize, residency: *mut u8) -> c_int;
        }

        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let stack = memory.take_stack().unwrap();

        // SAFETY: getpagesize has no arguments or preconditions.
        let page_size = unsafe { getpagesize() };
        assert!(page_size > 0);
        let page_size = page_size as usize;
        assert_eq!(STACK_BYTES % page_size, 0);
        let mut residency = vec![0; STACK_BYTES / page_size];
        // SAFETY: the stack reservation is a live, page-aligned mapping owned
        // by `memory`; `residency` has one byte for each page in the range.
        let result = unsafe {
            mincore(
                stack.base as *mut c_void,
                STACK_BYTES,
                residency.as_mut_ptr(),
            )
        };
        assert_eq!(
            result,
            0,
            "mincore failed: {}",
            std::io::Error::last_os_error()
        );
        assert!(
            residency.iter().all(|status| status & 1 == 0),
            "fresh stack reservation faulted in {} of {} pages",
            residency.iter().filter(|status| **status & 1 != 0).count(),
            residency.len()
        );

        let mut byte = [0];
        let fault = memory
            .read(stack.base, &mut byte)
            .expect_err("the untouched stack remainder must remain uninitialized");
        assert!(
            fault.message.contains("not initialized"),
            "unexpected read failure: {fault:?}"
        );
        memory.return_stack(stack);
    }

    #[test]
    fn recycled_stack_zeroes_each_new_frame() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let base = stack.base;
        let first_frame = memory.push_frame(&mut stack, 8, 8).unwrap();
        memory.write(first_frame, &[0xA5; 8]).unwrap();
        memory.return_stack(stack);

        let mut stack = memory.take_stack().unwrap();
        assert_eq!(stack.base, base);
        let second_frame = memory.push_frame(&mut stack, 8, 8).unwrap();
        let mut bytes = [0xFF; 8];
        let arena = &memory.0.arena;
        let offset = usize::try_from(second_frame - arena.base()).unwrap();
        let frame = arena.span(offset, bytes.len()).unwrap();
        // SAFETY: `push_frame` zeroed this live frame and native access has not begun.
        unsafe { frame.read_bytes(&mut bytes).unwrap() };
        assert_eq!(bytes, [0; 8]);
    }

    #[test]
    fn frame_retirement_refuses_a_foreign_receipt_without_expiring_either_frame() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let foreign = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 8, 16).unwrap();
        let original = stack.frame_reference();
        let mut foreign_stack = foreign.take_stack().unwrap();
        foreign.push_frame(&mut foreign_stack, 8, 16).unwrap();
        let other = foreign_stack.frame_reference();
        let top = stack.top;
        assert_eq!(
            stack.pop_frame(&other).unwrap_err().message,
            "a stack frame belongs to another storage owner"
        );
        assert_eq!(stack.top, top);
        assert!(original.is_live(memory.domain()));
        assert!(other.is_live(foreign.domain()));
        stack.pop_frame(&original).unwrap();
        foreign_stack.pop_frame(&other).unwrap();
        memory.return_stack(stack);
        foreign.return_stack(foreign_stack);
    }

    #[test]
    fn detached_pointer_values_cross_threads_without_retaining_their_world() {
        let machine = crate::machine::Machine::new().unwrap();
        let owner = std::sync::Arc::downgrade(&machine.memory.retained_domain());
        let world = std::sync::Arc::downgrade(&machine.world);
        let allocation = machine.memory.allocate(16, 16).unwrap();
        let reference = allocation.reference.clone();
        let address = allocation.address();
        machine.memory.write(address, &73u64.to_le_bytes()).unwrap();
        let retained = allocation.clone().retain(&machine);
        let pointer = allocation.clone().into_representation();
        let crossing = std::sync::Arc::clone(&pointer);
        drop(machine);
        assert!(owner.upgrade().is_some());
        let retained_world = world.upgrade().expect("the allocation retains its world");
        let mut bytes = [0; 8];
        let read = retained_world.memory.read(address, &mut bytes);
        drop(retained_world);
        read.unwrap();
        assert_eq!(bytes, 73u64.to_le_bytes());
        assert_eq!(retained.address(), address);
        drop(retained);
        assert!(world.upgrade().is_none());
        assert!(
            owner.upgrade().is_none(),
            "internal allocation values and detached pointer facts do not retain the mutable world"
        );
        std::thread::spawn(move || {
            assert_eq!(allocation.address(), address);
            assert!(allocation.reference.same_allocation(&reference));
            let copied = crossing.project(0..crossing.len()).unwrap();
            assert_eq!(
                copied.initialized_bytes(0..8).unwrap(),
                &address.to_le_bytes()
            );
            let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(
                copied_reference,
            )) = copied.reference(0..8).unwrap()
            else {
                panic!("the detached value retains its issued pointer interpretation");
            };
            assert!(copied_reference.same_allocation(&reference));
            assert_eq!(copied_reference.address(), address);
        })
        .join()
        .expect("detached pointer facts have no coordinator-local custody");
    }

    #[test]
    fn only_attached_allocations_need_post_unlock_retirement() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let plain = memory.allocate(16, 16).unwrap();
        let named = memory.allocate(16, 16).unwrap();
        memory
            .bind_global_symbol(&named.reference, "named", None)
            .unwrap();
        memory.transact(|tx| {
            tx.free(plain.address()).unwrap();
            assert!(matches!(tx.state.retired, DeferredOwners::Empty));
            tx.free(named.address()).unwrap();
            assert!(
                matches!(&tx.state.retired, DeferredOwners::Batch(b) if b.attachments.len() == 1)
            );
        });
    }

    #[test]
    fn copied_storage_references_do_not_retain_retired_allocation_metadata() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = memory.allocate(16, 16).unwrap();
        let reference = allocation.reference.clone();
        let metadata = reference.allocation;
        assert!(
            memory
                .0
                .state
                .lock()
                .unwrap()
                .allocations
                .contains_key(&metadata)
        );
        let address = reference.address();
        memory.free(address).unwrap();
        assert!(
            !memory
                .0
                .state
                .lock()
                .unwrap()
                .allocations
                .contains_key(&metadata),
            "retired metadata belongs to the memory owner, not copied pointer interpretations"
        );
        assert_eq!(reference.address(), address);
        assert!(!reference.is_live(memory.domain()));
        let replacement = memory.allocate(16, 16).unwrap();
        assert_eq!(replacement.address(), address);
        assert!(!reference.same_allocation(&replacement.reference));
        assert!(
            memory
                .retained_domain()
                .read_reference(&reference, 1)
                .is_err()
        );
        assert!(replacement.reference.is_live(memory.domain()));
    }

    #[test]
    fn allocation_reuse_does_not_revive_the_original_issued_reference() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = memory.allocate(8, 16).unwrap();
        memory
            .retained_domain()
            .write_reference(
                &old.reference,
                &Representation::initialized(&[0x37; 8]).unwrap(),
            )
            .unwrap();
        memory.free(old.address).unwrap();
        let replacement = memory.allocate(8, 16).unwrap();
        assert_eq!(replacement.address, old.address);
        assert_ne!(replacement.reference.value_key(), old.reference.value_key());
        memory
            .retained_domain()
            .write_reference(
                &replacement.reference,
                &Representation::initialized(&[0x69; 8]).unwrap(),
            )
            .unwrap();
        assert_eq!(
            memory
                .retained_domain()
                .read_reference(&old.reference, 8)
                .unwrap_err()
                .message,
            "a memory reference names expired storage"
        );
        let value = memory
            .retained_domain()
            .read_reference(&replacement.reference, 8)
            .unwrap();
        assert_eq!(value.initialized_bytes(0..8).unwrap(), &[0x69; 8]);
    }

    fn stitched_pointer(
        left: &StorageReference,
        right: &StorageReference,
    ) -> Representation<ReferenceInterpretation> {
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(
            joined
                .replace(0..4, &left.pointer_representation(), 0..4)
                .unwrap(),
        );
        drop(
            joined
                .replace(4..8, &right.pointer_representation(), 4..8)
                .unwrap(),
        );
        joined
    }

    #[test]
    fn equivalent_pointer_donors_reconstruct_without_merging_original_correlations() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = memory.allocate(8, 8).unwrap();
        memory
            .write(allocation.address, &115_u64.to_le_bytes())
            .unwrap();
        let joined = stitched_pointer(&allocation.reference, &allocation.reference);
        assert!(matches!(
            joined.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Mixed
        ));
        assert!(joined.reference_origin(0..8).unwrap().is_none());
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) =
            interpreted_reference(&joined, 0..8).unwrap()
        else {
            panic!("equivalent original allocation interpretations must reconstruct");
        };
        let value = memory.domain().read_reference(reference, 8).unwrap();
        assert_eq!(
            value.initialized_bytes(0..8).unwrap(),
            &115_u64.to_le_bytes()
        );
        assert_eq!(joined.snapshot().unwrap().references().len(), 2);
    }

    #[test]
    fn original_correlation_does_not_authorize_a_different_projected_allocation() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let first = memory.allocate(8, 8).unwrap();
        let second = memory.allocate(8, 8).unwrap();
        let left = first.reference.pointer_representation();
        let origin = left.reference_origin(0..8).unwrap().unwrap();
        let right = Representation::from_reference_with_origin(
            second.address.to_le_bytes(),
            ReferenceInterpretation::Storage(second.reference),
            origin,
        );
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(joined.replace(0..4, &left, 0..4).unwrap());
        drop(joined.replace(4..8, &right, 4..8).unwrap());
        assert!(matches!(
            joined.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(_)
        ));
        assert!(matches!(
            interpreted_reference(&joined, 0..8).unwrap(),
            jai_memory::ReferenceObservation::Mixed
        ));
        let mapped = joined
            .try_map_references(|reference| Ok::<_, ()>(reference.clone()))
            .unwrap();
        assert!(matches!(
            interpreted_reference(&mapped, 0..8).unwrap(),
            jai_memory::ReferenceObservation::Mixed
        ));
    }

    #[test]
    fn pointer_reconstruction_rejects_distinct_allocations_and_displacements() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let first = memory.allocate(16, 8).unwrap();
        let second = memory.allocate(16, 8).unwrap();
        let displaced = first.reference.offset_bytes(1).unwrap();
        for (name, other) in [
            ("allocation", &second.reference),
            ("displacement", &displaced),
        ] {
            let joined = stitched_pointer(&first.reference, other);
            assert!(
                matches!(
                    interpreted_reference(&joined, 0..8).unwrap(),
                    jai_memory::ReferenceObservation::Mixed
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn pointer_reconstruction_does_not_revive_a_freed_generation_at_the_same_address() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = memory.allocate(8, 8).unwrap();
        memory.free(old.address).unwrap();
        let replacement = memory.allocate(8, 8).unwrap();
        assert_eq!(old.address, replacement.address);
        let joined = stitched_pointer(&old.reference, &replacement.reference);
        assert!(matches!(
            interpreted_reference(&joined, 0..8).unwrap(),
            jai_memory::ReferenceObservation::Mixed
        ));
        let stale = stitched_pointer(&old.reference, &old.reference);
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) =
            interpreted_reference(&stale, 0..8).unwrap()
        else {
            panic!("reconstruction retains the expired original interpretation");
        };
        assert_eq!(
            memory
                .domain()
                .read_reference(reference, 8)
                .unwrap_err()
                .message,
            "a memory reference names expired storage"
        );
    }

    #[test]
    fn pointer_reconstruction_does_not_follow_a_moved_allocation() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let original = memory.allocate(8, 8).unwrap();
        let moved = memory.reallocate(original.address, 128, 8).unwrap();
        assert_ne!(original.address, moved.address);
        let stale = stitched_pointer(&original.reference, &original.reference);
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) =
            interpreted_reference(&stale, 0..8).unwrap()
        else {
            panic!("reconstruction retains the moved original interpretation");
        };
        assert_eq!(
            memory
                .domain()
                .read_reference(reference, 8)
                .unwrap_err()
                .message,
            "a memory reference names expired storage"
        );
    }

    #[test]
    fn pointer_reconstruction_does_not_initialize_a_missing_lane() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = memory.allocate(8, 8).unwrap();
        let left = allocation.reference.pointer_representation();
        let right = allocation.reference.pointer_representation();
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(joined.replace(0..3, &left, 0..3).unwrap());
        drop(joined.replace(4..8, &right, 4..8).unwrap());
        assert!(joined.initialized_bytes(0..3).is_ok());
        assert!(joined.initialized_bytes(4..8).is_ok());
        assert!(matches!(
            interpreted_reference(&joined, 0..8),
            Err(jai_memory::RepresentationError::Uninitialized(_))
        ));
    }

    #[test]
    fn an_aggregate_representation_load_is_detached_from_subsequent_storage_writes() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let allocation = memory.allocate(16, 16).unwrap();
        let mut original = Representation::uninitialized(16).unwrap();
        drop(original.write_initialized(0..1, &[0x23]).unwrap());
        drop(
            original
                .write_initialized(8..16, &73_u64.to_le_bytes())
                .unwrap(),
        );
        memory
            .retained_domain()
            .write_reference(&allocation.reference, &original)
            .unwrap();
        let loaded = memory
            .retained_domain()
            .read_reference(&allocation.reference, 16)
            .unwrap();
        memory
            .retained_domain()
            .write_reference(
                &allocation.reference,
                &Representation::initialized(&[0x5B; 16]).unwrap(),
            )
            .unwrap();
        assert_eq!(loaded.initialized_bytes(0..1).unwrap(), &[0x23]);
        assert_eq!(
            loaded.initialized_bytes(8..16).unwrap(),
            &73_u64.to_le_bytes()
        );
        assert!(matches!(loaded.initialized_bytes(1..8),
            Err(jai_memory::RepresentationError::Uninitialized(range)) if range == (1..8)));
        let current = memory
            .retained_domain()
            .read_reference(&allocation.reference, 16)
            .unwrap();
        assert_eq!(current.initialized_bytes(0..16).unwrap(), &[0x5B; 16]);
    }

    #[test]
    fn allocation_value_key_tracks_lifetime_and_displacement_through_resize() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let original = memory.allocate(8, 16).unwrap();
        let original_key = original.reference.value_key();
        let mut displaced = original.reference.clone();
        displaced.offset = -3;
        assert_eq!(displaced.value_key().allocation, original_key.allocation);
        assert_eq!(displaced.value_key().displacement, -3);
        assert_ne!(displaced.value_key(), original_key);

        let in_place = memory.reallocate(original.address, 12, 16).unwrap();
        assert_eq!(in_place.address, original.address);
        let resized_key = in_place.reference.value_key();
        assert_eq!(resized_key.allocation, original_key.allocation);
        assert_eq!(resized_key.displacement, original_key.displacement);
        assert_eq!(
            resized_key.view_origin,
            Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                start: 0,
                element_size: 1,
                length: 12,
            })
        );
        assert_eq!(
            original_key.view_origin,
            Some(jai_semantic_model::ArrayViewOriginKey::Interval {
                start: 0,
                element_size: 1,
                length: 8,
            })
        );
        assert_ne!(resized_key, original_key);
        let moved = memory.reallocate(in_place.address, 128, 16).unwrap();
        assert_ne!(moved.address, original.address);
        assert_ne!(
            moved.reference.value_key().allocation,
            original_key.allocation
        );
        assert_eq!(original.reference.value_key(), original_key);
    }

    #[test]
    fn moving_resize_transfers_unknown_lanes_and_original_reference_fragments() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let original = memory.allocate(16, 16).unwrap();
        let target = memory.allocate(8, 16).unwrap();
        let mut value = Representation::uninitialized(16).unwrap();
        let pointer = target.clone().into_representation();
        drop(value.replace(0..8, &pointer, 0..8).unwrap());
        drop(value.write_initialized(15..16, &[0x79]).unwrap());
        memory
            .retained_domain()
            .write_reference(&original.reference, &value)
            .unwrap();
        let moved = memory.reallocate(original.address, 128, 16).unwrap();
        assert_ne!(moved.address, original.address);
        let moved_value = memory
            .retained_domain()
            .read_reference(&moved.reference, 16)
            .unwrap();
        assert!(matches!(moved_value.initialized_bytes(8..15),
            Err(jai_memory::RepresentationError::Uninitialized(range)) if range == (8..15)));
        assert_eq!(moved_value.initialized_bytes(15..16).unwrap(), &[0x79]);
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(actual)) =
            moved_value.reference(0..8).unwrap()
        else {
            panic!("moving resize must retain the original pointer issuer");
        };
        assert!(actual.same_allocation(&target.reference));
        assert!(!original.reference.is_live(memory.domain()));
        assert!(matches!(
            moved.into_representation().reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(_))
        ));
    }

    #[test]
    fn alignment_forced_same_bucket_move_retires_only_the_original_allocation() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        memory.allocate(16, 16).unwrap();
        let original = memory.allocate(16, 16).unwrap();
        assert!(!original.address.is_multiple_of(4096));
        memory
            .retained_domain()
            .write_reference(
                &original.reference,
                &Representation::initialized(&[0x6D; 16]).unwrap(),
            )
            .unwrap();
        let moved = memory.reallocate(original.address, 16, 4096).unwrap();
        assert!(moved.address.is_multiple_of(4096));
        assert!(!original.reference.is_live(memory.domain()));
        assert!(moved.reference.is_live(memory.domain()));
        assert_eq!(memory.bytes(moved.address, 16).unwrap(), &[0x6D; 16]);
        let reused = memory.allocate(16, 16).unwrap();
        assert_eq!(reused.address, original.address);
        assert!(!reused.reference.same_allocation(&original.reference));
        assert!(moved.reference.is_live(memory.domain()));
    }

    /// An empty view's data may be null; reading or writing none of it
    /// touches no memory, so it is not a null dereference.
    #[test]
    fn an_empty_access_touches_no_memory_even_at_null() {
        let memory = Memory::new(Arena::reserve(1 << 24).unwrap()).unwrap();
        assert_eq!(memory.bytes(0, 0).unwrap(), Vec::<u8>::new());
        memory.write(0, &[]).unwrap();
        memory.read(0, &mut []).unwrap();
        assert!(memory.bytes(0, 1).is_err());
    }

    #[test]
    fn allocation_extent_tracks_freeable_and_permanent_blocks() {
        let memory = Memory::new(Arena::reserve(1 << 24).unwrap()).unwrap();
        let address = memory.allocate(96, 8).unwrap().address();
        assert_eq!(memory.allocation_extent(address), Some(96));
        assert_eq!(memory.allocation_extent(address + 64), Some(32));
        assert_eq!(memory.allocation_extent(address + 96), None);
        assert_eq!(memory.allocation_extent(address + 104), None);

        memory.free(address).unwrap();
        assert_eq!(memory.allocation_extent(address), None);

        let interned = memory.intern(&[7; 96], 16).unwrap();
        assert_eq!(memory.allocation_extent(interned), None);

        let constant_backing = memory
            .intern_representation(&Representation::initialized(&[3; 96]).unwrap(), 16)
            .unwrap()
            .address();
        assert_eq!(memory.allocation_extent(constant_backing), Some(96));
        assert!(
            memory.free(constant_backing).is_err(),
            "permanent array backing is not an allocator block"
        );

        let image = memory.reserve(128, 8).unwrap();
        memory.write(image, &[0x31; 128]).unwrap();
        let first = image + 16;
        let second = image + 64;
        memory
            .register_permanent_allocations(&[(first, 16), (second, 16)])
            .unwrap();
        assert_eq!(memory.allocation_extent(first), Some(16));
        assert_eq!(memory.allocation_extent(second), Some(16));

        let first_lifetime = memory.0.state.lock().unwrap().blocks[&first].lifetime;
        memory
            .register_permanent_allocations(&[(first, 8)])
            .unwrap();
        let repeated_lifetime = memory.0.state.lock().unwrap().blocks[&first].lifetime;
        assert!(first_lifetime == repeated_lifetime);
        assert_eq!(memory.allocation_extent(first), Some(16));
        assert_eq!(memory.bytes(first, 16).unwrap(), [0x31; 16]);
        assert!(
            memory
                .register_permanent_allocations(&[(first, 24)])
                .is_err(),
            "registration cannot silently widen a canonical allocation"
        );
        assert_eq!(memory.allocation_extent(first), Some(16));

        assert!(
            memory
                .register_permanent_allocations(&[(first + 8, 16)])
                .is_err(),
            "a distinct logical registration cannot overlap an existing owner"
        );
        assert_eq!(memory.allocation_extent(first), Some(16));
        assert_eq!(memory.bytes(first, 16).unwrap(), [0x31; 16]);

        let destination = memory.allocate(16, 8).unwrap();
        assert!(
            memory
                .register_permanent_allocations(&[(destination.address, 8)])
                .is_err(),
            "heap backing cannot be reissued as permanent storage"
        );
        assert!(memory.owns(destination.address));
        let source = memory.project_storage(second, 16).unwrap();
        memory
            .retained_domain()
            .write_reference(&destination.reference, &source)
            .unwrap();
        let copied = memory
            .retained_domain()
            .read_reference(&destination.reference, 16)
            .unwrap();
        assert_eq!(copied.initialized_bytes(0..16).unwrap(), [0x31; 16]);

        memory.write(image, &[0x72; 128]).unwrap();
        assert_eq!(memory.bytes(first, 16).unwrap(), [0x72; 16]);
        assert_eq!(memory.bytes(second, 16).unwrap(), [0x72; 16]);
    }

    #[test]
    fn cancelling_pending_reservation_restores_cursor_and_expires_its_facts() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        memory.reserve(3, 1).unwrap();
        let address = memory.0.transact(|transaction| {
            let pending = transaction.reserve_pending(8, 16).unwrap();
            let address = pending.address;
            transaction.write(address, &[0xA5; 8]).unwrap();
            transaction.cancel_reservation(pending).unwrap();
            address
        });

        let mut expired = [0; 8];
        assert!(memory.read(address, &mut expired).is_err());
        memory.0.transact(|transaction| {
            let retried = transaction.reserve_pending(8, 16).unwrap();
            assert_eq!(retried.address, address);
            transaction.write(address, &[0x5A; 8]).unwrap();
            transaction
                .register_permanent_allocations(&[(address, 8)])
                .unwrap();
            drop(retried);
        });
        assert_eq!(memory.bytes(address, 8).unwrap(), &[0x5A; 8]);
    }

    #[test]
    fn permanent_image_batch_rejects_overlaps_before_registration() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let image = memory.reserve(48, 16).unwrap();
        memory.write(image, &[0x42; 48]).unwrap();

        assert!(
            memory
                .register_permanent_allocations(&[(image + 8, 24), (image + 16, 24)])
                .is_err()
        );
        assert_eq!(memory.allocation_extent(image + 8), None);
        assert_eq!(memory.allocation_extent(image + 16), None);
        assert_eq!(memory.bytes(image + 8, 32).unwrap(), &[0x42; 32]);

        memory
            .register_permanent_allocations(&[(image + 8, 24)])
            .unwrap();
        assert!(
            memory
                .register_permanent_allocations(&[(image, 24)])
                .is_err()
        );
        assert_eq!(memory.allocation_extent(image + 8), Some(24));
        memory
            .register_permanent_allocations(&[(image + 8, 16)])
            .unwrap();
        assert_eq!(memory.allocation_extent(image + 8), Some(24));
    }

    #[test]
    fn representation_load_and_pointer_write_preserve_or_retire_reference_facts() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let source = memory.allocate(8, 8).unwrap();
        let destination = memory.allocate(8, 8).unwrap();
        let target = memory.allocate(16, 8).unwrap();
        let target_bits = target.address.to_le_bytes();
        let pointer = target.clone().into_representation();
        memory
            .retained_domain()
            .write_reference(&source.reference, &pointer)
            .unwrap();

        let source_value = memory
            .retained_domain()
            .read_reference(&source.reference, 8)
            .unwrap();
        memory
            .retained_domain()
            .write_reference(&destination.reference, &source_value)
            .unwrap();
        let copied = memory
            .retained_domain()
            .read_reference(&destination.reference, 8)
            .unwrap();
        assert_eq!(copied.initialized_bytes(0..8).unwrap(), target_bits);
        let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(owner)) =
            copied.reference(0..8).unwrap()
        else {
            panic!("representation transport must carry the issued allocation reference");
        };
        assert!(owner.same_allocation(&target.reference));

        let overwrite = Representation::initialized(&[0x5A; 8]).unwrap();
        // SAFETY: the destination is a live VM allocation and this test excludes concurrent access.
        unsafe {
            memory
                .write_pointer_representation(destination.address, &overwrite)
                .unwrap();
        }
        let overwritten = memory
            .retained_domain()
            .read_reference(&destination.reference, 8)
            .unwrap();
        assert_eq!(overwritten.initialized_bytes(0..8).unwrap(), &[0x5A; 8]);
        assert!(matches!(
            overwritten.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Absent
        ));

        let source_value = memory
            .retained_domain()
            .read_reference(&source.reference, 8)
            .unwrap();
        memory
            .retained_domain()
            .write_reference(&destination.reference, &source_value)
            .unwrap();
        memory.fill(destination.address, 8, 0x6B).unwrap();
        let filled = memory
            .retained_domain()
            .read_reference(&destination.reference, 8)
            .unwrap();
        assert_eq!(filled.initialized_bytes(0..8).unwrap(), &[0x6B; 8]);
        assert!(matches!(
            filled.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Absent
        ));
    }

    #[test]
    fn positive_resize_oom_preserves_the_live_block_and_its_bytes() {
        let memory = Memory::new(Arena::reserve(256).unwrap()).unwrap();
        let block = memory.allocate(16, 16).unwrap().address();
        let pattern = [0x8D; 16];
        memory.write(block, &pattern).unwrap();

        assert!(matches!(
            memory.reallocate(block, 512, 16),
            Err(HeapFailure::OutOfMemory)
        ));
        assert!(memory.owns(block));
        assert_eq!(memory.bytes(block, 16).unwrap(), pattern);
    }

    #[test]
    fn positive_moving_resize_preserves_prefix_and_releases_the_old_block() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = memory.allocate(16, 16).unwrap().address();
        let pattern = [0xA7; 16];
        memory.write(old, &pattern).unwrap();

        let replacement = memory.reallocate(old, 128, 16).unwrap().address();

        assert_ne!(replacement, old);
        assert_eq!(memory.bytes(replacement, 16).unwrap(), pattern);
        assert!(memory.owns(replacement));
        assert!(!memory.owns(old));
        assert!(memory.free(old).is_err(), "the old block was released once");
    }

    #[test]
    fn invalid_resize_is_a_fault_not_heap_exhaustion() {
        let memory = Memory::new(Arena::reserve(256).unwrap()).unwrap();

        let Err(HeapFailure::Fault(fault)) = memory.reallocate(0x1000, 16, 16) else {
            panic!("resizing an unknown pointer must remain a fault");
        };
        assert!(fault.message.contains("not a live heap allocation"));
    }

    #[test]
    fn shrinking_and_regrowing_within_capacity_keeps_prefix_and_zeros_new_extent() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let block = memory.allocate(96, 16).unwrap().address();
        let original = [0xA7; 96];
        memory.write(block, &original).unwrap();
        assert_eq!(memory.0.state.lock().unwrap().blocks[&block].capacity, 128);

        assert_eq!(memory.reallocate(block, 17, 16).unwrap().address(), block);
        assert_eq!(memory.allocation_extent(block), Some(17));
        assert_eq!(memory.reallocate(block, 96, 16).unwrap().address(), block);
        let mut bytes = [0; 96];
        let span = memory
            .0
            .arena
            .span((block - memory.0.arena.base()) as usize, bytes.len())
            .unwrap();
        // SAFETY: the test owns the allocation and observes allocator zeros, not initialized Jai lanes.
        unsafe { span.read_bytes(&mut bytes) }.unwrap();
        assert_eq!(&bytes[..17], &original[..17]);
        assert_eq!(&bytes[17..], &[0; 79]);
        assert_eq!(memory.0.state.lock().unwrap().blocks[&block].capacity, 128);
    }

    #[test]
    fn zero_size_in_place_resize_keeps_one_byte_and_expires_the_tail() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let target = memory.allocate(16, 16).unwrap();
        let original = memory.allocate(16, 16).unwrap();
        let pointer = target.clone().into_representation();
        let mut value = Representation::uninitialized(16).unwrap();
        drop(value.replace(0..8, &pointer, 0..8).unwrap());
        drop(value.write_initialized(8..16, &[0x87; 8]).unwrap());
        memory
            .retained_domain()
            .write_reference(&original.reference, &value)
            .unwrap();

        let shrunk = memory.reallocate(original.address, 0, 16).unwrap();
        assert_eq!(shrunk.address, original.address);
        assert!(shrunk.reference.same_allocation(&original.reference));
        assert_eq!(memory.allocation_extent(original.address), Some(1));
        let prefix = memory.project_storage(original.address, 16).unwrap();
        assert_eq!(
            prefix.initialized_bytes(0..1).unwrap(),
            pointer.initialized_bytes(0..1).unwrap()
        );
        assert!(matches!(
            prefix.initialized_bytes(1..8),
            Err(jai_memory::RepresentationError::Uninitialized(range)) if range == (1..8)
        ));
        assert!(matches!(
            prefix.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Incomplete
        ));

        let regrown = memory.reallocate(original.address, 16, 16).unwrap();
        assert_eq!(regrown.address, original.address);
        let reset = memory.project_storage(original.address, 16).unwrap();
        assert!(matches!(
            reset.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Incomplete
        ));
        assert!(matches!(
            reset.initialized_bytes(1..16),
            Err(jai_memory::RepresentationError::Uninitialized(range)) if range == (1..16)
        ));
    }

    #[test]
    fn zero_size_alignment_move_expires_source_without_copying() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        memory.allocate(16, 16).unwrap();
        let old = memory.allocate(16, 16).unwrap();
        let target = memory.allocate(16, 16).unwrap();
        assert!(!old.address.is_multiple_of(4096));
        let pointer = target.clone().into_representation();
        memory
            .retained_domain()
            .write_reference(&old.reference, &pointer)
            .unwrap();

        let replacement = memory.reallocate(old.address, 0, 4096).unwrap();
        assert_ne!(replacement.address, old.address);
        assert!(replacement.address.is_multiple_of(4096));
        assert_eq!(memory.allocation_extent(replacement.address), Some(1));
        assert!(!old.reference.is_live(memory.domain()));
        assert!(matches!(
            memory
                .retained_domain()
                .read_reference(&old.reference, 8)
                .unwrap_err()
                .message
                .as_str(),
            "a memory reference names expired storage"
        ));
        let new_value = memory.project_storage(replacement.address, 1).unwrap();
        assert!(matches!(
            new_value.initialized_bytes(0..1),
            Err(jai_memory::RepresentationError::Uninitialized(range)) if range == (0..1)
        ));
        let expired = memory.project_storage(old.address, 16).unwrap();
        assert!(matches!(
            expired.initialized_bytes(0..16),
            Err(jai_memory::RepresentationError::Uninitialized(_))
        ));
        assert!(matches!(
            expired.reference(0..8).unwrap(),
            jai_memory::ReferenceObservation::Absent
        ));
    }

    #[test]
    fn moving_resize_copy_fault_releases_replacement_and_preserves_old_record() {
        let memory = Memory::new(Arena::reserve(4096).unwrap()).unwrap();
        let old = u64::MAX - 7;
        let old_record = AllocationBlock {
            size: 16,
            capacity: 16,
            freeable: true,
            lifetime: memory.0.state.lock().unwrap().allocation_lifetime(
                old,
                16,
                16,
                jai_semantic_model::DataImageAllocationOrigin::DefaultIssued,
            ),
        };
        // Inject an impossible owner record whose source extent overflows, so
        // the post-allocation prefix read faults deterministically.
        memory
            .0
            .state
            .lock()
            .unwrap()
            .blocks
            .insert(old, old_record.clone());

        let failure = memory
            .reallocate(old, 128, 16)
            .expect_err("the malformed prefix extent must fail");
        let HeapFailure::Fault(primary) = failure else {
            panic!("a copy fault is not allocator exhaustion");
        };
        assert!(primary.message.contains("invalid memory access"));
        {
            let state = memory.0.state.lock().unwrap();
            let retained = state.blocks.get(&old).unwrap();
            assert_eq!(retained.size, old_record.size);
            assert_eq!(retained.capacity, old_record.capacity);
        }
        assert!(memory.owns(old));

        let replacement = memory
            .allocate(128, 16)
            .expect("the unpublished replacement returned to its class")
            .address();
        assert_ne!(replacement, old);
        assert!(memory.owns(old));
        assert!(memory.owns(replacement));
    }

    #[test]
    fn over_aligned_heap_blocks_honor_alignment_past_the_size_class_boundary() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        memory.allocate(16, 16).unwrap();

        let address = memory.allocate(8192, 8192).unwrap().address();

        assert!(address.is_multiple_of(8192));
        assert_eq!(
            memory.0.state.lock().unwrap().blocks[&address].capacity,
            8192
        );
        memory.free(address).unwrap();
        assert_eq!(memory.allocate(8192, 8192).unwrap().address(), address);
    }

    #[test]
    fn fresh_heap_allocation_respects_absolute_alignment_and_reservation_bounds() {
        let memory = Memory::new(Arena::reserve((1 << 45) + (1 << 12)).unwrap()).unwrap();
        let base = memory.0.arena.base();
        let alignment = 1_u64 << (base.trailing_zeros() + 1);
        let remainder = base % alignment;
        assert_eq!(remainder, alignment / 2);
        let expected = base + alignment - remainder;
        let arena_end = base + memory.0.arena.reserved() as u64;
        let fits = expected.checked_add(16).is_some_and(|end| end <= arena_end);
        assert!(fits, "the chosen alignment must fit in this reservation");

        let address = memory
            .allocate(16, alignment)
            .expect("the aligned range fits")
            .address();
        assert_eq!(address, expected);
        assert_eq!(address % alignment, 0);
        assert!(memory.0.state.lock().unwrap().blocks.contains_key(&address));
    }

    #[test]
    fn nonzero_heap_bump_respects_absolute_alignment_and_reservation_bounds() {
        let memory = Memory::new(Arena::reserve((1 << 45) + (1 << 12)).unwrap()).unwrap();
        let base = memory.0.arena.base();
        assert_eq!(memory.reserve(3, 1).unwrap(), base);
        let bump = memory.0.state.lock().unwrap().bump;
        let cursor = base + bump as u64;
        let alignment = 1_u64 << (base.trailing_zeros() + 1);
        let remainder = cursor % alignment;
        let padding = if remainder == 0 {
            0
        } else {
            alignment - remainder
        };
        let expected = cursor.checked_add(padding);
        let arena_end = base + memory.0.arena.reserved() as u64;
        let fits = expected
            .and_then(|address| address.checked_add(16))
            .is_some_and(|end| end <= arena_end);
        assert!(fits, "the chosen alignment must fit in this reservation");

        let address = memory
            .allocate(16, alignment)
            .expect("the aligned range fits")
            .address();
        assert_eq!(address, expected.unwrap());
        assert_eq!(address % alignment, 0);
        assert_eq!(
            memory.0.state.lock().unwrap().bump as u64,
            address + 16 - base
        );
        assert!(memory.0.state.lock().unwrap().blocks.contains_key(&address));
    }

    #[test]
    fn failed_absolute_alignment_allocation_preserves_cursor_and_blocks() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let block = memory.allocate(32, 16).unwrap().address();
        let bump = memory.0.state.lock().unwrap().bump;
        let blocks = memory
            .0
            .state
            .lock()
            .unwrap()
            .blocks
            .iter()
            .map(|(&address, block)| (address, block.size, block.capacity, block.freeable))
            .collect::<Vec<_>>();

        assert!(matches!(
            memory.allocate(16, 1 << 63),
            Err(HeapFailure::OutOfMemory)
        ));

        assert_eq!(memory.0.state.lock().unwrap().bump, bump);
        assert!(memory.owns(block));
        assert_eq!(
            memory
                .0
                .state
                .lock()
                .unwrap()
                .blocks
                .iter()
                .map(|(&address, block)| { (address, block.size, block.capacity, block.freeable) })
                .collect::<Vec<_>>(),
            blocks
        );
    }

    #[test]
    fn empty_private_frame_preserves_shared_stack_alignment_and_overflow() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let parent = memory.push_frame(&mut stack, 1, 16).unwrap();
        let local = stack.try_push_empty_private(64).unwrap().unwrap();
        assert_eq!(local, checked_align_up_absolute(parent + 1, 64).unwrap());
        assert_eq!(stack.frames.len(), 1, "no shared allocation identity");
        let child = memory.push_frame(&mut stack, 8, 16).unwrap();
        assert_eq!(child, local, "addressable fallback uses the actual cursor");
        let child = stack.frame_reference();
        stack.pop_frame(&child).unwrap();
        stack.pop_empty_private(local, 1);
        assert_eq!(stack.top, local);

        // The local path and the shared path must reject the same alignment
        // padding across the end of the reservation, without advancing it.
        stack.top = stack.base + STACK_BYTES as u64;
        let top = stack.top;
        let align = top + 1;
        let local = stack.try_push_empty_private(align).unwrap_err();
        let shared = memory
            .reserve_private_frame(&mut stack, 0, align)
            .unwrap_err();
        assert_eq!(local, shared);
        assert_eq!(stack.top, top);
        memory.return_stack(stack);
    }

    #[test]
    fn scoped_storage_crosses_packs_and_reclaims_the_released_suffix() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 1, 16).unwrap();
        let top = stack.top;
        let a = StorageScopeId(7);
        let b = StorageScopeId(11);
        let first = memory
            .acquire_temporary(&mut stack, 0, Some(a), 0, 64)
            .unwrap();
        assert!(first.address().is_multiple_of(64));
        assert_eq!(stack.top, first.address() + 1);
        assert!(
            memory
                .read_reference(&first, 1)
                .unwrap()
                .initialized_bytes(0..1)
                .is_err()
        );
        let NativeVisibilityPreparation::Ready(pin) = memory
            .prepare_native_visibility(vec![first.clone()])
            .unwrap()
        else {
            panic!("a scoped object has no pending binder input");
        };
        let outer = memory.acquire_temporary(&mut stack, 0, None, 8, 8).unwrap();
        let second = memory
            .acquire_temporary(&mut stack, 0, Some(a), 8, 8)
            .unwrap();
        let inner = memory.acquire_temporary(&mut stack, 0, None, 8, 8).unwrap();
        let other = memory
            .acquire_temporary(&mut stack, 0, Some(b), 8, 8)
            .unwrap();
        let high = stack.top;
        assert!(stack.release_temporary(0, &outer).is_err());
        stack.release_scope(0, a).unwrap();
        stack.release_scope(0, a).unwrap();
        assert!(!first.is_live(memory.domain()));
        assert!(!second.is_live(memory.domain()));
        assert!(
            memory
                .native_pointer_reference(first.address(), stack.allocations())
                .is_none()
        );
        assert!(outer.is_live(memory.domain()));
        assert!(inner.is_live(memory.domain()));
        stack.release_temporary(0, &inner).unwrap();
        stack.release_temporary(0, &outer).unwrap();
        assert!(!inner.is_live(memory.domain()));
        assert!(other.is_live(memory.domain()));
        assert_eq!(stack.top, high);
        let fresh = memory
            .acquire_temporary(&mut stack, 0, Some(a), 8, 8)
            .unwrap();
        stack.release_scope(0, a).unwrap();
        assert!(!fresh.is_live(memory.domain()));
        assert_eq!(stack.top, high);
        stack.release_scope(0, b).unwrap();
        assert_eq!(stack.top, top);
        assert_eq!(stack.frames.len(), 1);
        let replacement = memory
            .acquire_temporary(&mut stack, 0, Some(a), 1, 64)
            .unwrap();
        assert_ne!(replacement.address(), first.address());
        drop(pin);
        stack.release_scope(0, a).unwrap();
        assert!(
            memory
                .acquire_temporary(&mut stack, 0, Some(a), u64::MAX, 64)
                .is_err()
        );
        assert_eq!(stack.top, top);
        let reused = memory
            .acquire_temporary(&mut stack, 0, Some(a), 1, 64)
            .unwrap();
        assert_eq!(reused.address(), first.address());
        assert!(!first.same_allocation(&reused));
        memory.return_stack(stack);
    }

    #[test]
    fn retaining_an_older_pack_preserves_identity_and_unwinds_out_of_link_order() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let scope = StorageScopeId(7);
        let top = stack.top;
        for cancel in [false, true] {
            let outer = memory.acquire_temporary(&mut stack, 0, None, 1, 8).unwrap();
            let pack = memory
                .acquire_temporary(&mut stack, 0, None, 8, 64)
                .unwrap();
            let record = memory
                .acquire_temporary(&mut stack, 0, Some(scope), 8, 8)
                .unwrap();
            assert!(stack.retain_temporary(0, &outer, scope).is_err());
            stack.retain_temporary(0, &pack, scope).unwrap();
            stack.release_temporary(0, &outer).unwrap();
            assert!(pack.is_live(memory.domain()));
            assert!(record.is_live(memory.domain()));
            if cancel {
                stack.unwind_temporaries();
            } else {
                stack.release_scope(0, scope).unwrap();
            }
            assert!(!pack.is_live(memory.domain()));
            assert!(!record.is_live(memory.domain()));
            assert!(stack.scopes.is_empty());
            assert_eq!(stack.top, top);
        }
        memory.return_stack(stack);
    }

    #[test]
    fn promotion_splices_live_lists_without_reviving_previous_occupants() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let top = stack.top;
        let (a, b, c) = (StorageScopeId(1), StorageScopeId(2), StorageScopeId(3));
        for cancel in [false, true] {
            let pack = memory
                .acquire_temporary(&mut stack, 0, None, 1, 64)
                .unwrap();
            let retired = memory
                .acquire_temporary(&mut stack, 0, Some(a), 8, 8)
                .unwrap();
            let existing = memory
                .acquire_temporary(&mut stack, 0, Some(b), 8, 8)
                .unwrap();
            stack.release_scope(0, a).unwrap();
            let first = memory
                .acquire_temporary(&mut stack, 0, Some(a), 8, 8)
                .unwrap();
            stack.retain_temporary(0, &pack, a).unwrap();
            stack.promote_scope(0, a, b);
            stack.promote_scope(0, a, b);
            let reused = memory
                .acquire_temporary(&mut stack, 0, Some(a), 8, 8)
                .unwrap();
            stack.release_scope(0, a).unwrap();
            stack.promote_scope(0, b, c);
            stack.release_scope(0, b).unwrap();
            assert!(!retired.is_live(memory.domain()));
            assert!(!reused.is_live(memory.domain()));
            for live in [&pack, &existing, &first] {
                assert!(live.is_live(memory.domain()));
            }
            if cancel {
                stack.unwind_temporaries();
            } else {
                stack.release_scope(0, c).unwrap();
            }
            for released in [&pack, &existing, &first] {
                assert!(!released.is_live(memory.domain()));
            }
            assert!(stack.scopes.is_empty());
            assert_eq!(stack.top, top);
        }
        memory.return_stack(stack);
    }

    #[test]
    fn retaining_older_storage_does_not_revive_a_retired_scope_member() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let top = stack.top;
        let (source, destination, blocker) =
            (StorageScopeId(1), StorageScopeId(2), StorageScopeId(3));
        for promote in [false, true] {
            let pack = memory.acquire_temporary(&mut stack, 0, None, 8, 8).unwrap();
            let bytes = b"old pack";
            memory
                .write_reference(&pack, &Representation::initialized(bytes).unwrap())
                .unwrap();
            let pack_top = stack.top;
            let retired = memory
                .acquire_temporary(&mut stack, 0, Some(destination), 8, 8)
                .unwrap();
            let blocking = memory
                .acquire_temporary(&mut stack, 0, Some(blocker), 8, 8)
                .unwrap();
            let high = stack.top;
            stack.release_scope(0, destination).unwrap();
            assert!(!retired.is_live(memory.domain()));
            assert_eq!(stack.top, high);

            if promote {
                stack.retain_temporary(0, &pack, source).unwrap();
                stack.promote_scope(0, source, destination);
                stack.release_scope(0, source).unwrap();
            } else {
                stack.retain_temporary(0, &pack, destination).unwrap();
            }
            stack.release_scope(0, blocker).unwrap();
            assert!(!blocking.is_live(memory.domain()));
            assert_eq!(stack.top, pack_top, "promotion: {promote}");
            let fresh = memory
                .acquire_temporary(&mut stack, 0, Some(destination), 8, 8)
                .unwrap();
            assert_eq!(fresh.address(), retired.address());
            assert!(!fresh.same_allocation(&retired));
            assert!(!retired.is_live(memory.domain()));
            let payload = memory.read_reference(&pack, 8).unwrap();
            assert_eq!(payload.initialized_bytes(0..8).unwrap(), bytes);
            stack.release_scope(0, destination).unwrap();
            assert!(!pack.is_live(memory.domain()));
            assert!(!fresh.is_live(memory.domain()));
            assert_eq!(stack.top, top);
        }
        memory.return_stack(stack);
    }

    #[test]
    fn promoted_storage_returns_and_cancels_within_the_exact_activation() {
        let (source, destination) = (StorageScopeId(1), StorageScopeId(2));
        for (addressable, cancel) in [(false, false), (true, false), (false, true)] {
            let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
            let mut stack = memory.take_stack().unwrap();
            memory.push_frame(&mut stack, 8, 16).unwrap();
            let caller_pack = memory.acquire_temporary(&mut stack, 0, None, 8, 8).unwrap();
            let caller_destination = memory
                .acquire_temporary(&mut stack, 0, Some(destination), 8, 8)
                .unwrap();
            stack.retain_temporary(0, &caller_pack, source).unwrap();
            stack.promote_scope(0, source, destination);
            let caller_source = memory
                .acquire_temporary(&mut stack, 0, Some(source), 8, 8)
                .unwrap();
            // Both caller scopes are live when the callee uses the same IDs.
            // In each destination, the older pack becomes the logical tail.
            let (start, fixed) = if addressable {
                let start = memory.push_frame(&mut stack, 8, 16).unwrap();
                (start, Some(stack.frame_reference()))
            } else {
                (stack.try_push_empty_private(16).unwrap().unwrap(), None)
            };
            let callee_pack = memory.acquire_temporary(&mut stack, 1, None, 8, 8).unwrap();
            let callee_destination = memory
                .acquire_temporary(&mut stack, 1, Some(destination), 8, 8)
                .unwrap();
            stack.retain_temporary(1, &callee_pack, source).unwrap();
            stack.promote_scope(1, source, destination);
            stack.release_scope(1, source).unwrap();
            let caller = [&caller_source, &caller_destination, &caller_pack];
            let callee = [&callee_destination, &callee_pack];
            for live in caller.into_iter().chain(callee) {
                assert!(live.is_live(memory.domain()));
            }

            if cancel {
                let NativeVisibilityPreparation::Ready(pin) = memory
                    .prepare_native_visibility(vec![callee_pack.clone()])
                    .unwrap()
                else {
                    panic!("a callee pack has no pending binder input");
                };
                memory.return_stack(stack);
                for retired in caller.into_iter().chain(callee) {
                    assert!(!retired.is_live(memory.domain()));
                }
                drop(pin);
                continue;
            }
            if let Some(fixed) = fixed {
                stack.pop_frame(&fixed).unwrap();
                assert!(!fixed.is_live(memory.domain()));
            } else {
                stack.pop_empty_private(start, 1);
            }
            for retired in callee {
                assert!(
                    !retired.is_live(memory.domain()),
                    "addressable: {addressable}"
                );
            }
            for live in caller {
                assert!(live.is_live(memory.domain()));
            }
            // The depth is now reusable: the next callee starts with no scope
            // entries, even though its caller still owns both IDs.
            let start = stack.try_push_empty_private(16).unwrap().unwrap();
            stack.release_scope(1, source).unwrap();
            stack.release_scope(1, destination).unwrap();
            stack.pop_empty_private(start, 1);
            stack.release_scope(0, source).unwrap();
            stack.release_scope(0, destination).unwrap();
            for retired in caller {
                assert!(!retired.is_live(memory.domain()));
            }
            memory.return_stack(stack);
        }
    }

    #[test]
    fn scoped_storage_belongs_to_the_exact_activation_even_without_a_fixed_root() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 1, 16).unwrap();
        let scope = StorageScopeId(0);
        let parent = memory
            .acquire_temporary(&mut stack, 0, Some(scope), 8, 8)
            .unwrap();
        let pack = memory.acquire_temporary(&mut stack, 0, None, 8, 8).unwrap();
        let start = stack.try_push_empty_private(16).unwrap().unwrap();
        assert!(stack.release_temporary(1, &pack).is_err());
        let child = memory
            .acquire_temporary(&mut stack, 1, Some(scope), 8, 8)
            .unwrap();
        stack.release_scope(1, scope).unwrap();
        assert!(!child.is_live(memory.domain()));
        let child = memory
            .acquire_temporary(&mut stack, 1, Some(scope), 8, 8)
            .unwrap();
        stack.pop_empty_private(start, 1);
        assert!(!child.is_live(memory.domain()));
        stack.release_scope(1, scope).unwrap();
        assert!(parent.is_live(memory.domain()));
        stack.release_temporary(0, &pack).unwrap();
        memory.return_stack(stack);
        assert!(!parent.is_live(memory.domain()));
    }

    #[test]
    fn temporary_release_restores_padding_without_reusing_native_pins() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 1, 16).unwrap();
        let top = stack.top;
        let first = memory
            .acquire_temporary(&mut stack, 0, None, 0, 64)
            .unwrap();
        assert!(first.address().is_multiple_of(64));
        assert_eq!(stack.top, first.address() + 1);
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![first.clone()])
            .unwrap()
        else {
            panic!("a temporary has no pending binder input");
        };
        stack.release_temporary(0, &first).unwrap();
        assert_eq!(stack.top, top);
        assert!(!first.is_live(memory.domain()));
        let second = memory
            .acquire_temporary(&mut stack, 0, None, 8, 64)
            .unwrap();
        assert_ne!(second.address(), first.address());
        stack.release_temporary(0, &second).unwrap();
        assert_eq!(stack.top, top);
        drop(uses);
        let third = memory
            .acquire_temporary(&mut stack, 0, None, 8, 64)
            .unwrap();
        assert_eq!(third.address(), first.address());
        assert!(stack.release_temporary(0, &first).is_err());
        // Cancel with an active child and a native pin. The retired pin can
        // delay address reuse but not keep guest references live.
        memory.push_frame(&mut stack, 16, 16).unwrap();
        let child = stack.frame_reference();
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![third.clone()])
            .unwrap()
        else {
            panic!("a temporary has no pending binder input");
        };
        memory.return_stack(stack);
        assert!(!third.is_live(memory.domain()));
        assert!(!child.is_live(memory.domain()));
        drop(uses);
    }

    #[test]
    fn an_empty_private_frame_defers_to_retired_native_pins_across_stack_reuse() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        let base = stack.base;
        let prefix = if base.is_multiple_of(32) { 16 } else { 0 };
        memory.push_frame(&mut stack, prefix, 16).unwrap();
        let pinned = memory.push_frame(&mut stack, 48, 16).unwrap();
        let reference = stack.frame_reference();
        let NativeVisibilityPreparation::Ready(uses) = memory
            .prepare_native_visibility(vec![reference.clone()])
            .unwrap()
        else {
            panic!("the frame has no pending binder input");
        };
        // Retiring a pinned root must still retire every unpinned descendant.
        memory.push_frame(&mut stack, 8, 8).unwrap();
        let child = stack.frame_reference();
        stack.pop_frame(&reference).unwrap();
        assert!(!child.is_live(memory.domain()));
        assert_eq!(stack.try_push_empty_private(32).unwrap(), None);
        // Aligning the empty frame would put it inside the retired native
        // allocation. The ordinary placement must step over the pin.
        assert_eq!(
            memory.reserve_private_frame(&mut stack, 0, 32).unwrap(),
            pinned + 48
        );
        memory.return_stack(stack);

        let mut recycled = memory.take_stack().unwrap();
        assert_eq!(recycled.base, base);
        assert_eq!(recycled.try_push_empty_private(32).unwrap(), None);
        memory.return_stack(recycled);
        drop(uses);

        let mut recycled = memory.take_stack().unwrap();
        assert_eq!(
            recycled.try_push_empty_private(32).unwrap(),
            checked_align_up_absolute(base, 32)
        );
        memory.return_stack(recycled);
    }

    #[test]
    fn frame_alignment_overflow_returns_a_fault_without_panicking() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let mut stack = Stack {
            base: 0,
            top: u64::MAX - 7,
            frames: Vec::new(),
            temporaries: Vec::new(),
            pack: None,
            scopes: HashMap::default(),
            may_have_retired_pins: false,
            domain: Arc::downgrade(&memory.0),
        };

        let fault = memory
            .push_frame(&mut stack, 0, 16)
            .expect_err("rounding the top address must report overflow");

        assert_eq!(fault.message, "compile-time stack overflow");
        assert_eq!(stack.top, u64::MAX - 7);
    }

    #[test]
    fn frame_extent_overflow_returns_a_fault_without_advancing_the_stack() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let base = u64::MAX - STACK_BYTES as u64 + 1;
        let mut stack = Stack {
            base,
            top: base,
            frames: Vec::new(),
            temporaries: Vec::new(),
            pack: None,
            scopes: HashMap::default(),
            may_have_retired_pins: false,
            domain: Arc::downgrade(&memory.0),
        };

        let fault = memory
            .push_frame(&mut stack, 1, 16)
            .expect_err("the stack extent must not wrap");

        assert_eq!(fault.message, "compile-time stack overflow");
        assert_eq!(stack.top, base);
    }

    #[test]
    fn retired_pin_wall_4096_releases_without_reinserting_survivors() {
        const N: usize = 4096;
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        for order in [
            (0..N).collect::<Vec<_>>(),
            (0..N).rev().collect(),
            (1..N).step_by(2).chain((0..N).step_by(2)).collect(),
        ] {
            let mut stack = memory.take_stack().unwrap();
            let mut pins = Vec::new();
            for _ in 0..N {
                memory.push_frame(&mut stack, 13, 16).unwrap();
                let root = stack.frame_reference();
                let NativeVisibilityPreparation::Ready(uses) = memory
                    .prepare_native_visibility(vec![root.clone()])
                    .unwrap()
                else {
                    panic!("expected a pin")
                };
                pins.push(Some(uses));
                stack.pop_frame(&root).unwrap();
            }
            memory.return_stack(stack);
            let insertions = memory.transact(|tx| {
                assert_eq!(tx.state.retired_pin_runs.len(), 1);
                tx.state.pin_run_insertions
            });
            for (step, index) in order.into_iter().enumerate() {
                drop(pins[index].take());
                memory.transact(|tx| {
                    assert_eq!(tx.state.retired_frames.len(), N - step - 1);
                    // The former rebuild paid an insertion for each survivor.
                    assert_eq!(tx.state.pin_run_insertions, insertions);
                });
            }
            assert!(memory.transact(|tx| tx.state.retired_pin_runs.is_empty()));
        }
    }

    #[test]
    fn pending_stack_accounts_for_new_pins_after_return() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();
        memory.push_frame(&mut stack, 8, 8).unwrap();
        let first = stack.frame_reference();
        memory.push_frame(&mut stack, 8, 8).unwrap();
        let second = stack.frame_reference();
        let pin = |root| match memory.prepare_native_visibility(vec![root]).unwrap() {
            NativeVisibilityPreparation::Ready(uses) => uses,
            _ => panic!("expected a pin"),
        };
        let initial = pin(first.clone());
        memory.return_stack(stack);
        let later = pin(second.clone());
        let duplicate = pin(second.clone());
        drop(initial);
        drop(later);
        assert!(first.is_live(memory.domain()));
        drop(duplicate);
        assert!(!first.is_live(memory.domain()));
        assert!(!second.is_live(memory.domain()));
    }

    #[test]
    fn initialized_reference_fill_preserves_foreign_origin_and_defers_only_displaced_owners() {
        let memory = Memory::new(Arena::reserve(1 << 20).unwrap()).unwrap();
        let target = memory.allocate(8, 8).unwrap();
        let rich = target.clone().into_representation();
        memory.transact(|tx| {
            tx.write_reference(&target.reference, &rich).unwrap();
            assert!(matches!(tx.state.retired, DeferredOwners::Empty));
            tx.fill_reference(&target.reference, 8, 0x49).unwrap();
            assert!(matches!(tx.state.retired, DeferredOwners::References(_)));
            tx.write_reference(&target.reference, &rich).unwrap();
            tx.fill_reference(&target.reference, 8, 0x49).unwrap();
            assert!(
                matches!(&tx.state.retired, DeferredOwners::Batch(b) if b.references.len() == 2)
            );
        });
        let _custody = memory
            .prepare_native_visibility(vec![target.reference.clone()])
            .unwrap();
        memory.fill_reference(&target.reference, 8, 0x24).unwrap();
        memory.transact(|tx| {
            let range = tx.reference_range(&target.reference, 8).unwrap();
            // Look at the actual stored facts: loading foreign memory always
            // returns fresh opaque lanes regardless of shadow initialization.
            assert!(
                tx.state
                    .facts
                    .has_foreign_origin(range.clone(), tx.state.bump)
                    .unwrap()
            );
            tx.state
                .facts
                .check_initialized(range.clone(), tx.state.bump)
                .unwrap();
            assert_eq!(
                tx.state
                    .facts
                    .interpretations(range, tx.state.bump)
                    .unwrap()
                    .count(),
                0
            );
        });
    }

    #[test]
    fn coalesced_retired_frame_pins_skip_runs_and_split_on_out_of_order_release() {
        let memory = Memory::new(Arena::reserve(STACK_BYTES * 2).unwrap()).unwrap();
        let mut stack = memory.take_stack().unwrap();

        let mut pinned = Vec::new();
        let mut starts = Vec::new();
        for _ in 0..4 {
            let start = memory.push_frame(&mut stack, 40, 16).unwrap();
            starts.push(start);
            let reference = stack.frame_reference();
            let NativeVisibilityPreparation::Ready(uses) = memory
                .prepare_native_visibility(vec![reference.clone()])
                .unwrap()
            else {
                panic!("frame pin has no binder input");
            };
            pinned.push(uses);
            stack.pop_frame(&reference).unwrap();
        }
        // All four 16-byte-adjacent retired pins coalesce into a single run.
        assert_eq!(
            starts[1],
            checked_align_up_absolute(starts[0] + 40, 16).unwrap()
        );
        assert_eq!(
            starts[3],
            checked_align_up_absolute(starts[2] + 40, 16).unwrap()
        );
        let fifth = memory.push_frame(&mut stack, 40, 16).unwrap();
        assert_eq!(
            fifth,
            checked_align_up_absolute(starts[3] + 40, 16).unwrap()
        );
        let fifth_ref = stack.frame_reference();
        stack.pop_frame(&fifth_ref).unwrap();
        memory.return_stack(stack);

        // Release the second pin out of order: its 48-byte slot becomes reusable
        // while pin 0 and the coalesced run [pin 2, pin 3] remain protected.
        drop(pinned.remove(1));
        let mut stack = memory.take_stack().unwrap();
        let reused_middle = memory.push_frame(&mut stack, 40, 16).unwrap();
        assert_eq!(reused_middle, starts[1]);
        let middle_ref = stack.frame_reference();
        let after_run = memory.push_frame(&mut stack, 40, 16).unwrap();
        assert_eq!(after_run, fifth);
        let after_ref = stack.frame_reference();
        stack.pop_frame(&after_ref).unwrap();
        stack.pop_frame(&middle_ref).unwrap();
        memory.return_stack(stack);

        // Release all remaining pins: stack placement resets to base and clears the flag.
        drop(pinned);
        let mut stack = memory.take_stack().unwrap();
        assert!(!stack.may_have_retired_pins);
        let reset = memory.push_frame(&mut stack, 40, 16).unwrap();
        assert_eq!(reset, starts[0]);
        let reset_ref = stack.frame_reference();
        stack.pop_frame(&reset_ref).unwrap();
        memory.return_stack(stack);
    }
}
mod native;
#[cfg(test)]
pub(super) use native::take_typed_native_visits;
pub(super) use native::{NativeStorageBackingKey, NativeStorageUse, NativeVisibilityPreparation};
