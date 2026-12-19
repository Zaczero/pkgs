#[cfg(any(debug_assertions, test))]
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::ops::{Deref, DerefMut};
#[cfg(any(debug_assertions, test))]
use std::panic::Location;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use jai_base::TicketSource;

use crate::{
    AggregateDef, AggregateId, AggregateKey, AggregateStore, ConstId, ConstantInterner,
    ConstantValue, SemanticUniverseId, Type, TypeId, TypeInterner,
};

mod storage_publication;
use storage_publication::AggregatePublicationPlan;

mod aggregate_finalization;
pub use aggregate_finalization::{
    AdmittedAggregateFinalization, AggregateFinalizeRefusal, AggregateSelectedInputRefusal,
    AppliedAggregateFinalization, PreparedAggregateFinalization, PublishedAggregateMembers,
};
mod image_records;
#[cfg(any(test, feature = "test-fixtures"))]
mod provider_image;
pub use image_records::{JoinedEmittedFrameInputs, SemanticDataProjection, SemanticImageRecords};
mod readmission;
mod reflection_execution;
pub use reflection_execution::ReflectionExecutionInputs;
mod source_members;
mod type_receipts;
pub(crate) use source_members::MemberFacets;
#[cfg(test)]
pub(crate) use source_members::source_member_type_is_captured;
pub use source_members::{
    AdmittedSourceMemberPublication, AdmittedSourceMemberRetirement,
    AppliedSourceMemberPublication, AppliedSourceMemberRetirement, PendingSourceContentRead,
    PendingSourceMemberRead, PendingSourceNamespaceRead, PreparedSourceMemberPublication,
    PreparedSourceReadAdmission, ProvisionalSourceContent, PublishedSourceMember,
    PublishedSourceMembers, PublishedSourceNamespace, ResolvedSourceMember, SourceContentRead,
    SourceMemberConstructionRefusal, SourceMemberNamespaceRead, SourceMemberPublication,
    SourceMemberPublicationError, SourceMemberPublicationRefusal, SourceMemberTypeRead,
    SourceNamespaceRead, SourcePublicationRequest, StructuralSourceMembers,
};
use source_members::{AggregateReadPins, SourceRead, SourceReadKey, SourceReads};
pub use type_receipts::{SemanticTypeReceipt, SemanticTypeReceiptError};
mod module_bindings;
mod representation;
mod value_inputs;
pub use module_bindings::{
    CanonicalModuleBindings, ModuleBindingAdmissionError, ModuleBindingKey,
    ModuleBindingProjection, ModuleBindingProjectionInput, ModuleBindingProjectionNeed,
    ModuleBindingProjectionRequest, PortableModuleBindings, SelectedAggregateConstant,
    SelectedBindingReferenceOrigin, SelectedModuleBindingInput, SelectedReferenceRefusal,
};
pub use representation::{
    ExecutionProjectionError, ExecutionRecordKind, ExecutionRepresentationGrant,
};
pub use value_inputs::{PreparedSemanticValueAdmission, validate_nominal_value_records};
#[cfg(test)]
mod reentry_tests;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticStoreOwnerId(NonZeroU64);

/// An immutable type admitted by its semantic store owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticTypeReference {
    owner: SemanticStoreOwnerId,
    ty: TypeId,
    denotation: SemanticTypeDenotation,
}

/// The early meaning of an issued type, independent of reflection completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SemanticTypeDenotation {
    /// A primitive or structural type without an aggregate application producer.
    NonAggregate,
    /// A source binder has not yet supplied its bound Type value.
    Unbound(crate::GenericParameterId),
    /// A canonical aggregate definition selected by this type.
    Aggregate(SemanticAggregateReference),
}

/// An owner-issued canonical aggregate association, not a type-presentation ID.
///
/// Source/product owners retain the actual immutable definition input under
/// this reference. Equivalent type presentations select the same association.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemanticAggregateReference {
    owner: SemanticStoreOwnerId,
    aggregate: AggregateId,
}

impl SemanticAggregateReference {
    pub fn owner(self) -> SemanticStoreOwnerId {
        self.owner
    }

    /// Project the nominal record ID; this does not recover a source or header.
    pub fn aggregate_id(self) -> AggregateId {
        self.aggregate
    }
}

impl SemanticTypeDenotation {
    fn from_record(owner: SemanticStoreOwnerId, record: &Type) -> Self {
        match record {
            Type::Aggregate { definition, .. } => Self::Aggregate(SemanticAggregateReference {
                owner,
                aggregate: *definition,
            }),
            Type::Parameter {
                identity: binder, ..
            } => Self::Unbound(*binder),
            _ => Self::NonAggregate,
        }
    }
}

impl SemanticTypeReference {
    pub fn type_id(self) -> TypeId {
        self.ty
    }

    pub fn owner(self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn denotation(self) -> SemanticTypeDenotation {
        self.denotation
    }
}

impl AsRef<TypeId> for SemanticTypeReference {
    /// Borrow the ID already qualified by this reference, without selecting any
    /// source, member or reflection product.
    fn as_ref(&self) -> &TypeId {
        &self.ty
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct AggregateClaimId(NonZeroU64);

impl SemanticStoreOwnerId {
    fn fresh() -> Self {
        static NEXT_OWNER: TicketSource = TicketSource::new();
        Self(
            NEXT_OWNER
                .try_issue()
                .expect("semantic store owner identity space exhausted"),
        )
    }
}

impl AggregateClaimId {
    fn fresh() -> Self {
        static NEXT_CLAIM: TicketSource = TicketSource::new();
        Self(
            NEXT_CLAIM
                .try_issue()
                .expect("aggregate claim identity space exhausted"),
        )
    }
}

/// The type, constant and aggregate stores for one semantic identity domain.
///
/// Values from this structure are only reachable through an owner-created
/// read/write lease or a [`SemanticStoresImage`]. Source facts bind to the
/// owner, never to a caller-supplied store tuple.
#[derive(Clone, Default)]
pub struct SemanticSourceStores {
    pub types: TypeInterner,
    pub constants: ConstantInterner,
    pub aggregates: AggregateStore,
}

impl SemanticSourceStores {
    pub fn new() -> Self {
        Self {
            types: TypeInterner::new(),
            constants: ConstantInterner::new(),
            aggregates: AggregateStore::new(),
        }
    }

    pub fn append_records(
        &mut self,
    ) -> (
        crate::TypeAppend<'_>,
        crate::ConstantAppend<'_>,
        &mut AggregateStore,
    ) {
        use crate::ConstantAppendTarget;
        (
            self.types.append_types(),
            self.constants.append_constants(),
            &mut self.aggregates,
        )
    }

    fn snapshot_entry_count(&self) -> usize {
        self.types.snapshot_entry_count()
            + self.constants.snapshot_entry_count()
            + self.aggregates.snapshot_entry_count()
    }
}

impl std::fmt::Debug for SemanticSourceStores {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SemanticSourceStores")
            .field("type_count", &self.types.len())
            .field("constant_count", &self.constants.len())
            .field("aggregate_count", &self.aggregates.len())
            .finish()
    }
}

#[derive(Debug)]
pub(super) struct StoreState {
    revision: u64,
    stores: SemanticSourceStores,
    aggregate_claims: BTreeMap<AggregateId, Option<AggregateClaimId>>,
    source_publications: BTreeMap<AggregateId, Vec<member_shapes::SourcePublicationTransition>>,
}

#[derive(Clone, Copy, Debug)]
struct SemanticStoreIdentity {
    owner: SemanticStoreOwnerId,
    universe: SemanticUniverseId,
}

#[derive(Debug)]
struct SemanticStoreMutex {
    #[cfg(any(debug_assertions, test))]
    owner: SemanticStoreOwnerId,
    mutex: Mutex<StoreState>,
    values: live_values::LiveValueRecords,
}

#[derive(Debug)]
pub(super) struct StoreStateGuard<'a> {
    guard: MutexGuard<'a, StoreState>,
    values: &'a live_values::LiveValueRecords,
    wrote: bool,
    #[cfg(any(debug_assertions, test))]
    _reentry: SemanticStoreReentry,
}

#[cfg(any(debug_assertions, test))]
#[derive(Debug)]
struct SemanticStoreReentry {
    owner: SemanticStoreOwnerId,
}

#[cfg(any(debug_assertions, test))]
std::thread_local! {
    static HELD_SEMANTIC_STORE_OWNERS: RefCell<Vec<(SemanticStoreOwnerId, &'static Location<'static>)>> =
        const { RefCell::new(Vec::new()) };
}

#[cfg(any(debug_assertions, test))]
impl SemanticStoreReentry {
    #[track_caller]
    fn enter(owner: SemanticStoreOwnerId) -> Self {
        let location = Location::caller();
        match Self::try_enter_at(owner, location) {
            Ok(reentry) => reentry,
            Err(previous) => panic!(
                "re-entered live semantic store owner {owner:?}; first acquired at {previous}, nested acquisition at {location}"
            ),
        }
    }

    #[track_caller]
    fn try_enter(owner: SemanticStoreOwnerId) -> Result<Self, &'static Location<'static>> {
        Self::try_enter_at(owner, Location::caller())
    }

    fn try_enter_at(
        owner: SemanticStoreOwnerId,
        location: &'static Location<'static>,
    ) -> Result<Self, &'static Location<'static>> {
        HELD_SEMANTIC_STORE_OWNERS.with(|held| {
            let mut held = held.borrow_mut();
            if let Some(previous) = held
                .iter()
                .find_map(|(held_owner, previous)| (*held_owner == owner).then_some(*previous))
            {
                return Err(previous);
            }
            held.push((owner, location));
            Ok(Self { owner })
        })
    }
}

impl SemanticStoreMutex {
    fn new(_owner: SemanticStoreOwnerId, state: StoreState, _raw_fixture: bool) -> Self {
        let values = live_values::LiveValueRecords::default();
        #[cfg(any(test, feature = "test-fixtures"))]
        if _raw_fixture {
            values.disable_for_fixture();
        }
        values.publish(&state.stores);
        Self {
            #[cfg(any(debug_assertions, test))]
            owner: _owner,
            mutex: Mutex::new(state),
            values,
        }
    }

    fn lend<'a>(
        &'a self,
        guard: MutexGuard<'a, StoreState>,
        #[cfg(any(debug_assertions, test))] reentry: SemanticStoreReentry,
    ) -> StoreStateGuard<'a> {
        StoreStateGuard {
            guard,
            values: &self.values,
            wrote: false,
            #[cfg(any(debug_assertions, test))]
            _reentry: reentry,
        }
    }

    #[cfg(any(debug_assertions, test))]
    #[track_caller]
    fn lock(&self) -> std::sync::LockResult<StoreStateGuard<'_>> {
        let reentry = SemanticStoreReentry::enter(self.owner);
        match self.mutex.lock() {
            Ok(guard) => Ok(self.lend(guard, reentry)),
            Err(error) => Err(std::sync::PoisonError::new(
                self.lend(error.into_inner(), reentry),
            )),
        }
    }

    #[cfg(not(any(debug_assertions, test)))]
    fn lock(&self) -> std::sync::LockResult<StoreStateGuard<'_>> {
        self.mutex
            .lock()
            .map(|guard| self.lend(guard))
            .map_err(|error| std::sync::PoisonError::new(self.lend(error.into_inner())))
    }

    #[cfg(any(debug_assertions, test))]
    #[track_caller]
    fn try_lock(&self) -> Result<StoreStateGuard<'_>, TryLockError<StoreStateGuard<'_>>> {
        let reentry = match SemanticStoreReentry::try_enter(self.owner) {
            Ok(reentry) => reentry,
            Err(_) => return Err(TryLockError::WouldBlock),
        };
        match self.mutex.try_lock() {
            Ok(guard) => Ok(self.lend(guard, reentry)),
            Err(TryLockError::WouldBlock) => {
                drop(reentry);
                Err(TryLockError::WouldBlock)
            },
            Err(TryLockError::Poisoned(error)) => Err(TryLockError::Poisoned(
                std::sync::PoisonError::new(self.lend(error.into_inner(), reentry)),
            )),
        }
    }

    #[cfg(not(any(debug_assertions, test)))]
    fn try_lock(&self) -> Result<StoreStateGuard<'_>, TryLockError<StoreStateGuard<'_>>> {
        self.mutex
            .try_lock()
            .map(|guard| self.lend(guard))
            .map_err(|error| match error {
                TryLockError::WouldBlock => TryLockError::WouldBlock,
                TryLockError::Poisoned(error) => TryLockError::Poisoned(
                    std::sync::PoisonError::new(self.lend(error.into_inner())),
                ),
            })
    }
}

#[derive(Debug)]
struct SemanticStoreOwnerState {
    identity: SemanticStoreIdentity,
    source_issuances: Arc<jai_base::SourceIssuanceCounter>,
    stores: SemanticStoreMutex,
}

#[cfg(test)]
pub(crate) fn with_fixture_stores<T>(
    aggregates: &mut AggregateStore,
    types: &mut TypeInterner,
    constants: &mut ConstantInterner,
    action: impl FnOnce(&SemanticStoreOwner) -> T,
) -> T {
    let owner = SemanticStoreOwner::from_fixture_stores(SemanticSourceStores {
        aggregates: std::mem::take(aggregates),
        types: std::mem::take(types),
        constants: std::mem::take(constants),
    });
    let result = action(&owner);
    {
        let mut write = owner.write();
        let stores = write.fixture_stores_mut();
        *aggregates = std::mem::take(&mut stores.aggregates);
        *types = std::mem::take(&mut stores.types);
        *constants = std::mem::take(&mut stores.constants);
    }
    result
}

/// The sole mutable authority for one workspace's semantic stores.
///
/// Cloning this handle shares the same authority. A writable builder fork has
/// a different owner identity even when it retains the source universe's
/// numeric TypeId and ConstId domain.
#[derive(Clone)]
pub struct SemanticStoreOwner {
    state: Arc<SemanticStoreOwnerState>,
}

/// Short access to canonical type interning in one semantic store.
///
/// This handle cannot lend a mutable store guard or publish semantic products.
#[derive(Clone)]
pub struct CanonicalTypeInterner {
    state: Arc<SemanticStoreOwnerState>,
}

impl CanonicalTypeInterner {
    pub fn intern(&self, ty: impl Into<crate::TypeInternInput>) -> TypeId {
        intern_canonical_type(&self.state, ty)
    }
}

fn intern_canonical_type(
    owner: &SemanticStoreOwnerState,
    ty: impl Into<crate::TypeInternInput>,
) -> TypeId {
    let mut state = owner
        .stores
        .lock()
        .expect("semantic store owner was poisoned");
    let length = state.stores.types.record_cut();
    let id = state.stores.types.intern(ty);
    if state.stores.types.record_cut() != length {
        state.revision = jai_base::next_revision();
    }
    id
}

impl std::fmt::Debug for SemanticStoreOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SemanticStoreOwner")
            .field("owner", &self.state.identity.owner)
            .field("universe", &self.state.identity.universe)
            .finish_non_exhaustive()
    }
}

pub struct SemanticStoresRead<'a>(StoreStateGuard<'a>, SemanticStoreIdentity);

/// A live transaction can append values, but cannot take ownership of their tables.
///
/// ```compile_fail
/// use jai_semantic_model::{SemanticStoreOwner, SemanticSourceStores};
/// let owner = SemanticStoreOwner::new();
/// *owner.write() = SemanticSourceStores::new();
/// ```
pub struct SemanticStoresWrite<'a>(StoreStateGuard<'a>, SemanticStoreIdentity);

type NominalAggregateRegistry =
    Arc<Mutex<BTreeMap<AggregateId, (crate::AggregateKey, Option<crate::AggregateSourceId>)>>>;

/// Why the semantic store owner could not grant immediate write access.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SemanticStoreWriteRefusal {
    #[error("semantic store owner is already borrowed")]
    OwnerBusy,
    #[error("semantic store owner is poisoned")]
    OwnerPoisoned,
}

pub struct TypeInternerRead<'a>(SemanticStoresRead<'a>);

pub struct AggregateStoreRead<'a>(SemanticStoresRead<'a>);

pub struct ConstantInternerRead<'a>(SemanticStoresRead<'a>);

pub struct TypeInternerWrite<'a>(SemanticStoresWrite<'a>);

pub struct AggregateStoreWrite<'a>(SemanticStoresWrite<'a>);

pub struct ConstantInternerWrite<'a>(SemanticStoresWrite<'a>);

// A live committed record already has immutable owner custody. Record only
// its ID in a scope; retain the exact Arc for image, builder and fixture reads.
type ValueReadPins<K, V> = Arc<Mutex<BTreeMap<K, Option<Arc<V>>>>>;

/// Immutable, owner-authenticated semantic records.
///
/// Live value lookups read the committed append log; aggregate reads and
/// fixtures can still require the store lock. Image and builder forms read
/// their retained backing.
/// Constructors are restricted to their owning store capabilities.
pub struct SemanticRecords<'a> {
    explicit_member_aggregate: Option<Arc<ExplicitMemberAccess>>,
    backing: SemanticRecordsBacking<'a>,
    types: ValueReadPins<TypeId, Type>,
    constants: ValueReadPins<ConstId, ConstantValue>,
    aggregates: Arc<Mutex<AggregateReadPins>>,
    nominal_aggregates: NominalAggregateRegistry,
    owner: SemanticStoreOwnerId,
    observation: Option<SemanticReadObservation>,
}

/// Read evidence collected by one operation without changing its validating pins.
#[derive(Clone)]
pub struct SemanticReadObservation {
    authority: std::sync::Weak<Mutex<AggregateReadPins>>,
    records: Arc<Mutex<ObservedSemanticRecords>>,
}

#[derive(Default)]
struct ObservedSemanticRecords {
    types: BTreeMap<TypeId, Arc<Type>>,
    constants: BTreeMap<ConstId, Arc<ConstantValue>>,
    aggregates: AggregateReadPins,
    nominals: BTreeMap<AggregateId, (crate::AggregateKey, Option<crate::AggregateSourceId>)>,
}

impl SemanticReadObservation {
    fn record(&self, record: impl FnOnce(&mut ObservedSemanticRecords)) {
        record(&mut self.records.lock().expect("semantic observation poisoned"));
    }
}

/// Exact type, value and aggregate facets observed by one semantic operation.
///
/// The owner is bound at creation and records cannot be supplied by callers.
#[derive(Clone, Debug)]
pub struct SemanticInputReceipt {
    owner: SemanticStoreOwnerId,
    image_revision: Option<u64>,
    // Pin vectors have unique IDs in ascending order for binary lookup and
    // ordered merging. Their writers preserve this order.
    types: Vec<(TypeId, Arc<Type>)>,
    constants: Vec<(ConstId, Arc<ConstantValue>)>,
    aggregates: Vec<(AggregateId, Arc<AggregateDef>)>,
    source_members: SourceReads,
    nominal_aggregates: Vec<(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )>,
}

/// A selection whose immutable type and constant edges have been closed by
/// its owner. This proves value reachability, not aggregate contents or
/// independent metadata graph provenance.
pub struct ClosedSemanticValues(SemanticInputReceipt);

impl ClosedSemanticValues {
    pub fn receipt(&self) -> &SemanticInputReceipt {
        &self.0
    }

    /// Check the exact value manifest after admission into a source image.
    /// A different image revision does not change the retained allocations.
    pub fn matches_value_manifest(&self, selected: &SemanticInputReceipt) -> bool {
        self.0.owner == selected.owner
            && same_record_vec(&self.0.types, &selected.types)
            && same_record_vec(&self.0.constants, &selected.constants)
    }

    pub fn types(&self) -> impl Iterator<Item = (TypeId, &Type)> {
        self.0.types.iter().map(|(id, ty)| (*id, ty.as_ref()))
    }

    pub fn constants(&self) -> impl Iterator<Item = (ConstId, &ConstantValue)> {
        self.0
            .constants
            .iter()
            .map(|(id, value)| (*id, value.as_ref()))
    }

    pub fn has_type(&self, id: TypeId) -> bool {
        self.0
            .types
            .binary_search_by_key(&id, |(key, _)| *key)
            .is_ok()
    }

    pub fn has_constant(&self, id: ConstId) -> bool {
        self.0
            .constants
            .binary_search_by_key(&id, |(key, _)| *key)
            .is_ok()
    }
}

fn is_source_body_content_read(read: &SourceRead, aggregate: AggregateId) -> bool {
    read.aggregate_id() == aggregate
        && matches!(
            read,
            SourceRead::Content(_) | SourceRead::ProvisionalContent(_)
        )
}

/// Construction-owned canonical helpers. Sealing and resuming share the
/// immutable table; live writes copy only the paths they change. This shares
/// records, not the live lock or the authority to admit another record.
#[derive(Clone, Debug)]
struct ConstructionHelpers<Id: Ord, Record>(imbl::OrdMap<Id, Arc<Record>>);

type HelperTypes = ConstructionHelpers<TypeId, Type>;
type NominalShells = ConstructionHelpers<AggregateId, AggregateDef>;

impl<Id: Ord, Record> Default for ConstructionHelpers<Id, Record> {
    fn default() -> Self {
        Self(imbl::OrdMap::new())
    }
}

impl<Id: Ord, Record> Deref for ConstructionHelpers<Id, Record> {
    type Target = imbl::OrdMap<Id, Arc<Record>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<Id: Copy + Ord, Record> ConstructionHelpers<Id, Record> {
    fn insert_missing(&mut self, id: Id, record: &Arc<Record>) {
        if !self.0.contains_key(&id) {
            self.0.insert(id, Arc::clone(record));
        }
    }

    fn extend_changed(&mut self, records: impl IntoIterator<Item = (Id, Arc<Record>)>) {
        for (id, record) in records {
            if self.0.get(&id).is_none_or(|old| !Arc::ptr_eq(old, &record)) {
                self.0.insert(id, record);
            }
        }
    }
}

type HelperConstants = ConstructionHelpers<ConstId, ConstantValue>;

enum SemanticRecordsBacking<'a> {
    Live(&'a SemanticStoreOwner),
    Stores(&'a SemanticSourceStores),
    Image(&'a SemanticStoresImage),
    ConstructionImage {
        source: Arc<SemanticStoresImage>,
        helper_types: Arc<Mutex<HelperTypes>>,
        helper_constants: Arc<Mutex<HelperConstants>>,
        nominal_shells: Arc<Mutex<NominalShells>>,
        member_facets: Arc<Mutex<MemberFacets>>,
    },
}

// Canonical lookup is a reader operation outside facet mutation. A held guard
// or poisoned table is an invariant failure, not evidence that a Header is absent.
fn lookup_abi_content(
    facets: &Mutex<MemberFacets>,
    kind: crate::AggregateKind,
    name: &str,
) -> Option<AggregateId> {
    source_members::try_borrow_records(facets)
        .expect("canonical lookup requires an available facet reader")
        .compiler_abi_content(kind, name)
}

fn pin_aggregate_record(
    pins: &Mutex<AggregateReadPins>,
    id: AggregateId,
    candidate: Arc<AggregateDef>,
) -> Arc<AggregateDef> {
    let mut pins = pins.lock().expect("semantic record pins were poisoned");
    Arc::clone(pins.entry(id).or_insert(candidate))
}

fn pin_value_record<K: Ord + Copy, V>(
    pins: &ValueReadPins<K, V>,
    id: K,
    live: Option<&live_values::LiveValueRecords>,
    committed: impl Fn(&live_values::LiveValueRecords, K) -> Option<Arc<V>>,
    exact: impl FnOnce() -> Option<Arc<V>>,
) -> Option<Arc<V>> {
    use std::collections::btree_map::Entry;
    let canonical = live.filter(|values| values.is_canonical_read_backing());
    let candidate = match canonical {
        Some(values) => committed(values, id),
        None => exact(),
    }?;
    let mut pins = pins.lock().expect("semantic value pins were poisoned");
    match pins.entry(id) {
        Entry::Occupied(entry) => match entry.get() {
            Some(earlier) => Some(Arc::clone(earlier)),
            None if canonical.is_some() => Some(candidate),
            // A test fixture can acquire a raw writer after a live observation.
            // Its changed table does not replace the earlier committed value.
            None => committed(live.expect("committed value belongs to a live owner"), id),
        },
        Entry::Vacant(entry) => {
            entry.insert(canonical.is_none().then(|| Arc::clone(&candidate)));
            Some(candidate)
        },
    }
}

fn pinned_value_records<K: Ord + Copy, V>(
    pins: &ValueReadPins<K, V>,
    live: Option<&live_values::LiveValueRecords>,
    committed: impl Fn(&live_values::LiveValueRecords, K) -> Option<Arc<V>>,
) -> Vec<(K, Arc<V>)> {
    pins.lock()
        .expect("semantic value pins were poisoned")
        .iter()
        .map(|(&id, record)| {
            let record = match record {
                Some(exact) => Arc::clone(exact),
                None => committed(live.expect("committed value belongs to a live owner"), id)
                    .expect("committed value remains in the immutable log"),
            };
            (id, record)
        })
        .collect()
}

fn select_code_node_base_record<'a>(
    records: impl Iterator<Item = &'a Arc<AggregateDef>>,
    pins: &mut BTreeMap<AggregateId, Arc<AggregateDef>>,
    require_finalized: bool,
) -> Option<Arc<AggregateDef>> {
    for backing_record in records {
        let selected = pins.get(&backing_record.id).unwrap_or(backing_record);
        if !selected.code_node_base
            || (require_finalized
                && selected.instance_state().is_some_and(|state| {
                    !matches!(state, crate::AggregateInstanceState::Finalized(_))
                }))
        {
            continue;
        }
        let winner = pins
            .entry(backing_record.id)
            .or_insert_with(|| Arc::clone(backing_record));
        return Some(Arc::clone(winner));
    }
    None
}

/// Construction operations for one existing semantic ID authority.
///
/// The live form never retains a store lock. The builder form is exclusive and
/// detached from live analysis. The backing cannot be supplied by callers.
pub struct SemanticConstruction<'a> {
    explicit_member_aggregate: Option<Arc<ExplicitMemberAccess>>,
    backing: SemanticConstructionBacking<'a>,
    owner: SemanticStoreOwnerId,
    types: ValueReadPins<TypeId, Type>,
    constants: ValueReadPins<ConstId, ConstantValue>,
    aggregates: Arc<Mutex<AggregateReadPins>>,
    nominal_aggregates: NominalAggregateRegistry,
}

struct ExplicitMemberAccess {
    aggregate: AggregateId,
    selection: Mutex<Option<ExplicitMemberSelection>>,
}

enum ExplicitMemberSelection {
    Namespace(SelectedMemberNamespace),
    Shape(SelectedMemberShape),
}

impl ExplicitMemberSelection {
    fn same_selection(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Namespace(left), Self::Namespace(right)) => left.same_selection(right),
            (Self::Shape(left), Self::Shape(right)) => left.same_selection(right),
            _ => false,
        }
    }
}

impl ExplicitMemberAccess {
    fn has_shape(&self) -> bool {
        matches!(
            &*self.selection.lock().expect("member access poisoned"),
            Some(ExplicitMemberSelection::Shape(_))
        )
    }

    fn allows_shape(&self, shape: &SelectedMemberShape) -> bool {
        matches!(&*self.selection.lock().expect("member access poisoned"),
            Some(ExplicitMemberSelection::Shape(selected)) if selected.same_selection(shape))
    }

    fn allows_namespace(&self, namespace: &SelectedMemberNamespace) -> bool {
        matches!(&*self.selection.lock().expect("member access poisoned"),
            Some(ExplicitMemberSelection::Namespace(selected)) if selected.same_selection(namespace))
    }
}

enum SemanticConstructionBacking<'a> {
    Live(SemanticStoreOwner),
    Builder(&'a mut SemanticStoresBuilder),
    Image {
        owner: SemanticStoreOwner,
        source: Arc<SemanticStoresImage>,
        helper_types: Arc<Mutex<HelperTypes>>,
        helper_constants: Arc<Mutex<HelperConstants>>,
        nominal_shells: Arc<Mutex<NominalShells>>,
        member_facets: Arc<Mutex<MemberFacets>>,
    },
}

/// Immutable source backing plus the exact canonical helper records admitted
/// while constructing from that source image.
#[derive(Clone, Debug)]
pub struct SemanticConstructionImage {
    owner: SemanticStoreOwnerId,
    source: Arc<SemanticStoresImage>,

    helper_types: HelperTypes,
    helper_constants: HelperConstants,
    nominal_shells: NominalShells,
    member_facets: Arc<MemberFacets>,
    aggregate_pins: AggregateReadPins,
}

/// Exclusive storage authority for one aggregate record.
///
/// This owns no language readiness or completion state. Its one detached
/// definition builder is intended to travel with the semantic aggregate draft
/// that owns body completion.
pub struct AggregateWriteDraft {
    owner: SemanticStoreOwner,
    id: AggregateId,
    claim: AggregateClaimId,
    // Unlike base, this root does not advance on Namespace or slot publication.
    claim_root: Arc<AggregateDef>,
    base: Arc<AggregateDef>,
    definition: Option<AggregateDef>,
    active: bool,
    checked_member_shape: Option<SelectedMemberShape>,
    issued_namespace: Option<PublishedSourceNamespace>,
    /// Source namespace editing and concrete construction have distinct
    /// authority even when both publish the same checked member facets.
    member_authority: AggregateMemberAuthority,
}

enum AggregateMemberAuthority {
    Source,
    Concrete(ConcreteMemberAuthority),
}

enum ConcreteMemberAuthority {
    Building(Box<crate::AggregateInstanceBuilder>),
    Prepared(aggregate_finalization::PreparedAggregateFinalization),
    /// Construction is move-owned by the synchronous finalizer transition.
    /// Unwinding still owes this draft's concrete-abandonment cleanup.
    Transferring,
}

/// A validated, immutable aggregate replacement awaiting one owner commit.
pub struct PreparedAggregatePublication {
    owner: SemanticStoreOwner,
    id: AggregateId,
    claim: AggregateClaimId,
    base: Arc<AggregateDef>,
    definition: Arc<AggregateDef>,
    inputs: SemanticInputReceipt,
    active: bool,
}

/// One or more aggregate replacements whose input records are authenticated
/// together before any definition slot is changed.
pub struct AggregateWriteBatch {
    owner: SemanticStoreOwner,
    publications: Vec<PreparedAggregatePublication>,
    plan: AggregatePublicationPlan,
}

/// A refused storage preflight with its original prepared input still owned.
pub struct AggregateWriteRefusal<T> {
    pub input: T,
    pub reason: AggregateWriteError,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AggregateWriteError {
    /// A writer attempted to edit an immutable completed aggregate.
    #[error("an internal invariant prevented updating a completed aggregate")]
    Internal {
        aggregate: AggregateId,
        writer: &'static std::panic::Location<'static>,
    },
    #[error("semantic store owner is busy")]
    OwnerBusy,
    #[error("semantic store owner is poisoned")]
    OwnerPoisoned,
    #[error("aggregate draft belongs to another store owner")]
    DifferentOwner,
    #[error("image-backed records cannot authorize live aggregate publication")]
    ImageBackedInput,
    #[error("semantic source coordinates belong to another materialized buffer")]
    SourceMaterializationMismatch,
    /// A private template source cannot declare a canonical compiler ABI type.
    #[error("a private template definition cannot enter the compiler ABI catalogue")]
    PrivateNominalInCompilerCatalogue(crate::SourceNominalIdentity),
    #[error("a selected type changed during the operation")]
    ChangedType(TypeId),
    #[error("a selected constant changed during the operation")]
    ChangedConstant(ConstId),
    #[error("the aggregate already has an active storage claim")]
    Busy(AggregateId),
    #[error("the selected aggregate is missing")]
    Missing(AggregateId),
    #[error("the aggregate was not read by this operation")]
    Unread(AggregateId),
    #[error("the selected aggregate changed")]
    Changed(AggregateId),
    #[error("the aggregate's source identity changed")]
    InvalidIdentity(AggregateId),
    #[error("the aggregate field records are invalid")]
    InvalidMemberRecords(crate::FieldMemberRecordError),
    #[error("the aggregate member product is invalid")]
    InvalidMemberProduct(crate::MemberProductError),
    #[error("the aggregate descriptor record is invalid")]
    DescriptorRecord(crate::DescriptorRecordError),
    #[error("aggregate publication batch is empty")]
    EmptyBatch,
    #[error("an aggregate occurs twice in the publication batch")]
    Duplicate(AggregateId),
    #[error("aggregate source index changed during preparation")]
    ChangedIndex,
    #[error("aggregate writes are unavailable in this semantic construction")]
    AggregateWritesUnavailable,
}

/// An immutable capture of one store owner's values and identity revision.
///
/// It contains no reference to the live mutable owner. The existing store
/// structures use shared immutable type and aggregate definitions internally;
/// the captured indexes and constant values are independent of subsequent
/// live mutations.
///
/// A captured image is an immutable read input of its issuing universe, so it
/// retains that owner's identity and admits that owner's nominal receipts.
/// `builder()` creates a writable owner in the same universe, preserving the
/// image's semantic identities while keeping the builder's receipts owner-bound.
#[derive(Clone)]
pub struct SemanticStoresImage {
    owner: SemanticStoreOwnerId,
    universe: SemanticUniverseId,
    revision: u64,
    stores: Arc<SemanticSourceStores>,
    construction: Option<Arc<SemanticConstructionImage>>,
    reflection_nominals: Arc<BTreeMap<AggregateId, Arc<AggregateDef>>>,
}

/// A writable, owner-distinct builder initialized from one immutable image.
///
/// It is not a live source owner and cannot be attached to source facts.
#[derive(Debug)]
pub struct SemanticStoresBuilder {
    owner: SemanticStoreOwnerId,
    universe: SemanticUniverseId,
    revision: u64,
    stores: SemanticSourceStores,
    source: Option<Arc<SemanticStoresImage>>,
}

fn snapshot_state(state: &StoreState, identity: SemanticStoreIdentity) -> SemanticStoresImage {
    jai_base::BuildCounters::add_current(jai_base::BuildCounter::StoreCaptures, 1);
    // All by-ID and reverse indexes share roots. Snapshotting copies no entries.
    SemanticStoresImage {
        owner: identity.owner,
        universe: identity.universe,
        revision: state.revision,
        stores: Arc::new(state.stores.clone()),
        construction: None,
        reflection_nominals: Arc::default(),
    }
}

impl SemanticStoreOwner {
    pub fn type_reference(&self, ty: TypeId) -> Option<SemanticTypeReference> {
        self.records().type_reference(ty)
    }

    /// Admit an unapplied source constructor with original unbound own binders
    /// and the exact selected enclosing context. No members/defaults/reflection
    /// are produced. The issued Type retains the canonical nominal association.
    pub fn select_constructor(
        &self,
        declaration: SemanticAggregateReference,
        source: crate::CapturedAggregateContext,
    ) -> Result<SemanticTypeReference, crate::AggregateInstanceError> {
        use crate::AggregateInstanceError as Error;
        if declaration.owner() != self.owner_id()
            || source.universe() != self.universe_id()
            || source.selected_inputs().owner_id() != self.owner_id()
        {
            return Err(Error::DifferentOwner);
        }
        let context =
            crate::AggregateConstructionContext::source(crate::Substitution::default(), source);
        let original = {
            let stores = self.read();
            stores.aggregates.original_constructor_context(
                declaration.aggregate_id(),
                &context,
                &stores.types,
                &stores.constants,
            )
        };
        let mut receipts = context.selected_inputs();
        if let Some(original) = &original {
            receipts.extend(original.selected_inputs());
        }
        self.validate_source_receipts(
            context
                .source_context()
                .expect("constructor source")
                .source_image()
                .stores_arc(),
            receipts,
        )
        .map_err(Error::Inputs)?;
        let ty = {
            let mut state = self.write();
            let stores = &mut state.0.stores;
            let definition = stores.aggregates.select_constructor(
                declaration.aggregate_id(),
                context
                    .source_context()
                    .expect("constructor source")
                    .clone(),
                &stores.types,
                &stores.constants,
            )?;
            stores.types.intern(Type::Aggregate {
                definition,
                arguments: Vec::new(),
            })
        };
        self.records()
            .type_reference(ty)
            .ok_or(Error::InvalidInstance)
    }

    /// Reserve against both the aggregate's own arguments and its exact enclosing
    /// source inputs. Original record receipts are admitted before reuse.
    pub fn reserve_instance_with_context(
        &self,
        template: AggregateId,
        arguments: &[crate::AggregateArgument],
        context: crate::AggregateConstructionContext,
    ) -> Option<crate::AggregateNominalRequest> {
        let context = self
            .read()
            .aggregates
            .application_context(template, context);
        if let Some(source) = context.source_context() {
            if source.universe() != self.universe_id()
                || source.selected_inputs().owner_id() != self.owner_id()
            {
                return None;
            }
            let original = {
                let stores = self.read();
                stores.aggregates.original_instance_context(
                    template,
                    &context,
                    &stores.types,
                    &stores.constants,
                )
            };
            let mut receipts = context.selected_inputs();
            if let Some(original) = &original {
                receipts.extend(original.selected_inputs());
            }
            self.validate_source_receipts(source.source_image().stores_arc(), receipts)
                .ok()?;
        }
        let mut state = self.write();
        let issuer = state.owner_id();
        let stores = &mut state.0.stores;
        stores.aggregates.reserve_instance_with_context(
            issuer,
            template,
            arguments,
            context,
            &stores.types,
            &stores.constants,
        )
    }

    /// Associate a concrete nominal with its first source producer.
    ///
    /// Later selections receive that same association, never permission to
    /// replace the producer. No semantic record or canonical type key changes.
    pub fn bind_nominal_producer(
        &self,
        receipt: &crate::NominalReceipt,
        producer: &crate::AggregateProducerIdentity,
    ) -> Option<crate::AggregateProducerIdentity> {
        if receipt.issuer() != self.owner_id() || producer.owner_id() != self.owner_id() {
            return None;
        }
        let mut state = self.write();
        state
            .aggregates
            .nominal_receipt(receipt.id(), receipt.key(), state.owner_id())?;
        state
            .0
            .stores
            .aggregates
            .bind_nominal_producer(receipt.id(), receipt.key(), producer)
    }

    pub fn nominal_receipt(
        &self,
        id: AggregateId,
        key: crate::AggregateInstanceKey,
    ) -> Option<crate::NominalReceipt> {
        let state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        state
            .stores
            .aggregates
            .nominal_receipt(id, key, self.owner_id())
    }

    /// Read the canonical nominal and its retained source-producer association.
    pub fn aggregate_nominal_receipt(&self, id: AggregateId) -> Option<crate::NominalReceipt> {
        let state = self.read();
        let key = match state.aggregates.get(id)?.instance_state()? {
            crate::AggregateInstanceState::Constructing(key)
            | crate::AggregateInstanceState::Finalized(key) => key,
            crate::AggregateInstanceState::Constructor(_)
            | crate::AggregateInstanceState::Failed(_) => return None,
        };
        state.aggregates.nominal_receipt(id, key, state.owner_id())
    }

    /// Follow an existing concrete producer even after nominal construction failed.
    pub fn aggregate_producer_selection(
        &self,
        id: AggregateId,
    ) -> Option<crate::AggregateProducerSelection> {
        self.read().aggregates.producer_selection(id)
    }

    pub fn new() -> Self {
        Self::with_initial_stores(
            SemanticUniverseId::fresh(),
            SemanticSourceStores::new(),
            false,
        )
    }

    /// Set up a fresh, independent owner for record fixtures, including tests
    /// that need different issuers retaining identical record allocations.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[doc(hidden)]
    pub fn from_fixture_stores(stores: SemanticSourceStores) -> Self {
        Self::with_initial_stores(SemanticUniverseId::fresh(), stores, true)
    }

    #[cfg(test)]
    fn with_universe(universe: SemanticUniverseId) -> Self {
        Self::with_initial_stores(universe, SemanticSourceStores::new(), false)
    }

    fn with_initial_stores(
        universe: SemanticUniverseId,
        stores: SemanticSourceStores,
        raw_fixture: bool,
    ) -> Self {
        let identity = SemanticStoreIdentity {
            owner: SemanticStoreOwnerId::fresh(),
            universe,
        };
        Self {
            state: Arc::new(SemanticStoreOwnerState {
                identity,
                source_issuances: Arc::new(jai_base::SourceIssuanceCounter::new(
                    identity.owner.0.get(),
                )),
                stores: SemanticStoreMutex::new(
                    identity.owner,
                    StoreState {
                        revision: jai_base::next_revision(),
                        stores,
                        aggregate_claims: BTreeMap::new(),
                        source_publications: BTreeMap::new(),
                    },
                    raw_fixture,
                ),
            }),
        }
    }

    /// The compilation-local allocator for live source-version identities.
    pub fn source_issuances(&self) -> Arc<jai_base::SourceIssuanceCounter> {
        Arc::clone(&self.state.source_issuances)
    }

    /// Acquire write access without waiting for another owner guard.
    #[cfg_attr(any(debug_assertions, test), track_caller)]
    pub fn try_write(&self) -> Result<SemanticStoresWrite<'_>, SemanticStoreWriteRefusal> {
        let identity = self.state.identity;
        let mut state = self.state.stores.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => SemanticStoreWriteRefusal::OwnerBusy,
            TryLockError::Poisoned(_) => SemanticStoreWriteRefusal::OwnerPoisoned,
        })?;
        state.revision = jai_base::next_revision();
        Ok(SemanticStoresWrite(state, identity))
    }

    /// Abort a constructing instance without waiting for a held store lease.
    /// A finalized or already failed instance is left unchanged.
    pub fn try_abort_aggregate_instance(
        &self,
        instance: AggregateId,
    ) -> Result<bool, SemanticStoreWriteRefusal> {
        let mut write = self.try_write()?;
        Ok(write.0.stores.aggregates.abort_instance(instance))
    }

    pub fn records(&self) -> SemanticRecords<'_> {
        jai_base::BuildCounters::add_current(
            jai_base::BuildCounter::RecordReadTrackerConstructions,
            1,
        );
        SemanticRecords {
            explicit_member_aggregate: None,
            backing: SemanticRecordsBacking::Live(self),
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(AggregateReadPins::default())),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
            observation: None,
            owner: self.owner_id(),
        }
    }

    pub fn construction(&self) -> SemanticConstruction<'static> {
        SemanticConstruction {
            explicit_member_aggregate: None,
            backing: SemanticConstructionBacking::Live(self.clone()),
            owner: self.owner_id(),
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(AggregateReadPins::default())),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn construction_for_image(
        &self,
        source: Arc<SemanticStoresImage>,
    ) -> Result<SemanticConstruction<'static>, SemanticInputError> {
        let facets = self.source_member_facets(&source)?;
        Ok(self.construction_with_selections(
            source,
            facets,
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
        ))
    }

    fn construction_with_selections(
        &self,
        source: Arc<SemanticStoresImage>,
        member_facets: MemberFacets,
        types: HelperTypes,
        constants: HelperConstants,
        shells: NominalShells,
        pins: AggregateReadPins,
    ) -> SemanticConstruction<'static> {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::ImageConstructions, 1);
        SemanticConstruction {
            explicit_member_aggregate: None,
            backing: SemanticConstructionBacking::Image {
                owner: self.clone(),
                source,
                helper_types: Arc::new(Mutex::new(types)),
                helper_constants: Arc::new(Mutex::new(constants)),
                nominal_shells: Arc::new(Mutex::new(shells)),
                member_facets: Arc::new(Mutex::new(member_facets)),
            },
            owner: self.owner_id(),
            types: Arc::new(Mutex::new(BTreeMap::new())),
            constants: Arc::new(Mutex::new(BTreeMap::new())),
            aggregates: Arc::new(Mutex::new(pins)),
            nominal_aggregates: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn source_member_facets(
        &self,
        source: &SemanticStoresImage,
    ) -> Result<MemberFacets, SemanticInputError> {
        if !self.matches_image(source) {
            return Err(SemanticInputError::DifferentOwner);
        }
        let mut shared = source
            .aggregates()
            .source_facets
            .lock()
            .map_err(|_| SemanticInputError::Poisoned)?;
        let member_facets = match shared.as_ref() {
            Some((owner, facets)) if *owner == self.owner_id() => facets.clone(),
            _ => {
                jai_base::BuildCounters::add_current(jai_base::BuildCounter::SourceFacetBuilds, 1);
                let mut facets = source_members::MemberFacets::from_source_contents(
                    self.owner_id(),
                    source.aggregates().source_contents().cloned(),
                )?;
                for proof in source.aggregates().installed_compositions() {
                    facets.insert_completed_composition(proof.clone());
                }
                *shared = Some((self.owner_id(), facets.clone()));
                facets
            },
        };
        Ok(member_facets)
    }

    pub fn type_interner(&self) -> CanonicalTypeInterner {
        CanonicalTypeInterner {
            state: Arc::clone(&self.state),
        }
    }

    pub fn intern_type(&self, ty: impl Into<crate::TypeInternInput>) -> TypeId {
        intern_canonical_type(&self.state, ty)
    }

    pub fn intern_constant(&self, value: ConstantValue) -> ConstId {
        let mut state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let length = state.stores.constants.record_cut();
        let id = state.stores.constants.intern(value);
        if state.stores.constants.record_cut() != length {
            state.revision = jai_base::next_revision();
        }
        id
    }

    pub fn declare_aggregate(&self, key: AggregateKey) -> AggregateId {
        let mut state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let length = state.stores.aggregates.len();
        let id = state.stores.aggregates.declare(key);
        if state.stores.aggregates.len() != length {
            state.revision = jai_base::next_revision();
        }
        id
    }

    pub fn allocate_aggregate(&self, key: AggregateKey) -> AggregateId {
        let mut state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let id = state.stores.aggregates.allocate(key);
        state.revision = jai_base::next_revision();
        id
    }

    pub fn authenticates(&self, receipt: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        let state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        authenticate_receipt(&state, self.owner_id(), receipt)
    }

    /// Reserve a canonical aggregate identity and claim its storage slot.
    ///
    /// The returned draft contains only the storage claim and one detached
    /// definition builder; it carries no semantic completion state.
    pub fn reserve_aggregate(
        &self,
        key: AggregateKey,
    ) -> Result<AggregateWriteDraft, AggregateWriteError> {
        let (id, claim, base) = {
            let mut state = self
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned");
            let id = state.stores.aggregates.allocate(key);
            let base = state
                .stores
                .aggregates
                .get(id)
                .cloned()
                .ok_or(AggregateWriteError::Missing(id))?;
            let claim = AggregateClaimId::fresh();
            state.aggregate_claims.insert(id, Some(claim));
            state.revision = jai_base::next_revision();
            (id, claim, base)
        };
        Ok(AggregateWriteDraft {
            owner: self.clone(),
            id,
            claim,
            definition: Some((*base).clone()),
            claim_root: Arc::clone(&base),
            base,
            active: true,
            checked_member_shape: None,
            issued_namespace: None,
            member_authority: AggregateMemberAuthority::Source,
        })
    }

    /// Claim the exact current version of a previously read aggregate record.
    ///
    /// An existing claim is returned as `Busy(id)`: callers can attach that
    /// canonical dependency to the readiness mechanism that owns the request.
    pub fn edit_aggregate(
        &self,
        id: AggregateId,
        inputs: &SemanticInputReceipt,
    ) -> Result<AggregateWriteDraft, AggregateWriteError> {
        let (claim, base) = {
            let mut state = self
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned");
            authenticate_receipt(&state, self.owner_id(), inputs).map_err(map_input_error)?;
            let expected = inputs
                .aggregates
                .iter()
                .find_map(|(read_id, record)| (*read_id == id).then_some(record))
                .ok_or(AggregateWriteError::Unread(id))?;
            if state.aggregate_claims.get(&id).is_some_and(Option::is_some) {
                return Err(AggregateWriteError::Busy(id));
            }
            let base = state
                .stores
                .aggregates
                .get(id)
                .cloned()
                .ok_or(AggregateWriteError::Missing(id))?;
            if !Arc::ptr_eq(&base, expected) {
                return Err(AggregateWriteError::Changed(id));
            }
            let claim = AggregateClaimId::fresh();
            state.aggregate_claims.insert(id, Some(claim));
            (claim, base)
        };
        Ok(AggregateWriteDraft {
            owner: self.clone(),
            id,
            claim,
            definition: Some((*base).clone()),
            claim_root: Arc::clone(&base),
            base,
            active: true,
            checked_member_shape: None,
            issued_namespace: None,
            member_authority: AggregateMemberAuthority::Source,
        })
    }

    /// Aggregate local type-interner counts at the current build phase.
    pub fn flush_build_counter_metrics(&self) {
        let counters = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned")
            .stores
            .types
            .take_detailed_counters();
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::InternHits, counters.hits);
        jai_base::BuildCounters::add_current(
            jai_base::BuildCounter::InternKeyWidthBytes,
            counters.key_width_bytes,
        );
    }
}

fn authenticate_selected_records(
    state: &StoreState,
    owner: SemanticStoreOwnerId,
    receipt: &SemanticInputReceipt,
) -> Result<(), SemanticInputError> {
    if owner != receipt.owner {
        return Err(SemanticInputError::DifferentOwner);
    }
    for (id, expected) in &receipt.types {
        let Some(actual) = state.stores.types.get_shared(*id) else {
            return Err(SemanticInputError::MissingType(*id));
        };
        if !Arc::ptr_eq(&actual, expected) {
            return Err(SemanticInputError::ChangedType(*id));
        }
    }
    for (id, expected) in &receipt.constants {
        let Some(actual) = state.stores.constants.get_shared(*id) else {
            return Err(SemanticInputError::MissingConstant(*id));
        };
        if !Arc::ptr_eq(&actual, expected) {
            return Err(SemanticInputError::ChangedConstant(*id));
        }
    }
    for (id, expected) in &receipt.aggregates {
        let Some(actual) = state.stores.aggregates.get(*id) else {
            return Err(SemanticInputError::MissingAggregate(*id));
        };
        let selected_provisional = matches!(
            receipt
                .source_members
                .get(&SourceReadKey::ProvisionalContent(*id)),
            Some(SourceRead::ProvisionalContent(content))
                if Arc::ptr_eq(content.definition(), expected)
        );
        if !Arc::ptr_eq(actual, expected) && !selected_provisional {
            return Err(SemanticInputError::ChangedAggregate(*id));
        }
    }
    for (id, expected_key, expected_source) in &receipt.nominal_aggregates {
        let Some(actual) = state.stores.aggregates.get(*id) else {
            return Err(SemanticInputError::MissingAggregate(*id));
        };
        if actual.key != *expected_key || actual.source != *expected_source {
            return Err(SemanticInputError::ChangedAggregateIdentity(*id));
        }
    }
    for read in receipt.source_members.values() {
        read.authenticate_live(state, owner)?;
    }
    Ok(())
}

impl PreparedAggregatePublication {
    pub fn id(&self) -> AggregateId {
        self.id
    }
}

impl AggregateWriteBatch {
    pub fn new(
        publications: Vec<PreparedAggregatePublication>,
    ) -> Result<Self, AggregateWriteError> {
        let Some(first) = publications.first() else {
            return Err(AggregateWriteError::EmptyBatch);
        };
        let owner = first.owner.clone();
        Self::prepare_for_owner(owner, publications)
    }

    #[expect(
        clippy::result_large_err,
        reason = "A refusal returns the exact unpublished batch so its owner can correct and retry it without allocating."
    )]
    pub fn publish(self) -> Result<Vec<AggregateId>, AggregateWriteRefusal<AggregateWriteBatch>> {
        let owner = self.owner.clone();
        let preflight = owner.write().preflight_aggregates(self)?;
        let (write, retired, ids) = preflight.install();
        drop(write);
        drop(retired);
        Ok(ids)
    }
}

impl SemanticStoreOwner {
    fn release_aggregate_claim(
        &self,
        id: AggregateId,
        claim: AggregateClaimId,
        abandoned_construction: bool,
    ) {
        let mut state = self
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        if let Some(current) = state.aggregate_claims.get_mut(&id)
            && *current == Some(claim)
        {
            *current = None;
            if abandoned_construction {
                state.stores.aggregates.abort_instance(id);
                state.revision = jai_base::next_revision();
            }
        }
    }
}

impl SemanticStoresRead<'_> {}

impl SemanticStoresWrite<'_> {}

impl SemanticStoresImage {}

impl SemanticStoresBuilder {}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AggregateRecordRead {
    General,
    BodyLayout,
    Finalized,
}

impl SemanticRecords<'_> {
    pub fn authenticates(&self, receipt: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        if receipt.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.authenticates(receipt),
            SemanticRecordsBacking::Stores(stores) => {
                if receipt.image_revision.is_some() {
                    return Err(SemanticInputError::ImageBackedReceipt);
                }
                for (id, expected) in &receipt.types {
                    let actual = stores
                        .types
                        .get_shared(*id)
                        .ok_or(SemanticInputError::MissingType(*id))?;
                    if !Arc::ptr_eq(&actual, expected) {
                        return Err(SemanticInputError::ChangedType(*id));
                    }
                }
                for (id, expected) in &receipt.constants {
                    let actual = stores
                        .constants
                        .get_shared(*id)
                        .ok_or(SemanticInputError::MissingConstant(*id))?;
                    if !Arc::ptr_eq(&actual, expected) {
                        return Err(SemanticInputError::ChangedConstant(*id));
                    }
                }
                for (id, expected) in &receipt.aggregates {
                    let actual = stores
                        .aggregates
                        .get(*id)
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if !Arc::ptr_eq(actual, expected) {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                }
                for (id, key, source) in &receipt.nominal_aggregates {
                    let actual = stores
                        .aggregates
                        .get(*id)
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if &actual.key != key || actual.source != *source {
                        return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                    }
                }
                if let Some(read) = receipt.source_members.values().next() {
                    return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
                }
                Ok(())
            },
            SemanticRecordsBacking::Image(image) => {
                if !receipt.source_members.is_empty() {
                    return Err(SemanticInputError::NotImageConstruction);
                }
                image.authenticates_aggregate_inputs(receipt)
            },
            SemanticRecordsBacking::ConstructionImage {
                source,
                nominal_shells,
                member_facets,
                ..
            } => {
                if receipt.image_revision != Some(source.revision()) {
                    return Err(SemanticInputError::DifferentImage);
                }
                for (id, expected) in &receipt.types {
                    let actual = self
                        .type_record(*id)
                        .ok_or(SemanticInputError::MissingType(*id))?;
                    if !Arc::ptr_eq(&actual, expected) {
                        return Err(SemanticInputError::ChangedType(*id));
                    }
                }
                for (id, expected) in &receipt.constants {
                    let actual = self
                        .constant_record(*id)
                        .ok_or(SemanticInputError::MissingConstant(*id))?;
                    if !Arc::ptr_eq(&actual, expected) {
                        return Err(SemanticInputError::ChangedConstant(*id));
                    }
                }
                for (id, expected) in &receipt.aggregates {
                    let actual = self
                        .aggregate_record(*id)
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if !Arc::ptr_eq(&actual, expected) {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                }
                for (id, key, expected_source) in &receipt.nominal_aggregates {
                    let actual = self
                        .aggregate_record(*id)
                        .or_else(|| {
                            nominal_shells
                                .lock()
                                .expect("construction nominal facets were poisoned")
                                .get(id)
                                .cloned()
                        })
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if &actual.key != key || actual.source != *expected_source {
                        return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                    }
                }
                for read in receipt.source_members.values() {
                    read.authenticate_image(
                        source,
                        &member_facets
                            .lock()
                            .expect("construction member facets were poisoned"),
                    )?;
                }
                Ok(())
            },
        }
    }

    pub fn type_reference(&self, ty: TypeId) -> Option<SemanticTypeReference> {
        let record = self.type_record(ty)?;
        let denotation = SemanticTypeDenotation::from_record(self.owner, &record);
        if let SemanticTypeDenotation::Aggregate(reference) = denotation {
            self.aggregate_identity(reference.aggregate_id())?;
        }
        Some(SemanticTypeReference {
            owner: self.owner,
            ty,
            denotation,
        })
    }

    /// Issue nominal aggregate meaning from this exact record selection.
    ///
    /// Authentication captures the existing nominal receipt without selecting
    /// members or reconstructing a type's presentation arguments.
    pub fn aggregate_reference(
        &self,
        aggregate: AggregateId,
    ) -> Option<SemanticAggregateReference> {
        self.aggregate_identity(aggregate)?;
        Some(SemanticAggregateReference {
            owner: self.owner,
            aggregate,
        })
    }

    pub fn resolve_type_reference(&self, reference: SemanticTypeReference) -> Option<TypeId> {
        if reference.owner != self.owner {
            return None;
        }
        self.type_record(reference.ty)?;
        Some(reference.ty)
    }

    /// Resolve issued nominal meaning without selecting member/default content.
    /// The shared record retains its constructor/context and unbound declarations.
    pub fn resolve_aggregate_reference(
        &self,
        reference: SemanticAggregateReference,
    ) -> Option<Arc<AggregateDef>> {
        if reference.owner() != self.owner {
            return None;
        }
        self.aggregate_identity(reference.aggregate_id())?;
        self.nominal_aggregate_record(reference.aggregate_id())
    }

    /// Fork this task's read handle while retaining its exact selected-record
    /// receipt. Nested checking belongs to the same candidate read set.
    pub fn fork(&self) -> Self {
        self.clone()
    }

    /// Inspect prospective physical reads without pinning new aggregate
    /// allocations in this scope. The copy still sees every existing pin.
    /// Its successful observations must be retained by the caller before use.
    pub fn fork_aggregate_probe(&self) -> Result<Self, SemanticInputError> {
        let mut probe = self.fork();
        let pins = source_members::try_borrow_records(&self.aggregates)?.clone();
        probe.aggregates = Arc::new(Mutex::new(pins));
        probe.observation = None;
        Ok(probe)
    }

    /// Probe the same backing and retained aggregate selections without extending
    /// the caller's read set. A semantic consumer must separately admit any
    /// inputs it uses; presentation can discard the probe entirely.
    pub fn fork_unobserved_probe(&self) -> Result<Self, SemanticInputError> {
        let mut probe = self.fork_aggregate_probe()?;
        probe.types = Arc::default();
        probe.constants = Arc::default();
        let nominals = source_members::try_borrow_records(&self.nominal_aggregates)?.clone();
        probe.nominal_aggregates = Arc::new(Mutex::new(nominals));
        Ok(probe)
    }

    /// Start an empty observation for this exact validating reader.
    pub fn begin_observation(&self) -> SemanticReadObservation {
        SemanticReadObservation {
            authority: Arc::downgrade(&self.aggregates),
            records: Arc::default(),
        }
    }

    /// Attach the operation's observation without replacing its read authority.
    /// Forks of the returned handle continue recording into the same scope.
    pub fn observing(
        &self,
        observation: &SemanticReadObservation,
    ) -> Result<Self, SemanticInputError> {
        if !observation
            .authority
            .ptr_eq(&Arc::downgrade(&self.aggregates))
        {
            return Err(SemanticInputError::DifferentImage);
        }
        let mut reader = self.fork();
        reader.observation = Some(observation.clone());
        Ok(reader)
    }

    fn receipt_image_revision(&self) -> Option<u64> {
        match &self.backing {
            SemanticRecordsBacking::Image(image) => Some(image.revision()),
            SemanticRecordsBacking::ConstructionImage { source, .. } => Some(source.revision()),
            SemanticRecordsBacking::Live(_) | SemanticRecordsBacking::Stores(_) => None,
        }
    }

    /// Snapshot this handle's direct observed records, not its validation pins.
    pub fn observed_input_receipt(&self) -> Option<SemanticInputReceipt> {
        let observed = self
            .observation
            .as_ref()?
            .records
            .lock()
            .expect("semantic observation poisoned");
        let (source_members, aggregates) = observed.aggregates.receipt_records();
        Some(SemanticInputReceipt {
            owner: self.owner,
            image_revision: self.receipt_image_revision(),
            types: observed
                .types
                .iter()
                .map(|(id, value)| (*id, Arc::clone(value)))
                .collect(),
            constants: observed
                .constants
                .iter()
                .map(|(id, value)| (*id, Arc::clone(value)))
                .collect(),
            aggregates,
            source_members,
            nominal_aggregates: observed
                .nominals
                .iter()
                .map(|(id, (key, origin))| (*id, key.clone(), *origin))
                .collect(),
        })
    }

    fn observe_aggregate(&self, record: &Arc<AggregateDef>) {
        if let Some(observer) = &self.observation {
            observer.record(|observed| {
                observed.aggregates.insert(record.id, Arc::clone(record));
            });
        }
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    fn live_value_backing(&self) -> Option<&live_values::LiveValueRecords> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => Some(&owner.state.stores.values),
            _ => None,
        }
    }

    pub fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        let record = pin_value_record(
            &self.types,
            id,
            self.live_value_backing(),
            live_values::LiveValueRecords::type_record,
            || self.available_type_record(id),
        )?;
        self.observe_type(id, &record);
        Some(record)
    }

    fn available_type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.current_type(id),
            SemanticRecordsBacking::Stores(stores) => stores.types.get_shared(id),
            SemanticRecordsBacking::Image(image) => image.types().get_shared(id),
            SemanticRecordsBacking::ConstructionImage {
                source,
                helper_types,
                ..
            } => source.types().get_shared(id).or_else(|| {
                helper_types
                    .lock()
                    .expect("construction helper types were poisoned")
                    .get(&id)
                    .cloned()
            }),
        }
    }

    fn observe_type(&self, id: TypeId, record: &Arc<Type>) {
        if let Some(observer) = &self.observation {
            observer.record(|observed| {
                observed.types.insert(id, Arc::clone(record));
            });
        }
    }

    pub fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        let record = pin_value_record(
            &self.constants,
            id,
            self.live_value_backing(),
            live_values::LiveValueRecords::constant_record,
            || self.available_constant_record(id),
        )?;
        self.observe_constant(id, &record);
        Some(record)
    }

    fn available_constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.current_constant(id),
            SemanticRecordsBacking::Stores(stores) => stores.constants.get_shared(id),
            SemanticRecordsBacking::Image(image) => image.constants().get_shared(id),
            SemanticRecordsBacking::ConstructionImage {
                source,
                helper_constants,
                ..
            } => source.constants().get_shared(id).or_else(|| {
                helper_constants
                    .lock()
                    .expect("construction helper constants were poisoned")
                    .get(&id)
                    .cloned()
            }),
        }
    }

    fn observe_constant(&self, id: ConstId, record: &Arc<ConstantValue>) {
        if let Some(observer) = &self.observation {
            observer.record(|observed| {
                observed.constants.insert(id, Arc::clone(record));
            });
        }
    }

    /// Read only nominal identity, without pinning member, layout or value
    /// contents. A pointer type depends on this facet alone.
    pub fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)> {
        if let Some(identity) = self
            .nominal_aggregates
            .lock()
            .expect("semantic nominal record pins were poisoned")
            .get(&id)
        {
            return Some(self.observe_nominal(id, identity.clone()));
        }
        if let Some(record) = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .get(&id)
        {
            return Some(self.observe_nominal(id, (record.key.clone(), record.source)));
        }
        let candidate = self
            .nominal_aggregate_record(id)
            .map(|record| (record.key.clone(), record.source))?;
        let mut pins = self
            .nominal_aggregates
            .lock()
            .expect("semantic nominal record pins were poisoned");
        Some(self.observe_nominal(id, pins.entry(id).or_insert(candidate).clone()))
    }

    /// Classify Code nodes by the admitted compiler ABI identity, without
    /// demanding or retaining any member, layout, or default publication.
    /// The schema derives these tags from the same identity at source binding.
    pub fn code_node_schema(&self, id: AggregateId) -> (bool, Option<jai_codetree::CodeNodeKind>) {
        let Some((_, Some(source))) = self.aggregate_identity(id) else {
            return (false, None);
        };
        let (base, kind) = source.identity.code_node_traits();
        (base, kind.and_then(|kind| kind.into_code_node_kind()))
    }

    fn observe_nominal(
        &self,
        id: AggregateId,
        identity: (crate::AggregateKey, Option<crate::AggregateSourceId>),
    ) -> (crate::AggregateKey, Option<crate::AggregateSourceId>) {
        if let Some(observer) = &self.observation {
            observer.record(|observed| {
                observed.nominals.insert(id, identity.clone());
            });
        }
        identity
    }

    /// Inspect the selected nominal type shape without capturing member content.
    /// Generic parameters and instance identity belong to the admitted nominal
    /// record; reading them must not create a recursive source-content input.
    pub(crate) fn aggregate_has_resolved_type_identity(&self, id: AggregateId) -> bool {
        self.aggregate_identity(id).is_some()
            && self
                .nominal_aggregate_record(id)
                .is_some_and(|record| record.has_resolved_type_identity())
    }

    /// Whether this sealed source image explicitly kept only the nominal
    /// identity. An unavailable record in a live or checking scope is not
    /// evidence of such a selection.
    pub fn retains_nominal_only(&self, id: AggregateId) -> bool {
        matches!(&self.backing, SemanticRecordsBacking::Image(image)
            if image.reflection_nominals.contains_key(&id) && image.aggregates().get(id).is_none())
    }

    /// Authored and internal application arity without pinning members.
    pub fn nominal_aggregate_arity(&self, id: AggregateId) -> Option<crate::AggregateArity> {
        let (key, source) = self.aggregate_identity(id)?;
        let record = self.nominal_aggregate_record(id)?;
        (record.key == key && record.source == source).then(|| record.arity())
    }

    /// Test whether the admitted nominal carries generic parameters, without
    /// pinning the member content that their resolution may still produce.
    pub fn aggregate_has_parameters(&self, id: AggregateId) -> bool {
        self.aggregate_identity(id).is_some()
            && self
                .nominal_aggregate_record(id)
                .is_some_and(|record| !record.parameters.is_empty())
    }

    fn nominal_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.current_aggregate(id),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.get(id).cloned(),
            SemanticRecordsBacking::Image(image) => image
                .aggregates()
                .get(id)
                .or_else(|| image.reflection_nominals.get(&id))
                .cloned(),
            SemanticRecordsBacking::ConstructionImage {
                source,
                nominal_shells,
                member_facets,
                ..
            } => source
                .aggregates()
                .get(id)
                .cloned()
                .or_else(|| source.reflection_nominals.get(&id).cloned())
                .or_else(|| {
                    nominal_shells
                        .lock()
                        .expect("construction nominal facets were poisoned")
                        .get(&id)
                        .cloned()
                })
                .or_else(|| {
                    member_facets
                        .lock()
                        .expect("construction member facets were poisoned")
                        .aggregate_record(id)
                }),
        }
    }

    /// Scheduling state used to decide whether a content read is ready. This
    /// is advisory readiness, not an authenticated semantic-content receipt.
    pub fn aggregate_instance_state(
        &self,
        id: AggregateId,
    ) -> Option<crate::AggregateInstanceState> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .state(id),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.state(id),
            SemanticRecordsBacking::Image(image) => image.aggregates().state(id),
            SemanticRecordsBacking::ConstructionImage {
                source,
                nominal_shells,
                member_facets,
                ..
            } => member_facets
                .lock()
                .expect("construction member facets were poisoned")
                .get(&id)
                .and_then(|facet| facet.definition.instance_state())
                .or_else(|| source.aggregates().state(id))
                .or_else(|| {
                    nominal_shells
                        .lock()
                        .expect("construction nominal facets were poisoned")
                        .get(&id)
                        .and_then(|shell| shell.instance_state())
                }),
        }
    }

    pub fn aggregate_shell_matches(&self, id: AggregateId, expected: &Arc<AggregateDef>) -> bool {
        let candidate = match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.current_aggregate(id),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.get(id).cloned(),
            SemanticRecordsBacking::Image(image) => image.aggregates().get(id).cloned(),
            SemanticRecordsBacking::ConstructionImage {
                source,
                nominal_shells,
                ..
            } => source.aggregates().get(id).cloned().or_else(|| {
                nominal_shells
                    .lock()
                    .expect("construction nominal facets were poisoned")
                    .get(&id)
                    .cloned()
            }),
        };
        let Some(candidate) = candidate else {
            return false;
        };
        Arc::ptr_eq(&candidate, expected)
    }

    fn explicit_member_access(&self, id: AggregateId) -> Option<&ExplicitMemberAccess> {
        self.explicit_member_aggregate
            .as_deref()
            .filter(|access| access.aggregate == id)
    }

    /// Layout may consume an admitted, physically complete Shape before the
    /// concrete instance's defaults and other Content have finalized.
    pub(crate) fn aggregate_layout_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        let shape_selected = match &self.backing {
            SemanticRecordsBacking::ConstructionImage { member_facets, .. } => {
                let explicit = self.explicit_member_access(id);
                source_members::try_borrow_records(member_facets)
                    .ok()?
                    .selected_shape(id)
                    .is_some_and(|shape| explicit.is_none_or(|access| access.allows_shape(shape)))
            },
            _ => false,
        };
        if shape_selected {
            self.aggregate_record(id)
        } else {
            self.finalized_aggregate_record(id)
        }
    }

    pub fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.read_aggregate_record(id, AggregateRecordRead::General)
    }

    /// Read an admitted Shape or complete record for physical Body layout.
    /// A rejected nominal fallback must not become this reader's whole pin.
    pub fn body_layout_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.read_aggregate_record(id, AggregateRecordRead::BodyLayout)
    }

    fn read_aggregate_record(
        &self,
        id: AggregateId,
        read: AggregateRecordRead,
    ) -> Option<Arc<AggregateDef>> {
        let require_body_layout = read == AggregateRecordRead::BodyLayout;
        let closed_image_fallback = read == AggregateRecordRead::Finalized
            && matches!(
                &self.backing,
                SemanticRecordsBacking::ConstructionImage { .. }
            );
        let accepts_record = |record: &AggregateDef| {
            // In a construction, an incomplete image/supporting shell is
            // not a finalized read. Refuse before creating its physical pin.
            // The independently admitted Shape branch above the fallback
            // retains its exact checking or layout evidence.
            !(require_body_layout || closed_image_fallback)
                || (record.source.is_none() || record.source_complete)
                    && record.instance_state().is_none_or(|state| {
                        matches!(state, crate::AggregateInstanceState::Finalized(_))
                    })
        };
        if let SemanticRecordsBacking::ConstructionImage { member_facets, .. } = &self.backing {
            let explicit = self.explicit_member_access(id);
            let completed = {
                let facets = source_members::try_borrow_records(member_facets).ok()?;
                if explicit.is_some() {
                    None
                } else {
                    facets.completed_composition(id).cloned()
                }
            };
            if let Some(completed) = completed {
                let candidate = completed.definition();
                let pinned = pin_aggregate_record(&self.aggregates, id, Arc::clone(candidate));
                return Arc::ptr_eq(&pinned, candidate).then(|| {
                    self.observe_aggregate(&pinned);
                    pinned
                });
            }
            let shape = {
                let facets = source_members::try_borrow_records(member_facets).ok()?;
                facets
                    .selected_shape(id)
                    .filter(|shape| explicit.is_none_or(|access| access.allows_shape(shape)))
                    .cloned()
            };
            if let Some(shape) = shape {
                // A shared shape facet can outlive a reader's transition to
                // its completed body. A repeated read in that scope must
                // keep the exact selected publication, not reselect Shape.
                if let Ok(Some(content)) = self.selected_content_for_member_shape(&shape) {
                    return Some(content);
                }
                return self.record_selected_member_shape(shape).ok();
            }
            let namespace = {
                let facets = source_members::try_borrow_records(member_facets).ok()?;
                facets
                    .selected_namespace(id)
                    .filter(|namespace| {
                        explicit.is_none_or(|access| access.allows_namespace(namespace))
                    })
                    .cloned()
                    .zip(facets.selected_namespace_view(id).cloned())
                    .map(|(input, definition)| {
                        (
                            input,
                            definition,
                            facets.namespace_types(id).cloned().collect::<Vec<_>>(),
                        )
                    })
            };
            if let Some((namespace, definition, types)) = namespace {
                if explicit.is_none()
                    && let Some(content) = self.selected_content_for_namespace(&namespace)
                {
                    return Some(content);
                }
                if require_body_layout {
                    return None;
                }
                return self
                    .record_selected_namespace_view(namespace, definition, types)
                    .ok();
            }
            // The source backing and successor roots remain available for
            // nominal identity, but neither selects this member view.
            if explicit.is_some() {
                return None;
            }
            let publication = {
                let facets = source_members::try_borrow_records(member_facets).ok()?;
                facets.source_content(id).cloned()
            };
            if let Some(publication) = publication {
                self.record_published_source_content(publication.clone())
                    .ok()?;
                return Some(Arc::clone(publication.definition()));
            }
        }
        let provisional = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .source
            .get(&SourceReadKey::ProvisionalContent(id))
            .and_then(|read| match read {
                SourceRead::ProvisionalContent(content) => Some(Arc::clone(content.definition())),
                _ => None,
            });
        let pinned = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .get(&id)
            .cloned();
        if let Some(record) = pinned {
            if !accepts_record(&record) {
                return None;
            }
            if let SemanticRecordsBacking::ConstructionImage { source, .. } = &self.backing {
                self.record_image_aggregate(source, Arc::clone(&record))
                    .ok()?;
            }
            self.observe_aggregate(&record);
            return Some(record);
        }
        let record = match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner.current_aggregate(id),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.get(id).cloned(),
            SemanticRecordsBacking::Image(image) => image.aggregates().get(id).cloned(),
            SemanticRecordsBacking::ConstructionImage {
                source,
                member_facets,
                ..
            } => {
                let image_aggregate = self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned")
                    .image_aggregate(id, source)
                    .cloned();
                let facets = member_facets
                    .lock()
                    .expect("construction member facets were poisoned");

                source_members::selected_image_aggregate_record(
                    id,
                    None,
                    provisional.as_ref(),
                    image_aggregate.as_ref(),
                    &facets,
                    source.aggregates(),
                )
                .cloned()
            },
        }?;
        if !accepts_record(&record) {
            return None;
        }
        if let SemanticRecordsBacking::ConstructionImage { source, .. } = &self.backing {
            self.record_image_aggregate(source, Arc::clone(&record))
                .ok()?;
        }
        let record = pin_aggregate_record(&self.aggregates, id, record);
        self.observe_aggregate(&record);
        Some(record)
    }

    /// Read nominal template identity without selecting member or default content.
    pub fn aggregate_template(&self, id: AggregateId) -> Option<AggregateId> {
        self.nominal_aggregate_record(id)
            .map(|definition| definition.template.unwrap_or(id))
    }

    /// A template parameter is a header fact, available before member Content.
    /// A caller consuming the parameter's type must observe that TypeId separately.
    pub fn aggregate_template_parameter(
        &self,
        id: AggregateId,
        name: &str,
    ) -> Option<(usize, crate::GenericParameter, bool)> {
        let template = self.aggregate_template(id)?;
        let (key, source) = self.aggregate_identity(template)?;
        let record = self.nominal_aggregate_record(template)?;
        if record.key != key || record.source != source {
            return None;
        }
        let index = record
            .authored_parameters()
            .iter()
            .position(|parameter| parameter.name == name)?;
        Some((
            index,
            record.parameters[index].clone(),
            record.variadic_parameter_index() == Some(index),
        ))
    }

    /// Select the first Code_Node base record in aggregate order, pinning only
    /// the record selected by this operation.
    pub fn code_node_base_record(&self) -> Option<Arc<AggregateDef>> {
        self.select_code_node_base_record(false)
    }

    /// Select the first finalized Code_Node base record in aggregate order.
    ///
    /// Source definitions have no instance state and are finalized for this
    /// lookup. Constructing and failed instance shells are skipped.
    pub fn finalized_code_node_base_record(&self) -> Option<Arc<AggregateDef>> {
        self.select_code_node_base_record(true)
    }

    fn select_code_node_base_record(&self, require_finalized: bool) -> Option<Arc<AggregateDef>> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => {
                // Keep the owner state before the shared pin map. Other live
                // readers release the pin map before acquiring owner state.
                let state = owner
                    .state
                    .stores
                    .lock()
                    .expect("semantic store owner was poisoned");
                let mut pins = self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned");
                select_code_node_base_record(
                    state.stores.aggregates.iter(),
                    &mut pins,
                    require_finalized,
                )
            },
            SemanticRecordsBacking::Stores(stores) => {
                let mut pins = self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned");
                select_code_node_base_record(stores.aggregates.iter(), &mut pins, require_finalized)
            },
            SemanticRecordsBacking::Image(image) => {
                let mut pins = self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned");
                select_code_node_base_record(
                    image.aggregates().iter(),
                    &mut pins,
                    require_finalized,
                )
            },
            SemanticRecordsBacking::ConstructionImage { source, .. } => {
                let mut pins = self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned");
                select_code_node_base_record(
                    source.aggregates().iter(),
                    &mut pins,
                    require_finalized,
                )
            },
        }
    }

    /// Read an admitted Shape or a finalized record. In construction scopes,
    /// absence of both leaves the incomplete source shell unobserved, so the
    /// caller can demand the owning Shape or Content.
    pub fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.read_aggregate_record(id, AggregateRecordRead::Finalized)
            .filter(|definition| {
                definition.instance_state().is_none_or(|state| {
                    matches!(state, crate::AggregateInstanceState::Finalized(_))
                })
            })
    }

    pub fn associated_type_member(&self, aggregate: AggregateId, name: &str) -> Option<TypeId> {
        let definition = self.finalized_aggregate_record(aggregate)?;
        let template = self
            .finalized_aggregate_record(self.aggregate_template(aggregate).unwrap_or(aggregate))?;
        match crate::aggregates::lookup_associated_declaration(
            &definition,
            &template,
            name,
            |type_id| self.type_record(type_id),
            |constant| self.constant_record(constant),
        ) {
            crate::AssociatedTypeMemberLookup::KnownType(type_id) => Some(type_id),
            crate::AssociatedTypeMemberLookup::Unresolved {
                generic: Some(_),
                cause:
                    crate::AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty }
                    | crate::AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: Some(ty) },
            } => Some(ty),
            crate::AssociatedTypeMemberLookup::Unresolved { .. }
            | crate::AssociatedTypeMemberLookup::NotType(_) => None,
        }
    }

    pub fn find_source_aggregate(&self, source: crate::AggregateSourceId) -> Option<AggregateId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .find_source(source),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.find_source(source),
            SemanticRecordsBacking::Image(image) => image.aggregates().find_source(source),
            SemanticRecordsBacking::ConstructionImage { source: image, .. } => {
                image.aggregates().find_source(source)
            },
        }
    }

    pub fn find_source_aggregate_revision(
        &self,
        source: crate::AggregateSourceId,
        body_fingerprint: [u8; 32],
    ) -> Option<AggregateId> {
        let (id, definition) = match &self.backing {
            SemanticRecordsBacking::Live(owner) => {
                let state = owner
                    .state
                    .stores
                    .lock()
                    .expect("semantic store owner was poisoned");
                let id = state.stores.aggregates.find_source(source)?;
                (id, state.stores.aggregates.get(id)?.clone())
            },
            SemanticRecordsBacking::Stores(stores) => {
                let id = stores.aggregates.find_source(source)?;
                (id, stores.aggregates.get(id)?.clone())
            },
            SemanticRecordsBacking::Image(image) => {
                let id = image.aggregates().find_source(source)?;
                (id, image.aggregates().get(id)?.clone())
            },
            SemanticRecordsBacking::ConstructionImage { source: image, .. } => {
                let id = image.aggregates().find_source(source)?;
                (id, image.aggregates().get(id)?.clone())
            },
        };
        let definition = pin_aggregate_record(&self.aggregates, id, definition);
        if !definition
            .source
            .is_some_and(|pinned_source| pinned_source.identity == source.identity)
            || definition.source_body_fingerprint != body_fingerprint
        {
            return None;
        }
        self.observe_aggregate(&definition);
        Some(id)
    }

    pub fn find_canonical_aggregate(
        &self,
        kind: crate::AggregateKind,
        qualified_name: &str,
    ) -> Option<AggregateId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .find_canonical(kind, qualified_name),
            SemanticRecordsBacking::Stores(stores) => {
                stores.aggregates.find_canonical(kind, qualified_name)
            },
            SemanticRecordsBacking::Image(image) => {
                image.aggregates().find_canonical(kind, qualified_name)
            },
            SemanticRecordsBacking::ConstructionImage {
                source,
                member_facets,
                ..
            } => source
                .aggregates()
                .find_canonical(kind, qualified_name)
                .or_else(|| lookup_abi_content(member_facets, kind, qualified_name)),
        }
    }

    pub fn find_named_aggregate(
        &self,
        kind: crate::AggregateKind,
        qualified_name: &str,
    ) -> Option<AggregateId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .find_named(kind, qualified_name),
            SemanticRecordsBacking::Stores(stores) => {
                stores.aggregates.find_named(kind, qualified_name)
            },
            SemanticRecordsBacking::Image(image) => {
                image.aggregates().find_named(kind, qualified_name)
            },
            SemanticRecordsBacking::ConstructionImage { source, .. } => {
                source.aggregates().find_named(kind, qualified_name)
            },
        }
    }

    pub fn find_aggregate_key(&self, key: &AggregateKey) -> Option<AggregateId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .find_key(key),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.find_key(key),
            SemanticRecordsBacking::Image(image) => image.aggregates().find_key(key),
            SemanticRecordsBacking::ConstructionImage { source, .. } => {
                source.aggregates().find_key(key)
            },
        }
    }

    pub fn find_type(&self, ty: &Type) -> Option<TypeId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .types
                .find(ty),
            SemanticRecordsBacking::Stores(stores) => stores.types.find(ty),
            SemanticRecordsBacking::Image(image) => image.types().find(ty),
            SemanticRecordsBacking::ConstructionImage {
                source,
                helper_types,
                ..
            } => source.types().find(ty).or_else(|| {
                helper_types
                    .lock()
                    .expect("construction helper types were poisoned")
                    .iter()
                    .find_map(|(id, record)| (record.as_ref() == ty).then_some(*id))
            }),
        }
    }

    pub fn find_constant(&self, value: &ConstantValue) -> Option<ConstId> {
        match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .constants
                .find(value),
            SemanticRecordsBacking::Stores(stores) => stores.constants.find(value),
            SemanticRecordsBacking::Image(image) => image.constants().find(value),
            SemanticRecordsBacking::ConstructionImage {
                source,
                helper_constants,
                ..
            } => source.constants().find(value).or_else(|| {
                helper_constants
                    .lock()
                    .expect("construction helper constants were poisoned")
                    .iter()
                    .find_map(|(id, record)| (record.as_ref() == value).then_some(*id))
            }),
        }
    }

    pub fn procedure_references(
        &self,
        roots: impl IntoIterator<Item = ConstId>,
    ) -> crate::ProcedureConstantReferences {
        crate::constants::procedure_references_from(roots, |id| self.constant_record(id))
    }

    pub fn aggregate_records(&self) -> Vec<Arc<AggregateDef>> {
        self.aggregate_records_except(None)
    }

    pub(crate) fn aggregate_records_except(
        &self,
        excluded: Option<AggregateId>,
    ) -> Vec<Arc<AggregateDef>> {
        let records: Vec<Arc<AggregateDef>> = match &self.backing {
            SemanticRecordsBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .iter()
                .cloned()
                .collect(),
            SemanticRecordsBacking::Stores(stores) => stores.aggregates.iter().cloned().collect(),
            SemanticRecordsBacking::Image(image) => image.aggregates().iter().cloned().collect(),
            SemanticRecordsBacking::ConstructionImage { source, .. } => {
                source.aggregates().iter().cloned().collect()
            },
        };
        let mut cached = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned");
        records
            .into_iter()
            .filter(|record| {
                Some(record.id) != excluded && self.explicit_member_access(record.id).is_none()
            })
            .map(|record| {
                Arc::clone(
                    cached
                        .entry(record.id)
                        .or_insert_with(|| Arc::clone(&record)),
                )
            })
            .collect()
    }

    pub fn input_receipt(&self) -> SemanticInputReceipt {
        let (source_members, aggregates) = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .receipt_records();
        SemanticInputReceipt {
            owner: self.owner,
            source_members,
            image_revision: self.receipt_image_revision(),
            types: pinned_value_records(
                &self.types,
                self.live_value_backing(),
                live_values::LiveValueRecords::type_record,
            ),
            constants: pinned_value_records(
                &self.constants,
                self.live_value_backing(),
                live_values::LiveValueRecords::constant_record,
            ),
            aggregates,
            nominal_aggregates: self
                .nominal_aggregates
                .lock()
                .expect("semantic nominal record pins were poisoned")
                .iter()
                .map(|(id, (key, source))| (*id, key.clone(), *source))
                .collect(),
        }
    }

    /// Inputs for laying out one source-body draft.
    ///
    /// A source-body producer may advance its own mutable aggregate
    /// while retaining every external semantic input used by that calculation.
    fn source_body_input_receipt(&self, draft: &AggregateWriteDraft) -> SemanticInputReceipt {
        self.input_receipt().without_source_body_content(draft.id)
    }
}

impl SemanticConstruction<'_> {
    pub fn admit_published_members(
        &self,
        publication: PublishedAggregateMembers,
    ) -> Result<(), SemanticInputError> {
        if publication.owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let SemanticConstructionBacking::Image {
            source,
            helper_types,
            helper_constants,
            member_facets,
            nominal_shells,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let id = publication.aggregate_id();
        if source
            .aggregates()
            .get(id)
            .filter(|record| {
                record.instance_state().is_none_or(|state| {
                    matches!(state, crate::AggregateInstanceState::Finalized(_))
                })
            })
            .is_some_and(|record| !Arc::ptr_eq(record, &publication.definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let mut facets = member_facets
            .lock()
            .expect("construction member facets were poisoned");
        if facets
            .get(&id)
            .is_some_and(|previous| !Arc::ptr_eq(&previous.definition, &publication.definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        if self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .get(&id)
            .is_some_and(|previous| !Arc::ptr_eq(previous, &publication.definition))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let mut types = helper_types
            .lock()
            .expect("construction helper types were poisoned");
        let mut constants = helper_constants
            .lock()
            .expect("construction helper constants were poisoned");
        let mut nominal = self
            .nominal_aggregates
            .lock()
            .expect("semantic nominal record pins were poisoned");
        for (id, record) in &publication.inputs.types {
            if source
                .types()
                .get_shared(*id)
                .or_else(|| types.get(id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
            {
                return Err(SemanticInputError::ChangedType(*id));
            }
        }
        for (id, record) in &publication.inputs.constants {
            if source
                .constants()
                .get_shared(*id)
                .or_else(|| constants.get(id).cloned())
                .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
            {
                return Err(SemanticInputError::ChangedConstant(*id));
            }
        }
        for (id, identity) in &publication.inputs.nominal {
            if nominal
                .get(id)
                .is_some_and(|previous| *previous != identity.identity())
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        let mut shells = nominal_shells
            .lock()
            .expect("construction nominal facets were poisoned");
        for (id, input) in &publication.inputs.nominal {
            if source
                .aggregates()
                .get(*id)
                .or_else(|| shells.get(id))
                .is_some_and(|record| !input.matches_record(record))
            {
                return Err(SemanticInputError::ChangedAggregateIdentity(*id));
            }
        }
        for (id, record) in &publication.inputs.aggregates {
            if source
                .aggregates()
                .get(*id)
                .filter(|record| {
                    record.instance_state().is_none_or(|state| {
                        matches!(state, crate::AggregateInstanceState::Finalized(_))
                    })
                })
                .is_some_and(|previous| {
                    !Arc::ptr_eq(previous, record)
                        && !facets.source_content(*id).is_some_and(|content| {
                            Arc::ptr_eq(content.definition(), record)
                                && content.proves_aggregate_transition(previous)
                        })
                })
                || facets
                    .aggregate_record(*id)
                    .is_some_and(|previous| !Arc::ptr_eq(&previous, record))
                || self
                    .aggregates
                    .lock()
                    .expect("semantic record pins were poisoned")
                    .get(id)
                    .is_some_and(|previous| !Arc::ptr_eq(previous, record))
            {
                return Err(SemanticInputError::ChangedAggregate(*id));
            }
        }
        for (id, record) in &publication.inputs.types {
            types.insert_missing(*id, record);
        }
        for (id, record) in &publication.inputs.constants {
            constants.insert_missing(*id, record);
        }
        for (id, identity) in &publication.inputs.nominal {
            nominal.entry(*id).or_insert_with(|| identity.identity());
            if let Some(record) = identity.source_definition() {
                shells.insert_missing(*id, record);
            }
        }
        nominal.entry(id).or_insert_with(|| {
            (
                publication.definition.key.clone(),
                publication.definition.source,
            )
        });
        facets.insert_instance(publication);
        Ok(())
    }

    pub fn admit_builder_helpers(
        &self,
        builder: &crate::AggregateInstanceBuilder,
    ) -> Result<(), SemanticInputError> {
        self.admit_instance_helpers(
            builder.id(),
            builder.expected_shell(),
            builder.helper_records(),
        )
    }

    fn admit_instance_helpers(
        &self,
        id: AggregateId,
        shell: &Arc<AggregateDef>,
        records: &crate::aggregates::InstanceHelperRecords,
    ) -> Result<(), SemanticInputError> {
        let SemanticConstructionBacking::Image {
            owner,
            source,
            helper_types,
            helper_constants,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let state = owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        if state
            .stores
            .aggregates
            .get(id)
            .is_none_or(|current| !Arc::ptr_eq(current, shell))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let mut types = helper_types
            .lock()
            .expect("construction helper types were poisoned");
        let mut constants = helper_constants
            .lock()
            .expect("construction helper constants were poisoned");
        value_inputs::admit_value_records(
            source,
            &state.stores,
            &mut types,
            &mut constants,
            records.types.iter().map(|(id, record)| (*id, record)),
            records.constants.iter().map(|(id, record)| (*id, record)),
        )
    }

    /// Admit only the nominal facet issued by this owner.
    /// The shell is not a member/header record and cannot satisfy a content read.
    pub fn admit_nominal(&self, receipt: &crate::NominalReceipt) -> Result<(), SemanticInputError> {
        if receipt.issuer() != self.owner {
            return Err(SemanticInputError::NominalIssuerMismatch);
        }
        let SemanticConstructionBacking::Image {
            owner,
            source,
            nominal_shells,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        let state = owner
            .state
            .stores
            .lock()
            .expect("semantic store owner was poisoned");
        let id = receipt.id();
        let template = state
            .stores
            .aggregates
            .get(receipt.template().id)
            .ok_or(SemanticInputError::ChangedAggregate(receipt.template().id))?;
        if state
            .stores
            .aggregates
            .get(id)
            .is_none_or(|record| !receipt.matches(record, template))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        if source.aggregates().get(id).is_some_and(|previous| {
            !receipt.matches(
                previous,
                source
                    .aggregates()
                    .get(receipt.template().id)
                    .unwrap_or(template),
            )
        }) {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        let mut shells = nominal_shells
            .lock()
            .expect("construction nominal facets were poisoned");
        if shells
            .get(&id)
            .is_some_and(|previous| !receipt.matches(previous, template))
        {
            return Err(SemanticInputError::ChangedAggregate(id));
        }
        shells.insert_missing(id, receipt.shell());
        Ok(())
    }

    /// Require an explicitly selected member view instead of the image's
    /// ambient physical record for this aggregate. Nominal reads are unaffected.
    /// Set this before opening an operation's construction-backed readers.
    pub fn with_explicit_member_aggregate(
        mut self,
        aggregate: AggregateId,
    ) -> Result<Self, SemanticInputError> {
        if !matches!(&self.backing, SemanticConstructionBacking::Image { .. }) {
            return Err(SemanticInputError::NotImageConstruction);
        }
        if let Some(access) = &self.explicit_member_aggregate {
            if access.aggregate != aggregate {
                return Err(SemanticInputError::ChangedAggregate(aggregate));
            }
        } else {
            self.explicit_member_aggregate = Some(Arc::new(ExplicitMemberAccess {
                aggregate,
                selection: Mutex::new(None),
            }));
        }
        Ok(self)
    }

    /// Expose the exact namespace the caller has authenticated and admitted.
    pub fn expose_explicit_member_namespace(
        &self,
        namespace: &SelectedMemberNamespace,
    ) -> Result<(), SemanticInputError> {
        self.expose_explicit_member_selection(
            namespace.definition().id,
            namespace.owner_id(),
            ExplicitMemberSelection::Namespace(namespace.clone()),
        )
    }

    /// Expose the exact shape the caller has authenticated and admitted.
    pub fn expose_explicit_member_shape(
        &self,
        shape: &SelectedMemberShape,
    ) -> Result<(), SemanticInputError> {
        self.expose_explicit_member_selection(
            shape.definition().id,
            shape.owner_id(),
            ExplicitMemberSelection::Shape(shape.clone()),
        )
    }

    fn expose_explicit_member_selection(
        &self,
        aggregate: AggregateId,
        owner: SemanticStoreOwnerId,
        selection: ExplicitMemberSelection,
    ) -> Result<(), SemanticInputError> {
        if owner != self.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        let Some(access) = &self.explicit_member_aggregate else {
            return Ok(());
        };
        if access.aggregate != aggregate {
            return Err(SemanticInputError::ChangedAggregate(aggregate));
        }
        let mut exposed = access
            .selection
            .lock()
            .map_err(|_| SemanticInputError::Poisoned)?;
        if let Some(previous) = &*exposed {
            if !previous.same_selection(&selection) {
                return Err(SemanticInputError::ChangedAggregate(aggregate));
            }
        } else {
            *exposed = Some(selection);
        }
        Ok(())
    }

    pub fn fork_for_image(&self) -> Result<SemanticConstruction<'static>, SemanticInputError> {
        let SemanticConstructionBacking::Image {
            owner,
            source,
            helper_types,
            helper_constants,
            nominal_shells,
            member_facets,
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        Ok(SemanticConstruction {
            explicit_member_aggregate: self.explicit_member_aggregate.clone(),
            backing: SemanticConstructionBacking::Image {
                owner: owner.clone(),
                source: Arc::clone(source),
                helper_types: Arc::clone(helper_types),
                helper_constants: Arc::clone(helper_constants),
                nominal_shells: Arc::clone(nominal_shells),
                member_facets: Arc::clone(member_facets),
            },
            owner: self.owner,
            types: Arc::clone(&self.types),
            constants: Arc::clone(&self.constants),
            aggregates: Arc::clone(&self.aggregates),
            nominal_aggregates: Arc::clone(&self.nominal_aggregates),
        })
    }

    pub fn records(&self) -> SemanticRecords<'_> {
        let backing = match &self.backing {
            SemanticConstructionBacking::Live(owner) => SemanticRecordsBacking::Live(owner),
            SemanticConstructionBacking::Builder(builder) => {
                SemanticRecordsBacking::Stores(&builder.stores)
            },
            SemanticConstructionBacking::Image {
                source,
                helper_types,
                helper_constants,
                nominal_shells,
                member_facets,
                ..
            } => SemanticRecordsBacking::ConstructionImage {
                source: Arc::clone(source),
                helper_types: Arc::clone(helper_types),
                helper_constants: Arc::clone(helper_constants),
                nominal_shells: Arc::clone(nominal_shells),
                member_facets: Arc::clone(member_facets),
            },
        };
        SemanticRecords {
            explicit_member_aggregate: self.explicit_member_aggregate.clone(),
            backing,
            types: Arc::clone(&self.types),
            constants: Arc::clone(&self.constants),
            aggregates: Arc::clone(&self.aggregates),
            nominal_aggregates: Arc::clone(&self.nominal_aggregates),
            observation: None,
            owner: self.owner,
        }
    }

    /// An independent operation's pins over this retained image construction.
    pub fn record_scope(&self) -> Result<SemanticRecords<'static>, SemanticInputError> {
        let SemanticConstructionBacking::Image {
            source,
            helper_types,
            helper_constants,
            nominal_shells,
            member_facets,
            ..
        } = &self.backing
        else {
            return Err(SemanticInputError::NotImageConstruction);
        };
        Ok(SemanticRecords {
            explicit_member_aggregate: self.explicit_member_aggregate.clone(),
            backing: SemanticRecordsBacking::ConstructionImage {
                source: Arc::clone(source),
                helper_types: Arc::clone(helper_types),
                helper_constants: Arc::clone(helper_constants),
                nominal_shells: Arc::clone(nominal_shells),
                member_facets: Arc::clone(member_facets),
            },
            types: Arc::default(),
            constants: Arc::default(),
            aggregates: Arc::default(),
            nominal_aggregates: Arc::default(),
            observation: None,
            owner: self.owner,
        })
    }

    /// Start an independent reader with this construction's retained aggregate
    /// selections. Use this when entering a child of a frozen checked input;
    /// an ordinary new checking scope instead makes its own selections.
    pub fn selected_record_scope(&self) -> Result<SemanticRecords<'static>, SemanticInputError> {
        let scope = self.record_scope()?;
        *scope
            .aggregates
            .lock()
            .map_err(|_| SemanticInputError::Poisoned)? = self
            .aggregates
            .lock()
            .map_err(|_| SemanticInputError::Poisoned)?
            .clone();
        Ok(scope)
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        match &self.backing {
            SemanticConstructionBacking::Live(owner) => owner.universe_id(),
            SemanticConstructionBacking::Builder(builder) => builder.universe,
            SemanticConstructionBacking::Image { source, .. } => source.universe_id(),
        }
    }

    pub fn type_receipt_with_constants(
        &self,
        root: TypeId,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
    ) -> Result<SemanticTypeReceipt, SemanticTypeReceiptError> {
        SemanticTypeReceipt::from_records_with_constants(
            self.owner_id(),
            self.universe_id(),
            root,
            types,
            constants,
            |id| self.type_record(id),
            |id| self.aggregate_record(id),
            |id| self.constant_record(id),
        )
    }

    /// Certify descriptive input types separately from emitted reflection records.
    pub(crate) fn reflection_type_receipt(
        &self,
        root: TypeId,
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        input_types: BTreeSet<TypeId>,
        input_constants: BTreeSet<ConstId>,
    ) -> Result<SemanticTypeReceipt, SemanticInputError> {
        let mut receipt = self
            .type_receipt_with_constants(root, types, constants)
            .map_err(|cause| match cause {
                SemanticTypeReceiptError::MissingType(id) => SemanticInputError::MissingType(id),
                SemanticTypeReceiptError::MissingAggregate(id) => {
                    SemanticInputError::MissingAggregate(id)
                },
                SemanticTypeReceiptError::MissingConstant(id) => {
                    SemanticInputError::MissingConstant(id)
                },
            })?;
        if !input_types.is_empty() || !input_constants.is_empty() {
            receipt.retain_reflection_value_inputs(
                &self.records(),
                input_types,
                input_constants,
            )?;
        }
        // A whole record authenticates the descriptor but not its transition
        // from the receiver's earlier source image. Keep the exact writer when
        // this reader took Content, never a proof for a different allocation.
        let selected = source_members::try_borrow_records(&self.aggregates)?;
        receipt.retain_reflection_content(|id, record| {
            let key = SourceReadKey::Content(id);
            if let Some(read) = selected.source.get(&key) {
                return read
                    .content_publication()
                    .filter(|content| content.retains_committed_record(record))
                    .map(|_| read.clone());
            }
            // Live generation may have read the already-installed record
            // directly. Its installed, committed writer can certify that Arc.
            let SemanticConstructionBacking::Live(owner) = &self.backing else {
                return None;
            };
            let stores = owner.read();
            stores
                .aggregates
                .issued_source_content(id)
                .filter(|content| content.retains_committed_record(record))
                .and_then(|content| content.committed_read(self.owner).ok())
        });
        Ok(receipt)
    }

    fn live_value_backing(&self) -> Option<&live_values::LiveValueRecords> {
        match &self.backing {
            SemanticConstructionBacking::Live(owner) => Some(&owner.state.stores.values),
            _ => None,
        }
    }

    pub fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        pin_value_record(
            &self.types,
            id,
            self.live_value_backing(),
            live_values::LiveValueRecords::type_record,
            || match &self.backing {
                SemanticConstructionBacking::Live(owner) => owner.current_type(id),
                SemanticConstructionBacking::Builder(builder) => {
                    builder.stores.types.get_shared(id)
                },
                SemanticConstructionBacking::Image {
                    source,
                    helper_types,
                    ..
                } => source.types().get_shared(id).or_else(|| {
                    helper_types
                        .lock()
                        .expect("construction helper types were poisoned")
                        .get(&id)
                        .cloned()
                }),
            },
        )
    }

    pub fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        pin_value_record(
            &self.constants,
            id,
            self.live_value_backing(),
            live_values::LiveValueRecords::constant_record,
            || match &self.backing {
                SemanticConstructionBacking::Live(owner) => owner.current_constant(id),
                SemanticConstructionBacking::Builder(builder) => {
                    builder.stores.constants.get_shared(id)
                },
                SemanticConstructionBacking::Image {
                    source,
                    helper_constants,
                    ..
                } => source.constants().get_shared(id).or_else(|| {
                    helper_constants
                        .lock()
                        .expect("construction helper constants were poisoned")
                        .get(&id)
                        .cloned()
                }),
            },
        )
    }

    pub fn aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.records().aggregate_record(id)
    }

    /// Nominal classification for descriptive polymorphic reflection. This
    /// neither selects member content nor grants concrete instance readiness.
    pub(crate) fn unapplied_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        let records = self.records();
        records.aggregate_identity(id)?;
        records
            .nominal_aggregate_record(id)
            .filter(|record| record.is_unapplied_constructor())
    }

    pub fn aggregate_identity(
        &self,
        id: AggregateId,
    ) -> Option<(crate::AggregateKey, Option<crate::AggregateSourceId>)> {
        if let Some(record) = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .get(&id)
        {
            return Some((record.key.clone(), record.source));
        }
        let candidate = match &self.backing {
            SemanticConstructionBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .get(id)
                .map(|record| (record.key.clone(), record.source)),
            SemanticConstructionBacking::Builder(builder) => builder
                .stores
                .aggregates
                .get(id)
                .map(|record| (record.key.clone(), record.source)),
            SemanticConstructionBacking::Image {
                source,
                member_facets,
                ..
            } => source
                .aggregates()
                .get(id)
                .cloned()
                .or_else(|| {
                    member_facets
                        .lock()
                        .expect("construction member facets were poisoned")
                        .aggregate_record(id)
                })
                .map(|record| (record.key.clone(), record.source)),
        }?;
        let mut pins = self
            .nominal_aggregates
            .lock()
            .expect("semantic nominal record pins were poisoned");
        Some(pins.entry(id).or_insert(candidate).clone())
    }

    pub fn finalized_aggregate_record(&self, id: AggregateId) -> Option<Arc<AggregateDef>> {
        self.aggregate_record(id).filter(|definition| {
            definition
                .instance_state()
                .is_none_or(|state| matches!(state, crate::AggregateInstanceState::Finalized(_)))
        })
    }

    pub fn aggregate_template(&self, id: AggregateId) -> Option<AggregateId> {
        self.aggregate_record(id)
            .map(|definition| definition.template.unwrap_or(id))
    }

    pub fn associated_type_member(&self, aggregate: AggregateId, name: &str) -> Option<TypeId> {
        let definition = self.finalized_aggregate_record(aggregate)?;
        let template = self
            .finalized_aggregate_record(self.aggregate_template(aggregate).unwrap_or(aggregate))?;
        match crate::aggregates::lookup_associated_declaration(
            &definition,
            &template,
            name,
            |type_id| self.type_record(type_id),
            |constant| self.constant_record(constant),
        ) {
            crate::AssociatedTypeMemberLookup::KnownType(type_id) => Some(type_id),
            crate::AssociatedTypeMemberLookup::Unresolved {
                generic: Some(_),
                cause:
                    crate::AssociatedTypeMemberUnresolvedCause::AssociatedValue { ty }
                    | crate::AssociatedTypeMemberUnresolvedCause::OwnedConstant { ty: Some(ty) },
            } => Some(ty),
            crate::AssociatedTypeMemberLookup::Unresolved { .. }
            | crate::AssociatedTypeMemberLookup::NotType(_) => None,
        }
    }

    pub fn find_canonical_aggregate(
        &self,
        kind: crate::AggregateKind,
        name: &str,
    ) -> Option<AggregateId> {
        match &self.backing {
            SemanticConstructionBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .aggregates
                .find_canonical(kind, name),
            SemanticConstructionBacking::Builder(builder) => {
                builder.stores.aggregates.find_canonical(kind, name)
            },
            SemanticConstructionBacking::Image {
                source,
                member_facets,
                ..
            } => source
                .aggregates()
                .find_canonical(kind, name)
                .or_else(|| lookup_abi_content(member_facets, kind, name)),
        }
    }

    pub fn find_type(&self, ty: &Type) -> Option<TypeId> {
        match &self.backing {
            SemanticConstructionBacking::Live(owner) => owner
                .state
                .stores
                .lock()
                .expect("semantic store owner was poisoned")
                .stores
                .types
                .find(ty),
            SemanticConstructionBacking::Builder(builder) => builder.stores.types.find(ty),
            SemanticConstructionBacking::Image {
                source,
                helper_types,
                ..
            } => source.types().find(ty).or_else(|| {
                helper_types
                    .lock()
                    .expect("construction helper types were poisoned")
                    .iter()
                    .find_map(|(id, record)| (record.as_ref() == ty).then_some(*id))
            }),
        }
    }

    pub fn input_receipt(&self) -> SemanticInputReceipt {
        let (source_members, aggregates) = self
            .aggregates
            .lock()
            .expect("semantic record pins were poisoned")
            .receipt_records();
        SemanticInputReceipt {
            owner: self.owner,
            source_members,
            image_revision: match &self.backing {
                SemanticConstructionBacking::Image { source, .. } => Some(source.revision()),
                SemanticConstructionBacking::Live(_) | SemanticConstructionBacking::Builder(_) => {
                    None
                },
            },
            types: pinned_value_records(
                &self.types,
                self.live_value_backing(),
                live_values::LiveValueRecords::type_record,
            ),
            constants: pinned_value_records(
                &self.constants,
                self.live_value_backing(),
                live_values::LiveValueRecords::constant_record,
            ),
            aggregates,
            nominal_aggregates: self
                .nominal_aggregates
                .lock()
                .expect("semantic nominal record pins were poisoned")
                .iter()
                .map(|(id, (key, source))| (*id, key.clone(), *source))
                .collect(),
        }
    }

    pub fn authenticates(&self, receipt: &SemanticInputReceipt) -> Result<(), SemanticInputError> {
        match &self.backing {
            SemanticConstructionBacking::Live(owner) => owner.authenticates(receipt),
            SemanticConstructionBacking::Builder(builder) => {
                if receipt.owner != builder.owner || receipt.image_revision.is_some() {
                    return self.authenticate_derived_receipt(receipt);
                }
                for (id, expected) in &receipt.types {
                    let current = builder
                        .stores
                        .types
                        .get_shared(*id)
                        .ok_or(SemanticInputError::MissingType(*id))?;
                    if !Arc::ptr_eq(&current, expected) {
                        return Err(SemanticInputError::ChangedType(*id));
                    }
                }
                for (id, expected) in &receipt.constants {
                    let current = builder
                        .stores
                        .constants
                        .get_shared(*id)
                        .ok_or(SemanticInputError::MissingConstant(*id))?;
                    if !Arc::ptr_eq(&current, expected) {
                        return Err(SemanticInputError::ChangedConstant(*id));
                    }
                }
                for (id, expected) in &receipt.aggregates {
                    let current = builder
                        .stores
                        .aggregates
                        .get(*id)
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if !Arc::ptr_eq(current, expected) {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                }
                for (id, key, source) in &receipt.nominal_aggregates {
                    let current = builder
                        .stores
                        .aggregates
                        .get(*id)
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if &current.key != key || current.source != *source {
                        return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                    }
                }
                if let Some(read) = receipt.source_members.values().next() {
                    return Err(SemanticInputError::ChangedAggregate(read.aggregate_id()));
                }
                Ok(())
            },
            SemanticConstructionBacking::Image {
                source,
                helper_types,
                helper_constants,
                nominal_shells,
                member_facets,
                ..
            } => {
                if receipt.owner != self.owner {
                    return Err(SemanticInputError::DifferentOwner);
                }
                if receipt.image_revision != Some(source.revision()) {
                    return Err(SemanticInputError::DifferentImage);
                }
                for (id, expected) in &receipt.types {
                    let current = source
                        .types()
                        .get_shared(*id)
                        .or_else(|| {
                            helper_types
                                .lock()
                                .expect("construction helper types were poisoned")
                                .get(id)
                                .cloned()
                        })
                        .ok_or(SemanticInputError::MissingType(*id))?;
                    if !Arc::ptr_eq(&current, expected) {
                        return Err(SemanticInputError::ChangedType(*id));
                    }
                }
                for (id, expected) in &receipt.constants {
                    let current = source
                        .constants()
                        .get_shared(*id)
                        .or_else(|| {
                            helper_constants
                                .lock()
                                .expect("construction helper constants were poisoned")
                                .get(id)
                                .cloned()
                        })
                        .ok_or(SemanticInputError::MissingConstant(*id))?;
                    if !Arc::ptr_eq(&current, expected) {
                        return Err(SemanticInputError::ChangedConstant(*id));
                    }
                }
                for (id, expected) in &receipt.aggregates {
                    let current = member_facets
                        .lock()
                        .expect("construction member facets were poisoned")
                        .aggregate_record(*id)
                        .or_else(|| {
                            source
                                .aggregates()
                                .get(*id)
                                .filter(|record| {
                                    record.instance_state().is_none_or(|state| {
                                        matches!(state, crate::AggregateInstanceState::Finalized(_))
                                    })
                                })
                                .cloned()
                        })
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if !Arc::ptr_eq(&current, expected) {
                        return Err(SemanticInputError::ChangedAggregate(*id));
                    }
                }
                for (id, key, aggregate_source) in &receipt.nominal_aggregates {
                    let source_record = source.aggregates().get(*id).cloned();
                    let shell = nominal_shells
                        .lock()
                        .expect("construction nominal facets were poisoned")
                        .get(id)
                        .cloned();
                    let pinned = self
                        .nominal_aggregates
                        .lock()
                        .expect("semantic nominal record pins were poisoned")
                        .get(id)
                        .cloned();
                    let current = source_record
                        .clone()
                        .or_else(|| shell.clone())
                        .map(|record| (record.key.clone(), record.source))
                        .or_else(|| pinned.clone())
                        .ok_or(SemanticInputError::MissingAggregate(*id))?;
                    if &current.0 != key || current.1 != *aggregate_source {
                        return Err(SemanticInputError::ChangedAggregateIdentity(*id));
                    }
                }
                let facets = member_facets
                    .lock()
                    .expect("construction member facets were poisoned");
                for read in receipt.source_members.values() {
                    read.authenticate_image(source, &facets)?;
                }
                Ok(())
            },
        }
    }

    pub fn intern_type(&mut self, ty: impl Into<crate::TypeInternInput>) -> TypeId {
        match &mut self.backing {
            SemanticConstructionBacking::Live(owner) => owner.intern_type(ty),
            SemanticConstructionBacking::Builder(builder) => {
                let length = builder.stores.types.record_cut();
                let id = builder.stores.types.intern(ty);
                if builder.stores.types.record_cut() != length {
                    builder.revision = jai_base::next_revision();
                }
                id
            },
            SemanticConstructionBacking::Image {
                owner,
                source,
                helper_types,
                ..
            } => {
                let id = owner.intern_type(ty);
                if source.types().get(id).is_none()
                    && let Some(record) = owner.current_type(id)
                {
                    let mut helpers = helper_types
                        .lock()
                        .expect("construction helper types were poisoned");
                    helpers.insert_missing(id, &record);
                    // A knot is issued atomically, including pointer levels not
                    // individually requested by the caller of this image view.
                    if let Type::RecursiveAlias {
                        declaration,
                        pointee,
                    } = &*record
                    {
                        let mut next = *pointee;
                        for _ in 1..declaration.depth.get() {
                            let child = owner
                                .records()
                                .type_record(next)
                                .expect("issued pointer knot is complete");
                            helpers.insert_missing(next, &child);
                            next = child.pointer_parts().expect("pointer-only knot").0;
                        }
                    }
                }
                id
            },
        }
    }

    /// Intern a type in this construction and add its issued record to a
    /// read-only encoding view. The view cannot contribute type identities.
    pub fn intern_type_for_view(
        &mut self,
        view: &mut TypeInterner,
        ty: Type,
    ) -> Result<TypeId, SemanticInputError> {
        self.refresh_type_view(view)?;
        let id = self.intern_type(ty);
        self.refresh_type_view_with(view, Some(id))?;
        Ok(id)
    }

    /// Refresh an encoding view from the types selected by this construction.
    pub fn refresh_type_view(&self, view: &mut TypeInterner) -> Result<(), SemanticInputError> {
        self.refresh_type_view_with(view, None)
    }

    fn refresh_type_view_with(
        &self,
        view: &mut TypeInterner,
        extra: Option<TypeId>,
    ) -> Result<(), SemanticInputError> {
        let mut records = BTreeMap::new();
        for (id, _) in view.iter() {
            let issued = self
                .type_record(id)
                .ok_or(SemanticInputError::MissingType(id))?;
            if !view
                .get_shared(id)
                .is_some_and(|existing| Arc::ptr_eq(&existing, &issued))
            {
                return Err(SemanticInputError::ChangedType(id));
            }
            records.insert(id, issued);
        }
        for id in self.input_receipt().type_ids() {
            records.insert(
                id,
                self.type_record(id)
                    .ok_or(SemanticInputError::MissingType(id))?,
            );
        }
        if let Some(id) = extra {
            records.insert(
                id,
                self.type_record(id)
                    .ok_or(SemanticInputError::MissingType(id))?,
            );
        }
        if let SemanticConstructionBacking::Image { helper_types, .. } = &self.backing {
            let helpers = helper_types
                .lock()
                .map_err(|_| SemanticInputError::Poisoned)?
                .clone();
            records.extend(helpers.iter().map(|(id, record)| (*id, Arc::clone(record))));
        }
        *view = TypeInterner::from_selected_records(records);
        Ok(())
    }

    pub fn intern_constant(&mut self, value: ConstantValue) -> ConstId {
        match &mut self.backing {
            SemanticConstructionBacking::Live(owner) => owner.intern_constant(value),
            SemanticConstructionBacking::Builder(builder) => {
                let length = builder.stores.constants.record_cut();
                let id = builder.stores.constants.intern(value);
                if builder.stores.constants.record_cut() != length {
                    builder.revision = jai_base::next_revision();
                }
                id
            },
            SemanticConstructionBacking::Image {
                owner,
                source,
                helper_constants,
                ..
            } => {
                let id = owner.intern_constant(value);
                if source.constants().get(id).is_none()
                    && let Some(record) = owner.current_constant(id)
                {
                    helper_constants
                        .lock()
                        .expect("construction helper constants were poisoned")
                        .insert_missing(id, &record);
                }
                id
            },
        }
    }

    pub fn declare_aggregate(
        &mut self,
        key: AggregateKey,
    ) -> Result<AggregateId, AggregateWriteError> {
        match &mut self.backing {
            SemanticConstructionBacking::Live(owner) => Ok(owner.declare_aggregate(key)),
            SemanticConstructionBacking::Builder(builder) => {
                let length = builder.stores.aggregates.len();
                let id = builder.stores.aggregates.declare(key);
                if builder.stores.aggregates.len() != length {
                    builder.revision = jai_base::next_revision();
                }
                Ok(id)
            },
            SemanticConstructionBacking::Image { .. } => {
                Err(AggregateWriteError::AggregateWritesUnavailable)
            },
        }
    }

    pub fn seal(self) -> Result<SemanticConstructionImage, SemanticInputError> {
        self.freeze_backing(None)
    }

    /// Copy the construction's immutable availability, with either its own
    /// whole-record pins or the exact pins already selected by the caller.
    fn freeze_backing(
        &self,
        selected_pins: Option<AggregateReadPins>,
    ) -> Result<SemanticConstructionImage, SemanticInputError> {
        match &self.backing {
            SemanticConstructionBacking::Image {
                source,
                helper_types,
                helper_constants,
                nominal_shells,
                member_facets,
                ..
            } => {
                let helper_types = helper_types
                    .lock()
                    .expect("construction helper types were poisoned")
                    .clone();
                let helper_constants = helper_constants
                    .lock()
                    .expect("construction helper constants were poisoned")
                    .clone();
                let aggregate_pins = selected_pins.unwrap_or_else(|| {
                    self.aggregates
                        .lock()
                        .expect("semantic record pins were poisoned")
                        .clone()
                });
                Ok(SemanticConstructionImage {
                    owner: self.owner,
                    source: Arc::clone(source),

                    helper_types,
                    helper_constants,
                    nominal_shells: nominal_shells
                        .lock()
                        .expect("construction nominal facets were poisoned")
                        .clone(),
                    member_facets: Arc::new(
                        member_facets
                            .lock()
                            .expect("construction member facets were poisoned")
                            .clone(),
                    ),
                    aggregate_pins,
                })
            },
            SemanticConstructionBacking::Live(_) | SemanticConstructionBacking::Builder(_) => {
                Err(SemanticInputError::NotImageConstruction)
            },
        }
    }
}

impl SemanticConstructionImage {
    /// Revision of the immutable source stores backing this construction.
    pub fn source_revision(&self) -> u64 {
        self.source.revision()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SemanticInputError {
    BorrowUnavailable,
    Poisoned,
    NominalIssuerMismatch,
    DifferentOwner,
    DifferentImage,
    ImageBackedReceipt,
    NotImageConstruction,
    MissingType(TypeId),
    ChangedType(TypeId),
    MissingConstant(ConstId),
    ChangedConstant(ConstId),
    MissingAggregate(AggregateId),
    /// This scope has not admitted its explicit physical member view.
    UnselectedMemberAccess(AggregateId),
    ChangedAggregate(AggregateId),
    ChangedAggregateIdentity(AggregateId),
    MemberProductUnavailable {
        aggregate: AggregateId,
        error: crate::MemberProductUnavailable,
    },
    /// A required canonical ABI descriptor cannot be retained as projected data.
    DescriptorRecord(crate::DescriptorRecordError),
}

/// Prepare additions from two pin lists with unique IDs in ascending order.
fn prepare_sorted_pins<T: Clone, K: Ord>(
    mut current: &[T],
    incoming: &[T],
    key: impl Fn(&T) -> K,
    check_equal: impl Fn(&T, &T) -> Result<(), SemanticInputError>,
) -> Result<Vec<T>, SemanticInputError> {
    let mut additions = Vec::new();
    for entry in incoming {
        let id = key(entry);
        let found = if current.first().is_some_and(|first| key(first) == id) {
            Ok(0)
        } else {
            current.binary_search_by_key(&id, &key)
        };
        match found {
            Ok(index) => {
                check_equal(&current[index], entry)?;
                current = &current[index + 1..];
            },
            Err(index) => {
                current = &current[index..];
                additions.push(entry.clone());
            },
        }
    }
    Ok(additions)
}

fn prepare_record_pins<K: Copy + Ord, V>(
    current: &[(K, Arc<V>)],
    incoming: &[(K, Arc<V>)],
    changed: impl Fn(K) -> SemanticInputError,
) -> Result<Vec<(K, Arc<V>)>, SemanticInputError> {
    prepare_sorted_pins(
        current,
        incoming,
        |(id, _)| *id,
        |(id, previous), (_, record)| {
            if Arc::ptr_eq(previous, record) {
                Ok(())
            } else {
                Err(changed(*id))
            }
        },
    )
}

fn prepare_aggregate_record_pins(
    current: &[(AggregateId, Arc<AggregateDef>)],
    incoming: &[(AggregateId, Arc<AggregateDef>)],
) -> Result<Vec<(AggregateId, Arc<AggregateDef>)>, SemanticInputError> {
    prepare_record_pins(current, incoming, SemanticInputError::ChangedAggregate)
}

fn merge_sorted_by_key<T, K: Copy + Ord, E>(
    mut current: Vec<T>,
    incoming: Vec<T>,
    key: impl Fn(&T) -> K,
    merge_equal: impl Fn(&T, &T) -> Result<(), E>,
) -> Result<Vec<T>, E> {
    if current.is_empty() {
        return Ok(incoming);
    }
    if incoming.is_empty() {
        return Ok(current);
    }
    if key(current.last().expect("nonempty current pins"))
        < key(incoming.first().expect("nonempty incoming pins"))
    {
        current.extend(incoming);
        return Ok(current);
    }

    let mut current_iter = current.into_iter().peekable();
    let mut incoming_iter = incoming.into_iter().peekable();
    let mut merged = Vec::with_capacity(current_iter.len() + incoming_iter.len());
    loop {
        match (current_iter.peek(), incoming_iter.peek()) {
            (Some(current), Some(incoming)) => match key(current).cmp(&key(incoming)) {
                std::cmp::Ordering::Less => {
                    merged.push(current_iter.next().expect("peeked current pin"));
                },
                std::cmp::Ordering::Greater => {
                    merged.push(incoming_iter.next().expect("peeked incoming pin"));
                },
                std::cmp::Ordering::Equal => {
                    merge_equal(current, incoming)?;
                    merged.push(current_iter.next().expect("peeked current pin"));
                    let _ = incoming_iter.next();
                },
            },
            (Some(_), None) => {
                merged.extend(current_iter);
                break;
            },
            (None, Some(_)) => {
                merged.extend(incoming_iter);
                break;
            },
            (None, None) => break,
        }
    }
    Ok(merged)
}

fn merge_sorted_disjoint_by_key<T, K: Copy + Ord>(
    current: Vec<T>,
    additions: Vec<T>,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    match merge_sorted_by_key(current, additions, key, |_, _| {
        debug_assert!(false, "prepared semantic pins must not overlap");
        Ok::<_, std::convert::Infallible>(())
    }) {
        Ok(merged) => merged,
        Err(never) => match never {},
    }
}

fn merge_record_vec<K: Copy + Ord, V>(
    current: Vec<(K, Arc<V>)>,
    incoming: Vec<(K, Arc<V>)>,
    changed: impl Fn(K) -> SemanticInputError,
) -> Result<Vec<(K, Arc<V>)>, SemanticInputError> {
    merge_sorted_by_key(
        current,
        incoming,
        |(id, _)| *id,
        |(id, previous), (_, record)| {
            if Arc::ptr_eq(previous, record) {
                Ok(())
            } else {
                Err(changed(*id))
            }
        },
    )
}

fn prepare_nominal_pins(
    current: &[(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )],
    incoming: &[(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )],
) -> Result<
    Vec<(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )>,
    SemanticInputError,
> {
    prepare_sorted_pins(
        current,
        incoming,
        |(id, ..)| *id,
        |(id, previous_key, previous_source), (_, key, source)| {
            if previous_key == key && previous_source == source {
                Ok(())
            } else {
                Err(SemanticInputError::ChangedAggregateIdentity(*id))
            }
        },
    )
}

#[cfg(test)]
fn merge_nominal_vec(
    current: Vec<(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )>,
    incoming: Vec<(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )>,
) -> Result<
    Vec<(
        AggregateId,
        crate::AggregateKey,
        Option<crate::AggregateSourceId>,
    )>,
    SemanticInputError,
> {
    merge_sorted_by_key(
        current,
        incoming,
        |(id, ..)| *id,
        |(id, previous_key, previous_source), (_, key, source)| {
            if previous_key == key && previous_source == source {
                Ok(())
            } else {
                Err(SemanticInputError::ChangedAggregateIdentity(*id))
            }
        },
    )
}

pub struct PreparedSemanticInputMerge<'a> {
    destination: &'a mut SemanticInputReceipt,
    additions: SemanticInputReceipt,
    source_removals: BTreeSet<SourceReadKey>,
}

impl PreparedSemanticInputMerge<'_> {
    pub fn commit(self) {
        let Self {
            destination,
            additions,
            source_removals,
        } = self;
        if additions.types.is_empty()
            && additions.constants.is_empty()
            && additions.aggregates.is_empty()
            && additions.nominal_aggregates.is_empty()
            && additions.source_members.is_empty()
            && source_removals.is_empty()
        {
            return;
        }
        destination.aggregates = merge_sorted_disjoint_by_key(
            std::mem::take(&mut destination.aggregates),
            additions.aggregates,
            |(id, _)| *id,
        );
        destination.types = merge_sorted_disjoint_by_key(
            std::mem::take(&mut destination.types),
            additions.types,
            |(id, _)| *id,
        );
        destination.constants = merge_sorted_disjoint_by_key(
            std::mem::take(&mut destination.constants),
            additions.constants,
            |(id, _)| *id,
        );
        destination.nominal_aggregates = merge_sorted_disjoint_by_key(
            std::mem::take(&mut destination.nominal_aggregates),
            additions.nominal_aggregates,
            |(id, ..)| *id,
        );
        if !source_removals.is_empty() || !additions.source_members.is_empty() {
            for key in source_removals {
                destination.source_members.remove(&key);
            }
            destination.source_members.extend(additions.source_members);
        }
    }
}

impl SemanticInputReceipt {
    pub(crate) fn selected_values_only(&self) -> Self {
        Self {
            owner: self.owner,
            image_revision: self.image_revision,
            types: self.types.clone(),
            constants: self.constants.clone(),
            aggregates: Vec::new(),
            nominal_aggregates: Vec::new(),
            source_members: SourceReads::default(),
        }
    }

    pub fn contains_source_content(&self, aggregate: AggregateId) -> bool {
        matches!(
            self.source_members.get(&SourceReadKey::Content(aggregate)),
            Some(SourceRead::Content(_))
        )
    }

    pub fn type_ids(&self) -> impl Iterator<Item = TypeId> + '_ {
        self.types.iter().map(|(id, _)| *id)
    }

    pub fn constant_ids(&self) -> impl Iterator<Item = ConstId> + '_ {
        self.constants.iter().map(|(id, _)| *id)
    }

    /// Full aggregate record observations, excluding nominal-only evidence that
    /// does not demand member completion.
    pub fn aggregate_ids(&self) -> impl Iterator<Item = AggregateId> + '_ {
        self.aggregates.iter().map(|(id, _)| *id)
    }

    /// Whether this receipt explicitly pins this exact whole record.
    pub fn pins_aggregate(&self, record: &Arc<AggregateDef>) -> bool {
        self.aggregates
            .iter()
            .any(|(id, pinned)| *id == record.id && Arc::ptr_eq(pinned, record))
    }

    /// Compare explicit whole-record pins without consulting either image.
    /// `None` means at least one input made no whole-record observation.
    pub fn compare_aggregate_pin(&self, other: &Self, id: AggregateId) -> Option<bool> {
        let left = &self.aggregates.iter().find(|(pin, _)| *pin == id)?.1;
        let right = &other.aggregates.iter().find(|(pin, _)| *pin == id)?.1;
        Some(Arc::ptr_eq(left, right))
    }

    fn without_source_body_content(mut self, aggregate: AggregateId) -> Self {
        self.aggregates.retain(|(id, _)| *id != aggregate);
        if self
            .source_members
            .values()
            .any(|read| is_source_body_content_read(read, aggregate))
        {
            self.source_members
                .retain(|_, read| !is_source_body_content_read(read, aggregate));
        }
        self
    }

    fn captures_source_body_content(&self, aggregate: AggregateId) -> bool {
        self.aggregates.iter().any(|(id, _)| *id == aggregate)
            || self
                .source_members
                .values()
                .any(|read| is_source_body_content_read(read, aggregate))
    }

    /// Accumulate selected records from nested reads in the same checking task.
    pub fn merge_selected(&mut self, other: &Self) -> Result<(), SemanticInputError> {
        self.prepare_merge_selected(other)
            .map(PreparedSemanticInputMerge::commit)
    }

    pub fn prepare_merge_selected(
        &mut self,
        other: &Self,
    ) -> Result<PreparedSemanticInputMerge<'_>, SemanticInputError> {
        jai_telemetry::count(jai_telemetry::Work::StoreReceiptMerges, 1);
        if self.owner != other.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if self.image_revision != other.image_revision {
            return Err(SemanticInputError::DifferentImage);
        }
        let source_reads =
            source_members::prepare_source_reads(&self.source_members, &other.source_members)?;
        let aggregates = prepare_aggregate_record_pins(&self.aggregates, &other.aggregates)?;
        let types = prepare_record_pins(&self.types, &other.types, |id| {
            SemanticInputError::ChangedType(id)
        })?;
        let constants = prepare_record_pins(&self.constants, &other.constants, |id| {
            SemanticInputError::ChangedConstant(id)
        })?;
        let nominal_aggregates =
            prepare_nominal_pins(&self.nominal_aggregates, &other.nominal_aggregates)?;
        let additions = SemanticInputReceipt {
            owner: self.owner,
            image_revision: self.image_revision,
            types,
            constants,
            aggregates,
            nominal_aggregates,
            source_members: source_reads.additions.into(),
        };
        Ok(PreparedSemanticInputMerge {
            destination: self,
            additions,
            source_removals: source_reads.removals,
        })
    }

    #[cfg(test)]
    pub(in crate::source) fn merge(mut self, other: Self) -> Result<Self, SemanticInputError> {
        if self.owner != other.owner {
            return Err(SemanticInputError::DifferentOwner);
        }
        if self.image_revision != other.image_revision {
            return Err(SemanticInputError::DifferentImage);
        }
        self.aggregates = merge_record_vec(
            self.aggregates,
            other.aggregates,
            SemanticInputError::ChangedAggregate,
        )?;
        self.types = merge_record_vec(self.types, other.types, |id| {
            SemanticInputError::ChangedType(id)
        })?;
        self.constants = merge_record_vec(self.constants, other.constants, |id| {
            SemanticInputError::ChangedConstant(id)
        })?;
        self.nominal_aggregates =
            merge_nominal_vec(self.nominal_aggregates, other.nominal_aggregates)?;
        let prepared =
            source_members::prepare_source_reads(&self.source_members, &other.source_members)?;
        if !prepared.removals.is_empty() || !prepared.additions.is_empty() {
            for key in prepared.removals {
                self.source_members.remove(&key);
            }
            self.source_members.extend(prepared.additions);
        }
        Ok(self)
    }

    pub fn owner_id(&self) -> SemanticStoreOwnerId {
        self.owner
    }

    pub fn same_inputs(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.image_revision == other.image_revision
            && same_record_vec(&self.types, &other.types)
            && same_record_vec(&self.constants, &other.constants)
            && self.aggregates.len() == other.aggregates.len()
            && self.aggregates.iter().zip(&other.aggregates).all(
                |((left_id, left), (right_id, right))| {
                    left_id == right_id && Arc::ptr_eq(left, right)
                },
            )
            && self.nominal_aggregates == other.nominal_aggregates
            && self.source_members.len() == other.source_members.len()
            && self.source_members.iter().all(|(key, read)| {
                other
                    .source_members
                    .get(key)
                    .is_some_and(|other| read.same_facet(other))
            })
    }

    /// Compare facts already authenticated in their own immutable images.
    /// This does not admit either receipt into the other's cut. Legacy whole
    /// pins and uncommitted facets have no cross-image publication proof.
    pub fn same_committed_inputs(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.aggregates.is_empty()
            && other.aggregates.is_empty()
            && same_record_vec(&self.types, &other.types)
            && same_record_vec(&self.constants, &other.constants)
            && self.nominal_aggregates == other.nominal_aggregates
            && self.source_members.len() == other.source_members.len()
            && self.source_members.iter().all(|(key, read)| {
                read.is_committed_facet()
                    && other
                        .source_members
                        .get(key)
                        .is_some_and(|other| other.is_committed_facet() && read.same_facet(other))
            })
    }

    /// Whether this receipt already retains every input selected by `other`.
    ///
    /// Shared records and source reads must retain the same identities, and
    /// both receipts must belong to the same owner and image.
    pub fn retains_inputs(&self, other: &Self) -> bool {
        let mut combined = self.clone();
        combined.merge_selected(other).is_ok() && combined.same_inputs(self)
    }

    /// Whether two value-only receipts pin the same records, regardless of
    /// which immutable image exposed those records.
    pub fn same_value_records(&self, other: &Self) -> bool {
        self.owner == other.owner
            && self.aggregates.is_empty()
            && other.aggregates.is_empty()
            && self.source_members.is_empty()
            && other.source_members.is_empty()
            && self.nominal_aggregates.is_empty()
            && other.nominal_aggregates.is_empty()
            && same_record_vec(&self.types, &other.types)
            && same_record_vec(&self.constants, &other.constants)
    }
}

fn same_record_vec<K: PartialEq, V>(left: &[(K, Arc<V>)], right: &[(K, Arc<V>)]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|((left_id, left), (right_id, right))| {
                left_id == right_id && Arc::ptr_eq(left, right)
            })
}

mod member_shapes;
mod publication;
pub use member_shapes::{
    CheckedMemberTypes, CompletedMemberComposition, ContentFieldProof,
    MemberCompositionPublicationError, MemberShapeConstruction, MemberTypeInputs,
    SelectedMemberNamespace, SelectedMemberShape, SelectedMemberType, SelectedMembers,
};
#[cfg(test)]
pub(crate) mod tests;
use publication::authenticate_receipt;
pub(super) use publication::map_input_error;
mod access;
mod image;
mod live_values;
pub use image::BuilderValueCheckpoint;

#[test]
fn type_reference_rejects_the_same_numeric_id_from_another_owner() {
    let first = SemanticStoreOwner::new();
    let second = SemanticStoreOwner::new();
    let integer = first.intern_type(Type::Primitive(crate::PrimitiveType::S64));
    let floating = second.intern_type(Type::Primitive(crate::PrimitiveType::F64));
    let integer_pointer = first.intern_type(Type::Pointer {
        pointee: integer,
        typed: true,
    });
    let floating_pointer = second.intern_type(Type::Pointer {
        pointee: floating,
        typed: true,
    });
    assert_eq!(
        integer_pointer, floating_pointer,
        "the control must exercise an ID collision"
    );
    let reference = first
        .type_reference(integer_pointer)
        .expect("owned integer pointer");
    assert_eq!(
        first.records().resolve_type_reference(reference),
        Some(integer_pointer)
    );
    assert_eq!(second.records().resolve_type_reference(reference), None);
    let image = first.snapshot();
    assert_eq!(
        image.records().resolve_type_reference(reference),
        Some(integer_pointer)
    );
    assert_eq!(
        image.records().type_record(integer_pointer).as_deref(),
        Some(&Type::Pointer {
            pointee: integer,
            typed: true
        })
    );
}
