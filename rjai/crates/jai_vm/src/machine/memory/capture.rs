//! Freeze reachable allocation storage once, before value-tree projection.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;

use jai_memory::{ReferenceObservation, Representation};
use jai_semantic_model::{
    DataImage, DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation,
    DataImageRelocationTarget, DataImageRoot, TypeId, TypeInfoId, TypeInfoSource,
};

use crate::RetainedMetadata;

pub(crate) enum MetadataProjection {
    SameUniverse,
    Remapped(jai_base::HashMap<RetainedMetadata, TypeInfoId>),
}

use super::{
    AllocationIdentity, CompilerCaptureRoot, MemoryAccess, MemoryDomain, MemoryIdentity,
    StorageReference, interpreted_reference,
};
use crate::machine::foreign_values::ForeignLayout;
use crate::machine::{Fault, FrozenAllocationCapture, MachineValue, ReferenceInterpretation};

pub(crate) struct RetainedImageRoot<'a> {
    pub symbol: &'a str,
    pub ty: TypeId,
    pub alignment: u64,
    pub value: RetainedImageValue<'a>,
}

pub(crate) enum RetainedImageValue<'a> {
    Machine(&'a MachineValue),
    Argument {
        value: &'a crate::machine::ExecutionArgument,
        image: crate::machine::ValueLayout<'a>,
    },
}

/// The allocation extent available from a selected machine value's address.
pub(crate) fn retained_machine_extent(value: &MachineValue) -> Result<u64, Fault> {
    let projection = value.projection();
    match projection.storage() {
        Some(storage) => projection.memory().with_owner(|owner| {
            let offset = u64::try_from(storage.offset)
                .map_err(|_| Fault::new("retained value has a negative storage offset"))?;
            storage
                .allocation(owner, |a| a.size)?
                .checked_sub(offset)
                .ok_or_else(|| Fault::new("retained value starts beyond its allocation"))
        }),
        None => Ok(value.byte_len() as u64),
    }
}

pub(crate) struct RetainedAllocationRoot<'a> {
    pub symbol: &'a str,
    pub storage: &'a StorageReference,
    pub value: &'a Representation<ReferenceInterpretation>,
    pub image: crate::machine::ValueLayout<'a>,
    pub ty: Option<(TypeId, usize)>,
}

/// Ordinary data selected for the same emission queue as retained storage.
pub(crate) struct OrdinaryImageValue {
    pub symbol: String,
    pub alignment: u64,
    pub size: u64,
    pub kind: OrdinaryImageKind,
}

/// The ordinary encoder operation to execute when its selection is reached.
pub(crate) enum OrdinaryImageKind {
    Value(TypeId),
    InlineArray,
    Bytes(Vec<u8>),
}

/// One complete callable lane in a prepared root or backing allocation.
#[derive(Debug)]
pub struct NativeCallableOccurrence {
    pub range: std::ops::Range<usize>,
    pub callable: jai_semantic_model::ExecutableCallableIdentity,
    pub signature: Option<TypeId>,
    pub certificate: Option<jai_jir::CertifiedDataReference>,
}

/// Prepare exactly the declared native fields (never uninitialized padding)
/// and resolve pointer interpretations against their original memory owner.
///
/// # Safety
/// `value` must be a complete, synchronized observation of a live value of `layout`
/// with initialized physical data fields and active union member.
unsafe fn interpret_native_view(
    layout: &mut ForeignLayout<'_, '_>,
    value: &mut Representation<ReferenceInterpretation>,
    owner: &MemoryDomain,
) -> Result<(), Fault> {
    if value
        .has_foreign_origin(0..value.len())
        .map_err(super::representation_fault)?
    {
        // SAFETY: the caller supplies the complete native value of this layout.
        unsafe { layout.decode(value)? };
    }
    owner.resolve_foreign_pointer_edges(value)
}

const RELOCATION_WIDTH: usize = size_of::<u64>();

fn complete_image_reference<'a>(
    value: &'a Representation<ReferenceInterpretation>,
    range: std::ops::Range<usize>,
    source_root: &str,
) -> Result<&'a ReferenceInterpretation, Fault> {
    match interpreted_reference(value, range.clone())
        .map_err(|error| Fault::new(error.to_string()))?
    {
        ReferenceObservation::Complete(reference) if range.len() == RELOCATION_WIDTH => {
            Ok(reference)
        },
        _ => {
            let mut fault = Fault::new(
                "static data cannot represent a partially overwritten symbolic reference",
            );
            fault.kind = crate::machine::FaultKind::StaticSymbolicStorage {
                symbol: source_root.into(),
            };
            Err(fault)
        },
    }
}

fn image_callable(
    reference: &ReferenceInterpretation,
    range: std::ops::Range<usize>,
) -> Result<Option<(String, NativeCallableOccurrence)>, Fault> {
    let (signature, certificate) = match reference {
        ReferenceInterpretation::Procedure(procedure) => (
            procedure.source_signature(),
            procedure.product().relocation_certificate()?,
        ),
        ReferenceInterpretation::ForeignProcedure(_) => (None, None),
        _ => return Ok(None),
    };
    let (symbol, callable) = crate::machine::constants::procedure_identity(reference.clone())
        .ok_or_else(|| Fault::new("retained procedure has no callable owner"))?;
    Ok(Some((symbol, NativeCallableOccurrence {
        range,
        callable,
        signature,
        certificate,
    })))
}

fn retained_metadata(
    owners: &BTreeMap<MemoryIdentity, MemoryAccess>,
    reference: &ReferenceInterpretation,
) -> Result<Option<crate::TypeInfoHandle>, Fault> {
    Ok(match reference {
        ReferenceInterpretation::Reflection(reference) => Some(reference.handle().clone()),
        ReferenceInterpretation::Type(reference) => Some(
            type_authority(owners, reference)?
                .reflection_handle()
                .ok_or_else(|| Fault::reflection_required(&reference.value))?,
        ),
        ReferenceInterpretation::Storage(storage) if owners.contains_key(&storage.domain) => {
            resolve_owner(owners, storage)?.with_owner(|owner| {
                storage.allocation(owner, |a| {
                    a.metadata().map(|metadata| metadata.record.clone())
                })
            })?
        },
        _ => None,
    })
}

fn prepared_native_callables(
    graph: &FrozenAllocationGraph,
    metadata: &mut Vec<crate::TypeInfoHandle>,
    value: &Representation<ReferenceInterpretation>,
) -> Result<Vec<NativeCallableOccurrence>, Fault> {
    if value
        .has_foreign_origin(0..value.len())
        .map_err(|error| Fault::new(error.to_string()))?
    {
        return Err(Fault::new(
            "prepared native storage requires canonical pointer interpretations before callable discovery",
        ));
    }
    let mut callables = Vec::new();
    for range in value
        .reference_ranges()
        .map_err(|error| Fault::new(error.to_string()))?
    {
        let reference = complete_image_reference(value, range.clone(), "prepared native storage")?;
        let handle = retained_metadata(&graph.owners, reference)?;
        if let Some(handle) = handle {
            if handle.owner_id().is_none() {
                return Err(Fault::new(
                    "prepared native metadata image has no original owner binding",
                ));
            }
            metadata.push(handle);
        }
        if let Some((_, occurrence)) = image_callable(reference, range)? {
            callables.push(occurrence);
        }
    }
    Ok(callables)
}

/// One producer-selected root, in its original position.
pub(crate) enum OrderedImageRoot<'a> {
    Retained(&'a RetainedImageRoot<'a>),
    Allocation(&'a RetainedAllocationRoot<'a>),
    Ordinary {
        value: OrdinaryImageValue,
        literal: Option<(
            &'a crate::machine::LiteralPlacement,
            &'a crate::machine::ValueLayout<'a>,
        )>,
        ty: Option<TypeId>,
    },
}

/// A backing value reached through an ordinary value's symbolic edge.
pub(crate) enum ImageBacking<'a> {
    Ordinary(OrdinaryImageValue),
    Retained(&'a RetainedImageRoot<'a>),
}

/// A failure from either retained storage or the ordinary value encoder.
pub(crate) enum ImageCaptureError<E> {
    Storage(Fault),
    Ordinary(E),
}

impl<E> From<Fault> for ImageCaptureError<E> {
    fn from(error: Fault) -> Self {
        Self::Storage(error)
    }
}

pub(crate) type CallableCertificates = BTreeMap<usize, Vec<jai_jir::CertifiedDataReference>>;
pub(crate) type PreparedCallableSites =
    BTreeMap<usize, Vec<(crate::machine::NativeCallableSite, usize)>>;

/// A detached image has no reference to the mutable machine or its addresses.
pub(crate) struct CapturedDataImage {
    image: DataImage,
    callable_certificates: CallableCertificates,
    prepared_sites: PreparedCallableSites,
}

impl CapturedDataImage {
    pub(crate) fn retain_relocation_certificate(
        &mut self,
        index: usize,
        certificate: jai_jir::CertifiedDataReference,
    ) {
        self.callable_certificates
            .entry(index)
            .or_default()
            .push(certificate);
    }

    pub(crate) fn image(&self) -> &DataImage {
        &self.image
    }

    pub(crate) fn into_image(self) -> DataImage {
        self.image
    }

    pub(crate) fn into_parts(self) -> (DataImage, CallableCertificates, PreparedCallableSites) {
        (self.image, self.callable_certificates, self.prepared_sites)
    }
}

/// Frozen lanes and original memory routes prepared once for native graph closure.
/// The producer supplies its selected root order when traversing the frozen edges.
/// Detached value projection consumes the routes into a `FrozenAllocationSnapshot`.
#[derive(Default)]
pub(crate) struct FrozenAllocationGraph {
    snapshot: FrozenAllocationSnapshot,
    owners: BTreeMap<MemoryIdentity, MemoryAccess>,
    order: Vec<AllocationIdentity>,
    native_static_edges: Option<Vec<String>>,
}

/// Detached lanes and original reference interpretations, with no memory route.
#[derive(Default)]
pub(in crate::machine) struct FrozenAllocationSnapshot {
    values: BTreeMap<AllocationIdentity, FrozenAllocation>,
}

enum FrozenAllocation {
    Bytes {
        domain: MemoryIdentity,
        alignment: u64,
        value: Representation<ReferenceInterpretation>,
        global_origin: Option<jai_jir::GlobalKey>,
    },
    /// A pure capture retains identity/mapping, not descriptor-content bytes.
    TypeRoot(Box<crate::machine::OwnedTypeReference>),
}

impl FrozenAllocation {
    fn domain(&self) -> MemoryIdentity {
        match self {
            Self::Bytes { domain, .. } => *domain,
            Self::TypeRoot(reference) => reference.storage.domain,
        }
    }
}

struct CapturedInput {
    alignment: u64,
    value: Representation<ReferenceInterpretation>,
    global_origin: Option<jai_jir::GlobalKey>,
}

impl StorageReference {
    /// Observe the original identity and bytes in one transaction. File globals
    /// contribute a binding instead of a copy of their mutable working bytes.
    fn capture_compiler_input(
        &self,
        owner: &MemoryDomain,
        admitted: &BTreeSet<AllocationIdentity>,
        file_targets: &mut BTreeMap<String, jai_jir::GlobalKey>,
    ) -> Result<Option<CapturedInput>, Fault> {
        owner.transact(|tx| {
            let allocation = self.allocation_in(tx)?;
            if allocation.compiler_authority()?.is_some() && !admitted.contains(&self.allocation) {
                return Err(Fault::new(
                    "Compiler data pointer has no allocation in the selected workspace",
                ));
            }
            if let Some(super::SymbolicAllocation::Global(symbol)) = allocation.symbolic() {
                let key = allocation.global_origin().ok_or_else(|| {
                    Fault::new("named file data has no original storage identity")
                })?;
                // Follow the initializer, not an incidental snapshot of a file global.
                record_file_target(file_targets, symbol, key)?;
                return Ok(None);
            }
            let alignment = allocation.alignment;
            let origin = allocation.global_origin().cloned();
            let value = match allocation.symbolic() {
                Some(super::SymbolicAllocation::Compiler {
                    initial: Some(initial),
                    ..
                }) => initial
                    .project(0..initial.len())
                    .map_err(super::representation_fault)?,
                _ => tx.read_capture_value(self, allocation.size)?,
            };
            Ok(Some(CapturedInput {
                alignment,
                value,
                global_origin: origin,
            }))
        })
    }
}

impl FrozenAllocationGraph {
    pub(in crate::machine) fn for_native_output() -> Self {
        Self {
            native_static_edges: Some(Vec::new()),
            ..Self::default()
        }
    }
    pub(in crate::machine) fn take_native_static_edges(&mut self) -> Vec<String> {
        self.native_static_edges
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }
    pub(in crate::machine) fn is_native_output(&self) -> bool {
        self.native_static_edges.is_some()
    }
    pub(crate) fn prepare(
        roots: impl IntoIterator<Item = (CompilerCaptureRoot, Option<jai_jir::SourceSpan>)>,
        file_targets: &mut BTreeMap<String, jai_jir::GlobalKey>,
    ) -> Result<Self, Fault> {
        let mut graph = Self::default();
        let mut pending = roots
            .into_iter()
            .map(|(root, source)| {
                graph.owners.insert(root.memory.identity, root.memory);
                (root.storage, source)
            })
            .collect::<VecDeque<_>>();
        let admitted = pending
            .iter()
            .map(|(root, _)| root.allocation)
            .collect::<BTreeSet<_>>();
        while let Some((reference, source)) = pending.pop_front() {
            let identity = reference.allocation;
            if graph.snapshot.values.contains_key(&identity) {
                continue;
            }
            let root = StorageReference {
                offset: 0,
                ..reference
            };
            let observed = resolve_owner(&graph.owners, &root)
                .and_then(|access| {
                    access.with_owner(|owner| {
                        root.capture_compiler_input(owner, &admitted, file_targets)
                    })
                })
                .map_err(|fault| fault.at_source(source))?;
            let Some(CapturedInput {
                alignment,
                value,
                global_origin,
            }) = observed
            else {
                continue;
            };
            for (reference, _) in value
                .interpretations(0..value.len())
                .map_err(|error| Fault::new(error.to_string()))?
            {
                if let ReferenceInterpretation::Storage(storage) = reference {
                    pending.push_back((storage.clone(), source));
                }
            }
            graph
                .snapshot
                .values
                .insert(identity, FrozenAllocation::Bytes {
                    domain: root.domain,
                    alignment,
                    value,
                    global_origin,
                });
            graph.order.push(identity);
        }
        Ok(graph)
    }

    /// Add observations to this graph without rereading already captured allocations.
    ///
    /// Missing domains remain queued until another genuine root supplies their
    /// route. The caller retains root custody while the graph is incomplete.
    pub(in crate::machine) fn include_retained<'a>(
        &mut self,
        pending: &mut VecDeque<StorageReference>,
        roots: impl IntoIterator<
            Item = (
                Option<&'a MemoryAccess>,
                &'a jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
            ),
        >,
    ) -> Result<(), Fault> {
        for (memory, snapshot) in roots {
            if let Some(memory) = memory {
                self.register_retained_owner(memory.clone());
            }
            for reference in snapshot.references() {
                match &reference.interpretation {
                    ReferenceInterpretation::Storage(storage) => pending.push_back(storage.clone()),
                    ReferenceInterpretation::Type(reference) => self.retain_type_edge(reference),
                    _ => {},
                }
            }
        }
        self.resume_retained(pending)
    }

    pub(in crate::machine) fn register_retained_owner(&mut self, memory: MemoryAccess) {
        self.owners.insert(memory.identity, memory);
    }

    fn retain_type_edge(&mut self, reference: &crate::machine::OwnedTypeReference) {
        let identity = reference.storage.allocation;
        if let std::collections::btree_map::Entry::Vacant(entry) =
            self.snapshot.values.entry(identity)
        {
            entry.insert(FrozenAllocation::TypeRoot(Box::new(reference.clone())));
            self.order.push(identity);
        }
    }

    /// Resume only the edges of this observation, using authentic supplied routes.
    pub(in crate::machine) fn resume_retained(
        &mut self,
        pending: &mut VecDeque<StorageReference>,
    ) -> Result<(), Fault> {
        let mut remaining = pending.len();
        while remaining > 0 {
            let reference = pending.pop_front().expect("pending edge count");
            remaining -= 1;
            if self.snapshot.values.contains_key(&reference.allocation) {
                continue;
            }
            let Some(access) = self.owners.get(&reference.domain) else {
                pending.push_back(reference);
                continue;
            };
            let root = StorageReference {
                offset: 0,
                ..reference
            };
            if let Some(edges) = &mut self.native_static_edges {
                match access.with_owner(|owner| root.static_symbol(owner)) {
                    Ok(Some(symbol)) => {
                        edges.push(symbol);
                        continue;
                    },
                    Ok(None) => {},
                    Err(fault) => {
                        pending.push_front(root);
                        return Err(fault);
                    },
                }
            }
            let nominal = access.with_owner(|owner| {
                let Some(value) = root.allocation(owner, |a| {
                    a.type_value()
                        .and_then(|authority| authority.nominal())
                        .cloned()
                })?
                else {
                    return Ok(None);
                };
                Ok(Some(crate::machine::OwnedTypeReference {
                    storage: root.clone(),
                    value,
                    _custody: owner.retain_type_root(&root)?,
                }))
            });
            match nominal {
                Ok(Some(reference)) => {
                    self.retain_type_edge(&reference);
                    continue;
                },
                Ok(None) => {},
                Err(error) => {
                    pending.push_front(root);
                    return Err(error);
                },
            }
            let observed = access.with_owner(|owner| {
                let (size, alignment, origin) =
                    root.allocation(owner, |a| (a.size, a.alignment, a.global_origin().cloned()))?;
                Ok((alignment, owner.read_capture_value(&root, size)?, origin))
            });
            let (alignment, value, global_origin) = match observed {
                Ok(value) => value,
                Err(error) => {
                    pending.push_front(root);
                    return Err(error);
                },
            };
            let references = match value.interpretations(0..value.len()) {
                Ok(references) => references,
                Err(error) => {
                    pending.push_front(root);
                    return Err(Fault::new(error.to_string()));
                },
            };
            for (reference, _) in references {
                match reference {
                    ReferenceInterpretation::Storage(storage) => {
                        pending.push_back(storage.clone());
                        remaining += 1;
                    },
                    ReferenceInterpretation::Type(reference) => self.retain_type_edge(reference),
                    _ => {},
                }
            }
            self.order.push(root.allocation);
            self.snapshot
                .values
                .insert(root.allocation, FrozenAllocation::Bytes {
                    domain: root.domain,
                    alignment,
                    value,
                    global_origin,
                });
        }
        Ok(())
    }

    pub(crate) fn value(
        &self,
        storage: &StorageReference,
    ) -> Option<&Representation<ReferenceInterpretation>> {
        self.snapshot.value(storage)
    }

    pub(in crate::machine) fn prepared_native_callables(
        &self,
        value: &Representation<ReferenceInterpretation>,
        metadata: &mut Vec<crate::TypeInfoHandle>,
    ) -> Result<Vec<NativeCallableOccurrence>, Fault> {
        prepared_native_callables(self, metadata, value)
    }

    pub(crate) fn compiler_targets(&self) -> Result<RetainedTargets, Fault> {
        let mut result = RetainedTargets::default();
        for index in 0..self.order.len() {
            let Some(value) = self.native_backing(index) else {
                continue;
            };
            result.allocations.insert(self.order[index].value);
            for range in value
                .reference_ranges()
                .map_err(super::representation_fault)?
            {
                let reference = complete_image_reference(value, range, "Compiler data")?;
                result.observe(&self.owners, reference)?;
            }
        }
        Ok(result)
    }

    pub(in crate::machine) fn native_backing_count(&self) -> usize {
        self.order.len()
    }

    pub(in crate::machine) fn native_backing(
        &self,
        index: usize,
    ) -> Option<&Representation<ReferenceInterpretation>> {
        match self.snapshot.values.get(self.order.get(index)?)? {
            FrozenAllocation::Bytes { value, .. } => Some(value),
            FrozenAllocation::TypeRoot(_) => None,
        }
    }

    pub(in crate::machine) fn snapshot(&self) -> &FrozenAllocationSnapshot {
        &self.snapshot
    }

    /// Detach captured lanes and opaque Type-root custody without memory routes.
    pub(in crate::machine) fn detach(self) -> FrozenAllocationSnapshot {
        self.snapshot
    }
}

impl FrozenAllocationSnapshot {
    pub(crate) fn value(
        &self,
        storage: &StorageReference,
    ) -> Option<&Representation<ReferenceInterpretation>> {
        self.values
            .get(&storage.allocation)
            .filter(|entry| entry.domain() == storage.domain)
            .and_then(|entry| match entry {
                FrozenAllocation::Bytes { value, .. } => Some(value),
                FrozenAllocation::TypeRoot(_) => None,
            })
    }

    pub(in crate::machine) fn nominal_type_root(
        &self,
        storage: &StorageReference,
    ) -> Option<&crate::RetainedTypeValue> {
        match self.values.get(&storage.allocation)? {
            FrozenAllocation::TypeRoot(reference) if reference.storage.domain == storage.domain => {
                Some(reference.value())
            },
            _ => None,
        }
    }

    pub(in crate::machine) fn allocation_snapshot(
        &self,
        storage: &StorageReference,
    ) -> Result<Option<FrozenAllocationCapture>, Fault> {
        self.values
            .get(&storage.allocation)
            .filter(|allocation| allocation.domain() == storage.domain)
            .and_then(|allocation| match allocation {
                FrozenAllocation::Bytes {
                    alignment,
                    value,
                    global_origin,
                    ..
                } => Some((alignment, value, global_origin)),
                FrozenAllocation::TypeRoot(_) => None,
            })
            .map(|(alignment, value, global_origin)| {
                let snapshot = value
                    .snapshot()
                    .map_err(|error| Fault::new(error.to_string()))?;
                Ok(FrozenAllocationCapture {
                    alignment: *alignment,
                    snapshot,
                    global_origin: global_origin.clone(),
                })
            })
            .transpose()
    }
}

type PendingCapture<'a> = (
    usize,
    StorageReference,
    crate::machine::ValueLayout<'a>,
    Option<(TypeId, usize)>,
    String,
);
type CapturedShape = (AllocationIdentity, i128, Option<(TypeId, usize)>);

enum ImageWork<'a> {
    Storage(PendingCapture<'a>),
    Detached {
        index: usize,
        value: &'a Representation<ReferenceInterpretation>,
        image: crate::machine::ValueLayout<'a>,
        ty: Option<(TypeId, usize)>,
        source_root: String,
        owner: Option<MemoryAccess>,
    },
    Ordinary {
        index: usize,
        value: OrdinaryImageValue,
    },
}

#[derive(Clone, Copy)]
enum PointerBasis {
    RootRelative,
    AllocationRelative,
}

mod observation;
use observation::AllocationObservation;

/// Symbolic targets reached through final storage, before the native image
/// is sealed. Keep original issuers until lowering selects their counterparts.
#[derive(Default)]
pub struct RetainedTargets {
    /// Storage encoded through retained edges, including interior aliases.
    pub allocations: BTreeSet<jai_semantic_model::AllocationIdentity>,
    pub files: BTreeMap<String, jai_jir::GlobalKey>,
    pub metadata: Vec<crate::TypeInfoHandle>,
    /// Type values name a reserved root before any descriptor read in CTFE.
    pub nominal_types: Vec<TypeInfoSource>,
    pub certificates: Vec<jai_jir::CertifiedDataReference>,
    pub foreign: Vec<std::sync::Arc<jai_semantic_model::SelectedForeignProvider>>,
}

impl RetainedTargets {
    fn observe(
        &mut self,
        owners: &BTreeMap<MemoryIdentity, MemoryAccess>,
        reference: &ReferenceInterpretation,
    ) -> Result<(), Fault> {
        if let ReferenceInterpretation::Type(reference) = reference {
            let authority = type_authority(owners, reference)?;
            if authority.pending_nominal().is_some() {
                self.nominal_types.push(authority.source());
            } else {
                self.metadata.push(
                    authority
                        .reflection_handle()
                        .ok_or_else(|| Fault::reflection_required(&reference.value))?,
                );
            }
        } else if let Some(handle) = retained_metadata(owners, reference)? {
            self.metadata.push(handle);
        } else if let ReferenceInterpretation::Procedure(procedure) = reference {
            // A VM-only provider can execute this value, but native selection
            // must not mistake it for a static site with the same callable ID.
            let certificate = procedure
                .product()
                .relocation_certificate()?
                .ok_or_else(|| {
                    Fault::new("a retained procedure has no original certified program")
                })?;
            self.certificates.push(certificate);
        } else if let ReferenceInterpretation::ForeignProcedure(foreign) = reference {
            self.foreign.push(foreign.provider.clone());
        }
        Ok(())
    }
}

/// Discovery uses the same typed storage queue without emitting image bytes
/// or relocations. File pointers end the walk at their declared identity.
pub(crate) enum StaticBinding<'a> {
    Emit(&'a dyn Fn(&str) -> bool),
    Discover(&'a mut RetainedTargets),
}

impl StaticBinding<'_> {
    fn bound(&mut self, symbol: &str, key: Option<&jai_jir::GlobalKey>) -> Result<bool, Fault> {
        match self {
            Self::Emit(bound) => Ok(bound(symbol)),
            Self::Discover(targets) => {
                if let Some(key) = key {
                    record_file_target(&mut targets.files, symbol, key)?;
                }
                Ok(true)
            },
        }
    }
}

// Equal contents may differ in placement evidence on identical pointers.
// Only disagreements need a side entry while choosing a single initializer.
#[derive(Default)]
struct SharedPhases(BTreeMap<(AllocationIdentity, i128), u64>);

impl SharedPhases {
    fn alignment(&self, storage: &StorageReference, size: u64) -> u64 {
        let mut alignment = storage.carrier_align();
        if !self.0.is_empty()
            && let Some(&shared) = self.0.get(&(storage.allocation, storage.offset))
        {
            alignment = alignment.max(shared);
        }
        // A live element or header may have a different phase from the
        // aligned pointer. Imported carriers need not have an aligned point
        // in their extent at all. Only the surviving alias must be in range.
        if storage.offset >= 0 && storage.offset <= i128::from(size) {
            alignment
        } else {
            1
        }
    }
}

struct Capture<'a> {
    shared_phases: SharedPhases,
    needs_repack: bool,
    // Named storage can be the backing of an aligned custom allocator. Its
    // declared initializer owns the bytes; only the placement follows the VM.
    named_phases: BTreeMap<String, (StorageReference, u64)>,
    image: DataImage,
    allocations: BTreeMap<AllocationIdentity, usize>,
    pending: VecDeque<ImageWork<'a>>,
    shapes: BTreeSet<CapturedShape>,
    // Whether the first observation had native lanes that further views
    // may prove. A private byte alias never needs another read.
    encoded: BTreeMap<usize, bool>,
    relocation_slots: BTreeMap<(usize, usize), usize>,
    callable_certificates: CallableCertificates,
    namespace: String,
    metadata_projection: MetadataProjection,
    frozen: [Option<&'a FrozenAllocationGraph>; 2],
    binding: StaticBinding<'a>,
    owners: BTreeMap<MemoryIdentity, MemoryAccess>,
    backings: BTreeMap<String, ImageBacking<'a>>,
    prebound_symbols: BTreeMap<AllocationIdentity, String>,
    prepared_roots: BTreeMap<String, usize>,
    prepared_backings: BTreeMap<AllocationIdentity, usize>,
    prepared_allocations: BTreeMap<usize, [Option<crate::machine::NativeCallableSite>; 2]>,
    prepared_sites: PreparedCallableSites,
    snapshots: BTreeMap<usize, AllocationObservation<'a>>,
    deferred_globals: BTreeMap<AllocationIdentity, Vec<(&'a str, &'a MachineValue)>>,
    routes: BTreeMap<String, (String, i64)>,
}

fn type_authority(
    owners: &BTreeMap<MemoryIdentity, MemoryAccess>,
    reference: &crate::machine::OwnedTypeReference,
) -> Result<super::TypeValueAuthority, Fault> {
    let authority = resolve_owner(owners, &reference.storage)?
        .with_owner(|owner| Ok(reference.storage.type_value_authority(owner)))?
        .ok_or_else(|| Fault::new("retained Type root lost its original authority"))?;
    if authority.source().ty != reference.value.reference()
        || authority.target() != reference.value.target()
    {
        return Err(Fault::new(
            "retained Type root has another denotation or target",
        ));
    }
    Ok(authority)
}

fn resolve_owner<'a>(
    owners: &'a BTreeMap<MemoryIdentity, MemoryAccess>,
    reference: &StorageReference,
) -> Result<&'a MemoryAccess, Fault> {
    owners
        .get(&reference.domain)
        .ok_or_else(|| Fault::new("retained allocation memory has expired"))
}

pub(in crate::machine) fn procedure_dependencies(
    memory: &MemoryAccess,
    value: &Representation<ReferenceInterpretation>,
) -> Result<Vec<jai_jir::CertifiedDataReference>, Fault> {
    placed_dependencies(memory, value, None, |_, _| {})
}

/// Traverse ordinary allocations. A File pointer carries the allocation's
/// original declaration; when closing file inputs its initializer, not an
/// incidental current memory snapshot, owns the next edge.
pub(in crate::machine) fn placed_dependencies(
    memory: &MemoryAccess,
    value: &Representation<ReferenceInterpretation>,
    mut files: Option<&mut BTreeSet<jai_jir::GlobalKey>>,
    mut backing_slot: impl FnMut(
        (jai_semantic_model::AllocationIdentity, usize),
        jai_jir::CertifiedDataReference,
    ),
) -> Result<Vec<jai_jir::CertifiedDataReference>, Fault> {
    let mut pending = vec![(
        None,
        value
            .project(0..value.len())
            .map_err(|error| Fault::new(error.to_string()))?,
    )];
    let mut visited = BTreeSet::new();
    let mut dependencies = Vec::new();
    while let Some((allocation, value)) = pending.pop() {
        if let Some(allocation) = allocation
            && files.is_some()
        {
            for range in value
                .reference_ranges()
                .map_err(|error| Fault::new(error.to_string()))?
            {
                // Match the native encoder's complete pointer lane, not the
                // deduplicated interpretations in the snapshot's reference table.
                if let Ok(ReferenceInterpretation::Procedure(reference)) =
                    complete_image_reference(&value, range.clone(), "file initializer backing")
                    && let Some(certificate) = reference.product().relocation_certificate()?
                {
                    backing_slot((allocation, range.start), certificate);
                }
            }
        }
        let snapshot = value
            .snapshot()
            .map_err(|error| Fault::new(error.to_string()))?;
        for reference in snapshot.references() {
            match &reference.interpretation {
                ReferenceInterpretation::Procedure(reference) => {
                    let dependency = reference.product().certified_reference()?;
                    if !dependencies.contains(&dependency) {
                        dependencies.push(dependency);
                    }
                },
                r @ (ReferenceInterpretation::Storage(_)
                | ReferenceInterpretation::Reflection(_)) => {
                    let storage = r.storage().expect("storage-backed reference");
                    if !visited.insert((storage.domain, storage.allocation)) {
                        continue;
                    }
                    if storage.domain != memory.identity {
                        return Err(Fault::new(
                            "a data callable dependency has no retained memory owner",
                        ));
                    }
                    let root = StorageReference {
                        offset: 0,
                        ..storage.clone()
                    };
                    if let Some(next) = memory.with_owner(|owner| {
                        let (size, origin) =
                            root.allocation(owner, |a| (a.size, a.global_origin().cloned()))?;
                        if let Some(files) = files.as_deref_mut()
                            && let Some(key @ jai_jir::GlobalKey::File { .. }) = origin
                        {
                            files.insert(key);
                            return Ok(None);
                        }
                        owner.read_capture_value(&root, size).map(Some)
                    })? {
                        pending.push((Some(root.allocation.value), next));
                    }
                },
                _ => {},
            }
        }
    }
    Ok(dependencies)
}

fn record_file_target(
    targets: &mut BTreeMap<String, jai_jir::GlobalKey>,
    symbol: &str,
    key: &jai_jir::GlobalKey,
) -> Result<(), Fault> {
    if let Some(previous) = targets.get(symbol) {
        if previous != key {
            return Err(Fault::new(
                "named file data has competing storage identities",
            ));
        }
    } else {
        targets.insert(symbol.to_owned(), key.clone());
    }
    Ok(())
}

impl MachineValue {
    /// Project symbolic edges from the final values of retained globals. Walk
    /// private backing through the same typed slots as emission (including any
    /// foreign writes), but never follow a file pointer into its working bytes.
    pub fn retained_targets<'a>(
        values: impl IntoIterator<Item = (&'a str, &'a Self)>,
        literals: impl IntoIterator<Item = (&'a str, TypeId, &'a crate::machine::LiteralPlacement)>,
        stores: &jai_semantic_model::SemanticStoresBuilder,
        target: jai_semantic_model::TargetSpec,
    ) -> Result<RetainedTargets, crate::DataImageError> {
        let discover = || -> Result<_, Fault> {
            let mut roots = Vec::new();
            for (symbol, value) in values {
                let projection = value.projection();
                let bytes = projection.representation();
                if !bytes
                    .has_foreign_origin(0..bytes.len())
                    .map_err(super::representation_fault)?
                    && !bytes
                        .interpretations(0..bytes.len())
                        .map_err(super::representation_fault)?
                        .any(|(reference, _)| {
                            matches!(
                                reference,
                                ReferenceInterpretation::Storage(_)
                                    | ReferenceInterpretation::Type(_)
                                    | ReferenceInterpretation::Reflection(_)
                                    | ReferenceInterpretation::Procedure(_)
                                    | ReferenceInterpretation::ForeignProcedure(_)
                            )
                        })
                {
                    continue;
                }
                roots.push(RetainedImageRoot {
                    symbol,
                    ty: projection.ty(),
                    alignment: 1,
                    value: RetainedImageValue::Machine(value),
                });
            }
            let mut order: Vec<_> = roots.iter().map(OrderedImageRoot::Retained).collect();
            let image = crate::machine::ValueLayout {
                types: &stores.types,
                aggregates: &stores.aggregates,
                constants: &stores.constants,
                target: &target,
            };
            let mut layouts = jai_semantic_model::LayoutStore::new();
            for (symbol, ty, placement) in literals {
                if !placement.retained {
                    return Err(Fault::new(
                        "file target discovery requires a retained literal",
                    ));
                }
                let layout = layouts
                    .layout_of(image.types, image.aggregates, ty, &target)
                    .map_err(Fault::layout)?;
                let layout = layouts.get(layout).expect("computed literal layout");
                order.push(OrderedImageRoot::Ordinary {
                    value: OrdinaryImageValue {
                        symbol: symbol.to_owned(),
                        alignment: layout.align,
                        size: layout.size,
                        kind: OrdinaryImageKind::Value(ty),
                    },
                    ty: Some(ty),
                    literal: Some((placement, &image)),
                });
            }
            let mut targets = RetainedTargets::default();
            if !order.is_empty() {
                capture_retained(
                    order,
                    None,
                    StaticBinding::Discover(&mut targets),
                    MetadataProjection::SameUniverse,
                )?;
            }
            Ok(targets)
        };
        discover().map_err(|fault| crate::DataImageError::retained(fault, target))
    }
}

#[cfg(test)]
pub(crate) fn capture_data_image<'a>(
    roots: &'a [RetainedImageRoot<'a>],
    allocation_roots: &'a [RetainedAllocationRoot<'a>],
    frozen: Option<&'a FrozenAllocationGraph>,
    bound_symbols: BTreeSet<String>,
    metadata_projection: MetadataProjection,
) -> Result<CapturedDataImage, Fault> {
    let order = allocation_roots
        .iter()
        .map(OrderedImageRoot::Allocation)
        .chain(roots.iter().map(OrderedImageRoot::Retained))
        .collect();
    capture_retained(
        order,
        frozen,
        StaticBinding::Emit(&|symbol| bound_symbols.contains(symbol)),
        metadata_projection,
    )
}

fn capture_retained<'a>(
    order: Vec<OrderedImageRoot<'a>>,
    frozen: Option<&'a FrozenAllocationGraph>,
    binding: StaticBinding<'a>,
    metadata_projection: MetadataProjection,
) -> Result<CapturedDataImage, Fault> {
    capture_data_image_ordered(
        order,
        BTreeMap::new(),
        [frozen, None],
        BTreeMap::new(),
        binding,
        metadata_projection,
        |_, _, _| -> Result<(), std::convert::Infallible> {
            unreachable!("retained-only capture has no ordinary work")
        },
    )
    .map_err(|error| match error {
        ImageCaptureError::Storage(error) => error,
        ImageCaptureError::Ordinary(never) => match never {},
    })
}

/// Emit selected ordinary, retained and Compiler roots through one work queue.
pub(crate) fn capture_data_image_ordered<'a, E>(
    roots: Vec<OrderedImageRoot<'a>>,
    backings: BTreeMap<String, ImageBacking<'a>>,
    frozen: [Option<&'a FrozenAllocationGraph>; 2],
    prepared_roots: BTreeMap<String, usize>,
    binding: StaticBinding<'a>,
    metadata_projection: MetadataProjection,
    mut encode_ordinary: impl FnMut(&mut DataImage, &OrdinaryImageValue, usize) -> Result<(), E>,
) -> Result<CapturedDataImage, ImageCaptureError<E>> {
    let mut owners = BTreeMap::new();
    let mut shared_phases = SharedPhases::default();
    if let [Some(compiler), Some(prepared)] = frozen {
        for (identity, original) in &prepared.snapshot.values {
            if let Some(registered) = compiler.snapshot.values.get(identity) {
                observation::reconcile_backing(registered, original, &mut shared_phases)?;
            }
        }
    }
    for graph in frozen.iter().flatten() {
        owners.extend(
            graph
                .owners
                .iter()
                .map(|(identity, owner)| (*identity, owner.clone())),
        );
    }
    let mut prebound_symbols = BTreeMap::new();
    for root in &roots {
        if let OrderedImageRoot::Allocation(root) = root {
            prebound_symbols
                .entry(root.storage.allocation)
                .or_insert_with(|| root.symbol.to_owned());
        }
        let OrderedImageRoot::Retained(root) = root else {
            continue;
        };
        let owner = match &root.value {
            RetainedImageValue::Machine(value) => Some(value.projection().memory().clone()),
            RetainedImageValue::Argument { value, .. } => value.memory(),
        };
        if let Some(owner) = owner {
            owners.insert(owner.identity, owner);
        }
    }
    let mut deferred_globals = BTreeMap::<_, Vec<_>>::new();
    for backing in backings.values() {
        let ImageBacking::Retained(root) = backing else {
            continue;
        };
        // A retained Any payload is reached by symbol later. Its allocation
        // can also be demanded first by a pointer. Index the route, but do
        // not observe or compare an undemanded backing's contents.
        if let RetainedImageValue::Machine(value) = &root.value
            && value.projection().global_key().is_some()
            && let Some(storage) = value.projection().storage()
        {
            deferred_globals
                .entry(storage.allocation)
                .or_default()
                .push((root.symbol, *value));
        }
        let owner = match &root.value {
            RetainedImageValue::Machine(value) => Some(value.projection().memory().clone()),
            RetainedImageValue::Argument { value, .. } => value.memory(),
        };
        if let Some(owner) = owner {
            owners.insert(owner.identity, owner);
        }
    }
    let mut capture = Capture {
        shared_phases,
        needs_repack: false,
        named_phases: BTreeMap::new(),
        image: DataImage {
            bytes: Vec::new(),
            allocations: Vec::new(),
            roots: Vec::new(),
            relocations: Vec::new(),
        },
        allocations: BTreeMap::new(),
        pending: VecDeque::new(),
        shapes: BTreeSet::new(),
        encoded: BTreeMap::new(),
        relocation_slots: BTreeMap::new(),
        callable_certificates: BTreeMap::new(),
        namespace: roots
            .first()
            .map(|root| match root {
                OrderedImageRoot::Retained(root) => root.symbol,
                OrderedImageRoot::Allocation(root) => root.symbol,
                OrderedImageRoot::Ordinary { value, .. } => value.symbol.as_str(),
            })
            .unwrap_or("")
            .to_owned(),
        metadata_projection,
        frozen,
        binding,
        owners,
        backings,
        prebound_symbols,
        prepared_roots,
        prepared_backings: frozen[1]
            .into_iter()
            .flat_map(|graph| {
                graph
                    .order
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(ordinal, key)| (key, ordinal))
            })
            .collect(),
        prepared_allocations: BTreeMap::new(),
        prepared_sites: BTreeMap::new(),
        snapshots: BTreeMap::new(),
        deferred_globals,
        routes: BTreeMap::new(),
    };
    // Bind every addressable root before walking edges, including backward edges.
    let mut aliases = Vec::new();
    for root in roots {
        let root = match root {
            OrderedImageRoot::Allocation(root) => {
                let owner = resolve_owner(&capture.owners, root.storage)?.clone();
                let alignment =
                    owner.with_owner(|owner| root.storage.allocation(owner, |a| a.alignment))?;
                let index = capture.admit(
                    root.storage,
                    Some(root.symbol),
                    alignment,
                    root.image,
                    root.ty,
                    root.symbol,
                )?;
                capture
                    .snapshots
                    .entry(index)
                    .or_insert(AllocationObservation::Backing(root.value));
                capture.record_route(root.symbol, index, root.storage.offset)?;
                continue;
            },
            OrderedImageRoot::Ordinary { value, literal, ty } => {
                let index = capture.allocate(
                    value.symbol.clone(),
                    value.size,
                    value.alignment,
                    DataImageAllocationOrigin::ImageOwned,
                    None,
                )?;
                if let Some(ty) = ty {
                    capture.image.roots.push(DataImageRoot {
                        one_past: false,
                        symbol: value.symbol.clone(),
                        ty,
                        offset: capture.image.allocations[index].offset,
                    });
                }
                if let Some((placement, image)) = literal {
                    let storage = &placement.storage;
                    placement.owner.with_owner(|owner| {
                        let invalid = storage.allocation(owner, |source| {
                            source.symbolic().is_some()
                                || source.size != value.size.max(1)
                                || source.alignment < value.alignment
                        })?;
                        if invalid {
                            return Err(Fault::new(
                                "literal placement does not match the selected storage",
                            ));
                        }
                        capture.preserve_phase(index, storage, storage.carrier_align());
                        Ok(())
                    })?;
                    if storage.offset != 0
                        || capture
                            .allocations
                            .insert(storage.allocation, index)
                            .is_some()
                    {
                        return Err(Fault::new(
                            "literal placement is not a unique allocation base",
                        )
                        .into());
                    }
                    if placement.retained {
                        // The saved descriptor itself was not read during CTFE,
                        // but its initial backing may have changed through an alias.
                        capture
                            .owners
                            .insert(placement.owner.identity, placement.owner.clone());
                        capture.pending.push_back(ImageWork::Storage((
                            index,
                            storage.clone(),
                            *image,
                            ty.map(|ty| (ty, 1)),
                            value.symbol,
                        )));
                    } else {
                        aliases.push(index);
                    }
                } else {
                    capture
                        .pending
                        .push_back(ImageWork::Ordinary { index, value });
                }
                continue;
            },
            OrderedImageRoot::Retained(root) => root,
        };
        let (index, offset) = capture.admit_retained(root)?;
        let owner = &capture.image.allocations[index];
        capture.image.roots.push(DataImageRoot {
            one_past: offset == owner.offset + owner.size,
            symbol: root.symbol.to_owned(),
            ty: root.ty,
            offset,
        });
    }
    while let Some(work) = capture.pending.pop_front() {
        match work {
            ImageWork::Storage((index, reference, image, ty, source_root)) => {
                if let StaticBinding::Discover(targets) = &mut capture.binding {
                    targets.allocations.insert(reference.value_key().allocation);
                }
                let start = capture.image.relocations.len();
                let access = resolve_owner(&capture.owners, &reference)?.clone();
                access.with_owner(|owner| {
                    capture.encode(index, image, ty, &source_root, CaptureInput::Storage {
                        reference: &reference,
                        owner,
                    })
                })?;
                capture.admit_edges(start, PointerBasis::AllocationRelative)?;
            },
            ImageWork::Detached {
                index,
                value,
                image,
                ty,
                source_root,
                owner,
            } => {
                let start = capture.image.relocations.len();
                let mut encode = |owner: Option<&MemoryDomain>| {
                    capture.encode(index, image, ty, &source_root, CaptureInput::Detached {
                        value,
                        owner,
                    })
                };
                if let Some(owner) = owner {
                    owner.with_owner(|owner| encode(Some(owner)))?;
                } else {
                    encode(None)?;
                }
                capture.admit_edges(start, PointerBasis::AllocationRelative)?;
            },
            ImageWork::Ordinary { index, value } => {
                let start = capture.image.relocations.len();
                encode_ordinary(&mut capture.image, &value, index)
                    .map_err(ImageCaptureError::Ordinary)?;
                capture.admit_edges(start, PointerBasis::RootRelative)?;
            },
        }
    }
    // A placement not selected directly must be reached through a retained
    // pointer. Never emit zero bytes if discovery and capture disagree.
    if aliases
        .iter()
        .any(|index| !capture.encoded.contains_key(index))
    {
        return Err(Fault::new("retained literal lost its storage edge").into());
    }
    capture.place_interior_views()?;
    Ok(CapturedDataImage {
        image: capture.image,
        callable_certificates: capture.callable_certificates,
        prepared_sites: capture.prepared_sites,
    })
}

enum CaptureInput<'a> {
    Storage {
        reference: &'a StorageReference,
        owner: &'a MemoryDomain,
    },
    Detached {
        value: &'a Representation<ReferenceInterpretation>,
        owner: Option<&'a MemoryDomain>,
    },
}

/// The selected span is relative to the observation being interpreted. The
/// first observation includes the full allocation; later ones only this span.
struct RetainedView<'image, 'store> {
    layout: ForeignLayout<'image, 'store>,
    span: Range<usize>,
    plain: bool,
}

impl<'image, 'store> RetainedView<'image, 'store> {
    fn new(
        image: crate::machine::ValueLayout<'image>,
        layouts: &'store mut jai_semantic_model::LayoutStore,
        ty: TypeId,
        count: usize,
        offset: i128,
    ) -> Result<Self, Fault> {
        let layout = ForeignLayout::new(image, layouts, ty)?;
        let start = usize::try_from(offset)
            .map_err(|_| Fault::new("retained typed view has a negative offset"))?;
        let end = layout
            .size()
            .checked_mul(count)
            .and_then(|len| start.checked_add(len))
            .ok_or_else(|| Fault::new("retained typed view extent overflows"))?;
        Ok(Self {
            layout,
            span: start..end,
            plain: image.is_plain_storage(ty),
        })
    }

    /// Only a whole pointer slot within one selected element can describe
    /// its pointee. Other references still participate in relocation checks.
    fn pointee(
        &mut self,
        value: &Representation<ReferenceInterpretation>,
        slot: &Range<usize>,
    ) -> Result<Option<(TypeId, usize)>, Fault> {
        if self.plain
            || self.span.is_empty()
            || slot.start < self.span.start
            || slot.end > self.span.end
        {
            return Ok(None);
        }
        let stride = self.layout.size();
        let within = (slot.start - self.span.start) % stride;
        if slot.len() > stride - within {
            return Ok(None);
        }
        let at = slot.start - within;
        let element = value
            .project(at..at + stride)
            .map_err(super::representation_fault)?;
        let relative = within..within + slot.len();
        let Some(field) = self
            .layout
            .pointer_fields(&element)?
            .into_iter()
            .find(|field| field.range == relative)
        else {
            return Ok(None);
        };
        let count = if let Some(offset) = field.count_offset {
            let count = crate::machine::constants::descriptor_extent(&element, offset)
                .map_err(crate::machine::constants::DescriptorExtentError::into_fault)?;
            usize::try_from(count)
                .map_err(|_| Fault::new("retained descriptor count is not addressable"))?
        } else {
            1
        };
        Ok(field.target.pointee().map(|ty| (ty, count)))
    }

    /// # Safety
    /// Native fields of each selected element must be initialized and
    /// synchronized. The layout, not the backing's size, selects these fields.
    unsafe fn interpret(
        &mut self,
        value: &mut Representation<ReferenceInterpretation>,
        owner: &MemoryDomain,
    ) -> Result<(), Fault> {
        if self.plain {
            // SAFETY: this span is composed entirely of active scalar lanes.
            return unsafe { value.initialize_foreign_lanes(self.span.clone()) }
                .map_err(super::representation_fault);
        }
        let stride = self.layout.size();
        for offset in self.span.clone().step_by(stride) {
            let mut part = value
                .project(offset..offset + stride)
                .map_err(super::representation_fault)?;
            // SAFETY: this element has exactly the declared layout and is
            // covered by the caller's initialized native field proof.
            unsafe { interpret_native_view(&mut self.layout, &mut part, owner)? };
            drop(
                value
                    .replace(offset..offset + stride, &part, 0..stride)
                    .map_err(super::representation_fault)?,
            );
        }
        Ok(())
    }
}

impl<'a> Capture<'a> {
    /// An alias seen late in the graph can require stronger alignment than
    /// the first edge did. Finalize only after that graph is closed. Keep
    /// allocation order, identity, extent and every relative addend intact.
    fn place_interior_views(&mut self) -> Result<(), Fault> {
        // An open fragment can also reference symbols defined in another
        // image. Only constrain definitions that this capture actually owns.
        if !self.named_phases.is_empty() {
            for index in 0..self.image.allocations.len() {
                let symbol = &self.image.allocations[index].symbol;
                if let Some((storage, alignment)) = self.named_phases.remove(symbol) {
                    self.preserve_phase(index, &storage, alignment);
                    if self.named_phases.is_empty() {
                        break;
                    }
                }
            }
        }
        if !self.needs_repack {
            return Ok(());
        }
        let image = &mut self.image;
        let mut end = 0u64;
        let mut shifts = Vec::with_capacity(image.allocations.len());
        for allocation in &image.allocations {
            let start = allocation
                .place_after(end)
                .ok_or_else(|| Fault::new("retained view alignment overflows"))?;
            end = start
                .checked_add(allocation.size)
                .filter(|&n| n <= isize::MAX as u64)
                .ok_or_else(|| Fault::new("retained view extent overflows"))?;
            // Tight placement under stricter constraints cannot move any
            // allocation left, so the existing byte buffer suffices.
            shifts.push(
                start
                    .checked_sub(allocation.offset)
                    .ok_or_else(|| Fault::new("invalid retained allocation order"))?,
            );
        }
        let allocations = &image.allocations;
        let shift_at = |offset| -> Result<u64, Fault> {
            let next = allocations.partition_point(|a| a.offset <= offset);
            next.checked_sub(1)
                .map(|i| shifts[i])
                .ok_or_else(|| Fault::new("retained image site has no allocation"))
        };
        for root in &mut image.roots {
            let anchor = root
                .anchor()
                .ok_or_else(|| Fault::new("invalid retained root"))?;
            root.offset += shift_at(anchor)?;
        }
        for relocation in &mut image.relocations {
            relocation.offset += shift_at(relocation.offset)?;
        }
        let end = end as usize;
        jai_memory::metadata_allocation(image.bytes.try_reserve(end - image.bytes.len()));
        image.bytes.resize(end, 0);
        for (allocation, shift) in image.allocations.iter_mut().zip(shifts).rev() {
            if shift != 0 {
                let old = allocation.offset as usize;
                allocation.offset += shift;
                image.bytes.copy_within(
                    old..old + allocation.size as usize,
                    allocation.offset as usize,
                );
            }
        }
        // Padding can contain obsolete copies of initialized data after a move.
        let mut previous = 0;
        for allocation in &image.allocations {
            image.bytes[previous..allocation.offset as usize].fill(0);
            previous = (allocation.offset + allocation.size) as usize;
        }
        Ok(())
    }

    // All actually aligned views of a live generation share one witness:
    // the VM allocation base modulo the strongest requested power of two.
    // Do not infer a requirement from accidental low zero bits of the address.
    fn preserve_phase(&mut self, index: usize, storage: &StorageReference, alignment: u64) {
        let allocation = &mut self.image.allocations[index];
        if alignment > allocation.carrier_alignment()
            && matches!(self.binding, StaticBinding::Emit(_))
        {
            let residue = storage.allocation.address & (alignment - 1);
            allocation.carrier = Some((alignment, residue));
            self.needs_repack |= allocation.offset & (alignment - 1) != residue;
        }
    }

    fn admit_retained(&mut self, root: &'a RetainedImageRoot<'a>) -> Result<(usize, u64), Fault> {
        let (projection, value, image, ty, memory) = match &root.value {
            RetainedImageValue::Machine(value) => {
                let projection = value.projection();
                (
                    Some(projection),
                    projection.representation(),
                    projection.image().into(),
                    projection.ty(),
                    Some(projection.memory().clone()),
                )
            },
            RetainedImageValue::Argument { value, image } => (
                None,
                value.representation(),
                *image,
                root.ty,
                value.memory(),
            ),
        };
        if let Some((projection, reference)) = projection
            .and_then(|projection| projection.storage().map(|storage| (projection, storage)))
        {
            if reference.domain != projection.memory().identity {
                return Err(Fault::new(
                    "a retained root belongs to another memory domain",
                ));
            }
            let index = self.admit(
                &reference,
                Some(root.symbol),
                root.alignment,
                image,
                Some((ty, 1)),
                root.symbol,
            )?;
            if let RetainedImageValue::Machine(value) = &root.value {
                let owner = projection.memory().clone();
                owner.with_owner(|owner| {
                    self.select_global(index, root.symbol, value, &reference, owner)
                })?;
            }
            self.snapshots.entry(index).or_insert_with(|| {
                AllocationObservation::Backing(
                    self.frozen
                        .iter()
                        .flatten()
                        .find_map(|graph| graph.value(&reference))
                        .unwrap_or(value),
                )
            });
            let offset = self.image.allocations[index]
                .offset
                .checked_add(
                    u64::try_from(reference.offset)
                        .map_err(|_| Fault::new("a retained root has a negative storage offset"))?,
                )
                .ok_or_else(|| Fault::new("a retained root offset overflows"))?;
            self.record_route(root.symbol, index, reference.offset)?;
            Ok((index, offset))
        } else {
            let index = self.allocate(
                root.symbol.to_owned(),
                value.len() as u64,
                root.alignment,
                DataImageAllocationOrigin::ImageOwned,
                None,
            )?;
            if let Some(&ordinal) = self.prepared_roots.get(root.symbol) {
                self.prepared_allocations.insert(index, [
                    Some(crate::machine::NativeCallableSite::Root(ordinal)),
                    None,
                ]);
            }
            self.pending.push_back(ImageWork::Detached {
                index,
                value,
                image,
                ty: Some((ty, 1)),
                source_root: root.symbol.to_owned(),
                owner: memory,
            });
            Ok((index, self.image.allocations[index].offset))
        }
    }

    fn record_route(&mut self, symbol: &str, index: usize, offset: i128) -> Result<(), Fault> {
        let offset = i64::try_from(offset)
            .map_err(|_| Fault::new("retained root displacement overflows"))?;
        let target = self.image.allocations[index].symbol.clone();
        if symbol != target || offset != 0 {
            self.routes.insert(symbol.to_owned(), (target, offset));
        }
        Ok(())
    }

    fn admit_edges(&mut self, start: usize, basis: PointerBasis) -> Result<(), Fault> {
        for index in start..self.image.relocations.len() {
            let DataImageRelocationTarget::Allocation(symbol) =
                &self.image.relocations[index].target
            else {
                continue;
            };
            let symbol = symbol.clone();
            if let Some(backing) = self.backings.remove(&symbol) {
                match backing {
                    ImageBacking::Ordinary(backing) => {
                        let allocation = self.allocate(
                            backing.symbol.clone(),
                            backing.size,
                            backing.alignment,
                            DataImageAllocationOrigin::ImageOwned,
                            None,
                        )?;
                        self.pending.push_back(ImageWork::Ordinary {
                            index: allocation,
                            value: backing,
                        });
                    },
                    ImageBacking::Retained(root) => {
                        self.admit_retained(root)?;
                    },
                }
            }
            if let Some((target, displacement)) = self.routes.get(&symbol) {
                let relocation = &mut self.image.relocations[index];
                if matches!(basis, PointerBasis::RootRelative) {
                    relocation.addend = relocation
                        .addend
                        .checked_add(*displacement)
                        .ok_or_else(|| Fault::new("ordinary pointer displacement overflows"))?;
                }
                relocation.target = DataImageRelocationTarget::Allocation(target.clone());
            }
        }
        Ok(())
    }

    fn metadata_target(
        &self,
        record: &crate::TypeInfoHandle,
        suffix: &str,
    ) -> Result<String, Fault> {
        let id = if record.is_image() {
            record.id()
        } else {
            match &self.metadata_projection {
                MetadataProjection::SameUniverse => record.id(),
                MetadataProjection::Remapped(bindings) => {
                    let source = record
                        .local_record()
                        .ok_or_else(|| Fault::new("retained metadata has no source record"))?
                        .source;
                    *bindings
                        .get(&RetainedMetadata::Issued(source, record.id()))
                        .ok_or_else(|| Fault::new("retained metadata has no target binding"))?
                },
            }
        };
        Ok(format!("{}{suffix}", id.image_symbol()))
    }

    fn allocate(
        &mut self,
        symbol: String,
        size: u64,
        alignment: u64,
        origin: DataImageAllocationOrigin,
        carrier: Option<(u64, u64)>,
    ) -> Result<usize, Fault> {
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(Fault::new("retained allocation has an invalid alignment"));
        }
        let size = size.max(1);
        let mut allocation = DataImageAllocation {
            symbol,
            offset: 0,
            size,
            align: alignment,
            carrier,
            origin,
        };
        let offset = allocation
            .place_after(self.image.bytes.len() as u64)
            .ok_or_else(|| Fault::new("retained allocation alignment overflows"))?;
        let end = offset
            .checked_add(size)
            .and_then(|end| usize::try_from(end).ok())
            .filter(|end| *end <= isize::MAX as usize)
            .ok_or_else(|| Fault::new("retained allocation extent is not addressable"))?;
        if matches!(self.binding, StaticBinding::Emit(_)) {
            jai_memory::metadata_allocation(
                self.image.bytes.try_reserve(end - self.image.bytes.len()),
            );
            self.image.bytes.resize(end, 0);
        }
        let index = self.image.allocations.len();
        allocation.offset = offset;
        self.image.allocations.push(allocation);
        Ok(index)
    }

    fn admit(
        &mut self,
        reference: &StorageReference,
        symbol: Option<&str>,
        alignment: u64,
        image: crate::machine::ValueLayout<'a>,
        ty: Option<(TypeId, usize)>,
        source_root: &str,
    ) -> Result<usize, Fault> {
        let access = resolve_owner(&self.owners, reference)?.clone();
        access.with_owner(|owner| {
            if !reference.is_live(owner) {
                return Err(Fault::new("retained reference names an expired allocation"));
            }
            reference.compiler_authority(owner)?;
            if !alignment.is_power_of_two() || !reference.address().is_multiple_of(alignment) {
                return Err(Fault::new("retained root has invalid alignment"));
            }
            let identity = reference.allocation;
            if let Some(&index) = self.allocations.get(&identity) {
                let size = self.image.allocations[index].size;
                let modulus = alignment.max(self.shared_phases.alignment(reference, size));
                // Do this even if the identical shape was visited through a
                // raw alias before the stronger pointer arrived.
                self.preserve_phase(index, reference, modulus);
                if self.shapes.insert((identity, reference.offset, ty)) {
                    self.pending.push_back(ImageWork::Storage((
                        index,
                        reference.clone(),
                        image,
                        ty,
                        source_root.into(),
                    )));
                }
                return Ok(index);
            }
            if symbol.is_none() && reference.static_symbol(owner)?.is_some() {
                return Err(Fault::new(
                    "static data has no exact binding in this native capture",
                ));
            }
            let symbol = self
                .prebound_symbols
                .get(&identity)
                .cloned()
                .or_else(|| symbol.filter(|_| reference.offset == 0).map(str::to_owned))
                .unwrap_or_else(|| {
                    format!(
                        "{}.__retained_{}",
                        self.namespace,
                        self.image.allocations.len()
                    )
                });
            let (size, align, origin) =
                reference.allocation(owner, |a| (a.size, a.alignment, a.origin))?;
            let modulus = alignment.max(self.shared_phases.alignment(reference, size));
            let carrier = (modulus > align).then(|| (modulus, identity.address & (modulus - 1)));
            let index = self.allocate(symbol, size, align, origin, carrier)?;
            self.allocations.insert(identity, index);
            if let Some(definitions) = self.deferred_globals.remove(&identity) {
                for (symbol, value) in definitions {
                    let storage = value
                        .projection()
                        .storage()
                        .expect("indexed global projection");
                    self.select_global(index, symbol, value, &storage, owner)?;
                }
            }
            let original = self
                .prepared_backings
                .get(&identity)
                .copied()
                .map(crate::machine::NativeCallableSite::Backing);
            let compiler = self.frozen[0]
                .filter(|graph| graph.snapshot.values.contains_key(&identity))
                .map(|_| crate::machine::NativeCallableSite::Compiler(identity.value));
            if original.is_some() || compiler.is_some() {
                self.prepared_allocations
                    .insert(index, [original, compiler]);
            }
            self.shapes.insert((identity, reference.offset, ty));
            self.pending.push_back(ImageWork::Storage((
                index,
                reference.clone(),
                image,
                ty,
                source_root.into(),
            )));
            Ok(index)
        })
    }

    /// A later alias can overlap part of an already relocated pointer. Never
    /// restore process addresses to the emitted image when adding its bytes.
    fn write_range(
        &mut self,
        index: usize,
        range: Range<usize>,
        copy: impl FnOnce(&mut [u8]) -> Result<(), jai_memory::RepresentationError>,
    ) -> Result<(), Fault> {
        let allocation = &self.image.allocations[index];
        let base = allocation.offset as usize;
        let output = &mut self.image.bytes[base..base + allocation.size as usize];
        let dest = output
            .get_mut(range.clone())
            .ok_or_else(|| Fault::new("retained value exceeds its allocation"))?;
        copy(dest).map_err(super::representation_fault)?;
        let slots = (index, range.start.saturating_sub(RELOCATION_WIDTH - 1))..(index, range.end);
        for (&(_, at), _) in self.relocation_slots.range(slots) {
            output[at..at + RELOCATION_WIDTH].fill(0);
        }
        Ok(())
    }

    fn encode(
        &mut self,
        index: usize,
        image: crate::machine::ValueLayout<'a>,
        ty: Option<(TypeId, usize)>,
        source_root: &str,
        input: CaptureInput<'_>,
    ) -> Result<(), Fault> {
        let (storage, owner, observed) = match input {
            CaptureInput::Storage { reference, owner } => {
                let observed = self
                    .snapshots
                    .get(&index)
                    .map(AllocationObservation::value)
                    .or_else(|| {
                        self.frozen
                            .iter()
                            .flatten()
                            .find_map(|graph| graph.value(reference))
                    });
                (Some(reference), Some(owner), observed)
            },
            CaptureInput::Detached { value, owner } => (None, owner, Some(value)),
        };
        let discovering = matches!(self.binding, StaticBinding::Discover(_));
        let prior = self.encoded.get(&index).copied();
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let mut view = ty
            .map(|(ty, count)| {
                RetainedView::new(
                    image,
                    &mut layouts,
                    ty,
                    count,
                    storage.map_or(0, |s| s.offset),
                )
            })
            .transpose()?;

        // Include late plain aliases and empty views, but never turn an
        // intentionally unaligned cast into a stronger alignment promise.
        if !discovering
            && let (Some(storage), Some(view)) = (storage, &view)
            && view.layout.alignment() > self.image.allocations[index].carrier_alignment()
            && storage.address().is_multiple_of(view.layout.alignment())
        {
            self.preserve_phase(index, storage, view.layout.alignment());
        }

        // The first observation checks all fragments in the backing. Aliases
        // need only their own lanes, even for discovery of structural edges.
        let alias = if let Some(foreign) = prior {
            let Some(view) = view.as_mut() else {
                return Ok(());
            };
            if view.span.is_empty() || view.plain && (!foreign || discovering) {
                return Ok(());
            }
            let span = view.span.clone();
            view.span = 0..span.len();
            Some(span)
        } else {
            None
        };
        let plain = view.as_ref().is_some_and(|view| view.plain);
        let mut owned = match input {
            CaptureInput::Storage { reference, owner } if observed.is_none() => {
                // Every structural observation restores slot markers and
                // resolves native pointers, independently of byte origins.
                Some(match &alias {
                    Some(span) if plain => owner.read_reference(reference, span.len() as u64)?,
                    Some(span) => owner.read_capture_value(reference, span.len() as u64)?,
                    None => {
                        let start = StorageReference {
                            offset: 0,
                            ..reference.clone()
                        };
                        owner.read_capture_value(&start, start.allocation(owner, |a| a.size)?)?
                    },
                })
            },
            _ => None,
        };
        let base = alias.as_ref().map_or(0, |span| span.start);
        if let Some(span) = alias {
            if plain {
                let (source, range) = match observed {
                    Some(value) => (value, span.clone()),
                    None => (owned.as_ref().expect("selected live lanes"), 0..span.len()),
                };
                return self.write_range(index, span, |out| {
                    // SAFETY: the live selected plain view supplies only
                    // initialized scalar data, not padding or pointer fields.
                    unsafe { source.copy_foreign_lanes(range, out) }
                });
            }
            if let Some(value) = observed {
                owned = Some(value.project(span).map_err(super::representation_fault)?);
            }
        }
        let source = owned.as_ref().or(observed).expect("selected observation");
        let foreign = source
            .has_foreign_origin(0..source.len())
            .map_err(super::representation_fault)?;
        let mut direct = false;
        if foreign {
            let native = view
                .as_mut()
                .filter(|v| v.layout.size() != 0)
                .ok_or_else(|| {
                    Fault::new("foreign-written retained storage has no declared value layout")
                })?;
            if !native.span.is_empty() {
                if native.span.end > source.len() {
                    return Err(Fault::new("retained typed view exceeds its allocation"));
                }
                let owner = owner.ok_or_else(|| {
                    Fault::new("foreign-written retained storage has no original memory owner")
                })?;
                // Existing fragments, including opaque markers, must observe
                // the same typed proof as the bytes they describe.
                direct = native.plain && source.reference_slices().next().is_none();
                if !direct {
                    if owned.is_none() {
                        owned = Some(
                            source
                                .project(0..source.len())
                                .map_err(super::representation_fault)?,
                        );
                    }
                    // SAFETY: this synchronized retained observation supplies
                    // initialized native data fields only within its checked span.
                    unsafe {
                        native.interpret(owned.as_mut().expect("detached interpretation"), owner)?
                    };
                }
            }
        }
        let value = owned.as_ref().or(observed).expect("selected observation");
        if prior.is_none() {
            self.encoded.insert(index, foreign);
        }
        if !discovering {
            if prior.is_none() || foreign {
                self.write_range(index, base..base + value.len(), |out| {
                    value.copy_initialized_bytes(0..value.len(), out)
                })?;
            }
            if direct {
                let span = view.as_ref().expect("plain view").span.clone();
                self.write_range(index, span.clone(), |out| {
                    // SAFETY: the selected plain view contains no padding.
                    unsafe { value.copy_foreign_lanes(span, out) }
                })?;
            }
        }
        let allocation_offset = self.image.allocations[index].offset;
        for range in value
            .reference_ranges()
            .map_err(|error| Fault::new(error.to_string()))?
        {
            // Projection can clip a slot at either edge. The first, full
            // observation already validated and relocated such slots.
            if prior.is_some()
                && range.len() != RELOCATION_WIDTH
                && (range.start == 0 || range.end == value.len())
            {
                continue;
            }
            let reference = complete_image_reference(value, range.clone(), source_root)?.clone();
            if let StaticBinding::Discover(targets) = &mut self.binding
                && !matches!(reference, ReferenceInterpretation::Storage(_))
            {
                targets.observe(&self.owners, &reference)?;
                continue;
            }
            let function = image_callable(&reference, range.clone())?;
            let callable_signature = function
                .as_ref()
                .and_then(|(_, occurrence)| occurrence.signature);
            let certificate = function
                .as_ref()
                .and_then(|(_, occurrence)| occurrence.certificate.clone());
            let (target, addend, callable) = match reference {
                ReferenceInterpretation::Storage(storage) => {
                    let access = resolve_owner(&self.owners, &storage)?;
                    use super::compiler_data::StaticTarget;
                    // Read the target and its binding from one live generation.
                    // Resolving that binding may itself need the owner unlocked.
                    let (target, origin, metadata, extent) = access.with_owner(|owner| {
                        owner.transact(|tx| {
                            let a = storage.allocation_in_or(tx, || {
                                let mut fault = Fault::new(
                                    "retained pointer names expired compile-time storage",
                                );
                                fault.kind = crate::machine::FaultKind::ExpiredRetainedStorage {
                                    root: source_root.into(),
                                };
                                fault
                            })?;
                            Ok((
                                a.static_target()?,
                                a.global_origin().cloned(),
                                a.metadata().cloned(),
                                a.size,
                            ))
                        })
                    })?;
                    if let StaticBinding::Discover(targets) = &mut self.binding
                        && let Some(metadata) = &metadata
                    {
                        targets.metadata.push(metadata.record.clone());
                        continue;
                    }
                    let target = match target {
                        StaticTarget::Segment => {
                            return Err(Fault::new(
                                "a Compiler data-segment token has no native allocation",
                            ));
                        },
                        StaticTarget::Named(symbol)
                            if self.binding.bound(&symbol, origin.as_ref())? =>
                        {
                            // Ordinary file globals bypass admit(): do not recapture
                            // their working bytes or introduce a second allocation.
                            if !discovering {
                                let alignment = self.shared_phases.alignment(&storage, extent);
                                if let Some(&index) = self.allocations.get(&storage.allocation) {
                                    self.preserve_phase(index, &storage, alignment);
                                } else if alignment > 1 {
                                    let (first, strongest) = self
                                        .named_phases
                                        .entry(symbol.clone())
                                        .or_insert_with(|| (storage.clone(), alignment));
                                    if (first.allocation.address ^ storage.allocation.address)
                                        & (alignment.min(*strongest) - 1)
                                        != 0
                                    {
                                        return Err(Fault::new(
                                            "incompatible retained alignments for named storage",
                                        ));
                                    }
                                    if alignment > *strongest {
                                        *first = storage.clone();
                                        *strongest = alignment;
                                    }
                                }
                            }
                            symbol
                        },
                        _ => {
                            if let Some(metadata) = metadata {
                                self.metadata_target(&metadata.record, &metadata.suffix)?
                            } else {
                                let ty = match view.as_mut() {
                                    Some(view) => view.pointee(value, &range)?,
                                    None => None,
                                };
                                let target =
                                    self.admit(&storage, None, 1, image, ty, source_root)?;
                                self.image.allocations[target].symbol.clone()
                            }
                        },
                    };
                    if discovering {
                        continue;
                    }
                    // The image addresses allocations contiguously, so an
                    // addend outside this allocation would silently name a
                    // neighbour or fail in the backend. One past the end is
                    // a valid C pointer.
                    if storage.offset < 0 || storage.offset > i128::from(extent) {
                        let mut fault =
                            Fault::new("cannot emit a retained pointer outside its allocation");
                        fault.kind = crate::machine::FaultKind::RetainedPointerOutsideAllocation {
                            root: source_root.into(),
                        };
                        return Err(fault);
                    }
                    let target = self
                        .routes
                        .get(&target)
                        .map_or(target.clone(), |(physical, _)| physical.clone());
                    (
                        DataImageRelocationTarget::Allocation(target),
                        i64::try_from(storage.offset)
                            .map_err(|_| Fault::new("retained pointer displacement overflows"))?,
                        None,
                    )
                },
                ReferenceInterpretation::Reflection(reference) => (
                    DataImageRelocationTarget::Allocation(
                        self.metadata_target(reference.handle(), "")?,
                    ),
                    i64::try_from(reference.storage.offset)
                        .map_err(|_| Fault::new("retained metadata displacement overflows"))?,
                    None,
                ),
                ReferenceInterpretation::Type(reference) => {
                    let authority = type_authority(&self.owners, &reference)?;
                    let target = if let Some(handle) = authority.reflection_handle() {
                        self.metadata_target(&handle, "")?
                    } else if let MetadataProjection::Remapped(bindings) = &self.metadata_projection
                        && authority.pending_nominal().is_some()
                    {
                        bindings
                            .get(&RetainedMetadata::Pending(authority.source()))
                            .ok_or_else(|| Fault::new("retained Type has no target binding"))?
                            .image_symbol()
                    } else {
                        return Err(Fault::reflection_required(&reference.value));
                    };
                    (DataImageRelocationTarget::Allocation(target), 0, None)
                },
                ReferenceInterpretation::Procedure(_)
                | ReferenceInterpretation::ForeignProcedure(_) => {
                    let (symbol, occurrence) =
                        function.expect("callable interpreted for this slot");
                    (
                        DataImageRelocationTarget::Function(symbol),
                        0,
                        Some(occurrence.callable),
                    )
                },
                ReferenceInterpretation::NativePointer | ReferenceInterpretation::OpaqueAddress => {
                    let mut fault =
                        Fault::new("cannot emit a process-local address in retained data");
                    fault.kind = crate::machine::FaultKind::ProcessLocalAddress {
                        root: source_root.into(),
                    };
                    return Err(fault);
                },
                ReferenceInterpretation::UnavailableProcedure(message) => {
                    return Err(Fault::new(message.clone()));
                },
                ReferenceInterpretation::Code(_) => {
                    return Err(Fault::new(
                        "compiler Code memory cannot be placed in a native data image",
                    ));
                },
            };
            let range = base + range.start..base + range.end;
            let is_callable = callable.is_some();
            let relocation = DataImageRelocation {
                offset: allocation_offset + range.start as u64,
                target,
                addend,
                callable,
                callable_signature,
            };
            let slot = (index, range.start);
            let relocation_index = if let Some(previous) = self.relocation_slots.get(&slot) {
                if self.image.relocations[*previous] != relocation {
                    return Err(Fault::new(
                        "retained views disagree on a symbolic relocation",
                    ));
                }
                *previous
            } else {
                // Native relocation slots never contain compiler-process addresses.
                let start = allocation_offset as usize;
                self.image.bytes[start + range.start..start + range.end].fill(0);
                let index = self.image.relocations.len();
                self.relocation_slots.insert(slot, index);
                self.image.relocations.push(relocation);
                index
            };
            if is_callable && let Some(sites) = self.prepared_allocations.get(&index) {
                for &site in sites.iter().flatten() {
                    if matches!(site, crate::machine::NativeCallableSite::Compiler(_))
                        && !certificate.as_ref().is_some_and(|reference| {
                            reference.has_source_issuer()
                                && matches!(
                                    reference.body().origin,
                                    jai_jir::ExecutableBodyOrigin::Declaration { .. }
                                )
                        })
                    {
                        continue;
                    }
                    let occurrences = self.prepared_sites.entry(relocation_index).or_default();
                    if !occurrences.contains(&(site, range.start)) {
                        occurrences.push((site, range.start));
                    }
                }
            }
            if let Some(certificate) = certificate {
                if let Some(storage) = storage {
                    let slot = (
                        crate::machine::NativeCallableSite::RetainedAllocation(
                            storage.allocation.value,
                        ),
                        range.start,
                    );
                    let occurrences = self.prepared_sites.entry(relocation_index).or_default();
                    if !occurrences.contains(&slot) {
                        occurrences.push(slot);
                    }
                }
                let selected = self
                    .callable_certificates
                    .entry(relocation_index)
                    .or_default();
                if !selected
                    .iter()
                    .any(|existing| existing.same_relocation_certificate(&certificate))
                {
                    selected.push(certificate);
                }
            }
        }
        Ok(())
    }
}
