use std::sync::Arc;

use jai_jir::ExecutableBodyKey;

use super::memory::{Memory, ReturnedStackIdentity, ReturnedStackRoot, StorageReference};
use super::{ExecutableInputProduct, Fault};

#[derive(Clone)]
pub struct ExecutionArgument(
    ArgumentSource,
    Option<(
        jai_semantic_model::SemanticUniverseId,
        jai_semantic_model::TypeId,
    )>,
);

impl std::fmt::Debug for ExecutionArgument {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionArgument")
            .field("typing", &self.1)
            .field("size", &self.representation().len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
enum ArgumentSource {
    Encoded {
        value: Arc<jai_memory::Representation<ReferenceInterpretation>>,
        world: Arc<super::MachineWorld>,
    },
    Returned(super::MachineValue),
    Scalar(Arc<jai_memory::Representation<ReferenceInterpretation>>),
    Normalized {
        original: Arc<ExecutionArgument>,
        value: Arc<jai_memory::Representation<ReferenceInterpretation>>,
    },
    Overlay {
        base: Arc<ExecutionArgument>,
        writes: Arc<ExecutionArgument>,
        value: Arc<jai_memory::Representation<ReferenceInterpretation>>,
    },
}

pub(super) struct AdmittedArgument {
    value: Arc<jai_memory::Representation<ReferenceInterpretation>>,
    stacks: Vec<ReturnedStackRoot>,
}

impl AdmittedArgument {
    pub(super) fn representation(&self) -> &jai_memory::Representation<ReferenceInterpretation> {
        &self.value
    }

    pub(super) fn into_stack_dependencies(self) -> impl Iterator<Item = ReturnedStackIdentity> {
        self.stacks
            .into_iter()
            .map(ReturnedStackRoot::into_dependency)
    }
}

impl ExecutionArgument {
    pub(super) fn for_binder(
        mut self,
        universe: jai_semantic_model::SemanticUniverseId,
        ty: jai_semantic_model::TypeId,
    ) -> Option<Self> {
        if self.1.is_some_and(|typing| typing != (universe, ty)) {
            return None;
        }
        self.1 = Some((universe, ty));
        Some(self)
    }

    pub(super) fn admit(&self, memory: &Memory) -> AdmittedArgument {
        let (value, stacks) = match &self.0 {
            ArgumentSource::Encoded { value, .. } | ArgumentSource::Scalar(value) => {
                (Arc::clone(value), Vec::new())
            },
            ArgumentSource::Returned(value) => value.argument_value(),
            ArgumentSource::Normalized { original, value } => {
                let admitted = original.admit(memory);
                return AdmittedArgument {
                    value: Arc::clone(value),
                    stacks: admitted.stacks,
                };
            },
            ArgumentSource::Overlay {
                base,
                writes,
                value,
            } => {
                let mut stacks = base.admit(memory).stacks;
                stacks.extend(writes.admit(memory).stacks);
                return AdmittedArgument {
                    value: Arc::clone(value),
                    stacks,
                };
            },
        };
        AdmittedArgument {
            value,
            stacks: stacks
                .into_iter()
                .map(|identity| memory.retain_returned_stack_root(identity))
                .collect(),
        }
    }

    /// Apply initialized lanes from `writes`, retaining the original owners of
    /// both inputs. Both values must belong to the same memory owner and type.
    pub fn overlay_initialized(&self, writes: &Self) -> Result<Self, Fault> {
        if self
            .1
            .zip(writes.1)
            .is_some_and(|(base, writes)| base != writes)
        {
            return Err(Fault::new("overlaid values have different semantic types"));
        }
        if let (Some(base), Some(writes)) = (self.memory(), writes.memory())
            && !base.shares_owner(&writes)
        {
            return Err(Fault::new(
                "overlaid values belong to different memory owners",
            ));
        }
        let mut value = self
            .representation()
            .project(0..self.representation().len())
            .map_err(|error| Fault::new(error.to_string()))?;
        value
            .overlay_initialized(writes.representation())
            .map_err(|error| Fault::new(error.to_string()))?;
        Ok(Self(
            ArgumentSource::Overlay {
                base: Arc::new(self.clone()),
                writes: Arc::new(writes.clone()),
                value: Arc::new(value),
            },
            self.1.or(writes.1),
        ))
    }

    pub fn scalar(bytes: &[u8]) -> Result<Self, Fault> {
        Ok(Self(
            ArgumentSource::Scalar(Arc::new(
                jai_memory::Representation::initialized(bytes)
                    .map_err(|error| Fault::new(error.to_string()))?,
            )),
            None,
        ))
    }

    /// Copy reference-free storage without reading uninitialized lanes or
    /// granting memory, metadata or callback authority.
    pub fn copy_reference_free<R: 'static>(value: &jai_memory::Representation<R>) -> Option<Self> {
        value
            .try_map_references(|_| Err::<ReferenceInterpretation, ()>(()))
            .ok()
            .map(|value| Self(ArgumentSource::Scalar(Arc::new(value)), None))
    }

    pub fn returned(value: super::MachineValue) -> Self {
        let typing = value.typing();
        Self(ArgumentSource::Returned(value), typing)
    }

    /// Construct a scalar through the same encoder as executable constants.
    /// `None` requires an original non-scalar source/materialization owner.
    /// No backing allocation or allocation identity is issued here.
    pub fn folded_scalar(
        value: &jai_semantic_model::ConstantValue,
        target: super::ScalarRepresentation,
    ) -> Result<Option<Self>, Fault> {
        super::constants::folded_scalar(value, target)
            .map(|value| value.map(|value| Self(ArgumentSource::Scalar(Arc::new(value)), None)))
    }

    /// A local scalar facet of already normalized storage, without materializing
    /// backing or reducing reference-bearing storage to host address bytes.
    pub fn scalar_constant(
        &self,
        shape: super::ScalarRepresentation,
    ) -> Result<Option<jai_semantic_model::ConstantValue>, Fault> {
        super::constants::scalar_projection(self.representation(), shape)
    }

    /// Apply only the selected pure operation to owned bytes and metadata.
    /// This does not construct backing objects, register identities, or read
    /// pointed-to memory. The original value retains execution/resource custody.
    pub fn normalize(&self, action: &super::ValueNormalizationAction) -> Result<Self, Fault> {
        if matches!(action, super::ValueNormalizationAction::Copy) {
            return Ok(self.clone());
        }
        let value = super::exec::normalization::normalize(self.representation(), action)?;
        let original = match &self.0 {
            ArgumentSource::Normalized { original, .. } => Arc::clone(original),
            _ => Arc::new(self.clone()),
        };
        Ok(Self(
            ArgumentSource::Normalized {
                original,
                value: Arc::new(value),
            },
            None,
        ))
    }

    /// Retain a derived read under its selected immutable type image. Its
    /// diagnostic anchor and memory authority stay with the actual returned
    /// source; normalization does not create an addressable source place.
    pub fn read_projection(
        &self,
        ty: jai_semantic_model::TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Option<super::OwnedReadProjection>, Fault> {
        fn returned(source: &ExecutionArgument) -> Option<&super::MachineValue> {
            match &source.0 {
                ArgumentSource::Returned(value) => Some(value),
                ArgumentSource::Normalized { original, .. } => returned(original),
                ArgumentSource::Overlay { base, writes, .. } => {
                    returned(base).or_else(|| returned(writes))
                },
                ArgumentSource::Encoded { .. } | ArgumentSource::Scalar(_) => None,
            }
        }

        let Some(original) = returned(self) else {
            return Ok(None);
        };
        let value = self
            .representation()
            .project(0..self.representation().len())
            .map_err(|error| Fault::new(error.to_string()))?;
        let projection = original
            .projection()
            .with_normalized_representation(value, ty, image)?;
        Ok(Some(projection.with_argument_owner(self.clone())))
    }

    /// An unchanged returned value already has its original addressable place.
    /// Numeric overlays and projections are derived values, not that place.
    pub(super) fn original_projection(&self) -> Option<&super::OwnedReadProjection> {
        match &self.0 {
            ArgumentSource::Returned(value) => Some(value.projection()),
            _ => None,
        }
    }

    /// Project an unchanged original place without copying it into a new
    /// referent. `None` means this argument has only derived value lanes.
    pub fn projected_place(
        &self,
        range: std::ops::Range<usize>,
        ty: jai_semantic_model::TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Option<super::OwnedReadProjection>, Fault> {
        match self.original_projection() {
            Some(original) => original.projected_place(range, ty, image),
            None => Ok(None),
        }
    }

    /// Read a selected path through this argument's original place and memory.
    /// A purely immediate argument has no memory owner and returns `None`.
    pub fn selected_place(
        &self,
        path: &jai_semantic_model::MemberPath,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Option<super::OwnedReadProjection>, Fault> {
        if let Some(original) = self.original_projection() {
            return original.selected_place(path, image).map(Some);
        }
        self.read_projection(path.root(), Arc::clone(&image))?
            .map(|original| original.selected_place(path, image))
            .transpose()
    }

    /// Apply a checked pointer displacement without loading the pointee or
    /// allocating a replacement referent. Original reference and stack custody
    /// survive exactly as they do for an executed pointer-offset instruction.
    pub fn offset_pointer(&self, bytes: i128) -> Result<Self, Fault> {
        let range = 0..std::mem::size_of::<u64>();
        if self.representation().len() != range.len() {
            return Err(Fault::new(
                "selected pointer offset has another storage width",
            ));
        }
        let address = self
            .representation()
            .initialized_bytes(range.clone())
            .map_err(crate::machine::memory::representation_fault)?;
        let before = u64::from_le_bytes(address.try_into().expect("pointer width"));
        let after = i128::from(before)
            .checked_add(bytes)
            .ok_or_else(|| Fault::new("selected pointer displacement overflows"))?
            as u64;
        let value = match super::memory::interpreted_reference(self.representation(), range)
            .map_err(|error| Fault::new(error.to_string()))?
        {
            jai_memory::ReferenceObservation::Complete(reference) => {
                jai_memory::Representation::from_reference(
                    after.to_le_bytes(),
                    reference.clone().with_address(before, after)?,
                )
            },
            jai_memory::ReferenceObservation::Absent => {
                if self
                    .representation()
                    .has_foreign_origin(0..8)
                    .map_err(|error| Fault::new(error.to_string()))?
                {
                    return Err(Fault::new(
                        "selected pointer offset requires its original foreign interpretation",
                    ));
                }
                jai_memory::Representation::initialized(&after.to_le_bytes())
                    .map_err(|error| Fault::new(error.to_string()))?
            },
            _ => {
                return Err(Fault::new(
                    "selected pointer offset has fragmented or mixed provenance",
                ));
            },
        };
        Ok(Self(
            ArgumentSource::Normalized {
                original: Arc::new(self.clone()),
                value: Arc::new(value),
            },
            None,
        ))
    }

    /// Capture complete storage using the original immutable reference owners.
    /// The caller retains this argument separately from its inert key.
    pub fn try_storage_key<K: Clone, E>(
        &self,
        reference_key: impl FnMut(&ReferenceInterpretation) -> Result<K, E>,
    ) -> Result<jai_semantic_model::StorageValueKey<K>, super::StorageCaptureKeyError<E>> {
        let snapshot = self
            .representation()
            .snapshot()
            .map_err(super::StorageCaptureKeyError::Representation)?;
        super::exec::storage_key(&snapshot, reference_key)
    }

    pub(super) fn encoded(
        value: impl Into<Arc<jai_memory::Representation<ReferenceInterpretation>>>,
        machine: &super::Machine,
    ) -> Self {
        Self(
            ArgumentSource::Encoded {
                value: value.into(),
                world: Arc::clone(&machine.world),
            },
            None,
        )
    }

    pub(super) fn encoded_typed(
        value: impl Into<Arc<jai_memory::Representation<ReferenceInterpretation>>>,
        machine: &super::Machine,
        universe: jai_semantic_model::SemanticUniverseId,
        ty: jai_semantic_model::TypeId,
    ) -> Self {
        Self(
            ArgumentSource::Encoded {
                value: value.into(),
                world: Arc::clone(&machine.world),
            },
            Some((universe, ty)),
        )
    }

    pub(super) fn typing(
        &self,
    ) -> Option<(
        jai_semantic_model::SemanticUniverseId,
        jai_semantic_model::TypeId,
    )> {
        self.1
    }

    pub fn representation(&self) -> &jai_memory::Representation<ReferenceInterpretation> {
        match &self.0 {
            ArgumentSource::Encoded { value, .. }
            | ArgumentSource::Scalar(value)
            | ArgumentSource::Normalized { value, .. }
            | ArgumentSource::Overlay { value, .. } => value,
            ArgumentSource::Returned(value) => value.representation(),
        }
    }

    /// Borrow the original nominal meaning of a complete Type interpretation.
    ///
    /// No descriptor bytes are read and no reflection work is requested.
    /// `None` means the value has no complete issued Type interpretation.
    /// Mixed or fragmented interpretations are rejected, not decoded from bits.
    pub fn type_value(&self) -> Result<Option<crate::RetainedTypeValue>, Fault> {
        if let Some(value) = retained_type_value(self.representation())? {
            return Ok(Some(value));
        }
        match &self.0 {
            ArgumentSource::Returned(value) => value.projection().type_value(),
            _ => self
                .memory()
                .map(|memory| {
                    memory.with_owner(|owner| retained_type_storage(self.representation(), owner))
                })
                .transpose()
                .map(Option::flatten),
        }
    }

    pub fn procedure_dependencies(&self) -> Result<Vec<jai_jir::CertifiedDataReference>, Fault> {
        match self.memory() {
            Some(memory) => super::memory::procedure_dependencies(&memory, self.representation()),
            None => Ok(Vec::new()),
        }
    }

    pub(super) fn memory(&self) -> Option<super::memory::MemoryAccess> {
        match &self.0 {
            ArgumentSource::Encoded { world, .. } => {
                Some(super::memory::MemoryAccess::from_world(world))
            },
            ArgumentSource::Returned(value) => Some(value.projection().memory().clone()),
            ArgumentSource::Normalized { original, .. } => original.memory(),
            ArgumentSource::Overlay { base, writes, .. } => {
                base.memory().or_else(|| writes.memory())
            },
            ArgumentSource::Scalar(_) => None,
        }
    }

    pub(super) fn belongs_to(&self, machine: &super::Machine) -> bool {
        match &self.0 {
            ArgumentSource::Encoded { world, .. } => Arc::ptr_eq(world, &machine.world),
            ArgumentSource::Returned(value) => value.machine_identity() == machine.identity,
            ArgumentSource::Scalar(_) => true,
            ArgumentSource::Normalized { original, .. } => original.belongs_to(machine),
            ArgumentSource::Overlay { base, writes, .. } => {
                base.belongs_to(machine) && writes.belongs_to(machine)
            },
        }
    }

    pub(super) fn returned_stacks(&self) -> Vec<ReturnedStackIdentity> {
        match &self.0 {
            ArgumentSource::Returned(value) => value.argument_value().1,
            ArgumentSource::Normalized { original, .. } => original.returned_stacks(),
            ArgumentSource::Overlay { base, writes, .. } => {
                let mut stacks = base.returned_stacks();
                stacks.extend(writes.returned_stacks());
                stacks
            },
            ArgumentSource::Encoded { .. } | ArgumentSource::Scalar(_) => Vec::new(),
        }
    }
}

#[derive(Clone)]
pub enum ReferenceInterpretation {
    Storage(StorageReference),
    /// Genuine descriptor-root address with independently retained Type meaning.
    Type(Arc<OwnedTypeReference>),
    Reflection(Arc<OwnedReflectionReference>),
    /// Host-native provenance from a foreign result or explicit cast;
    /// its pointee lifetime remains the provider's or caller's contract.
    NativePointer,
    /// A process-local address without authority over storage or a callable,
    /// e.g. the result of integer displacement or combining address origins.
    OpaqueAddress,
    Procedure(ExactProcedureRef),
    UnavailableProcedure(String),
    ForeignProcedure(ForeignProcedureReference),
    Code(OwnedCodeReference),
}

// The ordinary storage pointer stays inline; descriptor certificates are cold.
const _: () = assert!(size_of::<ReferenceInterpretation>() <= 112);

/// The provider's fixed call shape must survive its issuing image without
/// retaining that program. Decode both sides once, before ABI lowering adds
/// call-specific variadic arguments or erases source distinctions.
#[derive(Clone, Debug)]
pub(super) struct ForeignSignature {
    owner: jai_semantic_model::SemanticStoreOwnerId,
    target: jai_semantic_model::TargetSpec,
    convention: jai_semantic_model::ExecutableCallingConvention,
    variadic: bool,
    compile_time_only: bool,
    context: bool,
    parameters: usize,
    types: Box<[ForeignType]>,
}

#[derive(Clone, Debug)]
struct ForeignType {
    local: jai_semantic_model::TypeId,
    portable: Option<jai_semantic_model::SemanticFingerprint>,
}

impl ForeignSignature {
    pub(super) fn new(
        image: &super::Image<'_>,
        signature: &jai_semantic_model::ExecutableSignature,
    ) -> Result<Self, Fault> {
        let types = signature
            .parameters
            .iter()
            .chain(&signature.returns)
            .map(|&id| {
                if image.types.get(id).is_none() {
                    return Err(Fault::new("foreign signature names a missing type"));
                }
                // As in CallableTypes::matches, nominal records in a frozen
                // projection require the original store's fingerprint.
                let portable = match image.semantic {
                    Some(frozen) => frozen
                        .source_stores()
                        .image_records()
                        .stable_type_fingerprint(id),
                    None => image
                        .types
                        .stable_fingerprint_with_aggregates(id, image.aggregates),
                };
                Ok(ForeignType {
                    local: id,
                    portable,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            owner: image.owner,
            target: *image.target,
            convention: signature.calling_convention,
            variadic: signature.variadic,
            compile_time_only: signature.compile_time_only,
            context: signature.has_context(),
            parameters: signature.parameters.len(),
            types,
        })
    }

    /// A cast changes the call site, not the prototype authorized by the binding.
    pub(super) fn check_call(&self, symbol: &str, site: Option<&Self>) -> Result<(), Fault> {
        if site.is_some_and(|site| self.matches(site)) {
            return Ok(());
        }
        Err(Fault::program_behavior(
            super::ProgramBehaviorKind::ForeignSignature,
            format!(
                "#run cannot call `{symbol}` through a different procedure signature; use the declared #foreign signature or a typed wrapper with a matching declaration"
            ),
        ))
    }

    pub(super) fn matches(&self, other: &Self) -> bool {
        self.target.same_semantics(&other.target)
            && self.convention == other.convention
            && !self.context
            && !other.context
            && self.variadic == other.variadic
            && self.compile_time_only == other.compile_time_only
            && self.parameters == other.parameters
            && self.types.iter().eq_by(other.types.iter(), |a, b| {
                (self.owner == other.owner && a.local == b.local)
                    || (a.portable.is_some() && a.portable == b.portable)
            })
    }
}

#[derive(Clone)]
pub struct ForeignProcedureReference {
    pub(super) signature: Arc<ForeignSignature>,
    pub(super) provider: std::sync::Arc<jai_semantic_model::SelectedForeignProvider>,
    pub(super) symbol: jai_ffi::LoadedSymbol,
}

impl ForeignProcedureReference {
    pub(super) fn same_binding(&self, other: &Self) -> bool {
        self.provider == other.provider
            && self.signature.matches(&other.signature)
            && self.symbol.same_binding(&other.symbol)
    }
}

impl ReferenceInterpretation {
    pub(super) fn with_address(self, before: u64, after: u64) -> Result<Self, Fault> {
        Ok(match self {
            Self::Storage(reference) => Self::Storage(
                reference.offset_bytes(i128::from(after) - i128::from(reference.address()))?,
            ),
            Self::Type(_) if before == after => self,
            Self::Type(reference) => Self::Storage(
                reference
                    .storage
                    .offset_bytes(i128::from(after) - i128::from(reference.storage.address()))?,
            ),
            Self::NativePointer | Self::OpaqueAddress => self,
            Self::Reflection(_) if before == after => self,
            Self::Reflection(reference) => Self::Storage(
                reference
                    .storage
                    .offset_bytes(i128::from(after) - i128::from(reference.storage.address()))?,
            ),
            Self::Procedure(_)
            | Self::UnavailableProcedure(_)
            | Self::ForeignProcedure(_)
            | Self::Code(_)
                if before == after =>
            {
                self
            },
            Self::Procedure(_)
            | Self::UnavailableProcedure(_)
            | Self::ForeignProcedure(_)
            | Self::Code(_) => Self::OpaqueAddress,
        })
    }
}

/// A Type's real root address, independent of reflection-content readiness.
#[derive(Clone)]
pub struct OwnedTypeReference {
    pub(super) storage: StorageReference,
    pub(super) value: crate::RetainedTypeValue,
    pub(super) _custody: super::memory::TypeRootCustody,
}

impl OwnedTypeReference {
    pub fn value(&self) -> &crate::RetainedTypeValue {
        &self.value
    }
}

pub(super) fn retained_type_value(
    value: &jai_memory::Representation<ReferenceInterpretation>,
) -> Result<Option<crate::RetainedTypeValue>, Fault> {
    if value.len() != 8 {
        return Ok(None);
    }
    match super::memory::interpreted_reference(value, 0..8)
        .map_err(|error| Fault::new(error.to_string()))?
    {
        jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Type(reference)) => {
            let bytes = value
                .initialized_bytes(0..8)
                .map_err(crate::machine::memory::representation_fault)?;
            if bytes != reference.storage.address().to_le_bytes() {
                return Err(Fault::new(
                    "a Type address disagrees with its original root",
                ));
            }
            Ok(Some(reference.value.clone()))
        },
        jai_memory::ReferenceObservation::Complete(_)
        | jai_memory::ReferenceObservation::Absent => Ok(None),
        jai_memory::ReferenceObservation::Incomplete | jai_memory::ReferenceObservation::Mixed => {
            Err(Fault::new(
                "a Type has an incomplete or mixed interpretation",
            ))
        },
    }
}

pub(super) fn retained_type_storage(
    value: &jai_memory::Representation<ReferenceInterpretation>,
    memory: &super::memory::MemoryDomain,
) -> Result<Option<crate::RetainedTypeValue>, Fault> {
    if value.len() != 8 {
        return Ok(None);
    }
    let observation = super::memory::interpreted_reference(value, 0..8)
        .map_err(|error| Fault::new(error.to_string()))?;
    let storage = match observation {
        jai_memory::ReferenceObservation::Complete(reference) => reference.storage(),
        _ => None,
    };
    let Some(storage) = storage else {
        return Ok(None);
    };
    let Some(authority) = storage.type_value_authority(memory) else {
        return Ok(None);
    };
    Ok(authority.nominal().cloned())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReflectionReferenceKind {
    Type,
    TypeInfo,
    AnyWitness,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReflectionRecord {
    /// Whether this descriptor represents the type itself rather than a declaration.
    pub is_canonical: bool,
    pub source: jai_semantic_model::TypeInfoSource,
    pub handle: crate::TypeInfoHandle,
}

#[derive(Clone)]
pub struct OwnedReflectionReference {
    pub(super) storage: StorageReference,
    pub(super) record: ReflectionRecord,
    pub(super) kind: ReflectionReferenceKind,
    /// The bounded placement's original qualification survives a storage copy.
    pub(super) selected_image: Option<Arc<jai_jir::FrozenSemanticImage>>,
}

impl OwnedReflectionReference {
    pub fn source(&self) -> jai_semantic_model::TypeInfoSource {
        self.record.source
    }

    pub fn handle(&self) -> &crate::TypeInfoHandle {
        &self.record.handle
    }

    pub fn selected_image(&self) -> Option<&jai_jir::FrozenSemanticImage> {
        self.selected_image.as_deref()
    }

    pub fn kind(&self) -> ReflectionReferenceKind {
        self.kind
    }

    pub fn value_key(&self) -> jai_semantic_model::ReferenceValueKey {
        use jai_semantic_model::ReferenceValueKey;
        match self.kind {
            ReflectionReferenceKind::Type => ReferenceValueKey::Type(self.record.source),
            // Declarations with a shared signature still have distinct addresses.
            ReflectionReferenceKind::TypeInfo if !self.record.is_canonical => {
                ReferenceValueKey::Storage(self.storage.value_key())
            },
            ReflectionReferenceKind::TypeInfo => ReferenceValueKey::TypeInfo(self.record.source),
            ReflectionReferenceKind::AnyWitness => {
                ReferenceValueKey::AnyWitness(self.record.source)
            },
        }
    }
}

impl ReferenceInterpretation {
    pub fn value_key(&self) -> Option<jai_semantic_model::ReferenceValueKey> {
        use jai_semantic_model::ReferenceValueKey;
        Some(match self {
            Self::Storage(reference) => ReferenceValueKey::Storage(reference.value_key()),
            Self::Type(reference) => ReferenceValueKey::Type(jai_semantic_model::TypeInfoSource {
                ty: reference.value.reference(),
                target: *reference.value.target(),
            }),
            Self::NativePointer | Self::OpaqueAddress => return None,
            Self::Reflection(reference) => reference.value_key(),
            Self::Procedure(reference) => return reference.value_key(),
            Self::UnavailableProcedure(_) => return None,
            Self::ForeignProcedure(reference) => {
                ReferenceValueKey::ForeignProcedure(reference.provider.as_ref().into())
            },
            Self::Code(reference) => ReferenceValueKey::Code(reference.captured().value_key()),
        })
    }

    pub(super) fn storage(&self) -> Option<&StorageReference> {
        match self {
            Self::Storage(storage) => Some(storage),
            Self::Type(reference) => Some(&reference.storage),
            Self::Reflection(reference) => Some(&reference.storage),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct OwnedCodeReference {
    captured: crate::PinnedCodeValue,
    pub(super) source_name: Option<String>,
}

impl OwnedCodeReference {
    pub(super) fn new(
        value: crate::CodeValue,
        cells: crate::CodeCells,
        source_name: Option<&str>,
    ) -> Result<Self, crate::CodeValueCaptureError> {
        let captured = cells.pin(value)?;
        Ok(Self::from_pin(captured, source_name))
    }

    pub(super) fn from_pin(captured: crate::PinnedCodeValue, source_name: Option<&str>) -> Self {
        Self {
            captured,
            source_name: source_name.map(str::to_owned),
        }
    }

    pub fn value(&self) -> crate::CodeValue {
        self.captured.value()
    }

    pub fn captured(&self) -> &crate::PinnedCodeValue {
        &self.captured
    }
}

#[derive(Clone)]
pub struct ExactProcedureRef {
    product: std::sync::Arc<ExecutableInputProduct>,
    native_entry: Option<jai_semantic_model::AllocationIdentity>,
    source_signature: Option<jai_semantic_model::TypeId>,
}

impl ExactProcedureRef {
    pub(super) fn new(
        product: std::sync::Arc<ExecutableInputProduct>,
        native_entry: Option<jai_semantic_model::AllocationIdentity>,
        source_signature: Option<jai_semantic_model::TypeId>,
    ) -> Result<Self, Fault> {
        if product.function().is_none() {
            return Err(Fault::new(
                "a procedure reference has no defining executable body",
            ));
        }
        Ok(Self {
            product,
            native_entry,
            source_signature,
        })
    }

    pub fn body(&self) -> &ExecutableBodyKey {
        self.product.body()
    }

    /// The original certified body, not the Program that transported the value.
    pub fn certified_reference(&self) -> Result<jai_jir::CertifiedDataReference, Fault> {
        self.product.certified_reference()
    }

    pub fn value_key(&self) -> Option<jai_semantic_model::ReferenceValueKey> {
        let callable = self.body().callable_identity()?;
        Some(match self.native_entry {
            Some(entry) => {
                jai_semantic_model::ReferenceValueKey::NativeCallback { entry, callable }
            },
            None => jai_semantic_model::ReferenceValueKey::Procedure(callable),
        })
    }

    pub(super) fn product(&self) -> &std::sync::Arc<ExecutableInputProduct> {
        &self.product
    }

    /// Signature IDs belong to individual functions. Compare their definitions
    /// in their own type domains, allowing the existing explicit *T -> *void
    /// Jai callback parameter erasure but never a different ABI or return type.
    pub(super) fn check_call(
        &self,
        caller: &ExecutableInputProduct,
        signature: jai_jir::SignatureId,
    ) -> Result<(), Fault> {
        let expected = caller.function().and_then(|f| f.signatures.get(&signature));
        let actual = self
            .product
            .function()
            .and_then(|f| f.signatures.get(&f.signature));
        let (Some(expected), Some(actual)) = (expected, actual) else {
            return Err(Fault::new("indirect call has no executable signature"));
        };
        let image = caller.image();
        let original = self.product.image();
        let same_type = |&from, &to| {
            original
                .callable_types()
                .matches(from, image.callable_types(), to)
        };
        if original.target.same_semantics(image.target)
            && expected.calling_convention == actual.calling_convention
            && expected.has_context() == actual.has_context()
            && actual
                .context_type
                .iter()
                .eq_by(&expected.context_type, same_type)
            && expected.variadic == actual.variadic
            && expected.compile_time_only == actual.compile_time_only
            && actual.returns.iter().eq_by(&expected.returns, same_type)
            && actual
                .parameters
                .iter()
                .eq_by(&expected.parameters, |from, to| {
                    same_type(from, to)
                        || (actual.calling_convention
                            == jai_semantic_model::ExecutableCallingConvention::Jai
                            && original
                                .types
                                .get(*from)
                                .is_some_and(|ty| ty.pointer_parts().is_some())
                            && matches!(
                                image.types.get(*to),
                                Some(jai_semantic_model::Type::Pointer { typed: false, .. })
                            ))
                })
        {
            Ok(())
        } else {
            Err(Fault::new(
                "indirect procedure signature differs from its checked body",
            ))
        }
    }

    pub(super) fn source_signature(&self) -> Option<jai_semantic_model::TypeId> {
        self.source_signature
    }

    pub(super) fn with_source_signature(
        mut self,
        signature: Option<jai_semantic_model::TypeId>,
    ) -> Self {
        self.source_signature = signature;
        self
    }
}

impl std::fmt::Debug for ExactProcedureRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExactProcedureRef")
            .field("body", self.product.body())
            .field("program", &self.product.incarnation())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;

    #[test]
    fn reference_free_argument_copy_preserves_uninitialized_lanes() {
        let mut value = jai_memory::Representation::<u32>::uninitialized(8).unwrap();
        drop(value.write_initialized(3..5, &[0x73, 0xA4]).unwrap());
        let argument = ExecutionArgument::copy_reference_free(&value).unwrap();
        drop(value);
        assert_eq!(
            argument.representation().initialized_bytes(3..5).unwrap(),
            &[0x73, 0xA4]
        );
        assert!(matches!(
            argument.representation().initialized_bytes(0..3),
            Err(jai_memory::RepresentationError::Uninitialized(_)),
        ));
        assert!(matches!(
            argument.representation().initialized_bytes(5..8),
            Err(jai_memory::RepresentationError::Uninitialized(_)),
        ));
    }

    #[test]
    fn reference_free_argument_copy_refuses_incomplete_reference_fragments() {
        let value = jai_memory::Representation::from_reference([0x37; 8], "original");
        let fragment = value.project(0..4).unwrap();
        assert!(ExecutionArgument::copy_reference_free(&fragment).is_none());
        assert!(ExecutionArgument::copy_reference_free(&value).is_none());
    }

    #[test]
    fn code_reference_key_uses_the_selected_foreign_revision() {
        use jai_codetree::{CodeNode, CodeNodeId, CodeNodeKind, CodeNodeReference, CodeTree};

        let mut foreign_store = jai_codetree::CodeTreeStore::new();
        let foreign = foreign_store
            .publish(
                CodeTree::from_syntax(CodeNodeId(0), vec![CodeNode::unbound(
                    CodeNodeId(0),
                    CodeNodeKind::Ident,
                )])
                .unwrap(),
            )
            .unwrap();
        let mut root = CodeNode::unbound(CodeNodeId(0), CodeNodeKind::Ident);
        root.enclosing_load = Some(CodeNodeReference::Owned {
            owner: foreign.owner(),
            handle: foreign.tree().handle(foreign.root),
        });
        let mut store = jai_codetree::CodeTreeStore::new();
        let primary = store
            .publish(CodeTree::from_syntax(root.id, vec![root]).unwrap())
            .unwrap();
        let graph = jai_codetree::CodeGraphImage::close(primary.clone(), |owner, version| {
            (owner == foreign.owner() && version == foreign.version()).then(|| foreign.clone())
        })
        .unwrap();
        let pin = crate::PinnedCodeValue::from_graph(
            crate::CodeValue::Code(crate::OwnedCode {
                owner: store.owner().into(),
                handle: store.code_handle(primary.version()).unwrap(),
            }),
            graph,
        )
        .unwrap();
        let selected = pin
            .for_node(crate::OwnedCodeNode {
                owner: foreign.owner().into(),
                handle: foreign.tree().handle(foreign.root),
            })
            .unwrap();
        let reference =
            ReferenceInterpretation::Code(OwnedCodeReference::from_pin(selected.clone(), None));
        assert_eq!(
            reference.value_key(),
            Some(jai_semantic_model::ReferenceValueKey::Code(
                selected.value_key()
            ))
        );
        assert_ne!(selected.value_key().graph, pin.graph().revision_identity());
    }

    #[test]
    fn code_reference_retains_its_issued_revision_after_store_rollback() {
        jai_base::run_on_compiler_stack(|| {
            let mut store = jai_codetree::CodeTreeStore::new();
            let checkpoint = store.checkpoint();
            let pin = store
                .publish(crate::code_fixtures::expression(
                    jai_base::UnitId(1107),
                    jai_base::FileId(1107),
                    b"73",
                ))
                .unwrap();
            let value = crate::CodeValue::Code(crate::OwnedCode {
                owner: store.owner().into(),
                handle: store.code_handle(pin.version()).unwrap(),
            });
            let store = Rc::new(std::cell::RefCell::new(store));
            let cells = crate::CodeCells {
                destination: Some(Rc::clone(&store)),
                stores: Rc::new(std::collections::BTreeMap::new()),
            };
            let reference =
                OwnedCodeReference::new(value, cells.clone(), Some("original.jai")).unwrap();
            let identity = reference.captured().graph().revision_identity();
            let key = ReferenceInterpretation::Code(reference.clone()).value_key();
            store.borrow_mut().rollback(&checkpoint);
            assert!(cells.pin(value).is_err());
            assert_eq!(reference.value(), value);
            assert_eq!(reference.captured().graph().revision_identity(), identity);
            assert_eq!(
                ReferenceInterpretation::Code(reference.clone()).value_key(),
                key
            );
            assert_eq!(
                reference
                    .captured()
                    .graph()
                    .primary()
                    .node_text(value.node().node)
                    .unwrap(),
                "73"
            );
        });
    }
}
