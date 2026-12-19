//! Semantic constants written into machine memory by their target layout,
//! and read back out of it.

use std::rc::Rc;
use std::sync::Arc;

use jai_memory::{ReferenceObservation, Representation};
use jai_semantic_model::{
    AggregateKind, ConstId, ConstantAppend, ConstantAppendTarget, ConstantValue, LayoutIdentity,
    PrimitiveType, Type, TypeId,
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;

use super::decode::Kind;
use super::memory::DescriptorConstantBacking;
use super::{ExecutionInputs, Fault, Image, Machine, Program, ReferenceInterpretation, Registers};
use crate::machine::memory::representation_fault;

#[derive(Clone, Copy)]
pub(super) enum ConstantInputs<'a> {
    Local(&'a Rc<dyn ExecutionInputs>),
    Captured(&'a super::ExecutableInputProduct),
}

/// Receipt emitted by the actual constant decoder for an inline callable leaf.
#[derive(Clone, Debug)]
pub struct ConstantCallableOccurrence {
    pub offset: u64,
    pub leaf: ConstId,
    pub issuance: Arc<jai_jir::CertifiedCallableIssuance>,
}

impl<'a> ConstantInputs<'a> {
    pub(super) fn facts(self) -> &'a dyn ExecutionInputs {
        match self {
            Self::Local(inputs) => inputs.as_ref(),
            Self::Captured(product) => product,
        }
    }

    fn service_product(self) -> Option<Arc<super::ExecutableInputProduct>> {
        match self {
            Self::Local(_) => None,
            Self::Captured(product) => Some(Arc::new(product.clone())),
        }
    }
}

/// A checked workspace constant, not an activation return. Keep the issuing
/// image and memory world only as long as readers hold this observation.
#[derive(Clone)]
pub struct WorkspaceDescriptor {
    value: Arc<Representation<ReferenceInterpretation>>,
    ty: TypeId,
    program: Arc<jai_jir::CertifiedJirProgram>,
    machine: u64,
    world: Arc<super::MachineWorld>,
}

impl std::fmt::Debug for WorkspaceDescriptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceDescriptor")
            .field("ty", &self.ty)
            .finish_non_exhaustive()
    }
}

impl WorkspaceDescriptor {
    pub(super) fn belongs_to(&self, machine: &Machine) -> bool {
        self.machine == machine.identity() && Arc::ptr_eq(&self.world, &machine.world)
    }

    pub(super) fn representation(&self) -> &Representation<ReferenceInterpretation> {
        &self.value
    }

    pub(super) fn image(&self) -> Image<'_> {
        Image::of(&self.program)
    }

    pub(super) fn ty(&self) -> TypeId {
        self.ty
    }
}

impl Machine {
    /// Read the certified workspace query in result order. Do not register
    /// its synthetic procedure or allocate guest storage for its return slots.
    /// The normal encoder still owns placement, references and relocations.
    /// No guest instructions are charged. Poll cancellation and the deadline
    /// at observation boundaries without exposing a partial result.
    pub fn workspace_descriptors(
        &mut self,
        product: super::ExecutableInputProduct,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Vec<WorkspaceDescriptor>, Fault> {
        Self::poll_workspace_descriptors(budget)?;
        self.reconcile_roots();
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(product.clone());
        self.with_descriptor_inputs(&inputs, |machine| {
            machine.encode_workspace_descriptors(product, &inputs, budget)
        })
    }

    fn poll_workspace_descriptors(budget: Option<&crate::VmExecutionBudget>) -> Result<(), Fault> {
        if let Some(budget) = budget {
            budget.poll().map_err(Fault::execution_budget)?;
        }
        Ok(())
    }

    fn encode_workspace_descriptors(
        &mut self,
        product: super::ExecutableInputProduct,
        inputs: &Rc<dyn ExecutionInputs>,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<Vec<WorkspaceDescriptor>, Fault> {
        use jai_jir::{ExecutableBodyOrigin, ExecutableStage, InstructionKind, Terminator};
        let invalid = || Fault::new("expected a certified workspace descriptor query");
        let shared = product.shared_image();
        let program = Arc::clone(&shared)
            .certified_program()
            .ok_or_else(invalid)?;
        let entry = program.runnable().ok_or_else(invalid)?.entry();
        let certified: Arc<dyn super::ExecutableImage> = program.clone();
        if !Arc::ptr_eq(&shared, &certified)
            || product.body() != entry
            || entry.stage != ExecutableStage::CompileTime
            || entry.origin != ExecutableBodyOrigin::WorkspaceTypeTable
            || product.service_owner().is_some()
            || !product.target().same_semantics(program.image().target())
        {
            return Err(invalid());
        }
        let function = inputs.function(entry).ok_or_else(invalid)?;
        let signature = function
            .signatures
            .get(&function.signature)
            .ok_or_else(invalid)?;
        let [block] = function.blocks.as_slice() else {
            return Err(invalid());
        };
        let Some(Terminator::Return { values }) = &block.terminator else {
            return Err(invalid());
        };
        if signature.has_context()
            || !signature.parameters.is_empty()
            || signature.returns.len() != values.len()
            || values.len() != block.instructions.len()
        {
            return Err(invalid());
        }
        let image = Image::of(&program);
        let mut registers = Registers::default();
        let mut results = Vec::with_capacity(values.len());
        for ((&id, &result), &ty) in block
            .instructions
            .iter()
            .zip(values)
            .zip(&signature.returns)
        {
            Self::poll_workspace_descriptors(budget)?;
            let inst = &function.instructions[id.0 as usize];
            let InstructionKind::Constant { constant } = inst.kind else {
                return Err(invalid());
            };
            if inst.results.as_slice() != [result]
                || !matches!(
                    image.constants.get(constant),
                    Some(ConstantValue::TypeInfo { .. } | ConstantValue::ArrayDescriptor { .. })
                )
            {
                return Err(invalid());
            }
            let mut value = self.encoded_constant(
                &mut registers,
                &image,
                ConstantInputs::Local(inputs),
                constant,
                ty,
            )?;
            super::foreign_values::interpret_pointers(image, ty, &mut value)?;
            results.push(WorkspaceDescriptor {
                value: Arc::new(value),
                ty,
                program: Arc::clone(&program),
                machine: self.identity(),
                world: Arc::clone(&self.world),
            });
        }
        Self::poll_workspace_descriptors(budget)?;
        Ok(results)
    }
}

mod scalar;
use scalar::ScalarConstant;
pub use scalar::folded_scalar;
pub(super) use scalar::scalar_projection;

fn procedure_symbol(reference: &super::ExactProcedureRef) -> String {
    reference
        .product()
        .function()
        .and_then(|function| function.debug_name.clone())
        .unwrap_or_else(|| "<anonymous procedure>".to_owned())
}

pub(super) fn procedure_identity(
    reference: ReferenceInterpretation,
) -> Option<(String, jai_semantic_model::ExecutableCallableIdentity)> {
    match reference {
        ReferenceInterpretation::Procedure(reference) => Some((
            procedure_symbol(&reference),
            reference.body().callable_identity()?,
        )),
        // A source-selected foreign procedure survives #run as a
        // link-time symbol, not as the compiler process's loaded address.
        ReferenceInterpretation::ForeignProcedure(reference) => Some((
            reference.provider.symbol().to_string(),
            reference.provider.callable_identity(),
        )),
        ReferenceInterpretation::Storage(_)
        | ReferenceInterpretation::Type(_)
        | ReferenceInterpretation::UnavailableProcedure(_)
        | ReferenceInterpretation::Reflection(_)
        | ReferenceInterpretation::NativePointer
        | ReferenceInterpretation::OpaqueAddress
        | ReferenceInterpretation::Code(_) => None,
    }
}

pub(super) fn write_bytes<R: Clone>(
    out: &mut Representation<R>,
    offset: usize,
    bytes: &[u8],
) -> Result<(), Fault> {
    let end = offset
        .checked_add(bytes.len())
        .ok_or_else(|| Fault::new("a constant field extent overflows"))?;
    drop(
        out.write_initialized(offset..end, bytes)
            .map_err(representation_fault)?,
    );
    Ok(())
}

/// A descriptor read keeps the issued storage reference separate from the
/// raw-pointer fallback. The address never grants a replacement identity.
#[derive(Clone, Copy)]
pub(super) struct DataPointerSlot<'a> {
    address: u64,
    origin: Option<&'a ReferenceInterpretation>,
}

/// Extents consume the stored signed count. Raw inspection of `.count` or
/// optional provenance for `.data` is not an extent conversion.
pub(in crate::machine) fn descriptor_extent<R>(
    value: &Representation<R>,
    offset: usize,
) -> Result<u64, DescriptorExtentError> {
    let count = i64::from_le_bytes(*value.initialized_array(offset)?);
    u64::try_from(count).map_err(|_| DescriptorExtentError::Negative)
}

#[derive(Debug, thiserror::Error)]
pub(in crate::machine) enum DescriptorExtentError {
    #[error(transparent)]
    Representation(#[from] jai_memory::RepresentationError),
    #[error("descriptor count is negative")]
    Negative,
}

impl DescriptorExtentError {
    pub(super) fn into_fault(self) -> Fault {
        match self {
            Self::Representation(error) => representation_fault(error),
            Self::Negative => Fault::new(self.to_string()),
        }
    }
}

pub(in crate::machine) fn builtin_descriptor_fields(image: &Image<'_>) -> (usize, usize) {
    let offset = |name| {
        jai_semantic_model::descriptor_field_offset(image.target, name)
            .expect("builtin descriptor prefix") as usize
    };
    (offset("data"), offset("count"))
}

impl<'a> DataPointerSlot<'a> {
    pub(super) fn decode(
        value: &'a Representation<ReferenceInterpretation>,
        offset: usize,
    ) -> Result<Self, Fault> {
        let end = offset
            .checked_add(size_of::<u64>())
            .ok_or_else(|| Fault::new("pointer representation extent overflows"))?;
        let address = u64::from_le_bytes(
            *value
                .initialized_array(offset)
                .map_err(representation_fault)?,
        );
        let origin = backing_reference(value, offset..end)?;
        if let Some(origin) = origin
            && origin.storage().is_none()
            && !matches!(
                origin,
                ReferenceInterpretation::NativePointer | ReferenceInterpretation::OpaqueAddress
            )
        {
            return Err(Fault::new(
                "a data pointer has a non-storage interpretation",
            ));
        }
        if origin
            .and_then(ReferenceInterpretation::storage)
            .is_some_and(|s| s.address() != address)
        {
            return Err(Fault::new(
                "pointer bytes disagree with the issued storage reference",
            ));
        }
        Ok(Self { address, origin })
    }

    pub(super) fn address(self) -> u64 {
        self.address
    }

    pub(super) fn storage(self) -> Option<&'a super::memory::StorageReference> {
        self.origin.and_then(ReferenceInterpretation::storage)
    }

    fn constant_backing(
        self,
        machine: &Machine,
        content_alignment: u64,
    ) -> Result<DescriptorConstantBacking, Fault> {
        if matches!(self.origin, Some(ReferenceInterpretation::OpaqueAddress)) {
            return Ok(DescriptorConstantBacking::Original);
        }
        machine.memory.domain().descriptor_constant_backing(
            self.storage(),
            self.address,
            content_alignment,
        )
    }

    fn payload(
        self,
        machine: &Machine,
        addend: u64,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        if let Some(reference) = self.storage() {
            return machine
                .memory
                .domain()
                .read_reference(&reference.offset_bytes(i128::from(addend))?, size);
        }
        let address = self
            .address
            .checked_add(addend)
            .ok_or_else(|| Fault::new("pointer byte addend overflows"))?;
        let size = usize::try_from(size)
            .map_err(|_| Fault::new("pointer extent does not fit this host"))?;
        if let Some(mut view) = machine
            .memory
            .channel_place(self.address, || machine.descriptor_channels)
        {
            view.address = address;
            return view.read(&machine.memory, size);
        }
        // SAFETY: raw pointer values retain the caller's existing Jai/native
        // place lifetime and synchronization contract. Padding may be unknown.
        unsafe { machine.memory.read_pointer_representation(address, size) }
    }

    pub(super) fn text(self, machine: &Machine, count: usize) -> Result<Vec<u8>, Fault> {
        let mut bytes = vec![0; count];
        // SAFETY: the string consumer requests exactly its declared, initialized
        // bytes under the existing Jai/native synchronization contract.
        unsafe {
            machine.memory.domain().read_descriptor_bytes(
                self.storage(),
                self.address,
                &mut bytes,
                machine.descriptor_channels,
            )?;
        }
        Ok(bytes)
    }
}

fn backing_reference(
    value: &Representation<ReferenceInterpretation>,
    range: std::ops::Range<usize>,
) -> Result<Option<&ReferenceInterpretation>, Fault> {
    match super::memory::interpreted_reference(value, range).map_err(representation_fault)? {
        ReferenceObservation::Complete(reference) => Ok(Some(reference)),
        ReferenceObservation::Absent => Ok(None),
        ReferenceObservation::Incomplete | ReferenceObservation::Mixed => Err(Fault::new(
            "a pointer has an incomplete or mixed reference interpretation",
        )),
    }
}

impl Machine {
    pub(super) fn constant_procedure_value(
        &mut self,
        inputs: ConstantInputs<'_>,
        key: &jai_jir::ExecutableBodyKey,
        symbol: &str,
        signature: Option<TypeId>,
    ) -> Result<(u64, super::ExactProcedureRef), Fault> {
        let function = match inputs {
            ConstantInputs::Local(inputs) => self.function_id(inputs, key)?,
            ConstantInputs::Captured(product) => {
                self.register_executable(Arc::new(product.for_body(key)))
            },
        };
        self.name_procedure(function, symbol);
        let address = self.procedure_value(function, None)?;
        let reference = self
            .procedure_reference(function)?
            .ok_or_else(|| Fault::new("a named procedure has no original executable owner"))?
            .with_source_signature(signature);
        Ok((address, reference))
    }

    /// Decode a returned value through its exact execution image and storage
    /// interpretation. Returns `Ok(None)` when a content-only constant would
    /// lose an original descriptor backing; keep the returned projection for
    /// identity-bearing uses. Explicit reads are a separate operation.
    pub fn constant_projection(
        &mut self,
        projection: &super::OwnedReadProjection,
        constants: &mut impl ConstantAppendTarget,
    ) -> Result<Option<ConstantValue>, Fault> {
        self.constant_projection_with_occurrences(projection, constants, None)
    }

    /// Decode canonical data and append receipts for selected inline callable leaves.
    /// No receipts are appended when constant projection fails.
    pub fn constant_projection_with_occurrences(
        &mut self,
        projection: &super::OwnedReadProjection,
        constants: &mut impl ConstantAppendTarget,
        occurrences: Option<&mut Vec<ConstantCallableOccurrence>>,
    ) -> Result<Option<ConstantValue>, Fault> {
        if !projection.belongs_to(self) {
            return Err(Fault::new(
                "a read projection belongs to another execution world",
            ));
        }
        let image = projection.image();
        let ty = projection.ty();
        let value = projection.representation();
        if self.size_of(&image, ty)? as usize != value.len() {
            return Err(Fault::new(
                "a read projection has the wrong declared extent",
            ));
        }
        if matches!(
            super::decode::resolved(&image, ty),
            Some(Type::Primitive(PrimitiveType::Type))
        ) {
            return Ok(self
                .admitted_type_value::<false>(&image, value, None)?
                .map(ConstantValue::Type));
        }
        let mut constants = constants.append_constants();
        let Some(occurrences) = occurrences else {
            return self.decode_constant_representation(&image, ty, value, &mut constants, None, 0);
        };
        let start = occurrences.len();
        let result = self.decode_constant_representation(
            &image,
            ty,
            value,
            &mut constants,
            Some(occurrences),
            0,
        );
        if !matches!(result, Ok(Some(_))) {
            occurrences.truncate(start);
        }
        result
    }

    /// Observe the bytes of an actual retained string in its original world.
    ///
    /// Descriptor and global readiness interrupts remain typed faults; callers
    /// retain this projection and completed siblings before joining the real
    /// prerequisite. This does not enter guest code or release original custody.
    pub fn string_projection_bytes(
        &mut self,
        projection: &super::OwnedReadProjection,
    ) -> Result<Vec<u8>, Fault> {
        if !projection.belongs_to(self) {
            return Err(Fault::new(
                "a string projection belongs to another execution world",
            ));
        }
        let image = projection.image();
        let ty = projection.ty();
        if !matches!(
            super::decode::resolved(&image, ty),
            Some(Type::Primitive(PrimitiveType::String))
        ) {
            return Err(Fault::new("the retained value is not a string"));
        }
        let value = projection.representation();
        if self.size_of(&image, ty)? as usize != value.len() {
            return Err(Fault::new(
                "the retained string has another declared extent",
            ));
        }
        self.read_text_representation(&image, ty, value)
    }

    fn type_value_storage(
        &self,
        value: &Representation<ReferenceInterpretation>,
        address: u64,
    ) -> Result<Option<super::memory::StorageReference>, Fault> {
        Ok(
            match super::memory::interpreted_reference(value, 0..8).map_err(representation_fault)? {
                ReferenceObservation::Complete(ReferenceInterpretation::Storage(storage))
                    if storage.address() == address =>
                {
                    Some(storage.clone())
                },
                ReferenceObservation::Complete(ReferenceInterpretation::Reflection(reference))
                    if reference.storage.address() == address =>
                {
                    Some(reference.storage.clone())
                },
                ReferenceObservation::Complete(ReferenceInterpretation::Type(reference))
                    if reference.storage.address() == address =>
                {
                    Some(reference.storage.clone())
                },
                ReferenceObservation::Absent => None,
                ReferenceObservation::Complete(_)
                | ReferenceObservation::Incomplete
                | ReferenceObservation::Mixed => None,
            },
        )
    }

    /// A cast produces a Type that may escape the current executable. A
    /// constant projection only reads its ID in the current image.
    pub(super) fn admitted_type_value<const RETAIN: bool>(
        &self,
        image: &Image<'_>,
        value: &Representation<ReferenceInterpretation>,
        observed: Option<&mut super::code::ObservedTypes>,
    ) -> Result<Option<TypeId>, Fault> {
        if let Some(value) = super::reference::retained_type_value(value)? {
            return Ok((value.reference().owner() == image.owner
                && Some(value.universe_id()) == image.universe_id()
                && value.target().same_semantics(image.target)
                && image.certifies_type(value.described_type()))
            .then_some(value.described_type()));
        }
        if value.len() != 8 {
            return Ok(None);
        }
        let bytes = value.initialized_array(0).map_err(representation_fault)?;
        let address = u64::from_le_bytes(*bytes);
        let Some(storage) = self.type_value_storage(value, address)? else {
            return Ok(None);
        };
        let Some(authority) = storage.type_value_authority(self.memory.domain()) else {
            return Ok(None);
        };
        let Some(receipt) = authority.reflection_receipt() else {
            return Ok(None);
        };
        let ty = receipt.root_type();
        if receipt.owner_id() != image.owner
            || Some(receipt.universe_id()) != image.universe_id()
            || !authority.target().same_semantics(image.target)
        {
            return Ok(None);
        }
        let Some(semantic) = image.semantic else {
            return Ok(None);
        };
        let procedure = observed.and_then(|types| types.resolve(image, &authority));
        let local = image.certifies_type(ty) && semantic.authenticates_type_receipt(receipt);
        if !local && procedure.is_none() {
            return Ok(None);
        }
        // A child descriptor reached through a relocation (e.g. an enum's
        // internal_type) need never have been emitted as a Type literal. Give
        // its original storage the same nominal meaning as a reserved Type,
        // without replacing the pointer or the issued reflection authority.
        if RETAIN && authority.nominal().is_none() {
            // The inspected signature can have been issued after the caller
            // was frozen. Retain only the selected record's original inputs.
            let selected;
            let stores = if local {
                semantic.source_stores()
            } else {
                let handle = procedure.expect("admitted by an observed procedure");
                selected = handle
                    .local_graph()
                    .expect("observed local record")
                    .selected_source_data_projection(handle.id())
                    .map_err(|error| Fault::new(format!("cannot select observed Type: {error:?}")))?
                    .ok_or_else(|| Fault::new("missing observed Type"))?;
                selected.stores()
            };
            let meaning = crate::RetainedTypeValue::select(stores, ty, image.target)
                .map_err(|error| Fault::new(format!("cannot retain Type: {error:?}")))?;
            self.memory.retain_type_meaning(&storage, &meaning)?;
        }
        Ok(Some(ty))
    }

    /// Preserve an owner-bound Type value when it is outside this program's
    /// certified semantic demand set.
    pub fn owned_type_value(
        &self,
        projection: &super::OwnedReadProjection,
    ) -> Result<Option<crate::OwnedTypeValue>, Fault> {
        if !projection.belongs_to(self) {
            return Err(Fault::new(
                "a read projection belongs to another execution world",
            ));
        }
        let image = projection.image();
        if !matches!(
            super::decode::resolved(&image, projection.ty()),
            Some(Type::Primitive(PrimitiveType::Type))
        ) || projection.representation().len() != 8
        {
            return Ok(None);
        }
        let bytes = projection
            .representation()
            .initialized_array(0)
            .map_err(representation_fault)?;
        let address = u64::from_le_bytes(*bytes);
        let storage = self.type_value_storage(projection.representation(), address)?;
        let Some(value) = storage
            .and_then(|storage| storage.type_value_authority(self.memory.domain()))
            .and_then(|authority| authority.owned().cloned())
        else {
            return Ok(None);
        };
        if !value.target().same_semantics(image.target) {
            return Err(Fault::new(
                "a Type value's Type_Info belongs to a different target",
            ));
        }
        Ok(Some(value))
    }

    fn encode_field(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        constant: ConstId,
        ty: TypeId,
        out: &mut Representation<ReferenceInterpretation>,
        offset: usize,
        size: usize,
    ) -> Result<(), Fault> {
        let end = offset
            .checked_add(size)
            .ok_or_else(|| Fault::new("a constant field extent overflows"))?;
        let mut field = out.project(offset..end).map_err(representation_fault)?;
        self.encode(registers, image, program, constant, ty, &mut field)?;
        drop(
            out.replace(offset..end, &field, 0..size)
                .map_err(representation_fault)?,
        );
        Ok(())
    }
    pub(super) fn encoded_constant(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        constant: ConstId,
        ty: TypeId,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let size = self.size_of(image, ty)?;
        let mut bytes = Representation::zeroed(size as usize).map_err(representation_fault)?;
        self.encode(registers, image, program, constant, ty, &mut bytes)?;
        Ok(bytes)
    }

    /// The address of `constant` laid out as `ty`, written once per job.
    pub(super) fn materialize(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        constant: ConstId,
        ty: TypeId,
    ) -> Result<super::AllocationValue, Fault> {
        let key = (super::ExecutionInputKey::of(program.facts()), constant, ty);
        let frozen_constants = std::ptr::eq(image.constants, program.facts().image().constants);
        if frozen_constants && let Some(address) = registers.constants.get(&key) {
            return Ok(address.clone());
        }
        let bytes = self.encoded_constant(registers, image, program, constant, ty)?;
        let allocation = self.memory.intern_representation(&bytes, 16)?;
        if frozen_constants {
            registers.constants.insert(key, allocation.clone());
        }
        Ok(allocation)
    }

    pub(super) fn materialize_original_constant(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        constant: ConstId,
        ty: TypeId,
        original: &super::OriginalConstant,
    ) -> Result<super::AllocationValue, Fault> {
        let size = self.size_of(image, ty)?;
        let mut bytes = Representation::zeroed(size as usize).map_err(representation_fault)?;
        match original {
            super::OriginalConstant::Backing(backing) => {
                let Some(ConstantValue::String(text)) = image.constants.get(constant) else {
                    return Err(Fault::new(
                        "original backing has no string construction recipe",
                    ));
                };
                self.encode_text_with_backing(image, ty, text, &mut bytes, Some(backing))?;
            },
            super::OriginalConstant::Metadata(logical) => {
                if size != 8 || logical.len() != 8 {
                    return Err(Fault::new(
                        "original metadata has the wrong declared extent",
                    ));
                }
                self.encode(registers, image, program, constant, ty, &mut bytes)?;
                let jai_memory::ReferenceObservation::Complete(reference) =
                    bytes.reference(0..8).map_err(representation_fault)?
                else {
                    return Err(Fault::new(
                        "materialized metadata lost its original reference",
                    ));
                };
                let jai_memory::ReferenceObservation::Complete(expected) =
                    logical.reference(0..8).map_err(representation_fault)?
                else {
                    return Err(Fault::new(
                        "logical metadata has no complete original reference",
                    ));
                };
                if reference.value_key().as_ref() != Some(expected) {
                    return Err(Fault::new(
                        "materialized metadata differs from its original source",
                    ));
                }
                let reference = reference.clone();
                let origin = logical
                    .reference_origin(0..8)
                    .map_err(representation_fault)?
                    .expect("complete logical metadata retains its original reference object");
                let bits: [u8; 8] = *bytes.initialized_array(0).map_err(representation_fault)?;
                // Encoding materializes the original metadata value's
                // reference object, rather than constructing a new source value.
                bytes = Representation::from_reference_with_origin(bits, reference, origin);
            },
        }
        self.memory.intern_representation(&bytes, 16)
    }

    fn encode(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        constant: ConstId,
        ty: TypeId,
        out: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let value = image
            .constants
            .get(constant)
            .cloned()
            .ok_or_else(|| Fault::new(format!("constant {constant} is undefined")))?;
        self.encode_value_with_registers(registers, image, program, value, ty, out)
    }

    /// Write `value` as the bytes a value of type `ty` holds.
    pub(super) fn encode_value(
        &mut self,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        value: ConstantValue,
        ty: TypeId,
        out: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.encode_value_with_registers(&mut Registers::default(), image, program, value, ty, out)
    }

    fn encode_value_with_registers(
        &mut self,
        registers: &mut Registers,
        image: &Image<'_>,
        program: ConstantInputs<'_>,
        value: ConstantValue,
        ty: TypeId,
        out: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let resolved = super::decode::resolved(image, ty).cloned();
        match value {
            ConstantValue::Integer(value) => {
                ScalarConstant::Integer(&value).write(
                    matches!(
                        resolved,
                        Some(Type::Primitive(PrimitiveType::F32 | PrimitiveType::F64))
                    ),
                    out,
                )?;
            },
            ConstantValue::Bool(value) => ScalarConstant::Bool(value).write(false, out)?,
            ConstantValue::Character(value) => {
                ScalarConstant::Character(value).write(false, out)?
            },
            ConstantValue::Null => ScalarConstant::Null.write(false, out)?,
            ConstantValue::AbsolutePointer {
                ty: pointer_type,
                address,
            } => {
                if pointer_type != ty
                    || !matches!(
                        resolved,
                        Some(Type::Pointer { .. } | Type::Procedure { .. })
                    )
                    || !jai_semantic_model::absolute_pointer_address_is_canonical(
                        &address,
                        image.target,
                    )
                {
                    return Err(Fault::new(
                        "absolute pointer constant does not match its typed target address",
                    ));
                }
                let pointer_size = usize::try_from(image.target.pointer_size())
                    .map_err(|_| Fault::new("target pointer size is out of range"))?;
                if pointer_size > 8 || out.len() < pointer_size {
                    return Err(Fault::new(
                        "absolute pointer constant exceeds the VM address width",
                    ));
                }
                let address = address
                    .to_u64()
                    .ok_or_else(|| Fault::new("absolute pointer address exceeds 64 bits"))?;
                write_bytes(out, 0, &address.to_le_bytes()[..pointer_size])?;
            },
            ConstantValue::Type(described) => {
                let value = self.reserve_type_value(image, described, None)?;
                drop(
                    out.replace(0..8, &value, 0..8)
                        .map_err(representation_fault)?,
                );
            },
            ConstantValue::TypeInfo { owner, id } => {
                let remote = program
                    .service_product()
                    .map(|product| self.query_type_info_record_placement(&product, owner, id))
                    .transpose()?
                    .flatten();
                let placement = if let Some(placement) = remote {
                    placement
                } else {
                    self.record_placement(image, program.facts(), owner, id)?
                };
                let value = placement.representation(super::ReflectionReferenceKind::TypeInfo)?;
                drop(
                    out.replace(0..8, &value, 0..8)
                        .map_err(representation_fault)?,
                );
            },
            ConstantValue::Code { owner, handle } => {
                self.encode_code_constant(
                    crate::CodeValue::Code(crate::OwnedCode { owner, handle }),
                    image,
                    program.facts(),
                    out,
                )?;
            },
            ConstantValue::CodeNode { owner, handle } => self.encode_code_constant(
                crate::CodeValue::Node(crate::OwnedCodeNode { owner, handle }),
                image,
                program.facts(),
                out,
            )?,
            ConstantValue::Float(literal) => {
                ScalarConstant::Float(&literal).write(false, out)?;
            },
            ConstantValue::String(text) => self.encode_text(image, ty, &text, out)?,
            ConstantValue::ArrayDescriptor {
                ty: array_type,
                data,
                count,
                capacity,
            } => {
                let element = match resolved {
                    Some(Type::ArrayView { element } | Type::ResizableArray { element }) => element,
                    other => return Err(Fault::new(format!("array constant typed as {other:?}"))),
                };
                let count = u64::try_from(&count)
                    .map_err(|_| Fault::new("array constant count out of range"))?;
                let data = match image.constants.get(data).cloned() {
                    Some(ConstantValue::Null) => Arc::new(
                        Representation::initialized(&0_u64.to_le_bytes())
                            .map_err(representation_fault)?,
                    ),
                    Some(ConstantValue::DataPointer { target, addend }) => Arc::new(
                        self.data_pointer_placement(registers, program, &target, &addend)?
                            .representation(super::ReflectionReferenceKind::TypeInfo)?,
                    ),
                    Some(ConstantValue::AbsolutePointer { address, .. }) => {
                        if !jai_semantic_model::absolute_pointer_address_is_canonical(
                            &address,
                            image.target,
                        ) {
                            return Err(Fault::new(
                                "absolute array pointer is outside the target pointer width",
                            ));
                        }
                        let address = address.to_u64().ok_or_else(|| {
                            Fault::new("absolute array pointer exceeds the VM address width")
                        })?;
                        Arc::new(
                            Representation::initialized(&address.to_le_bytes())
                                .map_err(representation_fault)?,
                        )
                    },
                    // The elements laid out one stride apart need no `[N]T`
                    // type of their own, and one may not have been interned.
                    Some(ConstantValue::Aggregate { fields, .. }) => {
                        let stride = self.size_of(image, element)? as usize;
                        let extent = stride
                            .checked_mul(
                                usize::try_from(count)
                                    .map_err(|_| Fault::new("array count is out of range"))?,
                            )
                            .ok_or_else(|| Fault::new("array constant size overflow"))?;
                        let mut bytes =
                            Representation::zeroed(extent.max(1)).map_err(representation_fault)?;
                        let array =
                            jai_semantic_model::type_to_string(image.types, image.aggregates, ty)
                                .unwrap_or_else(|| format!("#{}", ty.0));
                        let fields = jai_semantic_model::resolve_array_constant_fields(
                            &fields,
                            Some(count),
                            &array,
                        )
                        .map_err(|error| Fault::new(error.to_string()))?;
                        for (index, field) in fields {
                            let start = index as usize * stride;
                            self.encode_field(
                                registers, image, program, field, element, &mut bytes, start,
                                stride,
                            )?;
                        }
                        self.memory
                            .intern_representation(&bytes, 16)?
                            .into_representation()
                    },
                    Some(ConstantValue::ArrayStorage {
                        fields,
                        trailing_bytes,
                        ..
                    }) => {
                        let stride = usize::try_from(self.size_of(image, element)?)
                            .map_err(|_| Fault::new("array element size is out of range"))?;
                        let count = usize::try_from(count)
                            .map_err(|_| Fault::new("array constant count is out of range"))?;
                        let logical_size = stride
                            .checked_mul(count)
                            .ok_or_else(|| Fault::new("array constant size overflow"))?;
                        let total_size = logical_size
                            .checked_add(trailing_bytes.len())
                            .ok_or_else(|| Fault::new("array backing size overflow"))?;
                        let mut bytes = Representation::zeroed(total_size.max(1))
                            .map_err(representation_fault)?;
                        let array =
                            jai_semantic_model::type_to_string(image.types, image.aggregates, ty)
                                .unwrap_or_else(|| format!("#{}", ty.0));
                        let fields = jai_semantic_model::resolve_array_constant_fields(
                            &fields,
                            Some(count as u64),
                            &array,
                        )
                        .map_err(|error| Fault::new(error.to_string()))?;
                        for (index, field) in fields {
                            let start = usize::try_from(index)
                                .ok()
                                .and_then(|index| index.checked_mul(stride))
                                .ok_or_else(|| Fault::new("array element offset overflow"))?;
                            self.encode_field(
                                registers, image, program, field, element, &mut bytes, start,
                                stride,
                            )?;
                        }
                        write_bytes(&mut bytes, logical_size, &trailing_bytes)?;
                        self.memory
                            .intern_representation(&bytes, 16)?
                            .into_representation()
                    },
                    Some(_) => {
                        let fixed = image.types.find(&Type::FixedArray {
                            element,
                            length: count,
                        });
                        let fixed = fixed
                            .ok_or_else(|| Fault::new("array constant storage type is missing"))?;
                        self.materialize(registers, image, program, data, fixed)?
                            .into_representation()
                    },
                    None => return Err(Fault::new("array constant data is undefined")),
                };
                let _ = array_type;
                let fields = self.named_fields(image, ty)?;
                for (name, offset, _) in fields {
                    if name == "data" {
                        drop(
                            out.replace(offset..offset + 8, &data, 0..8)
                                .map_err(representation_fault)?,
                        );
                        continue;
                    }
                    let bytes = match name.as_str() {
                        "count" => count,
                        "allocated" => capacity
                            .as_ref()
                            .map(|capacity| {
                                u64::try_from(capacity)
                                    .map_err(|_| Fault::new("array constant capacity out of range"))
                            })
                            .transpose()?
                            .unwrap_or(0),
                        _ => continue,
                    };
                    write_bytes(out, offset, &bytes.to_le_bytes())?;
                }
            },
            ConstantValue::Storage { storage, .. } => {
                let mut sources = std::collections::BTreeMap::new();
                for piece in storage.pieces() {
                    let source = match sources.entry((piece.source_type(), piece.source())) {
                        std::collections::btree_map::Entry::Occupied(source) => source.into_mut(),
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            let source_size = self.size_of(image, piece.source_type())? as usize;
                            let mut source = Representation::zeroed(source_size)
                                .map_err(representation_fault)?;
                            self.encode(
                                registers,
                                image,
                                program,
                                piece.source(),
                                piece.source_type(),
                                &mut source,
                            )?;
                            entry.insert(source)
                        },
                    };
                    let destination = piece.destination() as usize;
                    let source_offset = piece.source_offset() as usize;
                    let size = piece.size() as usize;
                    drop(
                        out.replace(
                            destination..destination + size,
                            source,
                            source_offset..source_offset + size,
                        )
                        .map_err(representation_fault)?,
                    );
                }
            },
            ConstantValue::Aggregate { fields, .. } => match resolved {
                Some(Type::Primitive(PrimitiveType::Any | PrimitiveType::String))
                | Some(Type::ArrayView { .. } | Type::ResizableArray { .. }) => {
                    let view = jai_semantic_model::descriptor_record_view(
                        image.types,
                        image.aggregates,
                        ty,
                    )
                    .map_err(|error| Fault::new(error.to_string()))?
                    .ok_or_else(|| Fault::new("constant has no descriptor record view"))?;
                    let fields = view
                        .resolve_constant_fields(
                            &fields,
                            image.types,
                            image.aggregates,
                            &mut self.layouts(image),
                            image.target,
                        )
                        .map_err(|error| Fault::new(error.to_string()))?;
                    for (field, value) in fields {
                        let field_type = image
                            .types
                            .find(&field.ty)
                            .ok_or_else(|| Fault::new("descriptor field type was not admitted"))?;
                        let size = self.size_of(image, field_type)? as usize;
                        let offset = field.offset as usize;
                        self.encode_field(
                            registers, image, program, value, field_type, out, offset, size,
                        )?;
                    }
                },
                Some(Type::FixedArray { element, length }) => {
                    let stride = self.size_of(image, element)? as usize;
                    let array =
                        jai_semantic_model::type_to_string(image.types, image.aggregates, ty)
                            .unwrap_or_else(|| format!("#{}", ty.0));
                    let fields = jai_semantic_model::resolve_array_constant_fields(
                        &fields,
                        Some(length),
                        &array,
                    )
                    .map_err(|error| Fault::new(error.to_string()))?;
                    for (index, field) in fields {
                        let start = index as usize * stride;
                        self.encode_field(
                            registers, image, program, field, element, out, start, stride,
                        )?;
                    }
                },
                _ => {
                    let Some(Type::Aggregate { definition, .. }) = resolved else {
                        return Err(Fault::new("struct constant targets a non-aggregate type"));
                    };
                    let aggregate = image
                        .aggregates
                        .get_finalized(definition)
                        .ok_or_else(|| Fault::new("aggregate constant definition is missing"))?;
                    let fields = aggregate
                        .resolve_constant_fields(&fields)
                        .map_err(|error| Fault::new(error.to_string()))?;
                    let layout = self.named_fields(image, ty)?;
                    for (field, value) in fields {
                        let (name, expected_field_type) = match field {
                            jai_semantic_model::AggregateConstantField::Member(member) => {
                                let member_type = member.ty().ok_or_else(|| {
                                    Fault::new(format!(
                                        "aggregate `{}` member `{}` has a type pending per-instance completion",
                                        aggregate.key.qualified_name, member.name()
                                    ))
                                })?;
                                (member.name(), member_type)
                            },
                            jai_semantic_model::AggregateConstantField::UnionTag(tag) => {
                                (tag.name.as_str(), tag.ty)
                            },
                        };
                        let (_, offset, layout_field_type) = layout
                            .iter()
                            .find(|(candidate, ..)| candidate == name)
                            .ok_or_else(|| {
                                Fault::new(format!(
                                    "aggregate `{}` has no layout for direct member `{name}`",
                                    aggregate.key.qualified_name
                                ))
                            })?;
                        let layout_field_type = layout_field_type.ok_or_else(|| {
                            Fault::new(format!("field `{name}` has no source type"))
                        })?;
                        if layout_field_type != expected_field_type {
                            return Err(Fault::new(format!(
                                "aggregate `{}` layout type disagrees with direct member `{name}`",
                                aggregate.key.qualified_name
                            )));
                        }
                        let size = self.size_of(image, expected_field_type)? as usize;
                        self.encode_field(
                            registers,
                            image,
                            program,
                            value,
                            expected_field_type,
                            out,
                            *offset,
                            size,
                        )?;
                    }
                },
            },
            // An erased value is the record the program sees: the payload's
            // own `Type_Info` and a pointer to the payload itself, which is
            // placed once like any other constant.
            ConstantValue::Any { witness, payload } => {
                let described = self
                    .type_info_placement(image, program.facts(), witness)?
                    .representation(super::ReflectionReferenceKind::AnyWitness)?;
                let value = self.materialize(registers, image, program, payload, witness)?;
                if out.len() < 16 {
                    return Err(Fault::new("an Any needs room for its type and its value"));
                }
                drop(
                    out.replace(0..8, &described, 0..8)
                        .map_err(representation_fault)?,
                );
                let value = value.into_representation();
                drop(
                    out.replace(8..16, &value, 0..8)
                        .map_err(representation_fault)?,
                );
            },
            ConstantValue::Procedure {
                symbol,
                callable,
                ty: source_signature,
            } => {
                let key = program
                    .facts()
                    .callable(&callable)
                    .cloned()
                    .ok_or_else(|| {
                        Fault::new(format!(
                            "the compile-time program has no body for the procedure `{symbol}`"
                        ))
                    })?;
                let (address, reference) =
                    self.constant_procedure_value(program, &key, &symbol, Some(source_signature))?;
                if out.len() < 8 {
                    return Err(Fault::new("a procedure value needs room for its address"));
                }
                drop(
                    out.write_reference(
                        0..8,
                        &address.to_le_bytes(),
                        ReferenceInterpretation::Procedure(reference),
                    )
                    .map_err(|refused| representation_fault(refused.error))?,
                );
            },
            ConstantValue::ProcedureAddress {
                symbol,
                ty,
                callable,
                callable_signature,
            } => {
                if !matches!(
                    super::decode::resolved(image, ty),
                    Some(Type::Pointer { .. })
                ) {
                    return Err(Fault::new(
                        "a procedure address constant needs a pointer type",
                    ));
                }
                let key = program
                    .facts()
                    .callable(&callable)
                    .cloned()
                    .ok_or_else(|| {
                        Fault::new(format!(
                            "the compile-time program has no body for procedure address `{symbol}`"
                        ))
                    })?;
                let (address, reference) =
                    self.constant_procedure_value(program, &key, &symbol, callable_signature)?;
                if out.len() < 8 {
                    return Err(Fault::new("a procedure address needs room for its address"));
                }
                drop(
                    out.write_reference(
                        0..8,
                        &address.to_le_bytes(),
                        ReferenceInterpretation::Procedure(reference),
                    )
                    .map_err(|refused| representation_fault(refused.error))?,
                );
            },
            ConstantValue::DataPointer { target, addend } => {
                if !matches!(resolved, Some(Type::Pointer { .. })) {
                    return Err(Fault::new(
                        "data pointer constant does not match a pointer type",
                    ));
                }
                let pointer_size = image.target.pointer_size() as usize;
                if out.len() < pointer_size {
                    return Err(Fault::new("a data pointer needs room for its address"));
                }
                let placement =
                    self.data_pointer_placement(registers, program, &target, &addend)?;
                let value = placement.representation(super::ReflectionReferenceKind::TypeInfo)?;
                drop(
                    out.replace(0..pointer_size, &value, 0..pointer_size)
                        .map_err(representation_fault)?,
                );
            },
            other => {
                return Err(Fault::new(format!(
                    "compile-time execution cannot place the constant {other:?} in memory yet"
                )));
            },
        }
        Ok(())
    }

    fn data_pointer_placement(
        &mut self,
        registers: &mut Registers,
        program: ConstantInputs<'_>,
        target: &str,
        addend: &jai_semantic_model::ByteAddend,
    ) -> Result<super::PlacedImageValue, Fault> {
        let local = match program {
            ConstantInputs::Local(inputs) => inputs.global_named(target).map(|key| (inputs, key)),
            ConstantInputs::Captured(_) => None,
        };
        let declared = local
            .map(|(inputs, key)| {
                self.global_placement(registers, &inputs.image(), inputs, key, Some(target))
            })
            .transpose()?;
        let base = if let Some(binding) = program.facts().compiler_data(target) {
            super::PlacedImageValue {
                storage: binding.storage(self.memory.domain())?,
                reflection: None,
                image_allocation: false,
            }
        } else if let Some(placed) = declared {
            placed
        } else {
            // A name alone cannot select another job's dynamic File binding.
            let sealed = matches!(program, ConstantInputs::Local(inputs) if inputs.bound_file_inputs().is_some());
            self.metadata()
                .symbols
                .get(target)
                .filter(|placed| !sealed || placed.image_allocation)
                .cloned()
                .ok_or_else(|| {
                    Fault::new(format!("data pointer target `{target}` is not loaded"))
                })?
        };
        let displacement = addend.checked_to_i64().ok_or_else(|| {
            Fault::new(format!(
                "data pointer `{target}` byte addend is out of range"
            ))
        })?;
        base.address()
            .checked_add_signed(displacement)
            .ok_or_else(|| {
                Fault::new(format!("data pointer `{target}` address is out of range"))
            })?;
        base.offset(i128::from(displacement))
    }

    /// The constant the `ty` value `bytes` stands for, its parts interned
    /// into `constants`. None when it holds something only this machine can
    /// reach: a pointer into its memory, a procedure no program named, a
    /// workspace handle.
    pub fn constant(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        bytes: &[u8],
        constants: &mut impl ConstantAppendTarget,
    ) -> Result<Option<ConstantValue>, Fault> {
        let value = Representation::initialized(bytes).map_err(representation_fault)?;
        self.constant_representation(image, ty, &value, constants)
    }

    pub(super) fn constant_representation(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        value: &Representation<ReferenceInterpretation>,
        constants: &mut impl ConstantAppendTarget,
    ) -> Result<Option<ConstantValue>, Fault> {
        self.decode_constant_representation(
            image,
            ty,
            value,
            &mut constants.append_constants(),
            None,
            0,
        )
    }

    fn decode_constant_representation(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        value: &Representation<ReferenceInterpretation>,
        constants: &mut ConstantAppend<'_>,
        mut occurrences: Option<&mut Vec<ConstantCallableOccurrence>>,
        base: u64,
    ) -> Result<Option<ConstantValue>, Fault> {
        let word = |offset: usize| -> Result<u64, Fault> {
            if offset >= value.len() {
                return Ok(0);
            }
            let end = offset.saturating_add(8).min(value.len());
            let bytes = value
                .initialized_bytes(offset..end)
                .map_err(representation_fault)?;
            let mut buffer = [0u8; 8];
            buffer[..bytes.len()].copy_from_slice(bytes);
            Ok(u64::from_le_bytes(buffer))
        };
        let resolved = super::decode::resolved(image, ty).cloned();
        Ok(Some(match resolved {
            Some(Type::Primitive(PrimitiveType::String)) => {
                let (data, count) = self.descriptor_fields(image, ty)?;
                let pointer = DataPointerSlot::decode(value, data)?;
                if matches!(
                    pointer.constant_backing(self, 1)?,
                    DescriptorConstantBacking::Original
                ) {
                    return Ok(None);
                }
                ConstantValue::String(
                    pointer.text(self, super::marshal::text_count(value, count)?)?,
                )
            },
            Some(Type::Primitive(PrimitiveType::Type)) => {
                match self.described_type(image, value)? {
                    Some(described) => ConstantValue::Type(described),
                    None => return Ok(None),
                }
            },
            Some(Type::Primitive(PrimitiveType::Code | PrimitiveType::CodeNode)) => {
                // Only opaque handles have a constant form here. A live node
                // view may have edits; its issued source is not its value.
                match word(0)? {
                    0 => ConstantValue::Null,
                    handle => match self.code_value_at(handle) {
                        Some(crate::CodeValue::Code(code)) => ConstantValue::Code {
                            owner: code.owner,
                            handle: code.handle,
                        },
                        Some(crate::CodeValue::Node(node)) => ConstantValue::CodeNode {
                            owner: node.owner,
                            handle: node.handle,
                        },
                        None => return Ok(None),
                    },
                }
            },
            Some(Type::Primitive(PrimitiveType::Any)) => {
                let type_pointer = value.project(0..8).map_err(representation_fault)?;
                let Some(witness) = self.described_type(image, &type_pointer)? else {
                    return Ok(None);
                };
                let pointer = DataPointerSlot::decode(value, 8)?;
                let alignment = if pointer.storage().is_some_and(|s| s.carrier_align() > 1) {
                    self.layout_extent(image, witness)?.1
                } else {
                    1
                };
                if matches!(
                    pointer.constant_backing(self, alignment)?,
                    DescriptorConstantBacking::Original
                ) {
                    return Ok(None);
                }
                if pointer.address == 0 && pointer.origin.is_none() {
                    // An explicitly constructed Any can carry a valid descriptor
                    // and a null value pointer. It is a descriptor, not a boxed
                    // payload to read or materialize.
                    let view = jai_semantic_model::descriptor_record_view(
                        image.types,
                        image.aggregates,
                        ty,
                    )
                    .map_err(|error| Fault::new(error.to_string()))?
                    .ok_or_else(|| Fault::new("Any has no descriptor record view"))?;
                    let fields = view
                        .fields(
                            image.types,
                            image.aggregates,
                            &mut self.layouts(image),
                            image.target,
                        )
                        .map_err(|error| Fault::new(error.to_string()))?;
                    let field = fields
                        .iter()
                        .find(|field| field.name == "type")
                        .ok_or_else(|| Fault::new("Any has no type field"))?;
                    let field_type = image
                        .types
                        .find(&field.ty)
                        .ok_or_else(|| Fault::new("Any type field was not admitted"))?;
                    let Some(descriptor) =
                        self.constant_representation(image, field_type, &type_pointer, constants)?
                    else {
                        return Ok(None);
                    };
                    let descriptor = constants.intern(descriptor);
                    let null = constants.intern(ConstantValue::Null);
                    return Ok(Some(ConstantValue::Aggregate {
                        ty,
                        fields: vec![
                            (Some("type".into()), descriptor),
                            (Some("value_pointer".into()), null),
                        ],
                    }));
                }
                let payload_size = self.size_of(image, witness)?;
                let mut payload = pointer.payload(self, 0, payload_size)?;
                // SAFETY: dereferencing Any uses its admitted witness as the
                // source/native typed access contract, with exact payload bounds.
                unsafe {
                    super::foreign_values::mark_foreign_data_fields(image, witness, &mut payload)?
                };
                let Some(payload) =
                    self.constant_representation(image, witness, &payload, constants)?
                else {
                    return Ok(None);
                };
                ConstantValue::Any {
                    witness,
                    payload: constants.intern(payload),
                }
            },
            Some(Type::Pointer { pointee, .. }) => {
                let reference = self.reference_at(value, 0)?;
                let address = word(0)?;
                let foreign_origin = value
                    .has_foreign_origin(0..value.len())
                    .map_err(representation_fault)?;
                match (address, reference) {
                    (0, None) => ConstantValue::Null,
                    (address, None) if !is_type_info(image, pointee) && !foreign_origin => {
                        // Byte-only values cannot export a live machine allocation as an
                        // absolute pointer; a retained Storage interpretation handles it.
                        if self.memory.storage_reference(address).is_some() {
                            return Ok(None);
                        }
                        ConstantValue::AbsolutePointer {
                            ty,
                            address: address.into(),
                        }
                    },
                    (
                        _,
                        Some(
                            ReferenceInterpretation::NativePointer
                            | ReferenceInterpretation::OpaqueAddress,
                        ),
                    ) => return Ok(None),
                    (_, Some(ReferenceInterpretation::Reflection(reference)))
                        if is_type_info(image, pointee) =>
                    {
                        let handle = reference.handle();
                        let owner = if handle.is_image() {
                            let Some(owner) =
                                image.type_infos.and_then(|store| store.metadata_owner())
                            else {
                                return Ok(None);
                            };
                            owner
                        } else {
                            let Some(infos) =
                                image.type_infos.filter(|infos| handle.belongs_to(*infos))
                            else {
                                return Ok(None);
                            };
                            let Some(owner) = infos.metadata_owner() else {
                                return Ok(None);
                            };
                            owner
                        };
                        ConstantValue::TypeInfo {
                            owner,
                            id: handle.id(),
                        }
                    },
                    (_, Some(ReferenceInterpretation::Storage(storage)))
                        if is_type_info(image, pointee) =>
                    {
                        let Some(authority) = storage.type_value_authority(self.memory.domain())
                        else {
                            return Ok(None);
                        };
                        let Some(infos) = image.type_infos else {
                            return Ok(None);
                        };
                        let Some(constant) =
                            type_info_authority_constant(&authority, infos, image.target)
                        else {
                            return Ok(None);
                        };
                        constant
                    },
                    (_, reference)
                        if matches!(
                            super::decode::resolved(image, pointee),
                            Some(Type::Primitive(PrimitiveType::Void))
                        ) =>
                    {
                        let callable_signature = match reference.as_ref() {
                            Some(ReferenceInterpretation::Procedure(reference)) => {
                                reference.source_signature()
                            },
                            _ => None,
                        };
                        let Some((symbol, callable)) = reference.and_then(procedure_identity)
                        else {
                            return Ok(None);
                        };
                        ConstantValue::ProcedureAddress {
                            symbol,
                            ty,
                            callable,
                            callable_signature,
                        }
                    },
                    _ => return Ok(None),
                }
            },
            Some(Type::Procedure { .. }) => {
                let address = word(0)?;
                let reference = self.reference_at(value, 0)?;
                let foreign_origin = value
                    .has_foreign_origin(0..value.len())
                    .map_err(representation_fault)?;
                match (address, reference) {
                    (0, None) => ConstantValue::Null,
                    (address, None) if !foreign_origin => ConstantValue::AbsolutePointer {
                        ty,
                        address: address.into(),
                    },
                    (_, None) => return Ok(None),
                    (_, Some(reference)) => {
                        let issuance = occurrences.as_ref().and_then(|_| match &reference {
                            ReferenceInterpretation::Procedure(reference) => {
                                reference.product().callable_issuance().cloned()
                            },
                            _ => None,
                        });
                        let Some((symbol, callable)) = procedure_identity(reference) else {
                            return Ok(None);
                        };
                        let constant = ConstantValue::Procedure {
                            symbol,
                            ty,
                            callable,
                        };
                        if let (Some(out), Some(issuance)) = (occurrences.as_deref_mut(), issuance)
                        {
                            out.push(ConstantCallableOccurrence {
                                offset: base,
                                leaf: constants.intern(constant.clone()),
                                issuance,
                            });
                        }
                        constant
                    },
                }
            },
            Some(Type::FixedArray { element, length }) => {
                let stride = self.size_of(image, element)? as usize;
                let mut fields = Vec::with_capacity(length as usize);
                for index in 0..length as usize {
                    let start = index
                        .checked_mul(stride)
                        .ok_or_else(|| Fault::new("array element offset overflow"))?;
                    let end = start
                        .checked_add(stride)
                        .ok_or_else(|| Fault::new("array element extent overflow"))?;
                    let item = value.project(start..end).map_err(representation_fault)?;
                    let Some(item) = self.decode_constant_representation(
                        image,
                        element,
                        &item,
                        constants,
                        occurrences.as_deref_mut(),
                        base + start as u64,
                    )?
                    else {
                        return Ok(None);
                    };
                    fields.push((None, constants.intern(item)));
                }
                ConstantValue::Aggregate { ty, fields }
            },
            Some(Type::ArrayView { element } | Type::ResizableArray { element }) => {
                let (data_offset, count_offset) = self.descriptor_fields(image, ty)?;
                let pointer = DataPointerSlot::decode(value, data_offset)?;
                let (stride, alignment) = self.layout_extent(image, element)?;
                let DescriptorConstantBacking::Contents {
                    remaining: allocation_remaining,
                } = pointer.constant_backing(self, alignment)?
                else {
                    return Ok(None);
                };
                let data = pointer.address;
                let count = descriptor_extent(value, count_offset)
                    .map_err(DescriptorExtentError::into_fault)?;
                let logical_size = stride
                    .checked_mul(count)
                    .ok_or_else(|| Fault::new("array constant size overflow"))?;
                let items = if logical_size == 0 {
                    None
                } else {
                    Some(pointer.payload(self, 0, logical_size)?)
                };
                let mut fields = Vec::with_capacity(count as usize);
                if let Some(items) = &items {
                    let stride = usize::try_from(stride)
                        .map_err(|_| Fault::new("array element size does not fit this host"))?;
                    for index in 0..count as usize {
                        let start = index
                            .checked_mul(stride)
                            .ok_or_else(|| Fault::new("array element offset overflow"))?;
                        let end = start
                            .checked_add(stride)
                            .ok_or_else(|| Fault::new("array element extent overflow"))?;
                        let mut item = items.project(start..end).map_err(representation_fault)?;
                        // SAFETY: the descriptor's logical count promises live,
                        // initialized elements, not initialized element padding.
                        unsafe {
                            super::foreign_values::mark_foreign_data_fields(
                                image, element, &mut item,
                            )?
                        };
                        let Some(item) =
                            self.constant_representation(image, element, &item, constants)?
                        else {
                            return Ok(None);
                        };
                        fields.push((None, constants.intern(item)));
                    }
                }
                let trailing_bytes = if let Some(remaining) = allocation_remaining {
                    if remaining < logical_size {
                        return Err(Fault::new(format!(
                            "array descriptor has {logical_size} logical bytes but its backing allocation has {remaining}"
                        )));
                    }
                    let trailing_size = remaining - logical_size;
                    if trailing_size == 0 {
                        Vec::new()
                    } else {
                        let trailing_size = usize::try_from(trailing_size).map_err(|_| {
                            Fault::new("array backing extent does not fit this host")
                        })?;
                        let trailing = pointer.payload(self, logical_size, trailing_size as u64)?;
                        // Capacity beyond count has no source-language
                        // value; zero is its deterministic data-image form.
                        let mut bytes = vec![0; trailing_size];
                        trailing
                            .copy_initialized_bytes(0..trailing_size, &mut bytes)
                            .map_err(representation_fault)?;
                        bytes
                    }
                } else {
                    Vec::new()
                };
                let data = if data == 0 {
                    ConstantValue::Null
                } else if allocation_remaining.is_some() {
                    ConstantValue::ArrayStorage {
                        ty,
                        fields,
                        trailing_bytes,
                    }
                } else {
                    ConstantValue::Aggregate { ty, fields }
                };
                // A resizable array also records its allocated capacity.
                let capacity = match resolved {
                    Some(Type::ResizableArray { .. }) => self
                        .named_fields(image, ty)?
                        .iter()
                        .find(|(name, ..)| name == "allocated")
                        .map(|(_, offset, _)| word(*offset).map(Into::into))
                        .transpose()?,
                    _ => None,
                };
                ConstantValue::ArrayDescriptor {
                    ty,
                    data: constants.intern(data),
                    count: count.into(),
                    capacity,
                }
            },
            Some(Type::Aggregate { definition, .. })
                if image.aggregates.get(definition).is_some_and(|definition| {
                    matches!(
                        definition.key.kind,
                        AggregateKind::Struct | AggregateKind::Union
                    )
                }) =>
            {
                let mut layouts = jai_semantic_model::LayoutStore::new();
                let root = layouts
                    .layout_of(image.types, image.aggregates, ty, image.target)
                    .map_err(Fault::layout)?;
                let root = layouts
                    .get(root)
                    .ok_or_else(|| Fault::new("aggregate layout disappeared"))?;
                if root.fields.iter().any(|field| {
                    matches!(
                        field.role,
                        jai_semantic_model::LayoutFieldRole::OverlayAlias { .. }
                    )
                }) {
                    return self.constant_storage_representation(
                        image,
                        root,
                        value,
                        constants,
                        occurrences,
                        base,
                    );
                }
                let layout = self.named_fields(image, ty)?;
                // A tagged union holds only the member its tag selects.
                let aggregate = image.aggregates.get(definition);
                let active = match aggregate.and_then(|aggregate| aggregate.union_tag.as_ref()) {
                    Some(tag) => {
                        let Some((_, offset, Some(tag_type))) =
                            layout.iter().find(|(name, ..)| *name == tag.name)
                        else {
                            return Ok(None);
                        };
                        let size = self.size_of(image, *tag_type)? as usize;
                        let end = offset
                            .checked_add(size)
                            .ok_or_else(|| Fault::new("union tag extent overflow"))?;
                        let tag_value =
                            value.project(*offset..end).map_err(representation_fault)?;
                        let Some(ConstantValue::Integer(value)) =
                            self.constant_representation(image, *tag_type, &tag_value, constants)?
                        else {
                            return Ok(None);
                        };
                        Some(value)
                    },
                    None => None,
                };
                let mut fields = Vec::new();
                for (name, offset, field) in layout {
                    let Some(field) = field else { return Ok(None) };
                    let inactive = active.as_ref().is_some_and(|active| {
                        aggregate
                            .and_then(|aggregate| {
                                aggregate.field_member_named(&name).ok().flatten()
                            })
                            .and_then(|member| member.union_tag())
                            .and_then(|tag| image.constants.get(tag))
                            .is_some_and(
                                |tag| !matches!(tag, ConstantValue::Integer(value) if value == active),
                            )
                    });
                    if inactive {
                        continue;
                    }
                    let size = self.size_of(image, field)? as usize;
                    let end = offset
                        .checked_add(size)
                        .ok_or_else(|| Fault::new("aggregate field extent overflow"))?;
                    let field_value = value.project(offset..end).map_err(representation_fault)?;
                    let Some(field_value) = self.decode_constant_representation(
                        image,
                        field,
                        &field_value,
                        constants,
                        occurrences.as_deref_mut(),
                        base + offset as u64,
                    )?
                    else {
                        return Ok(None);
                    };
                    fields.push((Some(name), constants.intern(field_value)));
                }
                ConstantValue::Aggregate { ty, fields }
            },
            _ => {
                let shape = match self.kind(image, ty)? {
                    Kind::Bool => super::ScalarRepresentation::Bool,
                    Kind::Int(width) => super::ScalarRepresentation::Integer(
                        jai_semantic_model::IntegerRepresentation {
                            bits: width.bits,
                            signed: width.signed,
                        },
                    ),
                    Kind::F32 => {
                        super::ScalarRepresentation::Float(jai_semantic_model::FloatWidth::F32)
                    },
                    Kind::F64 => {
                        super::ScalarRepresentation::Float(jai_semantic_model::FloatWidth::F64)
                    },
                    Kind::Pointer | Kind::Bytes(_) => return Ok(None),
                };
                return scalar_projection(value, shape);
            },
        }))
    }

    fn constant_storage_representation(
        &self,
        image: &Image<'_>,
        layout: &jai_semantic_model::Layout,
        value: &Representation<ReferenceInterpretation>,
        constants: &mut ConstantAppend<'_>,
        mut occurrences: Option<&mut Vec<ConstantCallableOccurrence>>,
        base: u64,
    ) -> Result<Option<ConstantValue>, Fault> {
        let storage_fault =
            |error: jai_semantic_model::ConstantStorageError| Fault::new(error.to_string());
        let mut builder = jai_semantic_model::ConstantStorageBuilder::from_layout(layout)
            .map_err(storage_fault)?;
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let mut symbolic = vec![false; value.len()];
        for (reference, destination, source_range, width) in value.reference_slices() {
            let Some((source_type, source)) = self.constant_storage_reference(image, reference)?
            else {
                return Ok(None);
            };
            let source_layout = layouts
                .layout_of(image.types, image.aggregates, source_type, image.target)
                .map_err(Fault::layout)?;
            let source_layout = layouts
                .get(source_layout)
                .ok_or_else(|| Fault::new("reference layout disappeared"))?;
            if source_layout.size != width as u64 {
                return Err(Fault::new(
                    "a stored reference has an incompatible target width",
                ));
            }
            let source = constants.intern(source);
            if source_range.start == 0
                && destination.len() == width
                && let Some(out) = occurrences.as_deref_mut()
                && let ReferenceInterpretation::Procedure(procedure) = reference
                && let Some(issuance) = procedure.product().callable_issuance()
            {
                out.push(ConstantCallableOccurrence {
                    offset: base + destination.start as u64,
                    leaf: source,
                    issuance: Arc::clone(issuance),
                });
            }
            builder
                .write_slice(
                    destination.start as u64,
                    source,
                    source_layout,
                    source_range.start as u64,
                    destination.len() as u64,
                )
                .map_err(storage_fault)?;
            symbolic[destination].fill(true);
        }
        let Some(byte_type) = image.types.find(&Type::Primitive(PrimitiveType::U8)) else {
            return Ok(None);
        };
        let byte_layout = layouts
            .layout_of(image.types, image.aggregates, byte_type, image.target)
            .map_err(Fault::layout)?;
        let byte_layout = layouts
            .get(byte_layout)
            .ok_or_else(|| Fault::new("byte layout disappeared"))?;
        for (offset, symbolic) in symbolic.into_iter().enumerate() {
            if symbolic {
                continue;
            }
            let byte = value
                .initialized_bytes(offset..offset + 1)
                .map_err(representation_fault)?[0];
            if byte != 0 {
                let source = constants.intern(ConstantValue::Integer(byte.into()));
                builder
                    .write_slice(offset as u64, source, byte_layout, 0, 1)
                    .map_err(storage_fault)?;
            }
        }
        Ok(Some(builder.finish()))
    }

    fn constant_storage_reference(
        &self,
        image: &Image<'_>,
        reference: &ReferenceInterpretation,
    ) -> Result<Option<(TypeId, ConstantValue)>, Fault> {
        if let ReferenceInterpretation::Procedure(procedure) = reference
            && let Some(ty) = procedure.source_signature()
            && procedure.product().image().universe_id() == image.universe_id()
        {
            let Some((symbol, callable)) = procedure_identity(reference.clone()) else {
                return Ok(None);
            };
            return Ok(Some((ty, ConstantValue::Procedure {
                symbol,
                ty,
                callable,
            })));
        }
        let Some(void) = image.types.find(&Type::Primitive(PrimitiveType::Void)) else {
            return Ok(None);
        };
        let Some(pointer_type) = image.types.find(&Type::Pointer {
            pointee: void,
            typed: true,
        }) else {
            return Ok(None);
        };
        if let Some((symbol, callable)) = procedure_identity(reference.clone()) {
            return Ok(Some((pointer_type, ConstantValue::ProcedureAddress {
                symbol,
                ty: pointer_type,
                callable,
                callable_signature: None,
            })));
        }
        if let ReferenceInterpretation::Storage(reference) = reference {
            if let Some(constant) = reference.compiler_pointer_constant(self.memory.domain())? {
                return Ok(Some((pointer_type, constant)));
            }
            let metadata = self.metadata();
            let mut symbols = metadata.symbols.iter().collect::<Vec<_>>();
            symbols.sort_unstable_by_key(|(symbol, _)| *symbol);
            for (symbol, placement) in symbols {
                if placement.storage.same_allocation(reference) {
                    let addend =
                        BigInt::from(reference.address()) - BigInt::from(placement.address());
                    return Ok(Some((pointer_type, ConstantValue::DataPointer {
                        target: symbol.clone(),
                        addend: jai_semantic_model::ByteAddend::from_bytes(addend),
                    })));
                }
            }
        }
        Ok(None)
    }

    pub(super) fn reference_at(
        &self,
        value: &Representation<ReferenceInterpretation>,
        offset: usize,
    ) -> Result<Option<ReferenceInterpretation>, Fault> {
        let end = offset
            .checked_add(8)
            .ok_or_else(|| Fault::new("pointer representation extent overflows"))?;
        Ok(backing_reference(value, offset..end)?.cloned())
    }

    pub(super) fn pointer_payload(
        &self,
        value: &Representation<ReferenceInterpretation>,
        offset: usize,
        addend: u64,
        size: u64,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        DataPointerSlot::decode(value, offset)?.payload(self, addend, size)
    }

    /// A local semantic type requires the original reflection reference.
    pub(super) fn described_type(
        &self,
        image: &Image<'_>,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<Option<TypeId>, Fault> {
        if let Some(value) = super::reference::retained_type_value(value)? {
            return Ok((value.reference().owner() == image.owner
                && value.target().same_semantics(image.target))
            .then_some(value.described_type()));
        }
        let Some(ReferenceInterpretation::Reflection(reference)) = self.reference_at(value, 0)?
        else {
            return Ok(None);
        };
        let source = reference.source();
        Ok(
            (source.ty.owner() == image.owner && source.target == *image.target)
                .then_some(source.ty.type_id()),
        )
    }

    /// The type an executing-owner record describes, whether the executing
    /// owner made it or it was published for every unit to share.
    pub(super) fn recorded_type(
        &self,
        image: &Image<'_>,
        program: &dyn Program,
        id: jai_semantic_model::TypeInfoId,
    ) -> Option<TypeId> {
        let owner = image.type_infos?.metadata_owner()?;
        self.record_source(image, program, owner, id)
    }

    /// Ordinary Type_Info constants and remote queries consume the same issuance as boxing.
    pub(super) fn record_placement(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        owner: jai_semantic_model::MetadataOwnerId,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<super::PlacedImageValue, Fault> {
        if id.is_published_image() {
            return self.published_type_info_placement(program, id);
        }
        if image
            .semantic
            .is_some_and(|f| f.get_type_info(owner, id).is_some())
        {
            return self.selected_record_placement(image, program, owner, id);
        }
        // A runtime-generated, unfrozen record can only be placed by its own
        // current execution authority. A matching nominal type is insufficient.
        let ty = self
            .record_source(image, program, owner, id)
            .ok_or_else(|| Fault::new("Type_Info record has no selected source"))?;
        let authentic =
            Self::execution_type_info(image, program, ty).is_some_and(|(store, actual)| {
                actual == id
                    && store.metadata_owner() == Some(owner)
                    && store
                        .semantic_receipt(id, image.target)
                        .is_some_and(|r| r.root_type() == ty)
            });
        if !authentic {
            return Err(Fault::new(
                "Type_Info constant lost its issuing execution record",
            ));
        }
        self.type_info_placement(image, program, ty)
    }

    /// The type `owner`'s record `id` describes.
    pub(super) fn record_source(
        &self,
        image: &Image<'_>,
        program: &dyn Program,
        owner: jai_semantic_model::MetadataOwnerId,
        id: jai_semantic_model::TypeInfoId,
    ) -> Option<TypeId> {
        if crate::is_type_info_image_id(id) {
            return program
                .type_info_source(owner, id)
                .filter(|source| {
                    source.ty.owner() == image.owner && source.target.same_semantics(image.target)
                })
                .map(|source| source.ty.type_id());
        }
        image
            .type_infos
            .filter(|infos| {
                infos
                    .metadata_owner()
                    .is_none_or(|executing| executing == owner)
            })
            .and_then(|infos| infos.get(id))
            .filter(|info| {
                info.source.ty.owner() == image.owner && info.source.target == *image.target
            })
            .map(|info| info.source.ty.type_id())
            .or_else(|| {
                program
                    .type_info_source(owner, id)
                    .filter(|source| {
                        source.ty.owner() == image.owner
                            && source.target.same_semantics(image.target)
                    })
                    .map(|source| source.ty.type_id())
            })
    }

    /// Named fields of `ty`'s layout, including overlay aliases.
    pub(super) fn named_fields(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
    ) -> Result<Vec<(String, usize, Option<TypeId>)>, Fault> {
        let mut layouts = self.layouts(image);
        let id = layouts
            .layout_of(image.types, image.aggregates, ty, image.target)
            .map_err(Fault::layout)?;
        let layout = layouts
            .get(id)
            .ok_or_else(|| Fault::new("layout disappeared"))?;
        Ok(layout
            .fields
            .iter()
            .map(|field| {
                let source = match layouts.identity(field.layout) {
                    Some(LayoutIdentity::Semantic(ty)) => Some(*ty),
                    _ => None,
                };
                (field.name.clone(), field.offset as usize, source)
            })
            .collect())
    }

    pub(super) fn descriptor_fields(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
    ) -> Result<(usize, usize), Fault> {
        if matches!(
            super::decode::resolved(image, ty),
            Some(
                Type::Primitive(PrimitiveType::String)
                    | Type::ArrayView { .. }
                    | Type::ResizableArray { .. }
            )
        ) {
            return Ok(builtin_descriptor_fields(image));
        }
        let mut layouts = self.layouts(image);
        let id = layouts
            .layout_of(image.types, image.aggregates, ty, image.target)
            .map_err(Fault::layout)?;
        let fields = &layouts.get(id).expect("computed layout").fields;
        let offset = |name: &str| {
            fields
                .iter()
                .find(|field| field.name == name)
                .map(|field| field.offset as usize)
                .ok_or_else(|| {
                    let spelled =
                        jai_semantic_model::type_to_string(image.types, image.aggregates, ty)
                            .unwrap_or_else(|| format!("#{}", ty.0));
                    Fault::new(format!(
                        "`{spelled}` is not an array: it has no `{name}` field"
                    ))
                })
        };
        Ok((offset("data")?, offset("count")?))
    }
}

/// Whether `ty` is `Type_Info` or one of its kinds (`Type_Info_Struct`, ...).
pub(super) fn is_type_info(image: &Image<'_>, ty: TypeId) -> bool {
    match super::decode::resolved(image, ty) {
        Some(Type::Aggregate { definition, .. }) => {
            image.aggregates.get(*definition).is_some_and(|definition| {
                definition
                    .key
                    .qualified_name
                    .rsplit(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .next()
                    .is_some_and(|name| name.starts_with("Type_Info"))
            })
        },
        _ => false,
    }
}

fn type_info_authority_constant(
    authority: &super::memory::TypeValueAuthority,
    infos: &dyn jai_semantic_model::TypeInfoRead,
    target: &jai_semantic_model::TargetSpec,
) -> Option<ConstantValue> {
    if authority.target() != target {
        return None;
    }
    let owner = infos.metadata_owner()?;
    let id = match authority {
        super::memory::TypeValueAuthority::Reflected { reflection, .. } => {
            return type_info_authority_constant(reflection, infos, target);
        },
        super::memory::TypeValueAuthority::Static { record, .. } if record.belongs_to(infos) => {
            record.id()
        },
        super::memory::TypeValueAuthority::Owned(value) => {
            let id = infos.record_of(value.described_type(), target)?;
            let receipt = infos.semantic_receipt(id, target)?;
            if !receipt.compatible_facts(value.receipt()) {
                return None;
            }
            id
        },
        _ => return None,
    };
    Some(ConstantValue::TypeInfo { owner, id })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_type_info_requires_the_original_semantic_receipt() {
        let target = jai_semantic_model::TargetSpec::linux_x86_64();
        let owner = jai_semantic_model::SemanticStoreOwner::new();
        let mut stores = owner.snapshot().builder();
        let ty = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let mut infos = jai_semantic_model::TypeInfoStore::new();
        let metadata_owner = jai_semantic_model::MetadataOwnerId(90210);
        infos.set_metadata_owner(metadata_owner);
        let id = infos
            .type_info(&mut stores.construction(), ty, &target)
            .unwrap();
        let owned = crate::OwnedTypeValue::publish(stores.finish(), &infos, id, &target).unwrap();
        let authority = super::super::memory::TypeValueAuthority::Owned(Box::new(owned));
        assert_eq!(
            type_info_authority_constant(&authority, &infos, &target),
            Some(ConstantValue::TypeInfo {
                owner: metadata_owner,
                id
            })
        );

        let other = jai_semantic_model::SemanticStoreOwner::new();
        let mut other_stores = other.snapshot().builder();
        let other_ty = other_stores
            .types
            .intern(Type::Primitive(PrimitiveType::S32));
        let mut other_infos = jai_semantic_model::TypeInfoStore::new();
        other_infos.set_metadata_owner(metadata_owner);
        other_infos
            .type_info(&mut other_stores.construction(), other_ty, &target)
            .unwrap();
        assert_eq!(
            type_info_authority_constant(&authority, &other_infos, &target),
            None
        );
    }
}

#[cfg(test)]
mod descriptor_extent_tests {
    use super::*;

    #[test]
    fn negative_and_missing_counts_are_not_storage_extents() {
        let value = Representation::<()>::initialized(&(-1i64).to_le_bytes()).unwrap();
        assert!(matches!(
            descriptor_extent(&value, 0),
            Err(DescriptorExtentError::Negative)
        ));
        assert!(matches!(
            descriptor_extent(&value, 1),
            Err(DescriptorExtentError::Representation(
                jai_memory::RepresentationError::Range
            ))
        ));
        let zero = Representation::<()>::initialized(&[0; 8]).unwrap();
        assert_eq!(descriptor_extent(&zero, 0).unwrap(), 0);
    }
}
