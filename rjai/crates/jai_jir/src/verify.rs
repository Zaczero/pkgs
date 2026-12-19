//! Structural verification of one function.

use super::*;
use crate::dense_ids::IdMarks;
use crate::dominance::DominanceScratch;

mod control_flow;
use control_flow::{verify_dominance, verify_terminators};
mod debug;
use debug::verify_debug_graph;
mod instruction;
use instruction::verify_instruction;
mod temporaries;
mod type_shapes;
use type_shapes::verify_function_type_shapes;
mod typed_instructions;
use typed_instructions::verify_typed_instruction_types;

impl Function {
    pub fn verify(&self) -> Result<(), Vec<VerifyError>> {
        verify_function(self, &mut ValidateScratch::default())
    }

    pub fn verify_capabilities(
        &self,
        capabilities: JirCapabilitySet,
    ) -> Result<(), Vec<VerifyError>> {
        let effects = self.derived_effects();
        self.verify_capabilities_with_effects(capabilities, &effects)
    }

    pub fn verify_capabilities_with_effects(
        &self,
        capabilities: JirCapabilitySet,
        effects: &EffectSummary,
    ) -> Result<(), Vec<VerifyError>> {
        let mut errors = Vec::new();
        if !capabilities.has_executor() {
            errors.push(VerifyError::at_function(
                self.signature,
                VerifyErrorKind::CapabilityMissing {
                    location: VerifyLocation::Function,
                    capability: JirCapability::Vm,
                },
            ));
        }
        let stage = if self.flags.runtime {
            JirCapability::Runtime
        } else {
            JirCapability::CompileTime
        };
        if !capabilities.contains(stage) {
            errors.push(VerifyError::at_function(
                self.signature,
                VerifyErrorKind::CapabilityMissing {
                    location: VerifyLocation::Function,
                    capability: stage,
                },
            ));
        }
        if self.flags.runtime
            && self.instructions.iter().any(|instruction| {
                matches!(
                    instruction.kind,
                    InstructionKind::CompileTime(_) | InstructionKind::ContextLocalDefaults { .. }
                )
            })
        {
            errors.push(VerifyError::at_function(
                self.signature,
                VerifyErrorKind::CapabilityMissing {
                    location: VerifyLocation::Function,
                    capability: JirCapability::CompileTime,
                },
            ));
        }
        for instruction in &self.instructions {
            let required = match instruction.kind {
                InstructionKind::CompileTime(_) | InstructionKind::ContextLocalDefaults { .. } => {
                    Some(JirCapability::CompileTime)
                },
                InstructionKind::InlineAsm { .. } => Some(JirCapability::InlineAsm),
                InstructionKind::RawBytes { .. } => Some(JirCapability::RawBytes),
                _ => None,
            };
            if let Some(capability) = required
                && !capabilities.contains(capability)
            {
                errors.push(VerifyError::at_function(
                    self.signature,
                    VerifyErrorKind::CapabilityMissing {
                        location: VerifyLocation::Instruction(instruction.id),
                        capability,
                    },
                ));
            }
        }
        for block in &self.blocks {
            let required = match block.terminator.as_ref() {
                Some(Terminator::HostEffect(crate::HostEffect { request, .. })) => {
                    Some(match request {
                        HostEffectRequest::CallForeignByName { .. } => JirCapability::ForeignCalls,
                        HostEffectRequest::Output { .. } => JirCapability::NativeOutput,
                        HostEffectRequest::CompilerWorkspace { .. } => JirCapability::CompileTime,
                    })
                },
                Some(Terminator::Suspend { .. }) => Some(JirCapability::Suspend),
                _ => None,
            };
            if let Some(capability) = required
                && (!capabilities.contains(capability)
                    || self.flags.runtime
                        && matches!(
                            capability,
                            JirCapability::Suspend | JirCapability::CompileTime
                        ))
            {
                errors.push(VerifyError::at_function(
                    self.signature,
                    VerifyErrorKind::CapabilityMissing {
                        location: VerifyLocation::Block(block.id),
                        capability,
                    },
                ));
            }
        }
        for effect in effects.effects.iter() {
            let required = match effect {
                Effect::ForeignCall => Some(JirCapability::ForeignCalls),
                Effect::CompileTimeMutation => Some(JirCapability::CompileTime),
                Effect::ResourceManagement => None,
                Effect::Suspend => Some(JirCapability::Suspend),
                Effect::Output => Some(JirCapability::NativeOutput),
                Effect::DebugBreak => None,
                Effect::InlineAsm => Some(JirCapability::InlineAsm),
                Effect::RawBytes => Some(JirCapability::RawBytes),
                Effect::ReadMemory
                | Effect::WriteMemory
                | Effect::Allocate
                | Effect::IndirectCall
                | Effect::UnresolvedCall => None,
            };
            if let Some(capability) = required
                && !capabilities.contains(capability)
            {
                errors.push(VerifyError::at_function(
                    self.signature,
                    VerifyErrorKind::CapabilityMissing {
                        location: VerifyLocation::Function,
                        capability,
                    },
                ));
            }
        }
        if self
            .places
            .iter()
            .any(|place| place.address_space == AddressSpace::DataImage)
            && !capabilities.contains(JirCapability::DataImage)
        {
            errors.push(VerifyError::at_function(
                self.signature,
                VerifyErrorKind::CapabilityMissing {
                    location: VerifyLocation::Function,
                    capability: JirCapability::DataImage,
                },
            ));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    pub fn verify_initialization(&self) -> Result<(), Vec<VerifyError>> {
        verify_initialization_impl(self, &[], None)
    }

    pub fn verify_initialization_with_types(
        &self,
        types: &TypeInterner,
        constants: &ConstantInterner,
    ) -> Result<(), Vec<VerifyError>> {
        let mut requirements = vec![None; self.places.len()];
        for place in &self.places {
            let Ok(type_id) = strip_distinct(types, place.ty) else {
                continue;
            };
            if let Some(slot) = requirements.get_mut(place.id.0 as usize) {
                *slot = types
                    .get(type_id)
                    .and_then(InitializationRequirement::for_type);
            }
        }
        verify_initialization_impl(self, &requirements, Some(constants))
    }

    pub fn derived_effects(&self) -> EffectSummary {
        EffectSummary::for_function(self)
    }
}

impl Function {
    // The marker is a store in the straight-line entry prefix. Reject any
    // earlier operation that could itself emit a report. Certification checks
    // the member's layout against the aggregate, including its byte offset.
    fn trace_line_initialized(&self, store: InstId, types: &TypeInterner) -> Option<()> {
        use InstructionKind::*;
        let (slot, _) = self.trace_check_site(store)?;
        let line = self.places.get(slot.0 as usize)?;
        let root = self.places.get(line.storage_root.0 as usize)?;
        if !self.flags.runtime
            || !self.trace_groups.first()?.contains(&store)
            || line.id != slot
            || root.id != line.storage_root
            || root.storage_root != root.id
            || root.root != PlaceRoot::Stack
            || !root.projections.is_empty()
            || line.root != PlaceRoot::Stack
            || !matches!(line.projections.as_slice(), [Projection::Member { field, ty, member: Some(_), byte_size: 4, .. }] if field == "line_number" && *ty == line.ty)
            || !matches!(
                types.get(line.ty),
                Some(Type::Primitive(jai_semantic_model::PrimitiveType::U32))
            )
        {
            return None;
        }
        let mut allocated = false;
        let mut projected = false;
        for &id in &self.blocks.first()?.instructions {
            if id == store {
                return projected.then_some(());
            }
            match self.instructions.get(id.0 as usize)?.kind {
                AllocStack { place } => allocated |= place == root.id,
                ProjectMember { result, base } => {
                    projected |= allocated && result == slot && base == root.id
                },
                ProjectDereference { .. } | Load { .. } | Constant { .. } | Store { .. } => {},
                _ => return None,
            }
        }
        None
    }

    pub fn verify_with_types(
        &self,
        types: &jai_semantic_model::TypeInterner,
    ) -> Result<(), Vec<VerifyError>> {
        self.verify_with_types_in(types, &mut ValidateScratch::default())
    }

    pub(crate) fn verify_with_types_in(
        &self,
        types: &TypeInterner,
        scratch: &mut ValidateScratch,
    ) -> Result<(), Vec<VerifyError>> {
        let mut errors = verify_function(self, scratch).err().unwrap_or_default();
        if let Some(trace) = &self.native_trace
            && self
                .trace_line_initialized(trace.initialization, types)
                .is_none()
        {
            errors.push(VerifyError::at_function(self.signature, VerifyErrorKind::ExecutableGraph {
                message: "native trace requires a dominating entry store to a u32 stack line_number member".into(),
            }));
        }
        if self.flags.runtime {
            verify_function_type_shapes(self, types, scratch, &mut errors);
        }
        for instruction in &self.instructions {
            verify_typed_instruction_types(self, instruction, types, &mut errors);
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

type InstructionLocations = Vec<Option<(BlockId, usize)>>;

/// Reuse bounded IR-indexed tables across bodies. No rows borrow the body.
#[derive(Default)]
pub(crate) struct ValidateScratch {
    instruction_blocks: InstructionLocations,
    debug_scope_indices: Vec<usize>,
    values: IdMarks,
    places: IdMarks,
    successor_offsets: Vec<usize>,
    successors: Vec<usize>,
    dominators: Dominators,
    dominance_scratch: DominanceScratch,
}

fn verify_function(
    function: &Function,
    scratch: &mut ValidateScratch,
) -> Result<(), Vec<VerifyError>> {
    let mut errors = Vec::new();
    verify_debug_graph(function, &mut scratch.debug_scope_indices, &mut errors);
    if !function.signatures.contains_key(&function.signature) {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::FunctionMissingSignature,
        ));
    }
    if function.blocks.is_empty() {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::FunctionMissingEntryBlock,
        ));
        return Err(errors);
    }
    // Parameters and results claim disjoint slots. If every list entry checks
    // out, their total length counts distinct, correctly owned values.
    let mut listed = 0;
    scratch.values.reset(function.values.len());
    for (index, block) in function.blocks.iter().enumerate() {
        if block.id.0 as usize != index {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::BlockUnstableId {
                    block: block.id,
                    expected: index as u32,
                    actual: block.id.0,
                },
            ));
        }
        if block.terminator.is_none() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::BlockMissingTerminator { block: block.id },
            ));
        }
        listed += block.parameters.len();
        for parameter in &block.parameters {
            let slot = parameter.value.0 as usize;
            // A wrong owner cannot claim the value. Within its real owner,
            // even a mistyped occurrence counts when detecting duplicates.
            match function.values.get(slot) {
                Some(Value {
                    definition:
                        ValueDefinition::BlockParameter {
                            block: defining,
                            class,
                        },
                    ty,
                    ..
                }) if *defining == block.id
                    && scratch.values.insert(slot)
                    && *ty == parameter.ty
                    && *class == parameter.class => {},
                Some(_) => errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::BlockParameterDefinitionMismatch {
                        block: block.id,
                        value: parameter.value,
                    },
                )),
                None => errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::BlockMissingParameter {
                        block: block.id,
                        value: parameter.value,
                    },
                )),
            }
        }
    }
    let mut stable_value_ids = true;
    for (index, value) in function.values.iter().enumerate() {
        if value.id.0 as usize != index {
            stable_value_ids = false;
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::ValueUnstableId {
                    value: value.id,
                    expected: index as u32,
                    actual: value.id.0,
                },
            ));
        }
        match value.definition {
            ValueDefinition::BlockParameter { block, .. }
                if block.0 as usize >= function.blocks.len() =>
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::ValueUnknownParameterBlock {
                        value: value.id,
                        block,
                    },
                ))
            },
            ValueDefinition::Instruction { instruction, .. }
                if instruction.0 as usize >= function.instructions.len() =>
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::ValueUnknownDefiningInstruction {
                        value: value.id,
                        instruction,
                    },
                ))
            },
            _ => {},
        }
    }
    for place in &function.places {
        if place.id.0 as usize >= function.places.len() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::PlaceInvalidId { place: place.id },
            ));
        }
        if place.storage_root.0 as usize >= function.places.len() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::PlaceInvalidStorageRoot {
                    place: place.id,
                    root: place.storage_root,
                },
            ));
        }
        if place.alignment == 0 || !place.alignment.is_power_of_two() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::PlaceInvalidAlignment {
                    place: place.id,
                    alignment: place.alignment,
                },
            ));
        }
        if place.declared_alignment == 0 || !place.declared_alignment.is_power_of_two() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::PlaceInvalidAlignment {
                    place: place.id,
                    alignment: place.declared_alignment,
                },
            ));
        }
        let expected = match place.root {
            PlaceRoot::Stack => AddressSpace::Stack,
            PlaceRoot::Global { .. } => AddressSpace::Global,
            PlaceRoot::External { .. } | PlaceRoot::WasmImageDirectory => AddressSpace::External,
            PlaceRoot::DataImage { .. } => AddressSpace::DataImage,
            PlaceRoot::Pointer { .. } => AddressSpace::Generic,
        };
        if place.address_space != expected {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::PlaceAddressSpaceMismatch {
                    place: place.id,
                    expected,
                    actual: place.address_space,
                },
            ));
        }
        if let PlaceRoot::Pointer { value } = place.root {
            check_value(function, value, &mut errors, "pointer place root");
        }
        for projection in &place.projections {
            if let Projection::Index { index, .. } = projection {
                check_value(function, *index, &mut errors, "place index");
            }
        }
    }
    if !function.debug_variables.is_empty() {
        let entry = &function.blocks[0];
        // With stable block IDs the definition and claim together identify
        // entry parameters. If a block impersonates the entry, consult only
        // the actual entry list without disturbing the ownership marks.
        let entry_parameters = if errors
            .iter()
            .any(|error| matches!(error.kind, VerifyErrorKind::BlockUnstableId { .. }))
        {
            let marks = &mut scratch.places;
            marks.reset(function.values.len());
            for parameter in &entry.parameters {
                let slot = parameter.value.0 as usize;
                if slot < function.values.len() {
                    marks.insert(slot);
                }
            }
            &*marks
        } else {
            &scratch.values
        };
        for variable in &function.debug_variables {
            let DebugVariableBinding::Storage {
                kind: DebugVariableKind::Parameter { incoming_value, .. },
                ..
            } = variable.binding
            else {
                continue;
            };
            let Some(value) = function.values.get(incoming_value.0 as usize) else {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::MissingValue {
                        value: incoming_value,
                        context: "debug parameter incoming value",
                    },
                ));
                continue;
            };
            let is_entry_parameter = entry_parameters.contains(incoming_value.0 as usize)
                && matches!(
                    value.definition,
                    ValueDefinition::BlockParameter { block, .. } if block == entry.id
                );
            if !is_entry_parameter {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::DebugParameterIncomingValueNotEntryParameter {
                        value: incoming_value,
                    },
                ));
            }
            if value.ty != variable.ty {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Function,
                        label: "debug parameter incoming value",
                        expected: Some(variable.ty),
                        actual: Some(value.ty),
                    },
                ));
            }
        }
    }
    let instruction_blocks = &mut scratch.instruction_blocks;
    instruction_blocks.clear();
    instruction_blocks.resize(function.instructions.len(), None);
    for block in &function.blocks {
        for (position, instruction) in block.instructions.iter().enumerate() {
            if instruction.0 as usize >= function.instructions.len() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InstructionMissingFromBlock {
                        block: block.id,
                        instruction: *instruction,
                    },
                ));
            } else if instruction_blocks[instruction.0 as usize]
                .replace((block.id, position))
                .is_some()
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InstructionDuplicateBlock {
                        instruction: *instruction,
                    },
                ));
            }
        }
    }
    let mut has_temporaries = false;
    for (index, instruction) in function.instructions.iter().enumerate() {
        has_temporaries |= matches!(
            instruction.kind,
            InstructionKind::AcquireTemporary { .. }
                | InstructionKind::ReleaseTemporary { .. }
                | InstructionKind::RetainTemporary { .. }
        );
        if instruction.id.0 as usize != index {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::InstructionUnstableId {
                    instruction: instruction.id,
                    expected: index as u32,
                    actual: instruction.id.0,
                },
            ));
        }
        verify_instruction(function, instruction, &mut errors);
    }
    for instruction in function.call_dispatches.keys() {
        match function
            .instructions
            .get(instruction.0 as usize)
            .map(|instruction| &instruction.kind)
        {
            Some(InstructionKind::Call {
                callee: Callee::Direct { .. },
                ..
            }) => {},
            Some(_) => errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DispatchNonDirect {
                    instruction: *instruction,
                },
            )),
            None => errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DispatchMissingInstruction {
                    instruction: *instruction,
                },
            )),
        }
    }
    for instruction in function.call_origins.keys() {
        match function
            .instructions
            .get(instruction.0 as usize)
            .map(|instruction| &instruction.kind)
        {
            Some(InstructionKind::Call { .. }) => {},
            Some(_) => errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::CallOriginNonCall {
                    instruction: *instruction,
                },
            )),
            None => errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::CallOriginMissingInstruction {
                    instruction: *instruction,
                },
            )),
        }
    }
    for instruction in &function.instructions {
        if !instruction_blocks
            .get(instruction.id.0 as usize)
            .is_some_and(Option::is_some)
        {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::InstructionUnowned {
                    instruction: instruction.id,
                },
            ));
        }
        listed += instruction.results.len();
        for result in &instruction.results {
            match function
                .values
                .get(result.0 as usize)
                .map(|value| value.definition)
            {
                Some(ValueDefinition::Instruction {
                    instruction: defining,
                    ..
                }) if defining == instruction.id && scratch.values.insert(result.0 as usize) => {},
                Some(_) => errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InstructionResultDefinitionMismatch {
                        instruction: instruction.id,
                        result: *result,
                    },
                )),
                None => {},
            }
        }
    }
    // A malformed list already has a more specific diagnostic. Scan for
    // unlisted rows only when the ownership checks passed but coverage failed.
    if errors.is_empty() && listed != function.values.len() {
        for value in &function.values {
            if scratch.values.contains(value.id.0 as usize) {
                continue;
            }
            let kind = match value.definition {
                ValueDefinition::BlockParameter { block, .. } => {
                    VerifyErrorKind::BlockParameterDefinitionMismatch {
                        block,
                        value: value.id,
                    }
                },
                ValueDefinition::Instruction { instruction, .. } => {
                    VerifyErrorKind::InstructionResultDefinitionMismatch {
                        instruction,
                        result: value.id,
                    }
                },
            };
            errors.push(VerifyError::at_function(function.signature, kind));
        }
    }
    verify_terminators(function, scratch, &mut errors);
    verify_dominance(function, scratch, stable_value_ids, &mut errors);
    if function.flags.runtime {
        if function.instructions.iter().any(|instruction| {
            matches!(
                instruction.kind,
                InstructionKind::CompileTime(_) | InstructionKind::ContextLocalDefaults { .. }
            )
        }) {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::RuntimeCompileTimeOperation,
            ));
        }
        if function
            .values
            .iter()
            .any(|value| value.class() == ValueClass::CompileTimeOnly)
        {
            used_values(function, &mut scratch.values);
            for value in &function.values {
                if value.class() == ValueClass::CompileTimeOnly
                    && scratch.values.contains(value.id.0 as usize)
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CompileTimeValueEscape { value: value.id },
                    ));
                }
            }
        }
        if function.blocks.iter().any(|block| {
            matches!(
                block.terminator,
                Some(
                    Terminator::Suspend { .. }
                        | Terminator::HostEffect(crate::HostEffect {
                            request: HostEffectRequest::CallForeignByName { .. },
                            ..
                        })
                )
            )
        }) {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::RuntimeForbiddenTerminator,
            ));
        }
    }
    for block in &function.blocks {
        if let Some(Terminator::HostEffect(crate::HostEffect {
            request,
            result,
            additional_results,
            resume,
            ..
        })) = &block.terminator
        {
            let foreign_result_required = match request {
                HostEffectRequest::CallForeignByName { binding } => {
                    matches!(
                        binding.shape(),
                        jai_semantic_model::ForeignUseShape::Call(shape)
                            if shape.result_type().is_some()
                    )
                },
                _ => false,
            };
            let result_required = (function.flags.runtime
                && matches!(request, HostEffectRequest::Output { .. }))
                || foreign_result_required;
            if result_required && result.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Effect {
                        block: block.id,
                        reason: VerifyEffectReason::MissingResult,
                        expected: None,
                        actual: None,
                        value: None,
                    },
                ));
            }
            if !additional_results.is_empty() && result.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Effect {
                        block: block.id,
                        reason: VerifyEffectReason::AdditionalWithoutPrimary,
                        expected: None,
                        actual: None,
                        value: None,
                    },
                ));
            }
            let mut results = result
                .iter()
                .copied()
                .chain(additional_results.iter().copied())
                .collect::<Vec<_>>();
            if !results.is_empty() {
                let parameters = function
                    .blocks
                    .get(resume.0 as usize)
                    .map(|block| block.parameters.as_slice())
                    .unwrap_or(&[]);
                if parameters.len() < results.len() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::Effect {
                            block: block.id,
                            reason: VerifyEffectReason::ResultCount,
                            expected: Some(parameters.len()),
                            actual: Some(results.len()),
                            value: None,
                        },
                    ));
                } else {
                    for (result, parameter) in results.drain(..).zip(
                        parameters
                            .iter()
                            .rev()
                            .take(result.iter().chain(additional_results.iter()).count())
                            .rev(),
                    ) {
                        if result != parameter.value {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::Effect {
                                    block: block.id,
                                    reason: VerifyEffectReason::ResultMismatch,
                                    expected: None,
                                    actual: None,
                                    value: Some(result),
                                },
                            ));
                        }
                        check_value(function, result, &mut errors, "host effect result");
                    }
                }
            }
        }
    }
    for block in &function.blocks {
        if matches!(block.terminator, Some(Terminator::Trap { .. }))
            && block.terminator_metadata().source.is_none()
        {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::TrapMissingSource { block: block.id },
            ));
        }
    }
    for instruction in &function.instructions {
        if matches!(instruction.kind, InstructionKind::DebugBreak)
            && function
                .instruction_metadata(instruction.id)
                .source
                .is_none()
        {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DebugBreakMissingSource {
                    instruction: instruction.id,
                },
            ));
        }
    }
    if errors.is_empty()
        && has_temporaries
        && let Err((value, reason)) = temporaries::verify(function)
    {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::ValueDominance { value, reason },
        ));
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn topology_malformed(errors: &[VerifyError]) -> bool {
    errors.iter().any(|error| {
        matches!(
            error.kind,
            VerifyErrorKind::BlockUnstableId { .. }
                | VerifyErrorKind::InstructionMissingFromBlock { .. }
                | VerifyErrorKind::UnknownSuccessor { .. }
        )
    })
}

fn check_value(
    function: &Function,
    value: ValueId,
    errors: &mut Vec<VerifyError>,
    context: &'static str,
) {
    if function.values.get(value.0 as usize).is_none() {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::MissingValue { value, context },
        ));
    }
}
fn check_place(
    function: &Function,
    place: PlaceId,
    errors: &mut Vec<VerifyError>,
    context: &'static str,
) {
    if function.places.get(place.0 as usize).is_none() {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::MissingPlace { place, context },
        ));
    }
}

/// Every value an instruction or terminator of `function` reads.
fn used_values(function: &Function, marks: &mut IdMarks) {
    marks.reset(function.values.len());
    let mut mark = |value: ValueId| {
        marks.insert(value.0 as usize);
    };
    for instruction in &function.instructions {
        instruction_operands(&instruction.kind, &mut mark);
    }
    for terminator in function
        .blocks
        .iter()
        .filter_map(|block| block.terminator.as_ref())
    {
        terminator_operands(terminator, &mut mark);
    }
}
