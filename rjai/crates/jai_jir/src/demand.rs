//! Types and constants a function demands from the semantic stores.

use super::*;

#[derive(thiserror::Error, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DemandError {
    #[error("aggregate {} has unpublished body members", .0.0)]
    PendingAggregateMembers(AggregateId),
}

pub fn function_mentioned_types(
    function: &Function,
    constants: &ConstantInterner,
) -> BTreeSet<TypeId> {
    function_mentioned_types_with(function, |id| constants.get(id).cloned())
}

/// Procedure constants in executable storage, including children of aggregates.
/// A discovery label is not a linker binding.
pub fn native_callable_constants<'a>(
    bodies: impl IntoIterator<Item = &'a Function>,
    constants: &'a ConstantInterner,
) -> impl Iterator<
    Item = (
        &'a str,
        &'a jai_semantic_model::ExecutableCallableIdentity,
        Option<TypeId>,
    ),
> {
    let mut pending: Vec<_> = bodies
        .into_iter()
        .flat_map(function_physical_constants)
        .collect();
    let mut visited = jai_base::HashSet::default();
    std::iter::from_fn(move || {
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let Some(value) = constants.get(id) else {
                continue;
            };
            let (discovery, callable, signature_type) = match value {
                ConstantValue::Procedure {
                    symbol,
                    callable,
                    ty,
                } => (symbol, callable, Some(*ty)),
                ConstantValue::ProcedureAddress {
                    symbol,
                    callable,
                    callable_signature,
                    ..
                } => (symbol, callable, *callable_signature),
                _ => {
                    pending.extend(value.child_constants());
                    continue;
                },
            };
            return Some((discovery.as_str(), callable, signature_type));
        }
        None
    })
}

impl InstructionKind {
    pub(crate) fn physical_constant(&self) -> Option<ConstId> {
        match *self {
            Self::Constant { constant }
            | Self::CompileTime(CompileTimeOp::CompilerGetTypeTable {
                current: constant, ..
            }) => Some(constant),
            Self::Cast { kind, .. } => kind.any_descriptor(),
            _ => None,
        }
    }
}

/// Constants whose payloads the function can place in executable storage.
/// Debug bindings and specialization identity are not physical roots.
pub fn function_physical_constants(function: &Function) -> impl Iterator<Item = ConstId> + '_ {
    function
        .instructions
        .iter()
        .filter_map(|instruction| instruction.kind.physical_constant())
}

pub fn function_mentioned_constants(function: &Function) -> BTreeSet<ConstId> {
    let mut constants = function.constants.clone();
    constants.extend(function.debug_variables.iter().filter_map(
        |variable| match variable.binding {
            DebugVariableBinding::Constant { constant } => Some(constant),
            DebugVariableBinding::Storage { .. } => None,
        },
    ));
    constants
}

pub fn function_mentioned_types_with(
    function: &Function,
    mut lookup: impl FnMut(ConstId) -> Option<ConstantValue>,
) -> BTreeSet<TypeId> {
    mentioned_types_with(function_direct_types(function), function, &mut lookup)
}

fn mentioned_types_with(
    mut mentioned: BTreeSet<TypeId>,
    function: &Function,
    mut lookup: impl FnMut(ConstId) -> Option<ConstantValue>,
) -> BTreeSet<TypeId> {
    let mut visiting = BTreeSet::new();
    for constant in function_mentioned_constants(function) {
        collect_constant_mentioned_types(constant, &mut lookup, &mut visiting, &mut mentioned);
    }
    mentioned
}

pub(crate) fn function_direct_types(function: &Function) -> BTreeSet<TypeId> {
    function_types(function, None, &mut BTreeSet::new())
}

/// Value and layout roots selected from the same emitted function.
pub struct EmittedBodyDemand {
    pub types: BTreeSet<TypeId>,
    pub constants: BTreeSet<ConstId>,
    pub inline: BTreeSet<TypeId>,
    pub descriptive: BTreeSet<TypeId>,
}

/// Classify layout roots and close the emitted constant references once.
pub fn emitted_body_demand(
    function: &Function,
    types: impl Fn(TypeId) -> Option<std::sync::Arc<Type>>,
    mut values: impl FnMut(ConstId) -> Option<ConstantValue>,
) -> Result<EmittedBodyDemand, jai_semantic_model::SemanticInputError> {
    let (inline, descriptive) = emitted_body_layout_roots(function, types)?;
    let constants = function_mentioned_constants(function);
    let mut types = inline.clone();
    types.extend(descriptive.iter().copied());
    let mut visiting = BTreeSet::new();
    for &constant in &constants {
        collect_constant_mentioned_types(constant, &mut values, &mut visiting, &mut types);
    }
    Ok(EmittedBodyDemand {
        types,
        constants,
        inline,
        descriptive,
    })
}

/// Classify emitted layout roots before projecting the checked image.
pub(crate) fn emitted_body_layout_roots(
    function: &Function,
    lookup: impl Fn(TypeId) -> Option<std::sync::Arc<Type>>,
) -> Result<(BTreeSet<TypeId>, BTreeSet<TypeId>), jai_semantic_model::SemanticInputError> {
    let mut inline = function_direct_types(function);
    let mut full = BTreeSet::new();
    // A supplied Context pointer retains ABI identity. The caller owns its
    // frame; a body exports frame layout only for an allocation or access in
    // this function (dereferenced places are already direct type roots).
    for instruction in &function.instructions {
        inline.extend(instruction_layout_demand(function, instruction, &lookup)?.concrete_type());
        if let InstructionKind::FunctionRef {
            foreign_library: Some(library),
            ..
        } = &instruction.kind
        {
            library.binding.for_each_type_id(|ty| {
                full.insert(ty);
            });
        }
    }
    for block in &function.blocks {
        inline.extend(block.parameters.iter().map(|parameter| parameter.ty));
        if let Some(Terminator::HostEffect(crate::HostEffect {
            request: jai_comptime_protocol::HostEffectRequest::CallForeignByName { binding },
            ..
        })) = &block.terminator
        {
            binding.for_each_type_id(|ty| {
                full.insert(ty);
            });
        }
    }
    full.extend(function.debug_variables.iter().map(|variable| variable.ty));
    full.extend(function.debug_globals.iter().map(|global| global.ty));
    Ok((inline, full))
}

/// Layout authority consumed by an instruction independently of value storage.
pub(crate) enum InstructionLayout {
    None,
    Concrete(TypeId),
    /// A node address whose representation carries no aggregate identity.
    CanonicalCode(TypeId),
}

impl InstructionLayout {
    /// A concrete type can be rooted in an individual emitted body projection.
    /// The receiving image selects the Compiler family for a primitive node.
    pub(crate) fn concrete_type(self) -> Option<TypeId> {
        match self {
            Self::Concrete(ty) => Some(ty),
            Self::None | Self::CanonicalCode(_) => None,
        }
    }
}

/// A pointer representation alone needs no pointee layout; these operations do.
pub(crate) fn instruction_layout_demand<R: std::ops::Deref<Target = Type>>(
    function: &Function,
    instruction: &Instruction,
    lookup: impl Fn(TypeId) -> Option<R>,
) -> Result<InstructionLayout, jai_semantic_model::SemanticInputError> {
    use jai_semantic_model::{PrimitiveType, SemanticInputError};
    let code_query = matches!(&instruction.kind, InstructionKind::CompileTime(_));
    let mut ty = match &instruction.kind {
        InstructionKind::PointerOffset { pointer, .. } => {
            function
                .values
                .get(pointer.0 as usize)
                .ok_or(SemanticInputError::DifferentImage)?
                .ty
        },
        InstructionKind::AcquireScoped { .. } | InstructionKind::AcquireTemporary { .. } => {
            instruction
                .results
                .first()
                .and_then(|id| function.values.get(id.0 as usize))
                .ok_or(SemanticInputError::DifferentImage)?
                .ty
        },
        InstructionKind::ContextCreate { ty } => *ty,
        InstructionKind::CompileTime(operation) => {
            // These operations access physical node records even if the Jai
            // body only passes their addresses. Code values are handles.
            let node = match operation {
                CompileTimeOp::CompilerGetNodes { .. } => instruction.results.first().copied(),
                CompileTimeOp::CompilerGetCode { root, .. } => Some(*root),
                CompileTimeOp::CompilerModifyProcedure { body, .. } => Some(*body),
                CompileTimeOp::CompilerCodeToString { code } => Some(*code),
                CompileTimeOp::CompilerCodeNodeCast { node, .. }
                | CompileTimeOp::CompilerCodeNodeLocation { node }
                | CompileTimeOp::CompilerCodeDeclarationNotes { node } => Some(*node),
                _ => None,
            };
            let Some(node) = node else {
                return Ok(InstructionLayout::None);
            };
            function
                .values
                .get(node.0 as usize)
                .ok_or(SemanticInputError::DifferentImage)?
                .ty
        },
        _ => return Ok(InstructionLayout::None),
    };
    let mut visited = BTreeSet::new();
    let mut pointee_root = None;
    while visited.insert(ty) {
        match &*lookup(ty).ok_or(SemanticInputError::MissingType(ty))? {
            Type::Distinct { underlying, .. } => ty = *underlying,
            shape if !code_query && let Some((pointee, _)) = shape.pointer_parts() => {
                return Ok(InstructionLayout::Concrete(pointee));
            },
            Type::Pointer { pointee, .. } if pointee_root.is_none() => {
                pointee_root = Some(*pointee);
                ty = *pointee;
            },
            Type::Primitive(PrimitiveType::CodeNode) if code_query => {
                return Ok(InstructionLayout::CanonicalCode(ty));
            },
            _ if code_query => {
                return Ok(
                    pointee_root.map_or(InstructionLayout::None, InstructionLayout::Concrete)
                );
            },
            _ => return Err(SemanticInputError::DifferentImage),
        }
    }
    Err(SemanticInputError::DifferentImage)
}

/// The incoming hidden Context has already been initialized by its caller.
/// Its entry parameter and signature role do not consume source defaults.
pub(crate) fn full_metadata_types(
    function: &Function,
    constants: &ConstantInterner,
) -> (BTreeSet<TypeId>, BTreeSet<TypeId>, Option<TypeId>) {
    let context = function
        .signatures
        .get(&function.signature)
        .and_then(|signature| {
            (!function.flags.runtime
                && signature.has_context()
                && signature.calling_convention == ExecutableCallingConvention::Jai)
                .then_some(signature.context_type)
                .flatten()
        });
    let mut borrowed = BTreeSet::new();
    let direct = function_types(function, context, &mut borrowed);
    (
        mentioned_types_with(direct, function, |id| {
            // A compile-time Type constant owns a nominal reference, not an
            // object of the denoted type. The frozen image verifies that
            // nominal closure and reflection demand separately. Actual SSA,
            // signature and place types remain full metadata roots.
            constants
                .get(id)
                .filter(|value| function.flags.runtime || !matches!(value, ConstantValue::Type(_)))
                .cloned()
        }),
        borrowed,
        context,
    )
}

fn supplied_context_storage(
    function: &Function,
    place: &Place,
    context: ValueId,
) -> Option<TypeId> {
    let PlaceRoot::Pointer { value } = place.root else {
        return None;
    };
    let [Projection::Dereference { ty }, ..] = place.projections.as_slice() else {
        return None;
    };
    if value == context {
        return Some(*ty);
    }
    let ValueDefinition::Instruction { instruction, .. } =
        function.values.get(value.0 as usize)?.definition
    else {
        return None;
    };
    let cast = function.instructions.get(instruction.0 as usize)?;
    (matches!(cast.kind, InstructionKind::Cast { value, kind: CastKind::Pointer, .. } if value == context)
        && cast.results.as_slice() == [value])
        .then_some(*ty)
}

fn function_types(
    function: &Function,
    existing_context: Option<TypeId>,
    borrowed: &mut BTreeSet<TypeId>,
) -> BTreeSet<TypeId> {
    let mut mentioned = BTreeSet::new();
    let context_parameter = existing_context.and_then(|ty| {
        let parameter = function.blocks.first()?.parameters.first()?;
        (parameter.ty == ty).then_some(parameter.value)
    });
    let collect = |mentioned: &mut BTreeSet<TypeId>, signature: &ExecutableSignature| {
        mentioned.extend(
            signature
                .parameters
                .iter()
                .chain(&signature.returns)
                .copied(),
        );
        mentioned.extend(
            signature
                .context_type
                .filter(|ty| Some(*ty) != existing_context),
        );
    };
    for signature in function.signatures.values() {
        collect(&mut mentioned, signature);
    }
    for value in &function.values {
        if Some(value.id) != context_parameter {
            mentioned.insert(value.ty);
        }
    }
    for place in &function.places {
        // Lowering may cast the supplied Context pointer to its embedded
        // base before dereferencing it. Only that storage root is borrowed;
        // member, array, SSA and independent uses keep their ordinary demand.
        let borrowed_root = context_parameter
            .and_then(|context| supplied_context_storage(function, place, context));
        if borrowed_root == Some(place.ty) {
            borrowed.insert(place.ty);
        } else {
            mentioned.insert(place.ty);
        }
        for (index, projection) in place.projections.iter().enumerate() {
            if index == 0
                && matches!(projection, Projection::Dereference { ty } if borrowed_root == Some(*ty))
            {
                continue;
            }
            match projection {
                Projection::Member { ty, .. }
                | Projection::Tag { ty, .. }
                | Projection::Index { ty, .. }
                | Projection::Dereference { ty } => {
                    mentioned.insert(*ty);
                },
            }
        }
    }
    mentioned.extend(function.debug_variables.iter().map(|variable| variable.ty));
    mentioned.extend(function.debug_globals.iter().map(|global| global.ty));
    for instruction in &function.instructions {
        match &instruction.kind {
            InstructionKind::Cast { to, .. }
            | InstructionKind::AddressOf { to, .. }
            | InstructionKind::ArrayViewFromPlace { to, .. }
            | InstructionKind::ArrayViewFromArray { to, .. }
            | InstructionKind::ArrayViewFromData { to, .. } => {
                mentioned.insert(*to);
            },
            InstructionKind::ContextCreate { ty } => {
                mentioned.insert(*ty);
            },
            InstructionKind::Call {
                callee: Callee::Direct { signature, .. } | Callee::Indirect { signature, .. },
                ..
            } => {
                if let Some(signature) = function.signatures.get(signature) {
                    collect(&mut mentioned, signature);
                }
            },
            InstructionKind::FunctionRef {
                signature,
                foreign_library,
                ..
            } => {
                if let Some(signature) = function.signatures.get(signature) {
                    collect(&mut mentioned, signature);
                }
                if let Some(library) = foreign_library {
                    library.binding.for_each_type_id(|ty| {
                        mentioned.insert(ty);
                    });
                }
            },
            InstructionKind::PointerOffset { pointer, .. } => {
                mentioned.extend(
                    function
                        .values
                        .get(pointer.0 as usize)
                        .map(|value| value.ty),
                );
            },
            InstructionKind::Constant { .. }
            | InstructionKind::Binary { .. }
            | InstructionKind::PointerMask { .. }
            | InstructionKind::AcquireScoped { .. }
            | InstructionKind::PromoteScope { .. }
            | InstructionKind::ReleaseScope { .. }
            | InstructionKind::AcquireTemporary { .. }
            | InstructionKind::ReleaseTemporary { .. }
            | InstructionKind::RetainTemporary { .. }
            | InstructionKind::Compare { .. }
            | InstructionKind::Select { .. }
            | InstructionKind::AllocStack { .. }
            | InstructionKind::ArrayCount { .. }
            | InstructionKind::ArrayData { .. }
            | InstructionKind::StringData { .. }
            | InstructionKind::StringFromData { .. }
            | InstructionKind::Load { .. }
            | InstructionKind::AtomicLoadAcquire { .. }
            | InstructionKind::ObserveBinder { .. }
            | InstructionKind::ContextLocalDefaults { .. }
            | InstructionKind::Store { .. }
            | InstructionKind::AtomicStoreRelease { .. }
            | InstructionKind::AtomicCmpXchg { .. }
            | InstructionKind::ProjectMember { .. }
            | InstructionKind::ProjectIndex { .. }
            | InstructionKind::ProjectDereference { .. }
            | InstructionKind::Check { .. }
            | InstructionKind::ContextPush { .. }
            | InstructionKind::ContextRestore { .. }
            | InstructionKind::CompileTime(_)
            | InstructionKind::InlineAsm { .. }
            | InstructionKind::RawBytes { .. }
            | InstructionKind::ExecutionResource(_)
            | InstructionKind::ByteCompare { .. }
            | InstructionKind::ByteTransfer { .. }
            | InstructionKind::ScalarIntrinsic { .. }
            | InstructionKind::DebugBreak
            | InstructionKind::DebugValue { .. } => {},
        }
    }
    for block in &function.blocks {
        if let Some(crate::Terminator::HostEffect(crate::HostEffect {
            request: jai_comptime_protocol::HostEffectRequest::CallForeignByName { binding },
            ..
        })) = &block.terminator
        {
            binding.for_each_type_id(|ty| {
                mentioned.insert(ty);
            });
        }
    }
    mentioned
}

pub fn demanded_initializer_constants(
    function: &Function,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
) -> Result<BTreeSet<ConstId>, DemandError> {
    let mut type_queue = function_mentioned_types(function, constants)
        .into_iter()
        .collect::<VecDeque<_>>();
    let mut constant_queue = function.constants.iter().copied().collect::<VecDeque<_>>();
    let mut seen_types = BTreeSet::new();
    let mut ids = BTreeSet::new();
    // Types and constants demand each other, so neither traversal can finish
    // first: an aggregate member initializer is a constant whose own fields are
    // constants, and a type reached only through a constant still contributes
    // its member initializers.
    while !type_queue.is_empty() || !constant_queue.is_empty() {
        while let Some(type_id) = type_queue.pop_front() {
            if seen_types.insert(type_id) {
                collect_type_demand(
                    type_id,
                    types,
                    aggregates,
                    &mut type_queue,
                    &mut constant_queue,
                )?;
            }
        }
        while let Some(id) = constant_queue.pop_front() {
            if ids.insert(id)
                && let Some(value) = constants.get(id)
            {
                collect_constant_demand(value, &mut type_queue, &mut constant_queue);
            }
        }
    }
    Ok(ids)
}

fn collect_type_demand(
    type_id: TypeId,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    type_queue: &mut VecDeque<TypeId>,
    constant_queue: &mut VecDeque<ConstId>,
) -> Result<(), DemandError> {
    match types.get(type_id) {
        Some(
            Type::Pointer { pointee, .. }
            | Type::Distinct {
                underlying: pointee,
                ..
            }
            | Type::FixedArray {
                element: pointee, ..
            }
            | Type::FixedArraySymbolic {
                element: pointee, ..
            }
            | Type::ArrayView { element: pointee }
            | Type::ResizableArray { element: pointee },
        ) => type_queue.push_back(*pointee),
        Some(Type::Procedure {
            parameters,
            returns,
            generic_parameters,
            ..
        }) => {
            type_queue.extend(parameters.iter().map(|parameter| parameter.ty));
            type_queue.extend(returns.iter().copied());
            for parameter in generic_parameters {
                type_queue.extend(parameter.ty);
                if let Some(default) = parameter.default.resolved() {
                    type_queue.push_back(default.ty);
                    constant_queue.push_back(default.value);
                }
            }
        },
        Some(Type::Aggregate {
            definition,
            arguments,
        }) => {
            if let Some(definition) = aggregates.get_finalized(*definition) {
                for parameter in &definition.parameters {
                    type_queue.extend(parameter.ty);
                    if let Some(default) = parameter.default.resolved() {
                        type_queue.push_back(default.ty);
                        constant_queue.push_back(default.value);
                    }
                }
                let members = definition
                    .body_members()
                    .map_err(|_| DemandError::PendingAggregateMembers(definition.id))?;
                for member in members.members() {
                    match member {
                        jai_semantic_model::AggregateBodyMemberRecord::TemplateField(member) => {
                            if let jai_semantic_model::FieldTypeSpec::Known(ty) = member.payload.ty
                            {
                                type_queue.push_back(ty);
                            }
                            if let jai_semantic_model::FieldInitializationSpec::DeclaredDefault(
                                value,
                            ) = member.payload.initialization
                            {
                                constant_queue.push_back(value);
                            }
                            constant_queue.extend(member.payload.union_tag.constant());
                        },
                        jai_semantic_model::AggregateBodyMemberRecord::ConcreteField(member) => {
                            type_queue.push_back(member.payload.ty);
                            if let jai_semantic_model::FieldInitialization::DeclaredDefault(value) =
                                member.payload.initialization
                            {
                                constant_queue.push_back(value);
                            }
                            constant_queue.extend(member.payload.union_tag);
                        },
                        jai_semantic_model::AggregateBodyMemberRecord::Associated {
                            record: declaration,
                            ..
                        } => {
                            type_queue.extend(declaration.payload.ty.final_type());
                            if let jai_semantic_model::AggregateDeclarationValue::Constant(value) =
                                declaration.payload.value
                            {
                                constant_queue.push_back(value);
                            }
                        },
                    }
                }
                if let Ok(enum_members) = definition.enum_members() {
                    constant_queue.extend(
                        enum_members
                            .members()
                            .iter()
                            .map(|member| member.payload.value),
                    );
                }
                if let Some(tag) = &definition.union_tag {
                    type_queue.push_back(tag.ty);
                    constant_queue.extend(tag.default.constant());
                }
                type_queue.extend(definition.underlying);
            }
            for argument in arguments {
                type_queue.extend(argument.local_types());
                if let jai_semantic_model::AggregateArgument::Value(value) = argument {
                    constant_queue.extend(value.constant());
                } else if let jai_semantic_model::AggregateArgument::Constant(value) = argument {
                    collect_constant_demand(value, type_queue, constant_queue);
                }
            }
        },
        Some(
            Type::Error
            | Type::Null
            | Type::RecursiveAlias { .. }
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_)
            | Type::UntypedInteger
            | Type::UntypedFloat
            | Type::Primitive(_),
        )
        | None => {},
    }
    Ok(())
}

fn collect_constant_demand(
    value: &ConstantValue,
    type_queue: &mut VecDeque<TypeId>,
    constant_queue: &mut VecDeque<ConstId>,
) {
    match value {
        ConstantValue::Storage { ty, storage } => {
            type_queue.push_back(*ty);
            type_queue.extend(storage.pieces().iter().map(|piece| piece.source_type()));
        },
        ConstantValue::Type(type_id)
        | ConstantValue::Procedure { ty: type_id, .. }
        | ConstantValue::ProcedureAddress { ty: type_id, .. }
        | ConstantValue::AbsolutePointer { ty: type_id, .. } => type_queue.push_back(*type_id),
        ConstantValue::Any { witness, .. } => {
            type_queue.push_back(*witness);
        },
        ConstantValue::ArrayDescriptor { ty, .. }
        | ConstantValue::Aggregate { ty, .. }
        | ConstantValue::ArrayStorage { ty, .. } => {
            type_queue.push_back(*ty);
        },
        ConstantValue::Error
        | ConstantValue::Bool(_)
        | ConstantValue::Integer(_)
        | ConstantValue::Float(_)
        | ConstantValue::String(_)
        | ConstantValue::Character(_)
        | ConstantValue::Null
        | ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. }
        | ConstantValue::DataPointer { .. } => {},
    }
    constant_queue.extend(value.child_constants());
}

fn collect_constant_mentioned_types(
    id: ConstId,
    constant: &mut impl FnMut(ConstId) -> Option<ConstantValue>,
    visiting: &mut BTreeSet<ConstId>,
    mentioned: &mut BTreeSet<TypeId>,
) {
    if !visiting.insert(id) {
        return;
    }
    let Some(value) = constant(id) else {
        return;
    };
    match &value {
        ConstantValue::Storage { ty, storage } => {
            mentioned.insert(*ty);
            mentioned.extend(storage.pieces().iter().map(|piece| piece.source_type()));
        },
        ConstantValue::Type(type_id)
        | ConstantValue::Procedure { ty: type_id, .. }
        | ConstantValue::ProcedureAddress { ty: type_id, .. }
        | ConstantValue::AbsolutePointer { ty: type_id, .. } => {
            mentioned.insert(*type_id);
        },
        ConstantValue::Any { witness, .. } => {
            mentioned.insert(*witness);
        },
        ConstantValue::ArrayDescriptor { ty, .. }
        | ConstantValue::Aggregate { ty, .. }
        | ConstantValue::ArrayStorage { ty, .. } => {
            mentioned.insert(*ty);
        },
        ConstantValue::Error
        | ConstantValue::Bool(_)
        | ConstantValue::Integer(_)
        | ConstantValue::Float(_)
        | ConstantValue::String(_)
        | ConstantValue::Character(_)
        | ConstantValue::Null
        | ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. }
        | ConstantValue::DataPointer { .. } => {},
    }
    for child in value.child_constants() {
        collect_constant_mentioned_types(child, constant, visiting, mentioned);
    }
}

/// Verify the transport-only hidden Context reference without inspecting its
/// fields or defaults. Parameterized pointees retain ordinary metadata demand.
pub(crate) fn incoming_context_is_nominal(
    ty: TypeId,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    nominal_header: impl FnOnce(AggregateId) -> Option<(jai_semantic_model::AggregateKind, usize)>,
) -> Result<bool, VerifyError> {
    let Some(Type::Pointer {
        pointee,
        typed: true,
    }) = types.get(ty)
    else {
        return Err(type_shape(ty, None, VerifyTypeShapeReason::Unresolved));
    };
    let Some(Type::Aggregate {
        definition,
        arguments,
    }) = types.get(*pointee)
    else {
        return Err(type_shape(
            *pointee,
            None,
            VerifyTypeShapeReason::Unresolved,
        ));
    };
    let header = if arguments.is_empty() {
        nominal_header(*definition)
    } else {
        // A type application still uses the ordinary physical backing and
        // metadata checks, rather than the hidden-parameter transport shortcut.
        aggregates
            .get(*definition)
            .map(|record| (record.key.kind, record.parameters.len()))
    };
    let (kind, arity) = header.ok_or_else(|| {
        type_shape(
            *pointee,
            Some(*definition),
            VerifyTypeShapeReason::AggregateMissing,
        )
    })?;
    if kind != jai_semantic_model::AggregateKind::Struct || arity != arguments.len() {
        return Err(type_shape(
            *pointee,
            Some(*definition),
            VerifyTypeShapeReason::Unresolved,
        ));
    }
    Ok(arguments.is_empty())
}

pub(crate) fn demand_type_metadata(
    type_id: TypeId,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    constants: &ConstantInterner,
    target: &TargetSpec,
    type_infos: Option<&dyn TypeInfoByOwner>,
    execution_owner: Option<MetadataOwnerId>,
    nominal_arity: &dyn Fn(AggregateId) -> Option<jai_semantic_model::AggregateArity>,
    emitted_preentry_layout: Option<AggregateId>,
    visiting_types: &mut BTreeSet<(TypeId, Option<AggregateId>)>,
    visiting_constants: &mut BTreeSet<ConstId>,
    visiting_infos: &mut BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    visiting_handle_constants: &mut BTreeSet<ConstId>,
) -> Result<(), VerifyError> {
    if !visiting_types.insert((type_id, emitted_preentry_layout)) {
        return Ok(());
    }
    let Some(ty) = types.get(type_id).cloned() else {
        return Err(type_shape(type_id, None, VerifyTypeShapeReason::Missing));
    };
    let demand_nominal = |root| {
        jai_semantic_model::validate_nominal_value_records(root, types, constants, |id| {
            nominal_arity(id).is_some()
        })
        .map_err(|error| match error {
            jai_semantic_model::SemanticInputError::MissingType(ty) => {
                type_shape(ty, None, VerifyTypeShapeReason::Missing)
            },
            jai_semantic_model::SemanticInputError::MissingAggregate(id) => {
                type_shape(root, Some(id), VerifyTypeShapeReason::AggregateMissing)
            },
            jai_semantic_model::SemanticInputError::MissingConstant(id) => {
                crate::verify_error::constant_err(id, None, None, VerifyConstantReason::Missing)
            },
            _ => type_shape(root, None, VerifyTypeShapeReason::Unresolved),
        })
    };
    match ty {
        Type::Pointer { pointee, .. } => demand_nominal(pointee),
        // Signature annotations retain identity and value records, not callee
        // storage. Function entry and call sites validate executable ABI types
        // independently, even if they were already reached through this edge.
        Type::Procedure { .. } => demand_nominal(type_id),
        Type::Error | Type::DependentMember(_) | Type::FixedArraySymbolic { .. } => {
            Err(type_shape(type_id, None, VerifyTypeShapeReason::Unresolved))
        },
        Type::Parameter { .. } | Type::Unknown { .. } => {
            Err(type_shape(type_id, None, VerifyTypeShapeReason::Unresolved))
        },
        Type::RecursiveAlias { .. }
        | Type::Null
        | Type::UntypedInteger
        | Type::UntypedFloat
        | Type::Primitive(_) => Ok(()),
        Type::Distinct { underlying, .. } => demand_type_metadata(
            underlying,
            types,
            aggregates,
            constants,
            target,
            type_infos,
            execution_owner,
            nominal_arity,
            emitted_preentry_layout,
            visiting_types,
            visiting_constants,
            visiting_infos,
            visiting_handle_constants,
        ),
        Type::FixedArray { element, .. }
        | Type::ArrayView { element }
        | Type::ResizableArray { element } => demand_type_metadata(
            element,
            types,
            aggregates,
            constants,
            target,
            type_infos,
            execution_owner,
            nominal_arity,
            emitted_preentry_layout,
            visiting_types,
            visiting_constants,
            visiting_infos,
            visiting_handle_constants,
        ),
        Type::Aggregate {
            definition,
            arguments,
        } => {
            if aggregates.get(definition).is_none() {
                return Err(type_shape(
                    type_id,
                    Some(definition),
                    VerifyTypeShapeReason::AggregateMissing,
                ));
            }
            if aggregates.get_finalized(definition).is_none() {
                return Err(type_shape(
                    type_id,
                    Some(definition),
                    VerifyTypeShapeReason::AggregateNotFinalized,
                ));
            }
            let definition_data = aggregates.get_finalized(definition).ok_or_else(|| {
                type_shape(
                    type_id,
                    Some(definition),
                    VerifyTypeShapeReason::AggregateNotFinalized,
                )
            })?;
            let fields = if matches!(
                definition_data.key.kind,
                jai_semantic_model::AggregateKind::Struct
                    | jai_semantic_model::AggregateKind::Union
            ) {
                Some(definition_data.field_records().map_err(|_| {
                    type_shape(type_id, Some(definition), VerifyTypeShapeReason::Unresolved)
                })?)
            } else {
                None
            };
            let mut nested = Vec::with_capacity(fields.map_or(0, |fields| fields.len()) + 1);
            if let Some(fields) = fields {
                for member in fields.iter() {
                    let Some(member_type) = member.ty() else {
                        return Err(type_shape(
                            type_id,
                            Some(definition),
                            VerifyTypeShapeReason::Unresolved,
                        ));
                    };
                    nested.push(member_type);
                }
            }
            if let Some(underlying) = definition_data.underlying {
                nested.push(underlying);
            }
            let mut type_info_constants = Vec::new();
            for default in definition_data
                .parameters
                .iter()
                .filter_map(|parameter| parameter.default.resolved())
            {
                nested.push(default.ty);
                type_info_constants.push(default.value);
            }
            let associated = definition_data.associated_declarations().map_err(|_| {
                type_shape(type_id, Some(definition), VerifyTypeShapeReason::Unresolved)
            })?;
            for declaration in associated {
                let declared_type = declaration.payload.ty.final_type();
                // A nested declaration names a nominal, not a stored value.
                // Its applied descriptor is certified through the Type_Info graph.
                if declaration.payload.value
                    == jai_semantic_model::AggregateDeclarationValue::NonConstant
                    && declared_type
                        .is_some_and(|ty| matches!(types.get(ty), Some(Type::Aggregate { .. })))
                {
                    continue;
                }
                nested.extend(declared_type);
                if let jai_semantic_model::AggregateDeclarationValue::Constant(value) =
                    declaration.payload.value
                {
                    type_info_constants.push(value);
                }
            }
            if let Some(fields) = fields {
                for member in fields.iter() {
                    if let Some(initializer) = member.default_value() {
                        type_info_constants.push(initializer);
                    }
                    if let Some(tag) = member.union_tag() {
                        type_info_constants.push(tag);
                    }
                }
            }
            if let Some(tag) = &definition_data.union_tag
                && let Some(default) = tag.default.constant()
            {
                type_info_constants.push(default);
            }
            if let Ok(enum_members) = definition_data.enum_members() {
                type_info_constants.extend(
                    enum_members
                        .members()
                        .iter()
                        .map(|member| member.payload.value),
                );
            }
            if let Some(type_infos) = type_infos {
                for constant in type_info_constants {
                    demand_type_info_from_constant(
                        constant,
                        constants,
                        type_infos,
                        types,
                        aggregates,
                        target,
                        execution_owner,
                        nominal_arity,
                        visiting_types,
                        visiting_constants,
                        visiting_infos,
                        visiting_handle_constants,
                    )?;
                }
            }
            verify_aggregate_metadata(
                type_id,
                emitted_preentry_layout == Some(definition),
                types,
                aggregates,
                constants,
                target,
                type_infos,
                visiting_constants,
            )?;
            for argument in arguments {
                match argument {
                    jai_semantic_model::AggregateArgument::Type(ty) => nested.push(ty),
                    jai_semantic_model::AggregateArgument::TypePack(_) => {
                        return Err(type_shape(
                            type_id,
                            Some(definition),
                            VerifyTypeShapeReason::Unresolved,
                        ));
                    },
                    _ => {},
                }
            }
            for nested in nested {
                demand_type_metadata(
                    nested,
                    types,
                    aggregates,
                    constants,
                    target,
                    type_infos,
                    execution_owner,
                    nominal_arity,
                    emitted_preentry_layout,
                    visiting_types,
                    visiting_constants,
                    visiting_infos,
                    visiting_handle_constants,
                )?;
            }
            Ok(())
        },
    }
}
