//! Rejection of unresolved types reachable from runtime functions.

use super::*;

pub(super) fn verify_function_type_shapes(
    function: &Function,
    types: &TypeInterner,
    scratch: &mut ValidateScratch,
    errors: &mut Vec<VerifyError>,
) {
    fn check(
        function: &Function,
        types: &TypeInterner,
        errors: &mut Vec<VerifyError>,
        location: VerifyLocation,
        type_id: TypeId,
    ) {
        if type_is_unresolved(types, type_id, &mut BTreeSet::new()) {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::UnresolvedType { location, type_id },
            ));
        }
    }
    let reachable = |block: BlockId| scratch.dominators.is_reachable(block.0 as usize);
    scratch.values.reset(function.values.len());
    scratch.places.reset(function.places.len());
    let mut signatures = BTreeSet::from([function.signature]);
    for block in function.blocks.iter().filter(|block| reachable(block.id)) {
        for instruction_id in &block.instructions {
            let Some(instruction) = function.instructions.get(instruction_id.0 as usize) else {
                continue;
            };
            instruction_operands(&instruction.kind, |value| {
                scratch.values.insert(value.0 as usize);
            });
            instruction.kind.visit_places(|place| {
                scratch.places.insert(place.0 as usize);
            });
            match &instruction.kind {
                InstructionKind::Call { callee, .. } => {
                    let signature = match callee {
                        Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => {
                            *signature
                        },
                    };
                    signatures.insert(signature);
                },
                InstructionKind::FunctionRef { signature, .. } => {
                    signatures.insert(*signature);
                },
                _ => {},
            }
        }
        if let Some(terminator) = &block.terminator {
            terminator_operands(terminator, |value| {
                scratch.values.insert(value.0 as usize);
            });
        }
    }
    for signature_id in signatures {
        let Some(signature) = function.signatures.get(&signature_id) else {
            continue;
        };
        for type_id in signature
            .parameters
            .iter()
            .chain(&signature.returns)
            .chain(signature.context_type.iter())
        {
            check(function, types, errors, VerifyLocation::Function, *type_id);
        }
    }
    for block in function.blocks.iter().filter(|block| reachable(block.id)) {
        for parameter in &block.parameters {
            check(
                function,
                types,
                errors,
                VerifyLocation::Block(block.id),
                parameter.ty,
            );
        }
    }
    for value in function
        .values
        .iter()
        .filter(|value| scratch.values.contains(value.id.0 as usize))
    {
        let location = match value.definition {
            ValueDefinition::Instruction { instruction, .. } => {
                VerifyLocation::Instruction(instruction)
            },
            ValueDefinition::BlockParameter { block, .. } => VerifyLocation::Block(block),
        };
        check(function, types, errors, location, value.ty);
    }
    for place in function
        .places
        .iter()
        .filter(|place| scratch.places.contains(place.id.0 as usize))
    {
        check(function, types, errors, VerifyLocation::Function, place.ty);
    }
    for block in function.blocks.iter().filter(|block| reachable(block.id)) {
        for instruction_id in &block.instructions {
            let Some(instruction) = function.instructions.get(instruction_id.0 as usize) else {
                continue;
            };
            match &instruction.kind {
                InstructionKind::Cast { to, .. }
                | InstructionKind::ContextCreate { ty: to }
                | InstructionKind::ArrayViewFromPlace { to, .. }
                | InstructionKind::ArrayViewFromArray { to, .. }
                | InstructionKind::ArrayViewFromData { to, .. } => check(
                    function,
                    types,
                    errors,
                    VerifyLocation::Instruction(instruction.id),
                    *to,
                ),
                _ => {},
            }
            if let InstructionKind::Call {
                callee,
                arguments,
                context,
                ..
            } = &instruction.kind
            {
                let signature_id = match callee {
                    Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => {
                        *signature
                    },
                };
                let Some(signature) = function.signatures.get(&signature_id) else {
                    continue;
                };
                if let Some(context) = context
                    && function
                        .values
                        .get(context.0 as usize)
                        .map(|value| value.ty)
                        != signature.context_type
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "call context",
                            expected: signature.context_type,
                            actual: function
                                .values
                                .get(context.0 as usize)
                                .map(|value| value.ty),
                        },
                    ));
                }
                verify_fixed_arguments(function, instruction.id, arguments, signature, errors);
            }
        }
    }
}

/// C ellipsis arguments follow the fixed slots; their types come from the operands.
pub(super) fn verify_fixed_arguments(
    function: &Function,
    instruction: InstId,
    arguments: &[ValueId],
    signature: &ExecutableSignature,
    errors: &mut Vec<VerifyError>,
) {
    for (argument, &expected) in arguments.iter().zip(&signature.parameters) {
        let actual = function
            .values
            .get(argument.0 as usize)
            .map(|value| value.ty);
        if actual != Some(expected) {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::TypeMismatch {
                    location: VerifyLocation::Instruction(instruction),
                    label: "call argument",
                    expected: Some(expected),
                    actual,
                },
            ));
        }
    }
}

fn type_is_unresolved(
    types: &TypeInterner,
    type_id: TypeId,
    visiting: &mut BTreeSet<TypeId>,
) -> bool {
    if !visiting.insert(type_id) {
        return false;
    }
    let unresolved = match types.get(type_id) {
        Some(Type::Error | Type::DependentMember(_) | Type::FixedArraySymbolic { .. }) => true,
        Some(Type::RecursiveAlias { .. } | Type::Null) => false,
        Some(Type::Parameter { .. } | Type::Unknown { .. }) => true,
        Some(Type::UntypedInteger | Type::UntypedFloat) => false,
        None => false,
        Some(
            Type::Pointer { pointee, .. }
            | Type::FixedArray {
                element: pointee, ..
            }
            | Type::ArrayView { element: pointee }
            | Type::ResizableArray { element: pointee }
            | Type::Distinct {
                underlying: pointee,
                ..
            },
        ) => type_is_unresolved(types, *pointee, visiting),
        Some(Type::Procedure {
            parameters,
            returns,
            generic_parameters,
            ..
        }) => {
            !generic_parameters.is_empty()
                || parameters
                    .iter()
                    .any(|parameter| type_is_unresolved(types, parameter.ty, visiting))
                || returns
                    .iter()
                    .any(|type_id| type_is_unresolved(types, *type_id, visiting))
        },
        Some(Type::Aggregate { arguments, .. }) => {
            arguments.iter().any(|argument| match argument {
                jai_semantic_model::AggregateArgument::Type(ty) => {
                    type_is_unresolved(types, *ty, visiting)
                },
                jai_semantic_model::AggregateArgument::TypePack(_) => true,
                _ => false,
            })
        },
        Some(Type::Primitive(_)) => false,
    };
    visiting.remove(&type_id);
    unresolved
}
