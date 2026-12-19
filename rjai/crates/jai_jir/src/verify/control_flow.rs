//! Terminator edge and value-dominance checks.

use super::*;

/// Returns each block's successors that name an existing block.
pub(super) fn verify_terminators(
    function: &Function,
    scratch: &mut ValidateScratch,
    errors: &mut Vec<VerifyError>,
) {
    scratch.successor_offsets.clear();
    scratch.successors.clear();
    for block in &function.blocks {
        scratch.successor_offsets.push(scratch.successors.len());
        let Some(terminator) = &block.terminator else {
            continue;
        };
        let successors = terminator_successors(terminator);
        for target in successors {
            if function.blocks.get(target.0 as usize).is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnknownSuccessor {
                        from: block.id,
                        to: target,
                    },
                ));
            } else {
                scratch.successors.push(target.0 as usize);
            }
        }
        match terminator {
            Terminator::ConditionalBranch { condition, .. }
            | Terminator::Switch {
                value: condition, ..
            } => check_value(function, *condition, errors, "terminator condition"),
            Terminator::Branch { arguments, .. } => {
                for value in arguments {
                    check_value(function, *value, errors, "branch argument");
                }
            },
            Terminator::Return { values } => {
                for value in values {
                    check_value(function, *value, errors, "return value");
                }
            },
            _ => {},
        }
    }
    for block in &function.blocks {
        if let Some(terminator) = &block.terminator {
            for (target, arguments) in terminator_edges(terminator) {
                if let Some(destination) = function.blocks.get(target.0 as usize) {
                    let omitted_results = match terminator {
                        Terminator::HostEffect(crate::HostEffect {
                            result,
                            additional_results,
                            resume,
                            ..
                        }) if *resume == target => {
                            usize::from(result.is_some()) + additional_results.len()
                        },
                        _ => 0,
                    };
                    let parameters = &destination.parameters
                        [..destination.parameters.len().saturating_sub(omitted_results)];
                    if arguments.len() != parameters.len() {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::CountMismatch {
                                location: VerifyLocation::Edge {
                                    from: block.id,
                                    to: target,
                                },
                                label: "argument",
                                expected: parameters.len(),
                                actual: arguments.len(),
                            },
                        ));
                    }
                    for (argument, parameter) in arguments.iter().zip(parameters) {
                        if function.values.get(argument.0 as usize).map(|v| v.ty)
                            != Some(parameter.ty)
                        {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::TypeMismatch {
                                    location: VerifyLocation::Edge {
                                        from: block.id,
                                        to: target,
                                    },
                                    label: "argument",
                                    expected: Some(parameter.ty),
                                    actual: function.values.get(argument.0 as usize).map(|v| v.ty),
                                },
                            ));
                        }
                    }
                }
            }
        }
    }
    if let Some(signature) = function.signatures.get(&function.signature) {
        if let Some(entry) = function.blocks.first() {
            let expected_parameters =
                signature.parameters.len() + usize::from(signature.has_context());
            if entry.parameters.len() != expected_parameters {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::CountMismatch {
                        location: VerifyLocation::Function,
                        label: "entry parameter",
                        expected: expected_parameters,
                        actual: entry.parameters.len(),
                    },
                ));
            }
            let expected_types = signature
                .context_type
                .into_iter()
                .chain(signature.parameters.iter().copied());
            for (parameter, ty) in entry.parameters.iter().zip(expected_types) {
                if parameter.ty != ty {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Function,
                            label: "entry parameter",
                            expected: Some(ty),
                            actual: Some(parameter.ty),
                        },
                    ));
                }
            }
        }
        for block in &function.blocks {
            if let Some(Terminator::Return { values }) = &block.terminator {
                if values.len() != signature.returns.len() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CountMismatch {
                            location: VerifyLocation::Block(block.id),
                            label: "return",
                            expected: signature.returns.len(),
                            actual: values.len(),
                        },
                    ));
                }
                for (value, ty) in values.iter().zip(&signature.returns) {
                    if function.values.get(value.0 as usize).map(|v| v.ty) != Some(*ty) {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::TypeMismatch {
                                location: VerifyLocation::Block(block.id),
                                label: "return",
                                expected: Some(*ty),
                                actual: function.values.get(value.0 as usize).map(|v| v.ty),
                            },
                        ));
                    }
                }
            }
        }
    }
    scratch.successor_offsets.push(scratch.successors.len());
}

pub(super) fn verify_dominance(
    function: &Function,
    scratch: &mut ValidateScratch,
    stable_value_ids: bool,
    errors: &mut Vec<VerifyError>,
) {
    let ValidateScratch {
        instruction_blocks,
        successor_offsets,
        successors,
        dominators,
        dominance_scratch,
        ..
    } = scratch;
    // The successor table contains only in-range edges, even on malformed IR.
    // Typed diagnostics need entry reachability even when SSA checks must stop.
    dominators.rebuild(
        function.blocks.len(),
        0,
        |index| &successors[successor_offsets[index]..successor_offsets[index + 1]],
        dominance_scratch,
    );
    if topology_malformed(errors) {
        return;
    }
    let location = |value: &Value| match value.definition {
        ValueDefinition::BlockParameter { block, .. } => Some((block, None)),
        ValueDefinition::Instruction { instruction, .. } => instruction_blocks
            .get(instruction.0 as usize)
            .copied()
            .flatten()
            .map(|(block, position)| (block, Some(position))),
    };
    // Structurally invalid IDs need the same last-defined selection as the old
    // map, including IDs outside the arena. Valid bodies use their values in place.
    let malformed = (!stable_value_ids).then(|| {
        function
            .values
            .iter()
            .filter_map(|value| location(value).map(|location| (value.id, location)))
            .collect::<BTreeMap<_, _>>()
    });
    let definition = |value: ValueId| match &malformed {
        Some(definitions) => definitions.get(&value).copied(),
        None => function.values.get(value.0 as usize).and_then(location),
    };
    for block in &function.blocks {
        for (position, instruction_id) in block.instructions.iter().enumerate() {
            let instruction = &function.instructions[instruction_id.0 as usize];
            instruction_operands(&instruction.kind, |value| {
                check_dominates(
                    function,
                    value,
                    block.id,
                    Some(position),
                    definition(value),
                    dominators,
                    errors,
                );
            });
        }
        if let Some(terminator) = &block.terminator {
            terminator_operands(terminator, |value| {
                check_dominates(
                    function,
                    value,
                    block.id,
                    None,
                    definition(value),
                    dominators,
                    errors,
                );
            });
        }
    }
}

fn check_dominates(
    function: &Function,
    value: ValueId,
    use_block: BlockId,
    use_position: Option<usize>,
    definition: Option<(BlockId, Option<usize>)>,
    dominators: &Dominators,
    errors: &mut Vec<VerifyError>,
) {
    let Some((definition_block, definition_position)) = definition else {
        return;
    };
    if definition_block == use_block {
        if let (Some(definition_position), Some(use_position)) = (definition_position, use_position)
            && definition_position >= use_position
        {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::ValueDominance {
                    value,
                    reason: VerifyDominanceReason::UsedBeforeDefinition,
                },
            ));
        }
    } else if dominators.is_reachable(use_block.0 as usize)
        && !dominators.dominates(definition_block.0 as usize, use_block.0 as usize)
    {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::ValueDominance {
                value,
                reason: VerifyDominanceReason::DoesNotDominate,
            },
        ));
    }
}
