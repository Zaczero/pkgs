//! Per-instruction operand, result and compile-time-operation checks.

use jai_asm_x64::{InlineAsmFixedRegister, InlineAsmRegisterClass};

use super::*;
mod host;
use host::verify_compile_time_op;

pub(super) fn verify_instruction(
    function: &Function,
    instruction: &Instruction,
    errors: &mut Vec<VerifyError>,
) {
    let mutable_or_addressed = match &instruction.kind {
        InstructionKind::AllocStack { place }
        | InstructionKind::AddressOf { place, .. }
        | InstructionKind::ArrayData { place }
        | InstructionKind::ArrayViewFromPlace { place, .. }
        | InstructionKind::ArrayViewFromArray { place, .. }
        | InstructionKind::Store { place, .. }
        | InstructionKind::AtomicStoreRelease { place, .. }
        | InstructionKind::AtomicCmpXchg { place, .. } => Some(*place),
        InstructionKind::CompileTime(CompileTimeOp::CompilerGetVersionInfo { out_info }) => {
            Some(*out_info)
        },
        _ => None,
    };
    if let Some(place) = mutable_or_addressed
        && function.places.get(place.0 as usize).is_some_and(|place| {
            matches!(
                place.root,
                PlaceRoot::Global {
                    key: GlobalKey::OriginalValue { .. },
                    ..
                } | PlaceRoot::DataImage {
                    key: GlobalKey::OriginalValue { .. },
                    ..
                }
            )
        })
    {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::OriginalValueNotByValue {
                place,
                instruction: instruction.id,
            },
        ));
    }
    for result in &instruction.results {
        check_value(function, *result, errors, "instruction result");
    }
    match &instruction.kind {
        InstructionKind::FunctionRef { signature, .. } => {
            if !function.signatures.contains_key(signature) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnknownSignature {
                        location: VerifyLocation::Instruction(instruction.id),
                        signature: *signature,
                    },
                ));
            }
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::Constant { constant } => {
            if !function.constants.contains(constant) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnregisteredConstant {
                        instruction: instruction.id,
                        constant: *constant,
                    },
                ));
            }
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::Binary { op, lhs, rhs, .. } => {
            check_value(function, *lhs, errors, "binary lhs");
            check_value(function, *rhs, errors, "binary rhs");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1 {
                if !op.has_independent_count()
                    && function.values.get(lhs.0 as usize).map(|v| v.ty)
                        != function.values.get(rhs.0 as usize).map(|v| v.ty)
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "binary operand",
                            expected: function.values.get(lhs.0 as usize).map(|v| v.ty),
                            actual: function.values.get(rhs.0 as usize).map(|v| v.ty),
                        },
                    ));
                } else if function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|v| v.ty)
                    != function.values.get(lhs.0 as usize).map(|v| v.ty)
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "binary result",
                            expected: function.values.get(lhs.0 as usize).map(|v| v.ty),
                            actual: function
                                .values
                                .get(instruction.results[0].0 as usize)
                                .map(|v| v.ty),
                        },
                    ));
                }
            }
        },
        InstructionKind::Compare { lhs, rhs, .. } => {
            check_value(function, *lhs, errors, "binary lhs");
            check_value(function, *rhs, errors, "binary rhs");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function.values.get(lhs.0 as usize).map(|v| v.ty)
                    != function.values.get(rhs.0 as usize).map(|v| v.ty)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "compare operand",
                        expected: function.values.get(lhs.0 as usize).map(|v| v.ty),
                        actual: function.values.get(rhs.0 as usize).map(|v| v.ty),
                    },
                ));
            }
        },
        InstructionKind::Select {
            condition,
            then_value,
            else_value,
        } => {
            check_value(function, *condition, errors, "select condition");
            check_value(function, *then_value, errors, "select then value");
            check_value(function, *else_value, errors, "select else value");
            expect_results(function, instruction, 1, errors);
            let expected = function.values.get(then_value.0 as usize).map(|v| v.ty);
            for (value, label) in std::iter::once((*else_value, "select operand")).chain(
                instruction
                    .results
                    .iter()
                    .map(|value| (*value, "select result")),
            ) {
                let actual = function.values.get(value.0 as usize).map(|v| v.ty);
                if expected != actual {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label,
                            expected,
                            actual,
                        },
                    ));
                }
            }
        },
        InstructionKind::PointerMask { pointer, mask } => {
            check_value(function, *pointer, errors, "pointer mask pointer");
            check_value(function, *mask, errors, "pointer mask bits");
            expect_results(function, instruction, 1, errors);
            let expected = function.values.get(pointer.0 as usize).map(|v| v.ty);
            let actual = instruction
                .results
                .first()
                .and_then(|id| function.values.get(id.0 as usize))
                .map(|v| v.ty);
            if expected != actual {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "pointer mask result",
                        expected,
                        actual,
                    },
                ));
            }
        },
        InstructionKind::PointerOffset {
            pointer, offset, ..
        } => {
            check_value(function, *pointer, errors, "pointer offset pointer");
            check_value(function, *offset, errors, "pointer offset amount");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != function
                        .values
                        .get(pointer.0 as usize)
                        .map(|value| value.ty)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "pointer offset result",
                        expected: function
                            .values
                            .get(pointer.0 as usize)
                            .map(|value| value.ty),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::Cast { value, to, kind } => {
            if let Some(constant) = kind.any_descriptor()
                && !function.constants.contains(&constant)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnregisteredConstant {
                        instruction: instruction.id,
                        constant,
                    },
                ));
            }
            check_value(function, *value, errors, "cast operand");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|v| v.ty)
                    != Some(*to)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "cast result",
                        expected: Some(*to),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|v| v.ty),
                    },
                ));
            }
        },
        InstructionKind::AcquireScoped { .. } => expect_results(function, instruction, 1, errors),
        InstructionKind::PromoteScope { from, to } => {
            expect_results(function, instruction, 0, errors);
            if from == to {
                push_kind(function, errors, VerifyErrorKind::CountMismatch {
                    location: VerifyLocation::Instruction(instruction.id),
                    label: "distinct storage scopes for promotion",
                    expected: 2,
                    actual: 1,
                });
            }
        },
        InstructionKind::ReleaseScope { .. } => expect_results(function, instruction, 0, errors),
        InstructionKind::AcquireTemporary { count } => {
            check_value(function, *count, errors, "temporary element count");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::ReleaseTemporary { pointer }
        | InstructionKind::RetainTemporary { pointer, .. } => {
            check_value(function, *pointer, errors, "temporary pointer");
            // Even dead blocks must not name a non-acquisition as a backend
            // restore token. Reachable paths also check nesting and lifetime.
            let producer = function.values.get(pointer.0 as usize).and_then(|value| {
                let ValueDefinition::Instruction { instruction, .. } = value.definition else {
                    return None;
                };
                function.instructions.get(instruction.0 as usize)
            });
            if !matches!(
                producer.map(|inst| &inst.kind),
                Some(InstructionKind::AcquireTemporary { .. })
            ) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::ValueDominance {
                        value: *pointer,
                        reason: VerifyDominanceReason::NotInnermostTemporary,
                    },
                ));
            }
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::AllocStack { place } => {
            check_place(function, *place, errors, "alloc stack");
            if let Some(actual) = function
                .places
                .get(place.0 as usize)
                .map(|p| p.address_space)
                && actual != AddressSpace::Stack
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::PlaceAddressSpaceMismatch {
                        place: *place,
                        expected: AddressSpace::Stack,
                        actual,
                    },
                ));
            }
        },
        InstructionKind::AddressOf { place, to } => {
            check_place(function, *place, errors, "address-of place");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != Some(*to)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "address-of result",
                        expected: Some(*to),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::ArrayCount { place } => {
            check_place(function, *place, errors, "array-count place");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::ArrayData { place } => {
            check_place(function, *place, errors, "array-data place");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::ArrayViewFromPlace { place, to } => {
            check_place(function, *place, errors, "array-view place");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != Some(*to)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "array-view result",
                        expected: Some(*to),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::ArrayViewFromArray {
            place,
            offset,
            count,
            to,
        } => {
            check_place(function, *place, errors, "array-view-array place");
            check_value(function, *offset, errors, "array-view-array offset");
            check_value(function, *count, errors, "array-view-array count");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != Some(*to)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "array-view-array result",
                        expected: Some(*to),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::ArrayViewFromData { data, count, to } => {
            check_value(function, *data, errors, "array-view-data pointer");
            check_value(function, *count, errors, "array-view-data count");
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != Some(*to)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "array-view-data result",
                        expected: Some(*to),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::StringData { place } => {
            check_place(function, *place, errors, "string-data place");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::StringFromData { data, count } => {
            check_value(function, *data, errors, "string-from-data pointer");
            check_value(function, *count, errors, "string-from-data count");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::ContextCreate { ty } => {
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|value| value.ty)
                    != Some(*ty)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "context-create result",
                        expected: Some(*ty),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|value| value.ty),
                    },
                ));
            }
        },
        InstructionKind::Load { place }
        | InstructionKind::AtomicLoadAcquire { place }
        | InstructionKind::ObserveBinder { place } => {
            check_place(function, *place, errors, "load");
            if matches!(instruction.kind, InstructionKind::ObserveBinder { .. })
                && function.places.get(place.0 as usize).is_some_and(|place| {
                    place.storage_root != place.id
                        || !matches!(place.initialization, PlaceInitialization::BinderInput(_))
                })
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::BinderObservationNonInput {
                        place: *place,
                        instruction: instruction.id,
                    },
                ));
            }
            expect_results(function, instruction, 1, errors);
            if instruction.results.len() == 1
                && function
                    .values
                    .get(instruction.results[0].0 as usize)
                    .map(|v| v.ty)
                    != function.places.get(place.0 as usize).map(|p| p.ty)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "load",
                        expected: function.places.get(place.0 as usize).map(|p| p.ty),
                        actual: function
                            .values
                            .get(instruction.results[0].0 as usize)
                            .map(|v| v.ty),
                    },
                ));
            }
        },
        InstructionKind::ContextLocalDefaults { writes } => {
            expect_results(function, instruction, 0, errors);
            for (_, place) in writes {
                check_place(
                    function,
                    *place,
                    errors,
                    "Context local default destination",
                );
            }
        },
        InstructionKind::AtomicCmpXchg {
            place,
            expected,
            desired,
        } => {
            check_place(
                function,
                *place,
                errors,
                "atomic compare-and-swap destination",
            );
            expect_results(function, instruction, 1, errors);
            let ty = function.places.get(place.0 as usize).map(|p| p.ty);
            for value in [*expected, *desired]
                .into_iter()
                .chain(instruction.results.iter().copied())
            {
                let actual = function.values.get(value.0 as usize).map(|v| v.ty);
                if actual != ty {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "atomic compare-and-swap",
                            expected: ty,
                            actual,
                        },
                    ));
                }
            }
        },
        InstructionKind::Store { place, value }
        | InstructionKind::AtomicStoreRelease { place, value } => {
            check_place(function, *place, errors, "store");
            check_value(function, *value, errors, "store value");
            if function.values.get(value.0 as usize).map(|v| v.ty)
                != function.places.get(place.0 as usize).map(|p| p.ty)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "store",
                        expected: function.places.get(place.0 as usize).map(|p| p.ty),
                        actual: function.values.get(value.0 as usize).map(|v| v.ty),
                    },
                ));
            }
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::ProjectMember { result, base } => {
            check_place(function, *result, errors, "member result");
            check_place(function, *base, errors, "member base");
        },
        InstructionKind::ProjectIndex {
            result,
            base,
            index,
            ..
        } => {
            check_place(function, *result, errors, "index result");
            check_place(function, *base, errors, "index base");
            check_value(function, *index, errors, "index value");
        },
        InstructionKind::ProjectDereference { result, pointer } => {
            check_place(function, *result, errors, "dereference result");
            check_value(function, *pointer, errors, "dereference pointer");
        },
        InstructionKind::Check { value, .. } => {
            check_value(function, *value, errors, "check value");
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::ByteCompare { lhs, rhs, count } => {
            check_value(function, *lhs, errors, "byte comparison left pointer");
            check_value(function, *rhs, errors, "byte comparison right pointer");
            check_value(function, *count, errors, "byte comparison count");
            expect_results(function, instruction, 1, errors);
        },
        InstructionKind::ByteTransfer {
            dest,
            source,
            count,
        } => {
            check_value(function, *dest, errors, "byte transfer destination");
            check_value(function, source.operand(), errors, "byte transfer source");
            check_value(function, *count, errors, "byte transfer count");
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::ScalarIntrinsic { value, funnel, op } => {
            expect_results(function, instruction, 1, errors);
            let expected = function.values.get(value.0 as usize).map(|v| v.ty);
            check_value(function, *value, errors, "intrinsic operand");
            for id in funnel.iter().flatten().chain(&instruction.results) {
                check_value(function, *id, errors, "intrinsic operand or result");
                let actual = function.values.get(id.0 as usize).map(|v| v.ty);
                if actual != expected {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "scalar intrinsic",
                            actual,
                            expected,
                        },
                    ));
                }
            }
            if op.funnel() != funnel.is_some() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "funnel intrinsic operand pair",
                        actual: None,
                        expected,
                    },
                ));
            }
        },
        InstructionKind::DebugBreak => expect_results(function, instruction, 0, errors),
        InstructionKind::ContextPush { value } => {
            check_value(function, *value, errors, "context push value");
            expect_results(function, instruction, 1, errors);
            if let [result] = instruction.results.as_slice() {
                let expected = function.values.get(value.0 as usize).map(|v| v.ty);
                let actual = function.values.get(result.0 as usize).map(|v| v.ty);
                if actual != expected {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "context push result",
                            actual,
                            expected,
                        },
                    ));
                }
            }
        },
        InstructionKind::ContextRestore { value } => {
            check_value(function, *value, errors, "context restore value");
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::CompileTime(op) => {
            verify_compile_time_op(function, instruction, op, errors)
        },
        InstructionKind::ExecutionResource(op) => {
            for (value, role) in op.operands() {
                check_value(function, value, errors, role);
            }
            expect_results(function, instruction, op.result_count(), errors);
        },
        InstructionKind::Call {
            callee,
            context,
            arguments,
            ..
        } => {
            let signature = match callee {
                Callee::Direct { signature, .. } | Callee::Indirect { signature, .. } => *signature,
            };
            if let Some(signature) = function.signatures.get(&signature) {
                if signature.has_context() != context.is_some() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CallContextPresence {
                            instruction: instruction.id,
                        },
                    ));
                }
                if let Some(context) = context {
                    check_value(function, *context, errors, "call context");
                    if function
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
                }
                let valid_argument_count = if signature.variadic {
                    arguments.len() >= signature.parameters.len()
                } else {
                    arguments.len() == signature.parameters.len()
                };
                if !valid_argument_count {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CountMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "argument",
                            expected: signature.parameters.len(),
                            actual: arguments.len(),
                        },
                    ));
                }
                for argument in arguments {
                    check_value(function, *argument, errors, "call argument");
                }
                if instruction.results.len() != signature.returns.len() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CountMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "call result",
                            expected: signature.returns.len(),
                            actual: instruction.results.len(),
                        },
                    ));
                }
                for (result, ty) in instruction.results.iter().zip(&signature.returns) {
                    if function.values.get(result.0 as usize).map(|v| v.ty) != Some(*ty) {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::TypeMismatch {
                                location: VerifyLocation::Instruction(instruction.id),
                                label: "call result",
                                expected: Some(*ty),
                                actual: function.values.get(result.0 as usize).map(|v| v.ty),
                            },
                        ));
                    }
                }
            } else {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnknownSignature {
                        location: VerifyLocation::Instruction(instruction.id),
                        signature,
                    },
                ));
            }
        },
        InstructionKind::InlineAsm {
            region,
            inputs,
            clobbers,
        } => {
            if region.body_range.is_empty() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InlineAsm {
                        instruction: instruction.id,
                        name: None,
                        reason: VerifyInlineAsmReason::EmptyBody,
                    },
                ));
            }
            for input in inputs {
                check_value(function, *input, errors, "inline asm input");
            }
            let mut source_bindings = region
                .bindings
                .iter()
                .filter_map(|binding| binding.source_value.map(|value| (binding, value)));
            let mut input_index = 0;
            let mut mismatch_name = None;
            loop {
                match (source_bindings.next(), inputs.get(input_index)) {
                    (None, None) => break,
                    (Some((_, source)), Some(input)) if source == *input => {
                        input_index += 1;
                    },
                    (Some((binding, _)), _) => {
                        mismatch_name = Some(binding.name.clone());
                        break;
                    },
                    (None, Some(_)) => break,
                }
            }
            if mismatch_name.is_some() || input_index != inputs.len() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InlineAsm {
                        instruction: instruction.id,
                        name: mismatch_name,
                        reason: VerifyInlineAsmReason::BindingInputMismatch,
                    },
                ));
            }
            for clobber in clobbers {
                if clobber.start < region.body_range.start || clobber.end > region.body_range.end {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: None,
                            reason: VerifyInlineAsmReason::ClobberEscapesBody,
                        },
                    ));
                }
            }
            for (index, binding) in region.bindings.iter().enumerate() {
                if let Some(value) = binding.source_value {
                    check_value(function, value, errors, "inline asm binding value");
                }
                if let Some(place) = binding.destination.source_place() {
                    check_place(function, place, errors, "inline asm binding place");
                }
                if let Some(register) = binding.fixed_register
                    && !inline_asm_register_matches_class(register, binding.class)
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(binding.name.clone()),
                            reason: VerifyInlineAsmReason::BindingRegisterClass,
                        },
                    ));
                }
                if binding
                    .value_extent
                    .is_some_and(|extent| !match binding.class {
                        InlineAsmRegisterClass::Gpr => (1..=8).contains(&extent),
                        InlineAsmRegisterClass::Vec => matches!(extent, 4 | 8 | 16 | 32),
                        InlineAsmRegisterClass::Str | InlineAsmRegisterClass::Mask => false,
                    })
                    || binding.storage_extent.is_some_and(|extent| {
                        binding.class != InlineAsmRegisterClass::Vec || !matches!(extent, 16 | 32)
                    })
                    || (binding.class == InlineAsmRegisterClass::Vec
                        && u32::try_from(index)
                            .ok()
                            .and_then(|slot| region.binding_transport_extent(slot))
                            .is_some_and(|extent| !matches!(extent, 16 | 32)))
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(binding.name.clone()),
                            reason: VerifyInlineAsmReason::BindingExtent,
                        },
                    ));
                }
            }
            if region
                .bindings
                .iter()
                .filter(|binding| binding.destination.writes_back())
                .count()
                != instruction.results.len()
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::InlineAsm {
                        instruction: instruction.id,
                        name: None,
                        reason: VerifyInlineAsmReason::WritebackResultCount,
                    },
                ));
            }
            let mut results = instruction.results.iter();
            for binding in &region.bindings {
                let result = binding
                    .destination
                    .writes_back()
                    .then(|| results.next())
                    .flatten();
                if let (InlineAsmBindingDestination::Place(place), Some(result)) =
                    (binding.destination, result)
                    && let (Some(place), Some(result)) = (
                        function.places.get(place.0 as usize),
                        function.values.get(result.0 as usize),
                    )
                    && place.ty != result.ty
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "inline assembly writeback result",
                            expected: Some(place.ty),
                            actual: Some(result.ty),
                        },
                    ));
                }
            }
            for pin in &region.pins {
                if pin.range.start < region.body_range.start
                    || pin.range.end > region.body_range.end
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(pin.name.clone()),
                            reason: VerifyInlineAsmReason::PinEscapesBody,
                        },
                    ));
                }
                if !region
                    .bindings
                    .iter()
                    .any(|binding| binding.name == pin.name)
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(pin.name.clone()),
                            reason: VerifyInlineAsmReason::PinMissingBinding,
                        },
                    ));
                }
                if !inline_asm_register_matches_class(
                    pin.register,
                    region
                        .bindings
                        .iter()
                        .find(|binding| binding.name == pin.name)
                        .map(|binding| binding.class)
                        .unwrap_or(InlineAsmRegisterClass::Gpr),
                ) {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(pin.name.clone()),
                            reason: VerifyInlineAsmReason::PinRegisterClass,
                        },
                    ));
                }
            }
            let mut asm_plan_registers = std::collections::BTreeMap::new();
            for statement in &region.statements {
                match (statement.kind, statement.plan.as_ref()) {
                    (InlineAsmStatementKind::Instruction, None) => {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::InlineAsm {
                                instruction: instruction.id,
                                name: None,
                                reason: VerifyInlineAsmReason::MissingInstructionPlan,
                            },
                        ));
                    },
                    (InlineAsmStatementKind::Instruction, Some(plan)) => {
                        for slot in plan.binding_slots() {
                            if slot as usize >= region.bindings.len() {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::InlineAsm {
                                        instruction: instruction.id,
                                        name: None,
                                        reason: VerifyInlineAsmReason::PlanBindingSlot,
                                    },
                                ));
                            }
                        }
                        for effect in &plan.effects().bindings {
                            let Some(binding) = region.bindings.get(effect.slot as usize) else {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::InlineAsm {
                                        instruction: instruction.id,
                                        name: None,
                                        reason: VerifyInlineAsmReason::PlanBindingSlot,
                                    },
                                ));
                                continue;
                            };
                            let storage_extent = binding.storage_extent.or_else(|| {
                                binding
                                    .value_extent
                                    .filter(|extent| matches!(extent, 16 | 32))
                            });
                            // Scalar float source loads initialize the 16-byte XMM view.
                            let typed_extent = binding.value_extent.map(|extent| {
                                extent.max(jai_asm_x64::InlineAsmVectorWidth::Xmm128.bytes())
                            });
                            if binding.class == InlineAsmRegisterClass::Vec
                                && (storage_extent
                                    .is_some_and(|extent| effect.width_bytes > extent)
                                    || typed_extent
                                        .is_some_and(|extent| effect.width_bytes > extent))
                            {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::InlineAsm {
                                        instruction: instruction.id,
                                        name: Some(binding.name.clone()),
                                        reason: VerifyInlineAsmReason::BindingExtent,
                                    },
                                ));
                            }
                        }
                        for constraint in plan.binding_constraints() {
                            let Some(binding) = region.bindings.get(constraint.slot as usize)
                            else {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::InlineAsm {
                                        instruction: instruction.id,
                                        name: None,
                                        reason: VerifyInlineAsmReason::PlanBindingSlot,
                                    },
                                ));
                                continue;
                            };
                            let explicit_register = binding.fixed_register.or_else(|| {
                                region
                                    .pins
                                    .iter()
                                    .find(|pin| pin.name == binding.name)
                                    .map(|pin| pin.register)
                            });
                            let previous = asm_plan_registers
                                .insert(constraint.slot, constraint.fixed_register);
                            if explicit_register
                                .is_some_and(|register| register != constraint.fixed_register)
                                || previous
                                    .is_some_and(|register| register != constraint.fixed_register)
                                || !inline_asm_register_matches_class(
                                    constraint.fixed_register,
                                    binding.class,
                                )
                            {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::InlineAsm {
                                        instruction: instruction.id,
                                        name: Some(binding.name.clone()),
                                        reason: VerifyInlineAsmReason::PlanConstraint,
                                    },
                                ));
                            }
                        }
                    },
                    (_, Some(_)) => errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: None,
                            reason: VerifyInlineAsmReason::PlanOnNonInstruction,
                        },
                    )),
                    (_, None) => {},
                }
                if statement.range.start < region.body_range.start
                    || statement.range.end > region.body_range.end
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: None,
                            reason: VerifyInlineAsmReason::StatementEscapesBody,
                        },
                    ));
                }
                for operand in &statement.operands {
                    if operand.range.start < statement.range.start
                        || operand.range.end > statement.range.end
                    {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::InlineAsm {
                                instruction: instruction.id,
                                name: None,
                                reason: VerifyInlineAsmReason::OperandEscapesStatement,
                            },
                        ));
                    }
                    if let Some(pin) = operand.pin
                        && (pin.start < operand.range.start || pin.end > operand.range.end)
                    {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::InlineAsm {
                                instruction: instruction.id,
                                name: None,
                                reason: VerifyInlineAsmReason::PinEscapesOperand,
                            },
                        ));
                    }
                }
            }
            for (index, binding) in region.bindings.iter().enumerate() {
                let Ok(slot) = u32::try_from(index) else {
                    continue;
                };
                let Some(bank_extent) = region.binding_transport_extent(slot) else {
                    continue;
                };
                let Some(boundary) = region.binding_boundary(
                    slot,
                    bank_extent,
                    &jai_asm_x64::InlineAsmByteRanges::empty(),
                ) else {
                    continue;
                };
                if matches!(
                    binding.destination,
                    InlineAsmBindingDestination::SourcePlace(_)
                ) && !boundary.possible_writes.is_empty()
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(binding.name.clone()),
                            reason: VerifyInlineAsmReason::SourceBindingMissingWriteback,
                        },
                    ));
                }
                if binding.source_value.is_none() && !boundary.incoming.is_empty() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(binding.name.clone()),
                            reason: VerifyInlineAsmReason::BindingMissingIncoming,
                        },
                    ));
                }
            }
        },
        InstructionKind::RawBytes { bytes } => {
            if bytes.is_empty() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::EmptyRawBytes {
                        instruction: instruction.id,
                    },
                ));
            }
            expect_results(function, instruction, 0, errors);
        },
        InstructionKind::DebugValue { value } => {
            check_value(function, *value, errors, "debug value");
            expect_results(function, instruction, 0, errors);
        },
    }
}

fn inline_asm_register_matches_class(
    register: InlineAsmFixedRegister,
    class: InlineAsmRegisterClass,
) -> bool {
    match class {
        InlineAsmRegisterClass::Gpr => matches!(
            register,
            InlineAsmFixedRegister::A
                | InlineAsmFixedRegister::B
                | InlineAsmFixedRegister::C
                | InlineAsmFixedRegister::D
                | InlineAsmFixedRegister::Bp
                | InlineAsmFixedRegister::Si
                | InlineAsmFixedRegister::Di
                | InlineAsmFixedRegister::Sp
                | InlineAsmFixedRegister::Gpr(_)
        ),
        InlineAsmRegisterClass::Vec => matches!(register, InlineAsmFixedRegister::Vec(_)),
        InlineAsmRegisterClass::Str | InlineAsmRegisterClass::Mask => false,
    }
}

fn push_kind(function: &Function, errors: &mut Vec<VerifyError>, kind: VerifyErrorKind) {
    errors.push(VerifyError::at_function(function.signature, kind));
}

fn expect_results(
    function: &Function,
    instruction: &Instruction,
    expected: usize,
    errors: &mut Vec<VerifyError>,
) {
    let actual = instruction.results.len();
    if actual != expected {
        push_kind(function, errors, VerifyErrorKind::CountMismatch {
            location: VerifyLocation::Instruction(instruction.id),
            label: instruction_result_label(&instruction.kind),
            expected,
            actual,
        });
    }
}

fn instruction_result_label(kind: &InstructionKind) -> &'static str {
    match kind {
        InstructionKind::FunctionRef { .. } => "function-ref result",
        InstructionKind::Constant { .. } => "constant result",
        InstructionKind::Binary { .. } => "binary result",
        InstructionKind::PointerMask { .. } => "pointer mask result",
        InstructionKind::PointerOffset { .. } => "pointer offset result",
        InstructionKind::Compare { .. } => "compare result",
        InstructionKind::Select { .. } => "select result",
        InstructionKind::Cast { .. } => "cast result",
        InstructionKind::AddressOf { .. } => "address-of result",
        InstructionKind::ArrayCount { .. } => "array-count result",
        InstructionKind::ArrayData { .. } => "array-data result",
        InstructionKind::ArrayViewFromPlace { .. } => "array-view result",
        InstructionKind::ArrayViewFromArray { .. } => "array-view-array result",
        InstructionKind::ArrayViewFromData { .. } => "array-view-data result",
        InstructionKind::StringData { .. } => "string-data result",
        InstructionKind::StringFromData { .. } => "string-from-data result",
        InstructionKind::ContextCreate { .. } => "context-create result",
        InstructionKind::Load { .. }
        | InstructionKind::AtomicLoadAcquire { .. }
        | InstructionKind::ObserveBinder { .. } => "load result",
        InstructionKind::ContextLocalDefaults { .. } => "Context local default result",
        InstructionKind::Store { .. } | InstructionKind::AtomicStoreRelease { .. } => {
            "store result"
        },
        InstructionKind::AtomicCmpXchg { .. } => "atomic compare-and-swap result",
        InstructionKind::ProjectMember { .. } => "project-member result",
        InstructionKind::ProjectIndex { .. } => "project-index result",
        InstructionKind::ProjectDereference { .. } => "project-dereference result",
        InstructionKind::Check { .. } => "check result",
        InstructionKind::ByteCompare { .. } => "byte comparison result",
        InstructionKind::ByteTransfer { .. } => "byte transfer result",
        InstructionKind::ScalarIntrinsic { .. } => "scalar intrinsic result",
        InstructionKind::DebugBreak => "debug-break result",
        InstructionKind::ContextPush { .. } => "context-push result",
        InstructionKind::ContextRestore { .. } => "context-restore result",
        InstructionKind::CompileTime(_) => "compile-time result",
        InstructionKind::ExecutionResource(_) => "execution-resource result",
        InstructionKind::Call { .. } => "call result",
        InstructionKind::InlineAsm { .. } => "inline-asm result",
        InstructionKind::RawBytes { .. } => "raw-bytes result",
        InstructionKind::DebugValue { .. } => "debug-value result",
        InstructionKind::AcquireScoped { .. } => "acquire-scoped result",
        InstructionKind::PromoteScope { .. } => "promote-scope result",
        InstructionKind::ReleaseScope { .. } => "release-scope result",
        InstructionKind::AcquireTemporary { .. } => "acquire-temporary result",
        InstructionKind::ReleaseTemporary { .. } => "release-temporary result",
        InstructionKind::RetainTemporary { .. } => "retain-temporary result",
        InstructionKind::AllocStack { .. } => "alloc-stack result",
    }
}
