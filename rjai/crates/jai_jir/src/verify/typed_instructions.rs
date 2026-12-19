//! Type-directed checks of instruction operands and results.

use super::*;

pub(super) fn verify_typed_instruction_types(
    function: &Function,
    instruction: &Instruction,
    types: &jai_semantic_model::TypeInterner,
    errors: &mut Vec<VerifyError>,
) {
    let place_type = |place: PlaceId| function.places.get(place.0 as usize).map(|place| place.ty);
    let value_type = |value: ValueId| function.values.get(value.0 as usize).map(|value| value.ty);
    let result_type = |result: Option<ValueId>| result.and_then(value_type);
    let u8_type = types.find(&jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let int_type = types.find(&jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::S64,
    ));
    let string_type = types.find(&jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::String,
    ));
    // A void marker is a valid zero-sized array element. Its canonical
    // pointer is *void, unlike the typed pointer of a non-void element.
    let data_element = |ty: Option<TypeId>| {
        let Type::Pointer { pointee, typed } = types.get(ty?)? else {
            return None;
        };
        (*typed
            || matches!(
                types.get(*pointee),
                Some(Type::Primitive(jai_semantic_model::PrimitiveType::Void))
            ))
        .then_some(*pointee)
    };
    let is_byte_pointer = |ty| u8_type.is_some() && data_element(ty) == u8_type;
    let is_descriptor = |ty: Option<TypeId>| {
        matches!(
            ty.and_then(|ty| types.get(ty)),
            Some(
                jai_semantic_model::Type::Primitive(jai_semantic_model::PrimitiveType::String)
                    | jai_semantic_model::Type::FixedArray { .. }
                    | jai_semantic_model::Type::ArrayView { .. }
                    | jai_semantic_model::Type::ResizableArray { .. }
            )
        )
    };
    match &instruction.kind {
        InstructionKind::AcquireScoped { .. } => {
            let actual = result_type(instruction.results.first().copied());
            if !matches!(
                actual.and_then(|ty| types.get(ty)),
                Some(Type::Pointer { typed: true, .. })
            ) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "scoped typed pointer",
                        actual,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::AcquireTemporary { count } => {
            let actual = value_type(*count);
            if int_type.is_none() || actual != int_type {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "temporary element count",
                        actual,
                        expected: int_type,
                    },
                ));
            }
            let actual = result_type(instruction.results.first().copied());
            if data_element(actual).is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "temporary typed pointer",
                        actual,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::Cast { value, to, kind } if kind.any_descriptor().is_some() => {
            let expected = types.find(&Type::Primitive(jai_semantic_model::PrimitiveType::Any));
            if expected != Some(*to) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "Any construction result",
                        actual: Some(*to),
                        expected,
                    },
                ));
            }
            let actual = value_type(*value);
            if matches!(kind, CastKind::BorrowAny(_)) && data_element(actual).is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "borrowed Any address",
                        actual,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::ContextPush { value } | InstructionKind::ContextRestore { value } => {
            let actual = value_type(*value);
            if !matches!(
                actual.and_then(|ty| types.get(ty)),
                Some(Type::Pointer { .. })
            ) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "published Context pointer",
                        actual,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::FunctionRef { signature, .. } => {
            if let Some(signature) = function.signatures.get(signature) {
                let actual = result_type(instruction.results.first().copied());
                if !callable_type_matches(types, actual, signature) {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label: "function reference signature",
                            actual,
                            expected: None,
                        },
                    ));
                }
            }
        },
        InstructionKind::Call {
            callee: Callee::Indirect { value, signature },
            arguments,
            ..
        } => {
            let Some(signature) = function.signatures.get(signature) else {
                return;
            };
            if !function.flags.runtime
                && signature.calling_convention != ExecutableCallingConvention::Jai
            {
                type_shapes::verify_fixed_arguments(
                    function,
                    instruction.id,
                    arguments,
                    signature,
                    errors,
                );
            }
            // Even a raw pointer can have a locally known signature. Compare
            // definitions, not table indices or the symbol's discovery name.
            let Some(value) = function.values.get(value.0 as usize) else {
                return;
            };
            let mut matches = callable_type_matches(types, Some(value.ty), signature);
            if let ValueDefinition::Instruction { instruction, .. } = value.definition
                && let Some(InstructionKind::FunctionRef {
                    signature: source, ..
                }) = function
                    .instructions
                    .get(instruction.0 as usize)
                    .map(|inst| &inst.kind)
            {
                matches &= function.signatures.get(source) == Some(signature);
            }
            if !matches {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "indirect call signature",
                        actual: Some(value.ty),
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::PointerMask { pointer, mask } => {
            let pointer = value_type(*pointer);
            let mask = value_type(*mask);
            let word = Type::Primitive(jai_semantic_model::PrimitiveType::U64);
            if !matches!(
                pointer.and_then(|id| types.get(id)),
                Some(Type::Pointer { .. })
            ) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "pointer mask pointer",
                        actual: pointer,
                        expected: None,
                    },
                ));
            }
            if mask.and_then(|id| types.get(id)) != Some(&word) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "pointer mask bits",
                        actual: mask,
                        expected: types.find(&word),
                    },
                ));
            }
        },
        InstructionKind::ByteCompare { lhs, rhs, count } => {
            let pointer = value_type(*lhs);
            let actual = result_type(instruction.results.first().copied());
            let expected = types.find(&Type::Primitive(jai_semantic_model::PrimitiveType::S16));
            if !matches!(
                pointer.and_then(|id| types.get(id)),
                Some(Type::Pointer { typed: false, .. })
            ) || value_type(*rhs) != pointer
                || value_type(*count) != int_type
                || expected.is_none()
                || actual != expected
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "byte comparison signature",
                        actual,
                        expected,
                    },
                ));
            }
        },
        InstructionKind::ByteTransfer {
            dest,
            source,
            count,
        } => {
            let dest_ty = value_type(*dest);
            let input_ty = value_type(source.operand());
            let valid = matches!(
                dest_ty.and_then(|id| types.get(id)),
                Some(Type::Pointer { typed: false, .. })
            ) && value_type(*count) == int_type
                && match source {
                    crate::ByteSource::Copy(_) | crate::ByteSource::Move(_) => input_ty == dest_ty,
                    crate::ByteSource::Fill(_) => input_ty == u8_type,
                };
            if !valid {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "byte transfer operand representation",
                        actual: input_ty,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::ScalarIntrinsic { op, value, .. } => {
            use jai_semantic_model::{PrimitiveType as P, Type};
            let ty = value_type(*value);
            let primitive = ty.and_then(|id| types.get(id));
            let valid = match op {
                crate::ScalarIntrinsic::Sqrt => {
                    matches!(primitive, Some(Type::Primitive(P::F32 | P::F64)))
                },
                crate::ScalarIntrinsic::ByteSwap
                    if matches!(primitive, Some(Type::Primitive(P::U8 | P::S8))) =>
                {
                    false
                },
                _ => matches!(
                    primitive,
                    Some(Type::Primitive(
                        P::U8
                            | P::S8
                            | P::S16
                            | P::U16
                            | P::S32
                            | P::U32
                            | P::S64
                            | P::U64
                            | P::S128
                            | P::U128
                    ))
                ),
            };
            if !valid {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "scalar intrinsic operand representation",
                        actual: ty,
                        expected: None,
                    },
                ));
            }
        },
        InstructionKind::AtomicCmpXchg { place, .. }
        | InstructionKind::AtomicLoadAcquire { place }
        | InstructionKind::AtomicStoreRelease { place, .. } => {
            use jai_semantic_model::{PrimitiveType, Type};
            let actual = place_type(*place);
            let supported = matches!(
                actual.and_then(|ty| types.get(ty)),
                Some(
                    Type::Pointer { .. }
                        | Type::Primitive(
                            PrimitiveType::S8
                                | PrimitiveType::S16
                                | PrimitiveType::S32
                                | PrimitiveType::S64
                                | PrimitiveType::U8
                                | PrimitiveType::U16
                                | PrimitiveType::U32
                                | PrimitiveType::U64
                        )
                )
            );
            if !supported {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "atomic scalar destination representation",
                        expected: None,
                        actual,
                    },
                ));
            }
        },
        InstructionKind::Binary { op, lhs, rhs, .. } if op.has_independent_count() => {
            for (label, value) in [("shift value", lhs), ("shift count", rhs)] {
                let ty = value_type(*value);
                if !ty.is_some_and(|ty| is_integer_type(types, ty)) {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::TypeMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label,
                            expected: None,
                            actual: ty,
                        },
                    ));
                }
            }
        },
        InstructionKind::Select { condition, .. } => {
            let expected = types.find(&jai_semantic_model::Type::Primitive(
                jai_semantic_model::PrimitiveType::Bool,
            ));
            let actual = value_type(*condition);
            if expected.is_none() || expected != actual {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "select condition",
                        expected,
                        actual,
                    },
                ));
            }
        },
        InstructionKind::ArrayCount { place } => {
            if !is_descriptor(place_type(*place)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayCountPlace,
                        expected: None,
                        actual: place_type(*place),
                    },
                ));
            }
            let count_is_integer = result_type(instruction.results.first().copied())
                .and_then(|ty| types.get(ty))
                .is_some_and(|ty| match ty {
                    jai_semantic_model::Type::Primitive(primitive) => matches!(
                        primitive,
                        jai_semantic_model::PrimitiveType::S8
                            | jai_semantic_model::PrimitiveType::S16
                            | jai_semantic_model::PrimitiveType::S32
                            | jai_semantic_model::PrimitiveType::S64
                            | jai_semantic_model::PrimitiveType::U8
                            | jai_semantic_model::PrimitiveType::U16
                            | jai_semantic_model::PrimitiveType::U32
                            | jai_semantic_model::PrimitiveType::U64
                    ),
                    _ => false,
                });
            if !count_is_integer {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayCountResult,
                        expected: int_type,
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        InstructionKind::ArrayData { place } => {
            let element = match place_type(*place).and_then(|ty| types.get(ty)) {
                Some(
                    jai_semantic_model::Type::FixedArray { element, .. }
                    | jai_semantic_model::Type::ArrayView { element }
                    | jai_semantic_model::Type::ResizableArray { element },
                ) => Some(*element),
                _ => None,
            };
            if element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayDataPlace,
                        expected: None,
                        actual: place_type(*place),
                    },
                ));
            }
            if !element
                .zip(result_type(instruction.results.first().copied()))
                .is_some_and(|(element, result)| data_element(Some(result)) == Some(element))
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayDataResult,
                        expected: element,
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        InstructionKind::ArrayViewFromPlace { place, to } => {
            let source_element = match place_type(*place).and_then(|ty| types.get(ty)) {
                Some(jai_semantic_model::Type::FixedArray { element, .. }) => Some(*element),
                _ => None,
            };
            if source_element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewSource,
                        expected: None,
                        actual: place_type(*place),
                    },
                ));
            }
            let result_element = match types.get(*to) {
                Some(jai_semantic_model::Type::ArrayView { element }) => Some(*element),
                _ => None,
            };
            if result_element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewResult,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
            if source_element
                .zip(result_element)
                .is_some_and(|(source, result)| source != result)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewElements,
                        expected: source_element,
                        actual: result_element,
                    },
                ));
            }
            if result_type(instruction.results.first().copied()) != Some(*to) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewResultType,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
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
            let source_element = match place_type(*place).and_then(|ty| types.get(ty)) {
                Some(
                    jai_semantic_model::Type::FixedArray { element, .. }
                    | jai_semantic_model::Type::ArrayView { element }
                    | jai_semantic_model::Type::ResizableArray { element },
                ) => Some(*element),
                _ => None,
            };
            if source_element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArraySource,
                        expected: None,
                        actual: place_type(*place),
                    },
                ));
            }
            if !int_type.is_some_and(|int_type| value_type(*offset) == Some(int_type)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArrayOffset,
                        expected: int_type,
                        actual: value_type(*offset),
                    },
                ));
            }
            if !int_type.is_some_and(|int_type| value_type(*count) == Some(int_type)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArrayCount,
                        expected: int_type,
                        actual: value_type(*count),
                    },
                ));
            }
            let result_element = match types.get(*to) {
                Some(jai_semantic_model::Type::ArrayView { element }) => Some(*element),
                _ => None,
            };
            if result_element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArrayResult,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
            if source_element
                .zip(result_element)
                .is_some_and(|(source, result)| source != result)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArrayElements,
                        expected: source_element,
                        actual: result_element,
                    },
                ));
            }
            if result_type(instruction.results.first().copied()) != Some(*to) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewArrayResultType,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        InstructionKind::ArrayViewFromData { data, count, to } => {
            let element = data_element(value_type(*data));
            if element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewDataPointer,
                        expected: None,
                        actual: value_type(*data),
                    },
                ));
            }
            if !int_type.is_some_and(|int_type| value_type(*count) == Some(int_type)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewDataCount,
                        expected: int_type,
                        actual: value_type(*count),
                    },
                ));
            }
            let result_element = match types.get(*to) {
                Some(jai_semantic_model::Type::ArrayView { element }) => Some(*element),
                _ => None,
            };
            if result_element.is_none() {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewDataResult,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
            if element
                .zip(result_element)
                .is_some_and(|(element, result_element)| element != result_element)
            {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewDataElements,
                        expected: element,
                        actual: result_element,
                    },
                ));
            }
            if result_type(instruction.results.first().copied()) != Some(*to) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::ArrayViewDataResultType,
                        expected: Some(*to),
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        InstructionKind::StringData { place } => {
            if !matches!(
                place_type(*place).and_then(|ty| types.get(ty)),
                Some(jai_semantic_model::Type::Primitive(
                    jai_semantic_model::PrimitiveType::String
                ))
            ) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::StringDataPlace,
                        expected: string_type,
                        actual: place_type(*place),
                    },
                ));
            }
            if !is_byte_pointer(result_type(instruction.results.first().copied())) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::StringDataResult,
                        expected: u8_type,
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        InstructionKind::StringFromData { data, count } => {
            if !is_byte_pointer(value_type(*data)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::StringFromDataPointer,
                        expected: u8_type,
                        actual: value_type(*data),
                    },
                ));
            }
            if !int_type.is_some_and(|int_type| value_type(*count) == Some(int_type)) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::StringFromDataCount,
                        expected: int_type,
                        actual: value_type(*count),
                    },
                ));
            }
            if !string_type.is_some_and(|string_type| {
                result_type(instruction.results.first().copied()) == Some(string_type)
            }) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::Descriptor {
                        instruction: instruction.id,
                        operation: VerifyDescriptorOperation::StringFromDataResult,
                        expected: string_type,
                        actual: result_type(instruction.results.first().copied()),
                    },
                ));
            }
        },
        _ => {},
    }
}

/// Both sides belong to this function's type store. An opaque address has
/// no source signature; dispatch must still check any retained provider.
fn callable_type_matches(
    types: &TypeInterner,
    actual: Option<TypeId>,
    signature: &ExecutableSignature,
) -> bool {
    let Some(ty) = actual
        .and_then(|id| strip_distinct(types, id).ok())
        .and_then(|id| types.get(id))
    else {
        return false;
    };
    let Type::Procedure {
        calling_convention,
        context,
        returns,
        ..
    } = ty
    else {
        return ty.pointer_parts().is_some();
    };
    let Some((variadic, parameters)) = ty.runtime_parameters(|ty| types.find(ty)) else {
        return false;
    };
    let c = signature.calling_convention != ExecutableCallingConvention::Jai;
    c == (*calling_convention == jai_semantic_model::CallingConvention::C)
        && *context == signature.has_context()
        && variadic == signature.variadic
        && returns == &signature.returns
        && parameters
            .map(|slot| slot.resolve(|ty| types.find(ty)))
            .eq(signature.parameters.iter().copied().map(Some))
}

fn is_integer_type(types: &jai_semantic_model::TypeInterner, ty: TypeId) -> bool {
    // Both shift operands keep their own types. Verify their representations,
    // not whether the language permits an implicit conversion to the base.
    match strip_distinct(types, ty).ok().and_then(|ty| types.get(ty)) {
        Some(jai_semantic_model::Type::Primitive(primitive)) => primitive
            .integer_representation(&jai_semantic_model::TargetSpec::linux_x86_64())
            .is_some(),
        _ => false,
    }
}
