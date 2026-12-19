//! Typed verification of string and array descriptor instructions.

use super::*;

#[test]
fn typed_verifier_accepts_backend_supported_descriptor_operations() {
    let mut types = jai_semantic_model::TypeInterner::new();
    let string = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::String,
    ));
    let int = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::S64,
    ));
    let byte = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let fixed = types.intern(jai_semantic_model::Type::FixedArray {
        element: int,
        length: 2,
    });
    let view = types.intern(jai_semantic_model::Type::ArrayView { element: byte });
    let resizable = types.intern(jai_semantic_model::Type::ResizableArray { element: byte });
    let byte_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let int_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: int,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(902), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let string_place = builder.add_stack_place(string, 8);
    let fixed_place = builder.add_stack_place(fixed, 8);
    let view_place = builder.add_stack_place(view, 8);
    let resizable_place = builder.add_stack_place(resizable, 8);
    let string_count = builder
        .append_array_count(entry, int, string_place, None)
        .unwrap();
    let _fixed_count = builder
        .append_array_count(entry, int, fixed_place, None)
        .unwrap();
    let view_count = builder
        .append_array_count(entry, int, view_place, None)
        .unwrap();
    let _resizable_count = builder
        .append_array_count(entry, int, resizable_place, None)
        .unwrap();
    let _fixed_data = builder
        .append_array_data(entry, int_pointer, fixed_place, None)
        .unwrap();
    let view_data = builder
        .append_array_data(entry, byte_pointer, view_place, None)
        .unwrap();
    let _resizable_data = builder
        .append_array_data(entry, byte_pointer, resizable_place, None)
        .unwrap();
    let string_data = builder
        .append_string_data(entry, byte_pointer, string_place, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, view, string_data, string_count, None)
        .unwrap();
    builder
        .append_string_from_data(entry, string, view_data, view_count, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    function.verify_with_types(&types).unwrap();
}

#[test]
fn typed_verifier_rejects_malformed_string_descriptor_instructions() {
    let mut types = jai_semantic_model::TypeInterner::new();
    let string = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::String,
    ));
    let int = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::S64,
    ));
    let bool_type = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::Bool,
    ));
    let byte = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let byte_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let untyped_byte_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: byte,
        typed: false,
    });
    let int_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: int,
        typed: true,
    });
    let byte_view = types.intern(jai_semantic_model::Type::ArrayView { element: byte });
    let int_view = types.intern(jai_semantic_model::Type::ArrayView { element: int });
    let byte_array = types.intern(jai_semantic_model::Type::ResizableArray { element: byte });
    let fixed_array = types.intern(jai_semantic_model::Type::FixedArray {
        element: int,
        length: 2,
    });
    let mut aggregates = AggregateStore::new();
    let element_a_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "ElementA".into(),
        source_fingerprint: 1,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        element_a_definition,
    );
    let element_b_definition = aggregates.declare(jai_semantic_model::AggregateKey {
        kind: jai_semantic_model::AggregateKind::Struct,
        qualified_name: "ElementB".into(),
        source_fingerprint: 2,
    });
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        element_b_definition,
    );
    let element_a = types.intern(jai_semantic_model::Type::Aggregate {
        definition: element_a_definition,
        arguments: Vec::new(),
    });
    let element_b = types.intern(jai_semantic_model::Type::Aggregate {
        definition: element_b_definition,
        arguments: Vec::new(),
    });
    let nominal_array = types.intern(jai_semantic_model::Type::FixedArray {
        element: element_a,
        length: 1,
    });
    let wrong_provider_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: element_b,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(900), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let wrong_string_place = builder.add_stack_place(int, 8);
    let string_place = builder.add_stack_place(string, 8);
    let view_place = builder.add_stack_place(byte_view, 8);
    let array_place = builder.add_stack_place(byte_array, 8);
    let fixed_place = builder.add_stack_place(fixed_array, 8);
    let nominal_place = builder.add_stack_place(nominal_array, 8);
    let bad_string_pointer = builder
        .append_constant(entry, int, ConstId::Interned(1), None)
        .unwrap();
    let bad_count = builder
        .append_constant(entry, bool_type, ConstId::Interned(2), None)
        .unwrap();
    let byte_data = builder
        .append_constant(entry, byte_pointer, ConstId::Interned(3), None)
        .unwrap();
    let int_data = builder
        .append_constant(entry, int_pointer, ConstId::Interned(4), None)
        .unwrap();
    let string_count = builder
        .append_array_count(entry, int, string_place, None)
        .unwrap();
    builder
        .append_array_count(entry, int, view_place, None)
        .unwrap();
    builder
        .append_array_count(entry, int, array_place, None)
        .unwrap();
    builder
        .append_array_count(entry, int, fixed_place, None)
        .unwrap();
    builder
        .append_array_count(entry, bool_type, string_place, None)
        .unwrap();
    builder
        .append_array_count(entry, int, wrong_string_place, None)
        .unwrap();
    builder
        .append_array_data(entry, byte_pointer, view_place, None)
        .unwrap();
    builder
        .append_array_data(entry, byte_pointer, wrong_string_place, None)
        .unwrap();
    builder
        .append_array_data(entry, untyped_byte_pointer, view_place, None)
        .unwrap();
    builder
        .append_array_data(entry, int_pointer, array_place, None)
        .unwrap();
    builder
        .append_array_data(entry, wrong_provider_pointer, nominal_place, None)
        .unwrap();
    builder
        .append_array_data(entry, int_pointer, fixed_place, None)
        .unwrap();
    builder
        .append_string_data(entry, byte_pointer, wrong_string_place, None)
        .unwrap();
    builder
        .append_string_from_data(entry, string, bad_string_pointer, string_count, None)
        .unwrap();
    builder
        .append_string_from_data(entry, string, byte_data, bad_count, None)
        .unwrap();
    builder
        .append_string_from_data(entry, int, byte_data, string_count, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, byte_view, bad_string_pointer, string_count, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, byte_view, byte_data, bad_count, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, byte_view, int_data, string_count, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, byte_array, byte_data, string_count, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, int_view, byte_data, string_count, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = function.verify_with_types(&types).unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-count")
                && error.to_string().contains("place is not"))
    );
    assert!(errors.iter().any(
        |error| error.to_string().contains("array-count") && error.to_string().contains("int")
    ));
    assert!(
        errors
            .iter()
            .filter(|error| error.to_string().contains("array-data")
                && error.to_string().contains("typed pointer"))
            .count()
            >= 3,
        "ArrayData exact element identity was not checked: {errors:?}"
    );
    assert!(errors.iter().any(
        |error| error.to_string().contains("array-data") && error.to_string().contains("place")
    ));
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("string-data")
                && error.to_string().contains("String"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("string-from-data")
                && error.to_string().contains("u8 pointer"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("string-from-data")
                && error.to_string().contains("int"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("string-from-data")
                && error.to_string().contains("String"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view-data")
                && error.to_string().contains("typed pointer"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view-data")
                && error.to_string().contains("int"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view-data")
                && error.to_string().contains("ArrayView"))
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view-data")
                && error.to_string().contains("elements differ"))
    );
}

#[test]
fn typed_verifier_rejects_malformed_fixed_array_view_instructions() {
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S64));
    let s32 = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::S32));
    let bool_type = types.intern(Type::Primitive(jai_semantic_model::PrimitiveType::Bool));
    let fixed = types.intern(Type::FixedArray {
        element: s32,
        length: 3,
    });
    let scalar_view = types.intern(Type::ArrayView { element: s32 });
    let other_view = types.intern(Type::ArrayView { element: int });
    let resizable = types.intern(Type::ResizableArray { element: s32 });
    let mut builder = FunctionBuilder::new(SignatureId(903), ExecutableSignature {
        parameters: vec![int, s32, bool_type],
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let offset = builder
        .add_block_parameter(entry, int, ValueClass::Runtime)
        .unwrap();
    let wrong_offset = builder
        .add_block_parameter(entry, s32, ValueClass::Runtime)
        .unwrap();
    let wrong_count = builder
        .add_block_parameter(entry, bool_type, ValueClass::Runtime)
        .unwrap();
    let fixed_place = builder.add_stack_place(fixed, 8);
    let scalar_place = builder.add_stack_place(s32, 8);
    let view_place = builder.add_stack_place(scalar_view, 8);
    let resizable_place = builder.add_stack_place(resizable, 8);
    builder
        .append_array_view_from_place(entry, scalar_view, fixed_place, None)
        .unwrap();
    builder
        .append_array_view_from_place(entry, other_view, fixed_place, None)
        .unwrap();
    builder
        .append_array_view_from_place(entry, s32, fixed_place, None)
        .unwrap();
    builder
        .append_array_view_from_place(entry, scalar_view, view_place, None)
        .unwrap();
    builder
        .append_array_view_from_array(entry, scalar_view, fixed_place, offset, offset, None)
        .unwrap();
    builder
        .append_array_view_from_array(entry, other_view, fixed_place, offset, offset, None)
        .unwrap();
    builder
        .append_array_view_from_array(entry, s32, fixed_place, offset, offset, None)
        .unwrap();
    builder
        .append_array_view_from_array(entry, scalar_view, scalar_place, offset, offset, None)
        .unwrap();
    builder
        .append_array_view_from_array(
            entry,
            scalar_view,
            resizable_place,
            wrong_offset,
            offset,
            None,
        )
        .unwrap();
    builder
        .append_array_view_from_array(
            entry,
            scalar_view,
            resizable_place,
            offset,
            wrong_count,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let function = builder.finish().unwrap();
    let errors = function.verify_with_types(&types).unwrap_err();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view instruction")
                && error.to_string().contains("source is not a fixed array")),
        "errors: {errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view instruction")
                && error.to_string().contains("elements differ")),
        "errors: {errors:?}"
    );
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("array-view instruction")
                && error.to_string().contains("not an ArrayView")),
        "errors: {errors:?}"
    );
    assert!(
        errors.iter().any(
            |error| error.to_string().contains("array-view-array instruction")
                && error.to_string().contains("source is not array-like")
        ),
        "errors: {errors:?}"
    );
    assert!(
        errors.iter().any(
            |error| error.to_string().contains("array-view-array instruction")
                && error
                    .to_string()
                    .contains("offset is not the exact int type")
        ),
        "errors: {errors:?}"
    );
    assert!(
        errors.iter().any(
            |error| error.to_string().contains("array-view-array instruction")
                && error
                    .to_string()
                    .contains("count is not the exact int type")
        ),
        "errors: {errors:?}"
    );
    assert!(
        errors.iter().any(
            |error| error.to_string().contains("array-view-array instruction")
                && error.to_string().contains("result is not an ArrayView")
        ),
        "errors: {errors:?}"
    );
    assert!(
        errors.iter().any(
            |error| error.to_string().contains("array-view-array instruction")
                && error.to_string().contains("elements differ")
        ),
        "errors: {errors:?}"
    );
}

#[test]
fn typed_verifier_rejects_missing_and_extra_descriptor_results() {
    let mut types = jai_semantic_model::TypeInterner::new();
    let string = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::String,
    ));
    let int = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::S64,
    ));
    let byte = types.intern(jai_semantic_model::Type::Primitive(
        jai_semantic_model::PrimitiveType::U8,
    ));
    let byte_pointer = types.intern(jai_semantic_model::Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let array = types.intern(jai_semantic_model::Type::FixedArray {
        element: byte,
        length: 1,
    });
    let view = types.intern(jai_semantic_model::Type::ArrayView { element: byte });
    let mut builder = FunctionBuilder::new(SignatureId(901), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let place = builder.add_stack_place(string, 8);
    let array_place = builder.add_stack_place(array, 8);
    let count = builder.append_array_count(entry, int, place, None).unwrap();
    builder
        .append_string_data(entry, byte_pointer, place, None)
        .unwrap();
    let data = builder
        .append_string_data(entry, byte_pointer, place, None)
        .unwrap();
    builder
        .append_array_data(entry, byte_pointer, array_place, None)
        .unwrap();
    builder
        .append_array_view_from_data(entry, view, data, count, None)
        .unwrap();
    let extra = builder
        .append_constant(entry, int, ConstId::Interned(3), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut function = builder.finish().unwrap();
    function.instructions[0].results.clear();
    function.instructions[1].results.push(extra);
    function.instructions[3].results.clear();
    let view_instruction = function
        .instructions
        .iter()
        .position(|instruction| {
            matches!(instruction.kind, InstructionKind::ArrayViewFromData { .. })
        })
        .unwrap();
    function.instructions[view_instruction].results.clear();
    let errors = function.verify_with_types(&types).unwrap_err();
    let count = |instruction: InstId, label: &'static str, expected: usize, actual: usize| {
        errors.iter().any(|error| matches!(&error.kind, VerifyErrorKind::CountMismatch { location: VerifyLocation::Instruction(id), label: named, expected: exp, actual: act } if *id == instruction && *named == label && *exp == expected && *act == actual))
    };
    assert!(
        count(function.instructions[0].id, "array-count result", 1, 0),
        "array-count result count: {errors:?}"
    );
    assert!(
        count(function.instructions[1].id, "string-data result", 1, 2),
        "string-data result count: {errors:?}"
    );
    assert!(
        count(function.instructions[3].id, "array-data result", 1, 0),
        "array-data result count: {errors:?}"
    );
    assert!(
        count(
            function.instructions[view_instruction].id,
            "array-view-data result",
            1,
            0
        ),
        "array-view-data result count: {errors:?}"
    );
}
