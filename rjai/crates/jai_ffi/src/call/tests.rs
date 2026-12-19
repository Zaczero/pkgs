use jai_semantic_model::{AggregateKind, PrimitiveType, Type};

use super::*;
use crate::ScalarValue;
use crate::test_support::*;

const C_RUNTIME: &str = if cfg!(windows) {
    "ucrtbase.dll"
} else if cfg!(target_os = "macos") {
    "libSystem.B.dylib"
} else {
    "libc.so.6"
};

#[test]
fn fixed_and_variadic_scalars_use_only_their_selected_conversion() {
    let mut types = Types::new();
    let f32_ty = types.primitive(PrimitiveType::F32);
    let i32_ty = types.primitive(PrimitiveType::S32);
    let i8_ty = types.primitive(PrimitiveType::S8);
    let bool_ty = types.primitive(PrimitiveType::Bool);
    types.primitive(PrimitiveType::F64);
    let signature = types.signature(&[f32_ty, i32_ty, f32_ty, i8_ty, bool_ty], None, Some(2));
    let marshal = |i, value| signature.scalar_argument(i).unwrap().marshal(value);
    assert_eq!(marshal(0, 1.5_f32.into()).unwrap(), 1.5_f32.into());
    assert!(marshal(1, (-2_i8).into()).is_err());
    assert_eq!(marshal(2, 1.5_f32.into()).unwrap(), 1.5_f64.into());
    assert_eq!(marshal(2, 1.5_f64.into()).unwrap(), 1.5_f64.into());
    assert_eq!(marshal(3, (-2_i8).into()).unwrap(), (-2_i32).into());
    assert!(marshal(3, 254_u8.into()).is_err());
    assert_eq!(marshal(4, 1_u8.into()).unwrap(), 1_i32.into());
}

#[test]
fn refuses_nested_foreign_field_offsets_even_when_outer_layout_matches() {
    use jai_semantic_model::{Target, TargetSpec};
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let wide = types.primitive(PrimitiveType::S128);
    let record = types.record(
        "Shifted",
        AggregateKind::Struct,
        &[word, wide],
        false,
        Some(32),
    );
    let array = types.types.intern(Type::FixedArray {
        element: record,
        length: 2,
    });
    let target = TargetSpec::with_layout(
        Target::HOST,
        TargetSpec::of(Target::HOST).layout().with_i128_align(8),
    )
    .unwrap();
    for ty in [record, array] {
        let error = crate::NativeSignature::prepare(
            &types.types,
            &types.aggregates,
            &target,
            "shifted_fields",
            &crate::NativeSignatureKey {
                calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                has_context: false,
                arguments: vec![ty],
                result: None,
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap_err();
        let FfiError::ForeignLayoutMismatch {
            source_layout: source,
            host,
            detail,
            ..
        } = error
        else {
            panic!("expected field-layout refusal: {error}");
        };
        assert_eq!(source, host, "outer layout is deliberately identical");
        assert!(
            detail.contains("source offset 8 but host offset 16"),
            "{detail}"
        );
    }
}

#[test]
fn preparing_invalid_layout_preserves_its_structured_failure() {
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let ty = types.record(
        "Invalid_Alignment",
        AggregateKind::Struct,
        &[u64],
        false,
        Some(3),
    );
    let error = crate::NativeSignature::prepare(
        &types.types,
        &types.aggregates,
        &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
        "invalid_alignment",
        &crate::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![ty],
            result: None,
            fixed_arguments: None,
            forced_sret: false,
        },
    )
    .unwrap_err();
    let FfiError::Layout(failure) = error else {
        panic!("structured layout failure: {error}")
    };
    assert!(matches!(
        failure.cause,
        jai_semantic_model::LayoutFailureCause::InvalidAlignment { alignment: 3, .. }
    ));
}

#[test]
fn native_signature_cache_keeps_c_and_nonpod_return_policies_distinct() {
    use jai_semantic_model::ExecutableCallingConvention;
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let result = types.record("ResultCell", AggregateKind::Struct, &[u64], false, None);
    let c = crate::NativeSignatureKey {
        calling_convention: ExecutableCallingConvention::C,
        has_context: false,
        arguments: Vec::new(),
        result: Some(result),
        fixed_arguments: None,
        forced_sret: false,
    };
    let mut nonpod = c.clone();
    nonpod.calling_convention = ExecutableCallingConvention::CxxNonPod;
    let mut signatures = std::collections::BTreeMap::new();
    for key in [&c, &nonpod] {
        signatures.insert(
            key.clone(),
            crate::NativeSignature::prepare(
                &types.types,
                &types.aggregates,
                &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
                "native_signature_cache",
                key,
            )
            .unwrap(),
        );
    }
    assert_eq!(signatures.len(), 2);
    assert!(matches!(
        signatures[&c].plan().canonical().return_transport(),
        jai_abi::ReturnTransport::Direct(_)
    ));
    assert_eq!(
        crate::transfer::sret(signatures[&nonpod].plan().canonical()),
        Some(if cfg!(target_arch = "aarch64") { 8 } else { 0 })
    );
}

#[test]
fn native_signature_preparation_rejects_jai_or_contextful_call_shapes() {
    use jai_semantic_model::ExecutableCallingConvention;
    let mut types = Types::new();
    let s32 = types.primitive(PrimitiveType::S32);
    let c = crate::NativeSignatureKey {
        calling_convention: ExecutableCallingConvention::C,
        has_context: false,
        arguments: Vec::new(),
        result: Some(s32),
        fixed_arguments: None,
        forced_sret: false,
    };
    let target = jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST);
    assert!(matches!(
        crate::NativeSignature::prepare(
            &types.types,
            &types.aggregates,
            &target,
            "signature_shape",
            &c,
        )
        .unwrap()
        .plan()
        .canonical()
        .return_transport(),
        jai_abi::ReturnTransport::Direct(_)
    ));
    for (calling_convention, has_context) in [
        (ExecutableCallingConvention::Jai, false),
        (ExecutableCallingConvention::C, true),
    ] {
        let mut key = c.clone();
        key.calling_convention = calling_convention;
        key.has_context = has_context;
        let error = crate::NativeSignature::prepare(
            &types.types,
            &types.aggregates,
            &target,
            "signature_shape",
            &key,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            FfiError::Call(message)
                if message == "native foreign signature requires a C convention without hidden Context"
        ));
    }
}

#[test]
fn calls_a_scalar_c_function_through_the_prepared_signature() {
    let mut types = Types::new();
    let s32 = types.primitive(PrimitiveType::S32);
    let signature = types.signature(&[s32], Some(s32), None);
    let mut store = crate::LibraryStore::new();
    let library = store
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::SystemFilename(C_RUNTIME.into()),
        ))
        .unwrap();
    let symbol = store.symbol(library, "abs").unwrap();
    assert!(!crate::is_process_exit(symbol.address()));
    assert!(crate::is_process_exit(
        store.symbol(library, "exit").unwrap().address()
    ));
    // SAFETY: libc abs has the prepared int-to-int signature and no pointers.
    let result = unsafe {
        call(
            &signature,
            symbol,
            &[(-37i32).into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 37);
    store.unload(library).unwrap();
}

#[test]
fn calls_source_layouts_through_one_shared_abi_plan() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u8 = types.primitive(PrimitiveType::U8);
    let u64 = types.primitive(PrimitiveType::U64);
    let f32 = types.primitive(PrimitiveType::F32);
    let f64 = types.primitive(PrimitiveType::F64);
    let u32 = types.primitive(PrimitiveType::U32);
    let array = types.types.intern(Type::FixedArray {
        element: f32,
        length: 2,
    });
    let cases = [
        (
            "mixed8",
            AggregateKind::Struct,
            vec![u32, f32],
            false,
            None,
            [word(31u32), word(3.5f32)].concat(),
            [word(38u32), word(4.75f32)].concat(),
        ),
        (
            "reverse",
            AggregateKind::Struct,
            vec![f64, u64],
            false,
            None,
            [word(2.25f64), word(41u64)].concat(),
            [word(5.75f64), word(48u64)].concat(),
        ),
        (
            "mixed",
            AggregateKind::Struct,
            vec![u64, f64],
            false,
            None,
            [word(41u64), word(2.25f64)].concat(),
            [word(48u64), word(5.75f64)].concat(),
        ),
        (
            "pair32",
            AggregateKind::Struct,
            vec![f32, f32],
            false,
            None,
            [word(3.5f32), word(8.25f32)].concat(),
            [word(4.75f32), word(5.75f32)].concat(),
        ),
        (
            "pair64",
            AggregateKind::Struct,
            vec![f64, f64],
            false,
            None,
            [word(3.5f64), word(8.25f64)].concat(),
            [word(4.75f64), word(5.75f64)].concat(),
        ),
        (
            "big",
            AggregateKind::Struct,
            vec![u64, u64, u64],
            false,
            None,
            [word(17u64), word(23u64), word(31u64)].concat(),
            [word(20u64), word(28u64), word(38u64)].concat(),
        ),
        (
            "overlay",
            AggregateKind::Union,
            vec![f64, u64],
            false,
            None,
            word(0x3FF0000000000123u64),
            word(0x3FF0000000000654u64),
        ),
        (
            "packed",
            AggregateKind::Struct,
            vec![u8, u64],
            true,
            None,
            [word(13u8), word(29u64)].concat(),
            [word(16u8), word(36u64)].concat(),
        ),
        (
            "aligned",
            AggregateKind::Struct,
            vec![u64],
            false,
            Some(32),
            [word(37u64), vec![0; 24]].concat(),
            word(48u64),
        ),
        (
            "tail",
            AggregateKind::Struct,
            vec![f64, f32],
            false,
            None,
            [word(3.5f64), word(8.25f32), vec![0; 4]].concat(),
            [word(4.75f64), word(5.75f32)].concat(),
        ),
        (
            "nested",
            AggregateKind::Struct,
            vec![array, u64],
            false,
            None,
            [word(3.5f32), word(8.25f32), word(17u64)].concat(),
            [word(4.75f32), word(5.75f32), word(28u64)].concat(),
        ),
    ];
    for (name, kind, fields, packed, align, input, expected) in cases {
        let ty = types.record(name, kind, &fields, packed, align);
        let signature = types.signature(&[ty], Some(ty), None);
        let original = input.clone();
        // SAFETY: each oracle function has the matching C aggregate layout;
        // input and the loaded library remain live for the synchronous call.
        let returned = unsafe {
            call(
                &signature,
                oracle.symbol(name),
                &[FfiArgument::Aggregate(&input)],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(&bytes(returned)[..expected.len()], expected, "{name}");
        assert_eq!(
            input, original,
            "C must not mutate the caller's by-value bytes"
        );
    }
}

#[test]
fn argument_and_result_shapes_differ_and_borrowed_pointer_fields_survive() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let f64 = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let mixed = types.record("Mixed", AggregateKind::Struct, &[u64, f64], false, None);
    let input = [word(41u64), word(2.25f64)].concat();
    let signature = types.signature(&[mixed], Some(u64), None);
    // SAFETY: the oracle signature matches Mixed and the input stays live.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("mixed_checksum"),
            &[FfiArgument::Aggregate(&input)],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 132);
    let borrowed = types.record(
        "Borrowed",
        AggregateKind::Struct,
        &[pointer, u64],
        false,
        None,
    );
    let signature = types.signature(&[pointer, u64], Some(borrowed), None);
    let text = b"borrowed\0";
    // SAFETY: the oracle matches the prepared pointer/count signature and
    // text remains live for the call and observation of the borrowed result.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("borrowed"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(text.as_ptr() as u64)),
                8u64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    let result = bytes(result);
    assert_eq!(
        u64::from_ne_bytes(result[..8].try_into().unwrap()),
        text.as_ptr() as u64
    );
    assert_eq!(u64::from_ne_bytes(result[8..].try_into().unwrap()), 19);
    assert_eq!(text, b"borrowed\0");
}

#[test]
fn normalizes_nested_array_padding_before_exposing_native_result_bytes() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u8 = types.primitive(PrimitiveType::U8);
    let u64 = types.primitive(PrimitiveType::U64);
    let padded = types.record("Padded", AggregateKind::Struct, &[u8, u64], false, None);
    let array = types.types.intern(Type::FixedArray {
        element: padded,
        length: 2,
    });
    let outer = types.record("PaddedArray", AggregateKind::Struct, &[array], false, None);
    let signature = types.signature(&[], Some(outer), None);
    // SAFETY: the oracle returns the prepared C aggregate and takes no pointers.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("padded_array"),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        bytes(result),
        [
            word(13u8),
            vec![0; 7],
            word(29u64),
            word(17u8),
            vec![0; 7],
            word(31u64)
        ]
        .concat()
    );
}

#[test]
fn forced_sret_small_results_preserve_the_first_explicit_argument() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let f64 = types.primitive(PrimitiveType::F64);
    let mixed = types.record("Mixed", AggregateKind::Struct, &[u64, f64], false, None);
    let signature = crate::NativeSignature::prepare(
        &types.types,
        &types.aggregates,
        &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
        "forced_mixed",
        &crate::NativeSignatureKey {
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            has_context: false,
            arguments: vec![u64],
            result: Some(mixed),
            fixed_arguments: None,
            forced_sret: true,
        },
    )
    .unwrap();
    // SAFETY: the oracle implements this forced-indirect C result signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("forced_mixed"),
            &[41u64.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(bytes(result), [word(48u64), word(5.75f64)].concat());
}

#[test]
fn unsigned_variadic_promotions_preserve_maximum_narrow_values() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let s32 = types.primitive(PrimitiveType::S32);
    let u8 = types.primitive(PrimitiveType::U8);
    let u16 = types.primitive(PrimitiveType::U16);
    let f32 = types.primitive(PrimitiveType::F32);
    let f64 = types.primitive(PrimitiveType::F64);
    let signature = types.signature(&[s32, u8, u16, f32], Some(f64), Some(1));
    // SAFETY: the oracle implements the declared C variadic signature and
    // all arguments are scalar values.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("variadic_unsigned"),
            &[7i32.into(), 255u8.into(), 65535u16.into(), 2.5f32.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<f64>(result), 65799.5);
}

#[test]
fn wide_integer_and_following_word_survive_register_pressure() {
    let oracle = Oracle::wide_pressure();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let u128 = types.primitive(PrimitiveType::U128);
    let signature = types.signature(&[u64, u64, u64, u64, u64, u128, u64], Some(u128), None);
    let input = 0x123456789ABCDEF076543210FEDCBA98u128;
    // SAFETY: the oracle implements the prepared integer signature and takes no pointers.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("wide_pressure"),
            &[
                1u64.into(),
                2u64.into(),
                3u64.into(),
                4u64.into(),
                5u64.into(),
                input.into(),
                19u64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<u128>(result),
        0x123456789ABCDEF076543210FEDCBABAu128
    );
}

#[test]
fn mixed_arguments_survive_integer_and_vector_register_pressure() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let f64 = types.primitive(PrimitiveType::F64);
    let mixed = types.record("Mixed", AggregateKind::Struct, &[u64, f64], false, None);
    let input = [word(41u64), word(2.25f64)].concat();
    let signature = types.signature(&[u64, u64, u64, u64, u64, u64, mixed], Some(u64), None);
    // SAFETY: the oracle uses this C signature and the aggregate input remains live.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("pressure"),
            &[
                1u64.into(),
                2u64.into(),
                3u64.into(),
                4u64.into(),
                5u64.into(),
                6u64.into(),
                FfiArgument::Aggregate(&input),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 180);
    let signature = types.signature(
        &[f64, f64, f64, f64, f64, f64, f64, f64, mixed, u64],
        Some(f64),
        None,
    );
    // SAFETY: the oracle uses this C signature and the aggregate input remains live.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("vector_pressure"),
            &[
                1f64.into(),
                2f64.into(),
                3f64.into(),
                4f64.into(),
                5f64.into(),
                6f64.into(),
                7f64.into(),
                8f64.into(),
                FfiArgument::Aggregate(&input),
                19u64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<f64>(result), 266.25);
}

#[test]
fn extends_narrow_scalars_and_promotes_the_complete_variadic_tail() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let s8 = types.primitive(PrimitiveType::S8);
    let u8 = types.primitive(PrimitiveType::U8);
    let s16 = types.primitive(PrimitiveType::S16);
    let u16 = types.primitive(PrimitiveType::U16);
    let s32 = types.primitive(PrimitiveType::S32);
    let f32 = types.primitive(PrimitiveType::F32);
    let f64 = types.primitive(PrimitiveType::F64);
    let u64 = types.primitive(PrimitiveType::U64);
    let signature = types.signature(&[s8, u8, s16, u16, f32], Some(s32), None);
    // SAFETY: the oracle implements the prepared scalar C signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("narrow"),
            &[
                (-7i8).into(),
                200u8.into(),
                (-123i16).into(),
                30000u16.into(),
                4.75f32.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 150052);
    // Darwin arm64 uses x0..x7, then stack offsets 0, 8 and 9 in 16 bytes.
    let signature = types.signature(
        &[u64, u64, u64, u64, u64, u64, s8, s16, u64, s8, u8],
        Some(s32),
        None,
    );
    // SAFETY: the oracle implements the prepared scalar C signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("narrow_stack"),
            &[
                1u64.into(),
                2u64.into(),
                3u64.into(),
                4u64.into(),
                5u64.into(),
                6u64.into(),
                (-7i8).into(),
                (-123i16).into(),
                31u64.into(),
                (-42i8).into(),
                233u8.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 113);
    let mixed = types.record("Mixed", AggregateKind::Struct, &[u64, f64], false, None);
    let signature = types.signature(&[s32, s8, f32, mixed], Some(f64), Some(1));
    let input = [word(41u64), word(2.25f64)].concat();
    // SAFETY: the oracle implements this variadic signature and input stays live.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("variadic"),
            &[
                5i32.into(),
                7i8.into(),
                2.5f32.into(),
                FfiArgument::Aggregate(&input),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<f64>(result), 57.75);

    // On Windows ARM64 va_arg reads the pair from X7 and SP+0, then
    // the double from SP+8. A single whole-stack spill is not equivalent.
    let signature = types.signature(
        &[u64, u64, u64, u64, u64, u64, u64, mixed, f64],
        Some(f64),
        Some(7),
    );
    // SAFETY: the C peer consumes this exact fixed prefix and variadic tail.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("variadic_pair"),
            &[
                1u64.into(),
                2u64.into(),
                3u64.into(),
                4u64.into(),
                5u64.into(),
                6u64.into(),
                7u64.into(),
                FfiArgument::Aggregate(&input),
                3.5f64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<f64>(result), 84.0);
}

#[test]
fn preserves_128_bit_values_and_opaque_pointer_results() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u128 = types.primitive(PrimitiveType::U128);
    let signature = types.signature(&[u128], Some(u128), None);
    let input = 0xABCDEF091234567876543210FEDCBA12u128;
    // SAFETY: the oracle implements the prepared 128-bit scalar signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("wide"),
            &[input.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<u128>(result),
        input ^ 0x123456789ABCDEF076543210FEDCBA98u128
    );
    let pointer = types.pointer();
    let u64 = types.primitive(PrimitiveType::U64);
    let mut store = crate::LibraryStore::new();
    let library = store
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::SystemFilename(C_RUNTIME.into()),
        ))
        .unwrap();
    let malloc = types.signature(&[u64], Some(pointer), None);
    // SAFETY: libc malloc implements the prepared size-to-pointer signature.
    let allocated = unsafe {
        call(
            &malloc,
            store.symbol(library, "malloc").unwrap(),
            &[16u64.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    let FfiValue::Scalar(allocated) = allocated else {
        panic!("pointer result")
    };
    assert_ne!(allocated.address(), Some(0));
    let free = types.signature(&[pointer], None, None);
    assert_eq!(
        // SAFETY: libc free has this signature and receives the live allocation
        // returned by malloc exactly once.
        unsafe {
            call(
                &free,
                store.symbol(library, "free").unwrap(),
                &[FfiArgument::Scalar(allocated)],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap(),
        FfiValue::Unit
    );
    store.unload(library).unwrap();
}

#[test]
fn rejects_wrong_aggregate_sizes_before_invoking_the_callee() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let f64 = types.primitive(PrimitiveType::F64);
    let mixed = types.record("Mixed", AggregateKind::Struct, &[u64, f64], false, None);
    let signature = types.signature(&[mixed], Some(mixed), None);
    for size in [0, 15, 17] {
        let input = vec![0xA5; size];
        // SAFETY: the symbol implements the declared signature; the invalid
        // aggregate size is rejected before invocation and input stays live.
        let error = unsafe {
            call(
                &signature,
                oracle.symbol("mixed"),
                &[FfiArgument::Aggregate(&input)],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap_err();
        assert!(error.to_string().contains("bytes, expected 16"), "{error}");
    }
    let count = types.signature(&[], Some(u64), None);
    assert_eq!(
        scalar::<u64>(
            // SAFETY: the oracle count function takes no arguments and returns u64.
            unsafe {
                call(
                    &count,
                    oracle.symbol("call_count"),
                    &[],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap()
        ),
        0
    );
}

#[test]
fn preserves_errno_across_preparation_and_result_cleanup() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let s32 = types.primitive(PrimitiveType::S32);
    let signature = types.signature(&[s32], Some(s32), None);
    // SAFETY: the oracle implements the prepared scalar C signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("errno_probe"),
            &[77i32.into()],
            29,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 29);
    assert_eq!(errno(), 77);
}

#[cfg(all(windows, target_arch = "x86_64"))]
#[test]
fn refuses_zero_sized_jai_objects_for_win64_empty_records() {
    let mut types = Types::new();
    let empty = types.record("Empty", AggregateKind::Struct, &[], false, None);
    for (arguments, result) in [(vec![empty], None), (vec![], Some(empty))] {
        let error = NativeSignature::prepare(
            &types.types,
            &types.aggregates,
            &jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST),
            "empty",
            &crate::NativeSignatureKey {
                calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                has_context: false,
                arguments,
                result,
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("zero-sized"), "{error}");
    }
}

#[cfg(not(all(windows, target_arch = "x86_64")))]
#[test]
fn empty_aggregate_slots_and_results_need_no_invented_carrier() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let empty = types.record("Empty", AggregateKind::Struct, &[], false, None);
    let s32 = types.primitive(PrimitiveType::S32);
    let signature = types.signature(&[empty, s32], Some(s32), None);
    // SAFETY: the oracle implements the prepared empty-aggregate C signature.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("empty"),
            &[FfiArgument::Aggregate(&[]), 31i32.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 38);
    let signature = types.signature(&[], Some(empty), None);
    assert_eq!(
        // SAFETY: the oracle takes no arguments and returns the declared empty aggregate.
        unsafe {
            call(
                &signature,
                oracle.symbol("empty_result"),
                &[],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap(),
        FfiValue::Aggregate(Vec::new())
    );
}

#[test]
fn large_outgoing_stack_crosses_multiple_probe_pages() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let count = types.primitive(PrimitiveType::S32);
    // Exceed two 16 KiB stack pages, not only the common 4 KiB page size.
    const WORDS: u64 = 5120;
    let mut parameters = vec![word; WORDS as usize + 1];
    parameters[0] = count;
    let signature = types.signature(&parameters, Some(word), Some(1));
    let mut arguments = vec![FfiArgument::from(WORDS as i32)];
    arguments.extend((1..=WORDS).map(FfiArgument::from));
    // SAFETY: sum_words consumes exactly the declared number of uint64_t values.
    let result = unsafe {
        call(
            &signature,
            oracle.symbol("sum_words"),
            &arguments,
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), WORDS * (WORDS + 1) / 2);
}

#[test]
fn scalar_return_needs_no_temporary_allocation() {
    extern "C" fn answer() -> u64 {
        42
    }
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let signature = types.signature(&[], Some(word), None);
    let fp = crate::NativeEnvironment::ordinary();
    let symbol = SymbolAddress::from_raw(answer as *const () as u64).unwrap();
    // SAFETY: the target has exactly the prepared C signature.
    let (result, counts) =
        jai_test_allocator::observe_thread(|| unsafe { call(&signature, symbol, &[], 0, &fp) });
    assert_eq!(result.unwrap(), FfiValue::from(42u64));
    assert_eq!(counts.allocations, 0);
}
