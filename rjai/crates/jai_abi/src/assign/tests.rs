use X64::{Gpr, Stack, Xmm};
use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;
use jai_semantic_model::{AggregateKey, AggregateKind, AggregateMemberLayout, PrimitiveType, Type};

use super::*;
use crate::EightbyteClass;
use crate::test_support::{
    X64, cc_asm, clang_ir, clang_win64_asm, clang_win64_ir, classifier, direct_at, direct_result,
    indirect_at, output, owner_with_stores, sret,
};

fn direct_transport(parameter: &crate::plan::TypedParameter) -> &crate::plan::DirectTransport {
    let crate::plan::ParameterTransport::Direct(direct) = parameter.transport() else {
        panic!("Jai scalar parameter uses direct transport");
    };
    direct
}

#[test]
fn executable_signature_preserves_cxx_policy_and_checks_call_shape() {
    let (mut types, _) = classifier();
    let word = types.intern(Type::Primitive(PrimitiveType::S64));
    let tail = [types.intern(Type::Primitive(PrimitiveType::F64))];
    let mut signature = ExecutableSignature {
        parameters: vec![word],
        returns: vec![word],
        calling_convention: ExecutableCallingConvention::CxxNonPod,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    };
    let abi = AbiSignature::from_executable(&signature, &tail).unwrap();
    assert!(abi.forces_sret());
    assert_eq!(abi.fixed_parameters(), &[word]);
    assert_eq!(abi.variadic_actuals(), &tail);
    signature.variadic = false;
    assert!(AbiSignature::from_executable(&signature, &tail).is_err());
    signature.calling_convention = ExecutableCallingConvention::C;
    assert!(
        !AbiSignature::from_executable(&signature, &[])
            .unwrap()
            .forces_sret()
    );
    signature.context_type = Some(word);
    assert!(AbiSignature::from_executable(&signature, &[]).is_err());
    signature.calling_convention = ExecutableCallingConvention::Jai;
    assert!(
        AbiSignature::from_executable(&signature, &[])
            .unwrap()
            .has_context()
    );
    signature.variadic = true;
    assert!(AbiSignature::from_executable(&signature, &[]).is_err());
}

#[test]
fn c_planner_admits_new_target_transports_without_x64_projection() {
    let (mut types, aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let parameters = [f64_ty];
    let results = [f64_ty];
    let signature = AbiSignature::c(&parameters, &results, CResultPolicy::Default).unwrap();

    for (target, abi) in [
        (
            jai_semantic_model::Target::LinuxArm64,
            jai_semantic_model::TargetAbi::Aapcs64,
        ),
        (
            jai_semantic_model::Target::WindowsArm64,
            jai_semantic_model::TargetAbi::WindowsArm64,
        ),
        (
            jai_semantic_model::Target::MacosArm64,
            jai_semantic_model::TargetAbi::DarwinArm64,
        ),
        (
            jai_semantic_model::Target::Wasm64,
            jai_semantic_model::TargetAbi::Wasm,
        ),
    ] {
        let mut classifier = AbiClassifier::new(
            &types,
            &aggregates,
            jai_semantic_model::TargetSpec::of(target),
        );
        let plan = classifier.plan(&signature).unwrap();

        assert_eq!(plan.canonical().target().target(), target);
        assert_eq!(plan.canonical().target().abi(), abi);

        let forced_results = [f64_ty];
        let forced_sret = AbiSignature::c(&[], &forced_results, CResultPolicy::ForceSret).unwrap();
        let forced_plan = classifier.plan(&forced_sret).unwrap();

        assert!(matches!(
            forced_plan.canonical().return_transport(),
            crate::ReturnTransport::Indirect(_)
        ));
        assert!(forced_plan.print().contains("sret=true"));
    }

    let tail = [f64_ty];
    let wasm_variadic = AbiSignature::c_variadic(&[], &tail, &[], CResultPolicy::Default).unwrap();
    let mut wasm_classifier = AbiClassifier::new(
        &types,
        &aggregates,
        jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::Wasm64),
    );
    let wasm_plan = wasm_classifier.plan(&wasm_variadic).unwrap();

    assert!(matches!(
        wasm_plan.canonical().variadic(),
        crate::VariadicTransport::WasmBuffer(_)
    ));
}

#[test]
fn agrees_with_cc_on_sysv_register_exhaustion() {
    let asm = cc_asm(
        r#"
#include <stdint.h>
__attribute__((noinline)) void take_i(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e, uint64_t f, uint64_t g) {
    asm volatile("" : : "r"(a), "r"(b), "r"(c), "r"(d), "r"(e), "r"(f), "r"(g));
}
__attribute__((noinline)) void take_s(double a, double b, double c, double d, double e, double f, double g, double h, double i) {
    asm volatile(" # %0 %1 %2 %3 %4 %5 %6 %7" : : "x"(a), "x"(b), "x"(c), "x"(d), "x"(e), "x"(f), "x"(g), "x"(h), "x"(i));
}
        "#,
    );
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let integer_plan = abi
        .plan(&AbiSignature::new(
            &[u64_ty; 7],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&integer_plan, 0), vec![Gpr(0)]);
    assert_eq!(direct_at(&integer_plan, 5), vec![Gpr(5)]);
    assert!(matches!(direct_at(&integer_plan, 6).as_slice(), [Stack {
        offset: 0,
        ..
    }]));
    let sse_plan = abi
        .plan(&AbiSignature::new(
            &[f64_ty; 9],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&sse_plan, 7), vec![Xmm(7)]);
    assert!(matches!(direct_at(&sse_plan, 8).as_slice(), [Stack {
        offset: 0,
        ..
    }]));
    assert!(
        asm.contains("take_i:") && asm.contains("take_s:"),
        "C compiler did not emit both exhaustion probes: {asm}"
    );
    assert!(
        asm.contains("%xmm7"),
        "C compiler did not materialize the eighth SSE argument: {asm}"
    );
    assert!(
        asm.contains("16(%rbp)"),
        "C compiler did not load a stack-passed ninth/seventh argument: {asm}"
    );
}

#[test]
fn jai_resizable_parameters_use_one_indirect_alias_location() {
    let (mut types, aggregates) = classifier();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let resizable = types.intern(Type::ResizableArray { element: s32 });

    let parameters = [s64, resizable, s64];
    let mut sysv = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let plan = sysv
        .plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::Jai,
            true,
        ))
        .unwrap();
    assert_eq!(plan.canonical().context().map(X64::from), Some(Gpr(0)));
    assert_eq!(direct_at(&plan, 0), vec![Gpr(1)]);
    assert_eq!(indirect_at(&plan, 1), Gpr(2));
    assert!(matches!(
        &plan.canonical().parameters[1].transport,
        crate::plan::ParameterTransport::Indirect(indirect)
            if indirect.purpose() == crate::plan::IndirectPurpose::DescriptorAlias
    ));
    assert_eq!(direct_at(&plan, 2), vec![Gpr(3)]);
    let exhausted_parameters = [s64; 6]
        .into_iter()
        .chain(std::iter::once(resizable))
        .collect::<Vec<_>>();
    let exhausted = sysv
        .plan(&AbiSignature::new(
            &exhausted_parameters,
            &[],
            CallingConvention::Jai,
            false,
        ))
        .unwrap();
    assert_eq!(indirect_at(&exhausted, 6), Stack {
        offset: 0,
        size: 8,
        align: 8,
    });

    let c_plan = sysv
        .plan(&AbiSignature::new(
            &[resizable],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert!(
        matches!(c_plan.canonical().parameters()[0].transport(), crate::ParameterTransport::ByValStack(b) if b.stack().size().get()==40)
    );

    let mut win64 = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let win_plan = win64
        .plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::Jai,
            true,
        ))
        .unwrap();
    assert_eq!(indirect_at(&win_plan, 1), Gpr(2));

    let win_exhausted_parameters = [s64; 4]
        .into_iter()
        .chain(std::iter::once(resizable))
        .collect::<Vec<_>>();
    let win_exhausted = win64
        .plan(&AbiSignature::new(
            &win_exhausted_parameters,
            &[],
            CallingConvention::Jai,
            false,
        ))
        .unwrap();
    assert_eq!(indirect_at(&win_exhausted, 4), Stack {
        offset: 32,
        size: 8,
        align: 8,
    });
}

#[test]
fn preserves_sysv_u128_alignment_after_a_stack_predecessor() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());

    let classification = abi.classify_type(u128_ty).unwrap();
    assert_eq!((classification.size, classification.align), (16, 16));
    assert_eq!(classification.classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Integer
    ]);

    let parameters = [u64_ty; 7]
        .into_iter()
        .chain(std::iter::once(u128_ty))
        .collect::<Vec<_>>();
    let plan = abi
        .plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&plan, 6), [Stack {
        offset: 0,
        size: 8,
        align: 8
    }]);
    assert_eq!(direct_at(&plan, 7), [Stack {
        offset: 16,
        size: 16,
        align: 16
    }]);
    assert_eq!(plan.canonical().stack_size(), 32);

    let return_plan = abi
        .plan(&AbiSignature::new(
            &[],
            &[u128_ty],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_result(&return_plan), vec![Gpr(0), Gpr(1)]);
}

#[test]
fn spills_mixed_sysv_aggregates_as_aligned_class_pieces() {
    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "ExhaustedPair".into(),
        source_fingerprint: 301,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![
        (
            "integer".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "floating".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    let aligned_pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "AlignedExhaustedPair".into(),
        source_fingerprint: 302,
    });
    let aligned_pair_ty = types.intern(Type::Aggregate {
        definition: aligned_pair,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(aligned_pair).unwrap();
    definition.publish_test_fields(vec![
        (
            "integer".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "floating".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    definition.update_test_field("integer", |field| {
        field.layout = AggregateMemberLayout {
            alignment: Some(16),
            placement: jai_semantic_model::AggregateMemberPlacement::Absent,
        }
    });

    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let mut integer_exhausted = vec![u64_ty; 6];
    integer_exhausted.push(pair_ty);
    let integer_plan = abi
        .plan(&AbiSignature::new(
            &integer_exhausted,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(
        direct_transport(&integer_plan.canonical().parameters()[6])
            .pieces()
            .iter()
            .map(|p| p.carrier().register_class())
            .collect::<Vec<_>>(),
        [
            crate::RegisterClass::GeneralPurpose,
            crate::RegisterClass::FloatingPoint
        ]
    );
    assert_eq!(direct_at(&integer_plan, 6), [Stack {
        offset: 0,
        size: 16,
        align: 8
    }]);
    assert_eq!(integer_plan.canonical().stack_size(), 16);

    let mut sse_exhausted = vec![f64_ty; 8];
    sse_exhausted.push(pair_ty);
    let sse_plan = abi
        .plan(&AbiSignature::new(
            &sse_exhausted,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(
        direct_transport(&sse_plan.canonical().parameters()[8])
            .pieces()
            .iter()
            .map(|p| p.carrier().register_class())
            .collect::<Vec<_>>(),
        [
            crate::RegisterClass::GeneralPurpose,
            crate::RegisterClass::FloatingPoint
        ]
    );
    assert_eq!(direct_at(&sse_plan, 8), direct_at(&integer_plan, 6));
    assert_eq!(sse_plan.canonical().stack_size(), 16);

    let all_register_plan = abi
        .plan(&AbiSignature::new(
            &[pair_ty],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&all_register_plan, 0), vec![Gpr(0), Xmm(0)]);

    let aligned_plan = {
        let mut parameters = vec![u64_ty; 7];
        parameters.push(aligned_pair_ty);
        abi.plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap()
    };
    assert_eq!(direct_at(&aligned_plan, 7), [Stack {
        offset: 16,
        size: 16,
        align: 16
    }]);
    assert_eq!(aligned_plan.canonical().stack_size(), 32);

    let variadic_integer_plan = abi
        .plan(
            &AbiSignature::new(
                &[&[u64_ty; 6][..], &[pair_ty]].concat(),
                &[],
                CallingConvention::C,
                false,
            )
            .variadic(true),
        )
        .unwrap();
    assert_eq!(variadic_integer_plan.canonical().vector_register_count(), 0);
    assert_eq!(
        direct_at(&variadic_integer_plan, 6),
        direct_at(&integer_plan, 6)
    );
    let variadic_sse_plan = abi
        .plan(
            &AbiSignature::new(
                &[&[f64_ty; 8][..], &[pair_ty]].concat(),
                &[],
                CallingConvention::C,
                false,
            )
            .variadic(true),
        )
        .unwrap();
    assert_eq!(variadic_sse_plan.canonical().vector_register_count(), 8);
    assert_eq!(
        direct_at(&variadic_sse_plan, 8),
        direct_at(&integer_plan, 6)
    );

    let asm = cc_asm(
        r#"
#include <stdint.h>
struct Pair { uint64_t integer; double floating; };
__attribute__((noinline)) void take_pair_after_integer(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e, uint64_t f, struct Pair pair) {
    asm volatile("" : : "r"(a), "r"(b), "r"(c), "r"(d), "r"(e), "r"(f), "r"(pair.integer), "x"(pair.floating));
}
__attribute__((noinline)) void take_pair_after_sse(double a, double b, double c, double d, double e, double f, double g, double h, struct Pair pair) {
    asm volatile("" : : "x"(a), "x"(b), "x"(c), "x"(d), "x"(e), "x"(f), "x"(g), "x"(h), "r"(pair.integer), "x"(pair.floating));
}
        "#,
    );
    assert!(
        asm.contains("take_pair_after_integer:") && asm.contains("take_pair_after_sse:"),
        "C compiler did not emit split aggregate probes: {asm}"
    );
    assert!(
        asm.contains("16(%rbp)") && asm.contains("24(%rbp)"),
        "C compiler did not load both stack-passed mixed aggregate pieces: {asm}"
    );
}

#[test]
fn classifies_large_values_as_memory_and_assigns_sysv_locations() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let large_ty = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(large_ty).unwrap().classes, vec![
        EightbyteClass::Memory,
        EightbyteClass::Memory,
        EightbyteClass::Memory
    ]);
    let plan = abi
        .plan(&AbiSignature::new(
            &[u64_ty; 7],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&plan, 0), vec![Gpr(0)]);
    assert!(matches!(direct_at(&plan, 6).as_slice(), [Stack { .. }]));
}

#[test]
fn jai_marker_preserves_formal_positions_without_moving_the_next_operand() {
    use jai_semantic_model::Target;
    let (mut types, aggregates) = classifier();
    let marker = types.intern(Type::Primitive(PrimitiveType::Void));
    let word = types.intern(Type::Primitive(PrimitiveType::S64));
    for target in [
        TargetSpec::linux_x86_64(),
        TargetSpec::windows_x86_64(),
        TargetSpec::of(Target::LinuxArm64),
        TargetSpec::of(Target::Wasm64),
    ] {
        let mut abi = AbiClassifier::new(&types, &aggregates, target);
        let plain = abi
            .plan(&AbiSignature::jai(&[word, word], &[word], true))
            .unwrap();
        let marked = abi
            .plan(&AbiSignature::jai(&[word, marker, word], &[word], true))
            .unwrap();
        let [first, empty, last] = marked.canonical().parameters() else {
            panic!("lost a semantic parameter")
        };
        assert_eq!(first, &plain.canonical().parameters()[0]);
        assert_eq!(last, &plain.canonical().parameters()[1]);
        assert_eq!(empty.value().ty(), marker);
        assert_eq!(empty.value().kind(), crate::ValueKind::Marker);
        assert_eq!(empty.transport(), &crate::ParameterTransport::Ignore);
        assert_eq!(
            plain.canonical().return_transport(),
            marked.canonical().return_transport()
        );
        let results = [marker, word, marker];
        let signature = AbiSignature::jai(&[], &results, true);
        for plan in [abi.plan(&signature), abi.plan_direct_calls(&signature)] {
            let plan = plan.unwrap();
            let [left, value, right] = plan.canonical().returns() else {
                panic!("lost a semantic result")
            };
            assert_eq!(left, right);
            assert_eq!(left.ty(), marker);
            assert_eq!(left.layout().size(), 0);
            assert_eq!(value.ty(), word);
        }
    }
}

#[test]
fn jai_large_result_follows_context_in_a_typed_destination() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let large_ty = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let plan = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64())
        .plan(&AbiSignature::new(
            &[],
            &[large_ty],
            CallingConvention::Jai,
            true,
        ))
        .unwrap();
    assert_eq!(plan.canonical().context().map(X64::from), Some(Gpr(0)));
    assert_eq!(sret(&plan), None);
    assert!(matches!(
        plan.canonical().return_transport(),
        crate::ReturnTransport::JaiOutputSlots(_)
    ));
    assert_eq!(output(&plan, 0), Gpr(1));
    assert_eq!(
        (
            plan.canonical().returns()[0].layout().size(),
            plan.canonical().returns()[0].layout().alignment().get()
        ),
        (24, 8)
    );
}

#[test]
fn jai_scalar_results_use_input_destinations_independent_of_return_register_budget() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    for ty in [u64_ty, f64_ty] {
        let plan = abi
            .plan(&AbiSignature::new(
                &[],
                &[ty; 3],
                CallingConvention::Jai,
                false,
            ))
            .unwrap();
        assert!(matches!(
            plan.canonical().return_transport(),
            crate::ReturnTransport::JaiOutputSlots(_)
        ));
        for (index, value) in plan.canonical().returns().iter().enumerate() {
            assert_eq!(value.ty, ty);
            assert_eq!(output(&plan, index), Gpr(index as u8));
        }
    }
}

#[test]
fn jai_mixed_results_keep_separate_source_layouts_and_destinations() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let resizable = types.intern(Type::ResizableArray { element: u64_ty });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(
            &[],
            &[u64_ty, resizable],
            CallingConvention::Jai,
            false,
        ))
        .unwrap();
    assert!(matches!(
        plan.canonical().return_transport(),
        crate::ReturnTransport::JaiOutputSlots(_)
    ));
    assert_eq!(
        (
            plan.canonical().returns()[0].layout().size(),
            plan.canonical().returns()[1].layout().size()
        ),
        (8, 40)
    );
    assert_eq!(output(&plan, 0), Gpr(0));
    assert_eq!(output(&plan, 1), Gpr(1));
}

#[test]
fn jai_aapcs64_uses_context_pointer_indirect_aggregates_and_aapcs_banks() {
    use crate::plan::{
        Aarch64V, Aarch64X, AbiPhysicalRegister, IndirectPurpose, ParameterTransport,
        ReturnTransport, TypedAbiLocation, TypedStackSlot,
    };

    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let small = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 1,
    });
    let medium = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 2,
    });
    let large = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let view = types.intern(Type::ArrayView { element: u64_ty });
    let resizable = types.intern(Type::ResizableArray { element: u64_ty });
    let parameters = [f32_ty, small, medium, large, view, resizable];
    let returns = [u64_ty, f64_ty, large];
    let mut abi = AbiClassifier::new(
        &types,
        &aggregates,
        TargetSpec::of(jai_semantic_model::Target::LinuxArm64),
    );
    let plan = abi
        .plan(&AbiSignature::jai(&parameters, &returns, true))
        .unwrap();
    let canonical = plan.canonical();
    let x = |index| {
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(Aarch64X::new(index).unwrap()))
    };
    let v = |index| {
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(Aarch64V::new(index).unwrap()))
    };

    assert_eq!(canonical.context(), Some(x(0)));
    assert_eq!(
        direct_transport(&canonical.parameters()[0]).pieces()[0].location(),
        v(0)
    );
    for (index, expected_pointer) in (1_u8..=5).map(x).enumerate() {
        let ParameterTransport::Indirect(indirect) = canonical.parameters()[index + 1].transport()
        else {
            panic!("Jai aggregate parameters are transported by address");
        };
        assert_eq!(indirect.pointer(), expected_pointer);
        assert_eq!(
            indirect.purpose(),
            if index == 4 {
                IndirectPurpose::DescriptorAlias
            } else {
                IndirectPurpose::Snapshot
            }
        );
    }
    let ReturnTransport::JaiOutputSlots(slots) = canonical.return_transport() else {
        panic!("Jai results use distinct typed output slots");
    };
    assert_eq!(
        slots
            .slots()
            .iter()
            .map(|slot| slot.pointer())
            .collect::<Vec<_>>(),
        vec![
            x(6),
            x(7),
            TypedAbiLocation::Stack(TypedStackSlot::new(0, 8, 8).unwrap()),
        ]
    );
    assert_eq!(canonical.stack_size(), 16);
    assert_eq!(canonical.convention(), CallingConvention::Jai);

    let float_parameters = [f64_ty; 9];
    let floating_pressure = AbiClassifier::new(
        &types,
        &aggregates,
        TargetSpec::of(jai_semantic_model::Target::LinuxArm64),
    )
    .plan(&AbiSignature::jai(&float_parameters, &[], false))
    .unwrap();
    for (index, parameter) in floating_pressure
        .canonical()
        .parameters()
        .iter()
        .take(8)
        .enumerate()
    {
        assert_eq!(
            direct_transport(parameter).pieces()[0].location(),
            v(index as u8)
        );
    }
    assert_eq!(
        direct_transport(&floating_pressure.canonical().parameters()[8]).pieces()[0].location(),
        TypedAbiLocation::Stack(TypedStackSlot::new(0, 8, 8).unwrap())
    );
    assert_eq!(floating_pressure.canonical().stack_size(), 16);
}

#[test]
fn jai_aapcs64_spills_i128_as_an_aligned_pair_and_continues_on_stack() {
    use crate::plan::{
        Aarch64X, AbiPhysicalRegister, CoercionPart, IndirectPurpose, ParameterTransport,
        ReturnTransport, TypedAbiLocation, TypedStackSlot,
    };

    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let large = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let parameters = [vec![u64_ty; 7], vec![u128_ty, large]].concat();
    let returns = [u64_ty];
    let plan = AbiClassifier::new(
        &types,
        &aggregates,
        TargetSpec::of(jai_semantic_model::Target::LinuxArm64),
    )
    .plan(&AbiSignature::jai(&parameters, &returns, false))
    .unwrap();
    let canonical = plan.canonical();
    let x = |index| {
        TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(Aarch64X::new(index).unwrap()))
    };
    assert_eq!(
        direct_transport(&canonical.parameters()[6]).pieces()[0].location(),
        x(6)
    );
    let i128_parts = direct_transport(&canonical.parameters()[7]).pieces();
    assert_eq!(
        i128_parts
            .iter()
            .map(|piece| piece.part())
            .collect::<Vec<_>>(),
        vec![CoercionPart::Low, CoercionPart::High]
    );
    let first_stack = TypedAbiLocation::Stack(TypedStackSlot::new(0, 16, 16).unwrap());
    assert_eq!(
        i128_parts
            .iter()
            .map(|piece| piece.location())
            .collect::<Vec<_>>(),
        vec![first_stack; 2]
    );
    let ParameterTransport::Indirect(large_argument) = canonical.parameters()[8].transport() else {
        panic!("large Jai aggregate remains an indirect snapshot");
    };
    assert_eq!(large_argument.purpose(), IndirectPurpose::Snapshot);
    assert_eq!(
        large_argument.pointer(),
        TypedAbiLocation::Stack(TypedStackSlot::new(16, 8, 8).unwrap())
    );
    let ReturnTransport::JaiOutputSlots(slots) = canonical.return_transport() else {
        panic!("Jai return uses an output slot");
    };
    assert_eq!(
        slots.slots()[0].pointer(),
        TypedAbiLocation::Stack(TypedStackSlot::new(24, 8, 8).unwrap())
    );
    assert_eq!(canonical.stack_size(), 32);
}

#[test]
fn jai_wasm64_uses_i64_pointer_indices_and_rejects_incomplete_variadic_packs() {
    use crate::plan::{
        AbiScalar, CoercionPart, IndirectPurpose, ParameterIndex, ParameterTransport,
        ReturnTransport, TypedAbiLocation,
    };

    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let small = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 1,
    });
    let medium = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 2,
    });
    let large = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let view = types.intern(Type::ArrayView { element: u64_ty });
    let resizable = types.intern(Type::ResizableArray { element: u64_ty });
    let parameters = [f32_ty, u128_ty, small, medium, large, view, resizable];
    let returns = [u64_ty, large];
    let mut abi = AbiClassifier::new(
        &types,
        &aggregates,
        TargetSpec::of(jai_semantic_model::Target::Wasm64),
    );
    let plan = abi
        .plan(&AbiSignature::jai(&parameters, &returns, true))
        .unwrap();
    let canonical = plan.canonical();
    let wasm_parameter = |index| TypedAbiLocation::WasmParameter(ParameterIndex::new(index));
    assert_eq!(canonical.context(), Some(wasm_parameter(0)));
    let ParameterTransport::Direct(float) = canonical.parameters()[0].transport() else {
        panic!("scalar parameters are direct Jai carriers");
    };
    assert_eq!(float.pieces()[0].carrier(), AbiScalar::Float32);
    assert_eq!(float.pieces()[0].location(), wasm_parameter(1));

    let ParameterTransport::Direct(i128) = canonical.parameters()[1].transport() else {
        panic!("i128 is split into its two wasm64 i64 carriers");
    };
    assert_eq!(
        i128.pieces()
            .iter()
            .map(|piece| piece.part())
            .collect::<Vec<_>>(),
        vec![CoercionPart::Low, CoercionPart::High]
    );
    assert_eq!(
        i128.pieces()
            .iter()
            .map(|piece| piece.location())
            .collect::<Vec<_>>(),
        vec![wasm_parameter(2), wasm_parameter(3)]
    );
    for (index, expected_parameter) in (4_u32..=8).enumerate() {
        let ParameterTransport::Indirect(indirect) = canonical.parameters()[index + 2].transport()
        else {
            panic!("Jai aggregate parameters are passed by pointer");
        };
        assert_eq!(indirect.pointer(), wasm_parameter(expected_parameter));
        assert_eq!(
            indirect.purpose(),
            if index == 4 {
                IndirectPurpose::DescriptorAlias
            } else {
                IndirectPurpose::Snapshot
            }
        );
    }
    let ReturnTransport::JaiOutputSlots(slots) = canonical.return_transport() else {
        panic!("Jai results use trailing output pointers");
    };
    assert_eq!(
        slots
            .slots()
            .iter()
            .map(|slot| slot.pointer())
            .collect::<Vec<_>>(),
        vec![wasm_parameter(9), wasm_parameter(10)]
    );
    assert_eq!(canonical.stack_size(), 0);

    let context_free = AbiClassifier::new(
        &types,
        &aggregates,
        TargetSpec::of(jai_semantic_model::Target::Wasm64),
    )
    .plan(&AbiSignature::jai(&[u64_ty], &[u64_ty], false))
    .unwrap();
    let ParameterTransport::Direct(context_free_parameter) =
        context_free.canonical().parameters()[0].transport()
    else {
        panic!("u64 is a direct scalar parameter");
    };
    assert_eq!(
        context_free_parameter.pieces()[0].location(),
        wasm_parameter(0)
    );
    let ReturnTransport::JaiOutputSlots(context_free_slots) =
        context_free.canonical().return_transport()
    else {
        panic!("context-free Jai result uses an output slot");
    };
    assert_eq!(context_free_slots.slots()[0].pointer(), wasm_parameter(1));

    assert!(
        AbiClassifier::new(
            &types,
            &aggregates,
            TargetSpec::of(jai_semantic_model::Target::Wasm64),
        )
        .plan(
            &AbiSignature::new(&parameters, &returns, CallingConvention::Jai, true).variadic(true),
        )
        .is_err(),
        "Jai packs must be completed before native ABI planning"
    );
}

#[test]
fn live_records_preserve_c_and_jai_transport_plans() {
    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "AbiRecordPair".into(),
        source_fingerprint: 0xABC0,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![
        (
            "integer".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "float".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    let owner = owner_with_stores(&types, &aggregates);
    let sealed = owner.snapshot();
    let compare = |target: TargetSpec, signature: &AbiSignature<'_>| {
        let sealed_plan = plan_abi(sealed.types(), sealed.aggregates(), target, signature).unwrap();
        let records_plan = AbiClassifier::from_records(owner.records(), target)
            .plan(signature)
            .unwrap();
        assert_eq!(records_plan, sealed_plan);
        records_plan
    };

    let pair_parameters = [pair_ty];
    let pair_returns = [pair_ty];
    let forced_sret =
        AbiSignature::new(&pair_parameters, &pair_returns, CallingConvention::C, false)
            .forced_sret(true);
    let plan = compare(TargetSpec::linux_x86_64(), &forced_sret);
    assert_eq!(plan.canonical().context().map(X64::from), None);
    assert_eq!(sret(&plan), Some(Gpr(0)));
    assert_eq!(direct_at(&plan, 0), vec![Gpr(1), Xmm(0)]);

    let variadic_parameters = [f64_ty; 9];
    let variadic =
        AbiSignature::new(&variadic_parameters, &[], CallingConvention::C, false).variadic(true);
    let plan = compare(TargetSpec::linux_x86_64(), &variadic);
    assert!(!matches!(
        plan.canonical().variadic(),
        crate::VariadicTransport::None
    ));
    assert_eq!(plan.canonical().vector_register_count(), 8);
    assert!(matches!(direct_at(&plan, 8).as_slice(), [Stack { .. }]));

    let variadic_fixed = [u64_ty];
    let variadic_tail = [f64_ty];
    let variadic =
        AbiSignature::c_variadic(&variadic_fixed, &variadic_tail, &[], CResultPolicy::Default)
            .unwrap();
    let plan = compare(TargetSpec::linux_x86_64(), &variadic);
    let crate::plan::VariadicTransport::NativeTail(tail) = &plan.canonical().variadic else {
        panic!("record-backed C variadic plan lost its tail");
    };
    assert_eq!(tail.fixed_parameter_count().get(), 1);
    assert_eq!(tail.promotions()[0].source_type(), f64_ty);
    assert_eq!(tail.promotions()[0].promoted_type(), f64_ty);
    assert_eq!(
        tail.promotions()[0].conversion(),
        crate::CDefaultConversion::None
    );

    let multi_returns = [u64_ty; 3];
    let multi_return = AbiSignature::new(&[], &multi_returns, CallingConvention::Jai, false);
    let plan = compare(TargetSpec::linux_x86_64(), &multi_return);
    assert!(matches!(
        plan.canonical().return_transport(),
        crate::ReturnTransport::JaiOutputSlots(_)
    ));
    assert_eq!(output(&plan, 2), Gpr(2));

    let win64 = AbiSignature::new(&pair_parameters, &pair_returns, CallingConvention::C, false);
    let plan = compare(TargetSpec::windows_x86_64(), &win64);
    assert!(matches!(
        plan.canonical().parameters()[0].transport(),
        crate::ParameterTransport::Indirect(_)
    ));
    assert_eq!(sret(&plan), Some(Gpr(0)));
}

#[test]
fn sysv_and_win64_c_and_jai_plans_are_typed() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let parameters = [u64_ty];
    let mut sysv = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let c_signature = AbiSignature::c(&parameters, &[], CResultPolicy::Default).unwrap();
    let c_plan = sysv.plan(&c_signature).unwrap();
    assert_eq!(c_plan.canonical().convention, CallingConvention::C);
    assert_eq!(direct_at(&c_plan, 0), vec![Gpr(0)]);

    let jai_signature = AbiSignature::jai(&parameters, &[], false);
    let jai_plan = sysv.plan(&jai_signature).unwrap();
    let jai = jai_plan.canonical();
    assert_eq!(jai.convention, CallingConvention::Jai);
    assert!(matches!(
        &jai.parameters[0].transport,
        crate::plan::ParameterTransport::Direct(_)
    ));

    let mut win64 = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let win64_plan = win64.plan(&c_signature).unwrap();
    assert_eq!(win64_plan.canonical().convention, CallingConvention::C);
    assert_eq!(direct_at(&win64_plan, 0), vec![Gpr(0)]);
}

#[test]
fn jai_scalar_plans_record_typed_widths_and_target_locations() {
    use crate::plan::canonical::ValueKind;
    use crate::plan::{
        AbiPhysicalRegister, AbiScalar, CoercionPart, IntegerWidth, ParameterTransport,
        TypedAbiLocation, Win64Gpr, Win64Xmm,
    };

    let (mut types, aggregates) = classifier();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
    let s16_ty = types.intern(Type::Primitive(PrimitiveType::S16));
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let s64_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: s8_ty,
        typed: true,
    });

    let sysv_parameters = [
        bool_ty, s8_ty, s16_ty, s32_ty, s64_ty, s128_ty, f32_ty, f64_ty, pointer_ty,
    ];
    let mut sysv = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let plan = sysv
        .plan(&AbiSignature::jai(&sysv_parameters, &[], false))
        .unwrap();
    let canonical = plan.canonical();
    assert_eq!(
        canonical.parameters[..8]
            .iter()
            .map(|parameter| parameter.value.kind)
            .collect::<Vec<_>>(),
        vec![
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W8)),
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W8)),
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W16)),
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W32)),
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W64)),
            ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W128)),
            ValueKind::Scalar(AbiScalar::Float32),
            ValueKind::Scalar(AbiScalar::Float64),
        ]
    );
    let ParameterTransport::Direct(wide) = &canonical.parameters[5].transport else {
        panic!("s128 must retain a direct scalar transport");
    };
    assert_eq!(wide.pieces().len(), 2);
    assert_eq!(wide.pieces()[0].part(), CoercionPart::Low);
    assert_eq!(wide.pieces()[1].part(), CoercionPart::High);
    assert_eq!(
        wide.pieces()[0].location(),
        TypedAbiLocation::Stack(crate::plan::TypedStackSlot::new(0, 16, 16).unwrap())
    );
    assert_eq!(wide.pieces()[1].location(), wide.pieces()[0].location());
    assert!(matches!(
        &canonical.parameters[8].transport,
        ParameterTransport::Direct(direct)
            if direct.pieces()[0].location()
                == TypedAbiLocation::Register(AbiPhysicalRegister::SysVGpr(
                    crate::plan::SysVGpr::new(5).unwrap()
                ))
    ));

    let win64_parameters = [f32_ty, s64_ty, f64_ty, s128_ty, bool_ty];
    let mut win64 = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = win64
        .plan(&AbiSignature::jai(&win64_parameters, &[], false))
        .unwrap();
    let canonical = plan.canonical();
    let ParameterTransport::Direct(fixed_float) = &canonical.parameters[0].transport else {
        panic!("float parameter must remain direct");
    };
    assert_eq!(
        fixed_float.pieces()[0].location(),
        TypedAbiLocation::Register(AbiPhysicalRegister::Win64Xmm(Win64Xmm::new(0).unwrap()))
    );
    let ParameterTransport::Direct(wide) = &canonical.parameters[3].transport else {
        panic!("s128 parameter must remain a split scalar");
    };
    assert_eq!(
        wide.pieces()
            .iter()
            .map(|piece| piece.location())
            .collect::<Vec<_>>(),
        vec![
            TypedAbiLocation::Register(AbiPhysicalRegister::Win64Gpr(Win64Gpr::new(3).unwrap())),
            TypedAbiLocation::Stack(crate::plan::TypedStackSlot::new(32, 8, 8).unwrap()),
        ]
    );
    assert_eq!(direct_at(&plan, 4), [Stack {
        offset: 40,
        size: 8,
        align: 8,
    }]);
}

#[test]
fn matches_sysv_c_aggregate_returns_to_clang_return_shapes() {
    let ir = clang_ir(
        r#"
#include <stdint.h>
struct IntegerPair { uint64_t a, b; };
struct FloatPair { double a, b; };
struct MixedPair { uint64_t i; double f; };
struct IntegerPair return_integer_pair(void) { return (struct IntegerPair){1, 2}; }
struct FloatPair return_float_pair(void) { return (struct FloatPair){1, 2}; }
struct MixedPair return_mixed_pair(void) { return (struct MixedPair){1, 2}; }
"#,
    );
    assert!(
        ir.lines()
            .any(|line| line.contains("{ i64, i64 } @return_integer_pair()")),
        "unexpected integer-pair return ABI: {ir}"
    );
    assert!(
        ir.lines()
            .any(|line| line.contains("{ double, double } @return_float_pair()")),
        "unexpected float-pair return ABI: {ir}"
    );
    assert!(
        ir.lines()
            .any(|line| line.contains("{ i64, double } @return_mixed_pair()")),
        "unexpected mixed-pair return ABI: {ir}"
    );

    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));

    for (name, fields, registers) in [
        ("IntegerPair", vec![u64_ty, u64_ty], vec![Gpr(0), Gpr(1)]),
        ("FloatPair", vec![f64_ty, f64_ty], vec![Xmm(0), Xmm(1)]),
        ("MixedPair", vec![u64_ty, f64_ty], vec![Gpr(0), Xmm(0)]),
    ] {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 901,
        });
        let ty = types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        aggregates.get_mut(definition).unwrap().publish_test_fields(
            fields
                .into_iter()
                .enumerate()
                .map(|(index, ty)| {
                    (
                        format!("field_{index}"),
                        jai_semantic_model::test_fixtures::default_field(ty),
                        Vec::new(),
                    )
                })
                .collect(),
        );
        let plan = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64())
            .plan(&AbiSignature::new(&[], &[ty], CallingConvention::C, false))
            .unwrap();
        assert_eq!(direct_result(&plan), registers);
    }
}

#[test]
fn c_plans_reject_context_and_multiple_results() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    for target in [TargetSpec::linux_x86_64(), TargetSpec::windows_x86_64()] {
        let mut abi = AbiClassifier::new(&types, &aggregates, target);
        let context = AbiSignature::new(&[], &[], CallingConvention::C, true);
        assert!(
            matches!(abi.plan(&context), Err(AbiError::InvalidPlan(message)) if message.contains("Context"))
        );
        for returns in [&[u64_ty, u64_ty][..], &[f64_ty, f64_ty][..]] {
            let multiple = AbiSignature::new(&[], returns, CallingConvention::C, false);
            assert!(
                matches!(abi.plan(&multiple), Err(AbiError::InvalidPlan(message)) if message.contains("at most one logical result"))
            );
        }
        let forced_void =
            AbiSignature::new(&[], &[], CallingConvention::C, false).forced_sret(true);
        assert!(
            matches!(abi.plan(&forced_void), Err(AbiError::InvalidPlan(message)) if message.contains("sret policy requires one logical result"))
        );
    }
}

#[test]
fn jai_output_destinations_spill_at_the_target_input_budget() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    for (target, budget, stack_base) in [
        (TargetSpec::linux_x86_64(), 6, 0),
        (TargetSpec::of(jai_semantic_model::Target::MacosX64), 6, 0),
        (TargetSpec::windows_x86_64(), 4, 32),
    ] {
        let target_abi = target.abi();
        let plan = AbiClassifier::new(&types, &aggregates, target)
            .plan(&AbiSignature::new(
                &[u64_ty],
                &[u64_ty; 8],
                CallingConvention::Jai,
                true,
            ))
            .unwrap();
        assert!(matches!(
            plan.canonical().return_transport(),
            crate::ReturnTransport::JaiOutputSlots(_)
        ));
        assert_eq!(plan.canonical().context().map(X64::from), Some(Gpr(0)));
        let canonical = plan.canonical();
        assert_eq!(
            canonical.context,
            Some(crate::plan::TypedAbiLocation::Register(match target_abi {
                jai_semantic_model::TargetAbi::SysV => {
                    crate::plan::AbiPhysicalRegister::SysVGpr(crate::plan::SysVGpr::new(0).unwrap())
                },
                jai_semantic_model::TargetAbi::Win64 => {
                    crate::plan::AbiPhysicalRegister::Win64Gpr(
                        crate::plan::Win64Gpr::new(0).unwrap(),
                    )
                },
                jai_semantic_model::TargetAbi::Aapcs64
                | jai_semantic_model::TargetAbi::WindowsArm64
                | jai_semantic_model::TargetAbi::DarwinArm64
                | jai_semantic_model::TargetAbi::Wasm => {
                    unreachable!("these fixtures only exercise x64 targets")
                },
            }))
        );
        let crate::plan::ReturnTransport::JaiOutputSlots(output_slots) =
            &canonical.return_transport
        else {
            panic!("Jai result list must use typed output slots");
        };
        assert_eq!(output_slots.slots().len(), 8);
        for (index, slot) in output_slots.slots().iter().enumerate() {
            let ordinal = index + 2;
            let expected = if ordinal < budget {
                Gpr(ordinal as u8)
            } else {
                Stack {
                    offset: stack_base + (ordinal - budget) as u64 * 8,
                    size: 8,
                    align: 8,
                }
            };
            assert_eq!(X64::from(slot.pointer()), expected);
            assert_eq!(output_slots.slots()[index].result(), u64_ty);
        }
    }
}

#[test]
fn forced_cpp_non_pod_return_uses_sret_even_when_sysv_payload_fits_registers() {
    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "CppPair".into(),
        source_fingerprint: 901,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let direct = abi
        .plan(&AbiSignature::new(
            &[],
            &[pair_ty],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(sret(&direct), None);
    let forced = abi
        .plan(&AbiSignature::new(&[], &[pair_ty], CallingConvention::C, false).forced_sret(true))
        .unwrap();
    assert_eq!(sret(&forced), Some(Gpr(0)));
}

#[test]
fn variadic_plan_records_sysv_vector_register_count() {
    let (mut types, aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(&[f64_ty; 9], &[], CallingConvention::C, false).variadic(true))
        .unwrap();
    assert_eq!(plan.canonical().vector_register_count(), 8);
    assert!(matches!(direct_at(&plan, 8).as_slice(), [Stack { .. }]));
    assert!(!matches!(
        plan.canonical().variadic(),
        crate::VariadicTransport::None
    ));
}

#[test]
fn c_variadic_plan_retains_fixed_boundary_and_each_promotion() {
    use crate::{CDefaultConversion, VariadicTransport};

    let (mut types, aggregates) = classifier();
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
    let u16_ty = types.intern(Type::Primitive(PrimitiveType::U16));
    let s16_ty = types.intern(Type::Primitive(PrimitiveType::S16));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let fixed = [s32_ty];
    let actual_tail = [bool_ty, u8_ty, s8_ty, u16_ty, s16_ty, f32_ty, f64_ty];

    for target in [TargetSpec::linux_x86_64(), TargetSpec::windows_x86_64()] {
        let mut abi = AbiClassifier::new(&types, &aggregates, target);
        let signature =
            AbiSignature::c_variadic(&fixed, &actual_tail, &[], CResultPolicy::Default).unwrap();
        let plan = abi.plan(&signature).unwrap();
        let canonical = plan.canonical();
        let VariadicTransport::NativeTail(native_tail) = &canonical.variadic else {
            panic!("native C variadic plan must retain its tail");
        };
        assert_eq!(native_tail.fixed_parameter_count().get(), 1);
        assert_eq!(native_tail.promotions().len(), actual_tail.len());
        let expected = [
            (bool_ty, s32_ty, CDefaultConversion::IntegerToS32 {
                source_bits: 1,
                signed: false,
            }),
            (u8_ty, s32_ty, CDefaultConversion::IntegerToS32 {
                source_bits: 8,
                signed: false,
            }),
            (s8_ty, s32_ty, CDefaultConversion::IntegerToS32 {
                source_bits: 8,
                signed: true,
            }),
            (u16_ty, s32_ty, CDefaultConversion::IntegerToS32 {
                source_bits: 16,
                signed: false,
            }),
            (s16_ty, s32_ty, CDefaultConversion::IntegerToS32 {
                source_bits: 16,
                signed: true,
            }),
            (f32_ty, f64_ty, CDefaultConversion::F32ToF64),
            (f64_ty, f64_ty, CDefaultConversion::None),
        ];
        for (index, ((source, promoted, conversion), recorded)) in expected
            .into_iter()
            .zip(native_tail.promotions())
            .enumerate()
        {
            assert_eq!(recorded.source_type(), source, "tail argument {index}");
            assert_eq!(recorded.promoted_type(), promoted, "tail argument {index}");
            assert_eq!(recorded.conversion(), conversion, "tail argument {index}");
            assert_eq!(
                canonical.parameters[index + fixed.len()].value.ty,
                promoted,
                "tail argument {index}"
            );
        }
    }
}

#[test]
fn variadic_call_plan_counts_concrete_sse_arguments() {
    let (mut types, aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(&[f64_ty], &[], CallingConvention::C, false).variadic(true))
        .unwrap();
    assert_eq!(plan.canonical().vector_register_count(), 1);
    assert_eq!(direct_at(&plan, 0), vec![Xmm(0)]);
}

#[test]
fn win64_uses_four_slots_and_shadow_space() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(
            &[u64_ty, f64_ty, u64_ty, f64_ty, u64_ty],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(direct_at(&plan, 0), vec![Gpr(0)]);
    assert_eq!(direct_at(&plan, 1), vec![Xmm(1)]);
    assert!(matches!(direct_at(&plan, 4).as_slice(), [Stack {
        offset: 32,
        ..
    }]));
    assert_eq!(plan.canonical().stack_size(), 48);
}

#[test]
fn win64_typed_plan_matches_variadic_mirrors_and_sret_echo_assembly() {
    let source = r#"
typedef unsigned int u32;
typedef unsigned long long u64;
struct Triple { u64 a, b, c; };
extern void variadic(float fixed_float, int fixed_integer, ...);
__declspec(noinline) void call_variadic(float x, int y) {
    variadic(x, y, 3.0f, 4.0);
}
__declspec(noinline) struct Triple echo_triple(struct Triple value) {
    return value;
}
"#;
    let assembly = clang_win64_asm(source);
    let variadic_body = assembly
        .split("call_variadic:")
        .nth(1)
        .and_then(|body| body.split(".seh_endproc").next())
        .expect("Clang emitted the variadic call");
    for register in ["%rcx", "%r8", "%r9"] {
        assert!(
            variadic_body.lines().any(|line| {
                line.contains("movq") && line.contains("%xmm") && line.contains(register)
            }),
            "Win64 variadic floating-point mirror for {register} is missing: {variadic_body}"
        );
    }
    let sret_body = assembly
        .split("echo_triple:")
        .nth(1)
        .and_then(|body| body.split(".seh_endproc").next())
        .expect("Clang emitted the sret function");
    assert!(
        sret_body
            .lines()
            .any(|line| line.contains("movq\t%rcx, %rax")),
        "Win64 sret pointer is not echoed in RAX: {sret_body}"
    );

    let (mut types, aggregates) = classifier();
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let fixed = [f32_ty, s32_ty];
    let tail = [f64_ty, f64_ty];
    let signature = AbiSignature::c_variadic(&fixed, &tail, &[], CResultPolicy::Default).unwrap();
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = abi.plan(&signature).unwrap();
    let canonical = plan.canonical();
    let crate::plan::VariadicTransport::NativeTail(native_tail) = &canonical.variadic else {
        panic!("Win64 variadic call has no native-tail transport");
    };
    assert_eq!(native_tail.fixed_parameter_count().get(), 2);
    assert_eq!(native_tail.win64_float_mirrors(), [
        crate::plan::ParameterIndex::new(0),
        crate::plan::ParameterIndex::new(2),
        crate::plan::ParameterIndex::new(3),
    ]);
    assert!(matches!(
        &canonical.parameters[0].transport,
        crate::plan::ParameterTransport::Direct(direct)
            if direct.pieces()[0].location()
                == crate::plan::TypedAbiLocation::Register(
                    crate::plan::AbiPhysicalRegister::Win64Xmm(
                        crate::plan::Win64Xmm::new(0).unwrap()
                    )
                )
    ));
}

#[test]
fn win64_passes_memory_aggregates_by_pointer_and_accounts_for_sret() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let large_ty = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(
            &[large_ty, u64_ty, u64_ty, u64_ty, u64_ty],
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(indirect_at(&plan, 0), Gpr(0));
    assert_eq!(direct_at(&plan, 4), [Stack {
        offset: 32,
        size: 8,
        align: 8
    }]);
    assert_eq!(plan.canonical().stack_size(), 48);

    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(
            &[large_ty],
            &[large_ty],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    assert_eq!(sret(&plan), Some(Gpr(0)));
    assert_eq!(indirect_at(&plan, 0), Gpr(1));
}

#[test]
fn win64_24_byte_memory_argument_after_four_exhausted_slots_matches_clang() {
    let Some(ir) = clang_win64_ir(
        r#"
typedef unsigned long long u64;
struct Triple { u64 a; u64 b; u64 c; };
__attribute__((noinline)) void take(u64 a, u64 b, u64 c, u64 d, struct Triple t) {
    volatile u64 sink = a + b + c + d + t.a + t.b + t.c;
    (void)sink;
}
"#,
    ) else {
        return;
    };
    assert!(
        ir.lines().any(|line| line
            .contains("@take(i64 noundef %0, i64 noundef %1, i64 noundef %2, i64 noundef %3, ptr")),
        "Clang did not pass the exhausted Win64 aggregate by pointer: {ir}"
    );

    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let large_ty = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let mut parameters = vec![u64_ty; 4];
    parameters.push(large_ty);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    let plan = abi
        .plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap();
    let aggregate = indirect_at(&plan, 4);
    assert_eq!(aggregate, Stack {
        offset: 32,
        size: 8,
        align: 8
    });
    assert_eq!(plan.canonical().stack_size(), 48);
}

/// A two-eightbyte aggregate takes registers only when both eightbytes fit.
/// One register short, it goes whole to the stack, where clang passes it
/// `byval`, and the scalar after it takes the register it left.
#[test]
fn pair_one_register_short_passes_whole_on_the_stack_and_leaves_its_register() {
    let ir = clang_ir(
        r#"
#include <stdint.h>
struct IntegerPair { uint64_t a, b; };
struct FloatPair { double a, b; };
uint64_t integer_fits(uint64_t a, uint64_t b, uint64_t c, uint64_t d, struct IntegerPair pair) { return pair.b; }
uint64_t integer_short(uint64_t a, uint64_t b, uint64_t c, uint64_t d, uint64_t e, struct IntegerPair pair, uint64_t last) { return pair.b + last; }
double float_fits(double a, double b, double c, double d, double e, double f, struct FloatPair pair) { return pair.b; }
double float_short(double a, double b, double c, double d, double e, double f, double g, struct FloatPair pair, double last) { return pair.b + last; }
"#,
    );
    let definition = |name: &str| {
        ir.lines()
            .find(|line| line.starts_with("define") && line.contains(&format!("@{name}(")))
            .unwrap_or_else(|| panic!("clang emitted no {name}: {ir}"))
    };
    for (name, byval) in [
        ("integer_fits", false),
        ("integer_short", true),
        ("float_fits", false),
        ("float_short", true),
    ] {
        assert_eq!(
            definition(name).contains("byval"),
            byval,
            "{}",
            definition(name)
        );
    }

    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut pair = |name: &str, fingerprint, member| {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates.get_mut(definition).unwrap().publish_test_fields(
            ["a", "b"]
                .into_iter()
                .map(|name| {
                    (
                        name.into(),
                        jai_semantic_model::test_fixtures::default_field(member),
                        Vec::new(),
                    )
                })
                .collect(),
        );
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    };
    let integer_pair = pair("IntegerPair", 1301, u64_ty);
    let float_pair = pair("FloatPair", 1302, f64_ty);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let mut plan = |parameters: Vec<TypeId>| {
        abi.plan(&AbiSignature::new(
            &parameters,
            &[],
            CallingConvention::C,
            false,
        ))
        .unwrap()
    };
    let whole_pair_slot = [Stack {
        offset: 0,
        size: 16,
        align: 8,
    }];

    let integer_fits = plan([vec![u64_ty; 4], vec![integer_pair]].concat());
    assert_eq!(direct_at(&integer_fits, 4), vec![Gpr(4), Gpr(5)]);
    let integer_short = plan([vec![u64_ty; 5], vec![integer_pair, u64_ty]].concat());
    assert_eq!(direct_at(&integer_short, 5), whole_pair_slot);
    assert_eq!(direct_at(&integer_short, 6), vec![Gpr(5)]);
    assert_eq!(integer_short.canonical().stack_size(), 16);

    let float_fits = plan([vec![f64_ty; 6], vec![float_pair]].concat());
    assert_eq!(direct_at(&float_fits, 6), vec![Xmm(6), Xmm(7)]);
    let float_short = plan([vec![f64_ty; 7], vec![float_pair, f64_ty]].concat());
    assert_eq!(direct_at(&float_short, 7), whole_pair_slot);
    assert_eq!(direct_at(&float_short, 8), vec![Xmm(7)]);
    assert_eq!(float_short.canonical().stack_size(), 16);
    assert_eq!(float_short.canonical().vector_register_count(), 0);
}

/// C has one logical result; Jai results use separate destination pointers.
#[test]
fn c_rejects_multiple_results_while_jai_uses_output_slots() {
    let (mut types, aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert!(matches!(
        abi.plan(&AbiSignature::new(
            &[],
            &[u64_ty; 3],
            CallingConvention::C,
            false
        )),
        Err(AbiError::InvalidPlan(message)) if message.contains("at most one logical result")
    ));
    let destinations = abi
        .plan(&AbiSignature::new(
            &[],
            &[u64_ty; 3],
            CallingConvention::Jai,
            false,
        ))
        .unwrap();
    assert!(
        matches!(destinations.canonical().return_transport(), crate::ReturnTransport::JaiOutputSlots(s) if s.slots().len() == 3)
    );
}

#[test]
fn private_snapshots_preserve_typed_lanes_or_keep_the_copy() {
    use jai_semantic_model::Target;
    use jai_semantic_model::test_fixtures::default_field;

    use crate::{AbiScalar, IntegerWidth, ParameterTransport, TypedAbiLocation};

    let (mut types, mut aggregates) = classifier();
    let [flag, int, float, text] = [
        PrimitiveType::Bool,
        PrimitiveType::S64,
        PrimitiveType::F64,
        PrimitiveType::String,
    ]
    .map(|ty| types.intern(Type::Primitive(ty)));
    let mut record = |kind, name: &str, fingerprint, ty| {
        let definition = aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(vec![
                ("a".into(), default_field(ty), Vec::new()),
                ("b".into(), default_field(float), Vec::new()),
            ]);
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    };
    let pair = record(AggregateKind::Struct, "Pair", 1, int);
    let padded = record(AggregateKind::Struct, "Padded", 2, flag);
    let union = record(AggregateKind::Union, "Alternatives", 3, int);
    let view = types.intern(Type::ArrayView { element: flag });
    let dynamic = types.intern(Type::ResizableArray { element: flag });
    let [empty, one, two, three] = [0, 1, 2, 3].map(|length| {
        types.intern(Type::FixedArray {
            element: flag,
            length,
        })
    });
    let wrapped = types.intern(Type::FixedArray {
        element: pair,
        length: 1,
    });
    let wide = types.intern(Type::Primitive(PrimitiveType::S128));
    let wide = types.intern(Type::FixedArray {
        element: wide,
        length: 1,
    });
    let word = AbiScalar::Integer(IntegerWidth::W64);
    let byte = AbiScalar::Integer(IntegerWidth::W8);
    for (target, registers) in [
        (Target::LinuxX64, 6),
        (Target::WindowsX64, 4),
        (Target::LinuxArm64, 8),
        (Target::WindowsArm64, 8),
        (Target::MacosArm64, 8),
        (Target::MacosX64, 6),
        (Target::Wasm64, 0),
    ] {
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::of(target));
        for (ty, expected) in [
            (view, &[word, AbiScalar::Pointer][..]),
            (text, &[word, AbiScalar::Pointer]),
            (pair, &[word, AbiScalar::Float64]),
            (wrapped, &[word, AbiScalar::Float64]),
            (one, &[byte]),
            (two, &[byte, byte]),
        ] {
            let results = [ty];
            let signature = AbiSignature::jai(&[], &results, false);
            let wire = abi.plan(&signature).unwrap();
            let direct = abi.plan_direct_calls(&signature).unwrap();
            if target == Target::Wasm64 && expected.len() > 1 {
                assert_eq!(wire, direct);
            } else {
                assert!(matches!(
                    wire.canonical().return_transport(),
                    crate::ReturnTransport::JaiOutputSlots(_)
                ));
                let crate::ReturnTransport::Direct(result) = direct.canonical().return_transport()
                else {
                    panic!("expected direct snapshot result");
                };
                assert!(
                    result
                        .pieces()
                        .iter()
                        .map(|p| p.carrier())
                        .eq(expected.iter().copied())
                );
            }
            let parameters = [ty, int];
            let signature = AbiSignature::jai(&parameters, &[], true);
            let wire = abi.plan(&signature).unwrap();
            assert!(matches!(
                wire.canonical().parameters()[0].transport(),
                ParameterTransport::Indirect(_)
            ));
            let private = abi.plan_direct_calls(&signature).unwrap();
            let pieces = direct_transport(&private.canonical().parameters()[0]).pieces();
            assert!(
                pieces
                    .iter()
                    .map(|p| p.carrier())
                    .eq(expected.iter().copied())
            );
            assert!(
                pieces
                    .iter()
                    .all(|p| !matches!(p.location(), TypedAbiLocation::Stack(_)))
            );
        }
        let rejected = [dynamic, empty, padded, union, three, wide];
        let signature = AbiSignature::jai(&rejected, &[], false);
        assert_eq!(
            abi.plan_direct_calls(&signature).unwrap(),
            abi.plan(&signature).unwrap()
        );
        if matches!(
            target,
            Target::LinuxArm64 | Target::WindowsArm64 | Target::MacosArm64
        ) {
            let mut fp_full = vec![int; 7];
            fp_full.extend([float; 8]);
            fp_full.extend([pair, int]);
            let signature = AbiSignature::jai(&fp_full, &[], false);
            assert_eq!(
                abi.plan_direct_calls(&signature).unwrap(),
                abi.plan(&signature).unwrap()
            );
        }
        if registers > 0 {
            // Exactly one register left: a failed two-lane reservation cannot consume it.
            let mut parameters = vec![int; registers - 1];
            parameters.extend([view, int]);
            let signature = AbiSignature::jai(&parameters, &[], false);
            assert_eq!(
                abi.plan_direct_calls(&signature).unwrap(),
                abi.plan(&signature).unwrap()
            );
        }
    }
}

#[test]
fn private_result_is_not_a_hidden_argument() {
    use PrimitiveType::{Bool, F32, F64, S8, S64, S128, String, U16};
    use jai_semantic_model::Target;

    use crate::{AbiScalar, Extension, IntegerWidth, ReturnTransport, TypedAbiLocation};

    let (mut types, aggregates) = classifier();
    let [boolean, byte, word, int, float, double, wide, string] =
        [Bool, S8, U16, S64, F32, F64, S128, String].map(|ty| types.intern(Type::Primitive(ty)));
    let pointer = types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    for (target, registers) in [
        (Target::LinuxX64, 6),
        (Target::WindowsX64, 4),
        (Target::LinuxArm64, 8),
        (Target::WindowsArm64, 8),
        (Target::MacosArm64, 8),
        (Target::MacosX64, 6),
        (Target::Wasm64, 4),
    ] {
        let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::of(target));
        let parameters = vec![int; registers - 1];
        for (ty, scalar) in [
            (boolean, AbiScalar::Integer(IntegerWidth::W1)),
            (byte, AbiScalar::Integer(IntegerWidth::W8)),
            (word, AbiScalar::Integer(IntegerWidth::W16)),
            (int, AbiScalar::Integer(IntegerWidth::W64)),
            (float, AbiScalar::Float32),
            (double, AbiScalar::Float64),
            (pointer, AbiScalar::Pointer),
        ] {
            let results = [ty];
            let signature = AbiSignature::jai(&parameters, &results, true);
            let wire = classifier.plan(&signature).unwrap();
            let private = classifier.plan_direct_calls(&signature).unwrap();
            assert_eq!(wire.operands().count(), registers + 1);
            assert_eq!(private.operands().count(), registers);
            assert_eq!(
                wire.canonical().parameters(),
                private.canonical().parameters()
            );
            assert!(matches!(
                wire.canonical().return_transport(),
                ReturnTransport::JaiOutputSlots(_)
            ));
            let ReturnTransport::Direct(direct) = private.canonical().return_transport() else {
                panic!("expected direct result")
            };
            let [piece] = direct.pieces() else {
                panic!("expected one carrier")
            };
            assert_eq!(piece.carrier(), scalar);
            assert_eq!(piece.extension(), Extension::None);
            if target == Target::Wasm64 {
                assert_eq!(piece.location(), TypedAbiLocation::WasmResult);
            } else {
                assert!(matches!(piece.location(), TypedAbiLocation::Register(_)));
                assert!(private.canonical().stack_size() < wire.canonical().stack_size());
            }
        }
        for results in [&[][..], &[wide], &[int, boolean, int], &[boolean, wide], &[
            string, boolean,
        ]] {
            let signature = AbiSignature::jai(&parameters, results, false);
            assert_eq!(
                classifier.plan(&signature).unwrap(),
                classifier.plan_direct_calls(&signature).unwrap()
            );
        }
    }
}

#[test]
fn private_scalar_pairs_use_independent_result_banks() {
    use jai_semantic_model::Target;

    use crate::RegisterClass::{FloatingPoint, GeneralPurpose};
    use crate::{AbiScalar, IntegerWidth, ReturnTransport, TypedAbiLocation, ValueKind};

    let (mut types, aggregates) = classifier();
    let [boolean, int, float] = [PrimitiveType::Bool, PrimitiveType::S64, PrimitiveType::F64]
        .map(|ty| types.intern(Type::Primitive(ty)));
    let pointer = types.intern(Type::Pointer {
        pointee: int,
        typed: true,
    });
    for target in [
        Target::LinuxX64,
        Target::WindowsX64,
        Target::LinuxArm64,
        Target::WindowsArm64,
        Target::Wasm64,
    ] {
        let spec = TargetSpec::of(target);
        let mut classifier = AbiClassifier::new(&types, &aggregates, spec);
        for (results, first, second, index) in [
            ([int, boolean], GeneralPurpose, GeneralPurpose, 1),
            ([pointer, float], GeneralPurpose, FloatingPoint, 0),
            ([float, int], FloatingPoint, GeneralPurpose, 0),
            ([float, float], FloatingPoint, FloatingPoint, 1),
        ] {
            let parameters = [int; 7];
            let signature = AbiSignature::jai(&parameters, &results, true);
            let wire = classifier.plan(&signature).unwrap();
            let private = classifier.plan_direct_calls(&signature).unwrap();
            assert!(matches!(
                wire.canonical().return_transport(),
                ReturnTransport::JaiOutputSlots(_)
            ));
            if target == Target::Wasm64 {
                assert_eq!(wire, private);
                continue;
            }
            let plan = private.canonical();
            assert_eq!(plan.operands().count(), 8);
            assert_eq!(plan.parameters(), wire.canonical().parameters());
            assert!(plan.stack_size() < wire.canonical().stack_size());
            assert_eq!(
                plan.return_transport(),
                &ReturnTransport::JaiScalarPair([
                    TypedAbiLocation::register(spec.abi(), first, 0).unwrap(),
                    TypedAbiLocation::register(spec.abi(), second, index).unwrap(),
                ])
            );
            if results[1] == boolean {
                assert_eq!(
                    plan.returns()[1].kind(),
                    ValueKind::Scalar(AbiScalar::Integer(IntegerWidth::W1))
                );
            }
            if results[0] == pointer {
                assert_eq!(
                    plan.returns()[0].kind(),
                    ValueKind::Scalar(AbiScalar::Pointer)
                );
            }
        }
    }
}

#[test]
fn jai_markers_preserve_result_ordinals_without_changing_payload_transport() {
    use jai_semantic_model::Target;

    use crate::{AbiOperandRole, ReturnTransport, ValueKind};

    let (mut types, aggregates) = classifier();
    let [marker, flag, word] = [PrimitiveType::Void, PrimitiveType::Bool, PrimitiveType::S64]
        .map(|ty| types.intern(Type::Primitive(ty)));
    let token = types.intern(Type::Distinct {
        name: "Token".into(),
        nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
        underlying: marker,
        variant_flags: Type::DISTINCT_VARIANT,
    });
    let empty = types.intern(Type::FixedArray {
        element: word,
        length: 0,
    });
    let record = types.intern(Type::FixedArray {
        element: word,
        length: 1,
    });
    let args = [word; 8];
    assert!(AbiSignature::c(&[], &[marker, word], CResultPolicy::Default).is_err());
    type Case<'a> = (&'a [TypeId], &'a [TypeId], &'a [usize]);
    let cases: &[Case<'_>] = &[
        (&[marker, token], &[], &[]),
        (&[token, flag, marker], &[flag], &[1]),
        (&[marker, record], &[record], &[1]),
        (&[marker, word, token, flag], &[word, flag], &[1, 3]),
        (&[word, token, word, marker], &[word, word], &[0, 2]),
        (&[token, empty], &[empty], &[1]),
        (
            &[marker, flag, token, word, empty, word, marker],
            &[flag, word, empty, word],
            &[1, 3, 4, 5],
        ),
    ];
    for target in [
        Target::LinuxX64,
        Target::WindowsX64,
        Target::MacosX64,
        Target::LinuxArm64,
        Target::WindowsArm64,
        Target::MacosArm64,
        Target::Wasm64,
    ] {
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::of(target));
        for &(logical, payloads, ordinals) in cases {
            let marked = AbiSignature::jai(&args, logical, true);
            let plain = AbiSignature::jai(&args, payloads, true);
            for (marked, plain) in [
                (abi.plan(&marked), abi.plan(&plain)),
                (
                    abi.plan_direct_calls(&marked),
                    abi.plan_direct_calls(&plain),
                ),
            ] {
                let (marked, plain) = (marked.unwrap(), plain.unwrap());
                let (plan, reference) = (marked.canonical(), plain.canonical());
                assert!(
                    plan.returns()
                        .iter()
                        .map(|value| value.ty())
                        .eq(logical.iter().copied())
                );
                assert!(
                    plan.result_payloads().eq(ordinals
                        .iter()
                        .copied()
                        .zip(reference.returns().iter().copied()))
                );
                assert_eq!(plan.return_transport(), reference.return_transport());
                assert_eq!(plan.stack_size(), reference.stack_size());
                let destinations = plan.operands().filter_map(|role| match role {
                    AbiOperandRole::Result(index) => Some(index),
                    _ => None,
                });
                let expected =
                    if matches!(plan.return_transport(), ReturnTransport::JaiOutputSlots(_)) {
                        ordinals
                    } else {
                        &[]
                    };
                assert!(destinations.eq(expected.iter().copied()));
                if payloads.is_empty() {
                    assert_eq!(plan.return_transport(), &ReturnTransport::Void);
                    assert!(
                        plan.returns()
                            .iter()
                            .all(|value| value.kind() == ValueKind::Marker)
                    );
                }
                if payloads == [empty] {
                    assert!(matches!(
                        plan.return_transport(),
                        ReturnTransport::JaiOutputSlots(_)
                    ));
                }
            }
        }
    }
}
