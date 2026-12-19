use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
use jai_semantic_model::{AggregateKey, AggregateMemberLayout, UnionTag};

use super::*;
use crate::plan::{
    AbiScalar, ByteOffset, CoercionField, CoercionPart, CoercionShape, IntegerWidth,
};
use crate::test_support::{cc_asm, clang_ir, classifier, owner_with_stores};

#[test]
fn agrees_with_clang_on_direct_and_memory_sysv_shapes() {
    let source = r#"
#include <stdint.h>
struct Pair { uint64_t i; double f; };
struct FloatPair { double a; double b; };
struct Triple { uint64_t a; uint64_t b; uint64_t c; };
__attribute__((noinline)) void probe(struct Pair p, struct FloatPair fp, struct Triple t, double d) {
    asm volatile(" # %0 %1 %2 %3 %4 %5 %6 %7" : : "r"(p.i), "x"(p.f), "x"(fp.a), "x"(fp.b), "r"(t.a), "r"(t.b), "r"(t.c), "x"(d));
}

struct Pair return_pair(void) { struct Pair x = {1, 2}; return x; }
struct Triple return_triple(void) { struct Triple x = {1, 2, 3}; return x; }
"#;
    let ir = clang_ir(source);

    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 101,
    });
    let float_pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "FloatPair".into(),
        source_fingerprint: 102,
    });
    let triple = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Triple".into(),
        source_fingerprint: 103,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    let float_pair_ty = types.intern(Type::Aggregate {
        definition: float_pair,
        arguments: Vec::new(),
    });
    let triple_ty = types.intern(Type::Aggregate {
        definition: triple,
        arguments: Vec::new(),
    });
    for (name, members) in [
        ("Pair", vec![
            (
                "i".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "f".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]),
        ("FloatPair", vec![
            (
                "a".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
            (
                "b".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]),
        ("Triple", vec![
            (
                "a".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "b".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "c".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
        ]),
    ] {
        let aggregate = match name {
            "Pair" => pair,
            "FloatPair" => float_pair,
            "Triple" => triple,
            _ => unreachable!(),
        };
        aggregates
            .get_mut(aggregate)
            .unwrap()
            .publish_test_fields(members);
    }
    let target = TargetSpec::linux_x86_64();
    let mut abi = AbiClassifier::new(&types, &aggregates, target);
    let pair_classification = abi.classify_type(pair_ty).unwrap();
    assert_eq!(pair_classification.classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Sse
    ]);
    let float_pair_classification = abi.classify_type(float_pair_ty).unwrap();
    assert_eq!(float_pair_classification.classes, vec![
        EightbyteClass::Sse,
        EightbyteClass::Sse
    ]);
    let triple_classification = abi.classify_type(triple_ty).unwrap();
    assert_eq!(triple_classification.classes, vec![
        EightbyteClass::Memory,
        EightbyteClass::Memory,
        EightbyteClass::Memory
    ]);
    let records_owner = owner_with_stores(&types, &aggregates);
    let mut records_abi = AbiClassifier::from_records(records_owner.records(), target);
    assert_eq!(
        records_abi.classify_type(pair_ty).unwrap(),
        pair_classification
    );
    assert_eq!(
        records_abi.classify_type(float_pair_ty).unwrap(),
        float_pair_classification
    );
    assert_eq!(
        records_abi.classify_type(triple_ty).unwrap(),
        triple_classification
    );
    assert!(
        ir.lines().any(|line| line.contains(
            "@probe(i64 %0, double %1, double %2, double %3, ptr noundef byval(%struct.Triple)"
        )),
        "unexpected probe ABI: {ir}"
    );
    assert!(
        ir.lines()
            .any(|line| line.contains("{ i64, double } @return_pair()")),
        "unexpected pair return ABI: {ir}"
    );
    assert!(
        ir.lines().any(|line| line.contains("sret(%struct.Triple)")),
        "unexpected memory return ABI: {ir}"
    );
    let asm = cc_asm(source);
    for register in ["%rdi", "%xmm0", "%xmm1", "%xmm2", "%xmm3"] {
        assert!(
            asm.contains(register),
            "C probe did not materialize {register}: {asm}"
        );
    }
    assert!(
        asm.contains("16(%rbp)") && asm.contains("24(%rbp)"),
        "C probe did not load stack-backed aggregate pieces: {asm}"
    );
}

fn source_leaves(walk: &sysv::SysVWalk) -> Vec<(u64, u64, AbiScalar)> {
    let mut leaves = walk
        .leaves
        .iter()
        .map(|leaf| (leaf.offset, leaf.size, leaf.carrier))
        .collect::<Vec<_>>();
    leaves.sort_unstable();
    leaves
}

fn source_fragments(piece: &super::sysv::SysVPiece) -> Vec<(u64, u64, u64)> {
    piece
        .fragments
        .iter()
        .map(|fragment| {
            (
                fragment.source().offset().get(),
                fragment.source().size().get(),
                fragment.carrier_offset().get(),
            )
        })
        .collect()
}

#[test]
fn agrees_with_clang_on_the_sysv_aggregate_shape_matrix() {
    let ir = clang_ir(
        r#"
#include <stdint.h>
struct I1 { uint64_t a; };
struct I2 { uint64_t a, b; };
struct S1 { double a; };
struct S2 { double a, b; };
struct M { uint64_t i; double f; };
struct N { struct M m; uint32_t x; };
struct A4 { uint32_t a, b, c, d; };
struct V4 { uint32_t a[4]; };
struct D2 { double a[2]; };
struct P { uint8_t a; uint64_t b; } __attribute__((packed));
struct OA { double x; } __attribute__((aligned(32)));
__attribute__((noinline)) void take_I1(struct I1 x) { asm volatile("" : : "r"(x.a)); }
__attribute__((noinline)) void take_I2(struct I2 x) { asm volatile("" : : "r"(x.a), "r"(x.b)); }
__attribute__((noinline)) void take_S1(struct S1 x) { asm volatile("" : : "x"(x.a)); }
__attribute__((noinline)) void take_S2(struct S2 x) { asm volatile("" : : "x"(x.a), "x"(x.b)); }
__attribute__((noinline)) void take_M(struct M x) { asm volatile("" : : "r"(x.i), "x"(x.f)); }
__attribute__((noinline)) void take_N(struct N x) { asm volatile("" : : "r"(x.m.i), "x"(x.m.f), "r"(x.x)); }
__attribute__((noinline)) void take_A4(struct A4 x) { asm volatile("" : : "r"(x.a), "r"(x.b), "r"(x.c), "r"(x.d)); }
__attribute__((noinline)) void take_V4(struct V4 x) { asm volatile("" : : "r"(x.a[0]), "r"(x.a[3])); }
__attribute__((noinline)) void take_D2(struct D2 x) { asm volatile("" : : "x"(x.a[0]), "x"(x.a[1])); }
__attribute__((noinline)) void take_P(struct P x) { asm volatile("" : : "r"(x.a), "r"(x.b)); }
__attribute__((noinline)) void take_OA(struct OA x) { asm volatile("" : : "x"(x.x)); }
        "#,
    );
    let (mut types, mut aggregates) = classifier();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u32x4_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 4,
    });
    let f64x2_ty = types.intern(Type::FixedArray {
        element: f64_ty,
        length: 2,
    });
    let mut add_struct = |name: &str, fingerprint: u64, members: Vec<AggregateFieldInput>| {
        let aggregate = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates
            .get_mut(aggregate)
            .unwrap()
            .publish_test_fields(members);
        types.intern(Type::Aggregate {
            definition: aggregate,
            arguments: Vec::new(),
        })
    };
    let i1 = add_struct("I1", 201, vec![(
        "a".into(),
        jai_semantic_model::test_fixtures::default_field(u64_ty),
        Vec::new(),
    )]);
    let i2 = add_struct("I2", 202, vec![
        (
            "a".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "b".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    let s1 = add_struct("S1", 203, vec![(
        "a".into(),
        jai_semantic_model::test_fixtures::default_field(f64_ty),
        Vec::new(),
    )]);
    let s2 = add_struct("S2", 204, vec![
        (
            "a".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
        (
            "b".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    let mixed = add_struct("M", 205, vec![
        (
            "i".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "f".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    let nested = add_struct("N", 206, vec![
        (
            "m".into(),
            jai_semantic_model::test_fixtures::default_field(mixed),
            Vec::new(),
        ),
        (
            "x".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
    ]);
    let packed = add_struct("A4", 207, vec![
        (
            "a".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "b".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "c".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "d".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
    ]);
    let vector = add_struct("V4", 209, vec![(
        "a".into(),
        jai_semantic_model::test_fixtures::default_field(u32x4_ty),
        Vec::new(),
    )]);
    let float_vector = add_struct("D2", 210, vec![(
        "a".into(),
        jai_semantic_model::test_fixtures::default_field(f64x2_ty),
        Vec::new(),
    )]);
    let over_aligned = add_struct("OA", 211, vec![(
        "x".into(),
        jai_semantic_model::test_fixtures::default_field(f64_ty),
        Vec::new(),
    )]);
    drop(add_struct);
    let packed_id = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "P".into(),
        source_fingerprint: 208,
    });
    let packed_ty = types.intern(Type::Aggregate {
        definition: packed_id,
        arguments: Vec::new(),
    });
    let packed_definition = aggregates.get_mut(packed_id).unwrap();
    packed_definition.no_padding = true;
    packed_definition.publish_test_fields(vec![
        (
            "a".into(),
            jai_semantic_model::test_fixtures::default_field(
                types.intern(Type::Primitive(PrimitiveType::U8)),
            ),
            Vec::new(),
        ),
        (
            "b".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    let over_aligned_id = aggregates.find_named(AggregateKind::Struct, "OA").unwrap();
    aggregates
        .get_mut(over_aligned_id)
        .unwrap()
        .update_test_field("x", |field| {
            field.layout = AggregateMemberLayout {
                alignment: Some(32),
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            }
        });
    let repeated = types.intern(Type::FixedArray {
        element: over_aligned,
        length: 3,
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    for (ty, expected) in [(over_aligned, &[0][..]), (repeated, &[0, 32, 64])] {
        let plan = abi
            .plan(&crate::AbiSignature::c(&[ty], &[], crate::CResultPolicy::Default).unwrap())
            .unwrap();
        let crate::ParameterTransport::ByValStack(input) =
            plan.canonical().parameters()[0].transport()
        else {
            panic!("expected over-aligned stack copy")
        };
        let ranges: Vec<_> = input
            .transfers()
            .iter()
            .map(|range| (range.offset().get(), range.size().get()))
            .collect();
        assert_eq!(
            ranges,
            expected.iter().map(|&start| (start, 8)).collect::<Vec<_>>()
        );
    }
    let expected = [
        (i1, vec![EightbyteClass::Integer]),
        (i2, vec![EightbyteClass::Integer, EightbyteClass::Integer]),
        (s1, vec![EightbyteClass::Sse]),
        (s2, vec![EightbyteClass::Sse, EightbyteClass::Sse]),
        (mixed, vec![EightbyteClass::Integer, EightbyteClass::Sse]),
        (nested, vec![
            EightbyteClass::Memory,
            EightbyteClass::Memory,
            EightbyteClass::Memory,
        ]),
        (packed, vec![
            EightbyteClass::Integer,
            EightbyteClass::Integer,
        ]),
        (vector, vec![
            EightbyteClass::Integer,
            EightbyteClass::Integer,
        ]),
        (float_vector, vec![EightbyteClass::Sse, EightbyteClass::Sse]),
        (packed_ty, vec![
            EightbyteClass::Memory,
            EightbyteClass::Memory,
        ]),
        (over_aligned, vec![
            EightbyteClass::Memory,
            EightbyteClass::Memory,
            EightbyteClass::Memory,
            EightbyteClass::Memory,
        ]),
    ];
    for (ty, classes) in expected {
        assert_eq!(abi.classify_type(ty).unwrap().classes, classes);
    }
    let signatures = [
        ("take_I1", "i64 %0"),
        ("take_I2", "i64 %0, i64 %1"),
        ("take_S1", "double %0"),
        ("take_S2", "double %0, double %1"),
        ("take_M", "i64 %0, double %1"),
        ("take_N", "ptr noundef byval(%struct.N)"),
        ("take_A4", "i64 %0, i64 %1"),
        ("take_V4", "i64 %0, i64 %1"),
        ("take_D2", "double %0, double %1"),
        ("take_P", "ptr noundef byval(%struct.P)"),
        ("take_OA", "ptr noundef byval(%struct.OA) align 32"),
    ];
    for (name, shape) in signatures {
        assert!(
                ir.lines()
                    .any(|line| line.contains(&format!("@{name}(").to_string())
                        && line.contains(shape)),
                "Clang shape mismatch for {name}: {ir}"
            );
    }
}

#[test]
fn classifies_scalar_and_mixed_struct_eightbytes() {
    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Pair".into(),
        source_fingerprint: 1,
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
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(u64_ty).unwrap().classes, vec![
        EightbyteClass::Integer
    ]);
    assert_eq!(abi.classify_type(f64_ty).unwrap().classes, vec![
        EightbyteClass::Sse
    ]);
    assert_eq!(abi.classify_type(pair_ty).unwrap().classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Sse
    ]);
}

#[test]
fn classifies_any_as_two_integer_pointer_eightbytes() {
    let (mut types, aggregates) = classifier();
    let any = types.intern(Type::Primitive(PrimitiveType::Any));
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());

    let classification = abi.classify_type(any).unwrap();

    assert_eq!(classification.size, 16);
    assert_eq!(classification.align, 8);
    assert_eq!(classification.classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Integer
    ]);
}

#[test]
fn nested_packed_struct_members_use_absolute_sysv_alignment() {
    let (mut types, mut aggregates) = classifier();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut record = |name: &str, member_types: &[TypeId]| {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: name.into(),
            source_fingerprint: 903,
        });
        let aggregate = aggregates.get_mut(definition).unwrap();
        aggregate.no_padding = true;
        aggregate.publish_test_fields(
            member_types
                .iter()
                .enumerate()
                .map(|(index, &ty)| {
                    (
                        format!("field_{index}"),
                        jai_semantic_model::test_fixtures::default_field(ty),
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
    let inner = record("PackedDouble", &[f64_ty]);
    let outer = record("ByteThenPackedDouble", &[u8_ty, inner]);
    let aligned = record("AlignedPackedDouble", &[inner]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let outer_layout = abi.layout_of(outer).unwrap().1;
    assert_eq!((outer_layout.size, outer_layout.align), (9, 1));
    assert_eq!(outer_layout.physical_fields().nth(1).unwrap().offset, 1);
    assert_eq!(abi.classify_type(aligned).unwrap().classes, vec![
        EightbyteClass::Sse
    ]);
    assert_eq!(abi.classify_type(outer).unwrap().classes, vec![
        EightbyteClass::Memory,
        EightbyteClass::Memory
    ]);
}

#[test]
fn union_members_use_the_absolute_recursive_sysv_offset() {
    let (mut types, mut aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "DoubleUnion".into(),
        source_fingerprint: 904,
    });
    aggregates
        .get_mut(definition)
        .unwrap()
        .publish_test_fields(vec![(
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        )]);
    let union = types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(union).unwrap().classes, vec![
        EightbyteClass::Sse
    ]);
    let mut nested = sysv::SysVWalk::new(union, 16, false).unwrap();
    abi.classify_into(union, 1, &mut nested).unwrap();
    assert_eq!(nested.classes, [EightbyteClass::Memory; 2]);
}

#[test]
fn win64_direct_aggregate_transport_requires_a_supported_byte_width() {
    use crate::AbiSignature;
    use crate::test_support::X64::Gpr;
    use crate::test_support::{direct_at, direct_result, indirect_at, sret};
    for kind in [AggregateKind::Struct, AggregateKind::Union] {
        for (size, expected) in [
            (1, EightbyteClass::Integer),
            (2, EightbyteClass::Integer),
            (3, EightbyteClass::Memory),
            (4, EightbyteClass::Integer),
            (5, EightbyteClass::Memory),
            (8, EightbyteClass::Integer),
            (16, EightbyteClass::Memory),
        ] {
            let (mut types, mut aggregates) = classifier();
            let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
            let bytes = types.intern(Type::FixedArray {
                element: u8_ty,
                length: size,
            });
            let definition = aggregates.declare(AggregateKey {
                kind,
                qualified_name: format!("Bytes{size}"),
                source_fingerprint: 905,
            });
            aggregates
                .get_mut(definition)
                .unwrap()
                .publish_test_fields(vec![(
                    "bytes".into(),
                    jai_semantic_model::test_fixtures::default_field(bytes),
                    Vec::new(),
                )]);
            let ty = types.intern(Type::Aggregate {
                definition,
                arguments: Vec::new(),
            });
            let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
            let (value, class) = abi.classify_win64_type(ty).unwrap();
            assert_eq!(value.layout.size(), size);
            assert_eq!(class, expected, "{kind:?}, {size} bytes");
            let plan = abi
                .plan(&AbiSignature::new(
                    &[ty],
                    &[ty],
                    jai_semantic_model::CallingConvention::C,
                    false,
                ))
                .unwrap();
            if expected == EightbyteClass::Memory {
                assert_eq!(sret(&plan), Some(Gpr(0)));
                assert_eq!(indirect_at(&plan, 0), Gpr(1));
            } else {
                assert!(matches!(
                    plan.canonical().return_transport(),
                    crate::ReturnTransport::Direct(_)
                ));
                assert_eq!(direct_result(&plan), vec![Gpr(0)]);
                assert_eq!(direct_at(&plan, 0), vec![Gpr(0)]);
            }
        }
    }
}

#[test]
fn win64_fixed_array_values_do_not_use_small_aggregate_integer_carriers() {
    let (mut types, aggregates) = classifier();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let small_array = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    assert_eq!(
        abi.classify_win64_type(small_array).unwrap().1,
        EightbyteClass::Memory
    );
}

#[test]
fn win64_array_descriptors_use_the_memory_class() {
    let (mut types, aggregates) = classifier();
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let view = types.intern(Type::ArrayView { element: u32_ty });
    let resizable = types.intern(Type::ResizableArray { element: u32_ty });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
    for ty in [view, resizable] {
        assert_eq!(
            abi.classify_win64_type(ty).unwrap().1,
            EightbyteClass::Memory
        );
    }
}

#[test]
fn win64_128_bit_integer_arguments_use_caller_copies_but_results_use_xmm0() {
    use crate::test_support::X64::{Gpr, Xmm};
    use crate::test_support::{direct_result, indirect_at, sret};
    use crate::{
        AbiSignature, CResultPolicy, IndirectPurpose, ParameterTransport, ReturnTransport,
    };

    let (mut types, aggregates) = classifier();
    for primitive in [PrimitiveType::S128, PrimitiveType::U128] {
        let ty = types.intern(Type::Primitive(primitive));
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        assert_eq!(
            abi.classify_win64_type(ty).unwrap().1,
            EightbyteClass::Memory
        );
        let plan = abi
            .plan(&AbiSignature::c(&[ty], &[ty], CResultPolicy::Default).unwrap())
            .unwrap();
        assert_eq!(indirect_at(&plan, 0), Gpr(0));
        let ParameterTransport::Indirect(copy) = plan.canonical().parameters()[0].transport()
        else {
            unreachable!()
        };
        assert_eq!(copy.purpose(), IndirectPurpose::CCallerCopy);
        assert_eq!(copy.temporary_alignment().unwrap().get(), 16);
        assert_eq!(direct_result(&plan), [Xmm(0)]);
        let ReturnTransport::Direct(result) = plan.canonical().return_transport() else {
            unreachable!()
        };
        let [piece] = result.pieces() else {
            panic!("expected a whole i128")
        };
        assert_eq!(piece.carrier(), AbiScalar::Integer(IntegerWidth::W128));
        assert_eq!(piece.part(), CoercionPart::Whole);
        assert_eq!(piece.source_fragments()[0].source().size().get(), 16);

        let forced = abi
            .plan(&AbiSignature::c(&[ty], &[ty], CResultPolicy::ForceSret).unwrap())
            .unwrap();
        assert_eq!(sret(&forced), Some(Gpr(0)));
        assert_eq!(indirect_at(&forced, 0), Gpr(1));
    }
}

#[test]
fn win64_distinct_float_representations_keep_sse_transport() {
    use crate::AbiSignature;
    use crate::test_support::X64::Xmm;
    use crate::test_support::{direct_at, direct_result};
    let (mut types, mut aggregates) = classifier();
    for primitive in [PrimitiveType::F32, PrimitiveType::F64] {
        let float = types.intern(Type::Primitive(primitive));
        let distinct = types.intern(Type::Distinct {
            name: format!("Distinct{primitive:?}"),
            nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
            underlying: float,
            variant_flags: Type::DISTINCT_VARIANT,
        });
        let nested = types.intern(Type::Distinct {
            name: format!("Nested{primitive:?}"),
            nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
            underlying: distinct,
            variant_flags: Type::DISTINCT_VARIANT,
        });
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: format!("FloatRecord{primitive:?}"),
            source_fingerprint: 906,
        });
        aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(vec![(
                "value".into(),
                jai_semantic_model::test_fixtures::default_field(float),
                Vec::new(),
            )]);
        let record = types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        for ty in [float, distinct, nested] {
            let plan = abi
                .plan(&AbiSignature::new(
                    &[ty],
                    &[ty],
                    jai_semantic_model::CallingConvention::C,
                    false,
                ))
                .unwrap();
            assert_eq!(direct_at(&plan, 0), vec![Xmm(0)]);
            assert_eq!(direct_result(&plan), vec![Xmm(0)]);
        }
        assert_eq!(
            abi.classify_win64_type(record).unwrap().1,
            EightbyteClass::Integer
        );
    }
}

#[test]
fn overlay_members_do_not_change_aggregate_abi_classes() {
    let (mut types, mut aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let record = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "OverlayAbi".into(),
        source_fingerprint: 12,
    });
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(record).unwrap();
    definition.publish_test_fields(vec![
        (
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
        (
            "bits".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
    ]);
    definition.update_test_field("bits", |field| {
        field.layout = AggregateMemberLayout {
            alignment: None,
            placement: jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
                path: jai_semantic_model::AggregateMemberPath::direct(0),
                overlay: true,
            },
        }
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(record_ty).unwrap().classes, vec![
        EightbyteClass::Sse
    ]);
}

#[test]
fn overlapping_overlay_groups_keep_distinct_physical_abi_classes() {
    let (mut types, mut aggregates) = classifier();
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "OverlayAbiPair".into(),
        source_fingerprint: 14,
    });
    let pair_ty = types.intern(Type::Aggregate {
        definition: pair,
        arguments: Vec::new(),
    });
    aggregates.get_mut(pair).unwrap().publish_test_fields(vec![
        (
            "first".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "second".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
    ]);
    let wide_ty = types.intern(Type::FixedArray {
        element: u32_ty,
        length: 2,
    });
    let record = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "OverlappingOverlayAbi".into(),
        source_fingerprint: 15,
    });
    let record_ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    let definition = aggregates.get_mut(record).unwrap();
    definition.publish_test_fields(vec![
        (
            "left".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
        (
            "middle".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "tail".into(),
            jai_semantic_model::test_fixtures::default_field(u32_ty),
            Vec::new(),
        ),
        (
            "wide".into(),
            jai_semantic_model::test_fixtures::default_field(wide_ty),
            Vec::new(),
        ),
        (
            "pair".into(),
            jai_semantic_model::test_fixtures::default_field(pair_ty),
            Vec::new(),
        ),
    ]);
    definition.update_test_field("wide", |field| {
        field.layout = AggregateMemberLayout {
            alignment: None,
            placement: jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
                path: jai_semantic_model::AggregateMemberPath::direct(0),
                overlay: true,
            },
        }
    });
    definition.update_test_field("pair", |field| {
        field.layout = AggregateMemberLayout {
            alignment: None,
            placement: jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
                path: jai_semantic_model::AggregateMemberPath::direct(1),
                overlay: true,
            },
        }
    });
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(record_ty).unwrap().classes, vec![
        EightbyteClass::Sse,
        EightbyteClass::Integer
    ]);
}

#[test]
fn classifies_unions_by_merging_all_semantic_members() {
    let (mut types, mut aggregates) = classifier();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Bits".into(),
        source_fingerprint: 2,
    });
    let union_ty = types.intern(Type::Aggregate {
        definition: union,
        arguments: Vec::new(),
    });
    aggregates.get_mut(union).unwrap().publish_test_fields(vec![
        (
            "integer".into(),
            jai_semantic_model::test_fixtures::default_field(u64_ty),
            Vec::new(),
        ),
        (
            "real".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        ),
    ]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(union_ty).unwrap().classes, vec![
        EightbyteClass::Integer
    ]);

    let floating = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "Floating".into(),
        source_fingerprint: 3,
    });
    let floating_ty = types.intern(Type::Aggregate {
        definition: floating,
        arguments: Vec::new(),
    });
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    aggregates
        .get_mut(floating)
        .unwrap()
        .publish_test_fields(vec![
            (
                "double".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
            (
                "float".into(),
                jai_semantic_model::test_fixtures::default_field(f32_ty),
                Vec::new(),
            ),
        ]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(floating_ty).unwrap().classes, vec![
        EightbyteClass::Sse
    ]);

    let tagged = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TaggedFloating".into(),
        source_fingerprint: 4,
    });
    let tagged_ty = types.intern(Type::Aggregate {
        definition: tagged,
        arguments: Vec::new(),
    });
    aggregates.get_mut(tagged).unwrap().union_tag = Some(UnionTag {
        name: "tag".into(),
        ty: types.intern(Type::Primitive(PrimitiveType::U32)),
        default: None.into(),
        inferred: false,
    });
    aggregates
        .get_mut(tagged)
        .unwrap()
        .publish_test_fields(vec![(
            "value".into(),
            jai_semantic_model::test_fixtures::default_field(f64_ty),
            Vec::new(),
        )]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(tagged_ty).unwrap().classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Sse
    ]);

    let two_sse = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "TwoSse".into(),
        source_fingerprint: 5,
    });
    let two_integer = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "TwoInteger".into(),
        source_fingerprint: 6,
    });
    let mixed_pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "MixedPair".into(),
        source_fingerprint: 7,
    });
    let large_pair = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "LargePair".into(),
        source_fingerprint: 8,
    });
    let two_sse_ty = types.intern(Type::Aggregate {
        definition: two_sse,
        arguments: Vec::new(),
    });
    let two_integer_ty = types.intern(Type::Aggregate {
        definition: two_integer,
        arguments: Vec::new(),
    });
    let mixed_pair_ty = types.intern(Type::Aggregate {
        definition: mixed_pair,
        arguments: Vec::new(),
    });
    let large_pair_ty = types.intern(Type::Aggregate {
        definition: large_pair,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(two_sse)
        .unwrap()
        .publish_test_fields(vec![
            (
                "left".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
            (
                "right".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(two_integer)
        .unwrap()
        .publish_test_fields(vec![
            (
                "left".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "right".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(mixed_pair)
        .unwrap()
        .publish_test_fields(vec![
            (
                "bits".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
            (
                "value".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(large_pair)
        .unwrap()
        .publish_test_fields(vec![
            (
                "first".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
            (
                "second".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
            (
                "third".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    let two_sse_union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TwoSseUnion".into(),
        source_fingerprint: 9,
    });
    let two_integer_union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "TwoIntegerUnion".into(),
        source_fingerprint: 10,
    });
    let mixed_union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "MixedUnion".into(),
        source_fingerprint: 11,
    });
    let large_union = aggregates.declare(AggregateKey {
        kind: AggregateKind::Union,
        qualified_name: "LargeUnion".into(),
        source_fingerprint: 12,
    });
    let two_sse_union_ty = types.intern(Type::Aggregate {
        definition: two_sse_union,
        arguments: Vec::new(),
    });
    let two_integer_union_ty = types.intern(Type::Aggregate {
        definition: two_integer_union,
        arguments: Vec::new(),
    });
    let mixed_union_ty = types.intern(Type::Aggregate {
        definition: mixed_union,
        arguments: Vec::new(),
    });
    let large_union_ty = types.intern(Type::Aggregate {
        definition: large_union,
        arguments: Vec::new(),
    });
    aggregates
        .get_mut(two_sse_union)
        .unwrap()
        .publish_test_fields(vec![
            (
                "pair".into(),
                jai_semantic_model::test_fixtures::default_field(two_sse_ty),
                Vec::new(),
            ),
            (
                "scalar".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(two_integer_union)
        .unwrap()
        .publish_test_fields(vec![
            (
                "pair".into(),
                jai_semantic_model::test_fixtures::default_field(two_integer_ty),
                Vec::new(),
            ),
            (
                "scalar".into(),
                jai_semantic_model::test_fixtures::default_field(u64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(mixed_union)
        .unwrap()
        .publish_test_fields(vec![
            (
                "pair".into(),
                jai_semantic_model::test_fixtures::default_field(mixed_pair_ty),
                Vec::new(),
            ),
            (
                "scalar".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    aggregates
        .get_mut(large_union)
        .unwrap()
        .publish_test_fields(vec![
            (
                "triple".into(),
                jai_semantic_model::test_fixtures::default_field(large_pair_ty),
                Vec::new(),
            ),
            (
                "scalar".into(),
                jai_semantic_model::test_fixtures::default_field(f64_ty),
                Vec::new(),
            ),
        ]);
    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    assert_eq!(abi.classify_type(two_sse_union_ty).unwrap().classes, vec![
        EightbyteClass::Sse,
        EightbyteClass::Sse
    ]);
    assert_eq!(
        abi.classify_type(two_integer_union_ty).unwrap().classes,
        vec![EightbyteClass::Integer, EightbyteClass::Integer]
    );
    assert_eq!(abi.classify_type(mixed_union_ty).unwrap().classes, vec![
        EightbyteClass::Integer,
        EightbyteClass::Sse
    ]);
    assert!(
        abi.classify_type(large_union_ty)
            .unwrap()
            .classes
            .iter()
            .all(|class| *class == EightbyteClass::Memory)
    );
    let raw_classifications = [
        union_ty,
        floating_ty,
        tagged_ty,
        two_sse_union_ty,
        two_integer_union_ty,
        mixed_union_ty,
        large_union_ty,
    ]
    .map(|ty| (ty, abi.classify_type(ty).unwrap()));
    let records_owner = owner_with_stores(&types, &aggregates);
    let mut records_abi =
        AbiClassifier::from_records(records_owner.records(), TargetSpec::linux_x86_64());
    for (ty, expected) in raw_classifications {
        assert_eq!(records_abi.classify_type(ty).unwrap(), expected);
    }
}

#[test]
fn sysv_walk_retains_source_leaves_and_union_alternatives() {
    let (mut types, mut aggregates) = classifier();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let member = |name: &str, ty| {
        (
            name.into(),
            jai_semantic_model::test_fixtures::default_field(ty),
            Vec::new(),
        )
    };
    let mut add_aggregate = |kind, name: &str, fingerprint, members| {
        let definition = aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(members);
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    };
    let u8u32 = add_aggregate(AggregateKind::Struct, "U8U32", 1, vec![
        member("a", u8_ty),
        member("b", u32_ty),
    ]);
    let u8_or_f64 = add_aggregate(AggregateKind::Union, "U8OrF64", 2, vec![
        member("byte", u8_ty),
        member("real", f64_ty),
    ]);
    let pair = add_aggregate(AggregateKind::Struct, "Pair", 3, vec![
        member("i", u32_ty),
        member("f", f64_ty),
    ]);
    let mixed_or_f64 = add_aggregate(AggregateKind::Union, "MixedOrF64", 4, vec![
        member("pair", pair),
        member("real", f64_ty),
    ]);
    drop(add_aggregate);

    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let mut padded = sysv::SysVWalk::new(u8u32, abi.type_size(u8u32).unwrap(), true).unwrap();
    abi.classify_into(u8u32, 0, &mut padded).unwrap();
    assert_eq!(padded.classes, [EightbyteClass::Integer]);
    assert_eq!(source_leaves(&padded), vec![
        (0, 1, AbiScalar::Integer(IntegerWidth::W8)),
        (4, 4, AbiScalar::Integer(IntegerWidth::W32)),
    ]);
    let mut union =
        sysv::SysVWalk::new(u8_or_f64, abi.type_size(u8_or_f64).unwrap(), true).unwrap();
    abi.classify_into(u8_or_f64, 0, &mut union).unwrap();
    assert_eq!(union.classes, [EightbyteClass::Integer]);
    assert_eq!(source_leaves(&union), vec![
        (0, 1, AbiScalar::Integer(IntegerWidth::W8)),
        (0, 8, AbiScalar::Float64),
    ]);
    let mut mixed_union =
        sysv::SysVWalk::new(mixed_or_f64, abi.type_size(mixed_or_f64).unwrap(), true).unwrap();
    abi.classify_into(mixed_or_f64, 0, &mut mixed_union)
        .unwrap();
    assert_eq!(mixed_union.classes, [
        EightbyteClass::Integer,
        EightbyteClass::Sse
    ]);
    assert_eq!(source_leaves(&mixed_union), vec![
        (0, 4, AbiScalar::Integer(IntegerWidth::W32)),
        (0, 8, AbiScalar::Float64),
        (8, 8, AbiScalar::Float64),
    ]);
}

#[test]
fn sysv_carrier_shapes_match_clang_and_consolidate_union_fragments() {
    let ir = clang_ir(
        r#"
#include <stdint.h>
struct U8U32 { uint8_t a; uint32_t b; };
struct U8F64 { uint8_t a; double b; };
struct FloatPair { float a, b; };
struct FloatTriplet { float a, b, c; };
struct Mixed { uint32_t i; double f; };
union U8OrF64 { uint8_t byte; double real; };
union FloatPairOrF64 { struct FloatPair pair; double real; };
union MixedOrF64 { struct Mixed pair; double real; };
union PointerOrF64 { void *pointer; double real; };
#define ID(T, name) __attribute__((noinline)) T name(T value) { return value; }
ID(struct U8U32, id_u8u32)
ID(struct U8F64, id_u8f64)
ID(struct FloatPair, id_float_pair)
ID(struct FloatTriplet, id_float_triplet)
ID(union U8OrF64, id_u8_or_f64)
ID(union FloatPairOrF64, id_float_pair_or_f64)
ID(union MixedOrF64, id_mixed_or_f64)
ID(union PointerOrF64, id_pointer_or_f64)
ID(unsigned __int128, id_u128)
"#,
    );
    for (name, fragment) in [
        ("@id_u8u32(", "i64 %0"),
        ("@id_u8f64(", "{ i8, double }"),
        ("@id_float_pair(", "<2 x float> %0"),
        ("@id_float_triplet(", "{ <2 x float>, float }"),
        ("@id_u8_or_f64(", "i64 %0"),
        ("@id_float_pair_or_f64(", "double %0"),
        ("@id_mixed_or_f64(", "{ i64, double }"),
        ("@id_pointer_or_f64(", "ptr %0"),
        ("@id_u128(", "i128"),
    ] {
        assert!(
            ir.lines()
                .any(|line| line.contains(name) && line.contains(fragment)),
            "Clang did not emit `{fragment}` for `{name}`: {ir}"
        );
    }

    let (mut types, mut aggregates) = classifier();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u32_ty = types.intern(Type::Primitive(PrimitiveType::U32));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let member = |name: &str, ty| {
        (
            name.into(),
            jai_semantic_model::test_fixtures::default_field(ty),
            Vec::new(),
        )
    };
    let mut add_aggregate = |kind, name: &str, fingerprint, members| {
        let definition = aggregates.declare(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: fingerprint,
        });
        aggregates
            .get_mut(definition)
            .unwrap()
            .publish_test_fields(members);
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    };
    let u8u32 = add_aggregate(AggregateKind::Struct, "U8U32", 11, vec![
        member("a", u8_ty),
        member("b", u32_ty),
    ]);
    let u8f64 = add_aggregate(AggregateKind::Struct, "U8F64", 12, vec![
        member("a", u8_ty),
        member("b", f64_ty),
    ]);
    let float_pair = add_aggregate(AggregateKind::Struct, "FloatPair", 13, vec![
        member("a", f32_ty),
        member("b", f32_ty),
    ]);
    let float_pair_or_f64 = add_aggregate(AggregateKind::Union, "FloatPairOrF64", 20, vec![
        member("pair", float_pair),
        member("real", f64_ty),
    ]);
    let float_triplet = add_aggregate(AggregateKind::Struct, "FloatTriplet", 14, vec![
        member("a", f32_ty),
        member("b", f32_ty),
        member("c", f32_ty),
    ]);
    let mixed = add_aggregate(AggregateKind::Struct, "Mixed", 16, vec![
        member("i", u32_ty),
        member("f", f64_ty),
    ]);
    let u8_or_f64 = add_aggregate(AggregateKind::Union, "U8OrF64", 17, vec![
        member("byte", u8_ty),
        member("real", f64_ty),
    ]);
    let mixed_or_f64 = add_aggregate(AggregateKind::Union, "MixedOrF64", 18, vec![
        member("pair", mixed),
        member("real", f64_ty),
    ]);
    let pointer_or_f64 = add_aggregate(AggregateKind::Union, "PointerOrF64", 19, vec![
        member("pointer", pointer_ty),
        member("real", f64_ty),
    ]);
    drop(add_aggregate);

    let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
    let padded = abi.classify_sysv_type(u8u32).unwrap().direct.unwrap();
    assert_eq!(
        padded.shape,
        CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W64))
    );
    assert_eq!(
        padded.pieces[0].carrier,
        AbiScalar::Integer(IntegerWidth::W64)
    );
    assert_eq!(source_fragments(&padded.pieces[0]), [(0, 1, 0), (4, 4, 4)]);

    let mixed = abi.classify_sysv_type(u8f64).unwrap().direct.unwrap();
    assert_eq!(
        mixed.shape,
        CoercionShape::structure(vec![
            CoercionField::new(
                ByteOffset::new(0),
                CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W8)),
            ),
            CoercionField::new(
                ByteOffset::new(8),
                CoercionShape::Scalar(AbiScalar::Float64),
            ),
        ])
        .unwrap()
    );
    assert_eq!(mixed.pieces[0].path.indices(), [0]);
    assert_eq!(mixed.pieces[1].path.indices(), [1]);
    assert_eq!(source_fragments(&mixed.pieces[0]), [(0, 1, 0)]);
    assert_eq!(source_fragments(&mixed.pieces[1]), [(8, 8, 0)]);

    let pair = abi.classify_sysv_type(float_pair).unwrap().direct.unwrap();
    assert_eq!(pair.shape, CoercionShape::Vector2Float32);
    assert_eq!(pair.pieces[0].path.indices(), [0]);
    assert_eq!(pair.pieces[1].path.indices(), [1]);
    assert_eq!(source_fragments(&pair.pieces[0]), [(0, 4, 0)]);
    assert_eq!(source_fragments(&pair.pieces[1]), [(4, 4, 0)]);

    let triplet = abi
        .classify_sysv_type(float_triplet)
        .unwrap()
        .direct
        .unwrap();
    assert_eq!(
        triplet.shape,
        CoercionShape::structure(vec![
            CoercionField::new(ByteOffset::new(0), CoercionShape::Vector2Float32),
            CoercionField::new(
                ByteOffset::new(8),
                CoercionShape::Scalar(AbiScalar::Float32),
            ),
        ])
        .unwrap()
    );
    assert_eq!(triplet.pieces.len(), 3);

    let union = abi.classify_sysv_type(u8_or_f64).unwrap().direct.unwrap();
    assert_eq!(
        union.shape,
        CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W64))
    );
    assert_eq!(source_fragments(&union.pieces[0]), [(0, 8, 0)]);

    let float_union = abi
        .classify_sysv_type(float_pair_or_f64)
        .unwrap()
        .direct
        .unwrap();
    assert_eq!(float_union.shape, CoercionShape::Scalar(AbiScalar::Float64));
    assert_eq!(source_fragments(&float_union.pieces[0]), [(0, 8, 0)]);

    let mixed_union = abi
        .classify_sysv_type(mixed_or_f64)
        .unwrap()
        .direct
        .unwrap();
    assert_eq!(
        mixed_union.shape,
        CoercionShape::structure(vec![
            CoercionField::new(
                ByteOffset::new(0),
                CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W64)),
            ),
            CoercionField::new(
                ByteOffset::new(8),
                CoercionShape::Scalar(AbiScalar::Float64),
            ),
        ])
        .unwrap()
    );
    assert_eq!(source_fragments(&mixed_union.pieces[0]), [(0, 8, 0)]);
    assert_eq!(source_fragments(&mixed_union.pieces[1]), [(8, 8, 0)]);

    let pointer_union = abi
        .classify_sysv_type(pointer_or_f64)
        .unwrap()
        .direct
        .unwrap();
    assert_eq!(
        pointer_union.shape,
        CoercionShape::Scalar(AbiScalar::Pointer)
    );

    let wide = abi.classify_sysv_type(u128_ty).unwrap().direct.unwrap();
    assert_eq!(
        wide.shape,
        CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128))
    );
    assert_eq!(wide.pieces[0].part, CoercionPart::Low);
    assert_eq!(wide.pieces[1].part, CoercionPart::High);
    assert_eq!(source_fragments(&wide.pieces[0]), [(0, 8, 0)]);
    assert_eq!(source_fragments(&wide.pieces[1]), [(8, 8, 0)]);
}

#[test]
fn packed_x64_transfers_cover_misaligned_members_in_both_directions() {
    use PrimitiveType::{U8, U16, U32};

    use crate::plan::{AbiByteRange, AbiSourceFragment};
    use crate::{AbiSignature, CResultPolicy, ParameterTransport, ReturnTransport};

    let (mut types, mut aggregates) = classifier();
    for (width, fields) in [
        (1, &[U8][..]),
        (2, &[U8, U8]),
        (4, &[U8, U16, U8]),
        (8, &[U8, U32, U16, U8]),
    ] {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: format!("Packed{width}"),
            source_fingerprint: width,
        });
        let record = aggregates.get_mut(definition).unwrap();
        record.no_padding = true;
        record.publish_test_fields(
            fields
                .iter()
                .enumerate()
                .map(|(i, &primitive)| {
                    (
                        format!("f{i}"),
                        jai_semantic_model::test_fixtures::default_field(
                            types.intern(Type::Primitive(primitive)),
                        ),
                        vec![],
                    )
                })
                .collect(),
        );
        let ty = types.intern(Type::Aggregate {
            definition,
            arguments: vec![],
        });
        let values = [ty];
        let signature = AbiSignature::c(&values, &values, CResultPolicy::Default).unwrap();
        let range = AbiByteRange::within(0, width, width).unwrap();
        let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::windows_x86_64());
        let plan = abi.plan(&signature).unwrap();
        let ParameterTransport::Direct(input) = plan.canonical().parameters()[0].transport() else {
            panic!("expected direct input")
        };
        let ReturnTransport::Direct(output) = plan.canonical().return_transport() else {
            panic!("expected direct output")
        };
        for direct in [input, output] {
            let [piece] = direct.pieces() else {
                panic!("expected single carrier")
            };
            assert_eq!(
                piece.carrier(),
                AbiScalar::Integer(IntegerWidth::from_bits((width * 8) as u16).unwrap())
            );
            assert_eq!(piece.source_fragments(), [AbiSourceFragment::new(
                range,
                ByteOffset::new(0)
            )]);
        }
        if width >= 4 {
            let mut abi = AbiClassifier::new(&types, &aggregates, TargetSpec::linux_x86_64());
            let plan = abi.plan(&signature).unwrap();
            let ParameterTransport::ByValStack(input) =
                plan.canonical().parameters()[0].transport()
            else {
                panic!("unaligned SysV input must use the stack")
            };
            assert_eq!(input.transfers(), [range]);
            assert!(matches!(
                plan.canonical().return_transport(),
                ReturnTransport::Indirect(_)
            ));
        }
    }
}

#[test]
fn million_byte_array_parameter_does_no_per_element_classification() {
    use crate::{AbiByteRange, AbiSignature, CResultPolicy, ParameterTransport};
    let (mut types, aggregates) = classifier();
    let element = types.intern(Type::Primitive(PrimitiveType::U8));
    for target in [TargetSpec::linux_x86_64(), TargetSpec::windows_x86_64()] {
        let mut queries = Vec::new();
        for length in [32, 1_048_576] {
            let array = types.intern(Type::FixedArray { element, length });
            let mut abi = AbiClassifier::new(&types, &aggregates, target);
            let plan = abi
                .plan(&AbiSignature::c(&[array], &[], CResultPolicy::Default).unwrap())
                .unwrap();
            let transport = plan.canonical().parameters()[0].transport();
            if target == TargetSpec::linux_x86_64() {
                let ParameterTransport::ByValStack(input) = transport else {
                    panic!("expected stack copy")
                };
                assert_eq!(input.transfers(), [
                    AbiByteRange::within(0, length, length).unwrap()
                ]);
            } else {
                assert_eq!(
                    abi.classification_visits, 0,
                    "caller copy needs no payload or register walk"
                );
                assert!(matches!(transport, ParameterTransport::Indirect(_)));
            }
            queries.push(abi.classification_visits);
        }
        assert_eq!(
            queries[0], queries[1],
            "layout visits must not scale with element count: {target:?}"
        );
    }
}

// A zero-width anchor, a single scalar and a view that provides the rest of the storage.
fn marker_plan(
    target: jai_semantic_model::Target,
    head: PrimitiveType,
    element: PrimitiveType,
) -> crate::AbiPlan {
    use jai_semantic_model::test_fixtures::default_field;
    let (mut types, mut aggregates) = classifier();
    let marker = types.intern(Type::Primitive(PrimitiveType::Void));
    let first = types.intern(Type::Primitive(head));
    let word = types.intern(Type::Primitive(element));
    let words = types.intern(Type::FixedArray {
        element: word,
        length: 4,
    });
    let record = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "Marker".into(),
        source_fingerprint: 17,
    });
    let mut view = default_field(words);
    view.layout.placement = jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
        path: jai_semantic_model::AggregateMemberPath::direct(0),
        overlay: true,
    };
    aggregates
        .get_mut(record)
        .unwrap()
        .publish_test_fields(vec![
            ("start".into(), default_field(marker), Vec::new()),
            ("first".into(), default_field(first), Vec::new()),
            ("words".into(), view, Vec::new()),
        ]);
    let ty = types.intern(Type::Aggregate {
        definition: record,
        arguments: Vec::new(),
    });
    AbiClassifier::new(&types, &aggregates, TargetSpec::of(target))
        .plan(&crate::AbiSignature::c(&[ty], &[ty], crate::CResultPolicy::Default).unwrap())
        .unwrap()
}

fn assert_marker_words(plan: &crate::AbiPlan) {
    let plan = plan.canonical();
    let crate::ParameterTransport::Direct(parameter) = plan.parameters()[0].transport() else {
        panic!("expected a direct parameter")
    };
    let crate::ReturnTransport::Direct(result) = plan.return_transport() else {
        panic!("expected a direct result")
    };
    for value in [parameter, result] {
        let fragments = value
            .pieces()
            .iter()
            .flat_map(|piece| {
                assert_eq!(piece.carrier(), AbiScalar::Integer(IntegerWidth::W64));
                piece
                    .source_fragments()
                    .iter()
                    .map(|f| (f.source().offset().get(), f.source().size().get()))
            })
            .collect::<Vec<_>>();
        assert_eq!(fragments, [(0, 8), (8, 8)]);
    }
}

#[test]
fn sysv_marker_view_transports_both_eightbytes() {
    assert_marker_words(&marker_plan(
        TargetSpec::linux_x86_64().target(),
        PrimitiveType::U32,
        PrimitiveType::U32,
    ));
}

#[test]
fn aapcs64_marker_view_is_not_a_single_float_hfa() {
    assert_marker_words(&marker_plan(
        jai_semantic_model::Target::LinuxArm64,
        PrimitiveType::F32,
        PrimitiveType::U32,
    ));
}

#[test]
fn wasm_marker_view_is_not_a_singleton() {
    let plan = marker_plan(
        jai_semantic_model::Target::Wasm64,
        PrimitiveType::F32,
        PrimitiveType::U32,
    );
    let plan = plan.canonical();
    assert_eq!(plan.parameters()[0].value().layout().size(), 16);
    assert_eq!(plan.returns()[0].layout().size(), 16);
    assert!(matches!(
        plan.parameters()[0].transport(),
        crate::ParameterTransport::Indirect(_)
    ));
    assert!(matches!(
        plan.return_transport(),
        crate::ReturnTransport::Indirect(_)
    ));
}

#[test]
fn aapcs64_marker_view_counts_each_float_lane_once() {
    let plan = marker_plan(
        jai_semantic_model::Target::LinuxArm64,
        PrimitiveType::F32,
        PrimitiveType::F32,
    );
    let plan = plan.canonical();
    let crate::ParameterTransport::Direct(parameter) = plan.parameters()[0].transport() else {
        panic!("expected a direct parameter")
    };
    let crate::ReturnTransport::Direct(result) = plan.return_transport() else {
        panic!("expected a direct result")
    };
    for value in [parameter, result] {
        assert_eq!(value.pieces().len(), 4);
        for (index, piece) in value.pieces().iter().enumerate() {
            assert_eq!(piece.carrier(), AbiScalar::Float32);
            assert_eq!(
                piece.source_fragments()[0].source().offset().get(),
                index as u64 * 4
            );
        }
    }
}
