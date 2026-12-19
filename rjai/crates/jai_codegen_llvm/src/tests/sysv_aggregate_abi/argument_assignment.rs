//! Register assignment across an argument list: a union takes the next free
//! registers of its classes, or passes on the stack once they have run out,
//! and the arguments after it continue from where it left off.

use super::*;

/// A C-convention function over `parameters`, whose second-to-last is a union,
/// returning that union's `member` plus the last parameter.
fn union_member_plus_last(
    fixture: &mut AbiFixture,
    parameters: &[TypeId],
    member: &str,
    member_ty: TypeId,
) -> Function {
    let mut builder = fixture.builder(parameters, &[member_ty], ExecutableCallingConvention::C);
    let entry = builder.create_block();
    let values = parameters
        .iter()
        .map(|&ty| {
            builder
                .add_block_parameter(entry, ty, ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let [.., union_value, last] = values[..] else {
        unreachable!("a union and a trailing parameter");
    };
    let union_place = builder.add_stack_place(parameters[parameters.len() - 2], 8);
    builder
        .append_alloc_stack(entry, union_place, None)
        .unwrap();
    builder
        .append_store(entry, union_place, union_value, None)
        .unwrap();
    let member_place = builder
        .append_project_member(
            entry,
            union_place,
            jai_jir::MemberProjection::new(member.to_owned(), member_ty, 0),
            None,
        )
        .unwrap();
    let member_value = builder.append_load(entry, member_place, None).unwrap();
    let sum = builder
        .append_binary(
            entry,
            member_ty,
            member_value,
            last,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn uint64_pair_union(fixture: &mut AbiFixture) -> (TypeId, TypeId) {
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let pair_ty = fixture.record("UInt64Pair", &[("first", u64_ty), ("second", u64_ty)]);
    let union_ty = fixture.union("UInt64PairUnion", &[("pair", pair_ty), ("scalar", u64_ty)]);
    (u64_ty, union_ty)
}

#[test]
fn scalar_after_a_register_union_takes_the_next_integer_register() {
    let mut fixture = AbiFixture::new();
    let (u64_ty, union_ty) = uint64_pair_union(&mut fixture);
    let forward = fixture.forwarder("c_scalar_plus_sentinel", &[union_ty, u64_ty], u64_ty);
    let ir = fixture.emit(&[("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
struct UInt64Pair { uint64_t first; uint64_t second; };
union UInt64PairUnion { struct UInt64Pair pair; uint64_t scalar; };
static const union UInt64PairUnion value = { .scalar = 41 };
extern uint64_t jai_forward(union UInt64PairUnion, uint64_t);
uint64_t c_scalar_plus_sentinel(union UInt64PairUnion value, uint64_t sentinel) {
    return value.scalar + sentinel;
}
"#,
        &["jai_forward(value, 23) == 64"],
    );
}

#[test]
fn union_after_all_integer_registers_passes_on_the_stack() {
    let mut fixture = AbiFixture::new();
    let (u64_ty, union_ty) = uint64_pair_union(&mut fixture);
    let mut parameters = vec![u64_ty; 6];
    parameters.extend([union_ty, u64_ty]);
    let function = union_member_plus_last(&mut fixture, &parameters, "scalar", u64_ty);
    let ir = fixture.emit(&[("jai_scalar_plus_last", &function)]);
    assert_c_checks(
        &ir,
        r#"
struct UInt64Pair { uint64_t first; uint64_t second; };
union UInt64PairUnion { struct UInt64Pair pair; uint64_t scalar; };
static const union UInt64PairUnion value = { .scalar = 41 };
extern uint64_t jai_scalar_plus_last(uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                     union UInt64PairUnion, uint64_t);
"#,
        &["jai_scalar_plus_last(1, 2, 3, 4, 5, 6, value, 23) == 64"],
    );
}

#[test]
fn union_after_all_sse_registers_passes_on_the_stack() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let f32_ty = fixture.primitive(PrimitiveType::F32);
    let union_ty = fixture.union("Float64Union", &[("wide", f64_ty), ("narrow", f32_ty)]);
    let mut parameters = vec![f64_ty; 8];
    parameters.extend([union_ty, f64_ty]);
    let function = union_member_plus_last(&mut fixture, &parameters, "wide", f64_ty);
    let ir = fixture.emit(&[("jai_wide_plus_last", &function)]);
    assert_c_checks(
        &ir,
        r#"
union Float64Union { double wide; float narrow; };
extern double jai_wide_plus_last(double, double, double, double, double, double, double, double,
                                 union Float64Union, double);
static const union Float64Union value = { .wide = 11.75 };
"#,
        &["jai_wide_plus_last(1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, value, 19.25) == 31.0"],
    );
}
