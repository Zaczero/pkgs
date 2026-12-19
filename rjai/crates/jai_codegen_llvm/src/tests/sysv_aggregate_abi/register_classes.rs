//! Aggregates of at most two eightbytes, each classified INTEGER or SSE and
//! passed and returned in registers.

use super::*;

#[test]
fn c_integer_union_passes_in_one_integer_register() {
    let mut fixture = AbiFixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let union_ty = fixture.union("Int32Union", &[("integer", s32), ("other", s32)]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let nine = fixture.constants.intern(ConstantValue::Integer(9.into()));
    // A C-convention caller writes both members, round-trips the union
    // through the identity and reads the copy back.
    let mut builder = fixture.builder(&[], &[s32], ExecutableCallingConvention::C);
    builder.register_signature(
        identity.signature,
        identity.signatures[&identity.signature].clone(),
    );
    let entry = builder.create_block();
    let source = builder.add_stack_place(union_ty, 4);
    let copy = builder.add_stack_place(union_ty, 4);
    builder.append_alloc_stack(entry, source, None).unwrap();
    builder.append_alloc_stack(entry, copy, None).unwrap();
    let value = builder.append_constant(entry, s32, nine, None).unwrap();
    for member in ["integer", "other"] {
        let place = builder
            .append_project_member(
                entry,
                source,
                jai_jir::MemberProjection::new(member, s32, 0),
                None,
            )
            .unwrap();
        builder.append_store(entry, place, value, None).unwrap();
    }
    let aggregate = builder.append_load(entry, source, None).unwrap();
    let returned = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "jai_identity".into(),
                signature: identity.signature,
            },
            vec![aggregate],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .append_store(entry, copy, returned[0], None)
        .unwrap();
    let copied = builder
        .append_project_member(
            entry,
            copy,
            jai_jir::MemberProjection::new("integer", s32, 0),
            None,
        )
        .unwrap();
    let result = builder.append_load(entry, copied, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = builder.finish().unwrap();
    let (ir, host) = fixture.sysv_and_host(&[("jai_identity", &identity), ("jai_caller", &caller)]);
    assert!(ir.contains("define i32 @jai_identity(i32"), "IR: {ir}");
    assert!(ir.contains("call i32 @jai_identity"), "IR: {ir}");
    assert_c_checks(
        &host,
        r#"
union Int32Union { int32_t integer; int32_t other; };
extern union Int32Union jai_identity(union Int32Union);
extern int32_t jai_caller(void);
static const union Int32Union nine = { .integer = 9 };
"#,
        &["jai_identity(nine).integer == 9", "jai_caller() == 9"],
    );
}

#[test]
fn single_sse_union_passes_in_one_sse_register() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let f32_ty = fixture.primitive(PrimitiveType::F32);
    let union_ty = fixture.union("Float64Union", &[("wide", f64_ty), ("narrow", f32_ty)]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[union_ty], union_ty);
    let (ir, host) =
        fixture.sysv_and_host(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert!(
        ir.contains("define double @jai_identity(double"),
        "IR: {ir}"
    );
    assert_c_checks(
        &host,
        r#"
union Float64Union { double wide; float narrow; };
extern union Float64Union jai_identity(union Float64Union);
extern union Float64Union jai_forward(union Float64Union);
union Float64Union c_identity(union Float64Union value) { return value; }
static const union Float64Union value = { .wide = 11.75 };
"#,
        &[
            "jai_identity(value).wide == 11.75",
            "jai_forward(value).wide == 11.75",
        ],
    );
}

#[test]
fn distinct_type_over_a_union_keeps_the_union_class() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let f32_ty = fixture.primitive(PrimitiveType::F32);
    let union_ty = fixture.union("Float64Union", &[("wide", f64_ty), ("narrow", f32_ty)]);
    let alias_ty = fixture.distinct("Float64UnionAlias", union_ty);
    let identity = fixture.identity(alias_ty, ExecutableCallingConvention::C);
    let ir = fixture.emit(&[("jai_identity", &identity)]);
    assert_c_checks(
        &ir,
        r#"
union Float64Union { double wide; float narrow; };
extern union Float64Union jai_identity(union Float64Union);
static const union Float64Union value = { .wide = 19.25 };
"#,
        &["jai_identity(value).wide == 19.25"],
    );
}

#[test]
fn union_of_sse_and_integer_members_classifies_integer() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let union_ty = fixture.union("Float64OrBits", &[("value", f64_ty), ("bits", u64_ty)]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let ir = fixture.emit(&[("jai_identity", &identity)]);
    assert_c_checks(
        &ir,
        r#"
union Float64OrBits { double value; uint64_t bits; };
extern union Float64OrBits jai_identity(union Float64OrBits);
static const union Float64OrBits value = { .bits = UINT64_C(0xdeadbeefcafebabe) };
"#,
        &["jai_identity(value).bits == UINT64_C(0xdeadbeefcafebabe)"],
    );
}

#[test]
fn union_of_two_sse_eightbytes_passes_in_two_sse_registers() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let pair_ty = fixture.record("Float64Pair", &[("first", f64_ty), ("second", f64_ty)]);
    let union_ty = fixture.union("Float64PairUnion", &[("pair", pair_ty), ("scalar", f64_ty)]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let ir = fixture.emit(&[("jai_identity", &identity)]);
    assert_c_checks(
        &ir,
        r#"
struct Float64Pair { double first; double second; };
union Float64PairUnion { struct Float64Pair pair; double scalar; };
extern union Float64PairUnion jai_identity(union Float64PairUnion);
static const union Float64PairUnion value = { .pair = { 11.75, 19.25 } };
"#,
        &[
            "jai_identity(value).pair.first == 11.75",
            "jai_identity(value).pair.second == 19.25",
        ],
    );
}

#[test]
fn union_of_two_integer_eightbytes_passes_in_two_integer_registers() {
    let mut fixture = AbiFixture::new();
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let pair_ty = fixture.record("UInt64Pair", &[("first", u64_ty), ("second", u64_ty)]);
    let union_ty = fixture.union("UInt64PairUnion", &[("pair", pair_ty), ("scalar", u64_ty)]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[union_ty], union_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
struct UInt64Pair { uint64_t first; uint64_t second; };
union UInt64PairUnion { struct UInt64Pair pair; uint64_t scalar; };
extern union UInt64PairUnion jai_identity(union UInt64PairUnion);
extern union UInt64PairUnion jai_forward(union UInt64PairUnion);
union UInt64PairUnion c_identity(union UInt64PairUnion value) { return value; }
static const union UInt64PairUnion value = { .pair = { 7, 23 } };
"#,
        &[
            "jai_identity(value).pair.first == 7",
            "jai_identity(value).pair.second == 23",
            "jai_forward(value).pair.first == 7",
            "jai_forward(value).pair.second == 23",
        ],
    );
}

#[test]
fn union_of_integer_then_sse_eightbytes_uses_one_register_of_each_class() {
    let mut fixture = AbiFixture::new();
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let pair_ty = fixture.record("BitsThenFloat64", &[("bits", u64_ty), ("value", f64_ty)]);
    let union_ty = fixture.union("BitsThenFloat64Union", &[
        ("pair", pair_ty),
        ("scalar", f64_ty),
    ]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[union_ty], union_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
struct BitsThenFloat64 { uint64_t bits; double value; };
union BitsThenFloat64Union { struct BitsThenFloat64 pair; double scalar; };
extern union BitsThenFloat64Union jai_identity(union BitsThenFloat64Union);
extern union BitsThenFloat64Union jai_forward(union BitsThenFloat64Union);
union BitsThenFloat64Union c_identity(union BitsThenFloat64Union value) { return value; }
static const union BitsThenFloat64Union value = { .pair = { 41, 19.25 } };
"#,
        &[
            "jai_identity(value).pair.bits == 41",
            "jai_identity(value).pair.value == 19.25",
            "jai_forward(value).pair.bits == 41",
            "jai_forward(value).pair.value == 19.25",
        ],
    );
}

#[test]
fn struct_wrapping_a_union_takes_the_union_class() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let f32_ty = fixture.primitive(PrimitiveType::F32);
    let union_ty = fixture.union("Float64Union", &[("wide", f64_ty), ("narrow", f32_ty)]);
    let wrapper_ty = fixture.record("Float64UnionWrapper", &[("payload", union_ty)]);
    let identity = fixture.identity(wrapper_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[wrapper_ty], wrapper_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
union Float64Union { double wide; float narrow; };
struct Float64UnionWrapper { union Float64Union payload; };
extern struct Float64UnionWrapper jai_identity(struct Float64UnionWrapper);
extern struct Float64UnionWrapper jai_forward(struct Float64UnionWrapper);
struct Float64UnionWrapper c_identity(struct Float64UnionWrapper value) { return value; }
static const struct Float64UnionWrapper value = { .payload = { .wide = 19.25 } };
"#,
        &[
            "jai_identity(value).payload.wide == 19.25",
            "jai_forward(value).payload.wide == 19.25",
        ],
    );
}

#[test]
fn three_byte_array_passes_in_one_integer_register() {
    let mut fixture = AbiFixture::new();
    let u8_ty = fixture.primitive(PrimitiveType::U8);
    let array_ty = fixture.fixed_array(u8_ty, 3);
    let identity = fixture.identity(array_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[array_ty], array_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    // C cannot pass an array by value. A struct holding exactly the array has
    // the size, alignment and classification of the Jai `[3] u8`.
    assert_c_checks(
        &ir,
        r#"
struct U8Array3 { uint8_t elements[3]; };
extern struct U8Array3 jai_identity(struct U8Array3);
extern struct U8Array3 jai_forward(struct U8Array3);
struct U8Array3 c_identity(struct U8Array3 value) { return value; }
static const struct U8Array3 value = { { 7, 23, 41 } };
"#,
        &[
            "jai_identity(value).elements[0] == 7",
            "jai_identity(value).elements[1] == 23",
            "jai_identity(value).elements[2] == 41",
            "jai_forward(value).elements[0] == 7",
            "jai_forward(value).elements[1] == 23",
            "jai_forward(value).elements[2] == 41",
        ],
    );
}
