//! Aggregates classified MEMORY: passed through a `byval` stack copy and
//! returned through a hidden result pointer.

use super::*;

#[test]
fn struct_larger_than_two_eightbytes_passes_in_memory() {
    let mut fixture = AbiFixture::new();
    let f64_ty = fixture.primitive(PrimitiveType::F64);
    let triple_ty = fixture.record("Float64Triple", &[
        ("first", f64_ty),
        ("second", f64_ty),
        ("third", f64_ty),
    ]);
    let identity = fixture.identity(triple_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[triple_ty], triple_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
struct Float64Triple { double first; double second; double third; };
extern struct Float64Triple jai_identity(struct Float64Triple);
extern struct Float64Triple jai_forward(struct Float64Triple);
struct Float64Triple c_identity(struct Float64Triple value) { return value; }
static const struct Float64Triple value = { 7.0, 11.75, 19.25 };
"#,
        &[
            "jai_identity(value).first == 7.0",
            "jai_identity(value).second == 11.75",
            "jai_identity(value).third == 19.25",
            "jai_forward(value).first == 7.0",
            "jai_forward(value).second == 11.75",
            "jai_forward(value).third == 19.25",
        ],
    );
}

#[test]
fn union_with_an_unaligned_packed_member_passes_in_memory() {
    let mut fixture = AbiFixture::new();
    let u8_ty = fixture.primitive(PrimitiveType::U8);
    let u64_ty = fixture.primitive(PrimitiveType::U64);
    let record_ty =
        fixture.packed_record("PackedByteThenBits", &[("head", u8_ty), ("bits", u64_ty)]);
    let union_ty = fixture.union("PackedRecordUnion", &[
        ("record", record_ty),
        ("bits", u64_ty),
    ]);
    let identity = fixture.identity(union_ty, ExecutableCallingConvention::C);
    let forward = fixture.forwarder("c_identity", &[union_ty], union_ty);
    let ir = fixture.emit(&[("jai_identity", &identity), ("jai_forward", &forward)]);
    assert_c_checks(
        &ir,
        r#"
struct __attribute__((packed)) PackedByteThenBits { uint8_t head; uint64_t bits; };
union PackedRecordUnion { struct PackedByteThenBits record; uint64_t bits; };
extern union PackedRecordUnion jai_identity(union PackedRecordUnion);
extern union PackedRecordUnion jai_forward(union PackedRecordUnion);
union PackedRecordUnion c_identity(union PackedRecordUnion value) { return value; }
static const union PackedRecordUnion value = { .record = { 7, UINT64_C(0x1122334455667788) } };
"#,
        &[
            "jai_identity(value).record.head == 7",
            "jai_identity(value).record.bits == UINT64_C(0x1122334455667788)",
            "jai_forward(value).record.head == 7",
            "jai_forward(value).record.bits == UINT64_C(0x1122334455667788)",
        ],
    );
}
