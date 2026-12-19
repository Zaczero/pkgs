use super::*;

#[test]
fn c_resizable_arguments_use_byval_for_definitions_and_calls() {
    let mut fixture = AbiFixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let tag_value = fixture.constants.intern(ConstantValue::Integer(5.into()));
    let extra_value = fixture.constants.intern(ConstantValue::Integer(7.into()));
    let resizable = fixture.types.intern(Type::ResizableArray { element: s32 });
    let callee_signature = fixture.signature_id();
    let mut builder = fixture.builder(&[resizable], &[s64], ExecutableCallingConvention::C);
    let mut c_signature = signature(&[resizable, s64], &[s64], ExecutableCallingConvention::C);
    c_signature.variadic = true;
    builder.register_signature(callee_signature, c_signature);
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, resizable, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(resizable, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, parameter, None).unwrap();
    let argument = builder.append_load(entry, place, None).unwrap();
    let tag = builder
        .append_constant(entry, s64, tag_value, None)
        .unwrap();
    let extra = builder
        .append_constant(entry, s32, extra_value, None)
        .unwrap();
    let returned = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "mutate_descriptor".into(),
                signature: callee_signature,
            },
            vec![argument, tag, extra],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    let original_count = builder.append_array_count(entry, s64, place, None).unwrap();
    let result = builder
        .append_binary(
            entry,
            s64,
            returned,
            original_count,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let (ir, host) = fixture.sysv_and_host(&[("c_forwarder", &function)]);
    let byval = "ptr byval({ i64, ptr, i64, { ptr, ptr } }) align 8";
    assert!(
        ir.contains(&format!("define i64 @c_forwarder({byval} %0)")),
        "C definition omitted the resizable descriptor's byval ABI:\n{ir}"
    );
    assert!(
        ir.contains(&format!(
            "declare i64 @mutate_descriptor({byval}, i64, ...)"
        )),
        "C declaration omitted the resizable descriptor's byval ABI:\n{ir}"
    );
    let snapshot = ir
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_suffix(" = alloca { i64, ptr, i64, { ptr, ptr } }, align 8")
        })
        .expect("aligned descriptor snapshot");
    assert!(
        ir.contains(&format!(
            "call i64 (ptr, i64, ...) @mutate_descriptor({byval} {snapshot}, i64 5, i32 7)"
        )),
        "variadic C call omitted the resizable descriptor's byval ABI:\n{ir}"
    );

    assert_c_checks(
        &host,
        r#"
#include <stdarg.h>
struct allocator { void *proc; void *data; };
struct resize { int64_t count; void *data; int64_t allocated; struct allocator allocator; };
static int payload, proc_marker, data_marker, mutation_marker;
int64_t mutate_descriptor(struct resize value, int64_t tag, ...) {
    if (value.count != 11 || value.data != &payload || value.allocated != 19 ||
        value.allocator.proc != &proc_marker || value.allocator.data != &data_marker) return -100;
    va_list args;
    va_start(args, tag);
    int extra = va_arg(args, int);
    va_end(args);
    value.count = 101;
    value.allocated = 107;
    value.allocator.proc = &mutation_marker;
    return value.count + value.allocated + tag + extra;
}
extern int64_t c_forwarder(struct resize);
static const struct resize initial = { 11, &payload, 19, { &proc_marker, &data_marker } };
"#,
        &["c_forwarder(initial) == 231"],
    );
}

#[test]
fn c_resizable_returns_match_struct_sret_layout_and_payload() {
    let mut fixture = AbiFixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let resizable = fixture.types.intern(Type::ResizableArray { element: s32 });
    let element = fixture.constants.intern(ConstantValue::Integer(42.into()));
    let data_type = fixture.types.intern(Type::FixedArray {
        element: s32,
        length: 1,
    });
    let data = fixture.constants.intern(ConstantValue::Aggregate {
        ty: data_type,
        fields: vec![(None, element)],
    });
    let descriptor = fixture.constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data,
        count: 1.into(),
        capacity: Some(19.into()),
    });
    let return_signature = fixture.signature_id();
    let mut builder = FunctionBuilder::new(
        return_signature,
        signature(&[], &[resizable], ExecutableCallingConvention::C),
    );
    let entry = builder.create_block();
    let returned = builder
        .append_constant(entry, resizable, descriptor, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![returned],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let (ir, host) = fixture.sysv_and_host(&[("c_return_descriptor", &function)]);
    let sret = "define void @c_return_descriptor(ptr noundef writeonly sret({ i64, ptr, i64, { ptr, ptr } }) align 8 captures(none) dereferenceable(40) %0)";
    assert!(
        ir.contains(sret),
        "C resizable-array return did not use the descriptor's sret layout:\n{ir}"
    );

    assert_c_checks(
        &host,
        r#"
struct allocator { void *proc; void *data; };
struct resize { int64_t count; void *data; int64_t allocated; struct allocator allocator; };
extern struct resize c_return_descriptor(void);
"#,
        &[
            "c_return_descriptor().count == 1",
            "c_return_descriptor().data != 0",
            "c_return_descriptor().allocated == 19",
            "c_return_descriptor().allocator.proc == 0 && c_return_descriptor().allocator.data == 0",
            "*(int32_t *)c_return_descriptor().data == 42",
        ],
    );
}

#[test]
fn jai_resizable_arguments_keep_descriptor_aliasing() {
    let mut fixture = AbiFixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let resizable = fixture.types.intern(Type::ResizableArray { element: s32 });
    let element = fixture.constants.intern(ConstantValue::Integer(42.into()));
    let data_type = fixture.types.intern(Type::FixedArray {
        element: s32,
        length: 1,
    });
    let data = fixture.constants.intern(ConstantValue::Aggregate {
        ty: data_type,
        fields: vec![(None, element)],
    });
    let null = fixture.constants.intern(ConstantValue::Null);
    let initial_descriptor = fixture.constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data,
        count: 1.into(),
        capacity: Some(1.into()),
    });
    let replacement_descriptor = fixture.constants.intern(ConstantValue::ArrayDescriptor {
        ty: resizable,
        data: null,
        count: 0.into(),
        capacity: Some(0.into()),
    });

    let mutate_signature = fixture.signature_id();
    let mut builder = FunctionBuilder::new(
        mutate_signature,
        signature(&[resizable], &[s64], ExecutableCallingConvention::Jai),
    );
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, resizable, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(resizable, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, parameter, None).unwrap();
    let replacement = builder
        .append_constant(entry, resizable, replacement_descriptor, None)
        .unwrap();
    builder
        .append_store(entry, place, replacement, None)
        .unwrap();
    let count = builder.append_array_count(entry, s64, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![count],
            },
            None,
        )
        .unwrap();
    let mutate = builder.finish().unwrap();

    let forwarder_signature = fixture.signature_id();
    let mut builder = FunctionBuilder::new(
        forwarder_signature,
        signature(&[resizable], &[s64], ExecutableCallingConvention::Jai),
    );
    builder.register_signature(
        mutate_signature,
        signature(&[resizable], &[s64], ExecutableCallingConvention::Jai),
    );
    let entry = builder.create_block();
    let parameter = builder
        .add_block_parameter(entry, resizable, ValueClass::Runtime)
        .unwrap();
    let place = builder.add_stack_place(resizable, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    builder.append_store(entry, place, parameter, None).unwrap();
    let argument = builder.append_load(entry, place, None).unwrap();
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "jai_mutate_descriptor".into(),
                signature: mutate_signature,
            },
            vec![argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let count = builder.append_array_count(entry, s64, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![count],
            },
            None,
        )
        .unwrap();
    let forwarder = builder.finish().unwrap();

    let mut builder = fixture.builder(&[], &[s64], ExecutableCallingConvention::C);
    builder.register_signature(
        forwarder_signature,
        signature(&[resizable], &[s64], ExecutableCallingConvention::Jai),
    );
    let entry = builder.create_block();
    let place = builder.add_stack_place(resizable, 8);
    builder.append_alloc_stack(entry, place, None).unwrap();
    let initial = builder
        .append_constant(entry, resizable, initial_descriptor, None)
        .unwrap();
    builder.append_store(entry, place, initial, None).unwrap();
    let argument = builder.append_load(entry, place, None).unwrap();
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "jai_forwarder".into(),
                signature: forwarder_signature,
            },
            vec![argument],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let count = builder.append_array_count(entry, s64, place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![count],
            },
            None,
        )
        .unwrap();
    let launch = builder.finish().unwrap();

    let (ir, host) = fixture.sysv_and_host(&[
        ("jai_mutate_descriptor", &mutate),
        ("jai_forwarder", &forwarder),
        ("jai_launch", &launch),
    ]);
    assert!(
        ir.contains("define void @jai_mutate_descriptor(ptr %0, ptr noalias noundef writeonly align 8 captures(none) dereferenceable(8) %1)"),
        "Jai definition should receive a descriptor pointer without byval:\n{ir}"
    );
    assert!(
        ir.contains("call void @jai_mutate_descriptor(ptr %0, ptr %"),
        "Jai call should preserve the caller's descriptor alias:\n{ir}"
    );
    // Callers can pass a descriptor inside a packed struct. Neither the
    // incoming descriptor nor its count field may assume natural alignment.
    let body = ir
        .split_once("define void @jai_mutate_descriptor(")
        .unwrap()
        .1
        .split_once("\n}")
        .unwrap()
        .0;
    for access in ["load { i64, ptr", "store { i64, ptr", "load i64, ptr"] {
        let line = body
            .lines()
            .find(|line| line.contains(access))
            .unwrap_or_else(|| panic!("missing {access}: {body}"));
        assert!(line.ends_with("align 1"), "{line}");
    }
    assert_c_checks(&host, "extern int64_t jai_launch(void);", &[
        "jai_launch() == 0",
    ]);
}

#[test]
fn descriptor_byval_preserves_loaded_and_incoming_values_across_reassignment() {
    let mut fixture = AbiFixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let array = fixture.types.intern(Type::ResizableArray { element: s32 });
    let c = ExecutableCallingConvention::C;
    let verify = fixture.signature_id();
    let mut builder = fixture.builder(&[array, array], &[s32], c);
    builder.register_signature(verify, signature(&[array, array, array], &[s32], c));
    let entry = builder.create_block();
    let [first, second] = [(); 2].map(|_| {
        builder
            .add_block_parameter(entry, array, ValueClass::Runtime)
            .unwrap()
    });
    let local = builder.add_stack_place(array, 1);
    builder.append_alloc_stack(entry, local, None).unwrap();
    builder.append_store(entry, local, first, None).unwrap();
    let aligned = builder.add_stack_place(array, 64);
    builder.append_alloc_stack(entry, aligned, None).unwrap();
    builder.append_store(entry, aligned, second, None).unwrap();
    let before = builder.append_load(entry, local, None).unwrap();
    let next = builder.append_load(entry, aligned, None).unwrap();
    builder.append_store(entry, local, next, None).unwrap();
    let after = builder.append_load(entry, local, None).unwrap();
    let result = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: "verify".into(),
                signature: verify,
            },
            vec![before, first, after],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap()[0];
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let (ir, host) = fixture.sysv_and_host(&[("reassign", &builder.finish().unwrap())]);
    assert_c_checks(
        &host,
        r#"
struct resize { int64_t count; void *data; int64_t capacity; void *proc; void *context; };
int32_t verify(struct resize before, struct resize original, struct resize after) {
    return before.count == 11 && original.count == 11 && after.count == 22;
}
extern int32_t reassign(struct resize, struct resize);
static const struct resize initial = {.count=11}, replacement = {.count=22};
"#,
        &["reassign(initial, replacement) == 1"],
    );
    let slot = "alloca { i64, ptr, i64, { ptr, ptr } }, align";
    for alignment in [1, 64] {
        assert!(ir.contains(&format!("{slot} {alignment}\n")), "{ir}");
    }
    assert_eq!(ir.matches(&format!("{slot} 8\n")).count(), 3, "{ir}");
}
