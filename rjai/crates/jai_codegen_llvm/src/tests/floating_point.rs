use jai_jir::{DirectCallTarget, ExecutableInstructionSite, SignatureId, ValueClass};

use super::*;

fn c_shape(parameters: Vec<TypeId>, returns: Vec<TypeId>) -> ExecutableSignature {
    ExecutableSignature {
        parameters,
        returns,
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

fn fp_program(target: TargetSpec) -> jai_jir::CertifiedJirProgram {
    let stores = jai_semantic_model::SemanticStoreOwner::new();
    let universe = stores.universe_id();
    let (single, double, word, signed, boolean, pointer, pair) = {
        let mut construction = stores.construction();
        let single = construction.intern_type(Type::Primitive(PrimitiveType::F32));
        let double = construction.intern_type(Type::Primitive(PrimitiveType::F64));
        let word = construction.intern_type(Type::Primitive(PrimitiveType::U32));
        let signed = construction.intern_type(Type::Primitive(PrimitiveType::S32));
        let boolean = construction.intern_type(Type::Primitive(PrimitiveType::Bool));
        let pointer = construction.intern_type(Type::Pointer {
            pointee: word,
            typed: false,
        });
        let pair = construction.intern_type(Type::FixedArray {
            element: single,
            length: 2,
        });
        (single, double, word, signed, boolean, pointer, pair)
    };
    let get = SignatureId(1);
    let put = SignatureId(2);
    let convert = SignatureId(3);
    let record = SignatureId(4);
    let add = SignatureId(5);
    let probe = SignatureId(6);
    let read = SignatureId(7);
    let write = SignatureId(8);
    let hidden = SignatureId(9);
    let pure_caller = SignatureId(10);
    let cycle_a = SignatureId(11);
    let cycle_b = SignatureId(12);
    let opaque = SignatureId(13);
    let opaque_caller = SignatureId(14);
    let multiply_add = SignatureId(15);
    let shapes = BTreeMap::from([
        (get, c_shape(Vec::new(), vec![word])),
        (put, c_shape(vec![word], Vec::new())),
        (convert, c_shape(vec![single], vec![signed])),
        (
            record,
            c_shape(
                vec![
                    single, single, single, single, word, signed, double, single, single, single,
                    boolean, boolean, signed,
                ],
                vec![word],
            ),
        ),
        (add, c_shape(vec![single, single], vec![single])),
        (multiply_add, c_shape(vec![single; 3], vec![single])),
        (
            probe,
            c_shape(
                vec![
                    single, single, single, single, single, double, signed, word, word, pointer,
                    pointer, pointer,
                ],
                vec![word],
            ),
        ),
        (read, c_shape(Vec::new(), vec![word])),
        (write, c_shape(vec![word], Vec::new())),
        (hidden, c_shape(vec![pair, pair], vec![boolean])),
        (pure_caller, ExecutableSignature {
            calling_convention: ExecutableCallingConvention::Jai,
            ..c_shape(vec![single, single], vec![single])
        }),
        (cycle_a, c_shape(Vec::new(), vec![word])),
        (cycle_b, c_shape(Vec::new(), vec![word])),
        (opaque, c_shape(Vec::new(), Vec::new())),
        (opaque_caller, c_shape(vec![single, single], vec![single])),
    ]);
    let builder = |id| {
        let mut builder = FunctionBuilder::new(id, shapes[&id].clone());
        for (signature, shape) in &shapes {
            if *signature != id {
                builder.register_signature(*signature, shape.clone());
            }
        }
        builder
    };
    let direct = |symbol: &str, signature| Callee::Direct {
        symbol: symbol.into(),
        signature,
    };
    let mut bodies = Vec::new();
    let raw_noop = match target.target() {
        jai_semantic_model::Target::LinuxX64 => Some(vec![0x90]),
        jai_semantic_model::Target::LinuxArm64 => Some(vec![0x1F, 0x20, 0x03, 0xD5]),
        _ => None,
    };
    if let Some(raw_noop) = raw_noop {
        let mut body = builder(opaque);
        let entry = body.create_block();
        body.append_raw_bytes(entry, raw_noop, None).unwrap();
        body.set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        bodies.push(("opaque_native", body.finish().unwrap()));
        let mut body = builder(opaque_caller);
        let entry = body.create_block();
        let left = body
            .add_block_parameter(entry, single, ValueClass::Runtime)
            .unwrap();
        let right = body
            .add_block_parameter(entry, single, ValueClass::Runtime)
            .unwrap();
        body.append_call(
            entry,
            direct("opaque_native", opaque),
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
        let sum = body
            .append_binary(
                entry,
                single,
                left,
                right,
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        body.set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
            .unwrap();
        bodies.push(("opaque_caller", body.finish().unwrap()));
    }
    {
        let mut body = builder(add);
        body.set_policy(jai_base::ProcedurePolicy::Ordinary(
            jai_base::Inlining::Always,
        ));
        let entry = body.create_block();
        let left = body
            .add_block_parameter(entry, single, ValueClass::Runtime)
            .unwrap();
        let right = body
            .add_block_parameter(entry, single, ValueClass::Runtime)
            .unwrap();
        let sum = body
            .append_binary(
                entry,
                single,
                left,
                right,
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        body.set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
            .unwrap();
        bodies.push(("pure_add", body.finish().unwrap()));
    }
    for (id, name, target, signature) in [
        (read, "fp_read", "fp_get", get),
        (write, "fp_write", "fp_set", put),
        (pure_caller, "pure_caller", "pure_add", add),
        (cycle_a, "cycle_a", "cycle_b", cycle_b),
        (cycle_b, "cycle_b", "cycle_a", cycle_a),
    ] {
        let mut body = builder(id);
        let entry = body.create_block();
        let arguments = shapes[&id]
            .parameters
            .iter()
            .map(|ty| {
                body.add_block_parameter(entry, *ty, ValueClass::Runtime)
                    .unwrap()
            })
            .collect();
        if id == cycle_b {
            body.append_call(
                entry,
                direct("fp_get", get),
                Vec::new(),
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        }
        let values = body
            .append_call(
                entry,
                direct(target, signature),
                arguments,
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        body.set_terminator(entry, Terminator::Return { values }, None)
            .unwrap();
        bodies.push((name, body.finish().unwrap()));
    }
    for (name, indirect) in [("probe_direct", false), ("probe_indirect", true)] {
        let mut body = builder(probe);
        let entry = body.create_block();
        let args = shapes[&probe]
            .parameters
            .iter()
            .map(|ty| {
                body.add_block_parameter(entry, *ty, ValueClass::Runtime)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let before = body
            .append_call(
                entry,
                direct("pure_add", add),
                vec![args[0], args[1]],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap()[0];
        let before_mul = body
            .append_binary(
                entry,
                single,
                args[3],
                args[4],
                BinaryOp::Mul,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        let getter = if indirect {
            Callee::Indirect {
                value: args[9],
                signature: read,
            }
        } else {
            direct("fp_read", read)
        };
        let setter = if indirect {
            Callee::Indirect {
                value: args[10],
                signature: write,
            }
        } else {
            direct("fp_write", write)
        };
        let converter = if indirect {
            Callee::Indirect {
                value: args[11],
                signature: convert,
            }
        } else {
            direct("fp_convert", convert)
        };
        let saved = body
            .append_call(
                entry,
                getter.clone(),
                Vec::new(),
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap()[0];
        body.append_call(
            entry,
            setter.clone(),
            vec![args[8]],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
        let seen = body
            .append_call(
                entry,
                getter,
                Vec::new(),
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap()[0];
        let converted = body
            .append_call(
                entry,
                converter,
                vec![args[0]],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap()[0];
        body.append_call(
            entry,
            setter,
            vec![saved],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
        let after = body
            .append_binary(
                entry,
                single,
                args[0],
                args[2],
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        let after_mul = body
            .append_binary(
                entry,
                single,
                args[3],
                args[4],
                BinaryOp::Mul,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        // Cover arithmetic opcodes the runtime oracle does not consume.
        for operation in [BinaryOp::Sub, BinaryOp::Div, BinaryOp::Rem] {
            body.append_binary(
                entry,
                single,
                args[0],
                args[1],
                operation,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        }
        let promoted = body
            .append_cast(entry, double, before, CastKind::Numeric, None)
            .unwrap();
        let narrowed = body
            .append_cast(entry, single, args[5], CastKind::Numeric, None)
            .unwrap();
        let signed_float = body
            .append_cast(entry, single, args[6], CastKind::Numeric, None)
            .unwrap();
        let unsigned_float = body
            .append_cast(entry, single, args[7], CastKind::Numeric, None)
            .unwrap();
        let ordered = body
            .append_compare(entry, boolean, args[0], args[1], CompareOp::Greater, None)
            .unwrap();
        let truth = body
            .append_cast(entry, boolean, args[0], CastKind::Numeric, None)
            .unwrap();
        let truncated = body
            .append_cast(entry, signed, args[0], CastKind::Numeric, None)
            .unwrap();
        let values = body
            .append_call(
                entry,
                direct("fp_record", record),
                vec![
                    before,
                    after,
                    before_mul,
                    after_mul,
                    seen,
                    converted,
                    promoted,
                    narrowed,
                    signed_float,
                    unsigned_float,
                    ordered,
                    truth,
                    truncated,
                ],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        body.set_terminator(entry, Terminator::Return { values }, None)
            .unwrap();
        bodies.push((name, body.finish().unwrap()));
    }
    {
        let mut body = builder(hidden);
        let entry = body.create_block();
        let left = body
            .add_block_parameter(entry, pair, ValueClass::Runtime)
            .unwrap();
        let right = body
            .add_block_parameter(entry, pair, ValueClass::Runtime)
            .unwrap();
        body.append_call(
            entry,
            direct("fp_get", get),
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
        let equal = body
            .append_compare(entry, boolean, left, right, CompareOp::Equal, None)
            .unwrap();
        body.set_terminator(
            entry,
            Terminator::Return {
                values: vec![equal],
            },
            None,
        )
        .unwrap();
        bodies.push(("hidden_eq", body.finish().unwrap()));
    }
    {
        let mut body = builder(multiply_add);
        let entry = body.create_block();
        let [a, b, c] = std::array::from_fn(|_| {
            body.add_block_parameter(entry, single, ValueClass::Runtime)
                .unwrap()
        });
        let product = body
            .append_binary(
                entry,
                single,
                a,
                b,
                BinaryOp::Mul,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        let sum = body
            .append_binary(
                entry,
                single,
                product,
                c,
                BinaryOp::Add,
                OverflowMode::Wrapping,
                None,
            )
            .unwrap();
        body.set_terminator(entry, Terminator::Return { values: vec![sum] }, None)
            .unwrap();
        bodies.push(("separate_mul_add", body.finish().unwrap()));
    }
    let owner = test_owner(FileId(1297));
    let key = |slot| {
        jai_jir::ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
            universe,
            origin: jai_jir::ExecutableBodyOrigin::Declaration {
                provider: jai_semantic_model::ExecutableProviderDeclaration {
                    source: jai_semantic_model::ExecutableSourceIdentity {
                        owner: jai_base::SourceOwnerIdentity::Instance(
                            jai_base::InstanceSourceOwner {
                                unit: owner.unit,
                                instance: owner.instance_fingerprint,
                            },
                        ),
                        revision: jai_base::SourceRevision(0),
                    },
                    declaration_slot: slot,
                    declaration_fingerprint: [1; 32],
                },
                body_slot: 0,
                body_fingerprint: [2; 32],
            },
            stage: jai_jir::ExecutableStage::Runtime,
            specialization: None,
        })
    };

    let names = bodies
        .iter()
        .enumerate()
        .map(|(slot, (name, _))| (key(slot as u32), (*name).to_owned()))
        .collect::<BTreeMap<_, _>>();
    let owners = names
        .iter()
        .map(|(key, name)| (name.clone(), key.clone()))
        .collect::<BTreeMap<_, _>>();

    let functions = bodies
        .into_iter()
        .enumerate()
        .map(|(slot, (_, body))| (key(slot as u32), body))
        .collect::<BTreeMap<_, _>>();

    let mut calls = BTreeMap::new();
    for (key, body) in &functions {
        for instruction in &body.instructions {
            if let InstructionKind::Call {
                callee: Callee::Direct { symbol, .. },
                ..
            } = &instruction.kind
            {
                calls.insert(
                    ExecutableInstructionSite::new(key.clone(), instruction.id),
                    owners
                        .get(symbol)
                        .cloned()
                        .map(DirectCallTarget::Body)
                        .unwrap_or(DirectCallTarget::External),
                );
            }
        }
    }
    let execution_owner = jai_semantic_model::MetadataOwnerId(1);
    let image = jai_jir::FrozenSemanticImage::from_functions(
        stores.snapshot(),
        target,
        execution_owner,
        std::iter::empty(),
        std::iter::empty(),
        functions.values(),
    )
    .unwrap();
    let graph = jai_jir::ExecutableGraph::new(
        functions,
        calls,
        BTreeMap::new(),
        names.keys().cloned().collect(),
    )
    .unwrap();
    let exports = [
        ("fp_read", "fp_read_export"),
        ("fp_write", "fp_write_export"),
    ]
    .into_iter()
    .map(|(source, exported)| jai_jir::NativeProcedureExport {
        body: owners[source].clone(),
        exported_symbol: exported.into(),
    })
    .collect();
    let body_order = (0..names.len()).map(|slot| key(slot as u32)).collect();
    let native = jai_jir::NativeEmissionInputs::new(
        None,
        BTreeMap::new(),
        names,
        body_order,
        exports,
        BTreeMap::new(),
        jai_semantic_model::OutputProjectionBuilder::new(&FrozenTarget::with_layout(target))
            .finish(),
    );
    let capabilities = match target.target() {
        jai_semantic_model::Target::LinuxX64 | jai_semantic_model::Target::LinuxArm64 => {
            JirCapabilitySet::llvm().with(jai_jir::JirCapability::RawBytes)
        },
        _ => JirCapabilitySet::llvm(),
    };
    jai_jir::CertifiedJirProgram::seal(
        graph,
        image,
        jai_jir::JirRootKind::Artifact,
        jai_jir::JirCertificationIdentity {
            universe,
            target,
            execution_owner,
        },
        capabilities,
        Some(native),
    )
    .unwrap()
}

fn emitted_fp_program(
    program: &jai_jir::CertifiedJirProgram,
    optimization_level: u8,
) -> NativeFixture {
    let image = program.image();
    LlvmModuleEmitter::new_with_aggregates(
        image.types(),
        image.constants(),
        image.aggregates(),
        &FrozenTarget::with_layout(*image.target()),
    )
    .certified_fixture(program, &LlvmCodegenOptions {
        optimization_level: optimization_level.try_into().unwrap(),
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn native_calls_and_raw_asm_do_not_change_ordinary_fp_lowering() {
    jai_base::run_on_compiler_stack(|| {
        let program = fp_program(TargetSpec::linux_x86_64());
        let emitted = emitted_fp_program(&program, 0);
        let ir = &emitted.ir;
        let raw_body = function_ir(ir, "opaque_native");
        assert!(ir.contains("naked"), "{ir}");
        assert!(
            raw_body.contains("asm sideeffect \".byte 0x90\""),
            "{raw_body}"
        );
        assert!(raw_body.contains("asm sideeffect \"ret\""), "{raw_body}");
        assert!(
            !raw_body.contains("alloca") && !raw_body.contains("call void @"),
            "{raw_body}"
        );
        for forbidden in [
            "strictfp",
            "llvm.experimental.constrained.",
            "denormal_fpenv",
            "denormal-fp-math",
            "stmxcsr",
            "ldmxcsr",
            "fnstcw",
            "fldcw",
        ] {
            assert!(!ir.contains(forbidden), "unexpected {forbidden}: {ir}");
        }
        for name in ["opaque_caller", "pure_add"] {
            let body = function_ir(ir, name);
            assert!(body.contains(" = fadd float"), "{body}");
        }
        assert!(
            function_ir(ir, "pure_caller").starts_with("define void"),
            "{ir}"
        );
        let hidden = function_ir(ir, "hidden_eq");
        let index = hidden
            .lines()
            .find_map(|line| {
                line.trim()
                    .split_once(" = phi i64 [ 0, %array.first ]")
                    .map(|(index, _)| index)
            })
            .expect("array comparison starts at zero");
        assert!(
            hidden.contains(" = fcmp oeq float")
                && hidden.contains(&format!("icmp eq i64 {index}, 2"))
                && hidden.contains(&format!("add i64 {index}, 1")),
            "both elements must be compared: {hidden}"
        );
        for name in ["probe_direct", "probe_indirect"] {
            let body = function_ir(ir, name);
            for operation in [
                "fadd float",
                "fsub float",
                "fmul float",
                "fdiv float",
                "frem float",
                "fpext float",
                "fptrunc double",
                "sitofp i32",
                "uitofp i32",
                "fcmp ",
            ] {
                assert!(
                    body.contains(&format!(" = {operation}")),
                    "missing {operation}: {body}"
                );
            }
        }
        let separate = function_ir(ir, "separate_mul_add");
        assert!(
            separate.contains(" = fmul float") && separate.contains(" = fadd float"),
            "{separate}"
        );
    });
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
#[test]
fn native_default_fp_profile_and_callable_identity_survive_o0_and_o2() {
    jai_base::run_on_compiler_stack(|| {
        let program = fp_program(TargetSpec::linux_x86_64());
        for optimization_level in [0u8, 2] {
            let emitted = emitted_fp_program(&program, optimization_level);
            let root = jai_test_support::TestRoot::new("llvm-native-fp-default");
            let source = root.join("oracle.c");
            std::fs::write(&source, NATIVE_ORACLE).unwrap();
            std::fs::write(root.join("module.ll"), &emitted.ir).unwrap();
            let object = root.join(format!("fp-o{optimization_level}.o"));
            std::fs::write(&object, &emitted.object).unwrap();
            let executable = root.join(format!("fp-o{optimization_level}"));
            let linked = Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["-O2"])
                .arg(&source)
                .arg(&object)
                .args(["-lm", "-o"])
                .arg(&executable)
                .output()
                .unwrap();
            assert!(
                linked.status.success(),
                "O{optimization_level}: {}",
                String::from_utf8_lossy(&linked.stderr)
            );
            let ran = Command::new(
                jai_test_support::resolve_external_tool("timeout")
                    .expect("GNU timeout bounds the native FP oracle"),
            )
            .args(["--kill-after=2", "10"])
            .arg(&executable)
            .output()
            .unwrap();
            assert!(
                ran.status.success(),
                "O{optimization_level}: status={} stdout={} stderr={}",
                ran.status,
                String::from_utf8_lossy(&ran.stdout),
                String::from_utf8_lossy(&ran.stderr)
            );
            assert_eq!(ran.stdout, b"fp-default-ok\n");
            println!(
                "O{optimization_level}: {}",
                String::from_utf8_lossy(&ran.stdout).trim()
            );
        }
    });
}

#[test]
fn native_fp_emits_aarch64_objects_without_entry_adapters() {
    jai_base::run_on_compiler_stack(|| {
        let program = fp_program(TargetSpec::of(jai_semantic_model::Target::LinuxArm64));
        for optimization_level in [0u8, 2] {
            let emitted = emitted_fp_program(&program, optimization_level);
            let raw_body = function_ir(&emitted.ir, "opaque_native");
            assert!(
                raw_body.contains(".byte 0x1f, 0x20, 0x03, 0xd5")
                    && raw_body.contains("asm sideeffect \"ret\"")
                    && emitted.ir.contains("naked"),
                "{raw_body}"
            );
            let root = jai_test_support::TestRoot::new("llvm-aarch64-fp-default");
            std::fs::write(root.join("module.ll"), &emitted.ir).unwrap();
            let output = root.join(format!("fp-o{optimization_level}.o"));
            std::fs::write(&output, &emitted.object).unwrap();
            let bytes = std::fs::read(&output).unwrap();
            let object = object::File::parse(bytes.as_slice()).unwrap();
            assert_eq!(object.architecture(), object::Architecture::Aarch64);
            for (source, alias) in [
                ("fp_read", "fp_read_export"),
                ("fp_write", "fp_write_export"),
            ] {
                assert_eq!(
                    object.symbol_by_name(source).unwrap().address(),
                    object.symbol_by_name(alias).unwrap().address()
                );
            }
        }
    });
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
const NATIVE_ORACLE: &str = r#"
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <stdbool.h>
#include <math.h>
uint32_t fp_get(void) { uint32_t csr; __asm__ volatile("stmxcsr %0":"=m"(csr)); return csr; }
void fp_set(uint32_t csr) { __asm__ volatile("ldmxcsr %0"::"m"(csr):"memory"); }
int32_t fp_convert(float value) { int32_t result; __asm__ volatile("cvtss2si %1,%0":"=r"(result):"x"(value):"memory"); return result; }
static uint32_t bits(float value) { uint32_t result; memcpy(&result,&value,4); return result; }
uint32_t fp_record(float before,float after,float mb,float ma,uint32_t seen,int32_t converted,
                   double promoted,float narrowed,float signed_value,float unsigned_value,
                   bool ordered,bool truth,int32_t truncated) {
    uint32_t okay=bits(before)==0x3fc00000 && bits(after)==0x3fc00001 &&
           bits(mb)==0x00400000 && bits(ma)==0x00400000 &&
           (seen & ~63u)==0xbf80 && converted==1 && promoted==1.5 &&
           bits(narrowed)==0x3f800000 && signed_value==16777216.0f &&
           unsigned_value==16777220.0f && ordered && truth && truncated==1;
    if (!okay) fprintf(stderr,"before=%x after=%x mul=%x/%x seen=%x converted=%d promoted=%a narrow=%x signed=%x unsigned=%x ordered=%d truth=%d truncated=%d\n",
        bits(before),bits(after),bits(mb),bits(ma),seen,converted,promoted,bits(narrowed),
        bits(signed_value),bits(unsigned_value),ordered,truth,truncated);
    return okay;
}
extern uint32_t fp_read(void),fp_read_export(void);
extern void fp_write(uint32_t),fp_write_export(uint32_t);
typedef uint32_t (*Get)(void);
typedef void (*Set)(uint32_t);
typedef int32_t (*Convert)(float);
typedef uint32_t (*Probe)(float,float,float,float,float,double,int32_t,uint32_t,uint32_t,Get,Set,Convert);
extern uint32_t probe_direct(float,float,float,float,float,double,int32_t,uint32_t,uint32_t,Get,Set,Convert);
extern uint32_t probe_indirect(float,float,float,float,float,double,int32_t,uint32_t,uint32_t,Get,Set,Convert);
struct Pair { float a,b; };
extern bool hidden_eq(struct Pair,struct Pair);
extern float separate_mul_add(float, float, float);
int main(void) {
    Get volatile pointer=fp_read, exported=fp_read_export;
    Set volatile setter=fp_write, exported_setter=fp_write_export;
    if (pointer!=exported || setter!=exported_setter) return 11;
    fp_write(0x3fc0);
    uint32_t direct=fp_read(),indirect=pointer(),alias=fp_read_export();
    setter(0x1f80);
    if ((direct&~63u)!=0x3fc0 || (indirect&~63u)!=0x3fc0 || (alias&~63u)!=0x3fc0) return 12;
    fp_write_export(0x5f80);
    alias=pointer(); fp_write(0x1f80);
    if ((alias&~63u)!=0x5f80) return 13;
    Probe probes[]={probe_direct,probe_indirect};
    for (unsigned i=0;i<2;++i) {
        uint32_t result=probes[i](1.5f,0x1p-24f,0x1.8p-24f,0x1p-126f,0.5f,
            1.0+0x1p-24,16777217,16777219,0xbf80,fp_read,fp_write,fp_convert);
        uint32_t csr=fp_get(); fp_set(0x1f80);
        if (!result || (csr&~63u)!=0x1f80) { fprintf(stderr,"probe %u returned %u csr=%x\n",i,result,csr); return 14; }
    }
    if (!hidden_eq((struct Pair){1,2},(struct Pair){1,2})) return 15;
    if (hidden_eq((struct Pair){1,2},(struct Pair){1,3})) return 16;
    // Separate rounding gives positive zero; fusion would give -2^-46.
    if (bits(separate_mul_add(0x1.000002p0f,0x1.fffffcp-1f,-1.0f)) != 0 ||
            fmaf(0x1.000002p0f,0x1.fffffcp-1f,-1.0f) != -0x1p-46f) return 17;
    puts("fp-default-ok"); return 0;
}
"#;
