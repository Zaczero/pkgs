use super::*;

#[test]
fn snapshot_serializer_keeps_one_payload_and_strong_tail() {
    use jai_semantic_model::{DataImageAllocation, DataImageAllocationOrigin, DataImageRoot};
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let mut image = DataImage {
        bytes: vec![0; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "captured".into(),
            ty: u64_ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "captured".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: DataImageAllocationOrigin::DefaultIssued,
        }],
        relocations: Vec::new(),
    };
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let output = emitter.with_data_image(&image).emit_module(&[]).unwrap().ir;
    // Removing/splitting the tail, making the blob private, or emitting an
    // ordinary PROGBITS note would break these assertions.
    assert_eq!(output.matches(" = hidden global <{").count(), 1);
    assert!(output.contains("<{ [8 x i8], i64 }>"), "{output}");
    assert!(output.contains("i64 sub (i64 ptrtoint"), "{output}");
    assert!(output.contains("i64 8) to i64"), "{output}");
    assert!(
        output.contains(".pushsection .note.rjai.snapshot.0,"),
        "{output}"
    );
    assert!(output.contains(r"\22aR\22,@note"), "{output}");
    assert!(!output.contains("unnamed_addr"), "{output}");
    assert!(!output.contains("comdat"), "{output}");

    image.allocations[0].origin = DataImageAllocationOrigin::ImageOwned;
    let output = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .emit_module(&[])
        .unwrap()
        .ir;
    assert!(!output.contains("module asm"), "{output}");
    assert!(!output.contains("i64 sub ("), "{output}");
    assert!(
        output.contains("hidden global [8 x i8] zeroinitializer, align 8")
            && output.contains("@captured = alias i64, ptr"),
        "{output}"
    );
    let module = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .emit_module(&[])
        .unwrap();
    assert!(module.snapshot_requirements.is_empty());

    image.allocations[0].origin = DataImageAllocationOrigin::DefaultIssued;
    let module = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .emit_module(&[])
        .unwrap();
    assert_eq!(module.snapshot_requirements.len(), 1);
    assert_eq!(module.snapshot_requirements[0].fragment_count, 1);
}

#[test]
fn emits_windows_data_export_with_dll_storage_class() {
    use jai_semantic_model::{DataImageAllocation, DataImageAllocationOrigin, DataImageRoot};
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64);
    let image = DataImage {
        bytes: 0x1234_5678_u64.to_le_bytes().to_vec(),
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "efi_marker".into(),
            ty: u64_ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            origin: DataImageAllocationOrigin::ImageOwned,
            symbol: "efi_marker".into(),
            offset: 0,
            size: 8,
            align: 8,
        }],
        relocations: Vec::new(),
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .with_global_exports([String::from("efi_marker")])
        .emit_module(&[])
        .unwrap();

    assert!(
        ir.contains("@efi_marker = dllexport alias i64, ptr @__jai_image_efi_marker_"),
        "{ir}"
    );
}

#[test]
fn llvm_snapshot_object_carries_requirement_note_and_initialized_payload() {
    jai_test_support::require_llvm_tools(&["clang"]);
    use jai_semantic_model::{DataImageAllocation, DataImageAllocationOrigin, DataImageRoot};
    use object::{Object as _, ObjectSection as _};
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let image = DataImage {
        bytes: [0x19, 0x28, 0x37, 0x46, 0x55, 0x64, 0x73, 0x82].to_vec(),
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "compiled_capture".into(),
            ty: u64_ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "compiled_capture".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: DataImageAllocationOrigin::DefaultIssued,
        }],
        relocations: Vec::new(),
    };
    let module = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .object_fixture(&[], &LlvmCodegenOptions::default())
        .unwrap();
    let root = jai_test_support::TestRoot::new("llvm-snapshot-product");
    let output = root.join("snapshot.o");
    std::fs::write(&output, &module.object).unwrap();
    let requirements = module.snapshot_requirements;
    assert_eq!(requirements.len(), 1);
    assert_eq!(requirements[0].fragment_count, 1);
    assert_eq!(requirements[0].logical_bytes, 8);
    assert_eq!(requirements[0].physical_bytes, 16);

    let object_bytes = std::fs::read(&output).unwrap();
    jai_link::validate_snapshot_object(&object_bytes, &requirements).unwrap();
    let parsed = object::read::File::parse(&*object_bytes).unwrap();
    let payload = parsed
        .sections()
        .find(|section| section.name().ok() == Some(jai_runtime_abi::snapshot::PAYLOAD_SECTION))
        .expect("LLVM object contains the native snapshot payload");
    assert_eq!(
        &payload.data().unwrap()[..image.bytes.len()],
        image.bytes.as_slice()
    );
    assert_eq!(
        payload.data().unwrap().len() as u64,
        requirements[0].physical_bytes
    );
    assert_eq!(payload.relocations().count(), 1);
    assert!(
        parsed.sections().any(|section| {
            section.name().ok() == Some(".note.rjai.snapshot.0")
                && section.kind() == object::SectionKind::Note
                && section.flags()
                    == object::SectionFlags::Elf {
                        sh_flags: u64::from(object::elf::SHF_ALLOC | object::elf::SHF_GNU_RETAIN),
                    }
        }),
        "LLVM object contains the retained snapshot note"
    );
}

#[test]
fn wasm64_data_image_uses_standard_data_segments_and_relocations() {
    use jai_semantic_model::{
        DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation,
        DataImageRelocationTarget, DataImageRoot,
    };

    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u64_ty,
        typed: true,
    });
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::Wasm64);
    let marker = 0x1234_5678_89AB_CDEF_u64;
    let mut bytes = vec![0; 32];
    bytes[24..].copy_from_slice(&marker.to_le_bytes());
    let image = DataImage {
        bytes,
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "wasm_capture".into(),
            ty: pointer_ty,
            offset: 0,
        }],
        allocations: vec![
            DataImageAllocation {
                carrier: None,
                symbol: "wasm_capture".into(),
                offset: 0,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::ImageOwned,
            },
            DataImageAllocation {
                carrier: None,
                symbol: "wasm_backing".into(),
                offset: 16,
                size: 16,
                align: 16,
                origin: DataImageAllocationOrigin::DefaultIssued,
            },
        ],
        relocations: vec![DataImageRelocation {
            offset: 0,
            target: DataImageRelocationTarget::Allocation("wasm_backing".into()),
            addend: 8,
            callable: None,
            callable_signature: None,
        }],
    };
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image);
    let toolchain = required_toolchain();
    let llvm = toolchain.prepare_process(LlvmOutputFormat::Object).unwrap();
    let context = llvm.context().unwrap();
    let (image_module, requirements) =
        crate::build_standalone_module(&emitter, &context, &[]).unwrap();
    assert!(requirements.is_empty());
    assert!(
        image_module
            .print_ir()
            .unwrap()
            .contains("@llvm.used = appending global [1 x ptr]")
    );
    let probe = context
        .parse_ir(
            r#"
@wasm_capture = external global ptr
@wasm_backing = external global i8
define i64 @run() {
  %pointer = load ptr, ptr @wasm_capture, align 8
  %expected = getelementptr i8, ptr @wasm_backing, i64 8
  %aliases = icmp eq ptr %pointer, %expected
  %value = load i64, ptr %pointer, align 8
  %result = select i1 %aliases, i64 %value, i64 0
  ret i64 %result
}
"#,
            "data image probe",
        )
        .unwrap();
    let root = jai_test_support::TestRoot::new("wasm-data-image");
    let object = root.join("image.o");
    let output = root.join("image.wasm");
    let (object_bytes, requirements) = toolchain
        .compile_module(
            &llvm,
            image_module.link(probe).unwrap(),
            requirements,
            &target,
            &Default::default(),
            LlvmOutputFormat::Object,
            &[],
        )
        .unwrap();
    std::fs::write(&object, &object_bytes).unwrap();
    jai_link::validate_snapshot_object(&object_bytes, &requirements).unwrap();
    let mut plan =
        jai_link::LinkPlan::new(jai_link::OutputKind::SharedLibrary, &output, target.clone())
            .with_exports(["run"])
            .with_snapshot_publication(*target.semantic(), requirements);
    plan.objects.push(object);
    required_linker().link(&plan).unwrap();

    let linked = std::fs::read(&output).unwrap();
    let contains = |bytes: &[u8], needle: &[u8]| bytes.windows(needle.len()).any(|s| s == needle);
    assert!(!contains(&object_bytes, b"rjai_snapshot_manifest"));
    assert!(!contains(&linked, b"rjai_snapshot_manifest"));
    let parsed = object::File::parse(linked.as_slice()).unwrap();
    let data = parsed
        .section_by_name("<data>")
        .expect("standard data section");
    assert!(contains(data.data().unwrap(), &marker.to_le_bytes()));
    assert!(parsed.section_by_name("<start>").is_none());
    let features = parsed
        .section_by_name("target_features")
        .unwrap()
        .data()
        .unwrap();
    assert!(contains(features, b"+\x08memory64"));
    assert!(!contains(features, b"+\x07atomics"));

    super::wasm_abi::run_node(
        &[
            "-e".into(),
            r#"
const assert = require("node:assert/strict");
const bytes = require("node:fs").readFileSync(process.argv[1]);
const instance = new WebAssembly.Instance(new WebAssembly.Module(bytes));
assert.equal(instance.exports.run(), BigInt(process.argv[2]));
"#
            .into(),
            output.into_os_string(),
            marker.to_string().into(),
        ],
        "wasm data aliases",
        20,
    )
    .unwrap();
}

#[test]
fn zero_size_allocation_diagnostic_names_the_extent_and_condition() {
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let image = DataImage {
        bytes: vec![0],
        roots: Vec::new(),
        allocations: vec![jai_semantic_model::DataImageAllocation {
            carrier: None,
            symbol: "empty_array".into(),
            offset: 0,
            size: 0,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: Vec::new(),
    };
    let error = LlvmModuleEmitter::new(&types, &constants, &target)
        .with_data_image(&image)
        .emit_module(&[])
        .unwrap_err();
    assert!(
        matches!(error, CodegenError::InvalidFunction(ref message)
            if message.contains("empty_array")
                && message.contains("size is zero")
                && message.contains("offset 0")
                && message.contains("size 0")
                && message.contains("alignment 8")
                && message.contains("image size 1")),
        "{error:?}"
    );
}

#[test]
fn hosted_snapshot_object_retains_one_slot_only_for_issued_blocks() {
    use jai_semantic_model::DataImageAllocationOrigin::{DefaultIssued, ImageOwned};
    use jai_semantic_model::{DataImageAllocation, FrozenTarget, Target};
    let types = TypeInterner::new();
    let constants = ConstantInterner::new();
    let allocation = |symbol: &str, offset, size, origin| DataImageAllocation {
        symbol: symbol.into(),
        offset,
        size,
        align: 8,
        carrier: None,
        origin,
    };
    for (platform, section_name) in [
        (Target::WindowsX64, ".jaib1$M"),
        (Target::MacosX64, "__jai_blocks1"),
        (Target::MacosArm64, "__jai_blocks1"),
    ] {
        let target = FrozenTarget::of(platform);
        let mut image = DataImage {
            bytes: vec![1; 32],
            allocations: vec![
                allocation("later", 16, 16, DefaultIssued),
                allocation("ordinary", 8, 8, ImageOwned),
                allocation("first", 0, 8, DefaultIssued),
            ],
            roots: Vec::new(),
            relocations: Vec::new(),
        };
        let compile = |image: &DataImage| {
            LlvmModuleEmitter::new(&types, &constants, &target)
                .with_data_image(image)
                .object_fixture(&[], &LlvmCodegenOptions::default())
                .unwrap()
        };
        let module = compile(&image);
        jai_link::validate_snapshot_object(&module.object, &module.snapshot_requirements).unwrap();
        let expected = image.retained_snapshot(&target).unwrap();
        assert_eq!(module.snapshot_requirements, [Requirement {
            fingerprint: expected.fingerprint,
            fragment_count: 1,
            logical_bytes: 32,
            physical_bytes: 32
        }]);
        let rows = module
            .lines()
            .find(|line| line.starts_with("@__jai.image.rows = private global"))
            .unwrap();
        assert!(
            rows.contains("[2 x ")
                && rows.contains("i64 8 }")
                && rows.ends_with("i64 16 }], align 8"),
            "{rows}"
        );
        assert!(
            module
                .lines()
                .any(|line| line.starts_with("@llvm.used =") && line.contains("@__jai.image.slot"))
        );
        let parsed = object::File::parse(module.object.as_slice()).unwrap();
        let slot = parsed.section_by_name(section_name).unwrap();
        assert_eq!(slot.size(), 8);
        assert_eq!(slot.align(), 8);
        assert_eq!(slot.relocations().map(|(at, _)| at).collect::<Vec<_>>(), [
            0
        ]);
        for allocation in &mut image.allocations {
            allocation.origin = ImageOwned;
        }
        let empty = compile(&image);
        assert!(empty.snapshot_requirements.is_empty());
        jai_link::validate_snapshot_object(&empty.object, &[]).unwrap();
        let parsed = object::File::parse(empty.object.as_slice()).unwrap();
        assert!(parsed.section_by_name(section_name).is_none());
    }
}

#[test]
fn standalone_coff_snapshot_refusal_names_target_and_allocation() {
    use jai_semantic_model::{DataImageAllocation, DataImageAllocationOrigin, DataImageRoot};
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::resolve(
        jai_semantic_model::Target::WindowsX64,
        Some("x86_64-pc-windows-gnu"),
        jai_semantic_model::TargetDelivery::Artifact,
    )
    .unwrap();
    let image = DataImage {
        bytes: vec![0; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "capture".into(),
            ty: u64_ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "escaped_default_block".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: DataImageAllocationOrigin::DefaultIssued,
        }],
        relocations: Vec::new(),
    };
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    assert_eq!(
        emitter.with_data_image(&image).emit_module(&[]),
        Err(CodegenError::SnapshotTarget {
            target: *target.semantic(),
            allocation: "escaped_default_block".into(),
        })
    );
}

#[test]
fn relocated_snapshot_aliases_use_uniform_original_offsets() {
    use jai_semantic_model::{
        DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation,
        DataImageRelocationTarget, DataImageRoot,
    };
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let image = DataImage {
        bytes: vec![0; 32],
        roots: vec![
            DataImageRoot {
                one_past: false,
                symbol: "root_a".into(),
                ty: u64_ty,
                offset: 0,
            },
            DataImageRoot {
                one_past: false,
                symbol: "equal_c".into(),
                ty: u64_ty,
                offset: 16,
            },
            DataImageRoot {
                one_past: false,
                symbol: "interior_c".into(),
                ty: u8_ty,
                offset: 17,
            },
            DataImageRoot {
                one_past: false,
                symbol: "equal_d".into(),
                ty: u64_ty,
                offset: 24,
            },
        ],
        allocations: ["a", "b", "c", "d"]
            .into_iter()
            .enumerate()
            .map(|(index, symbol)| DataImageAllocation {
                carrier: None,
                symbol: symbol.into(),
                offset: index as u64 * 8,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::ImageOwned,
            })
            .collect(),
        relocations: vec![
            DataImageRelocation {
                callable: None,
                callable_signature: None,
                offset: 0,
                target: DataImageRelocationTarget::Allocation("b".into()),
                addend: -3,
            },
            DataImageRelocation {
                callable: None,
                callable_signature: None,
                offset: 8,
                target: DataImageRelocationTarget::Allocation("a".into()),
                addend: 0,
            },
        ],
    };
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    let output = emitter.with_data_image(&image).emit_module(&[]).unwrap().ir;
    assert_eq!(output.matches(" = hidden global <{").count(), 1, "{output}");
    assert!(output.contains("<{ ptr, ptr, [16 x i8] }>"), "{output}");
    assert!(output.contains(", i64 5)"), "{output}");
    for (symbol, offset) in [("equal_c", 16), ("interior_c", 17), ("equal_d", 24)] {
        let alias = output
            .lines()
            .find(|line| line.starts_with(&format!("@{symbol} = alias ")))
            .unwrap();
        assert!(alias.ends_with(&format!(", i64 {offset})")), "{alias}");
    }
    assert!(!output.contains("module asm"), "{output}");

    let mut outside = image;
    outside.relocations[0].addend = -9;
    assert!(matches!(
        LlvmModuleEmitter::new(&types, &constants, &target).with_data_image(&outside).emit_module(&[]),
        Err(CodegenError::InvalidFunction(message))
            if message.contains("outside logical bytes")
    ));
}

fn assert_llvm_data_image_relocation_rejected(
    bytes: Vec<u8>,
    relocations: Vec<jai_semantic_model::DataImageRelocation>,
    expected: &str,
) {
    use jai_semantic_model::{
        DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation, DataImageRoot,
    };

    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    let make_image = |bytes: Vec<u8>, relocations: Vec<DataImageRelocation>| DataImage {
        bytes,
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "root".into(),
            ty: u64_ty,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "root".into(),
            offset: 0,
            size: 16,
            align: 8,
            origin: DataImageAllocationOrigin::ImageOwned,
        }],
        relocations,
    };
    let image = make_image(bytes, relocations);
    assert!(
        matches!(
            emitter.with_data_image(&image).emit_module(&[]),
            Err(CodegenError::InvalidFunction(message)) if message.contains(expected)
        ),
        "data image was not rejected for {expected}"
    );
}

fn function_data_relocation(
    offset: u64,
    symbol: &str,
    addend: i64,
) -> jai_semantic_model::DataImageRelocation {
    jai_semantic_model::DataImageRelocation {
        callable: None,
        callable_signature: None,
        offset,
        target: jai_semantic_model::DataImageRelocationTarget::Function(symbol.into()),
        addend,
    }
}

#[test]
fn llvm_data_image_rejects_nonzero_relocation_slots() {
    assert_llvm_data_image_relocation_rejected(
        vec![1; 16],
        vec![function_data_relocation(0, "callee", 0)],
        "relocation slot is not zero-filled",
    );
}

#[test]
fn llvm_data_image_rejects_function_relocation_addends() {
    assert_llvm_data_image_relocation_rejected(
        vec![0; 16],
        vec![function_data_relocation(0, "callee", 1)],
        "function relocation has an addend",
    );
}

#[test]
fn llvm_data_image_rejects_overlapping_relocations() {
    assert_llvm_data_image_relocation_rejected(
        vec![0; 16],
        vec![
            function_data_relocation(0, "first", 0),
            function_data_relocation(4, "second", 0),
        ],
        "overlap",
    );
}

#[test]
fn emits_persistent_global_roots_for_native_loads_and_stores() {
    jai_test_support::require_llvm_tools(&["clang", "ld.lld"]);
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(18), signature);
    let entry = builder.create_block();
    let global = builder.add_global_place(
        s32,
        4,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(1)),
        "counter",
    );
    let value = builder.append_constant(entry, s32, one, None).unwrap();
    builder.append_store(entry, global, value, None).unwrap();
    let loaded = builder.append_load(entry, global, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(
        &[("global_probe", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(ir.contains("@counter = global i32 0, align 4"));
    assert!(ir.contains("store i32 1, ptr @counter, align 4"));
    assert!(ir.contains("load i32, ptr @counter, align 4"));
    let root = jai_test_support::TestRoot::new("codegen-llvm-global");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
}

#[test]
fn emits_elsewhere_globals_as_external_declarations() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(20), signature);
    let entry = builder.create_block();
    let global = builder.add_external_place(s32, 4, "runtime_global", None);
    let loaded = builder.append_load(entry, global, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("external_probe", &function)])
    .unwrap();
    assert!(
        ir.contains("@runtime_global = external global i32, align 4"),
        "IR: {ir}"
    );
    assert!(
        ir.contains("load i32, ptr @runtime_global, align 4"),
        "IR: {ir}"
    );
}

#[test]
fn only_explicitly_shared_windows_data_uses_the_import_table() {
    use jai_semantic_model::{FrozenTarget, Target};
    for target in [Target::WindowsX64, Target::LinuxX64] {
        let program = SourceProgram::build(
            br#"
            peer :: #library,no_static_library "peer";
            archive :: #library "archive.lib";
            counter: s32 #elsewhere peer "shared_cell";
            direct: s32 #elsewhere archive "local_cell";
            probe :: () -> s32 #c_call { counter = direct; return counter; }
        "#,
            &["probe"],
            target,
        );
        let image = program.image();
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &FrozenTarget::of(target),
        )
        .emit_module(&[("probe", program.body("probe"))])
        .unwrap();
        assert!(ir.contains("@local_cell = external global i32"), "{ir}");
        let expected = if target == Target::WindowsX64 {
            "@shared_cell = external dllimport global i32"
        } else {
            "@shared_cell = external global i32"
        };
        assert!(ir.contains(expected), "{ir}");
    }
}

#[test]
fn emits_typed_aliases_into_a_native_data_image_blob() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let eleven = constants.intern(ConstantValue::Integer(11.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(19), signature);
    let entry = builder.create_block();
    let persisted = builder.add_data_image_place(
        s32,
        4,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(2)),
        "persisted",
    );
    let initial = builder.append_load(entry, persisted, None).unwrap();
    let value = builder.append_constant(entry, s32, eleven, None).unwrap();
    builder.append_store(entry, persisted, value, None).unwrap();
    let loaded = builder.append_load(entry, persisted, None).unwrap();
    let result = builder
        .append_binary(
            entry,
            s32,
            initial,
            loaded,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let image = DataImage {
        bytes: vec![7, 0, 0, 0],
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "persisted".into(),
            ty: s32,
            offset: 0,
        }],
        allocations: vec![jai_semantic_model::DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "persisted".into(),
            offset: 0,
            size: 4,
            align: 64,
        }],
        relocations: Vec::new(),
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_data_image(&image)
    .object_fixture(
        &[("image_probe", &function)],
        &LlvmCodegenOptions::default(),
    )
    .unwrap();
    assert!(
        ir.contains("hidden global <{ [4 x i8], [4 x i8] }> <{ [4 x i8] c\"\\07\\00\\00\\00\", [4 x i8] zeroinitializer }>, section \".data.rjai.snapshot\", align 64"),
        "IR: {ir}"
    );
    assert!(
        ir.contains("@persisted = alias i32, ptr @__jai_image_persisted_"),
        "IR: {ir}"
    );
    assert!(
        !ir.contains("module asm"),
        "ordinary storage must emit no snapshot note: {ir}"
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-image");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root.join("codegen-llvm-image-start.s");
    let startup_object = root.join("codegen-llvm-image-start.o");
    let executable = root.join("codegen-llvm-image");
    std::fs::write(&startup_source, jai_no_context_exit_startup("image_probe")).unwrap();
    assert!(
        std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 18);
}

#[test]
fn emits_native_aliases_for_empty_array_image_roots() {
    let mut types = TypeInterner::new();
    let s64_ty = types.intern(Type::Primitive(PrimitiveType::S64));
    let empty_ty = types.intern(Type::FixedArray {
        element: s64_ty,
        length: 0,
    });
    let aggregates = AggregateStore::new();
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let mut builder = jai_vm::DataImageBuilder::new(&types, &aggregates, *target);
    for symbol in ["first_empty", "second_empty"] {
        builder
            .add_root(
                symbol,
                empty_ty,
                jai_vm::Value::Aggregate(jai_vm::AggregateValue {
                    ty: empty_ty,
                    fields: BTreeMap::new(),
                }),
            )
            .unwrap();
    }
    let image = builder.build().unwrap();
    let emitter = LlvmModuleEmitter::new(&types, &constants, &target);
    assert_eq!(emitter.data_image_root_size(empty_ty).unwrap(), 0);
    let module = emitter
        .with_data_image(&image)
        .object_fixture(&[], &LlvmCodegenOptions::default())
        .unwrap();
    for symbol in ["first_empty", "second_empty"] {
        assert!(
            module
                .lines()
                .find(|line| line.starts_with(&format!("@{symbol} = alias [0 x i64],")))
                .is_some_and(|line| line.contains("@__jai_image_first_empty_")),
            "{module}"
        );
    }
    let root = jai_test_support::TestRoot::new("llvm-empty-array-image");
    std::fs::write(root.join("empty.o"), &module.object).unwrap();
}

#[test]
fn canonical_integer_alias_data_image_roots_keep_fixed_width() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S64));
    let uint = types.intern(Type::Primitive(PrimitiveType::U64));
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let int_array = types.intern(Type::FixedArray {
        element: int,
        length: 2,
    });
    let uint_array = types.intern(Type::FixedArray {
        element: uint,
        length: 2,
    });
    let s64_array = types.intern(Type::FixedArray {
        element: s64,
        length: 2,
    });
    let constants = ConstantInterner::new();
    let target = jai_semantic_model::FrozenTarget::with_layout(
        TargetSpec::with_layout(
            jai_semantic_model::Target::LinuxX64,
            TargetSpec::linux_x86_64().layout().with_int_size(4),
        )
        .unwrap(),
    );
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    assert_eq!(int_array, s64_array);
    assert_eq!(emitter.data_image_root_size(int_array).unwrap(), 16);
    assert_eq!(emitter.data_image_root_size(uint_array).unwrap(), 16);
    assert_eq!(emitter.data_image_root_size(s64_array).unwrap(), 16);
    assert_eq!(inspect_type(&emitter, |types| types.ty(int)), "i64");
    assert_eq!(inspect_type(&emitter, |types| types.ty(uint)), "i64");
    assert_eq!(inspect_type(&emitter, |types| types.ty(s64)), "i64");

    // Keep the alias root after the fixed-width root to exercise the
    // canonical 8-byte integer element size in the shared image.
    let image = DataImage {
        bytes: vec![0; 32],
        roots: vec![
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "s64_array".into(),
                ty: s64_array,
                offset: 0,
            },
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "int_array".into(),
                ty: int_array,
                offset: 16,
            },
        ],
        allocations: Vec::new(),
        relocations: Vec::new(),
    };
    let ir = emitter.with_data_image(&image).emit_module(&[]).unwrap();
    assert!(ir.contains("@s64_array = alias [2 x i64]"), "IR: {ir}");
    assert!(ir.contains("@int_array = alias [2 x i64]"), "IR: {ir}");
}

#[test]
fn emits_static_pointer_relocations_between_native_data_allocations() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut aggregates = AggregateStore::new();
    let root_definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PackedPointerRoot".into(),
        source_fingerprint: 12601,
    });
    let root_ty = types.intern(Type::Aggregate {
        definition: root_definition,
        arguments: Vec::new(),
    });
    let root_definition_data = aggregates.get_mut(root_definition).unwrap();
    root_definition_data.no_padding = true;
    root_definition_data.publish_test_fields(vec![
        (
            "marker".into(),
            jai_semantic_model::test_fixtures::default_field(u8),
            Vec::new(),
        ),
        (
            "pointer".into(),
            jai_semantic_model::test_fixtures::default_field(pointer),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        root_definition,
    );
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let mut layouts = LayoutStore::new();
    let root_layout = layouts
        .layout_of(&types, &aggregates, root_ty, &target)
        .unwrap();
    let root_layout = layouts.get(root_layout).unwrap();
    let pointer_field = root_layout
        .fields
        .iter()
        .find(|field| field.name == "pointer")
        .unwrap();
    let pointer_offset = pointer_field.offset;
    let pointer_size = layouts.get(pointer_field.layout).unwrap().size;
    assert_eq!(
        (
            root_layout.size,
            root_layout.align,
            pointer_offset,
            pointer_size
        ),
        (9, 1, 1, 8)
    );
    let constants = ConstantInterner::new();
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(20), signature);
    let entry = builder.create_block();
    let root = builder.add_data_image_place(
        root_ty,
        1,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(3)),
        "root",
    );
    let pointer_place = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("pointer", pointer, pointer_offset).layout(
                pointer_size,
                LayoutFieldRole::Physical {
                    overlay_group: None,
                },
            ),
            None,
        )
        .unwrap();
    let value = builder.append_load(entry, pointer_place, None).unwrap();
    let target_place = builder
        .append_project_dereference(entry, value, s32, 4, None)
        .unwrap();
    let loaded_target = builder.append_load(entry, target_place, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded_target],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let image = DataImage {
        bytes: vec![
            0xA7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 37, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0,
        ],
        roots: vec![
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "root".into(),
                ty: root_ty,
                offset: 0,
            },
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "target".into(),
                ty: s32,
                offset: 12,
            },
        ],
        allocations: vec![
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "root".into(),
                offset: 0,
                size: 9,
                align: 8,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "target".into(),
                offset: 12,
                size: 4,
                align: 4,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "aligned".into(),
                offset: 16,
                size: 16,
                align: 8,
            },
        ],
        relocations: vec![
            jai_semantic_model::DataImageRelocation {
                offset: 1,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation("target".into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            },
            jai_semantic_model::DataImageRelocation {
                offset: 24,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation("target".into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            },
        ],
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .object_fixture(
            &[("relocation_probe", &function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
    assert!(
        ir.contains("hidden global <{ [1 x i8], ptr, [15 x i8], ptr }>"),
        "IR: {ir}"
    );
    assert!(
        !ir.contains(" = global <{"),
        "a relocated image must not emit per-allocation packed backing globals: {ir}"
    );
    assert!(
        ir.lines().any(
            |line| line.contains(" = load ptr, ptr getelementptr") && line.ends_with("align 1")
        ),
        "packed pointer member load must use its actual alignment: {ir}"
    );
    assert!(ir.contains(", i64 12)"), "IR: {ir}");
    let root_dir = jai_test_support::TestRoot::new(
        "emits-static-pointer-relocations-between-native-data-allocations",
    );
    let object = root_dir.join("codegen-llvm-relocation.o");
    std::fs::write(&object, &ir.object).unwrap();
    let object_bytes = std::fs::read(&object).unwrap();
    let parsed = object::read::File::parse(&*object_bytes).unwrap();
    let data = parsed
        .sections()
        .find(|section| section.name().ok() == Some(jai_runtime_abi::snapshot::PAYLOAD_SECTION))
        .expect("native data section");
    let root_symbol = parsed
        .symbols()
        .find(|symbol| {
            symbol.name().is_ok_and(|name| {
                name.starts_with("__jai_image_root_") && !name.contains("_allocation_")
            })
        })
        .expect("whole-image carrier symbol");
    assert_eq!(
        root_symbol.size(),
        32,
        "whole-image carrier must preserve every serialized byte"
    );
    let root_section_offset = root_symbol.address() - data.address();
    assert!(
        data.relocations()
            .any(|(offset, _)| offset == root_section_offset + 1),
        "relocation must remain at carrier-relative offset 1"
    );
    assert!(
        data.relocations()
            .any(|(offset, _)| offset == root_section_offset + 24),
        "aligned relocation must remain at original image offset 24"
    );
    let startup_source = root_dir.join("codegen-llvm-relocation-start.s");
    let startup_object = root_dir.join("codegen-llvm-relocation-start.o");
    let executable = root_dir.join("codegen-llvm-relocation");
    std::fs::write(
        &startup_source,
        jai_no_context_exit_startup("relocation_probe"),
    )
    .unwrap();
    assert!(
        std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 37);
}

#[test]
fn writes_through_a_relocated_native_data_image_pointer() {
    let mut types = TypeInterner::new();
    let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let mut aggregates = AggregateStore::new();
    let root_definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: "PackedPointerWriteRoot".into(),
        source_fingerprint: 12602,
    });
    let root_ty = types.intern(Type::Aggregate {
        definition: root_definition,
        arguments: Vec::new(),
    });
    let root_definition_data = aggregates.get_mut(root_definition).unwrap();
    root_definition_data.no_padding = true;
    root_definition_data.publish_test_fields(vec![
        (
            "marker".into(),
            jai_semantic_model::test_fixtures::default_field(u8),
            Vec::new(),
        ),
        (
            "pointer".into(),
            jai_semantic_model::test_fixtures::default_field(pointer),
            Vec::new(),
        ),
    ]);
    jai_semantic_model::test_fixtures::complete_empty_member_products(
        &mut aggregates,
        root_definition,
    );
    let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
    let mut layouts = LayoutStore::new();
    let root_layout = layouts
        .layout_of(&types, &aggregates, root_ty, &target)
        .unwrap();
    let root_layout = layouts.get(root_layout).unwrap();
    let pointer_field = root_layout
        .fields
        .iter()
        .find(|field| field.name == "pointer")
        .unwrap();
    let pointer_offset = pointer_field.offset;
    let pointer_size = layouts.get(pointer_field.layout).unwrap().size;
    assert_eq!(
        (
            root_layout.size,
            root_layout.align,
            pointer_offset,
            pointer_size
        ),
        (9, 1, 1, 8)
    );
    let mut constants = ConstantInterner::new();
    let forty_one = constants.intern(ConstantValue::Integer(41.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(21), signature);
    let entry = builder.create_block();
    let root = builder.add_data_image_place(
        root_ty,
        1,
        jai_jir::GlobalKey::new(jai_base::UnitId(1), jai_jir::GlobalDeclarationId(4)),
        "root",
    );
    let pointer_place = builder
        .append_project_member(
            entry,
            root,
            jai_jir::MemberProjection::new("pointer", pointer, pointer_offset).layout(
                pointer_size,
                LayoutFieldRole::Physical {
                    overlay_group: None,
                },
            ),
            None,
        )
        .unwrap();
    let value = builder.append_load(entry, pointer_place, None).unwrap();
    let target_place = builder
        .append_project_dereference(entry, value, s32, 4, None)
        .unwrap();
    let replacement = builder
        .append_constant(entry, s32, forty_one, None)
        .unwrap();
    builder
        .append_store(entry, target_place, replacement, None)
        .unwrap();
    let loaded_target = builder.append_load(entry, target_place, None).unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Return {
                values: vec![loaded_target],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let image = DataImage {
        bytes: vec![
            0xA7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 37, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0,
        ],
        roots: vec![
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "root".into(),
                ty: root_ty,
                offset: 0,
            },
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "target".into(),
                ty: s32,
                offset: 12,
            },
        ],
        allocations: vec![
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "root".into(),
                offset: 0,
                size: 9,
                align: 8,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "target".into(),
                offset: 12,
                size: 4,
                align: 4,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "aligned".into(),
                offset: 16,
                size: 16,
                align: 8,
            },
        ],
        relocations: vec![
            jai_semantic_model::DataImageRelocation {
                offset: 1,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation("target".into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            },
            jai_semantic_model::DataImageRelocation {
                offset: 24,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation("target".into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            },
        ],
    };
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image)
        .object_fixture(
            &[("relocation_write_probe", &function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
    assert!(
        ir.lines().any(
            |line| line.contains(" = load ptr, ptr getelementptr") && line.ends_with("align 1")
        ),
        "packed pointer member load must use its actual alignment: {ir}"
    );
    let root_dir =
        jai_test_support::TestRoot::new("writes-through-a-relocated-native-data-image-pointer");
    let object = root_dir.join("codegen-llvm-relocation-write.o");
    std::fs::write(&object, &ir.object).unwrap();
    let startup_source = root_dir.join("codegen-llvm-relocation-write-start.s");
    let startup_object = root_dir.join("codegen-llvm-relocation-write-start.o");
    let executable = root_dir.join("codegen-llvm-relocation-write");
    std::fs::write(
        &startup_source,
        jai_no_context_exit_startup("relocation_write_probe"),
    )
    .unwrap();
    assert!(
        std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["--target=x86_64-unknown-linux-gnu", "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(
        jai_link::OutputKind::Executable,
        &executable,
        jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    );
    plan.objects.push(object.clone());
    let mut startup = jai_link::StartupPlan::new("_start");
    startup.objects.push(startup_object.clone());
    plan.startup = Some(startup);
    required_linker().link(&plan).unwrap();
    check_linux_x64_executable(&executable, 41);
}

#[test]
fn emits_data_image_relocation_with_a_byte_addend() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let bytes_ty = types.intern(Type::FixedArray {
        element: u8_ty,
        length: 8,
    });
    let pointer_ty = types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let image = DataImage {
        bytes: vec![0; 16],
        roots: vec![
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "backing".into(),
                ty: bytes_ty,
                offset: 0,
            },
            jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: "interior".into(),
                ty: pointer_ty,
                offset: 8,
            },
        ],
        allocations: vec![
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "backing".into(),
                offset: 0,
                size: 8,
                align: 1,
            },
            jai_semantic_model::DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "interior".into(),
                offset: 8,
                size: 8,
                align: 8,
            },
        ],
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 8,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation("backing".into()),
            addend: 3,
            callable: None,
            callable_signature: None,
        }],
    };
    let constants = ConstantInterner::new();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .with_data_image(&image)
    .emit_module(&[])
    .unwrap();

    assert!(ir.contains(", i64 3)"), "IR: {ir}");
}

#[test]
fn emits_function_relocations_in_native_data_images() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
    let float64 = types.intern(Type::Primitive(PrimitiveType::F64));
    let procedure = types.intern(Type::Procedure {
        parameters: vec![
            jai_semantic_model::ProcedureParameter {
                name: None,
                ty: s64,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            },
            jai_semantic_model::ProcedureParameter {
                name: None,
                ty: float64,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            },
        ],
        returns: vec![s64],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut constants = ConstantInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let function_signature = ExecutableSignature {
        parameters: vec![s64, float64],
        returns: vec![s64],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let call_signature = ExecutableSignature {
        parameters: vec![s32],
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    // The data-image emitter is tested independently of function-body
    // construction; an external call exercises a second signature for the
    // function whose address is stored in the image.
    let mut empty = FunctionBuilder::new(jai_jir::SignatureId(93), ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    empty.register_signature(jai_jir::SignatureId(94), call_signature);
    let empty_entry = empty.create_block();
    let one = empty.append_constant(empty_entry, s32, one, None).unwrap();
    empty
        .append_call(
            empty_entry,
            Callee::Direct {
                symbol: "__jai_initializer_Box".into(),
                signature: jai_jir::SignatureId(94),
            },
            vec![one],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    empty
        .set_terminator(
            empty_entry,
            jai_jir::Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let function = empty.finish().unwrap();
    let image = DataImage {
        bytes: vec![0; 8],
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "initializer".into(),
            ty: procedure,
            offset: 0,
        }],
        allocations: vec![jai_semantic_model::DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "initializer".into(),
            offset: 0,
            size: 8,
            align: 8,
        }],
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 0,
            target: jai_semantic_model::DataImageRelocationTarget::Function(
                "__jai_initializer_Box".into(),
            ),
            addend: 0,
            callable: None,
            callable_signature: None,
        }],
    };
    let target = TargetSpec::linux_x86_64();
    let address_plan = jai_abi::plan_abi(
        &types,
        &aggregates,
        target,
        &jai_abi::AbiSignature::new(
            &function_signature.parameters,
            &function_signature.returns,
            jai_semantic_model::CallingConvention::Jai,
            false,
        ),
    )
    .unwrap();
    let frozen_target = jai_semantic_model::FrozenTarget::with_layout(target);
    let ir =
        LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &frozen_target)
            .with_data_image(&image)
            .with_data_image_function_signatures(BTreeMap::from([(
                "__jai_initializer_Box".into(),
                (function_signature, address_plan),
            )]))
            .emit_module(&[("probe", &function)])
            .unwrap();
    assert!(ir.contains("ptr @__jai_initializer_Box"), "IR: {ir}");
    assert!(
        ir.lines().any(
            |line| line.starts_with("declare i32 @__jai_initializer_Box(i32)")
                && ir_attributes(&ir, line).contains("nobuiltin")
        ),
        "the first call signature should provide the single function declaration: {ir}"
    );
    assert!(
        ir.contains("call i32 @__jai_initializer_Box(i32 1)"),
        "the call must retain its own ABI type alongside the relocation: {ir}"
    );
}

#[test]
fn emits_nobuiltin_for_data_image_only_function_declarations() {
    let mut types = TypeInterner::new();
    let s32_ty = types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer_ty = types.intern(Type::Pointer {
        pointee: s32_ty,
        typed: false,
    });
    let constants = ConstantInterner::new();
    let image = DataImage {
        bytes: vec![0; 8],
        roots: vec![jai_semantic_model::DataImageRoot {
            one_past: false,
            symbol: "callback_storage".into(),
            ty: pointer_ty,
            offset: 0,
        }],
        allocations: vec![jai_semantic_model::DataImageAllocation {
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            symbol: "callback_storage".into(),
            offset: 0,
            size: 8,
            align: 8,
        }],
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 0,
            target: jai_semantic_model::DataImageRelocationTarget::Function(
                "foreign_data_only".into(),
            ),
            addend: 0,
            callable: None,
            callable_signature: None,
        }],
    };
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32_ty],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let aggregates = AggregateStore::new();
    let target_spec = TargetSpec::linux_x86_64();
    let plan = jai_abi::plan_abi(
        &types,
        &aggregates,
        target_spec,
        &jai_abi::AbiSignature::c(&[], &[s32_ty], jai_abi::CResultPolicy::Default).unwrap(),
    )
    .unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::with_layout(target_spec),
    )
    .with_data_image(&image)
    .with_data_image_function_signatures(BTreeMap::from([(
        "foreign_data_only".into(),
        (signature, plan),
    )]))
    .emit_module(&[])
    .unwrap();

    assert!(ir.contains("ptr @foreign_data_only"), "IR: {ir}");
    assert!(
        ir.lines()
            .any(|line| line.starts_with("declare i32 @foreign_data_only()")
                && ir_attributes(&ir, line).contains("nobuiltin")),
        "data-image-only JIR endpoint lacks nobuiltin:\n{ir}"
    );
}

#[test]
fn reads_initialized_global_data_before_any_native_call() {
    jai_base::run_on_compiler_stack(|| {
        // The backend receives finalized storage; source initializer evaluation
        // is not part of this test. Verify it from an independent ELF caller.
        let mut types = TypeInterner::new();
        let int = types.intern(Type::Primitive(PrimitiveType::S32));
        let wide = types.intern(Type::Primitive(PrimitiveType::S64));
        let mut constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let mut data = DataImage {
            bytes: vec![0; 24],
            roots: vec![],
            allocations: vec![],
            relocations: vec![],
        };
        let mut b = FunctionBuilder::new(jai_jir::SignatureId(240), ExecutableSignature {
            parameters: vec![],
            returns: vec![int],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        });
        let block = b.create_block();
        let cells = [
            ("counter", int, 7i64, 0usize, 4usize),
            ("copy", int, 7, 4, 4),
            ("next", int, 8, 8, 4),
            ("converted", wide, 7, 16, 8),
        ];
        let mut sum = None;
        for (index, (symbol, ty, bits, offset, size)) in cells.into_iter().enumerate() {
            data.bytes[offset..offset + size].copy_from_slice(&bits.to_le_bytes()[..size]);
            data.roots.push(jai_semantic_model::DataImageRoot {
                one_past: false,
                symbol: symbol.into(),
                ty,
                offset: offset as u64,
            });
            data.allocations
                .push(jai_semantic_model::DataImageAllocation {
                    carrier: None,
                    symbol: symbol.into(),
                    offset: offset as u64,
                    size: size as u64,
                    align: size as u64,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                });
            let place = b.add_data_image_place(
                ty,
                size as u32,
                jai_jir::GlobalKey::new(UnitId(1), jai_jir::GlobalDeclarationId(index as u32)),
                symbol,
            );
            if symbol == "counter" {
                let v = b
                    .append_constant(
                        block,
                        ty,
                        constants.intern(ConstantValue::Integer(13.into())),
                        None,
                    )
                    .unwrap();
                b.append_store(block, place, v, None).unwrap();
            }
            let mut v = b.append_load(block, place, None).unwrap();
            if ty == wide {
                v = b
                    .append_cast(block, int, v, CastKind::Truncate, None)
                    .unwrap();
            }
            sum = Some(match sum {
                Some(prev) => b
                    .append_binary(
                        block,
                        int,
                        prev,
                        v,
                        BinaryOp::Add,
                        OverflowMode::Wrapping,
                        None,
                    )
                    .unwrap(),
                None => v,
            });
        }
        b.set_terminator(
            block,
            Terminator::Return {
                values: vec![sum.unwrap()],
            },
            None,
        )
        .unwrap();
        let entry = b.finish().unwrap();
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let counter = "counter";
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .with_data_image(&data)
            .object_fixture(&[("main", &entry)], &LlvmCodegenOptions::default())
            .unwrap();
        let root = jai_test_support::TestRoot::new(
            "links-a-semantic-global-initializer-into-a-native-entry",
        );
        let compiler_object = root.join("codegen-llvm-semantic-global.o");
        let startup_source = root.join("codegen-llvm-semantic-start.s");
        let startup_object = root.join("codegen-llvm-semantic-start.o");
        let executable = root.join("codegen-llvm-semantic");
        std::fs::write(&compiler_object, &ir.object).unwrap();
        std::fs::write(&startup_source, format!(".text\n.globl _start\n_start:\n  movl {counter}(%rip), %eax\n  cmpl $7, %eax\n  jne .Lbad\n  sub $16, %rsp\n  mov %rsp, %rdi\n  call main\n  mov (%rsp), %edi\n  jmp .Lexit\n.Lbad:\n  mov $99, %edi\n.Lexit:\n  mov $60, %eax\n  syscall\n")).unwrap();
        assert!(
            std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["--target=x86_64-unknown-linux-gnu", "-c"])
                .arg(&startup_source)
                .arg("-o")
                .arg(&startup_object)
                .status()
                .unwrap()
                .success()
        );
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            &executable,
            jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        );
        plan.objects.push(compiler_object.clone());
        let mut startup = jai_link::StartupPlan::new("_start");
        startup.objects.push(startup_object.clone());
        plan.startup = Some(startup);
        required_linker().link(&plan).unwrap();
        check_linux_x64_executable(&executable, 35);
    });
}

#[test]
fn ordinary_data_scope_call_reports_its_source_expression() {
    jai_base::run_on_compiler_stack(|| {
        for source in [
            b"make :: () -> s32 #no_context { return 19; }\nvalue := make();\n".as_slice(),
            b"#no_reset calls: s32 = 0;\nmake :: () -> s32 #no_context { calls += 1; return 19; }\nvalue := make();\n".as_slice(),
        ] {
            let root=jai_test_support::TestRoot::new("ordinary-data-scope-call");
            let path=root.join("fixture.jai");
            std::fs::write(&path,[source,b"\nmain :: () -> s32 #no_context {return value;}"].concat()).unwrap();
            let checked=jai_session::check_entry(&path,&jai_session::SessionConfig::default()).unwrap();
            let [diagnostic]=checked.diagnostics() else {panic!("expected one diagnostic: {:?}",checked.diagnostics())};
            assert_eq!(diagnostic.message,"expression is not a compile-time constant");
            assert!(!checked.is_ok());
            let start = source
                .windows(6)
                .position(|value| value == b"make()")
                .unwrap();
            let (file, range) = diagnostic.location.expect("data scope expression has a source");
            assert_eq!(checked.source_path(file), Some(path.as_path()));
            assert_eq!(range, jai_base::TextRange::new(start, start + 6));
        }
    });
}
#[test]
fn sparse_image_keeps_relocated_interior_pointer_and_alias_aligned() {
    use jai_semantic_model::{
        DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation, DataImageRoot,
    };
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let mut types = TypeInterner::new();
    let word = types.intern(Type::Primitive(PrimitiveType::U64));
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    // At 32-byte alignment the first two blocks leave 16 + 24 bytes,
    // so only 8 bytes of padding are needed. The live word ends that run:
    // its padding cannot be combined with the third block's 24 bytes.
    let allocation = |symbol: &str, offset, size, align| DataImageAllocation {
        carrier: None,
        symbol: symbol.into(),
        offset,
        size,
        align,
        origin: DataImageAllocationOrigin::ImageOwned,
    };
    let mut bytes = vec![0; 65648];
    bytes[65552] = 17;
    let image = DataImage {
        bytes,
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "interior".into(),
            ty: word,
            offset: 32,
        }],
        allocations: vec![
            allocation("zero_block", 8, 32784, 8),
            allocation("second_zero_block", 32792, 32760, 8),
            allocation("live", 65552, 8, 8),
            allocation("third_zero_block", 65560, 56, 8),
            allocation("slot", 65632, 16, 32),
        ],
        relocations: vec![DataImageRelocation {
            offset: 65632,
            target: DataImageRelocationTarget::Allocation("zero_block".into()),
            addend: 24,
            callable: None,
            callable_signature: None,
        }],
    };
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .with_data_image(&image);
    let llvm = jai_llvm::CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
    let context = llvm.context().unwrap();
    let (module, requirements) = crate::build_standalone_module(&emitter, &context, &[]).unwrap();
    let (object, _) = required_toolchain()
        .compile_module(
            &llvm,
            module,
            requirements,
            &target,
            &LlvmCodegenOptions::default(),
            LlvmOutputFormat::Object,
            &[],
        )
        .unwrap();
    assert!(object.len() < 65536);
    let obj = object::File::parse(&*object).unwrap();
    let interior = obj.symbol_by_name("interior").unwrap();
    let bss = obj
        .section_by_index(interior.section_index().unwrap())
        .unwrap();
    assert_eq!(bss.kind(), object::SectionKind::UninitializedData);
    assert_eq!(interior.address(), 32);
    assert!(bss.align() >= 32);
    let slot = obj.symbol_by_name("slot").unwrap();
    let data = obj.section_by_index(slot.section_index().unwrap()).unwrap();
    let live = obj.symbol_by_name("live").unwrap();
    assert_eq!(live.section_index(), slot.section_index());
    assert_eq!(live.address(), 16);
    assert_eq!(data.data().unwrap()[16], 17);
    assert_eq!(slot.address(), 64);
    assert!(data.relocations().any(|(offset, r)| {
        let object::RelocationTarget::Symbol(index) = r.target() else {
            return false;
        };
        let symbol = obj.symbol_by_index(index).unwrap();
        offset == slot.address()
            && symbol.section_index() == interior.section_index()
            && i128::from(symbol.address()) + i128::from(r.addend())
                == i128::from(interior.address())
    }));
}

#[test]
fn reflection_and_mutable_storage_have_distinct_carriers() {
    jai_base::run_on_compiler_stack(|| {
        let source = SourceProgram::build(
            br#"
            Entry :: struct { value: int; }
            label := "ready";
            read :: () -> string #no_context { return type_info(Entry).members[0].name; }
            main :: () #no_context { if label.count label = read(); }
        "#,
            &[],
            jai_semantic_model::Target::LinuxX64,
        );
        // Backing bytes must be reachable by relocation, not by linker name.
        let data = source.0.native_inputs().unwrap().data_image().unwrap();
        let index = data.storage_index().unwrap();
        let backings = data
            .relocations
            .iter()
            .filter_map(|r| match &r.target {
                DataImageRelocationTarget::Allocation(name)
                    if index.root(name).is_none() && index.allocation(name).is_some() =>
                {
                    Some(jai_jir::native_symbol(name))
                },
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        assert!(!backings.is_empty());
        let image = source.image();
        let target = FrozenTarget::with_layout(*image.target());
        let mut emitter = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        );
        let ir = emitter.emit_executable_graph(&source.0).unwrap();
        let globals = ir
            .lines()
            .filter(|line| line.starts_with('@'))
            .collect::<Vec<_>>();
        assert!(
            globals
                .iter()
                .any(|line| line.contains("_constants = hidden constant <{")
                    && line.contains("ptr ")),
            "{globals:?}"
        );
        assert!(
            globals
                .iter()
                .any(|line| line.starts_with("@__jai_type_info_")
                    && line.contains("_members = alias")
                    && line.contains("_constants")),
            "{globals:?}"
        );
        assert!(
            globals
                .iter()
                .any(|line| line.contains(" = hidden global <{")
                    && line.contains(".data.rjai.snapshot")),
            "{globals:?}"
        );
        for line in globals {
            let name = line[1..].split_whitespace().next().unwrap();
            assert!(!backings.contains(name), "unexpected image label {name}");
        }
        let split = CguOptions {
            jobs: 2,
            min_functions: 0,
            ..Default::default()
        };
        let compiled = required_toolchain()
            .compile_certified_program_cgus(&mut emitter, &source.0, &Default::default(), split)
            .unwrap();
        assert_eq!(compiled.objects.len(), split.jobs);
        for bytes in &compiled.objects {
            let object = object::File::parse(bytes.as_slice()).unwrap();
            for symbol in object.symbols() {
                let name = symbol.name().unwrap();
                assert!(
                    !backings.contains(name),
                    "unexpected split image label {name}"
                );
            }
        }
    });
}

#[test]
fn artifact_exports_only_public_aliases_not_their_implementation_or_storage() {
    use jai_semantic_model::Target;
    jai_base::run_on_compiler_stack(|| {
        // Select object output before Runtime_Support can consume the entry flag.
        let root = jai_test_support::TestRoot::new("llvm-exports");
        let build = root.join("build.jai");
        std::fs::write(&build, b"").unwrap();
        let config = SourceProgram::config(Target::LinuxX64);
        let mut session = jai_session::MultiWorkspaceSession::open(&build, &config).unwrap();
        let mut options = session
            .build_options(jai_session::WorkspaceId::BUILD)
            .unwrap()
            .clone();
        options.output_type = jai_session::OutputType::OBJECT_FILE;
        let object = session.create_workspace(options).unwrap();
        session
            .add_build_string(
                object,
                br#"
            #program_export "shared_counter" count: s32 = 41;
            #program_export "read_counter" read_local_count :: () -> s32 #c_call { return count; }
            "#
                .to_vec(),
            )
            .unwrap();
        let plan = session.prepare_native(object).unwrap();
        assert!(plan.checked.is_ok(), "{:?}", plan.checked.diagnostics());
        let source = SourceProgram(std::sync::Arc::new(plan.certified));
        assert_eq!(source.0.root_kind(), &jai_jir::JirRootKind::Artifact);
        let image = source.image();
        let target = FrozenTarget::with_layout(*image.target());
        let ir = LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &target,
        )
        .emit_executable_graph(&source.0)
        .unwrap();
        let implementation = source.symbol("read_local_count");
        assert!(
            ir.contains(&format!(
                "@read_counter = alias i32 (), ptr @{implementation}"
            )),
            "{ir}"
        );
        assert!(
            ir.lines().any(|line| line.starts_with("define internal ")
                && line.contains(&format!("@{implementation}("))),
            "{ir}"
        );
        assert!(ir.contains("@shared_counter = alias i32,"), "{ir}");
        let inputs = source.0.native_inputs().unwrap();
        let storage = &inputs.global_exports()[0].storage_symbol;
        assert!(
            ir.contains(&format!("@{storage} = internal alias i32,")),
            "{ir}"
        );
        let mut carriers = ir.lines().filter(|line| line.starts_with("@__jai_image_"));
        assert!(carriers.clone().next().is_some());
        assert!(carriers.all(|line| line.contains(" = internal ")), "{ir}");
    });
}
