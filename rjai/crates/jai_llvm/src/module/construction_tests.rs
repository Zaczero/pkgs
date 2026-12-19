//! Public construction path: no textual IR enters these tests.

use crate::{
    Attribute, AttributeIndex, BinaryOperation, CodeGenLevel, Context, DebugEmission, DebugGlobal,
    DebugSubprogram, IntegerFlags, Llvm, ModuleFlagBehavior, PassOptions, RelocationModel,
    TargetMachine,
};

#[test]
fn builds_i128_function_with_debug_records_and_multiple_global_attachments() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("direct-builder").unwrap();
    let wide = context.int_type(128).unwrap();
    let pointer = context.pointer_type(0).unwrap();
    let sig = context.function_type(wide, &[pointer], false).unwrap();
    let function = module.add_function("wide_add", &sig).unwrap();
    function
        .add_attribute(AttributeIndex::Parameter(0), Attribute::CapturesNone)
        .unwrap();
    let bb = module.append_basic_block(&function, "entry").unwrap();
    let mut builder = module.builder().unwrap();
    builder.position_at_end(&bb).unwrap();

    let di = module.di_builder().unwrap();
    assert!(module.di_builder().is_err());
    assert!(module.verify().is_err());
    module
        .add_module_flag(
            ModuleFlagBehavior::Warning,
            "Debug Info Version",
            module.debug_metadata_version(),
        )
        .unwrap();
    let file = di.create_file("direct.jai", ".").unwrap();
    let unit = di
        .create_compile_unit(file, "jai", false, DebugEmission::Full)
        .unwrap();
    let debug_wide = di
        .create_basic_type("u128", 128, crate::DwarfEncoding::Unsigned as u32, 0)
        .unwrap();
    let debug_ptr = di.create_pointer_type(None, 64, 64, 0, "ptr").unwrap();
    let debug_sig = di
        .create_subroutine_type(file, &[Some(debug_wide), Some(debug_ptr)], 0)
        .unwrap();
    let program = di
        .create_subprogram(&DebugSubprogram {
            name: "wide_add",
            linkage_name: "wide_add",
            scope: file.scope(),
            file,
            line: 1,
            scope_line: 1,
            ty: debug_sig,
            local: false,
            definition: true,
            optimized: false,
            flags: 0,
        })
        .unwrap();
    function.set_subprogram(program).unwrap();
    let location = di
        .create_debug_location(2, 1, program.local_scope(), None)
        .unwrap();
    builder.set_current_debug_location2(Some(location)).unwrap();
    let variable = di
        .create_auto_variable(program.local_scope(), file, "sum", 2, debug_wide, 128)
        .unwrap();
    let expression = di.create_expression(&[]).unwrap();

    let slot = builder.build_alloca(wide, c"slot").unwrap();
    slot.set_alignment(16).unwrap();
    let large = module
        .const_int_arbitrary_precision(wide, &[42, 1])
        .unwrap();
    let one = module.const_int(wide, 1, false).unwrap();
    builder
        .build_store(&large, &slot)
        .unwrap()
        .set_alignment(16)
        .unwrap();
    let input = builder.build_load2(wide, &slot, c"input").unwrap();
    input.set_alignment(16).unwrap();
    let sum = builder
        .build_binary(
            BinaryOperation::Add,
            &input,
            &one,
            IntegerFlags {
                nuw: true,
                ..IntegerFlags::default()
            },
            c"sum",
        )
        .unwrap();
    di.insert_dbg_value_record_at_end(&sum, variable, expression, location, &bb)
        .unwrap();
    builder.build_ret(&sum).unwrap();

    let global = module.add_global(wide, "shared_storage").unwrap();
    global.set_initializer(&large).unwrap();
    let append = context.llvm.api().LLVMGlobalAddMetadata.is_some();
    for (name, line) in [("first_source", 4), ("second_source", 5)] {
        let metadata = di
            .create_global_variable_expression(&DebugGlobal {
                name,
                linkage_name: "shared_storage",
                scope: unit.scope(),
                file,
                line,
                ty: debug_wide,
                local: false,
                expression,
                align_bits: 128,
            })
            .unwrap();
        let attached = global.global_add_metadata(metadata);
        if line == 5 && !append {
            let error = attached.unwrap_err();
            assert_eq!(error.kind(), crate::LlvmErrorKind::UnsupportedOption);
            assert!(error.to_string().contains("LLVMGlobalAddMetadata"));
        } else {
            attached.unwrap();
        }
    }
    di.finalize();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    assert!(ir.contains("alloca i128, align 16"), "{ir}");
    assert!(ir.contains("i128 18446744073709551658"), "{ir}");
    assert!(
        ir.contains("add nuw i128") && ir.contains("ret i128 %sum"),
        "{ir}"
    );
    assert!(ir.contains("#dbg_value(i128 %sum"), "{ir}");
    assert!(ir.contains("ptr captures(none)"), "{ir}");
    assert!(
        ir.contains("name: \"first_source\"") && ir.contains("name: \"second_source\""),
        "{ir}"
    );
    let shared = ir
        .lines()
        .find(|line| line.starts_with("@shared_storage = "))
        .unwrap();
    assert_eq!(
        shared.matches("!dbg !").count(),
        if append { 2 } else { 1 },
        "{ir}"
    );
    // On providers without append, the original attachment was not replaced.
    let id = shared
        .split("!dbg ")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap();
    let expr = ir
        .lines()
        .find(|line| line.starts_with(&format!("{id} = !DIGlobalVariableExpression(")))
        .unwrap();
    let var = expr
        .split("var: ")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap();
    assert!(
        ir.lines().any(|line| line.starts_with(&format!("{var} = "))
            && line.contains("name: \"first_source\"")),
        "{ir}"
    );
}

#[test]
fn rejects_foreign_and_stale_operands_before_ffi() {
    let llvm = crate::CodegenProcess::claim(crate::CodegenMode::Normal, &[]).unwrap();
    let context = llvm.context().unwrap();
    let other_context = llvm.context().unwrap();
    let module = context.module("one").unwrap();
    let other = context.module("two").unwrap();
    let ty = context.int_type(32).unwrap();
    assert!(
        context
            .array_type2(other_context.int_type(32).unwrap(), 1)
            .is_err()
    );
    assert!(module.const_int_arbitrary_precision(ty, &[0, 0]).is_err());
    let sig = context.function_type(ty, &[], false).unwrap();
    let function = module.add_function("entry", &sig).unwrap();
    let block = module.append_basic_block(&function, "entry").unwrap();
    let mut builder = module.builder().unwrap();
    builder.position_at_end(&block).unwrap();
    let foreign = other.const_int(ty, 42, false).unwrap();
    assert!(builder.build_ret(&foreign).is_err());
    builder
        .build_ret(&module.const_int(ty, 42, false).unwrap())
        .unwrap();
    module.verify().unwrap();
    let target = TargetMachine::new(
        &llvm,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        "generic",
        "",
        CodeGenLevel::Default,
        RelocationModel::Default,
    )
    .unwrap();
    module.set_target(&target).unwrap();
    target
        .run_passes(&module, "default<O2>", &PassOptions::default())
        .unwrap();
    assert!(builder.position_at_end(&block).is_err());
    assert!(module.append_basic_block(&function, "stale").is_err());
    assert!(block.insert_after("stale").is_err());
}

#[test]
fn builds_vector_carrier_freeze_and_symbol_attributes() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("carrier").unwrap();
    let float = context.float_type().unwrap();
    let int = context.int_type(32).unwrap();
    let carrier = context.vector_type(float, 2).unwrap();
    let zero = module.const_int(int, 0, false).unwrap();
    let one = module.const_real(float, 1.0).unwrap();
    let two = module.const_real(float, 2.0).unwrap();
    let vector = module.const_vector(&[&one, &two]).unwrap();
    assert!(vector.ty() == carrier);
    assert!(module.const_vector(&[]).is_err());
    assert!(module.const_vector(&[&one, &zero]).is_err());

    let signature = context.function_type(carrier, &[int], false).unwrap();
    let function = module.add_function("exported_carrier", &signature).unwrap();
    function
        .as_value()
        .unwrap()
        .set_dll_storage_class(crate::DllStorageClass::Export)
        .unwrap();
    for attribute in [
        Attribute::NoBuiltin,
        Attribute::NoRedZone,
        Attribute::UWTableAsync,
    ] {
        function
            .add_attribute(AttributeIndex::Function, attribute)
            .unwrap();
    }
    function.add_string_attribute("no-builtins", "").unwrap();
    let index = function.parameter(0).unwrap();
    let block = module.append_basic_block(&function, "entry").unwrap();
    let mut builder = module.builder().unwrap();
    builder.position_at_end(&block).unwrap();
    assert!(builder.build_extract_element(&vector, &one, c"").is_err());
    assert!(
        builder
            .build_insert_element(&vector, &zero, &index, c"")
            .is_err()
    );
    let value = builder
        .build_extract_element(&vector, &index, c"lane")
        .unwrap();
    let frozen = builder.build_freeze(&value, c"frozen").unwrap();
    let result = builder
        .build_insert_element(&vector, &frozen, &zero, c"result")
        .unwrap();
    builder.build_ret(&result).unwrap();

    let aligned_sig = context
        .function_type(
            context.void_type().unwrap(),
            &[context.array_type2(float, 3).unwrap()],
            false,
        )
        .unwrap();
    let aligned = module
        .add_function("aligned_carrier", &aligned_sig)
        .unwrap();
    assert!(
        aligned
            .add_attribute(AttributeIndex::Parameter(0), Attribute::AlignStack(3))
            .is_err()
    );
    aligned
        .add_attribute(AttributeIndex::Parameter(0), Attribute::AlignStack(8))
        .unwrap();
    let naked_sig = context
        .function_type(context.void_type().unwrap(), &[], false)
        .unwrap();
    let raw = module.add_function("naked_probe", &naked_sig).unwrap();
    raw.add_attribute(AttributeIndex::Function, Attribute::Naked)
        .unwrap();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    for expected in [
        "dllexport <2 x float>",
        "extractelement <2 x float>",
        "freeze float",
        "insertelement <2 x float>",
        "alignstack(8)",
        "uwtable",
        "naked",
        "nobuiltin",
        "noredzone",
        "\"no-builtins\"",
    ] {
        assert!(ir.contains(expected), "missing {expected}:\n{ir}");
    }
}

#[test]
fn declares_wasm64_memory_intrinsics_and_import_attributes() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("wasm").unwrap();
    let i32_ty = context.int_type(32).unwrap();
    let i64_ty = context.int_type(64).unwrap();
    for name in ["llvm.wasm.memory.size", "llvm.wasm.memory.grow"] {
        assert!(module.get_intrinsic_declaration(name, &[i32_ty]).is_err());
        module.get_intrinsic_declaration(name, &[i64_ty]).unwrap();
    }
    let signature = context.function_type(i32_ty, &[], false).unwrap();
    let function = module.add_function("host_read", &signature).unwrap();
    function
        .add_string_attribute("wasm-import-module", "env")
        .unwrap();
    function
        .add_string_attribute("wasm-import-name", "read")
        .unwrap();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    for expected in [
        "@llvm.wasm.memory.size.i64(i32)",
        "@llvm.wasm.memory.grow.i64(i32, i64)",
        "\"wasm-import-module\"=\"env\"",
        "\"wasm-import-name\"=\"read\"",
    ] {
        assert!(ir.contains(expected), "missing {expected}:\n{ir}");
    }
}

#[test]
fn replaces_cyclic_debug_type_and_invalidates_provisional_handles() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("cycle").unwrap();
    let di = module.di_builder().unwrap();
    module
        .add_module_flag(
            ModuleFlagBehavior::Warning,
            "Debug Info Version",
            module.debug_metadata_version(),
        )
        .unwrap();
    let file = di.create_file("node.jai", ".").unwrap();
    let unit = di
        .create_compile_unit(file, "jai", false, DebugEmission::Full)
        .unwrap();
    let layout = crate::DebugStruct {
        name: "Node",
        scope: unit.scope(),
        file,
        line: 1,
        size_bits: 64,
        align_bits: 64,
        flags: 0,
        unique_id: "jai.Node",
    };
    let placeholder = di
        .create_replaceable_composite_type(crate::DwarfCompositeTag::Structure as u32, &layout)
        .unwrap();
    assert!(di.additional_unit_builder().is_err());
    let next = di
        .create_pointer_type(Some(placeholder.ty()), 64, 64, 0, "")
        .unwrap();
    let field = di
        .create_member_type(&crate::DebugMember {
            record: crate::DebugStruct {
                name: "next",
                scope: placeholder.scope(),
                ..layout
            },
            offset_bits: 0,
            ty: next,
        })
        .unwrap();
    let node = di.create_struct_type(&layout, &[field]).unwrap();
    let expression = di.create_expression(&[]).unwrap();
    let pointer = context.pointer_type(0).unwrap();
    let global = module.add_global(pointer, "list_head").unwrap();
    global
        .set_initializer(&module.const_null(pointer).unwrap())
        .unwrap();
    let metadata = di
        .create_global_variable_expression(&DebugGlobal {
            name: "head",
            linkage_name: "list_head",
            scope: unit.scope(),
            file,
            line: 2,
            ty: node,
            local: false,
            expression,
            align_bits: 64,
        })
        .unwrap();
    global.global_add_metadata(metadata).unwrap();
    placeholder.replace_with(node).unwrap();
    assert!(di.create_pointer_type(Some(next), 64, 64, 0, "").is_err());
    assert!(global.global_add_metadata(metadata).is_err());
    assert!(di.create_subroutine_type(file, &[None], 0).is_ok());
    let sibling = di.additional_unit_builder().unwrap();
    assert!(
        di.create_replaceable_composite_type(crate::DwarfCompositeTag::Structure as u32, &layout)
            .is_err()
    );
    di.finalize();
    assert!(module.verify().is_err());
    sibling.finalize();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    let definition = ir
        .lines()
        .find(|line| line.contains("!DICompositeType(tag: DW_TAG_structure_type, name: \"Node\""))
        .unwrap();
    let node_id = definition.split_once(" = ").unwrap().0;
    assert!(
        ir.contains(&format!(
            "!DIDerivedType(tag: DW_TAG_pointer_type, baseType: {node_id},"
        )),
        "{ir}"
    );
}

#[test]
fn abandons_unreplaced_debug_type_without_publishing_temporary_metadata() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("abandoned").unwrap();
    let di = module.di_builder().unwrap();
    let file = di.create_file("abandoned.jai", ".").unwrap();
    {
        let pending = di
            .create_replaceable_composite_type(
                crate::DwarfCompositeTag::Structure as u32,
                &crate::DebugStruct {
                    name: "Abandoned",
                    scope: file.scope(),
                    file,
                    line: 1,
                    size_bits: 0,
                    align_bits: 0,
                    flags: 0,
                    unique_id: "",
                },
            )
            .unwrap();
        di.create_pointer_type(Some(pending.ty()), 64, 64, 0, "")
            .unwrap();
    }
    di.finalize();
    assert!(
        module
            .verify()
            .unwrap_err()
            .to_string()
            .contains("abandoned composite placeholders")
    );
}

#[test]
fn external_global_debug_metadata_and_cross_file_scope_verify() {
    let llvm = crate::CodegenProcess::claim(crate::CodegenMode::Normal, &[]).unwrap();
    let context = llvm.context().unwrap();
    let module = context.module("windows-debug").unwrap();
    let target = TargetMachine::new(
        &llvm,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::WindowsX64),
        "",
        "",
        CodeGenLevel::None,
        RelocationModel::Default,
    )
    .unwrap();
    module.set_target(&target).unwrap();
    let i32_ty = context.int_type(32).unwrap();
    let global = module.add_global(i32_ty, "imported_counter").unwrap();
    let signature = context.function_type(i32_ty, &[], false).unwrap();
    let function = module.add_function("read_counter", &signature).unwrap();
    let block = module.append_basic_block(&function, "entry").unwrap();
    let mut builder = module.builder().unwrap();
    builder.position_at_end(&block).unwrap();

    let di = module.di_builder().unwrap();
    module
        .add_module_flag(
            ModuleFlagBehavior::Warning,
            "Debug Info Version",
            module.debug_metadata_version(),
        )
        .unwrap();
    let file = di.create_file("origin.jai", ".").unwrap();
    let projected_file = di
        .create_file_bytes(b"expanded-\xff.jai", b"./\xfe")
        .unwrap();
    let unit = di
        .create_compile_unit(file, "jai", false, DebugEmission::Full)
        .unwrap();
    let ty = di
        .create_basic_type("s32", 32, crate::DwarfEncoding::Signed as u32, 0)
        .unwrap();
    let expression = di.create_expression(&[]).unwrap();
    let external = di
        .create_global_variable_expression(&DebugGlobal {
            name: "imported_counter",
            linkage_name: "",
            scope: unit.scope(),
            file,
            line: 1,
            ty,
            local: false,
            expression,
            align_bits: 32,
        })
        .unwrap();
    // Intentionally no initializer: distinguish an LLVM declaration from a definition.
    global.global_add_metadata(external).unwrap();
    let debug_sig = di.create_subroutine_type(file, &[Some(ty)], 0).unwrap();
    let program = di
        .create_subprogram(&DebugSubprogram {
            name: "read_counter",
            linkage_name: "",
            scope: file.scope(),
            file,
            line: 2,
            scope_line: 2,
            ty: debug_sig,
            local: false,
            definition: true,
            optimized: false,
            flags: 0,
        })
        .unwrap();
    function.set_subprogram(program).unwrap();
    let scope = di
        .create_lexical_block_file(program.local_scope(), projected_file, 3)
        .unwrap();
    let location = di.create_debug_location(4, 1, scope, None).unwrap();
    builder.set_current_debug_location2(Some(location)).unwrap();
    let value = builder
        .build_load2(i32_ty, global.as_value(), c"counter")
        .unwrap();
    builder.build_ret(&value).unwrap();
    di.finalize();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    let global = ir
        .lines()
        .find(|line| line.starts_with("@imported_counter = "))
        .unwrap();
    assert!(
        global.contains("external global i32") && global.contains("!dbg !"),
        "{ir}"
    );
    assert!(
        ir.contains("!DILexicalBlockFile(") && ir.contains("discriminator: 3"),
        "{ir}"
    );
    assert!(
        ir.contains(r"expanded-\FF.jai") && ir.contains(r"./\FE"),
        "{ir}"
    );
}

#[test]
fn arrays_preserve_all_operands_across_the_inline_boundary() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("arrays").unwrap();
    let ty = context.int_type(32).unwrap();
    for n in [0, 1, 8, 9] {
        let elements: Vec<_> = (1..=n)
            .map(|i| module.const_int(ty, i, false).unwrap())
            .collect();
        let refs: Vec<_> = elements.iter().collect();
        let array = module.const_array2(ty, &refs).unwrap();
        let global = module.add_global(array.ty(), &format!("a{n}")).unwrap();
        global.set_initializer(&array).unwrap();
        let ir = module.print_ir().unwrap();
        let expected = if n == 0 {
            "zeroinitializer".to_owned()
        } else {
            format!(
                "[{}]",
                (1..=n)
                    .map(|i| format!("i32 {i}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        assert!(
            ir.contains(&format!("@a{n} = global [{n} x i32] {expected}")),
            "{ir}"
        );
    }
    module.verify().unwrap();
}

#[test]
fn phi_preserves_each_incoming_value_and_predecessor_after_spilling() {
    let context = Context::new(Llvm::load().unwrap()).unwrap();
    let module = context.module("phi").unwrap();
    let ty = context.int_type(32).unwrap();
    let sig = context.function_type(ty, &[ty], false).unwrap();
    let function = module.add_function("select", &sig).unwrap();
    let entry = module.append_basic_block(&function, "entry").unwrap();
    let exit = module.append_basic_block(&function, "exit").unwrap();
    let mut builder = module.builder().unwrap();
    let mut incoming = Vec::new();
    for i in 0..9 {
        let case = module
            .append_basic_block(&function, &format!("c{i}"))
            .unwrap();
        builder.position_at_end(&case).unwrap();
        builder.build_br(&exit).unwrap();
        incoming.push((module.const_int(ty, i, false).unwrap(), case));
    }
    builder.position_at_end(&entry).unwrap();
    let switch = builder
        .build_switch(&function.parameter(0).unwrap(), &incoming[0].1, 8)
        .unwrap();
    for (value, block) in &incoming[1..] {
        switch.add_case(value, block).unwrap();
    }
    builder.position_at_end(&exit).unwrap();
    let phi = builder.build_phi(ty, c"result").unwrap();
    let edges: Vec<_> = incoming
        .iter()
        .map(|(value, block)| (value, block))
        .collect();
    phi.add_incoming(&edges).unwrap();
    builder.build_ret(&phi).unwrap();
    module.verify().unwrap();
    let ir = module.print_ir().unwrap();
    for i in 0..9 {
        assert!(ir.contains(&format!("[ {i}, %c{i} ]")), "{ir}");
    }
}
