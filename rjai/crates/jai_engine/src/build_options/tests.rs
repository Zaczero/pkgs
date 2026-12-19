use super::*;

// The sema bootstrap must round-trip each admitted delivery class.
#[test]
fn frozen_target_bootstrap_round_trips_catalogue_and_custom_coff_delivery() {
    use jai_semantic_model::{FrozenTarget, Target, TargetDelivery};
    for physical in Target::ALL {
        let target = FrozenTarget::of(physical);
        let mut options = BuildOptions::default();
        options.apply_frozen_target(&target);
        assert_eq!(
            PublishedBuildOptions::admit(options).unwrap().target(),
            &target
        );
        for delivery in [
            TargetDelivery::Hosted,
            TargetDelivery::Artifact,
            TargetDelivery::CustomLink,
            TargetDelivery::CustomObject,
        ] {
            let target = FrozenTarget::resolve(physical, None, delivery).unwrap();
            let mut options = BuildOptions::default();
            options.apply_frozen_target(&target);
            assert_eq!(
                PublishedBuildOptions::admit(options).unwrap().target(),
                &target
            );
        }
    }
    for triple in [
        "x86_64-unknown-windows",
        Target::WindowsX64.default_triple(),
    ] {
        let target =
            FrozenTarget::resolve(Target::LinuxX64, Some(triple), TargetDelivery::CustomObject)
                .unwrap();
        let mut options = BuildOptions::default();
        options.apply_frozen_target(&target);
        assert_eq!(options.resolved_debug_info(), Ok(DebugInfoType::NONE));
        assert_eq!(options.output_type, OutputType::OBJECT_FILE);
        assert!(options.commonly_propagated.use_custom_link_command);
        assert_eq!(
            options.commonly_propagated.os_target,
            OperatingSystemTag::LINUX
        );
        assert_eq!(
            PublishedBuildOptions::admit(options).unwrap().target(),
            &target
        );
    }
}

// Hosted restoration preserves caller output options without inventing delivery flags.
#[test]
fn applying_hosted_target_preserves_hosted_delivery_options() {
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let mut options = BuildOptions {
        output_type: OutputType::POSITION_INDEPENDENT_EXECUTABLE,
        ..BuildOptions::default()
    };
    options.apply_frozen_target(&target);
    assert_eq!(
        options.output_type,
        OutputType::POSITION_INDEPENDENT_EXECUTABLE
    );
    assert!(!options.commonly_propagated.use_custom_link_command);
    assert_eq!(
        PublishedBuildOptions::admit(options).unwrap().target(),
        &target
    );
}

#[test]
fn build_options_exposes_the_complete_schema_field_inventory() {
    let fields = BuildOptions::schema_field_names();
    let mut visited = Vec::new();
    visit_build_options_fields(&BuildOptions::default(), |name| {
        visited.push(name.to_owned())
    });
    assert_eq!(
        visited,
        fields
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
        "generated field inventory and generated field accesses diverged"
    );
    assert!(fields.windows(2).all(|pair| pair[0] != pair[1]));
    assert!(
        !fields.contains(&"command_line"),
        "Driver-owned fields must not enter engine storage"
    );
    assert!(fields.contains(&"output_type"));
    assert!(fields.contains(&"Commonly_Propagated"));
    assert!(!fields.contains(&"llvm_options"));
    assert_eq!(fields.last(), Some(&"user_data_pointer_size"));
}

#[test]
fn compile_time_debugger_option_defaults_off_and_rejects_enablement() {
    let mut options = BuildOptions::default();
    assert!(!options.commonly_propagated.interactive_bytecode_debugger);
    assert!(options.validate().is_ok());

    options.commonly_propagated.interactive_bytecode_debugger = true;
    assert_eq!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(
            "compile-time source debugging is unavailable in this release; leave interactive_bytecode_debugger false; use GDB or LLDB to debug native programs".into()
        ))
    );

    options.commonly_propagated.interactive_bytecode_debugger = false;
    assert!(options.validate().is_ok());
}

#[test]
fn llvm_backend_is_supported_and_x64_backend_is_rejected() {
    let mut options = BuildOptions::default();
    assert_eq!(options.commonly_propagated.backend, Backend::LLVM);
    options
        .commonly_propagated
        .x64_options
        .enable_register_allocation = true;
    assert!(options.validate().is_ok());

    options.commonly_propagated.backend = Backend::LLVM;
    assert!(options.validate().is_ok());

    options.commonly_propagated.backend = Backend::X64;
    assert_eq!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(
            "backend X64 is unavailable in this release; set backend to LLVM".into()
        ))
    );
}

#[test]
fn llvm_defaults_and_output_flag_bits_match_the_native_abi() {
    use serde::Deserialize;
    use serde::de::value::{Error, U32Deserializer};
    let options = BuildOptions::default();
    let common = options.commonly_propagated;
    assert!(common.enable_frame_pointers);
    assert!(common.llvm_options.function_sections);
    assert!(common.llvm_options.enable_tail_calls);
    assert!(!common.llvm_options.verify_output);
    assert_eq!(common.info_flags.bits(), 0);
    assert_eq!(common.text_output_flags.bits(), 3);
    assert_eq!(
        common.text_output_flags,
        TextOutputFlags::OUTPUT_LINK_LINE | TextOutputFlags::OUTPUT_TIMING_INFO
    );
    let raw = 0x8000_0002;
    let flags = InfoFlags::deserialize(U32Deserializer::<Error>::new(raw)).unwrap();
    assert_eq!(flags.bits(), raw);
    assert!(flags.contains(InfoFlags::POLYMORPH_DEDUPLICATE));
    assert!(!flags.contains(InfoFlags::POLYMORPH_MATCH));
}

#[test]
fn runtime_check_fields_keep_their_distinct_public_types_and_defaults() {
    let options = BuildOptions::default();
    let common = &options.commonly_propagated;
    assert!(common.stack_trace);
    assert_eq!(common.array_bounds_check, ArrayBoundsCheck::ON);
    assert_eq!(common.cast_bounds_check, FatalityCheck::FATAL);
    assert_eq!(common.arithmetic_overflow_check, FatalityCheck::NONFATAL);
    assert_eq!(common.math_bounds_check, FatalityCheck::NONFATAL);
    assert_eq!(common.null_pointer_check, ToggleCheck::ON);
    assert_eq!(common.backtrace_on_crash, ToggleCheck::ON);
    assert!(BuildOptions::runtime_check_enabled(
        ArrayBoundsCheck::ALWAYS
    ));
    assert!(!BuildOptions::runtime_check_fatal(ArrayBoundsCheck::ALWAYS));
    assert!(BuildOptions::runtime_check_fatal(FatalityCheck::FATAL));
    assert!(options.validate().is_ok());
    assert_eq!(
        common.dead_code_elimination,
        DeadCodeElimination::MODULES_ONLY
    );
    assert_eq!(common.maximum_polymorph_depth, 100);
    assert_eq!(
        common.maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast,
        5000
    );
    assert_eq!(common.max_bytecode_instructions_for_inlined_initializer, 0);
    assert_eq!(common.machine_options, [0; 256]);
    assert_eq!(common.emit_debug_info, DebugInfoType::DEFAULT);
    assert!(common.x64_options.enable_unix_runtime_frame_information);
}

#[test]
fn signed_option_limits_reject_negative_values_without_rejecting_zero_array_threshold() {
    let mut options = BuildOptions::default();
    options
        .commonly_propagated
        .maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast = 0;
    assert!(options.validate().is_ok());

    options.commonly_propagated.maximum_polymorph_depth = -1;
    assert!(matches!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(message)) if message.contains("maximum_polymorph_depth")
    ));
    options = BuildOptions::default();
    options
        .commonly_propagated
        .maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast = -1;
    assert!(matches!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(message)) if message.contains("maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast")
    ));
    options = BuildOptions::default();
    options
        .commonly_propagated
        .max_bytecode_instructions_for_inlined_initializer = -1;
    assert!(matches!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(message)) if message.contains("max_bytecode_instructions_for_inlined_initializer")
    ));
}

#[test]
fn default_debug_info_resolves_by_target_and_unsupported_formats_are_rejected() {
    let mut options = BuildOptions::default();
    assert_eq!(options.resolved_debug_info(), Ok(DebugInfoType::DWARF));
    options.commonly_propagated.emit_debug_info = DebugInfoType::CODEVIEW;
    assert!(matches!(
        options.validate(),
        Err(WorkspaceError::InvalidOptions(message)) if message.contains("CODEVIEW")
    ));

    options.commonly_propagated.emit_debug_info = DebugInfoType::DWARF;
    options.commonly_propagated.os_target = OperatingSystemTag::WINDOWS;
    options.output_type = OutputType::OBJECT_FILE;
    assert_eq!(options.resolved_debug_info(), Ok(DebugInfoType::DWARF));
    assert!(options.validate().is_ok());

    options.commonly_propagated.emit_debug_info = DebugInfoType::DEFAULT;
    assert_eq!(options.resolved_debug_info(), Ok(DebugInfoType::CODEVIEW));

    options.commonly_propagated.emit_debug_info = DebugInfoType::CODEVIEW;
    options.validate().unwrap();
}

#[test]
fn optimization_preset_updates_the_frontend_and_backend_together() {
    let mut options = BuildOptions::default();
    options.set_optimization_level(2, 1).unwrap();
    let common = &options.commonly_propagated;
    assert_eq!(common.optimization_level, 2);
    assert_eq!(common.llvm_options.code_gen_optimization_level, 2);
    assert_eq!(common.llvm_options.code_gen_size_level, 1);

    let before = options.clone();
    for (code, size) in [(4, 0), (0, 3)] {
        assert!(matches!(
            options.set_optimization_level(code, size),
            Err(WorkspaceError::InvalidOptions(_))
        ));
        assert_eq!(options, before);
    }
}

#[test]
fn machine_options_serde_requires_exactly_256_bytes() {
    use serde::de::value::{Error, SeqDeserializer};

    let decode = |bytes: Vec<u8>| {
        super::machine_options_serde::deserialize(SeqDeserializer::<_, Error>::new(
            bytes.into_iter(),
        ))
    };
    let bytes = decode(vec![0; 256]).expect("256-byte machine options");
    assert_eq!(bytes, [0; 256]);
    assert!(decode(vec![0; 255]).is_err());
    assert!(decode(vec![0; 257]).is_err());

    let wrong_elements =
        SeqDeserializer::<_, Error>::new(std::iter::repeat_n("not a byte".to_owned(), 256));
    assert!(super::machine_options_serde::deserialize(wrong_elements).is_err());
}
