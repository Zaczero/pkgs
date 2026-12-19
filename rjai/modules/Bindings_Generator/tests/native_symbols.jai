// Run from the directory populated by native_symbols.sh. Targets describe
// the input libraries, not the machine running this generator.
#import "Basic";
#import "String";
#import "Bindings_Generator";

check_providers :: (os: Operating_System_Tag, cpu: CPU_Tag, first: string, second: string, expect_success := true, system := false, prefix := "") {
    options: Generate_Bindings_Options;
    options.os = os;
    options.generated_library_path_prefix = prefix;
    options.cpu = cpu;
    options.add_generator_command = false;
    options.use_host_system_include_fallback = false;
    array_add(*options.extra_clang_arguments, "-nostdinc");
    defer array_free(options.extra_clang_arguments);
    array_add(*options.source_files, "providers.h");
    providers := *options.libraries;
    if system || ends_with(first, ".framework") providers = *options.system_libraries;
    array_add(providers, .{filename = first, identifier = "ProviderA"});
    array_add(providers, .{filename = second, identifier = "ProviderB"});
    defer array_free(options.source_files);
    defer array_free(options.libraries);
    defer array_free(options.system_libraries);
    output, ok := generate_bindings(options, log_results = false);
    defer free_buffers(*output);
    assert(ok == expect_success);
    if !ok {
        assert(builder_string_length(*output) == 0);
        return;
    }
    text := builder_to_string(*output);
    defer free(text.data);
    // The header uses _M_ARM64 to distinguish the parser target from the
    // generator's host, independently of the library machine check.
    probe := ifx os == .WINDOWS && cpu == .ARM64 then "probe :: () -> s64 #foreign ProviderA;" else "probe :: () -> s32 #foreign ProviderA;";
    assert(begins_with(text, probe) || contains(text, tprint("\n%", probe)));
    assert(contains(text, "_probe :: () -> s32 #foreign ProviderB;"));
    assert(contains(text, "_datum: s32 #elsewhere ProviderB;"));
    assert(contains(text, "shared_probe :: () -> s32 #foreign ProviderA;"));
    assert(!contains(text, "unclaimed_symbol"));
    if os == .WINDOWS {
        if system && (prefix == "./" || second == "./b_link") {
            assert(contains(text, "ProviderB :: #library,no_static_library \"./b_link\";"));
        } else if system {
            if second == "b_link" assert(contains(text, "ProviderB :: #library,system \"b_link\";"));
            else if second == "b.custom" assert(contains(text, "ProviderB :: #library,system,no_static_library \"b.custom\";"));
            else assert(contains(text, "ProviderB :: #library,system,no_static_library \"b\";"));
        } else if begins_with(second, "b_static") || second == "b.custom" {
            assert(contains(text, "ProviderB :: #library,no_dll "));
        } else assert(contains(text, "ProviderB :: #library,no_static_library "));
    } else if system {
        assert(contains(text, tprint("ProviderB :: #library,system \"%\";", second)));
    } else if second == "b.fat" {
        assert(contains(text, "ProviderB :: #library \"./b.fat.dylib\";"));
    } else if second == "./b_prefixed" {
        assert(contains(text, "ProviderB :: #library \"./libb_prefixed.dylib\";"));
    } else if options.system_libraries.count {
        assert(contains(text, "ProviderA :: #library,system \"a.framework\";"));
        assert(contains(text, "ProviderB :: #library,system \"b.framework\";"));
    }
}

// The two archives define the same global, but only b.lib imports it.
// A #foreign function can work with either mode; inspect #elsewhere too.
select_import :: () {
    generator := context.generator;
    generator.libraries[1].identifier = "Imported";
    array_add(*generator.libraries, .{filename = "extra", identifier = "Extra", is_system = true});
    for generator.global_scope.members {
        if it.name == "_datum" it.library_index = 1;
        if it.name == "_probe" it.library_index = 2;
    }
}

swap_providers :: () {
    libraries := context.generator.libraries;
    first := libraries[0];
    libraries[0] = libraries[1];
    libraries[1] = first;
    for context.generator.global_scope.members if it.foreign_name it.library_index = 0;
}

swap_during_visit :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.name == "_datum" swap_providers();
    return .RECURSE;
}

edit_path_during_selection :: (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    path := context.generator.libraries[1].path;
    assert(ends_with(path, "b.lib"));
    path[path.count - 5] = #char "a";
    context.generator.options.get_func_args_for_printing = null;
    return type.arguments;
}

collide_identifiers :: () {
    context.generator.libraries[1].identifier = context.generator.libraries[0].identifier;
}

check_callback_libraries :: () {
    options: Generate_Bindings_Options;
    options.os = .WINDOWS;
    options.cpu = .X64;
    options.add_generator_command = false;
    options.use_host_system_include_fallback = false;
    array_add(*options.extra_clang_arguments, "-nostdinc");
    defer array_free(options.extra_clang_arguments);
    array_add(*options.source_files, "providers.h");
    defer array_free(options.source_files);
    array_add(*options.libraries, .{filename = "b_static.lib", identifier = "Direct"});
    array_add(*options.libraries, .{filename = "b.lib", identifier = "Peer"});
    defer array_free(options.libraries);

    options.will_print_bindings = select_import;
    for bool.[true, false] {
        options.generate_library_declarations = it;
        output, ok := generate_bindings(options, log_results = false);
        defer free_buffers(*output);
        assert(ok);
        text := builder_to_string(*output);
        defer free(text.data);
        assert(contains(text, "_datum: s32 #elsewhere Imported;"));
        assert(contains(text, "_probe :: () -> s32 #foreign Extra;"));
        assert(contains(text, "Imported :: #library,no_static_library ") == it);
    }
    options.generate_library_declarations = true;
    invalid :: (bad: Generate_Bindings_Options) {
        output, ok := generate_bindings(bad, log_results = false);
        defer free_buffers(*output);
        assert(!ok && builder_string_length(*output) == 0);
    }
    options.will_print_bindings = swap_providers;
    invalid(options);
    options.will_print_bindings = collide_identifiers;
    invalid(options);
    options.will_print_bindings = null;
    options.visitor = swap_during_visit;
    invalid(options);
    options.visitor = null;
    options.get_func_args_for_printing = edit_path_during_selection;
    invalid(options);
}

// The SDK stub shadows a dylib that lacks _probe. A missing map cannot
// justify stripping that declaration; a real positive match still wins.
check_sdk_stub :: () {
    options: Generate_Bindings_Options;
    options.os = .MACOS;
    options.cpu = .X64;
    options.add_generator_command = false;
    options.use_host_system_include_fallback = false;
    array_add(*options.extra_clang_arguments, "-nostdinc");
    defer array_free(options.extra_clang_arguments);
    array_add(*options.source_files, "providers.h");
    defer array_free(options.source_files);
    array_add(*options.system_libraries, .{filename = "stub", identifier = "SDK"});
    array_add(*options.system_libraries, .{filename = "a.dylib", identifier = "Image"});
    defer array_free(options.system_libraries);
    for request: string.["stub", "libstub.dylib", "libstub.tbd", "Stub.framework"] {
        options.system_libraries[0].filename = request;
        output, ok := generate_bindings(options, log_results = false);
        defer free_buffers(*output);
        assert(ok);
        text := builder_to_string(*output);
        defer free(text.data);
        assert(contains(text, "_probe :: () -> s32 #foreign SDK;"));
        assert(contains(text, "shared_probe :: () -> s32 #foreign Image;"));
        assert(contains(text, tprint("SDK :: #library,system \"%\";", request)));
    }
}

main :: () {
    check_sdk_stub();
    check_callback_libraries();
    check_providers(.WINDOWS, .X64, "a.dll", "b.dll");
    check_providers(.WINDOWS, .X64, "a.lib", "b.lib");
    check_providers(.WINDOWS, .X64, "a_static.lib", "b_static.lib");
    // Inspect the link input before any sibling DLL.
    check_providers(.WINDOWS, .X64, "a", "b");
    check_providers(.WINDOWS, .X64, "a_static", "b_static");
    // No DLL at generation time: inspect the import library before .lib.
    check_providers(.WINDOWS, .X64, "a_link", "b_link");
    // Logical system requests link .lib, never .dll.lib.
    check_providers(.WINDOWS, .X64, "a_link", "b_link", system = true);
    check_providers(.WINDOWS, .X64, "a", "b", system = true);
    // A qualified request uses project order even when declared as system.
    check_providers(.WINDOWS, .X64, "./a_link", "./b_link", system = true);
    check_providers(.WINDOWS, .X64, "a_link", "b_link", system = true, prefix = "./");
    // Exact archives beat inferred imports, but a directory does not.
    check_providers(.WINDOWS, .X64, "a_static_exact", "b_static_exact");
    check_providers(.WINDOWS, .X64, "a.lib", "b_empty", false);
    check_providers(.WINDOWS, .X64, "a_dir", "b_dir");
    check_providers(.WINDOWS, .X64, "a.so.debug.2", "b.so.debug.2");
    check_providers(.WINDOWS, .X64, "a.so.1.2", "b.so.1.2");
    // An exact import archive named like a stem cannot be expressed as a
    // no_static_library data handle without selecting a different file.
    check_providers(.WINDOWS, .X64, "a_exact", "b.lib");
    check_providers(.WINDOWS, .X64, "a.lib", "b_exact", false);
    check_providers(.WINDOWS, .X64, "a_static_peer", "b_static_peer");
    check_providers(.WINDOWS, .X64, "a_image", "b_image");
    check_providers(.WINDOWS, .X64, "a_upper.LIB", "b_upper.LIB");
    check_providers(.WINDOWS, .X64, "a.custom", "b.custom");
    check_providers(.WINDOWS, .X64, "a.custom", "b.custom", system = true);
    check_providers(.MACOS, .X64, "a.dylib", "b.dylib");
    check_providers(.MACOS, .X64, "a.a", "b.a");
    check_providers(.MACOS, .X64, "a.core", "b.core", system = true);
    check_providers(.MACOS, .X64, "a_alt", "b_alt", system = true);
    check_providers(.MACOS, .X64, "a.fat", "b.fat");
    check_providers(.MACOS, .X64, "a_prefixed", "./b_prefixed");
    check_providers(.MACOS, .X64, "a.framework", "b.framework");
    check_providers(.MACOS, .ARM64, "a.fat.dylib", "b.fat.dylib");
    check_providers(.MACOS, .ARM64, "a.fat.a", "b.fat.a");
    check_providers(.WINDOWS, .ARM64, "a_arm.dll", "b_arm.dll");
    check_providers(.WINDOWS, .ARM64, "a_arm.lib", "b_arm.lib");
    check_providers(.WINDOWS, .ARM64, "a_static_arm.lib", "b_static_arm.lib");
    check_providers(.WINDOWS, .X64, "a.dll", "b_arm.dll", false);
    check_providers(.WINDOWS, .X64, "a.lib", "b_arm.lib", false);
    check_providers(.WINDOWS, .ARM64, "a_arm.dll", "b.dll", false);
    check_providers(.WINDOWS, .ARM64, "a_arm.lib", "b.lib", false);
    check_providers(.WINDOWS, .ARM64, "a_static_arm.lib", "b_static.lib", false);
    check_providers(.MACOS, .X64, "a.dylib", "b_arm.dylib", false);
    check_providers(.MACOS, .X64, "a.a", "b_arm.a", false);
    check_providers(.WINDOWS, .X64, "a.dll", "short.dll", false);
    check_providers(.WINDOWS, .X64, "a.lib", "short.lib", false);
    check_providers(.MACOS, .X64, "a.dylib", "short.dylib", false);
    check_providers(.MACOS, .X64, "a.a", "short.a", false);
    print("native library providers passed\n");
}
