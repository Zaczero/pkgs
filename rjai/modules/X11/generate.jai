// Generate a candidate for review, not a replacement for generated.jai.
//
// Run from this directory with:
//   jai run generate.jai -import_dir ../../modules
//
// Before replacing generated.jai, check that _XPrivDisplay exposes the fields
// used by x_window_is_ours and XQueryKeymap takes *[32] u8. Review constant
// types and anonymous record names as well as native layouts.

#import "Basic";
#import "String";
#import "File";
#import "Process";
Bindings_Generator :: #import "Bindings_Generator";
using Bindings_Generator;

#scope_module

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    options.visitor = x11_visitor;
    // Xlib string arguments accept Jai byte strings (*u8).
    array_add(*options.extra_clang_arguments, "-funsigned-char");
    // Use the signed Linux wchar_t from stddef.h, not the wider X_WCHAR
    // fallback, so pointer arithmetic uses the correct stride.
    array_add(*options.system_types_to_include, "wchar_t");

    include_roots: [..] string;
    for string.["x11", "xproto"] {
        root := pkg_config_value("includedir", it);
        array_add(*include_roots, root);
        array_add(*options.include_paths, root);
    }

    array_add(*options.system_library_search_paths, pkg_config_value("libdir", "x11"));

    array_add(
        *options.path_fragments_to_treat_as_non_system_paths,
        "X11/",
    );
    for string.["X.h", "Xlib.h", "Xutil.h", "Xatom.h", "keysym.h", "Xresource.h"] {
        path := find_header(include_roots, it);
        if !path exit(1);
        array_add(*options.source_files, path);
    }
    array_add(*options.system_libraries, .{filename = "libX11", identifier = "libX11"});

    options.header = #string HEADER
// Generated from the system X11 headers. Keep hand-written Xlib macros and
// the Xdnd/GLX layer in sibling files so regeneration cannot erase them.
// See NOTICES.txt for Xlib and Xorg protocol header credits.
    HEADER;

    builder, success := generate_bindings(options, log_results = true);
    if !success {
        free_buffers(*builder);
        exit(1);
    }
    published := Bindings_Generator.write_generated_output("candidate.jai", *builder, normalize_final_newline = true);
    free_buffers(*builder);
    if published != .PUBLISHED {
        if published == .OUTCOME_UNCERTAIN {
            log_error("Could not confirm whether X11 bindings were published to \"candidate.jai\"; inspect the output and any .jai-bindings-*.tmp sibling before retrying.");
            exit(1);
        }
        log_error("Could not write generated bindings to \"candidate.jai\".");
        exit(1);
    }
    log("Generated bindings in \"candidate.jai\".");
}

find_header :: (include_roots: [] string, name: string) -> string {
    for include_roots {
        path := tprint("%/X11/%", it, name);
        if file_exists(path) return path;
    }
    log_error("Could not find X11/% under pkg-config include paths.", name);
    return "";
}

pkg_config_value :: (variable: string, package: string) -> string {
    result, output, errors := run_command(
        "pkg-config",
        tprint("--variable=%", variable),
        package,
        capture_and_return_output = true,
        print_captured_output = false,
    );
    if result.exit_code != 0 || !trim(output) {
        log_error("pkg-config --variable=% % failed: %", variable, package, errors);
        exit(1);
    }
    return trim(output);
}

x11_visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    if decl.kind == .FUNCTION {
        function_type := decl.type.type_of_function;
        if function_type {
            for function_type.arguments {
                if !it.name it.output_name = tprint("unk%", it_index);
                name_callback_arguments(it.type);
            }
            name_callback_arguments(function_type.return_type);
            if decl.name == "XFreeGC" function_type.arguments[1].output_name = "gc";
            if decl.name == "XrmGetStringDatabase" function_type.arguments[0].output_name = "data";
            if decl.name == "XrmDestroyDatabase" function_type.arguments[0].output_name = "db";
            if decl.name == "XrmGetResource" {
                for name, index: string.["db", "str_name", "str_class", "str_return_type", "value"]
                    function_type.arguments[index].output_name = name;
            }
        }
    } else if decl.kind == .TYPEDEF && decl.name == "XPointer" {
        // XPointer carries opaque user data even though Xlib spells it char *.
        opaque_pointer := New(CType);
        opaque_pointer.pointer_to = context.generator.type_def_void;
        opaque_pointer.size = 8;
        opaque_pointer.alignment = 8;
        decl.type = opaque_pointer;
    } else if decl.kind == .TYPEDEF || decl.kind == .DECLARATION {
        name_callback_arguments(decl.type);
    }
    return .RECURSE;
}

name_callback_arguments :: (type: *CType) {
    if !type return;
    if type.pointer_to {
        name_callback_arguments(type.pointer_to);
        return;
    }
    function_type := type.type_of_function;
    if type.type_of_struct && (type.type_of_struct.decl_flags & .IS_ANONYMOUS) {
        for type.type_of_struct.declarations name_callback_arguments(it.type);
    }
    if !function_type return;
    for function_type.arguments {
        if !it.name it.output_name = tprint("a%", it_index);
        name_callback_arguments(it.type);
    }
    name_callback_arguments(function_type.return_type);
}
