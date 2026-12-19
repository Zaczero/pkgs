// Generate the Linux SDL2 ABI from its pinned public headers. See provider.md
// for the host-tool invocation and the two target SDK inputs.

#import "Basic";
#import "String";
#import "File";
#import "Process";
Bindings_Generator :: #import "Bindings_Generator";
using Bindings_Generator;

#scope_module

enum_constants: String_Builder;

// Plain C char has different signedness on our two targets. These APIs
// exchange NUL-terminated byte strings, not C char values.
c_string_byte: CType = .{size = 1, alignment = 1, is_const = true, number_flags = ._8BIT};
c_string_pointer: CType = .{size = 8, alignment = 8};

main :: () {
    args := get_command_line_arguments();
    if args.count != 4 || (args[1] != "x64" && args[1] != "arm64") {
        log_error("Usage: generator <x64|arm64> <target-sysroot> <output.jai>");
        exit(2);
    }
    c_string_pointer.pointer_to = *c_string_byte;
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    options.try_to_preserve_comments = false;
    options.visitor_text_lifetime = .PASS;
    options.cpu = ifx args[1] == "arm64" then .ARM64 else .X64;
    options.use_host_system_include_fallback = false;
    array_add(*options.extra_clang_arguments, tprint("--sysroot=%", args[2]));
    options.visitor = sdl_visitor;

    include_root := pkg_config_value("includedir", "sdl2");
    library_root := pkg_config_value("libdir", "sdl2");
    array_add(*options.include_paths, include_root);
    array_add(*options.path_fragments_to_treat_as_non_system_paths, "SDL2/");
    array_add(*options.source_files, "va_list_arg.h");
    for string.["SDL.h", "SDL_vulkan.h", "SDL_syswm.h"] {
        array_add(*options.source_files, tprint("%/SDL2/%", include_root, it));
    }
    array_add(*options.system_library_search_paths, library_root);
    // The generator inspects a file stem, whereas the linker resolves a
    // logical name. Keep the emitted identifier in sync with module.jai.
    array_add(*options.system_libraries, .{filename = "libSDL2", identifier = "libSDL2"});

    options.header = #string HEADER
// Generated from SDL2 2.32.68 headers in the pinned Nix runtime package.
// Header-set SHA-256: 4e83a8ce713df3744f1b2f8096d5228492fc5bce8a153c1117e271efdbfccadc.
// Generation recipe and layout oracle: provider.md.
    HEADER;

    builder, success := generate_bindings(options, log_results = true);
    if !success {
        free_buffers(*builder);
        exit(1);
    }
    append(*builder, "\n#scope_export\n");
    append(*builder, *enum_constants);
    published := Bindings_Generator.write_generated_output(args[3], *builder, normalize_final_newline = true);
    free_buffers(*builder);
    if published != .PUBLISHED {
        log_error("Could not publish generated SDL2 bindings.");
        exit(1);
    }
    log("Generated SDL2 bindings in %.", args[3]);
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

sdl_visitor :: (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result {
    // This macro adapts parameter passing, not the C va_list storage type.
    if decl.kind == .MACRO_DEFINITION && decl.name == "va_list" decl.decl_flags |= .OMIT_FROM_OUTPUT;
    if parent_decl && parent_decl.kind == .ENUM && parent_decl.output_name && decl.name {
        // Preserve the scoped enum members. These C names also occur at
        // integer storage/argument boundaries, not at enum-typed ones.
        abi_type := sdl_enum_constant_type(parent_decl.name);
        if abi_type {
            print_to_builder(*enum_constants, "% :: cast(%) %.%;\n",
                decl.name, abi_type, parent_decl.output_name, decl.name);
        } else {
            print_to_builder(*enum_constants, "% :: %.%;\n", decl.name, parent_decl.output_name, decl.name);
        }
    }
    if decl.kind == .STRUCT && decl.name == "SDL_AudioCVT" {
        set_external_type(decl, "Packed_AudioCVT", true);
    }
    if decl.kind == .FUNCTION {
        function_type := decl.type.type_of_function;
        if function_type {
            for function_type.arguments {
                if !it.name it.output_name = tprint("unk%", it_index);
            }
            // SDL's GL resolver is also used as a callback with a *u8 name.
            if decl.name == {
                case "SDL_GetError"; #through;
                case "SDL_GetWindowTitle";
                    use_c_string_bytes(*function_type.return_type, decl.name);
                case "SDL_CreateWindow"; #through;
                case "SDL_GL_GetProcAddress";
                    use_c_string_bytes(*function_type.arguments[0].type, decl.name);
                case "SDL_SetWindowTitle";
                    use_c_string_bytes(*function_type.arguments[1].type, decl.name);
            }
        }
    }
    return .RECURSE;
}

// Match the consumers in SDL's C ABI: window masks, event union tags,
// window event subtypes and the SDL_Keysym.sym field, respectively.
sdl_enum_constant_type :: (enum_name: string) -> string {
    if enum_name == {
        case "SDL_WindowFlags"; #through;
        case "SDL_EventType"; return "Uint32";
        case "SDL_WindowEventID"; return "Uint8";
        case "SDL_KeyCode"; return "SDL_Keycode";
    }
    return "";
}

use_c_string_bytes :: (slot: **CType, api: string) {
    source := slot.*;
    byte := ifx source then source.pointer_to else null;
    if !byte || !byte.is_const || source.size != c_string_pointer.size
        || source.alignment != c_string_pointer.alignment
        || (byte.number_flags & ~Number_Flags.SIGNED) != Number_Flags._8BIT
    {
        log_error("Expected a const char pointer for SDL's C string in %.", api);
        exit(1);
        return;
    }
    slot.* = *c_string_pointer;
}
