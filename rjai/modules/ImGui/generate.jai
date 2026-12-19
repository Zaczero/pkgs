// Emit Jai bindings from the Dear Bindings C bridge. The target archive, headers
// and compiler target must correspond; see provider.md.
#import "Bindings_Generator";
#import "Basic";
#import "File";
#import "String";

#load "../Bindings_Generator/parsed_inputs.jai";

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count < 6 || args.count > 9 || (args[2] != "core" && args[2] != "backends") {
        print("Usage: imgui-generator <configured-include-root> <core|backends> <parsed-input-directory> <output.jai> <provider-archive> [TARGET [SYSROOT [CLANG_RESOURCE_DIR]]]\n");
        print("TARGET defaults to linux-x86_64-gnu. linux-aarch64-gnu requires its target SYSROOT.\n");
        print("Other targets: windows-x86_64-msvc, windows-aarch64-msvc, macos-x86_64, macos-arm64.\n");
        exit(2);
    }
    target := ifx args.count >= 7 then args[6] else "linux-x86_64-gnu";
    sysroot := ifx args.count >= 8 then args[7] else "";
    options: Generate_Bindings_Options;
    options.os = .LINUX;
    if target == "windows-x86_64-msvc" || target == "windows-aarch64-msvc" {
        options.os = .WINDOWS;
        options.cpu = ifx target == "windows-aarch64-msvc" then .ARM64 else .X64;
    } else if target == "macos-x86_64" || target == "macos-arm64" {
        options.os = .MACOS;
        options.cpu = ifx target == "macos-arm64" then .ARM64 else .X64;
    } else if target == "linux-aarch64-gnu" {
        options.cpu = .ARM64;
    } else if target == "linux-x86_64-gnu" {
        options.cpu = .X64;
    } else {
        print("Unknown ImGui generation target: %\n", target);
        exit(2);
    }
    if options.os == .LINUX && options.cpu == .ARM64 && !sysroot {
        print("ImGui AArch64 generation requires the selected provider's target sysroot.\n");
        exit(2);
    }
    sysroot_option: string;
    toolchain_option: string;
    defer {
        free(sysroot_option.data);
        free(toolchain_option.data);
    }
    if args.count == 9 {
        resources := args[8];
        if (!sysroot && options.os == .LINUX) || !is_absolute_path(resources) {
            print("ImGui generation requires an absolute Clang resource directory (and on Linux an SDK sysroot) when selecting builtin headers.\n");
            exit(2);
        }
        array_add(*options.extra_clang_arguments, tprint("-resource-dir=%", resources));
    }
    if sysroot {
        options.use_host_system_include_fallback = false;
        sysroot_option = sprint("--sysroot=%", sysroot);
        array_add(*options.extra_clang_arguments, sysroot_option);
        if options.os == .LINUX {
            toolchain_option = sprint("--gcc-toolchain=%/usr", sysroot);
            array_add(*options.extra_clang_arguments, toolchain_option);
        }
    }
    // These are the parse target, not the architecture of this executable.
    // Refuse a misplaced generated file even if its record layout checks agree.
    if options.os == .WINDOWS {
        options.header = ifx options.cpu == .ARM64
            then "#assert OS == .WINDOWS && CPU == .ARM64, \"ImGui bindings were generated for Windows ARM64.\";"
            else "#assert OS == .WINDOWS && CPU == .X64, \"ImGui bindings were generated for Windows x86-64.\";";
    } else if options.os == .MACOS {
        options.header = ifx options.cpu == .ARM64
            then "#assert OS == .MACOS && CPU == .ARM64, \"ImGui bindings were generated for macOS ARM64.\";"
            else "#assert OS == .MACOS && CPU == .X64, \"ImGui bindings were generated for macOS x86-64.\";";
    } else {
        options.header = ifx options.cpu == .ARM64
            then "#assert OS == .LINUX && CPU == .ARM64, \"ImGui bindings were generated for Linux AArch64.\";"
            else "#assert OS == .LINUX && CPU == .X64, \"ImGui bindings were generated for Linux x86-64.\";";
    }
    parsed: Parsed_Inputs;
    parsed.directory = args[3];
    core_header := sprint("%/dcimgui.h", args[1]);
    sdl_header := sprint("%/backends/dcimgui_impl_sdl2.h", args[1]);
    opengl_header := sprint("%/backends/dcimgui_impl_opengl3.h", args[1]);
    defer free(core_header.data);
    defer free(sdl_header.data);
    defer free(opengl_header.data);
    options.generate_library_declarations = false;
    // Anonymous enums publish globals. Keep ImGuiDir_None distinct from
    // ImGuiSortDirection_None; named enums still strip their own prefix.
    options.auto_detect_enum_prefixes = false;
    // Installation receipts record the inputs; the command contains ephemeral paths.
    options.add_generator_command = false;
    options.parsed_source_visitor = retain_parsed_input;
    options.parsed_source_data = *parsed;
    array_add(*options.source_files, tprint("%/../../SDL/va_list_arg.h", args[1]), core_header);
    if args[2] == "backends" {
        options.footer = "SDL :: #import \"SDL\";";
        array_add(*options.source_files, sdl_header);
        array_add(*options.source_files, opengl_header);
    }
    array_add(*options.include_paths, args[1]);
    array_add(*options.libraries, .{filename = args[5], identifier = "libImGui"});
    options.generate_compile_time_struct_checks = false;
    options.generate_printf_wrappers = false;
    options.try_to_preserve_comments = false;
    options.visitor = imgui_visitor;
    options.visitor_text_lifetime = .PASS;
    array_add(*options.include_paths, tprint("%/../../../vendor/imgui", args[1]));
    array_add(*options.strip_prefixes, "ImGui_", "cImGui_Impl");
    if !generate_bindings(options, args[4]) exit(1);
}

imgui_visitor :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    // This macro adapts parameter passing, not the C va_list storage type.
    if decl.kind == .MACRO_DEFINITION && decl.name == "va_list" decl.decl_flags |= .OMIT_FROM_OUTPUT;
    if decl.kind == .STRUCT {
        if decl.name == "SDL_Window" || decl.name == "SDL_Renderer" || decl.name == "SDL_Event" {
            set_external_type(decl, tprint("SDL.%", decl.name));
        } else if decl.name == "_SDL_GameController" {
            set_external_type(decl, "SDL.SDL_GameController");
        }
    }
    return .RECURSE;
}
