#import "Basic";
#import "Bindings_Generator";

main :: () {
    options: Generate_Bindings_Options;
    options.add_generator_command = false;
    options.generate_compile_time_struct_checks = true;
    options.strip_flags = Strip_Flags.INLINED_FUNCTIONS | .SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS;
    array_add(*options.source_files, "plot.h", "palette.h");
    array_add(*options.extra_clang_arguments, "-DENABLE_PALETTE");
    array_add(*options.libraries,
        .{filename = "libplot.a", identifier = "plot"},
        .{filename = "libpalette.a", identifier = "palette"});
    options.header = "#scope_file\nMath :: #import \"Math\";\n#scope_export\n";
    options.footer = "#scope_export\nplot_enabled :: (style: Stroke) -> bool { return plot_enabled(cast(s32) style); }\n";
    options.visitor = visit;
    options.visitor_text_lifetime = .PASS;
    options.cpu = .X64;
    array_add(*options.library_search_paths, "x86_64");
    if !generate_bindings(options, "generated.jai") exit(1);
    options.cpu = .ARM64;
    options.library_search_paths[0] = "aarch64";
    if !generate_bindings(options, "generated_arm.jai") exit(1);
}

visit :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.name == "Offset" && (decl.kind == .STRUCT || decl.kind == .TYPEDEF) {
        if !set_external_type(decl, "Math.Vector2") exit(1);
    }
    if decl.kind == .ENUM && decl.name == "PlotFlags" {
        flags := cast(*Enum) decl;
        flags.flags |= .IS_ENUM_FLAGS | .VALUES_IN_HEX;
        flags.type = context.generator.type_def_u32;
    }
    return .RECURSE;
}
