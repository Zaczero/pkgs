// Generates Jai bindings for C and C++ headers through libclang.
//
// A generator program fills a Generate_Bindings_Options and calls
// generate_bindings, usually from a `#run` in a metaprogram:
//
//     opts: Generate_Bindings_Options;
//     array_add(*opts.libraries, .{filename = "libfoo"});
//     array_add(*opts.library_search_paths, "linux");
//     array_add(*opts.source_files, "include/foo.h");
//     generate_bindings(opts, "foo.jai");
//
// generate_bindings parses every source file into one declaration tree
// (context.generator.global_scope), names it, hands every declaration to the
// optional visitor, resolves functions and variables against the libraries,
// and prints the tree. The visitor may rename, retype, omit, or add
// declarations. Later visitors and the printing pass see those edits.
//
// libclang is located at run time; see libclang.jai for the search order and
// the LIBCLANG_PATH override. The host C compiler's system include
// directories are searched after libclang's own, which is what finds
// <stdlib.h> on hosts whose libclang does not know the C library (NixOS).
// GENERATOR_DEFAULT_SYSTEM_INCLUDE_PATH in system_include_paths searches
// them in that position instead.

#scope_module

#import "Basic";
#import "String";
#import "File";
#import "Process";
#if OS != .WINDOWS { #import "POSIX"; }
#if OS == .WINDOWS || OS == .MACOS { Parser_System :: #import "System"; }

#load "../Basic/Memory_Observation.jai";

// Load the private publisher before the filename overload uses it.
#load "output_file.jai";
#load "parser_distribution.jai";

// #add_context declares a member every program sees, so this module states
// its export scope explicitly rather than relying on the default.
#scope_export

#load "libclang.jai";
#load "c_constants.jai";
#load "c_float.jai";
#load "cpp_defaults.jai";
#load "record_layout.jai";
#load "emission.jai";
#load "parse.jai";
#load "print.jai";
#load "library_symbols.jai";
#load "naming.jai";
#load "maps.jai";
#load "graph_text.jai";
#load "cast_dependencies.jai";
#load "type_replacement.jai";

// Placed in system_include_paths, this stands for the host C compiler's own
// system include directories (see get_default_system_include_paths).
GENERATOR_DEFAULT_SYSTEM_INCLUDE_PATH :: "<Bindings_Generator default system include paths>";

Library :: struct {
    // The library's file name without its extension ("libsodium", "glfw3"), or
    // with one ("libxcb.so") to select that exact file.
    // A Unix project stem checks the exact file, then the shared library
    // and archive, then repeats the suffix search with lib prepended if
    // missing. Bare Unix system names like "geom.core" already imply lib.
    // A Windows project stem (including a qualified system request) selects
    // the exact file, then .dll.lib, then .lib. On Windows a bare logical
    // system name (even "x.custom") uses .lib; use "./x.custom" for that
    // exact project file, or "x.custom.lib" for an exact system archive.
    // Only fall back to DLL exports when the link inputs are absent. For
    // imported data use an explicit .lib filename or a conventional stem
    // without a shadowing extensionless file. Mixed direct/import archives
    // get a second private library handle if both kinds of globals are used.
    // Deploy the DLL and supply its import library for linking. An exact .dll
    // is an image, not a linker input; use a stem or an exact import library.
    // For macOS system_libraries, "Foo.framework" inspects the Mach-O
    // Foo.framework/Foo under system_library_search_paths, not SDK .tbd stubs.
    filename:   string;
    // The Jai name the generated `#library` constant and every `#foreign`
    // reference use. When empty, use the
    // lowercase file stem (not the path); the actual filename retains case.
    identifier: string;
}

Strip_Flags :: enum_flags u32 {
    CONSTRUCTORS;
    DESTRUCTORS;
    INLINED_FUNCTIONS;
    FUNCTIONS_WITH_VALIST;
    TEMPLATES;
    SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS;
}

Mimic_Spacing_Flags :: enum_flags u32 {
    GLOBAL;
    STRUCT;
    ENUM;
    VTABLE;
}

Declaration_Visit_Result :: enum {
    STOP;
    RECURSE;
}

Visitor_Text_Lifetime :: enum {
    CALLBACK; // Copy new graph text before the next callback can recycle it.
    PASS;     // The visitor keeps all new graph text readable until the pass ends.
    DECLARATION_LOCAL;
}

Arg_Print_Mode :: enum {
    FOREIGN_DECLARATION; // The foreign procedure itself.
    OUTER_WRAPPER;       // The parameter list of a generated wrapper.
    INNER_WRAPPER_CALL;  // The arguments the wrapper passes to the foreign procedure.
}

Generate_Bindings_Options :: struct {
    // Select the header ABI, SDK and library format together. Any additional
    // Clang -target must describe the same OS and CPU. Folded constants,
    // including sizeof, use this ABI. Regenerate for a different target.
    os  := OS;
    cpu := CPU;

    // Inputs.
    source_files:          [..] string;
    include_paths:         [..] string;
    system_include_paths:  [..] string;
    // Explicit --sysroot/-isysroot takes precedence over SDKROOT (macOS,
    // otherwise xcrun on Mac) and JAI_LINUX_X64_SYSROOT (Linux x64 cross).
    // On Windows Clang discovers MSVC; host fallback uses INCLUDE.
    extra_clang_arguments: [..] string;
    // Borrows exact included-file bytes retained by libclang, including transitive
    // system headers but not synthetic translation units made by this generator.
    // Returning false refuses generation before output publication.
    parsed_source_visitor: #type (filename: string, contents: string, data: *void) -> bool;
    parsed_source_data: *void;
    // Declarations from system headers are normally left out; a header whose
    // path contains one of these fragments is treated as a user header.
    path_fragments_to_treat_as_non_system_paths: [..] string;
    // Names of system typedefs to keep as named types instead of resolving
    // them to their underlying type.
    system_types_to_include: [..] string;

    // Libraries the generated procedures and variables come from. Every
    // library is searched for in library_search_paths (system_libraries in
    // system_library_search_paths), and its exported symbols decide which
    // `#foreign` library each declaration names.
    // Inspection paths don't configure the linker. Match its search order
    // (on Windows, the link working directory before /LIBPATH for a bare
    // system .lib), or use libraries with a path such as "sdk/peer.lib".
    libraries:                     [..] Library;
    library_search_paths:          [..] string;
    system_libraries:              [..] Library;
    system_library_search_paths:   [..] string;
    // Raw path prefix, including any desired separator. The generator quotes
    // it together with the library path when writing Jai source.
    generated_library_path_prefix: string;

    // Output.
    header: string; // Preamble, before generated declarations. Restore #scope_export after private imports.
    footer: string; // After file-private helpers/libraries, before layout assertions. Starts in #scope_file.
    add_generator_command               := true;
    generate_library_declarations       := true;
    use_host_system_include_fallback := true;
    generate_compile_time_struct_checks := true;
    generate_printf_wrappers            := true;
    try_to_preserve_comments            := true;
    omit_global_declarations            := false;
    mimic_spacing_flags                 := Mimic_Spacing_Flags.GLOBAL | .STRUCT | .ENUM | .VTABLE;

    // Naming.
    strip_flags               := Strip_Flags.INLINED_FUNCTIONS | .FUNCTIONS_WITH_VALIST | .SYMBOLS_WITH_UNKNOWN_FOREIGN_LIBS;
    strip_prefixes:           [..] string;
    strip_enum_prefixes       := true;
    auto_detect_enum_prefixes := true;
    alias_original_enum_names := true;
    c_enum_emulation          := false;
    // #define constants whose names start with one of these prefixes are
    // collected into an enum named after the prefix.
    generate_enums_from_macros_with_prefixes: [..] string;
    flatten_namespaces:       [..] string;

    // C++.
    generate_c_style_api_for_vtable := true;
    generate_vtable_helpers         := true;

    // Logging.
    log_stripped_declarations := false;
    log_unsupported           := false;
    log_summary               := false;

    // Called once per declaration before printing, parents before children.
    // STOP skips the declaration's children.
    visitor: #type (decl: *Declaration, parent_decl: *Declaration) -> Declaration_Visit_Result;
    // CALLBACK (default): edits anywhere in the declaration graph, including
    // through saved pointers (not library or option text);
    // acquires all reachable text after each visit. PASS scans once at pass
    // end: all assigned text must remain readable until then. DECLARATION_LOCAL
    // permits short-lived text only in the current declaration's own name,
    // output_name, foreign_name, comment.text and private_jai_type_alias. These
    // five fields are acquired immediately without following pointers. All other
    // assigned text (including on types, expressions or parents) must survive
    // the pass. Use this for linear visitor work with reusable rename buffers.
    visitor_text_lifetime: Visitor_Text_Lifetime;
    // Chooses the arguments printed for a function; see Arg_Print_Mode.
    get_func_args_for_printing: #type (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration;
    // Called after the visitor pass and library resolution, right before printing.
    will_print_bindings: #type ();
}

C_Kind :: enum u8 {
    UNINITIALIZED;

    // Declarations.
    DECLARATION;
    FUNCTION;
    STRUCT;
    ENUM;
    TYPEDEF;
    NAMESPACE;
    MACRO_DEFINITION;

    // Expressions.
    LITERAL;
    STRUCT_LITERAL;
    IDENTIFIER;
    UNARY_OPERATOR;
    BINARY_OPERATOR;
    PARENTHESES;
    TYPE_CAST;
}

Declaration_Flags :: enum_flags u32 {
    // Explicitly omitting a global integer
    // typedef leaves direct C type references intact. The importing module
    // must supply its output name as the matching integer or enum type.
    // A generated enum can supply that name when change_type_to_enum
    // explicitly maps a field or C parameter of the typedef to it. On Linux
    // C++, a 32-bit mask may use either sign for this bitwise transport.
    // An omitted global function-pointer typedef with a fixed C prototype
    // requires the exact #c_call type, including argument and result types.
    // The same applies to a top-level float record used in checked C++
    // constructor defaults. Its fields and layout must match at import.
    // Use set_external_type instead to generate an alias to another name.
    OMIT_FROM_OUTPUT;
    NEEDS_ARGUMENT_WRAPPER;
    NEEDS_PRINTF_WRAPPER;
    NEEDS_DEFAULT_ARGUMENT_CAST;
    TYPE_INFO_NONE;
    TYPE_INFO_PROCEDURES_ARE_VOID_POINTERS;
    QUALIFIER_AS;
    QUALIFIER_USING;
    IS_CONST;
    IS_FORWARD_DECLARATION;
    IS_ANONYMOUS;
    IS_INLINE;
    IS_STATIC;
    IS_VIRTUAL;
    HAS_UNSUPPORTED_TYPE;
    EXPORT_EXTERNAL_TYPE_ALIAS;
}

Number_Flags :: enum_flags u8 {
    _8BIT;
    _16BIT;
    _32BIT;
    _64BIT;
    SIGNED;
    FLOAT;
}

Source_Location :: struct {
    // The native file borrows the generation operation; retained
    // graph data follows its allocator, but copying this pointer retains no TU.
    file:   CXFile;
    line:   u32;
    column: u32;
    offset: u32;
}

Comment :: struct {
    text: string;
}

Expression :: struct {
    kind: C_Kind;
}

Declaration :: struct {
    using #as _expression: Expression;

    name:         string;
    output_name:  string;
    // The linker symbol of a function or variable; empty for everything else.
    foreign_name: string;

    // Struct and enum declarations point at their own type; a typedef at the
    // type it names; an enum at its integer type; everything else at the
    // declared type. CType nodes may be shared; change_type_to_enum copies
    // this declaration's pointer/array path before replacing its terminal type.
    type:       *CType;
    // An enum value, a macro value, or a default.
    expression: *Expression;
    parent:     *Declaration;
    location:   Source_Location;
    comment:    Comment;
    decl_flags: Declaration_Flags;

    // A visitor can replace a named record/typedef with a file-private Jai
    // type alias. Keep the C declaration for dependency and layout checks.
    private_jai_type_alias: string;

    // Resolved from the libraries after the visitor pass: an index into
    // context.generator.libraries, or -1.
    library_index := -1;
}

// Reuse a Jai type instead of emitting the C definition, while retaining the
// C declaration for dependency analysis and layout assertions. `jai_type` is
// an expression in the generated file, e.g. "Math.Vector2" with Math imported
// by options.header. The caller must supply an ABI-equivalent type. This is for
// named records/typedefs printed as declarations, not inline record fields or
// C++ classes whose methods the recipe expects to generate. Returns false if
// the declaration does not admit a named alias or the type expression is empty.
set_external_type :: (decl: *Declaration, jai_type: string, export_alias: bool = false) -> bool {
    if !decl || !decl.output_name || !jai_type return false;
    if decl.kind != .STRUCT && decl.kind != .TYPEDEF return false;
    if decl.parent && decl.parent.kind != .NAMESPACE return false;
    decl.private_jai_type_alias = jai_type;
    if export_alias decl.decl_flags |= .EXPORT_EXTERNAL_TYPE_ALIAS;
    else decl.decl_flags &= ~Declaration_Flags.EXPORT_EXTERNAL_TYPE_ALIAS;
    return true;
}

Struct :: struct {
    using #as base: Declaration;

    Struct_Flags :: enum_flags u8 {
        IS_UNION;
        IS_CLASS;
        IS_PACKED;
    }
    flags: Struct_Flags;

    declarations:         [..] *Declaration;
    parents:              [..] *Declaration;
    metadata:             [..] *Declaration;
    virtual_functions:    [..] *Function;
    template_type_params: [..] *Declaration;
}

Enum :: struct {
    using #as base: Declaration;

    Enum_Flags :: enum_flags u8 {
        IS_ENUM_FLAGS;
        VALUES_IN_HEX;
        MIMIC_SPACING;
        IS_ANONYMOUS;
        IS_UNSIGNED;
    }
    flags := Enum_Flags.MIMIC_SPACING;

    // One DECLARATION per value; each one's expression is its Literal value.
    enumerates: [..] *Declaration;
}

Function :: struct {
    using #as base: Declaration;
    // type.type_of_function describes the signature.
}

Typedef :: struct {
    using #as base: Declaration;

    Typedef_Flags :: enum_flags u8 {
        ISA;
        DISTINCT;
    }
    flags: Typedef_Flags;
}

Namespace :: struct {
    using #as base: Declaration;
    declarations: [..] *Declaration;
}

// The file scope every declaration without a namespace belongs to.
Scope :: struct {
    members: [..] *Declaration;
}

Function_Type :: struct {
    Function_Type_Flags :: enum_flags u8 {
        VARIADIC;
        HAS_VA_LIST;
    }
    flags: Function_Type_Flags;

    return_type: *CType;
    arguments:   [..] *Declaration;
}

CType :: struct {
    size:      s64 = -1;
    alignment: s64 = -1;

    number_flags: Number_Flags;
    is_const:     bool;

    pointer_to: *CType;

    array_element_type: *CType;
    array_num_elements: s64;   // 0 for an array of unknown size.

    type_of_struct:   *Struct;
    type_of_enum:     *Enum;
    type_of_typedef:  *Typedef;
    type_of_function: *Function_Type;

    template_instantiation_params: [..] *CType;

    // Marks a whole source form without an exact Jai form. The spelling is
    // diagnostic text only; representability depends on marker presence and use.
    unsupported_spelling: string;
}

Literal_Kind :: enum u8 {
    INTEGER;
    FLOATING_POINT;
    STRING;
    CHARACTER;
    BOOL;
    ENUM;
}

Literal :: struct {
    // New(Literal) callers omit the inherited tag and expect a literal node.
    using #as _expression: Expression = .{kind = .LITERAL};

    // The six public kinds and INTEGER construction default remain visitor-visible.
    literal_kind: Literal_Kind = .INTEGER;
    // Complete Jai text is the editable value; nonempty raw_value wins,
    // and empty-raw ENUM alone projects through the nominal enum/member edge.
    // C source values stay operation-owned.
    raw_value: string;

    enum_type:  *Enum;
    enum_value: *Declaration;
}

Identifier :: struct {
    using #as _expression: Expression;
    name: string;
    // Resolved when printing; null while the name refers to nothing yet.
    declaration: *Declaration;
}

Unary_Operator :: struct {
    using #as _expression: Expression;
    operation: string;
    operand:  *Expression;
}

Binary_Operator :: struct {
    using #as _expression: Expression;
    operation: string;
    left:     *Expression;
    right:    *Expression;
}

Parentheses :: struct {
    using #as _expression: Expression;
    inner: *Expression;
}

Type_Cast :: struct {
    using #as _expression: Expression;
    // The C spelling of the target type: a typedef, record or enum name, or
    // a sequence of type keywords.
    type_name: string;
    operand:   *Expression;
}

Struct_Literal :: struct {
    using #as _expression: Expression;
    struct_type: *CType;
    arguments:   [..] *Expression;
}

Generator :: struct {
    options: Generate_Bindings_Options;

    global_scope: Scope;

    // The libraries declarations are resolved against, options.libraries
    // first and then options.system_libraries. Do not remove, reorder or
    // retarget these records. In will_print_bindings you may change their
    // identifiers, append uninspected libraries (leave path empty), and set
    // declaration.library_index. Keep library strings alive for the graph.
    libraries: [..] Generator_Library;

    // Canonical types. Every declaration of an int is typed type_def_s32
    // itself, so a visitor may compare types by pointer.
    type_def_void:       *CType;
    type_def_bool:       *CType;
    type_def_u8:         *CType;
    type_def_u16:        *CType;
    type_def_u32:        *CType;
    type_def_u64:        *CType;
    type_def_s8:         *CType;
    type_def_s16:        *CType;
    type_def_s32:        *CType;
    type_def_s64:        *CType;
    type_def_float:      *CType;
    type_def_float64:    *CType;
    type_def_jai_string: *CType;
    type_def_va_list:    *CType;
}

Generator_Library :: struct {
    using library: Library;
    // Selected file. Empty when absent, or for an uninspected literal
    // path that needs no substitution. A path doesn't imply an export map.
    path:          string;
    is_system:     bool;
    is_static:     bool;
}

#add_context generator: *Generator;

generate_bindings :: (options: Generate_Bindings_Options, output_filename: string) -> bool {
    builder, success := generate_bindings(options, log_results = true);
    defer free_buffers(*builder);
    if !success return false;
    publication := write_generated_output(output_filename, *builder);
    if publication != .PUBLISHED {
        if publication == .OUTCOME_UNCERTAIN {
            log_error(
                "Could not confirm whether generated bindings were published to \"%\"; inspect the output and any .jai-bindings-*.tmp sibling before retrying.",
                output_filename,
            );
            return false;
        }
        log_error("Could not write generated bindings to \"%\".", output_filename);
        return false;
    }
    log("Generated bindings in \"%\".", output_filename);
    return true;
}

generate_bindings :: (options: Generate_Bindings_Options, log_results: bool) -> String_Builder, bool {
    operation: Generator_State;
    operation.allocator = context.allocator;
    operation.info.allocator = operation.allocator;
    operation.parse.by_usr.allocator = operation.allocator;
    operation.parse.by_c_name.allocator = operation.allocator;
    operation.parse.placed.allocator = operation.allocator;
    operation.parse.claimed_comments.allocator = operation.allocator;
    operation.parse.source_types.allocator = operation.allocator;
    operation.parse.source_types.by_qualified_name.allocator = operation.allocator;
    operation.parse.source_types.by_tag_qualified_name.allocator = operation.allocator;
    operation.parse.source_types.enum_values_by_qualified_name.allocator = operation.allocator;
    operation.parse.source_types.values_by_qualified_name.allocator = operation.allocator;
    operation.parse.macro_definitions.allocator = operation.allocator;
    operation.parse.macro_definition_by_name.allocator = operation.allocator;
    operation.parse.effective_macros.allocator = operation.allocator;
    operation.parse.effective_macro_by_name.allocator = operation.allocator;
    operation.parse.source_tokens.allocator = operation.allocator;
    operation.parse.float_lexical_queries.allocator = operation.allocator;
    operation.parse.float_query_by_token.allocator = operation.allocator;
    operation.parse.source_policy_files.allocator = operation.allocator;
    operation.parse.source_policy_by_file.allocator = operation.allocator;
    operation.log_results = log_results;
    operation.output.allocator = context.allocator;
    operation.library_symbols.allocator = operation.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.cursor_lists.allocator = operation.allocator;
    operation.evaluation_sources.allocator = operation.allocator;
    operation.external_checks.allocator = operation.allocator;
    operation.parsed_demands.allocator = operation.allocator;
    operation.private_pointer_types.allocator = operation.allocator;
    operation.emitted_types.allocator = operation.allocator;
    operation.prepared_records.allocator = operation.allocator;
    operation.parse.macros.allocator = operation.allocator;
    defer release_generation_operation(*operation);
    output_transferred := false;
    defer if !output_transferred free_buffers(*operation.output);

    caller_context := context;
    push_context,defer_pop caller_context;
    generator := new_graph_object(*operation, Generator);
    if !generator return .{}, false;
    operation.generator = generator;
    generator.options = options;
    operation.library_os = options.os;
    operation.library_cpu = options.cpu;
    operation.library_prefix = copy_operation_string(*operation, options.generated_library_path_prefix);
    if !operation.success return .{}, false;
    context.generator = generator;
    init_generator_types(*operation);
    if !operation.success return .{}, false;

    loaded, error := load_libclang();
    if !loaded {
        log_error("%", error);
        return .{}, false;
    }

    if !parse_source_files(*operation) return .{}, false;
    find_libraries(*operation);
    if !operation.success return .{}, false;
    name_declarations(*operation);
    if !prepare_macro_previews(*operation) return .{}, false;

    visit_declarations(*operation);
    if !operation.success return .{}, false;
    bindings: Current_Bindings;
    defer current_bindings_dispose(*bindings);
    if !settle_graph_type_dependencies(*operation, final_bindings = *bindings) return .{}, false;

    if !validate_library_providers(*operation) return .{}, false;
    resolve_libraries_and_strip(*operation);
    // Library indices aren't binding keys. Stripping changes visibility,
    // and the hook can edit any saved declaration, not just append roots.
    if operation.stripped_declarations || options.will_print_bindings
        current_bindings_dispose(*bindings);
    if options.will_print_bindings {
        first_callback_member := generator.global_scope.members.count;
        callback_context := context;
        push_context callback_context {
            options.will_print_bindings();
        }
        if !freeze_callback_literal_text(*operation) return .{}, false;
        if !register_callback_declarations(*operation, first_callback_member) return .{}, false;
    }
    if !operation.success return .{}, false;

    print_bindings(*operation, *bindings);
    if !operation.success || operation.output.failed return .{}, false;
    if options.log_summary log("Bindings_Generator: emitted % declarations; stripped % by library policy; % unsupported notices; % declaration text visits.",
        operation.emitted_declarations, operation.stripped_declarations, operation.unsupported_notices, operation.frozen_declaration_visits);
    output_transferred = true;
    return operation.output, true;
}

// The host C compiler's system include directories, which libclang does not
// know on every host. Compiler-private directories (builtin headers such as
// stddef.h) are left out: libclang ships its own, matched to its version.
get_default_system_include_paths :: () -> [] string {
    if default_system_include_paths_known return default_system_include_paths;
    default_system_include_paths_known = true;
    paths := *default_system_include_paths;
    paths.allocator = GENERATOR_PROCESS_ALLOCATOR;
    #if OS == .WINDOWS {
        // Developer prompts publish the selected toolset and SDK in order.
        // Outside a prompt, leave Visual Studio discovery to Clang's driver.
        includes, ok := parser_environment("INCLUDE");
        if ok && includes {
            parts := split(includes, ";");
            defer free(parts.data);
            for parts if it array_add(paths, copy_string(it, GENERATOR_PROCESS_ALLOCATOR));
        }
    } else {
        discover_cc_paths(paths);
    }
    return paths.*;
}

#scope_module
#if OS != .WINDOWS {
discover_cc_paths :: (paths: *[..] string) {
    compilers: [..] string;
    compilers.allocator = temp;
    defer array_free(compilers);
    cc := to_string(getenv("CC"));
    if cc array_add(*compilers, cc);
    array_add(*compilers, "cc", "clang", "gcc");

    for compiler: compilers {
        // The search list is part of the -v report, which goes to stderr.
        capture_allocator := context.allocator;
        result, output, report := run_command(compiler, "-E", "-x", "c", "-v", "/dev/null", capture_and_return_output = true, print_captured_output = false);
        defer free(output.data, capture_allocator);
        defer free(report.data, capture_allocator);
        if result.exit_code != 0 continue;

        in_list := false;
        lines := split(report, "\n");
        defer free(lines.data, capture_allocator);
        for line: lines {
            trimmed := trim(line);
            if begins_with(trimmed, "#include <...> search starts here:") { in_list = true; continue; }
            if begins_with(trimmed, "End of search list.") break;
            if !in_list || !trimmed continue;
            if contains(trimmed, "/lib/clang/") || contains(trimmed, "/lib/gcc/") || contains(trimmed, "resource-root") || ends_with(trimmed, "(framework directory)") continue;
            // Cached paths outlive caller allocators; both their
            // bytes and descriptor backing use the fixed process default.
            array_add(paths, copy_string(trimmed, GENERATOR_PROCESS_ALLOCATOR));
        }
        if paths.count break;
    }
}
}
#scope_export

// Walks up pointers and typedefs until it reaches the type a typedef chain
// finally names.
find_underlying_type :: (type: *CType) -> *CType {
    result := type;
    while result && result.type_of_typedef && result.type_of_typedef.type {
        result = result.type_of_typedef.type;
    }
    return result;
}

// The name a type is known by: its struct, enum, or typedef name, or the Jai
// spelling of anything else.
get_type_name :: (type: *CType) -> string {
    return type_name_in_view(type, null);
}

// Replacement nodes use the allocator current at this call, including
// calls on retained declarations after generation has returned. Keep that
// allocator's backing alive while the declaration or retained replacement
// pointers use these nodes. The enum and any shallow-copied auxiliary metadata
// remain borrowed from their existing owners. Refusal is terminal because this
// void helper cannot report an unchanged declaration as a successful replacement.
change_type_to_enum :: (decl: *Declaration, enum_decl: *Enum) {
    if !decl {
        enum_type_replacement_failed(.INVALID_TYPE_PATH);
        return;
    }

    allocator := context.allocator;
    replacement, error := prepare_enum_type_path(decl.type, enum_decl, allocator);
    if error != .NONE {
        enum_type_replacement_failed(error);
        return;
    }

    decl.type = replacement;
    decl.decl_flags |= .NEEDS_DEFAULT_ARGUMENT_CAST;
}

change_type_to_enum :: (decl: *Declaration, enum_name: string) -> bool {
    if !context.generator {
        enum_type_replacement_invalid_context();
        return false;
    }
    for context.generator.global_scope.members {
        if it.kind == .ENUM && it.name == enum_name {
            change_type_to_enum(decl, cast(*Enum) it);
            return true;
        }
    }
    return false;
}

size_from_number_flags :: (flags: Number_Flags) -> s64 {
    if flags & ._8BIT  return 1;
    if flags & ._16BIT return 2;
    if flags & ._32BIT return 4;
    if flags & ._64BIT return 8;
    return 0;
}

is_char_pointer_type :: (type: CType) -> bool {
    pointee := find_underlying_type(type.pointer_to);
    if !pointee return false;
    return pointee.number_flags == ._8BIT || pointee.number_flags == ._8BIT | .SIGNED;
}

#scope_module

// State one generate_bindings call keeps beside the public Generator.
Generator_State :: struct {
    generator: *Generator;
    allocator: Allocator;
    owned_strings: [..] string;
    cursor_lists: [..] [] CXCursor;
    evaluation_sources: [..] *Declaration;
    external_checks: [..] *Declaration;
    private_pointer_types: [..] *CType;
    emitted_types: [..] *Emitted_C_Type;
    prepared_records: [..] *Prepared_C_Record;
    parsed_demands: [..] *C_Parsed_Demand;
    index: CXIndex;
    parse: Parse_State;
    c_integer_profile: C_Integer_Profile;
    c_float_profile: C_Float_Profile;
    info:  Address_Map; // *Declaration -> *Declaration_Info
    graph_text_custody: *Graph_String_Custody;
    // What generate_bindings returns.
    output: String_Builder;
    success := true;
    // Whether informational messages, such as a library that could not be
    // read, are logged.
    log_results: bool;
    emitted_declarations: s64;
    stripped_declarations: s64;
    unsupported_notices: s64;
    frozen_declaration_visits: s64;
    // Maps borrow the appropriate storage value for each Windows symbol.
    direct_storage: Windows_Storage = .DIRECT;
    imported_storage: Windows_Storage = .DLL_IMPORT;
    library_os: Operating_System_Tag;
    library_cpu: CPU_Tag;
    library_prefix: string;
    library_symbols: [..] Library_Symbols;
}

release_generation_operation :: (operation: *Generator_State) {
    for operation.info.keys {
        if !it continue;
        info := cast(*Declaration_Info) operation.info.values[it_index];
        release_prepared_function_emission(info.prepared_function_emission, operation.allocator);
        info.prepared_function_emission = null;
    }
    for operation.parsed_demands release_c_parsed_demand(it);
    array_free(operation.parsed_demands);
    release_source_type_index(*operation.parse.source_types);
    for policy_file: operation.parse.source_policy_files {
        array_free(policy_file.skipped_ranges);
        array_free(policy_file.directives);
        array_free(policy_file.includes);
        array_free(policy_file.history);
        array_free(policy_file.pragma_operators);
        array_free(policy_file.pragma_macros);
        free(policy_file, operation.allocator);
    }
    array_free(operation.parse.source_policy_files);
    dispose_address_map(*operation.parse.source_policy_by_file);
    if operation.parse.float_unit clang_disposeTranslationUnit(operation.parse.float_unit);
    if operation.parse.unit clang_disposeTranslationUnit(operation.parse.unit);
    if operation.index clang_disposeIndex(operation.index);
    push_allocator(operation.allocator);
    for operation.info.keys {
        if it {
            info := cast(*Declaration_Info) operation.info.values[it_index];
            release_type_cast_targets(info, operation.allocator);
            release_expression_snapshot(info.source_projection_snapshot);
            array_free(info.source_compound_demands);
            free(info, operation.allocator);
        }
    }
    dispose_address_map(*operation.info);
    release_graph_string_index(operation.graph_text_custody, operation.allocator);
    operation.graph_text_custody = null;
    dispose_name_map(*operation.parse.by_usr);
    dispose_name_map(*operation.parse.by_c_name);
    dispose_address_map(*operation.parse.placed);
    dispose_name_map(*operation.parse.claimed_comments);
    dispose_name_map(*operation.parse.effective_macro_by_name);
    dispose_name_map(*operation.parse.macro_definition_by_name);
    dispose_name_map(*operation.parse.float_query_by_token);
    for * operation.library_symbols dispose_name_map(it);
    array_free(operation.library_symbols);
    array_free(operation.parse.macros);
    array_free(operation.parse.macro_definitions);
    array_free(operation.parse.initializer_macros);
    array_free(operation.parse.effective_macros);
    array_free(operation.parse.source_tokens);
    array_free(operation.parse.float_lexical_queries);
    for operation.cursor_lists free(it.data, operation.allocator);
    array_free(operation.cursor_lists);
    array_free(operation.evaluation_sources);
    array_free(operation.external_checks);
    for operation.private_pointer_types free(it, operation.allocator);
    array_free(operation.private_pointer_types);
    release_record_layout_state(operation);
    for operation.owned_strings free(it.data, operation.allocator);
    array_free(operation.owned_strings);
}

copy_operation_string :: (operation: *Generator_State, value: string) -> string {
    if !operation.success return "";
    result := copy_string(value, operation.allocator);
    if value.count > 0 && !result.data {
        report_error(operation, "Bindings_Generator: could not allocate private source text.");
        return "";
    }
    if result.data array_add(*operation.owned_strings, result);
    return result;
}

operation_c_string :: (operation: *Generator_State, value: string) -> *u8 {
    if !operation.success return null;
    result: string;
    result.count = value.count + 1;
    result.data = cast(*u8) alloc(result.count, operation.allocator);
    if !result.data {
        report_error(operation, "Bindings_Generator: could not allocate private C text.");
        return null;
    }
    if value.count > 0 memcpy(result.data, value.data, value.count);
    result[value.count] = 0;
    array_add(*operation.owned_strings, result);
    return result.data;
}

// The returned text uses the requested owner; existing builder buffers keep
// their captured allocator.
finish_builder_with_allocator :: (builder: *String_Builder, owner: Allocator) -> string {
    push_allocator(owner);
    return builder_to_string(builder);
}

// Split descriptor backing (not the viewed bytes) lives in temporary storage.
split_temporary :: (text: string, separator: string) -> [] string {
    push_allocator(temp);
    return split(text, separator);
}

// Joined diagnostic text lives in temporary storage.
join_temporary :: (values: [] string, separator: string) -> string {
    push_allocator(temp);
    text, _ := join(..values, separator = separator);
    return text;
}

operation_builder_string :: (operation: *Generator_State, builder: *String_Builder) -> string {
    if !operation.success return "";
    if builder.failed {
        report_error(operation, "Bindings_Generator: could not build private output text.");
        return "";
    }
    length := builder_string_length(builder);
    result := finish_builder_with_allocator(builder, operation.allocator);
    if length > 0 && !result.data {
        report_error(operation, "Bindings_Generator: could not allocate private output text.");
        return "";
    }
    if result.data array_add(*operation.owned_strings, result);
    return result;
}

// The host compiler is asked once per process.
default_system_include_paths: [..] string;
default_system_include_paths_known: bool;

visit_declarations :: (generation: *Generator_State) -> bool {
    if !generation.generator.options.visitor return false;
    generator := generation.generator;
    observation: Callback_Text_Observation;
    defer end_callback_text_observation(*observation);
    called := false;
    // A visitor can append roots during a pass. Include those declarations in
    // the same pass, both initially and after a type dependency is admitted.
    index := 0;
    while index < generator.global_scope.members.count {
        observation.direct_path = true;
        if visit_declaration(generation, generator.global_scope.members[index], null, *observation) called = true;
        if !generation.success return called;
        index += 1;
    }
    if called && generator.options.visitor_text_lifetime != .CALLBACK
        if !freeze_callback_literal_text(generation) return called;
    return called;
}

visit_declaration :: (
    generation: *Generator_State,
    decl: *Declaration,
    parent: *Declaration,
    observation: *Callback_Text_Observation,
) -> bool {
    if !generation.success || !generation.generator.options.visitor return false;
    info := register_declaration(generation, decl);
    if !info return false;
    called := false;
    generator := generation.generator;
    if !info.visitor_called {
        info.visitor_called = true;
        called = true;
        was_omitted := (decl.decl_flags & .OMIT_FROM_OUTPUT) != 0;
        result: Declaration_Visit_Result;
        callback_context := context;
        push_context callback_context {
            result = generator.options.visitor(decl, parent);
        }
        if !parent && !was_omitted && decl.decl_flags & .OMIT_FROM_OUTPUT {
            if decl.kind == .TYPEDEF capture_omitted_typedef(generation, info);
            if decl.kind == .STRUCT && info.cpp_value_record == .CONSTRUCTED info.cpp_value_record = .EXTERNAL;
        }
        if generator.options.visitor_text_lifetime == .CALLBACK {
            if !freeze_visitor_text(generation, observation, decl) return true;
        } else end_callback_text_observation(observation);
        if generator.options.visitor_text_lifetime == .DECLARATION_LOCAL
            if !freeze_declaration_text(generation, decl) return true;
        if result == .STOP {
            info.visitor_stopped = true;
            return true;
        }
    } else if info.visitor_stopped {
        return false;
    }

    if decl.kind == {
        case .STRUCT;
            s := cast(*Struct) decl;
            index := 0;
            while index < s.declarations.count {
                if visit_declaration(generation, s.declarations[index], decl, observation) called = true;
                index += 1;
            }
        case .ENUM;
            e := cast(*Enum) decl;
            for e.enumerates if visit_declaration(generation, it, decl, observation) called = true;
        case .FUNCTION;
            if decl.type && decl.type.type_of_function {
                for decl.type.type_of_function.arguments if visit_declaration(generation, it, decl, observation) called = true;
            }
        case .NAMESPACE;
            n := cast(*Namespace) decl;
            index := 0;
            while index < n.declarations.count {
                if visit_declaration(generation, n.declarations[index], decl, observation) called = true;
                index += 1;
            }
    }
    return called;
}

register_callback_declarations :: (generation: *Generator_State, first_member: s64) -> bool {
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    members := generation.generator.global_scope.members;
    while first_member < members.count {
        if !register_callback_declaration_tree(generation, members[first_member], *seen) return false;
        first_member += 1;
    }
    return generation.success;
}

register_callback_declaration_tree :: (
    generation: *Generator_State,
    declaration: *Declaration,
    seen: *Address_Map,
) -> bool {
    if !generation.success || !declaration return generation.success;
    if map_contains(seen, declaration) return true;
    if !map_set(seen, declaration, declaration) {
        report_error(generation, "Bindings_Generator: could not track callback-added declarations.");
        return false;
    }
    had_registration := info_of(generation, declaration) != null;
    info := register_declaration(generation, declaration);
    if !generation.success || !info return false;
    if !had_registration {
        // will_print_bindings runs after the source visitor; its additions
        // already carry their final visitor edits and must not be revisited.
        info.visitor_called = true;
    }
    if declaration.kind == {
        case .NAMESPACE;
            for (cast(*Namespace) declaration).declarations {
                if !register_callback_declaration_tree(generation, it, seen) return false;
            }
        case .STRUCT;
            for (cast(*Struct) declaration).declarations {
                if !register_callback_declaration_tree(generation, it, seen) return false;
            }
        case .ENUM;
            for (cast(*Enum) declaration).enumerates {
                if !register_callback_declaration_tree(generation, it, seen) return false;
            }
        case .FUNCTION;
            if declaration.type && declaration.type.type_of_function {
                for declaration.type.type_of_function.arguments {
                    if !register_callback_declaration_tree(generation, it, seen) return false;
                }
            }
    }
    return generation.success;
}

// Public graph storage remains caller-owned after private operation cleanup.
new_graph_object :: (generation: *Generator_State, $T: Type) -> *T {
    if !generation.success return null;
    result := New(T, allocator = generation.allocator);
    if !result report_error(generation, "Bindings_Generator: could not allocate graph storage.");
    return result;
}

// Use the operation owner for cold graph arrays without rebinding existing backing.
add_graph_items :: (generation: *Generator_State, array: *[..]$T, values: ..T) -> bool {
    if !generation.success return false;
    if !array.allocator.proc array.allocator = generation.allocator;
    array_add(array, ..values);
    return true;
}

copy_graph_string :: (generation: *Generator_State, value: string) -> string {
    if !generation.success return "";
    if value.count < 0 || (value.count > 0 && !value.data) {
        report_error(generation, "Bindings_Generator: graph text has an invalid string view.");
        return "";
    }
    result := copy_string(value, generation.allocator);
    if value.count > 0 && !result.data {
        report_error(generation, "Bindings_Generator: could not allocate graph text.");
        return "";
    }
    if !retain_new_graph_string(generation, result) {
        free(result.data, generation.allocator);
        return "";
    }
    return result;
}

graph_builder_string :: (generation: *Generator_State, builder: *String_Builder) -> string {
    if !generation.success return "";
    if builder.failed {
        report_error(generation, "Bindings_Generator: could not build graph text.");
        return "";
    }
    length := builder_string_length(builder);
    result := finish_builder_with_allocator(builder, generation.allocator);
    if length > 0 && !result.data {
        report_error(generation, "Bindings_Generator: could not allocate graph text.");
        return "";
    }
    if !retain_new_graph_string(generation, result) {
        free(result.data, generation.allocator);
        return "";
    }
    return result;
}

format_operation_string :: (generation: *Generator_State, format: string, args: ..Any) -> string {
    if !generation.success return "";
    builder: String_Builder;
    builder.allocator = generation.allocator;
    defer free_buffers(*builder);
    print_to_builder(*builder, format, ..args);
    return operation_builder_string(generation, *builder);
}

init_generator_types :: (generation: *Generator_State) {
    generator := generation.generator;
    number :: (generation: *Generator_State, flags: Number_Flags) -> *CType {
        type := new_graph_object(generation, CType);
        if !type return null;
        type.number_flags = flags;
        type.size         = size_from_number_flags(flags);
        type.alignment    = type.size;
        return type;
    }
    generator.type_def_void = new_graph_object(generation, CType);
    if !generator.type_def_void return;
    generator.type_def_void.size = 0;
    generator.type_def_bool = new_graph_object(generation, CType);
    if !generator.type_def_bool return;
    generator.type_def_bool.size = 1;
    generator.type_def_bool.alignment = 1;
    generator.type_def_u8      = number(generation, ._8BIT);
    generator.type_def_u16     = number(generation, ._16BIT);
    generator.type_def_u32     = number(generation, ._32BIT);
    generator.type_def_u64     = number(generation, ._64BIT);
    generator.type_def_s8      = number(generation, ._8BIT  | .SIGNED);
    generator.type_def_s16     = number(generation, ._16BIT | .SIGNED);
    generator.type_def_s32     = number(generation, ._32BIT | .SIGNED);
    generator.type_def_s64     = number(generation, ._64BIT | .SIGNED);
    generator.type_def_float   = number(generation, ._32BIT | .SIGNED | .FLOAT);
    generator.type_def_float64 = number(generation, ._64BIT | .SIGNED | .FLOAT);
    if !generation.success return;
    generator.type_def_jai_string = new_graph_object(generation, CType);
    if !generator.type_def_jai_string return;
    generator.type_def_jai_string.size = 16;
    generator.type_def_jai_string.alignment = 8;
    generator.type_def_va_list = new_graph_object(generation, CType);
    if !generator.type_def_va_list return;
    generator.type_def_va_list.unsupported_spelling = "va_list";
}

report_error :: (generation: *Generator_State, format: string, args: .. Any) {
    if !generation.success return;
    generation.success = false;
    log_error(format, ..args);
}

report_unsupported :: (generation: *Generator_State, format: string, args: .. Any) {
    if !generation.success return;
    generation.unsupported_notices += 1;
    if generation.generator.options.log_unsupported log(format, ..args);
}

report_stripped :: (generation: *Generator_State, decl: *Declaration, flag: Strip_Flags, reason: string) {
    generation.stripped_declarations += 1;
    if generation.generator.options.log_stripped_declarations
        log("Stripping %: % (Generate_Bindings_Options.strip_flags.%).", decl.name, reason, flag);
}
