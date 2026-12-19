#import "Basic";
#import "Compiler";

#scope_module;

Basic :: #import "Basic";

format_argument_count :: (format_string: string) -> int, bool, int {
    adjacent := false;
    explicit := 0;
    cursor := 0;
    next := 0;
    highest := 0;
    while cursor < format_string.count {
        if format_string[cursor] == #char "\\" && cursor + 1 < format_string.count && format_string[cursor + 1] == #char "%" {
            cursor += 2;
            continue;
        }
        if format_string[cursor] != #char "%" {
            cursor += 1;
            continue;
        }

        cursor += 1;

        if cursor < format_string.count && format_string[cursor] == #char "%" adjacent = true;
        // Only positive indices are explicit; a bare `%` or all-zero index
        // consumes the next sequential argument. Suffix letters stay literal.
        argument_count, end := Basic.parse_format_index(format_string, cursor);
        cursor = end;
        if argument_count > explicit explicit = argument_count;
        if argument_count == 0 {
            if next < S64_MAX next += 1;
            argument_count = next;
        }
        if argument_count > highest highest = argument_count;
    }
    return highest, adjacent, explicit;
}

format_argument_phrase :: (count: int) -> string {
    if count == 1 return "1 argument";
    return tprint("% arguments", count);
}

format_argument_node :: (header: *Code_Procedure_Header, call: *Code_Procedure_Call) -> format: *Code_Node, variadic_index: int {
    if call.arguments_sorted.count != header.arguments.count return null, -1;

    variadic_index := -1;
    index := 0;
    while index < call.arguments_sorted.count {
        if call.arguments_sorted[index] == null {
            if variadic_index >= 0 return null, -1;
            variadic_index = index;
        }
        index += 1;
    }
    if variadic_index <= 0 return null, -1;

    index = variadic_index;
    while index > 0 {
        index -= 1;
        formal := header.arguments[index];
        if formal.type_inst && formal.type_inst.result && formal.type_inst.result.type == .STRING {
            return call.arguments_sorted[index], variadic_index;
        }
    }
    return null, -1;
}

variadic_argument_count :: (call: *Code_Procedure_Call, variadic_index: int) -> count: int, known: bool {
    count := 0;
    for argument: call.arguments_unsorted {
        expression := argument.expression;
        if !expression {
            return count, false;
        }
        if argument.name != null continue;
        // The ,, separator has no type. Directives such as #file and #line
        // share its public kind but are typed arguments, not separators.
        if expression.kind == .UNINITIALIZED && !expression.type break;

        fixed_argument := false;
        index := 0;
        while index < call.arguments_sorted.count {
            if index != variadic_index && call.arguments_sorted[index] == expression {
                fixed_argument = true;
                break;
            }
            index += 1;
        }
        if fixed_argument continue;

        if expression.node_flags & .EXPRESSION_IS_SPREAD return count, false;
        count += 1;
    }
    return count, true;
}

// A call retains its provider CodeTree node; the Typechecked wrapper is a
// separate graph projection. Match the full source header identity before
// reading the wrapper-only linkage fields.
procedure_header_source_matches :: (
    candidate: *Code_Procedure_Header,
    resolved: *Code_Procedure_Header,
) -> bool {
    return candidate.name == resolved.name
        && get_filename(candidate) == get_filename(resolved)
        && candidate.location.l0 == resolved.location.l0
        && candidate.location.c0 == resolved.location.c0
        && candidate.location.l1 == resolved.location.l1
        && candidate.location.c1 == resolved.location.c1
        && candidate.arguments.count == resolved.arguments.count
        && candidate.returns.count == resolved.returns.count;
}

#scope_export;
// Snapshot the workspace policy before intercepting. A build may change individual
// fields before check_intercept_flags; imported modules have their own policy.
Check_Modes :: struct {
    format_string: Check_Mode;
    immediate_defer: Check_Mode;
    enum_flags_zero_mask: Check_Mode;
}
Check_Options :: struct {
    using program: Check_Modes;
    imports: Check_Modes;
}

check_options :: (workspace: Workspace) -> Check_Options {
    options: Check_Options;
    options.program = workspace_modes(workspace, false);
    options.imports = workspace_modes(workspace, true);
    return options;
}

// Only use for a dedicated intercept. A plugin sharing another observer's
// subscription cannot discard imports, change message boundaries or skip headers.
check_intercept_flags :: (workspace: Workspace, options: *Check_Options) -> Intercept_Flags {
    flags := Intercept_Flags.SKIP_PROCEDURE_HEADERS | .SKIP_STRUCTS | .SKIP_OTHERS | .BATCH_TYPECHECKED | .SPECIALIZED_BODIES;
    if !enabled(options.imports) {
        if !enabled(options.program) return .SKIP_ALL;
        flags |= .SKIP_IMPORTS;
    }
    return flags;
}

#scope_module;
workspace_modes :: (w: Workspace, imported: bool) -> Check_Modes {
    return .{compiler_get_check_mode(w, "format_string", imported),
             compiler_get_check_mode(w, "immediate_defer", imported),
             compiler_get_check_mode(w, "enum_flags_zero_mask", imported)};
}
enabled :: (m: Check_Modes) -> bool {
    return m.format_string != .OFF || m.immediate_defer != .OFF || m.enum_flags_zero_mask != .OFF;
}

apply_notes :: (modes: *Check_Modes, notes: [] Code_Note) {
    for notes {
        if it.text == "NoCheck" modes.* = .{};
        if it.text == "NoCheck(format_string)" modes.format_string = .OFF;
        if it.text == "NoCheck(immediate_defer)" modes.immediate_defer = .OFF;
        if it.text == "NoCheck(enum_flags_zero_mask)" modes.enum_flags_zero_mask = .OFF;
    }
}

report :: (target: *Workspace, mode: Check_Mode, node: *Code_Node, text: string) {
    if mode == .ERROR {
        if target compiler_set_workspace_status(.FAILED, target.*);
        compiler_report(text, make_location(node), mode = .ERROR_CONTINUABLE);
    }
    else if mode == .WARNING compiler_report(text, make_location(node), mode = .WARNING);
}

check_call :: (target: *Workspace, mode: Check_Mode, node: *Code_Node) {
    call := cast(*Code_Procedure_Call) node;
    resolved := call.resolved_procedure_expression;
    if !resolved || resolved.kind != .PROCEDURE_HEADER return;
    header := cast(*Code_Procedure_Header) resolved;
    for note: header.notes {
        if note.text != "PrintLike" continue;
        format_node, variadic_index := format_argument_node(header, call);
        if !format_node || format_node.kind != .LITERAL return;
        literal := cast(*Code_Literal) format_node;
        if literal.value_type != .STRING return;
        given, known := variadic_argument_count(call, variadic_index);
        if !known return;
        required, adjacent, explicit := format_argument_count(literal._string);
        if required == given return;
        if adjacent && required > given {
            report(target, mode, format_node, "%% consumes two arguments; use \\% for a literal percent [format_string]");
        } else if explicit > given {
            report(target, mode, format_node, tprint("% references argument %, but only % supplied [format_string]", header.name, explicit, given));
        } else {
            report(target, mode, format_node, tprint("% requires %, got % [format_string]", header.name, format_argument_phrase(required), given));
        }
        return;
    }
}

check_defer :: (target: *Workspace, mode: Check_Mode, branch: *Code_Node) {
    if !branch || branch.kind != .BLOCK return;
    block := cast(*Code_Block) branch;
    if block.statements.count != 1 return;
    statement := block.statements[0];
    // The implicit single-statement block starts at its statement, not a brace.
    if statement.kind == .DEFER && statement.l0 == branch.l0 && statement.c0 == branch.c0 {
        report(target, mode, statement, "defer runs at the end of this branch; use defer if for scope exit [immediate_defer]");
    }
}

// A zero-valued enum member or an actual zero literal, not a local or a
// specialization parameter which happens to have been folded to zero.
zero_mask :: (mask: *Code_Node, other: *Code_Node) -> bool {
    if !other.type || other.type.type != .ENUM return false;
    flags := cast(*Type_Info_Enum) other.type;
    if !(flags.enum_type_flags & .FLAGS) return false;
    if mask.kind == .LITERAL {
        literal := cast(*Code_Literal) mask;
        if literal.value_type != .NUMBER || literal.value_flags & .FLOAT || literal._u64 != 0 return false;
        // A wide integer can project as zero in the 64-bit integer slot.
        // Binary64 rounds its magnitude, but no nonzero integer rounds to zero.
        return flags.runtime_size <= size_of(s64) || literal.values._float64 == 0;
    }
    // Reflected member values carry only 64 bits. For a wider enum a
    // reflected zero does not establish that the member actually is zero.
    if flags.runtime_size > size_of(s64) return false;
    if mask.kind != .BINARY_OPERATOR || mask.type != other.type return false;
    selector := cast(*Code_Binary_Operator) mask;
    if selector.operator_type != cast(Operator_Type) #char "." return false;
    // Inferred .NAME has only the left operand, while Type.NAME has both.
    name_node := selector.left;
    if selector.right {
        if !selector.left || !selector.left.type || selector.left.type.type != .TYPE return false;
        name_node = selector.right;
    }
    if !name_node || name_node.kind != .IDENT return false;
    member := cast(*Code_Ident) name_node;
    for name, i: flags.names {
        if name == member.name return flags.values[i] == 0;
    }
    return false;
}

check_mask :: (target: *Workspace, mode: Check_Mode, condition: *Code_Node) {
    if !condition || condition.kind != .BINARY_OPERATOR || !condition.type || condition.type.type != .BOOL return;
    test := cast(*Code_Binary_Operator) condition;
    if test.operator_type != cast(Operator_Type) #char "&" || !test.left || !test.right return;
    mask := test.right;
    if !zero_mask(mask, test.left) {
        if !zero_mask(test.left, mask) return;
        mask = test.left;
    }
    report(target, mode, mask, "& with a zero mask is always false; use == to test for no flags [enum_flags_zero_mask]");
}

#scope_export;
// Inspectors own their status. A build plugin must also stop the observed
// target from publishing an artifact or announcing a successful completion.
check_message :: (workspace: Workspace, options: *Check_Options, message: *Message, fail_target := false) {
    target: *Workspace;
    if fail_target target = *workspace;
    if message.kind != .TYPECHECKED || message.workspace != workspace return;
    typed := cast(*Message_Typechecked) message;
    modes: Check_Modes;
    suppressed: *Code_Node;
    for entry: typed.all {
        node := entry.expression;
        if !node continue;
        if node.kind == .PROCEDURE_BODY {
            body := cast(*Code_Procedure_Body) node;
            suppressed = null;
            modes = options.program;
            if !node.enclosing_load || !node.enclosing_load.enclosing_import || node.enclosing_load.enclosing_import.module_type != .MAIN_PROGRAM modes = options.imports;
            if body.header apply_notes(*modes, body.header.notes);
        } else if node.kind == .DECLARATION && modes.format_string != .OFF {
            decl := cast(*Code_Declaration) node;
            for note: decl.notes {
                if note.text == "NoCheck" || note.text == "NoCheck(format_string)" suppressed = node;
            }
        } else if node.kind == .PROCEDURE_CALL && modes.format_string != .OFF {
            if suppressed && (node.l0 < suppressed.l1 || (node.l0 == suppressed.l1 && node.c0 < suppressed.c1)) continue;
            check_call(target, modes.format_string, node);
        } else if node.kind == .WHILE && modes.enum_flags_zero_mask != .OFF {
            loop := cast(*Code_While) node;
            check_mask(target, modes.enum_flags_zero_mask, loop.condition);
        } else if node.kind == .IF {
            branch := cast(*Code_If) node;
            if branch.if_flags & .IS_STATIC || !branch.condition || !branch.condition.type continue;
            if modes.immediate_defer != .OFF {
                check_defer(target, modes.immediate_defer, branch.then_block);
                check_defer(target, modes.immediate_defer, branch.else_block);
            }
            if modes.enum_flags_zero_mask != .OFF check_mask(target, modes.enum_flags_zero_mask, branch.condition);
        }
    }
}

check_typechecked_message :: (plugin: *Metaprogram_Plugin, message: *Message) {
    if message.kind != .TYPECHECKED return;
    options := check_options(message.workspace);
    check_message(message.workspace, *options, message);
}

#scope_module;
Text :: #import "String";

// Reflected system filenames bypass logical-name expansion, including
// filenames that aren't valid images on this host.
system_filename :: (name: string) -> bool {
    return Text.ends_with_nocase(name, ".dll") || Text.ends_with_nocase(name, ".lib")
        || Text.ends_with(name, ".a") || Text.ends_with(name, ".dylib")
        || Text.ends_with(name, ".so") || Text.contains(name, ".so.");
}

#if OS == .WINDOWS {
    kernel32 :: #system_library "kernel32";
    MultiByteToWideChar :: (page: u32, flags: u32, source: *u8, length: s32, dest: *u16, capacity: s32) -> s32 #foreign kernel32;
    LoadLibraryExW :: (name: *u16, file: *void, flags: u32) -> *void #foreign kernel32;
    GetProcAddress :: (module: *void, name: *u8) -> *void #foreign kernel32;
    FreeLibrary :: (module: *void) -> s32 #foreign kernel32;

    open_foreign_library :: (name: string) -> *void {
        LOAD_LIBRARY_SEARCH_SYSTEM32 :: 0x800;
        LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR :: 0x100;
        flags: u32 = LOAD_LIBRARY_SEARCH_SYSTEM32;
        if Text.contains_any_character(name, "/\\") {
            // Project images carry the declaring source's directory. Require
            // an absolute path, as does LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR.
            flags |= LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR;
        } else {
            if Text.contains(name, ":") || name == "." || name == ".." return null;
            if Text.equal_nocase(name, "libc") || Text.equal_nocase(name, "c") name = "ucrtbase.dll";
            else if Text.equal_nocase(name, "OpenGL") name = "opengl32.dll";
            else if !system_filename(name) {
                name = tprint("%.dll", name);
            }
        }
        // CP_UTF8, MB_ERR_INVALID_CHARS. Never let a replacement character
        // redirect the probe to a different DLL.
        if !name || name.count > 0x7fffffff return null;
        wide := cast(*u16) alloc((name.count + 1) * 2);
        if !wide return null;
        defer Basic.free(wide);
        n := MultiByteToWideChar(65001, 8, name.data, xx name.count, wide, xx name.count);
        if n <= 0 return null;
        wide[n] = 0;
        return LoadLibraryExW(wide, null, flags);
    }

    missing_symbol :: (handle: *void, symbol: *u8) -> bool {
        defer FreeLibrary(handle);
        return GetProcAddress(handle, symbol) == null;
    }
} else #if OS == .LINUX || OS == .MACOS {
    libc :: #system_library "libc";
    dlopen :: (name: *u8, flags: s32) -> *void #foreign libc;
    dlerror :: () -> *u8 #foreign libc;
    dlsym :: (handle: *void, name: *u8) -> *void #foreign libc;
    dlclose :: (handle: *void) -> s32 #foreign libc;

    open_image :: (name: string) -> *void {
        if !name return null;
        c_name := to_c_string(name);
        if !c_name return null;
        defer Basic.free(c_name);
        RTLD_NOW :: 2;
        #if OS == .MACOS {
            RTLD_LOCAL :: 4;
            return dlopen(c_name, RTLD_NOW | RTLD_LOCAL);
        } else {
            return dlopen(c_name, RTLD_NOW);
        }
    }

    open_foreign_library :: (name: string) -> *void {
        #if OS == .MACOS {
            if name[0] == #char "/" {
                handle := open_image(name);
                if handle || Text.contains(name, ".framework/") return handle;
                if Text.find_index_from_right(name, ".") > Text.find_index_from_right(name, "/") return null;
                return open_image(tprint("%.dylib", name));
            }
            if Text.contains_any_character(name, "/\\") || name == "." || name == ".." return null;
            if name == "c" || name == "libc" || name == "System" || name == "libSystem" {
                return open_image("/usr/lib/libSystem.B.dylib");
            }
            if system_filename(name) return open_image(tprint("/usr/lib/%", name));
            if !Text.starts_with(name, "lib") {
                handle := open_image(tprint("/usr/lib/lib%.dylib", name));
                if handle return handle;
            }
            handle := open_image(tprint("/usr/lib/%.dylib", name));
            if handle return handle;
            return open_image(tprint("/System/Library/Frameworks/%.framework/%", name, name));
        } else {
            // These are literal compiler operands, not dlopen expressions.
            for byte: name {
                if byte != #char "$" continue;
                suffix := Text.slice(name, it_index + 1, name.count - it_index - 1);
                for token: string.["ORIGIN", "LIB", "PLATFORM"] {
                    if Text.starts_with(suffix, tprint("{%}", token)) return null;
                    if !Text.starts_with(suffix, token) continue;
                    if suffix.count == token.count return null;
                    c := suffix[token.count];
                    if c != #char "_" && !(c >= #char "A" && c <= #char "Z")
                        && !(c >= #char "a" && c <= #char "z") && !(c >= #char "0" && c <= #char "9") return null;
                }
            }
            handle := open_image(name);
            if handle || Text.contains(name, "/") return handle;
            if name == "libc.so" return open_image("libc.so.6");
            if name == "libm.so" return open_image("libm.so.6");
            if system_filename(name) || Text.contains(name, ".so") return null;
            stem := name;
            while stem.count > 0 {
                handle = open_image(tprint("%.so", stem));
                if handle return handle;
                for 0..9 {
                    handle = open_image(tprint("%.so.%", stem, it));
                    if handle return handle;
                }
                if Text.starts_with(stem, "lib") return null;
                stem = tprint("lib%", name);
            }
            return null;
        }
    }

    missing_symbol :: (handle: *void, symbol: *u8) -> bool {
        defer dlclose(handle);
        dlerror();
        dlsym(handle, symbol);
        return dlerror() != null;
    }
}

check_foreign_binding :: (header: *Code_Procedure_Header, library: string, symbol: string) {
    #if OS == .WINDOWS || OS == .LINUX || OS == .MACOS {
        for library if !it return;
        for symbol if !it return;
        c_symbol := to_c_string(symbol);
        if !c_symbol return;
        defer Basic.free(c_symbol);
        handle := open_foreign_library(library);
        // A valid static link input need not have a loadable image.
        if !handle return;
        if missing_symbol(handle, c_symbol) {
            compiler_report(
                tprint("Foreign symbol '%' was not found in library '%'.", symbol, library),
                make_location(*header.node),
                mode = .WARNING,
            );
        }
    }
}

#scope_export;
// Only for trusted native workspaces. Request BATCH_TYPECHECKED with
// procedure headers and bodies so direct calls can be matched to providers.
check_foreign_bindings :: (message: *Message) {
    if !message || message.kind != .TYPECHECKED return;

    host := get_host_build_options();
    target := get_build_options(message.workspace);
    if target.os_target != host.os_target || target.cpu_target != host.cpu_target return;
    if OS != host.os_target || CPU != host.cpu_target return;

    typechecked := cast(*Message_Typechecked) message;
    checked_headers: [..] *Code_Procedure_Header;
    defer array_free(checked_headers);
    for entry: typechecked.all {
        node := entry.expression;
        if !node || node.kind != .PROCEDURE_CALL continue;

        call := cast(*Code_Procedure_Call) node;
        resolved := call.resolved_procedure_expression;
        if resolved == null || resolved.kind != .PROCEDURE_HEADER continue;
        header := cast(*Code_Procedure_Header) resolved;

        wrapper: *Typechecked_Procedure_Header = null;
        ambiguous := false;
        for * candidate: typechecked.procedure_headers {
            if !candidate.expression || !procedure_header_source_matches(candidate.expression, header) continue;
            if wrapper {
                if wrapper.foreign_library != candidate.foreign_library
                    || wrapper.foreign_symbol != candidate.foreign_symbol {
                    ambiguous = true;
                }
            } else {
                wrapper = candidate;
            }
        }
        if ambiguous || !wrapper || !wrapper.foreign_library || !wrapper.foreign_symbol continue;

        already_checked := false;
        for checked_headers {
            if it == wrapper.expression {
                already_checked = true;
                break;
            }
        }
        if already_checked continue;

        array_add(*checked_headers, wrapper.expression);
        check_foreign_binding(wrapper.expression, wrapper.foreign_library, wrapper.foreign_symbol);
    }
}

// Check the selected workspace's calls; loading foreign libraries is a
// separate explicit host operation, not a side effect of format inspection.
do_error_checking :: check_typechecked_message;

// For the sole plugin returned by this module's get_plugin, after init.
// A shared plugin list must use before_intercept instead.
plugin_intercept_flags :: (plugin: *Metaprogram_Plugin) -> Intercept_Flags {
    state := cast(*Check_Plugin) plugin;
    sample_options(state);
    return check_intercept_flags(plugin.workspace, *state.options);
}

get_plugin :: () -> *Metaprogram_Plugin {
    state := New(Check_Plugin);
    if !state return null;
    state.plugin.init = init_check_plugin;
    state.plugin.message = receive_message;
    state.plugin.shutdown = release_check_plugin;
    state.plugin.before_intercept = request_call_messages;
    return *state.plugin;
}

#scope_file
Check_Plugin :: struct {
    plugin: Metaprogram_Plugin;
    options: Check_Options;
    override_format, override_defer, override_mask: bool;
    sampled: bool;
}

sample_options :: (state: *Check_Plugin) {
    // Every plugin has now initialized and may have set workspace policy.
    // Explicit arguments replace the corresponding program modes only.
    options := check_options(state.plugin.workspace);
    if state.override_format options.format_string = state.options.format_string;
    if state.override_defer options.immediate_defer = state.options.immediate_defer;
    if state.override_mask options.enum_flags_zero_mask = state.options.enum_flags_zero_mask;
    state.options = options;
    state.sampled = true;
}

init_check_plugin :: (plugin: *Metaprogram_Plugin, args: [] string) -> bool {
    state := cast(*Check_Plugin) plugin;
    for arg: args {
        i := 0;
        while i < arg.count && arg[i] != #char "=" i += 1;
        if i >= arg.count { compiler_report("+Check expects name=off|warning|error"); return false; }
        name := string.{i, arg.data};
        value := string.{arg.count-i-1, arg.data+i+1};
        mode: Check_Mode;
        if value == "off" mode = .OFF;
        else if value == "warning" mode = .WARNING;
        else if value == "error" mode = .ERROR;
        else { compiler_report("+Check expects name=off|warning|error"); return false; }
        if name == "format_string" {state.options.format_string = mode; state.override_format = true;}
        else if name == "immediate_defer" {state.options.immediate_defer = mode; state.override_defer = true;}
        else if name == "enum_flags_zero_mask" {state.options.enum_flags_zero_mask = mode; state.override_mask = true;}
        else { compiler_report(tprint("unknown +Check option `%`; expected format_string, immediate_defer or enum_flags_zero_mask; use -check for compiler checks", name)); return false; }
    }
    return true;
}

receive_message :: (plugin: *Metaprogram_Plugin, message: *Message) {
    if message.kind != .TYPECHECKED return;
    state := cast(*Check_Plugin) plugin;
    // A caller managing its own flags need not call before_intercept.
    if !state.sampled sample_options(state);
    check_message(plugin.workspace, *state.options, message, fail_target = true);
}

release_check_plugin :: (plugin: *Metaprogram_Plugin) { free(cast(*Check_Plugin) plugin); }
request_call_messages :: (plugin: *Metaprogram_Plugin, flags: *Intercept_Flags) {
    requested := plugin_intercept_flags(plugin);
    if requested & .SKIP_ALL return;
    if flags.* & .PROCEDURE_SIGNATURES compiler_report("Check needs procedure bodies; use a separate intercept for PROCEDURE_SIGNATURES");
    // A shared subscription may have later subscribers. Change only skip
    // bits; batching and opt-in event classes belong to the intercept owner.
    flags.* &= ~(Intercept_Flags.SKIP_ALL | .SKIP_PROCEDURE_BODIES | .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    if !(requested & .SKIP_IMPORTS) flags.* &= ~Intercept_Flags.SKIP_IMPORTS;
}
