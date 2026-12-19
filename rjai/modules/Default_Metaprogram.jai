#import "Basic";
#import "Compiler";

apply_cli_release :: (options: *Build_Options) {
    options.optimization_level = 2;
    options.llvm_options.code_gen_optimization_level = 2;
    options.array_bounds_check = .OFF;
    options.cast_bounds_check = .OFF;
    options.arithmetic_overflow_check = .OFF;
    options.math_bounds_check = .OFF;
    options.null_pointer_check = .OFF;
    options.stack_trace = false;
    options.backtrace_on_crash = .OFF;
    options.emit_debug_info = .NONE;
}

apply_cli_release_debug :: (options: *Build_Options) {
    options.optimization_level = 2;
    options.llvm_options.code_gen_optimization_level = 2;
    options.emit_debug_info = .DWARF;
}

apply_cli_very_debug :: (options: *Build_Options) {
    options.optimization_level = 0;
    options.llvm_options.code_gen_optimization_level = 0;
    options.stack_trace = true;
}

#scope_file

// A project replacement may offer a standalone inspector instead of a
// plugin. Prefer its plugin interface when initializing beside peers.
#if #exists(Check) {
    USE_OPTIONS :: #exists(Check.check_options) && (!#exists(Registry) || !#exists(Check.get_plugin));
} else {
    USE_OPTIONS :: false;
}

SKIP_FACETS :: Intercept_Flags.SKIP_PROCEDURE_HEADERS | .SKIP_PROCEDURE_BODIES | .SKIP_STRUCTS | .SKIP_OTHERS;
wants_typechecked :: (flags: Intercept_Flags) -> bool {
    if flags & .SKIP_ALL return false;
    if flags & .PROCEDURE_SIGNATURES return !(flags & .SKIP_PROCEDURE_HEADERS);
    return (flags & SKIP_FACETS) != SKIP_FACETS;
}

default_build :: (add_sources: (target: Workspace), name: string, directory: string, exact_name: bool, tokens: []string) {
    target := compiler_create_workspace("Target Program");
    plugins: [..]*Metaprogram_Plugin;
    #if #exists(Registry) {
        ok, items, _ := Registry.parse_plugin_arguments(tokens);
        if !ok { compiler_report("invalid build plugin arguments"); return; }
        #if #exists(Registry.init_plugins_with_policy) {
            if !Registry.init_plugins_with_policy(items, *plugins, target, true) return;
        } else if !Registry.init_plugins(items, *plugins, target) {
            compiler_report("build plugin initialization failed");
            return;
        }
    }
    defer { for p: plugins if p.shutdown != null p.shutdown(p); }

    options := get_build_options(target);
    options.output_executable_name = name;
    options.output_path = directory;
    if exact_name options.append_executable_filename_extension = false;
    set_build_options(options, target);

    // A module-specific hook must receive its own factory's pointer. The
    // generated registry binds the pair after all explicit plugins initialize.
    subscriber: *Metaprogram_Plugin;
    select_flags: (p: *Metaprogram_Plugin) -> Intercept_Flags;
    #if #exists(Check) && !USE_OPTIONS {
        // Acquire the implicit plugin once, without changing user arguments.
        checker := Check.get_plugin();
        if !checker { compiler_report("Check returned a null plugin", mode = .ERROR_CONTINUABLE); return; }
        added, _ := array_add_if_unique(*plugins, checker);
        if !added {
            compiler_report("plugin `Check` factory returned an already-acquired pointer", mode = .ERROR_CONTINUABLE);
            return;
        }
        checker.workspace = target;
        if checker.init != null && !checker.init(checker, .[]) {
            compiler_report("could not initialize Check", mode = .ERROR_CONTINUABLE);
            return;
        }
        #if #exists(Check.plugin_intercept_flags) {
            subscriber = checker;
            select_flags = Check.plugin_intercept_flags;
        }
    } else #if #exists(Registry) {
        #if #exists(Registry.default_check_subscription) {
            subscriber, select_flags = Registry.default_check_subscription(plugins);
        }
    }

    // Let peers select the live stream before Check asks for private events.
    flags := Intercept_Flags.SKIP_ALL;
    for p: plugins if p != subscriber && p.before_intercept != null p.before_intercept(p, *flags);
    private := !wants_typechecked(flags);
    if subscriber {
        if private flags = select_flags(subscriber);
        else if subscriber.before_intercept != null subscriber.before_intercept(subscriber, *flags);
    }
    #if USE_OPTIONS {
        checks := Check.check_options(target);
        requested := Check.check_intercept_flags(target, *checks);
        inspect_typed := wants_typechecked(requested);
        if private flags = requested;
        else if inspect_typed {
            if (flags ^ requested) & .PROCEDURE_SIGNATURES {
                compiler_report("Check and plugins cannot share live events and PROCEDURE_SIGNATURES", mode = .ERROR_CONTINUABLE);
                return;
            }
            // Widen only the filters. Batching and specialized bodies belong to peers.
            filters :: SKIP_FACETS | .SKIP_IMPORTS | .SKIP_EXPRESSIONS_WITHOUT_NOTES;
            flags &= requested | ~filters;
        }
    }

    #if #exists(Registry) {
        for item, index: items {
            p := plugins[index];
            args := item.arguments;
            cursor := 0;
            while p.handle_one_option != null && cursor < args.count {
                next := p.handle_one_option(p, args, cursor);
                if next < cursor || next > args.count {
                    compiler_report("invalid plugin option cursor", mode = .ERROR_CONTINUABLE);
                    return;
                }
                cursor = ifx next == cursor then cursor + 1 else next;
            }
        }
    }

    add_sources(target);
    for p: plugins if p.add_source != null p.add_source(p);
    compiler_begin_intercept(target, flags);
    while true {
        message := compiler_wait_for_message();
        if !message return;
        // A plugin can intercept another workspace in this same activation.
        is_target := message.workspace == target;
        if is_target && private && message.kind == .TYPECHECKED {
            if subscriber && subscriber.message != null subscriber.message(subscriber, message);
        } else {
            for p: plugins if p.message != null p.message(p, message);
        }
        if !is_target continue;
        if message.kind == .DEBUG_DUMP {
            dump := cast(*Message_Debug_Dump) message;
            print("%", dump.dump_text, to_standard_error = false);
        }
        #if USE_OPTIONS {
            if inspect_typed || message.kind != .TYPECHECKED Check.check_message(target, *checks, message);
        }
        if message.kind == .COMPLETE break;
    }
    for p: plugins if p.finish != null p.finish(p);
    compiler_end_intercept(target);
}
