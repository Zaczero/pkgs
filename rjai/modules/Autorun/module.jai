#scope_file
#import "Basic";
#import "Compiler";
#import "Process";
Paths :: #import "String";

init_autorun :: (plugin: *Metaprogram_Plugin, args: [] string) -> bool {
    if args.count == 0 return true;
    compiler_report("`+Autorun` takes no arguments; put compiler options after `---`");
    return false;
}

run_completed_executable :: (plugin: *Metaprogram_Plugin, message: *Message) {
    if message.workspace != plugin.workspace || message.kind != .COMPLETE return;
    if (cast(*Message_Complete) message).error_code == .NONE {
        run_build_result_of_workspace(plugin.workspace);
    }
}

release_plugin :: (plugin: *Metaprogram_Plugin) { free(plugin); }

#scope_export

get_plugin :: () -> *Metaprogram_Plugin {
    plugin := New(Metaprogram_Plugin);
    if !plugin return null;
    plugin.init = init_autorun;
    plugin.message = run_completed_executable;
    plugin.shutdown = release_plugin;
    return plugin;
}

// The caller must have observed successful COMPLETE before calling.
// Compiler exposes configuration here, not a post-completion status query.
run_build_result_of_workspace :: (workspace: Workspace) {
    options := get_build_options(workspace);
    if !options.do_output ||
       (options.output_type != .EXECUTABLE && options.output_type != .POSITION_INDEPENDENT_EXECUTABLE) {
        write_string("Autorun: workspace did not request an executable; use a successful executable build\n", to_standard_error = true);
        exit(1);
    }
    if options.os_target != OS || options.cpu_target != CPU {
        write_string("Autorun: workspace executable targets another host\n", to_standard_error = true);
        exit(1);
    }
    filename := options.output_executable_name;
    if !filename {
        write_string("Autorun: workspace has no executable filename; complete its build before running\n", to_standard_error = true);
        exit(1);
    }
    // Linux executables have no automatic suffix. Other host ports use their
    // executable suffix only when the append option is enabled.
    #if OS == .WINDOWS {
        _, has_extension := Paths.path_extension(filename);
        if options.append_executable_filename_extension && !has_extension filename = tprint("%.exe", filename);
    } else #if OS == .WASM {
        write_string("Autorun: WebAssembly requires an explicit host\n", to_standard_error = true);
        exit(1);
    }
    // Anchor even a bare output name so launch never searches PATH.
    directory := ifx options.output_path then options.output_path else ".";
    path := filename;
    #if OS == .WINDOWS {
        path = Paths.path_join(directory, filename);
    } else {
        // A backslash is an ordinary byte in a POSIX filename.
        if !Paths.is_absolute_path(filename) path = tprint("%/%", directory, filename);
    }
    if !path {
        write_string("Autorun: cannot construct executable path\n", to_standard_error = true);
        exit(1);
    }
    defer {
        #if OS == .WINDOWS { free(path.data); }
    }
    result, _, _, _ := run_command(path);
    if result.type == .FAILED_TO_LAUNCH {
        write_string(tprint("Autorun: cannot launch %; check that the completed executable exists and can run\n", path), to_standard_error = true);
        exit(1);
    }
    if result.type == .SIGNALED {
        write_string(tprint("Autorun: program % terminated by signal %\n", path, result.signal), to_standard_error = true);
        exit(1);
    }
    if result.type != .EXITED {
        write_string(tprint("Autorun: program % did not report an exit status\n", path), to_standard_error = true);
        exit(1);
    }
    // Zero returns to the build script, so it can run further workspaces.
    // Nonzero statuses use the CLI's shared compile-time exit normalization.
    if result.exit_code != 0 exit(result.exit_code);
}
