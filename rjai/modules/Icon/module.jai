// Install an application icon before signing, on a Windows build host. The
// build owns the unsigned output exclusively; see Windows_Resources for IDs.
#scope_file
#import "Basic";
#import "Compiler";
Resources :: #import "Windows_Resources";
W :: #import "Windows";

#scope_export
// Use one instance per build. A single intercept can leave workspace unset:
// the first message selects it. For multiplexed streams set workspace before
// dispatch. The caller retains the filename through COMPLETE; empty disables.
My_Plugin :: struct {
    icon_filename: string;
    workspace: Workspace;
}

message :: (state: *My_Plugin, event: *Message) {
    if !event return;
    if !state.workspace state.workspace = event.workspace;
    if event.workspace != state.workspace || event.kind != .PHASE || !state.icon_filename return;
    phase := cast(*Message_Phase) event;
    if phase.phase != .POST_WRITE_EXECUTABLE || phase.executable_write_failed || phase.linker_exit_code != 0 return;
    options := get_build_options(event.workspace);
    if options.os_target != .WINDOWS || !options.do_output || options.use_custom_link_command return;
    if options.output_type != .EXECUTABLE && options.output_type != .POSITION_INDEPENDENT_EXECUTABLE return;

    // Only the publication knows the destination after CLI overrides. Never
    // guess from the basename: another build can have the same leaf name.
    path := phase.executable_name;
    if !path {
        compiler_report("Icon: missing published executable path");
        return;
    }
    if !Resources.set_icon_by_filename(path, state.icon_filename) {
        error := W.GetLastError();
        compiler_report(tprint("Icon: cannot install % in % (Win32 error %)", state.icon_filename, path, error));
    }
}

// +Icon [filename.ico]. The registry owns this instance through shutdown.
get_plugin :: () -> *Metaprogram_Plugin {
    state := New(Registered_Icon);
    if !state return null;
    state.plugin.init = configure;
    state.plugin.message = receive;
    state.plugin.shutdown = release;
    return *state.plugin;
}

#scope_file
Registered_Icon :: struct {
    using #as plugin: Metaprogram_Plugin;
    icon: My_Plugin;
}

configure :: (plugin: *Metaprogram_Plugin, args: []string) -> bool {
    state := cast(*Registered_Icon) plugin;
    state.icon.workspace = plugin.workspace;
    if args.count == 0 return true;
    if args.count != 1 || !args[0] {
        compiler_report("Expected +Icon [filename.ico]", mode = Report.ERROR_CONTINUABLE);
        return false;
    }
    state.icon.icon_filename = copy_string(args[0]);
    return state.icon.icon_filename.count != 0;
}

receive :: (plugin: *Metaprogram_Plugin, event: *Message) {
    if !event || event.workspace != plugin.workspace return;
    state := cast(*Registered_Icon) plugin;
    message(*state.icon, event);
}

release :: (plugin: *Metaprogram_Plugin) {
    state := cast(*Registered_Icon) plugin;
    if state.icon.icon_filename.data free(state.icon.icon_filename.data);
    free(state);
}
