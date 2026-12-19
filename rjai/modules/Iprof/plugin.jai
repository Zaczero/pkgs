// Build-host plugin: measures the workspace and intervals between compilation
// phase messages. Runtime zones belong to the target, not this host instance.
// Automatic runtime instrumentation needs compiler_modify_procedure to be
// admitted by the build-host guest dispatch (#699); this hook does not edit code.
#scope_file
C :: #import "Compiler";
Workspace_Profile :: struct {
    using #as plugin: C.Metaprogram_Plugin;
    profile: Profiler;
    phase_open: bool;
}

start_workspace :: (plugin: *C.Metaprogram_Plugin, options: [] string) -> bool {
    if options.count return false;
    state := cast(*Workspace_Profile) plugin;
    begin_zone("workspace", *state.profile);
    return true;
}
observe_phase :: (plugin: *C.Metaprogram_Plugin, message: *C.Message) {
    if message.kind != .PHASE || message.workspace != plugin.workspace return;
    state := cast(*Workspace_Profile) plugin;
    if state.phase_open end_zone(*state.profile);
    phase := cast(*C.Message_Phase) message;
    begin_zone(tprint("after %", phase.phase), *state.profile);
    state.phase_open = true;
}
finish_workspace :: (plugin: *C.Metaprogram_Plugin) {
    state := cast(*Workspace_Profile) plugin;
    if state.phase_open end_zone(*state.profile);
    end_zone(*state.profile);
    update(*state.profile);
    print("Iprof build profile\n");
    print_report(*state.profile);
}
release_workspace :: (plugin: *C.Metaprogram_Plugin) {
    state := cast(*Workspace_Profile) plugin;
    // Shutdown also follows an interrupted build with no finish callback.
    state.profile.stack.count = 0;
    reset(*state.profile);
    free(state);
}

#scope_export
// Each factory call owns a fresh build profile. The metaprogram calls shutdown.
get_plugin :: () -> *C.Metaprogram_Plugin {
    state := New(Workspace_Profile);
    if !state return null;
    state.plugin.init = start_workspace;
    state.plugin.message = observe_phase;
    state.plugin.finish = finish_workspace;
    state.plugin.shutdown = release_workspace;
    return *state.plugin;
}
