// The session supplies the invocation root's handle and stops the batch at
// TYPECHECKED_ALL_WE_CAN. It retains responsibility for native publication.
#import "Compiler";
Check :: #import "Check";

observe_program :: (target: Workspace) {
    #if #exists(Check.check_options) {
        checker := Check.check_options(target);
        compiler_begin_intercept(target, Check.check_intercept_flags(target, *checker));
        while true {
            message := compiler_wait_for_message();
            if !message return;
            if message.kind == .COMPLETE || message.kind == .ERROR
                || (message.kind == .PHASE && (cast(*Message_Phase) message).phase == .TYPECHECKED_ALL_WE_CAN) break;
            Check.check_message(target, *checker, message);
        }
        compiler_end_intercept(target);
    } else {
        // A project may supply only the public plugin interface.
        plugin := Check.get_plugin();
        if !plugin {compiler_report("Check returned a null plugin"); return;}
        plugin.workspace = target;
        defer {if plugin.shutdown != null plugin.shutdown(plugin);}
        args: []string;
        if plugin.init != null && !plugin.init(plugin, args) {compiler_report("could not initialize Check"); return;}
        flags := Intercept_Flags.SKIP_ALL;
        #if #exists(Check.plugin_intercept_flags) {
            flags = Check.plugin_intercept_flags(plugin);
        } else if plugin.before_intercept != null plugin.before_intercept(plugin, *flags);
        compiler_begin_intercept(target, flags);
        while true {
            message := compiler_wait_for_message();
            if !message return;
            if message.kind == .COMPLETE || message.kind == .ERROR
                || (message.kind == .PHASE && (cast(*Message_Phase) message).phase == .TYPECHECKED_ALL_WE_CAN) break;
            if plugin.message != null plugin.message(plugin, message);
        }
        compiler_end_intercept(target);
        if plugin.finish != null plugin.finish(plugin);
    }
}
