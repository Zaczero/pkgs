#scope_export;

#import "Compiler";
#import "Basic";

Plugin_To_Create :: struct {
    name: string;
    arguments: [..] string;
}

parse_plugin_arguments :: (arguments: [] string) -> success: bool, to_create: [..] Plugin_To_Create, remaining: [..] string {
    success := true;
    to_create: [..] Plugin_To_Create;
    remaining: [..] string;
    index := 0;
    while index < arguments.count {
        argument := arguments[index];
        if argument.count == 0 || argument[0] != #char "+" {
            array_add(*remaining, argument);
            index += 1;
            continue;
        }
        if argument.count == 1 {
            success = false;
            index += 1;
            continue;
        }
        plugin := array_add(*to_create);
        plugin.name = string.{ argument.count - 1, argument.data + 1 };
        index += 1;
        while index < arguments.count {
            plugin_argument := arguments[index];
            if plugin_argument.count > 0 && plugin_argument[0] == #char "+" break;
            array_add(*plugin.arguments, plugin_argument);
            index += 1;
        }
    }
    return success, to_create, remaining;
}

#scope_file;
shutdown_acquired_plugins :: (acquired: [] *Metaprogram_Plugin) {
    index := 0;
    while index < acquired.count {
        plugin := acquired[index];
        index += 1;
        if plugin.shutdown != null plugin.shutdown(plugin);
    }
}

#scope_export;
// Publish this call's pointers together after initialization.
// Private acquisition storage keeps callback changes to the caller's array
// independent of this call's cleanup obligations.
init_plugins :: (to_create: [] Plugin_To_Create, plugins: *[..] *Metaprogram_Plugin, workspace: Workspace) -> success: bool {
    return init_plugins_with_policy(to_create, plugins, workspace, false);
}

// A custom metaprogram can handle a failed init itself. The default build
// must identify the failing plugin before stopping.
init_plugins_with_policy :: (to_create: [] Plugin_To_Create, plugins: *[..] *Metaprogram_Plugin, workspace: Workspace, report_failure: bool) -> success: bool {
    if to_create.count == 0 return true;
    acquired: [..] *Metaprogram_Plugin;
    array_reserve(*acquired, to_create.count);
    defer array_free(acquired);
    for it: to_create {
        found, plugin := get_plugin(it.name);
        if !found || plugin == null {
            if found {
                compiler_report(
                    tprint("plugin `%` factory returned a null pointer", it.name),
                    mode = Report.ERROR_CONTINUABLE
                );
            } else if report_failure {
                compiler_report(tprint("cannot find build plugin `%`", it.name), mode = Report.ERROR_CONTINUABLE);
            }
            shutdown_acquired_plugins(acquired);
            return false;
        }
        existing_index := 0;
        while existing_index < plugins.count && plugins.*[existing_index] != plugin {
            existing_index += 1;
        }
        acquired_index := 0;
        while acquired_index < acquired.count && acquired[acquired_index] != plugin {
            acquired_index += 1;
        }
        if existing_index < plugins.count || acquired_index < acquired.count {
            compiler_report(
                tprint("plugin `%` factory returned an already-acquired pointer", it.name),
                mode = Report.ERROR_CONTINUABLE
            );
            shutdown_acquired_plugins(acquired);
            return false;
        }
        acquired.count += 1;
        acquired[acquired.count - 1] = plugin;
        plugin.workspace = workspace;
        if plugin.init != null && !plugin.init(plugin, it.arguments) {
            if report_failure {
                compiler_report(tprint("build plugin `%` returned false from `init`", it.name), mode = Report.ERROR_CONTINUABLE);
            }
            shutdown_acquired_plugins(acquired);
            return false;
        }
    }
    first_output := plugins.count;
    required_count := first_output + acquired.count;
    array_reserve(plugins, required_count);
    for plugin, index: acquired plugins.data[first_output + index] = plugin;
    plugins.count = required_count;
    return true;
}

#load "registry.jai";
