#import "Compiler";
Icon :: #import "Icon";

#run {
    target := compiler_create_workspace("icon target");
    other := compiler_create_workspace("plain target");
    icon: Icon.My_Plugin;
    icon.workspace = target;
    icon.icon_filename = "brand 試.ico";
    for w: Workspace.[other, target] {
        options := get_build_options(w);
        options.output_path = ifx w == target then "nested/app" else "nested/plain";
        options.output_executable_name = "sample";
        set_build_options(options, w);
        compiler_begin_intercept(w);
        add_build_file("app.jai", w);
    }
    remaining := 2;
    while remaining > 0 {
        m := compiler_wait_for_message();
        if !m compiler_report("missing completion");
        Icon.message(*icon, m);
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete) m).error_code != .NONE compiler_report("child failed");
        compiler_end_intercept(m.workspace);
        compiler_destroy_workspace(m.workspace);
        remaining -= 1;
    }
}
