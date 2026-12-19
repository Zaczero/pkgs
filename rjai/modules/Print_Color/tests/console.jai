// Run once captured, once on a terminal, then redirect each stream alone.
// A real terminal changes only its own marker and decoration.
Color :: #import "Print_Color"()(USE_ANSI_CODES_ON_WINDOWS = true);
Debug :: #import "Debug";
Runtime :: #import "Runtime_Support";

inner :: () {
    write_string("A");
    Color.print_color("%", "é", color = .BLUE);
    Color.print_color("%", "中", color = .GREEN, to_standard_error = true);
    write_string("B");
}

main :: () -> s32 {
    Debug.init();
    write_string(ifx Color.console_colors_enabled() then "tty:" else "plain:");
    write_string(ifx Color.console_colors_enabled(true) then "tty:" else "plain:", true);
    Color.with_console_color(.RED, inner(), .BOLD);
    write_string("\n");
    write_string("\n", true);

    // Exercise assertion rendering and trace without trapping or depending on
    // the installation directory, optimization, or the caller's trace policy.
    loc := Source_Code_Location.{"src/雪.jai", 42, 3};
    info := Stack_Trace_Procedure_Info.{name = "example", location = loc};
    node := Stack_Trace_Node.{info = *info};
    Runtime.runtime_support_assertion_detail(loc, "🙂", "x > 0", *node);
    if Debug.is_debugger_present() return 23;
    return 0;
}
