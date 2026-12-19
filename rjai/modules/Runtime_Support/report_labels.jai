// Import privately from stock modules. TTY policy belongs on the failure
// path only; the signal handler must not consult the environment.
#scope_file;
#if OS == .WINDOWS { Console :: #import,file "windows_console.jai"; }
#if OS == .LINUX || OS == .MACOS {
    // Like exit(), leave these for the final link of a static library.
    isatty :: (fd: s32) -> s32 #foreign;
    getenv :: (name: *u8) -> *u8 #foreign;
    #load "c_string.jai";
}

report_color :: () -> bool #no_context {
    #if OS == .LINUX || OS == .MACOS {
        if #compile_time || !isatty(2) return false;
        no_color := getenv("NO_COLOR");
        if no_color && no_color.* return false;
        term := getenv("TERM");
        return !term || to_string(term) != "dumb";
    } else return false;
}

#scope_export;
report_label :: (label: string, color: string) #no_context {
    #if OS == .WINDOWS {
        dest := Console.output(true);
        if dest.handle {
            foreground: u16;
            if color == "\e[1;31m" foreground = 12;
            if color == "\e[1;32m" foreground = 10;
            if color == "\e[1;33m" foreground = 14;
            if foreground && Console.set_foreground(dest, foreground) {
                defer Console.restore(dest);
                write_string(label, true);
                return;
            }
        }
    }
    use_color := report_color();
    if use_color write_string(color, true);
    write_string(label, true);
    if use_color write_string("\e[0m", true);
}

// Starts a stderr report; the caller owns the message and newline.
runtime_report_error :: (fatal := true) #no_context {
    if fatal report_label("runtime error: ", "\e[1;31m");
    else report_label("runtime warning: ", "\e[1;33m");
}
