#scope_export;

// Console colors are a presentation layer around the existing Basic output
// builtin. The payload is always formatted and written by that builtin; this
// module only adds removable terminal decoration.
#import "Basic";
#import "Runtime_Support";
#if OS == .LINUX { #import "POSIX"; }

#scope_file;
Basic :: #import "Basic";
#if OS == .MACOS {
    libSystem :: #system_library "System";
    isatty :: (fd: s32) -> s32 #foreign libSystem;
    ttyname_r :: (fd: s32, name: *u8, size: u64) -> s32 #foreign libSystem;
    getenv :: (name: *u8) -> *u8 #foreign libSystem;
    STDOUT_FILENO :: 1;
    STDERR_FILENO :: 2;
} else #if OS == .WINDOWS {
    Console :: #import,file "../Runtime_Support/windows_console.jai";
}
#scope_export;

#module_parameters()(USE_ANSI_CODES_ON_WINDOWS: bool = false);

// Request ANSI only on a console already processing VT sequences; never
// change another writer's mode. Other consoles use native attributes.
ANSI_CODES_ON_WINDOWS_SUPPORTED :: OS == .WINDOWS;
ANSI_CODES_ON_WINDOWS_EFFECTIVE :: USE_ANSI_CODES_ON_WINDOWS && ANSI_CODES_ON_WINDOWS_SUPPORTED;

// Keep the public values semantic. ANSI numbers belong to the renderer, not
// to callers choosing a color or style.
Console_Color :: enum {
    BLACK;
    RED;
    GREEN;
    YELLOW;
    BLUE;
    MAGENTA;
    CYAN;
    WHITE;
    HI_BLACK;
    HI_RED;
    HI_GREEN;
    HI_YELLOW;
    HI_BLUE;
    HI_MAGENTA;
    HI_CYAN;
    HI_WHITE;
}

Console_Style :: enum {
    NORMAL;
    BOLD;
    DIM;
    ITALIC;
    UNDERLINE;
    BLINK;
    INVERT;
    STRIKE;
}

ANSI_RESET :: "\e[0m";

console_color_code :: (color: Console_Color) -> u8 {
    if color == {
    case .BLACK;      return 30;
    case .RED;        return 31;
    case .GREEN;      return 32;
    case .YELLOW;     return 33;
    case .BLUE;       return 34;
    case .MAGENTA;    return 35;
    case .CYAN;       return 36;
    case .WHITE;      return 37;
    case .HI_BLACK;   return 90;
    case .HI_RED;     return 91;
    case .HI_GREEN;   return 92;
    case .HI_YELLOW;  return 93;
    case .HI_BLUE;    return 94;
    case .HI_MAGENTA; return 95;
    case .HI_CYAN;    return 96;
    case .HI_WHITE;   return 97;
    }
    return 37;
}

console_style_code :: (style: Console_Style) -> u8 {
    if style == {
    case .NORMAL;    return 0;
    case .BOLD;      return 1;
    case .DIM;       return 2;
    case .ITALIC;    return 3;
    case .UNDERLINE; return 4;
    case .BLINK;     return 5;
    case .INVERT;    return 7;
    case .STRIKE;    return 9;
    }
    return 0;
}

#if OS == .LINUX || OS == .MACOS {
console_environment_value :: (name: string) -> *u8 {
    key := to_c_string(name);
    if key == null return null;
    value := getenv(key);
    Basic.free(key);
    return value;
}

console_environment_non_empty :: (name: string) -> bool {
    value := console_environment_value(name);
    return value != null && value.* != 0;
}

console_environment_equals :: (name: string, expected: string) -> bool {
    value := console_environment_value(name);
    if value == null return false;
    index := 0;
    while index < expected.count {
        if value[index] != expected[index] return false;
        index += 1;
    }
    return value[index] == 0;
}
}

// ANSI is enabled only for the stream receiving the bytes. A pipe, capture,
// redirected stream, NO_COLOR, or TERM=dumb therefore gets plain output.
console_colors_enabled :: (to_standard_error := false) -> bool {
    #if OS == .LINUX || OS == .MACOS {
        #if OS == .MACOS { if #compile_time return false; }
        if to_standard_error {
            if isatty(STDERR_FILENO) == 0 return false;
        } else {
            if isatty(STDOUT_FILENO) == 0 return false;
        }
        if console_environment_non_empty("NO_COLOR") return false;
        if console_environment_equals("TERM", "dumb") return false;
        return true;
    } else #if OS == .WINDOWS {
        dest := Console.output(to_standard_error);
        return dest.handle != null;
    } else return false;
}

#scope_file;
Console_Decoration :: struct {
    enabled: bool;
    color: Console_Color;
    style: Console_Style;
}
// Each call saves its predecessor on the ordinary call stack. Context makes
// the current decoration local to the caller rather than process-global.
#add_context console_decorations: [2]Console_Decoration;

write_decoration :: (decoration: Console_Decoration, to_standard_error: bool, clear_previous: bool) {
    sequence := ANSI_RESET;
    buffer: [10]u8;
    if decoration.enabled {
        code := console_color_code(decoration.color);
        buffer[0] = 27; buffer[1] = #char "[";
        n := 2;
        if clear_previous {
            buffer[n] = #char "0"; buffer[n+1] = #char ";"; n += 2;
        }
        buffer[n] = #char "0" + code / 10;
        buffer[n+1] = #char "0" + code % 10;
        n += 2;
        if decoration.style != .NORMAL {
            buffer[n] = #char ";";
            buffer[n+1] = #char "0" + console_style_code(decoration.style);
            n += 2;
        }
        buffer[n] = #char "m";
        sequence.data = buffer.data;
        sequence.count = n + 1;
    }
    if to_standard_error write_string(sequence, to_standard_error = true);
    else write_string(sequence, to_standard_error = false);
}

#if OS == .WINDOWS {
    // Win32 foreground bits are BGR rather than ANSI RGB. Styles without
    // a legacy console equivalent leave the foreground color intact.
    legacy_attributes :: (color: Console_Color, style: Console_Style) -> u16 {
        code := console_color_code(color);
        index := cast(u16) (code % 10);
        bits: u16 = ((index & 1) << 2) | (index & 2) | ((index & 4) >> 2);
        if (code >= 90 || style == .BOLD) && style != .DIM bits |= 8;
        return bits;
    }
}

Console_Scope :: struct {
    slot: *Console_Decoration;
    previous: Console_Decoration;
    stderr: bool;
    #if OS == .WINDOWS { saved: Console.Output; }
}

enter_decoration :: (color: Console_Color, style: Console_Style, stderr: bool) -> Console_Scope {
    #if OS == .WINDOWS {
        dest := Console.output(stderr);
        if !dest.handle return .{};
        if !ANSI_CODES_ON_WINDOWS_EFFECTIVE || !dest.ansi {
            if !Console.set_foreground(dest, legacy_attributes(color, style)) return .{};
            return .{saved = dest};
        }
    } else {
        if !console_colors_enabled(stderr) return .{};
    }
    index := cast(int) stderr;
    #if OS == .LINUX {
        // stdout and stderr often share one terminal and therefore one style.
        if stderr {
            out_info, err_info: stat_t;
            if fstat(STDOUT_FILENO, *out_info) == 0 && fstat(STDERR_FILENO, *err_info) == 0
               && out_info.st_dev == err_info.st_dev && out_info.st_ino == err_info.st_ino index = 0;
        }
    } else #if OS == .MACOS {
        if stderr {
            out_name, err_name: [1024]u8;
            if !ttyname_r(1, out_name.data, 1024) && !ttyname_r(2, err_name.data, 1024)
                && to_string(out_name.data) == to_string(err_name.data) index = 0;
        }
    } else #if OS == .WINDOWS {
        // Standard console streams normally share a screen buffer.
        index = 0;
    }
    slot := *context.console_decorations[index];
    previous := slot.*;
    current := Console_Decoration.{true, color, style};
    write_decoration(current, stderr, previous.enabled);
    slot.* = current;
    return .{slot = slot, previous = previous, stderr = stderr};
}

leave_decoration :: (scope: Console_Scope) {
    #if OS == .WINDOWS { Console.restore(scope.saved); }
    if !scope.slot return;
    scope.slot.* = scope.previous;
    write_decoration(scope.previous, scope.stderr, true);
}

#scope_export;
write_console_style :: (color: Console_Color, style: Console_Style, to_standard_error := false) {
    #if OS == .WINDOWS {
        dest := Console.output(to_standard_error);
        if !dest.handle return;
        if !ANSI_CODES_ON_WINDOWS_EFFECTIVE || !dest.ansi {
            Console.set_foreground(dest, legacy_attributes(color, style));
            return;
        }
    } else #if OS == .MACOS {
        if !console_colors_enabled(to_standard_error) return;
    }
    write_decoration(.{true, color, style}, to_standard_error, false);
}

// Format and emit through one authoritative output path. The deferred reset
// runs when the expanded call leaves its scope, including an early return.
print_color :: (format: string, args: ..Any, color: Console_Color = .WHITE, style: Console_Style = .NORMAL, to_standard_error := false) #expand {
    scope := enter_decoration(color, style, to_standard_error);
    defer leave_decoration(scope);
    if to_standard_error {
        write_string(tprint(format, ..args), to_standard_error = true);
    } else {
        write_string(tprint(format, ..args), to_standard_error = false);
    }
}

// Apply a color and style to an arbitrary output-producing code block. The
// defer keeps terminal state balanced when the block returns early.
with_console_color :: (color: Console_Color, code: Code, style: Console_Style = .NORMAL, to_standard_error := false) #expand {
    scope := enter_decoration(color, style, to_standard_error);
    defer leave_decoration(scope);
    #insert code;
}
