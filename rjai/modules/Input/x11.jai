// Consume the application display only. Clipboard selections use a separate connection.
#scope_file
X :: #import "X11";
N :: #import "Window_Creation/Native";
U :: #import "Unicode";
focused_window: X.Window;
pointer_window: X.Window;

key_from_keysym :: (sym: X.KeySym) -> Key_Code {
    if sym >= 97 && sym <= 122 return cast(Key_Code) cast(u32) (sym - 32);
    if sym >= 32 && sym <= 126 return cast(Key_Code) cast(u32) sym;
    if sym >= X.XK_F1 && sym <= X.XK_F24
        return cast(Key_Code) (cast(u32) Key_Code.F1 + cast(u32) (sym-X.XK_F1));
    if sym >= X.XK_KP_0 && sym <= X.XK_KP_9
        return cast(Key_Code) (cast(u32) Key_Code.NUMPAD_0 + cast(u32) (sym-X.XK_KP_0));
    if sym == {
        case X.XK_BackSpace; return .BACKSPACE;
        case X.XK_Tab; return .TAB;
        case X.XK_Return; return .ENTER;
        case X.XK_Delete; return .DELETE;
        case X.XK_Escape; return .ESCAPE;
        case X.XK_Up; return .ARROW_UP;
        case X.XK_Down; return .ARROW_DOWN;
        case X.XK_Left; return .ARROW_LEFT;
        case X.XK_Right; return .ARROW_RIGHT;
        case X.XK_Page_Up; return .PAGE_UP;
        case X.XK_Page_Down; return .PAGE_DOWN;
        case X.XK_Home; return .HOME;
        case X.XK_End; return .END;
        case X.XK_Insert; return .INSERT;
        case X.XK_Pause; return .PAUSE;
        case X.XK_Scroll_Lock; return .SCROLL_LOCK;
        case X.XK_Shift_L; return .SHIFT;
        case X.XK_Shift_R; return .SHIFT;
        case X.XK_Control_L; return .CTRL;
        case X.XK_Control_R; return .CTRL;
        case X.XK_Alt_L; return .ALT;
        case X.XK_Alt_R; return .ALT;
        case X.XK_Super_L; return .CMD;
        case X.XK_Super_R; return .CMD;
        case X.XK_Meta_L; return .CMD;
        case X.XK_Meta_R; return .CMD;
        case X.XK_Print; return .PRINT_SCREEN;
        case X.XK_KP_Enter; return .NUMPAD_ENTER;
        case X.XK_KP_Add; return .NUMPAD_ADD;
        case X.XK_KP_Subtract; return .NUMPAD_SUBTRACT;
        case X.XK_KP_Multiply; return .NUMPAD_MULTIPLY;
        case X.XK_KP_Divide; return .NUMPAD_DIVIDE;
        case X.XK_KP_Decimal; return .NUMPAD_DECIMAL;
    }
    return .UNKNOWN;
}

modifier_flags :: (state: u32) -> Event.Modifier_Flags {
    return .{shift_pressed = (state & X.ShiftMask) != 0,
             ctrl_pressed = (state & X.ControlMask) != 0,
             alt_pressed = (state & X.Mod1Mask) != 0,
             cmd_meta_pressed = (state & X.Mod4Mask) != 0, packed = state};
}

publish_text :: (key: *X.XKeyEvent) {
    ic := X.x_global_input_context;
    local: [64]u8;
    sym: X.KeySym;
    status: s32;
    bytes := local.data;
    defer if bytes != local.data free(bytes);
    count: s32;
    if ic {
        count = X.Xutf8LookupString(ic, key, bytes, 64, *sym, *status);
        if status == X.XBufferOverflow && count > 0 {
            bytes = cast(*u8) alloc(count);
            if !bytes return;
            count = X.Xutf8LookupString(ic, key, bytes, count, *sym, *status);
        }
        if status != X.XLookupChars && status != X.XLookupBoth return;
    } else {
        count = X.XLookupString(key, bytes, 64, *sym, null);
    }
    text: string = .{cast(s64) count, bytes};
    while text.count > 0 {
        if ic {
            cp, result := U.utf8_next_character(*text);
            if result != .CONVERSION_OK break;
            emit_character(key.window, cp);
        } else {
            // Core XLookupString uses Latin-1, not UTF-8.
            emit_character(key.window, cast(u32) text.data[0]);
            text.data += 1;
            text.count -= 1;
        }
    }
}

emit_character :: (window: X.Window, cp: u32) {
    if cp < 32 || cp == 127 return;
    event: Event = .{type = .TEXT_INPUT, window = window, utf32 = cp, text_input_count = 1};
    array_add(*events_this_frame, event);
}

reset_window_input :: (window: X.Window) {
    if focused_window == window {
        focused_window = 0;
        input_application_has_focus = false;
        for index: 1..cast(s64) Key_Code.GAMEPAD_0_BEGIN-1 {
            if input_button_states[index] & .DOWN
                publish_button(window, cast(Key_Code) cast(u32) index, false);
        }
    }
    if pointer_window == window { pointer_window = 0; mouse_position_valid = false; }
}

// RFC 8089 local file URIs only. Decode in the Xlib property buffer;
// POSIX path bytes (including '+' and non-UTF-8 octets) are not form data.
uri_matches :: (text: string, offset: int, lower: string) -> bool {
    if text.count - offset < lower.count return false;
    for c, i: lower {
        b := text[offset + i];
        if b >= 65 && b <= 90 b += 32;
        if b != c return false;
    }
    return true;
}

uri_hex :: (c: u8) -> int {
    if c >= 48 && c <= 57 return cast(int) c - 48;
    if c >= 65 && c <= 70 return cast(int) c - 55;
    if c >= 97 && c <= 102 return cast(int) c - 87;
    return -1;
}

local_file_uri :: (line: string) -> string {
    if !uri_matches(line, 0, "file:/") return "";
    start := 5;
    if uri_matches(line, start, "//") {
        start += 2;
        if uri_matches(line, start, "localhost/") start += 9;
        if start >= line.count || line[start] != 47 return "";
    }
    src := start;
    dst := start;
    while src < line.count {
        c := line[src];
        src += 1;
        if c == 37 {
            if src + 2 > line.count return "";
            hi := uri_hex(line[src]);
            lo := uri_hex(line[src + 1]);
            if hi < 0 || lo < 0 return "";
            c = cast(u8) (16 * hi + lo);
            if c == 0 || c == 47 return ""; // NUL or escaped segment separator
            src += 2;
        } else {
            // RFC 3986 pchar or slash.
            allowed := (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57);
            if !allowed {
                for symbol: "-._~!$&'()*+,;=:@/" if symbol == c allowed = true;
                if !allowed return "";
            }
        }
        line.data[dst] = c;
        dst += 1;
    }
    return .{count = dst - start, data = line.data + start};
}

publish_uri_list :: (window: X.Window, text: string) -> bool {
    paths: [..]string;
    defer array_free(paths);
    start := 0;
    while start < text.count {
        end := start;
        while end < text.count && text[end] != 10 {
            if !text[end] return false;
            end += 1;
        }
        line: string = .{count = end - start, data = text.data + start};
        if end < text.count && line.count && line[line.count - 1] == 13 line.count -= 1;
        start = end + 1;
        if !line.count || line[0] == 35 continue;
        path := local_file_uri(line);
        if !path.count return false;
        array_add(*paths, path);
    }
    return paths.count > 0 && publish_file_drop(window, paths);
}

#scope_module
drain_x11_events :: () {
    d := X.x_global_display;
    if !d return;
    if focused_window != 0 && !N.find_window_attachment(focused_window) reset_window_input(focused_window);
    if pointer_window != 0 && !N.find_window_attachment(pointer_window) reset_window_input(pointer_window);
    while X.XPending(d) > 0 {
        raw: X.XEvent;
        X.XNextEvent(d, *raw);
        if X.XFilterEvent(*raw, 0) != 0 continue;
        if raw.type == X.MappingNotify { X.XRefreshKeyboardMapping(*raw.xmapping); continue; }
        window := raw.xany.window;
        if raw.type == X.DestroyNotify window = raw.xdestroywindow.window;
        attachment := N.find_window_attachment(window);
        if !attachment || raw.xany.serial < attachment.creation_serial continue;
        event: Event;
        event.window = window;
        if raw.type == {
            case X.DestroyNotify;
                if raw.xdestroywindow.send_event == 0 {
                    reset_window_input(window);
                    N.retire_window_native(*raw);
                }
                continue;
            case X.FocusIn;
                N.set_input_context_focus(window);
                focused_window = window;
                input_application_has_focus = true;
                event.type = .FOCUS;
                event.focused = true;
            case X.FocusOut;
                N.unset_input_context_focus(window);
                reset_window_input(window);
                event.type = .FOCUS;
            case X.KeyRelease; #through;
            case X.KeyPress;
                pressed := raw.type == X.KeyPress;
                if !pressed && X.XPending(d) > 0 {
                    next: X.XEvent;
                    X.XPeekEvent(d, *next);
                    if next.type == X.KeyPress && next.xkey.window == window &&
                       next.xkey.keycode == raw.xkey.keycode && next.xkey.time == raw.xkey.time continue;
                }
                key := key_from_keysym(X.XLookupKeysym(*raw.xkey, 0));
                publish_button(window, key, pressed, modifier_flags(raw.xkey.state));
                if pressed publish_text(*raw.xkey);
                continue;
            case X.ButtonPress; #through;
            case X.ButtonRelease;
                pressed := raw.type == X.ButtonPress;
                b := raw.xbutton.button;
                if b >= 4 && b <= 7 {
                    if !pressed continue;
                    delta: s32 = ifx b == 4 || b == 7 then 1 else -1;
                    event.wheel_delta = delta;
                    event.typical_wheel_delta = 1;
                    if b <= 5 {
                        event.type = .MOUSE_V_WHEEL;
                        mouse_wheel_delta.vertical += delta;
                        mouse_delta_z += delta;
                    } else { event.type = .MOUSE_H_WHEEL; mouse_wheel_delta.horizontal += delta; }
                } else {
                    button: Key_Code;
                    if b == {
                        case 1; button = .MOUSE_BUTTON_LEFT;
                        case 2; button = .MOUSE_BUTTON_MIDDLE;
                        case 3; button = .MOUSE_BUTTON_RIGHT;
                        case 8; button = .MOUSE_BUTTON_X1;
                        case 9; button = .MOUSE_BUTTON_X2;
                    }
                    publish_button(window, button, pressed, modifier_flags(raw.xbutton.state));
                    continue;
                }
            case X.MotionNotify;
                event.type = .POINTER_MOTION;
                event.x = raw.xmotion.x; event.y = raw.xmotion.y;
                if mouse_position_valid && pointer_window == window {
                    mouse_delta_x += cast(int) event.x - mouse_x;
                    mouse_delta_y += cast(int) event.y - mouse_y;
                }
                mouse_position_valid = true; pointer_window = window;
                mouse_x = event.x; mouse_y = event.y;
            case X.ConfigureNotify;
                c := raw.xconfigure;
                array_add(*window_resizes_this_frame, Window_Resize_Record.{window, c.width, c.height});
                array_add(*window_moves_this_frame, Window_Move_Record.{window, c.x, c.y});
                event.type = .WINDOW;
            case X.SelectionNotify;
                text := X.xdnd_selection(*attachment.file_drop, *raw.xselection);
                if text.count {
                    ok := publish_uri_list(window, text);
                    X.XFree(text.data);
                    X.xdnd_finish(*attachment.file_drop, ok);
                }
                continue;
            case X.ClientMessage;
                X.xdnd_client_message(*attachment.file_drop, *raw.xclient);
                if raw.xclient.message_type != X.x_global_wm_protocols || raw.xclient.format != 32 ||
                    raw.xclient.data.l[0] != cast(s64) X.x_global_wm_delete_window continue;
                event.type = .QUIT;
            case; continue;
        }
        array_add(*events_this_frame, event);
    }
}
