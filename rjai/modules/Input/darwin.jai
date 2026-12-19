// Cocoa event pump for Window_Creation. AppKit owns window tracking and
// non-client events. Only managed content input enters the frame buffers.
#scope_file
N :: #import "Window_Creation/Native";
#import "Objective_C";
A :: #import "Objective_C/AppKit";
focused_window, pointer_window: Window_Type;

get_window :: (receiver: id, command: Selector) -> Window_Type #foreign objc "objc_msgSend";
character_at :: (text: *A.NSString, command: Selector, index: u64) -> u16 #foreign objc "objc_msgSend";
send_event :: (app: *A.NSApplication, command: Selector, event: *A.NSEvent) #foreign objc "objc_msgSend";
Point :: struct { x, y: float64; }
Get_Point :: #type (obj: id, cmd: Selector) -> Point #c_call;

// Carbon virtual key codes identify physical positions; layout and dead key
// processing apply to the separate Unicode stream, not to button releases.
physical_key :: (code: u16) -> Key_Code {
    if code == {
        case 0; return cast(Key_Code) 65;
        case 1; return cast(Key_Code) 83;
        case 2; return cast(Key_Code) 68;
        case 3; return cast(Key_Code) 70;
        case 4; return cast(Key_Code) 72;
        case 5; return cast(Key_Code) 71;
        case 6; return cast(Key_Code) 90;
        case 7; return cast(Key_Code) 88;
        case 8; return cast(Key_Code) 67;
        case 9; return cast(Key_Code) 86;
        case 11; return cast(Key_Code) 66;
        case 12; return cast(Key_Code) 81;
        case 13; return cast(Key_Code) 87;
        case 14; return cast(Key_Code) 69;
        case 15; return cast(Key_Code) 82;
        case 16; return cast(Key_Code) 89;
        case 17; return cast(Key_Code) 84;
        case 18; return cast(Key_Code) 49;
        case 19; return cast(Key_Code) 50;
        case 20; return cast(Key_Code) 51;
        case 21; return cast(Key_Code) 52;
        case 22; return cast(Key_Code) 54;
        case 23; return cast(Key_Code) 53;
        case 24; return cast(Key_Code) 61;
        case 25; return cast(Key_Code) 57;
        case 26; return cast(Key_Code) 55;
        case 27; return cast(Key_Code) 45;
        case 28; return cast(Key_Code) 56;
        case 29; return cast(Key_Code) 48;
        case 30; return cast(Key_Code) 93;
        case 31; return cast(Key_Code) 79;
        case 32; return cast(Key_Code) 85;
        case 33; return cast(Key_Code) 91;
        case 34; return cast(Key_Code) 73;
        case 35; return cast(Key_Code) 80;
        case 36; return .ENTER;
        case 37; return cast(Key_Code) 76;
        case 38; return cast(Key_Code) 74;
        case 39; return cast(Key_Code) 39;
        case 40; return cast(Key_Code) 75;
        case 41; return cast(Key_Code) 59;
        case 42; return cast(Key_Code) 92;
        case 43; return cast(Key_Code) 44;
        case 44; return cast(Key_Code) 47;
        case 45; return cast(Key_Code) 78;
        case 46; return cast(Key_Code) 77;
        case 47; return cast(Key_Code) 46;
        case 48; return .TAB;
        case 49; return .SPACEBAR;
        case 50; return cast(Key_Code) 96;
        case 51; return .BACKSPACE;
        case 53; return .ESCAPE;
        case 54; return .CMD;
        case 55; return .CMD;
        case 56; return .SHIFT;
        case 58; return .ALT;
        case 59; return .CTRL;
        case 60; return .SHIFT;
        case 61; return .ALT;
        case 62; return .CTRL;
        case 64; return .F17;
        case 65; return .NUMPAD_DECIMAL;
        case 67; return .NUMPAD_MULTIPLY;
        case 69; return .NUMPAD_ADD;
        case 75; return .NUMPAD_DIVIDE;
        case 76; return .NUMPAD_ENTER;
        case 78; return .NUMPAD_SUBTRACT;
        case 79; return .F18;
        case 80; return .F19;
        case 81; return cast(Key_Code) 61;
        case 82; return .NUMPAD_0;
        case 83; return .NUMPAD_1;
        case 84; return .NUMPAD_2;
        case 85; return .NUMPAD_3;
        case 86; return .NUMPAD_4;
        case 87; return .NUMPAD_5;
        case 88; return .NUMPAD_6;
        case 89; return .NUMPAD_7;
        case 90; return .F20;
        case 91; return .NUMPAD_8;
        case 92; return .NUMPAD_9;
        case 96; return .F5;
        case 97; return .F6;
        case 98; return .F7;
        case 99; return .F3;
        case 100; return .F8;
        case 101; return .F9;
        case 103; return .F11;
        case 105; return .F13;
        case 106; return .F16;
        case 107; return .F14;
        case 109; return .F10;
        case 111; return .F12;
        case 113; return .F15;
        case 114; return .INSERT;
        case 115; return .HOME;
        case 116; return .PAGE_UP;
        case 117; return .DELETE;
        case 118; return .F4;
        case 119; return .END;
        case 120; return .F2;
        case 121; return .PAGE_DOWN;
        case 122; return .F1;
        case 123; return .ARROW_LEFT;
        case 124; return .ARROW_RIGHT;
        case 125; return .ARROW_DOWN;
        case 126; return .ARROW_UP;
    }
    return .UNKNOWN;
}

modifiers :: (event: *A.NSEvent) -> Event.Modifier_Flags {
    flags := A.NSEvent.modifierFlags(event);
    return .{shift_pressed = (flags & 0x20000) != 0,
             ctrl_pressed = (flags & 0x40000) != 0,
             alt_pressed = (flags & 0x80000) != 0,
             cmd_meta_pressed = (flags & 0x100000) != 0, packed = cast(u32) (flags & 0xffffffff)};
}

#scope_module
// NSString indexes UTF-16 code units. Do not truncate at a NUL or mistake
// a surrogate pair for two characters. AppKit function keys are not text.
publish_characters :: (window: Window_Type, text: *A.NSString) {
    if !text return;
    length := A.NSString.length(text);
    index: u64;
    at := selector("characterAtIndex:");
    while index < length {
        cp := cast(u32) character_at(text, at, index);
        index += 1;
        if cp >= 0xd800 && cp <= 0xdfff {
            if cp > 0xdbff || index == length continue;
            low := cast(u32) character_at(text, at, index);
            if low < 0xdc00 || low > 0xdfff continue;
            cp = 0x10000 + ((cp - 0xd800) << 10) + (low - 0xdc00);
            index += 1;
        }
        if cp < 32 || cp == 127 || (cp >= 0xf700 && cp <= 0xf8ff) continue;
        array_add(*events_this_frame, Event.{type = .TEXT_INPUT, window = window,
                                            utf32 = cp, text_input_count = 1});
    }
}

#scope_file
publish_wheel :: (window: Window_Type, amount: *float64, horizontal: bool) {
    steps := cast(s32) amount.*;
    if !steps return;
    amount.* -= cast(float64) steps;
    if horizontal mouse_wheel_delta.horizontal += steps;
    else { mouse_wheel_delta.vertical += steps; mouse_delta_z += steps; }
    kind := ifx horizontal then Event_Type.MOUSE_H_WHEEL else Event_Type.MOUSE_V_WHEEL;
    array_add(*events_this_frame, Event.{type = kind, window = window,
                                        wheel_delta = steps, typical_wheel_delta = 1});
}

consume_event :: (event: *A.NSEvent) -> bool {
    window := get_window(event, selector("window"));
    attachment := N.find_window_attachment(window);
    if !attachment return false;
    kind := A.NSEvent.type(event);
    if kind >= 10 && kind <= 12 {
        flags := modifiers(event);
        code := A.NSEvent.keyCode(event);
        key := physical_key(code);
        if kind == 12 {
            pressed: bool;
            if key == {
                case .SHIFT; pressed = flags.shift_pressed;
                case .CTRL; pressed = flags.ctrl_pressed;
                case .ALT; pressed = flags.alt_pressed;
                case .CMD; pressed = flags.cmd_meta_pressed;
                case; return false;
            }
            if pressed != ((input_button_states[cast(u32) key] & .DOWN) != 0)
                publish_button(window, key, pressed, flags);
            return false;
        }
        publish_button(window, key, kind == 10, flags);
        if kind == 10 && !flags.cmd_meta_pressed && !flags.ctrl_pressed
            publish_characters(window, A.NSEvent.characters(event));
        // Do not forward printable keys to NSView's default beep handler.
        return !flags.cmd_meta_pressed;
    }
    if kind == 22 {
        attachment.wheel_x -= A.NSEvent.scrollingDeltaX(event);
        attachment.wheel_y += A.NSEvent.scrollingDeltaY(event);
        publish_wheel(window, *attachment.wheel_x, true);
        publish_wheel(window, *attachment.wheel_y, false);
        return false;
    }
    if (kind >= 1 && kind <= 7) || (kind >= 25 && kind <= 27) {
        pt := (cast(Get_Point) objc_msgSend)(event, selector("locationInWindow"));
        _, _, width, height, valid := N.dimensions_native(window, false);
        if !valid return false;
        down := kind == 1 || kind == 3 || kind == 25;
        if down && (pt.y >= cast(float64) height || pt.y < 0 || pt.x < 0 || pt.x >= cast(float64) width)
            return false;
        if kind == 5 || kind == 6 || kind == 7 || kind == 27 {
            x := cast(s32) pt.x;
            y := cast(s32) (cast(float64) height - pt.y);
            if mouse_position_valid && pointer_window == window {
                mouse_delta_x += cast(int) x - mouse_x;
                mouse_delta_y += cast(int) y - mouse_y;
            }
            pointer_window = window;
            mouse_position_valid = true;
            mouse_x = x;
            mouse_y = y;
            array_add(*events_this_frame, Event.{type = .POINTER_MOTION, window = window, x = x, y = y});
        } else {
            button := A.NSEvent.buttonNumber(event);
            key: Key_Code;
            if button == {
                case 0; key = .MOUSE_BUTTON_LEFT;
                case 1; key = .MOUSE_BUTTON_RIGHT;
                case 2; key = .MOUSE_BUTTON_MIDDLE;
                case 3; key = .MOUSE_BUTTON_X1;
                case 4; key = .MOUSE_BUTTON_X2;
            }
            publish_button(window, key, down, modifiers(event));
        }
    }
    return false;
}

publish_window_changes :: () {
    for * a: N.window_attachments {
        if a.close_requested {
            a.close_requested = false;
            array_add(*events_this_frame, Event.{type = .QUIT, window = a.window});
        }
        x, y, w, h, valid := N.dimensions_native(a.window, false);
        if !valid continue;
        if w == a.width && h == a.height && x == a.x && y == a.y continue;
        if w != a.width || h != a.height
            array_add(*window_resizes_this_frame, Window_Resize_Record.{a.window, w, h});
        if x != a.x || y != a.y
            array_add(*window_moves_this_frame, Window_Move_Record.{a.window, x, y});
        a.x = x; a.y = y; a.width = w; a.height = h;
        if a.gl_context N.cocoa_action(a.gl_context, "update");
        array_add(*events_this_frame, Event.{type = .WINDOW, window = a.window});
    }
}

#scope_module
refresh_darwin_focus :: () {
    N.retire_destroyed_windows_native();
    window := get_window(N.cocoa_application, selector("keyWindow"));
    if !N.find_window_attachment(window) window = null;
    if pointer_window && !N.find_window_attachment(pointer_window) {
        pointer_window = null;
        mouse_position_valid = false;
    }
    input_application_has_focus = window != null;
    if window == focused_window return;
    if focused_window {
        for index: 1..cast(s64) Key_Code.GAMEPAD_0_BEGIN-1 {
            if input_button_states[index] & .DOWN
                publish_button(focused_window, cast(Key_Code) cast(u32) index, false);
        }
        array_add(*events_this_frame, Event.{type = .FOCUS, window = focused_window});
    }
    focused_window = window;
    if window array_add(*events_this_frame, Event.{type = .FOCUS, window = window, focused = true});
}

darwin_mouse_position :: (window: Window_Type, right_handed: bool) -> x: int, y: int, success: bool {
    return N.mouse_native(window, right_handed);
}

drain_darwin_events :: () {
    app := N.cocoa_application;
    if !app return;
    // Finish copying text and dispatching each borrowed event before draining.
    pool := objc_new(A.NSAutoreleasePool);
    if !pool return;
    defer A.NSAutoreleasePool.drain(pool);
    drain_file_drops();
    refresh_darwin_focus();
    while true {
        event := A.NSApplication.nextEventMatchingMask(app, A.NSEventMaskAny, null, A.NSDefaultRunLoopMode, YES);
        if !event break;
        if !consume_event(event) send_event(app, selector("sendEvent:"), event);
        drain_file_drops();
        refresh_darwin_focus();
    }
    N.cocoa_action(app, "updateWindows");
    drain_file_drops();
    refresh_darwin_focus();
    publish_window_changes();
}

#scope_file
drain_file_drops :: () {
    while true {
        batch := N.take_file_drop();
        if !batch break;
        defer N.release_file_drop(batch);
        if N.find_window_attachment(batch.window) {
            if !publish_file_drop(batch.window, batch.paths) log_error("Could not publish dropped files.");
        }
    }
}
