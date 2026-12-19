#import "Basic";
#import "Window_Type";
#if OS == .LINUX {
#scope_file
X11 :: #import "X11";
Native :: #import "Window_Creation/Native";
Window :: #import "Window_Creation";
}
// Managed windows publish focus through the native event pump. Headless
// callers may still inject and inspect events without opening a display.
#scope_export;

Event_Type :: enum u32 {
    UNINITIALIZED :: 0;
    KEYBOARD :: 1;
    TEXT_INPUT :: 2;
    WINDOW :: 3;
    MOUSE_V_WHEEL :: 4;
    MOUSE_H_WHEEL :: 5;
    QUIT :: 6;
    DRAG_AND_DROP_FILES :: 7;
    POINTER_MOTION;
    FOCUS;
}

Key_Current_State :: enum_flags u32 {
    NONE :: 0;
    DOWN :: 1;
    START :: 4;
    END :: 8;
}
GAMEPAD_BUTTON_COUNT :: 32;

Key_Code :: enum u32 {
    UNKNOWN :: 0;
    BACKSPACE :: 8;
    TAB :: 9;
    LINEFEED :: 10;
    ENTER :: 13;
    ESCAPE :: 27;
    SPACEBAR :: 32;
    DELETE :: 127;
    ARROW_UP :: 128;
    ARROW_DOWN :: 129;
    ARROW_LEFT :: 130;
    ARROW_RIGHT :: 131;
    PAGE_UP :: 132;
    PAGE_DOWN :: 133;
    HOME :: 134;
    END :: 135;
    INSERT :: 136;
    PAUSE :: 137;
    SCROLL_LOCK :: 138;
    ALT;
    CTRL;
    SHIFT;
    CMD;
    META :: CMD;
    F1; F2; F3; F4; F5; F6; F7; F8; F9; F10; F11; F12;
    F13; F14; F15; F16; F17; F18; F19; F20; F21; F22; F23; F24;
    PRINT_SCREEN;
    NUMPAD_0; NUMPAD_1; NUMPAD_2; NUMPAD_3; NUMPAD_4; NUMPAD_5;
    NUMPAD_6; NUMPAD_7; NUMPAD_8; NUMPAD_9; NUMPAD_MULTIPLY; NUMPAD_DIVIDE;
    NUMPAD_ADD; NUMPAD_SUBTRACT; NUMPAD_DECIMAL; NUMPAD_ENTER;
    MOUSE_BUTTON_LEFT; MOUSE_BUTTON_MIDDLE; MOUSE_BUTTON_RIGHT;
    MOUSE_BUTTON_X1; MOUSE_BUTTON_X2;
    GAMEPAD_0_BEGIN;
    GAMEPAD_0_END :: GAMEPAD_0_BEGIN + xx GAMEPAD_BUTTON_COUNT;
    GAMEPAD_1_BEGIN;
    GAMEPAD_1_END :: GAMEPAD_1_BEGIN + xx GAMEPAD_BUTTON_COUNT;
    GAMEPAD_2_BEGIN;
    GAMEPAD_2_END :: GAMEPAD_2_BEGIN + xx GAMEPAD_BUTTON_COUNT;
    GAMEPAD_3_BEGIN;
    GAMEPAD_3_END :: GAMEPAD_3_BEGIN + xx GAMEPAD_BUTTON_COUNT;
}

Event :: struct {
    type: Event_Type = Event_Type.UNINITIALIZED;
    key_pressed: u32;
    key_code: Key_Code = Key_Code.UNKNOWN;
    Modifier_Flags :: struct {
        shift_pressed := false;
        ctrl_pressed := false;
        alt_pressed := false;
        cmd_meta_pressed := false;
        packed: u32;
    }
    modifier_flags: Modifier_Flags;
    utf32: u32;
    repeat := false;
    text_input_count: u16;
    typical_wheel_delta: s32;
    wheel_delta: s32;
    // Native drops: read-only borrow through this snapshot. Do not grow,
    // free or mutate the list or bytes. Injected payloads remain caller-owned.
    files: [..] string;
    window: Window_Type;
    x, y: s32;
    focused: bool;
}

Wheel_Delta :: struct { vertical: s32; horizontal: s32; }
Window_Resize_Record :: struct { window: Window_Type; width: s32; height: s32; }
Window_Move_Record :: struct { window: Window_Type; x: s32; y: s32; }

// Tutorial corpora use these spellings; they alias the richer Event surface above.
Input_Event_Type :: Event_Type;
Window_Event :: Event;
Window_Resize :: Window_Resize_Record;

NUM_BUTTON_STATES :: #run enum_highest_value(Key_Code) + 1;
events_this_frame: [..] Event;
input_button_states: [NUM_BUTTON_STATES] Key_Current_State;
input_application_has_focus := false;
mouse_delta_x: int;
mouse_delta_y: int;
mouse_delta_z: int;
mouse_wheel_delta: Wheel_Delta;
pending_resizes: [..] Window_Resize_Record;
window_resizes_this_frame: [..] Window_Resize_Record;
window_moves_this_frame: [..] Window_Move_Record;
window_is_being_moved := false;
window_move_callback: (delta_time: float64);
mouse_x: int = 0;
mouse_y: int = 0;
mouse_position_valid := false;

// Start a snapshot: keep held buttons, discard edges, then drain pending input.
update_window_events :: () {
    begin_frame();
    #if OS == .MACOS drain_darwin_events();
    #if OS == .LINUX drain_x11_events();
    #if OS == .WINDOWS drain_windows_events();
}

#load "file_drop.jai";

// After the last snapshot, discard its events and release retained buffers.
// Clear stored allocator handles too: their owners may now be torn down.
release_input_frame_storage :: () {
    release_file_drops();
    array_reset(*events_this_frame);
    array_reset(*window_resizes_this_frame);
    array_reset(*window_moves_this_frame);
    events_this_frame.allocator = .{};
    window_resizes_this_frame.allocator = .{};
    window_moves_this_frame.allocator = .{};
}

#scope_module
begin_frame :: () {
    for * input_button_states it.* &= Key_Current_State.DOWN;
    release_file_drops();
    array_reset_keeping_memory(*events_this_frame);
    array_reset_keeping_memory(*window_resizes_this_frame);
    array_reset_keeping_memory(*window_moves_this_frame);
    mouse_delta_x = 0;
    mouse_delta_y = 0;
    mouse_delta_z = 0;
    mouse_wheel_delta = .{};
}

#scope_export
// Native sources (including evdev) and injected input publish through the same
// transition so the event stream and the frame-state snapshot agree.
publish_button :: (window: Window_Type, key: Key_Code, pressed: bool,
                   modifiers: Event.Modifier_Flags = .{}) {
    index := cast(u32) key;
    if key == .UNKNOWN || index >= input_button_states.count return;
    state := input_button_states[index];
    held := (state & .DOWN) != 0;
    if pressed {
        state |= .DOWN;
        if !held state |= .START;
    } else {
        state &= ~Key_Current_State.DOWN;
        if held state |= .END;
    }
    input_button_states[index] = state;
    event: Event;
    event.type = .KEYBOARD;
    event.window = window;
    event.key_code = key;
    event.key_pressed = ifx pressed then 1 else 0;
    event.repeat = pressed && held;
    event.modifier_flags = modifiers;
    array_add(*events_this_frame, event);
}

#if OS == .MACOS { #load "darwin.jai"; }
#if OS == .LINUX { #load "x11.jai"; }
#if OS == .WINDOWS { #load "windows.jai"; }

// For applications dispatching their own raw X events: start a snapshot
// without consuming their queue, except for completed window destruction.
input_per_frame_event_and_flag_update :: () {
    begin_frame();
    #if OS == .MACOS refresh_darwin_focus();
    #if OS == .WINDOWS refresh_windows_focus();
    #if OS == .LINUX {
        Native.retire_destroyed_windows_native();
        d := X11.x_global_display;
        input_application_has_focus = false;
        if !d || !X11.x_global_windows.count return;
        focus: X11.Window;
        revert: s32;
        X11.XGetInputFocus(d, *focus, *revert);
        input_application_has_focus = Native.find_window_attachment(focus) != null;
    }
}

get_window_resizes :: () -> [] Window_Resize_Record {
    return window_resizes_this_frame;
}

get_window_moves :: () -> [] Window_Move_Record {
    return window_moves_this_frame;
}

// No-window query: last stored pointer (default invalid / 0,0).
get_mouse_pointer_position :: () -> x: int, y: int, success: bool {
    return mouse_x, mouse_y, mouse_position_valid;
}

get_mouse_pointer_position :: (window: Window_Type, right_handed := false) -> x: int, y: int, success: bool {
    #if OS == .MACOS return darwin_mouse_position(window, right_handed);
    #if OS == .WINDOWS return windows_pointer_position(window, right_handed);
    #if OS == .LINUX {
        if !Native.find_window_attachment(window) return 0, 0, false;
        return Window.get_mouse_pointer_position(window, right_handed);
    }
    // Headless: no per-window cursor. Report the same stored position; success
    // tracks whether any code has set a valid pointer.
    return mouse_x, mouse_y, mouse_position_valid;
}
