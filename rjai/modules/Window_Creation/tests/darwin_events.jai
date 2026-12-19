// Run on a macOS GUI session. No GPU or accessibility permission required:
// inject into NSApplication's own queue, not the global WindowServer.
#import "Basic";
#import "Objective_C";
A :: #import "Objective_C/AppKit";
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
I :: #import "Input";
U :: #import "Unicode";
Point :: struct { x, y: float64; }
Key :: #type (obj: id, cmd: Selector, kind: u64, location: Point, flags: u64,
              time: float64, number: s64, graphics: id, chars: id, plain: id,
              repeated: BOOL, code: u16) -> *A.NSEvent #c_call;
Mouse :: #type (obj: id, cmd: Selector, kind: u64, location: Point, flags: u64,
                time: float64, number: s64, graphics: id, serial: s64,
                clicks: s64, pressure: float32) -> id #c_call;
Post :: #type (obj: id, cmd: Selector, event: id, at_start: BOOL) #c_call;
Number :: #type (obj: id, cmd: Selector) -> s64 #c_call;
Perform :: #type (obj: id, cmd: Selector, sender: id) #c_call;

main :: () {
    pool := N.cocoa_pool();
    defer N.cocoa_action(pool, "drain");
    window := W.create_window(340, 220, "Jai 🌏", 100, 150);
    assert(window != null);
    titled := W.set_window_title(window, "é🌏");
    resized := W.set_window_size(window, 360, 240);
    assert(titled && resized);
    hand := N.set_window_cursor(window, .HAND);
    diagonal := N.set_window_cursor(window, .NW_SE);
    assert(hand && diagonal);
    I.update_window_events();
    _, _, width, height, valid := W.get_dimensions(window, false);
    assert(valid && width == 360 && height == 240);
    observed := false;
    for I.get_window_resizes() if it.window == window && it.width == 360 observed = true;
    assert(observed);

    number := (cast(Number) objc_msgSend)(window, selector("windowNumber"));
    producer := objc_new(A.NSAutoreleasePool);
    assert(producer != null);
    text := A.NSString.getTempString("é🌏");
    assert(text != null);
    cls := objc_getClass("NSEvent");
    post := cast(Post) objc_msgSend;
    key := cast(Key) objc_msgSend;
    mouse := cast(Mouse) objc_msgSend;
    send := selector("postEvent:atStart:");
    point := Point.{56, 70};
    expected: string;
    defer free(expected);
    for kind: 10..11 {
        raw := key(cls, selector("keyEventWithType:location:modifierFlags:timestamp:windowNumber:context:characters:charactersIgnoringModifiers:isARepeat:keyCode:"),
                   cast(u64) kind, point, 0, 1, number, null, text, text, NO, 0);
        assert(raw != null);
        post(N.cocoa_application, send, raw, NO);
        if kind == 10 {
            // A non-consuming idle check must leave the key for Input.
            peek := A.NSApplication.nextEventMatchingMask(A.NSApp, 1 << 10, null, A.NSDefaultRunLoopMode, NO);
            assert(peek != null && A.NSEvent.type(peek) == 10 && A.NSEvent.keyCode(peek) == 0);
            // AppKit can reconstruct key characters using the active layout.
            // Compare Input to the queued text, not the pre-post NSString.
            chars := A.NSEvent.characters(peek);
            expected = copy_string(to_string(A.NSString.UTF8String(chars)));
            assert(expected.count > 0);
        }
    }
    motion := mouse(cls, selector("mouseEventWithType:location:modifierFlags:timestamp:windowNumber:context:eventNumber:clickCount:pressure:"),
                    5, point, 0, 1, number, null, 0, 0, 0);
    assert(motion != null);
    post(N.cocoa_application, send, motion, NO);
    A.NSAutoreleasePool.drain(producer);
    I.update_window_events();
    remaining := expected;
    moved := false;
    for I.events_this_frame {
        if it.window != window continue;
        if it.type == .TEXT_INPUT {
            scalar, result := U.utf8_next_character(*remaining);
            assert(result == .CONVERSION_OK && it.utf32 == scalar);
        }
        if it.type == .POINTER_MOTION && it.x == 56 && it.y == 170 moved = true;
    }
    assert(moved && remaining.count == 0);
    state := I.input_button_states[65];
    assert((state & .START) != 0 && (state & .END) != 0 && (state & .DOWN) == 0);
    I.update_window_events();
    for I.events_this_frame assert(it.window != window || it.type != .TEXT_INPUT);
    (cast(Perform) objc_msgSend)(window, selector("performClose:"), null);
    I.update_window_events();
    quit := false;
    for I.events_this_frame if it.type == .QUIT && it.window == window quit = true;
    assert(quit && N.find_window_attachment(window) != null);
    closed := W.destroy_window(window);
    assert(closed && N.find_window_attachment(window) == null);
    print("AppKit events passed\n");
}
