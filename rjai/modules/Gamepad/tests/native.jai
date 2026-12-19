// Run on a Windows or macOS guest without an attached controller.
#load "../module.jai";

main :: () {
    gamepad.generate_events = true;
    init_gamepad();
    update_gamepad();
    assert(!gamepad.connected);
    assert(events_this_frame.count == 0);
    #if OS == .WINDOWS {
        assert(gamepad_xinput_error == 0);
        pad: W.XINPUT_GAMEPAD;
        pad.wButtons = W.XINPUT_GAMEPAD_A | W.XINPUT_GAMEPAD_DPAD_UP;
        pad.sThumbLX = -32768;
        pad.sThumbLY = 32767;
        pad.bRightTrigger = 255;
        apply_xinput(pad);
        apply_xinput(pad);
    } else {
        pool := gc_object(OC.objc_getClass("NSAutoreleasePool"), "new");
        defer gc_void(pool, "drain");
        controller := gc_object(OC.objc_getClass("GCController"), "controllerWithExtendedGamepad");
        pad := gc_object(controller, "extendedGamepad");
        assert(pad != null);
        Button :: #type (receiver: OC.id, command: OC.Selector, value: float) #c_call;
        Stick :: #type (receiver: OC.id, command: OC.Selector, x: float, y: float) #c_call;
        button := cast(Button) OC.objc_msgSend;
        stick := cast(Stick) OC.objc_msgSend;
        button(gc_object(pad, "buttonA"), OC.selector("setValue:"), 1.0);
        button(gc_object(pad, "rightTrigger"), OC.selector("setValue:"), 1.0);
        stick(gc_object(pad, "dpad"), OC.selector("setValueForXAxis:yAxis:"), 0.0, 1.0);
        stick(gc_object(pad, "leftThumbstick"), OC.selector("setValueForXAxis:yAxis:"), -1.0, 1.0);
        apply_extended_gamepad(pad);
        apply_extended_gamepad(pad);
    }
    assert(gamepad.connected);
    assert(gamepad.buttons[cast(s64) Gamepad_Code.A]);
    assert(gamepad.buttons[cast(s64) Gamepad_Code.DPAD_UP]);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_X] == -1.0);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_Y] == -1.0);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_TRIGGER] == 1.0);
    assert(events_this_frame.count == 2);
    assert(events_this_frame[0].key_code == Key_Code.GAMEPAD_0_BEGIN);
    assert(events_this_frame[0].key_pressed == 1);
    deinit_gamepad();
    deinit_gamepad();
    assert(!gamepad.connected);
    for down: gamepad.buttons assert(!down);
    for axis: gamepad.axes assert(axis == 0.0);
    assert(events_this_frame.count == 4);
    assert(events_this_frame[2].key_pressed == 0);
    assert(events_this_frame[3].key_pressed == 0);
    update_gamepad();
    assert(!gamepad.connected && events_this_frame.count == 4);
}
