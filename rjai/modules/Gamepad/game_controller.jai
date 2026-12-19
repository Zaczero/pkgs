#scope_export

// GameController discovery runs with the application's main run loop. A
// pre-launch poll may be empty; repeat after launch and as events arrive.
init_gamepad :: () {
    if !gamepad.connected update_gamepad();
}

update_gamepad :: () {
    pool := gc_object(OC.objc_getClass("NSAutoreleasePool"), "new");
    defer gc_void(pool, "drain");
    controllers := gc_object(OC.objc_getClass("GCController"), "controllers");
    Count :: #type (receiver: OC.id, command: OC.Selector) -> u64 #c_call;
    At :: #type (receiver: OC.id, command: OC.Selector, index: u64) -> OC.id #c_call;
    count := (cast(Count) OC.objc_msgSend)(controllers, OC.selector("count"));
    index: u64;
    while index < count {
        controller := (cast(At) OC.objc_msgSend)(controllers, OC.selector("objectAtIndex:"), index);
        index += 1;
        if active_controller && active_controller != controller continue;
        profile := gc_object(controller, "extendedGamepad");
        if !profile continue;
        // Keep object identity (not an array index or player number) across
        // polls. No borrowed profile or element escapes the pool.
        if !active_controller active_controller = gc_object(controller, "retain");
        apply_extended_gamepad(profile);
        return;
    }
    if active_controller deinit_gamepad();
}

deinit_gamepad :: () {
    if active_controller gc_void(active_controller, "release");
    active_controller = null;
    clear_gamepad();
}

#scope_module
OC :: #import "Objective_C";
// Class lookup alone does not introduce a framework symbol reference.
gc_framework :: #library,system,link_always "GameController.framework";
active_controller: OC.id;

gc_object :: (receiver: OC.id, name: *u8) -> OC.id {
    Send :: #type (receiver: OC.id, command: OC.Selector) -> OC.id #c_call;
    return (cast(Send) OC.objc_msgSend)(receiver, OC.selector(name));
}

gc_void :: (receiver: OC.id, name: *u8) {
    Send :: #type (receiver: OC.id, command: OC.Selector) #c_call;
    (cast(Send) OC.objc_msgSend)(receiver, OC.selector(name));
}

gc_value :: (receiver: OC.id, name: *u8) -> float {
    Send :: #type (receiver: OC.id, command: OC.Selector) -> float #c_call;
    return (cast(Send) OC.objc_msgSend)(gc_object(receiver, name), OC.selector("value"));
}

gc_button :: (code: Gamepad_Code, receiver: OC.id, name: *u8) {
    Send :: #type (receiver: OC.id, command: OC.Selector) -> OC.BOOL #c_call;
    button := gc_object(receiver, name);
    // Options and stick clicks are optional even for extended profiles.
    pressed := button != null && (cast(Send) OC.objc_msgSend)(button, OC.selector("isPressed")) != OC.NO;
    set_button(xx code, pressed);
}

apply_extended_gamepad :: (pad: OC.id) {
    gamepad.connected = true;
    gc_button(.A, pad, "buttonA");
    gc_button(.B, pad, "buttonB");
    gc_button(.X, pad, "buttonX");
    gc_button(.Y, pad, "buttonY");
    gc_button(.LEFT_SHOULDER, pad, "leftShoulder");
    gc_button(.RIGHT_SHOULDER, pad, "rightShoulder");
    gc_button(.BACK, pad, "buttonOptions");
    gc_button(.START, pad, "buttonMenu");
    gc_button(.LEFT_STICK_CLICK, pad, "leftThumbstickButton");
    gc_button(.RIGHT_STICK_CLICK, pad, "rightThumbstickButton");
    dpad := gc_object(pad, "dpad");
    gc_button(.DPAD_UP, dpad, "up");
    gc_button(.DPAD_DOWN, dpad, "down");
    gc_button(.DPAD_LEFT, dpad, "left");
    gc_button(.DPAD_RIGHT, dpad, "right");
    left := gc_object(pad, "leftThumbstick");
    right := gc_object(pad, "rightThumbstick");
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_X] = gc_value(left, "xAxis");
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_Y] = -gc_value(left, "yAxis");
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_X] = gc_value(right, "xAxis");
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_Y] = -gc_value(right, "yAxis");
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_TRIGGER] = gc_value(pad, "leftTrigger");
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_TRIGGER] = gc_value(pad, "rightTrigger");
}
