#scope_export

// XInput reports errors directly, not via GetLastError. Zero also covers
// normal absence (all slots disconnected); check gamepad.connected first.
gamepad_xinput_error: u32;

init_gamepad :: () {
    if gamepad.connected return;
    now := GetTickCount64();
    if now < next_scan_ms return;
    gamepad_xinput_error = 0;
    for index: 0..W.XUSER_MAX_COUNT - 1 {
        state: W.XINPUT_STATE;
        status := W.XInputGetState(xx index, *state);
        if status == 0 {
            active_slot = xx index;
            gamepad_xinput_error = 0;
            apply_xinput(state.Gamepad);
            return;
        }
        if status != W.ERROR_DEVICE_NOT_CONNECTED gamepad_xinput_error = status;
    }
    next_scan_ms = now + 250;
}

update_gamepad :: () {
    if !gamepad.connected { init_gamepad(); return; }
    state: W.XINPUT_STATE;
    status := W.XInputGetState(active_slot, *state);
    if status == 0 {
        apply_xinput(state.Gamepad);
        return;
    }
    deinit_gamepad();
    if status != W.ERROR_DEVICE_NOT_CONNECTED gamepad_xinput_error = status;
}

deinit_gamepad :: () {
    next_scan_ms = 0;
    clear_gamepad();
}

#scope_module
W :: #import "Windows";
GetTickCount64 :: () -> u64 #foreign kernel32;
kernel32 :: #system_library "kernel32";
next_scan_ms: u64;
active_slot: u32;

button_masks :: u16.[
    W.XINPUT_GAMEPAD_A, W.XINPUT_GAMEPAD_B, W.XINPUT_GAMEPAD_X, W.XINPUT_GAMEPAD_Y,
    W.XINPUT_GAMEPAD_LEFT_SHOULDER, W.XINPUT_GAMEPAD_RIGHT_SHOULDER,
    W.XINPUT_GAMEPAD_BACK, W.XINPUT_GAMEPAD_START,
    W.XINPUT_GAMEPAD_LEFT_THUMB, W.XINPUT_GAMEPAD_RIGHT_THUMB,
    W.XINPUT_GAMEPAD_DPAD_UP, W.XINPUT_GAMEPAD_DPAD_DOWN,
    W.XINPUT_GAMEPAD_DPAD_LEFT, W.XINPUT_GAMEPAD_DPAD_RIGHT
];
#assert button_masks.count == cast(s64) Gamepad_Code.COUNT;

stick_value :: (value: s16) -> float {
    if value < 0 return cast(float) value / 32768.0;
    return cast(float) value / 32767.0;
}

apply_xinput :: (pad: W.XINPUT_GAMEPAD) {
    gamepad.connected = true;
    for mask, index: button_masks set_button(index, (pad.wButtons & mask) != 0);
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_X] = stick_value(pad.sThumbLX);
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_Y] = -stick_value(pad.sThumbLY);
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_X] = stick_value(pad.sThumbRX);
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_Y] = -stick_value(pad.sThumbRY);
    gamepad.axes[cast(s64) Gamepad_Axis.LEFT_TRIGGER] = cast(float) pad.bLeftTrigger / 255.0;
    gamepad.axes[cast(s64) Gamepad_Axis.RIGHT_TRIGGER] = cast(float) pad.bRightTrigger / 255.0;
}
