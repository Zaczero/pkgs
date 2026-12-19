#import "Basic";
#import "POSIX";
#import "Input";
#import "Gamepad";

EV_SYN :: 0;
EV_KEY :: 1;
EV_ABS :: 3;
SYN_REPORT :: 0;
BTN_GAMEPAD :: 0x130;
BTN_EAST :: 0x131;
ABS_X :: 0;
ABS_Y :: 1;
ABS_Z :: 2;
ABS_RX :: 3;
ABS_RY :: 4;
ABS_RZ :: 5;
ABS_HAT0_X :: 16;
ABS_HAT0_Y :: 17;

UI_SET_EVBIT :: 0x40045564;
UI_SET_KEYBIT :: 0x40045565;
UI_SET_ABSBIT :: 0x40045567;
UI_DEV_SETUP :: 0x405c5503;
UI_ABS_SETUP :: 0x401c5504;
UI_DEV_CREATE :: 0x5501;
UI_DEV_DESTROY :: 0x5502;
LOCK_EX :: 2;
LOCK_UN :: 8;

Input_Id :: struct {
    bustype: u16;
    vendor: u16;
    product: u16;
    version: u16;
}
Uinput_Setup :: struct {
    id: Input_Id;
    name: [80] u8;
    ff_effects_max: u32;
}
Absolute_Info :: struct {
    value: s32;
    minimum: s32;
    maximum: s32;
    fuzz: s32;
    flat: s32;
    resolution: s32;
}
Uinput_Abs_Setup :: struct {
    code: u16;
    padding: u16;
    info: Absolute_Info;
}
Input_Event :: struct {
    time: timeval;
    type: u16;
    code: u16;
    value: s32;
}

flock :: (fd: s32, operation: s32) -> s32 #foreign libc;

set_uinput_abs :: (fd: s32, code: u16, value: s32, minimum: s32, maximum: s32) -> bool {
    if ioctl(fd, UI_SET_ABSBIT, cast(s32) code) != 0 return false;
    setup: Uinput_Abs_Setup;
    setup.code = code;
    setup.info.value = value;
    setup.info.minimum = minimum;
    setup.info.maximum = maximum;
    return ioctl(fd, UI_ABS_SETUP, *setup) == 0;
}

create_uinput_device :: (with_axes: bool) -> s32 {
    fd := open("/dev/uinput", O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    if fd < 0 return -1;
    if ioctl(fd, UI_SET_EVBIT, EV_KEY) != 0 ||
       ioctl(fd, UI_SET_KEYBIT, BTN_GAMEPAD) != 0 ||
       ioctl(fd, UI_SET_KEYBIT, BTN_EAST) != 0 {
        close(fd);
        return -1;
    }
    if with_axes {
        if ioctl(fd, UI_SET_EVBIT, EV_ABS) != 0 ||
           !set_uinput_abs(fd, ABS_X, -100, -100, 100) ||
           !set_uinput_abs(fd, ABS_Y, 0, -100, 100) ||
           !set_uinput_abs(fd, ABS_RX, 0, -100, 100) ||
           !set_uinput_abs(fd, ABS_RY, 0, -100, 100) ||
           !set_uinput_abs(fd, ABS_Z, 0, 0, 255) ||
           !set_uinput_abs(fd, ABS_RZ, 0, 0, 255) ||
           !set_uinput_abs(fd, ABS_HAT0_X, 0, -1, 1) ||
           !set_uinput_abs(fd, ABS_HAT0_Y, 0, -1, 1) {
            close(fd);
            return -1;
        }
    }
    setup: Uinput_Setup;
    setup.id.bustype = 3;
    setup.id.vendor = 0x1209;
    setup.id.product = ifx with_axes then 0x7911 else 0x7910;
    setup.id.version = 1;
    name := ifx with_axes then "Rust Jai Gamepad" else "Rust Jai Consumer Control";
    for byte, index: name setup.name[index] = byte;
    if ioctl(fd, UI_DEV_SETUP, *setup) != 0 || ioctl(fd, UI_DEV_CREATE) != 0 {
        close(fd);
        return -1;
    }
    return fd;
}

destroy_uinput_device :: (fd: s32) {
    if fd < 0 return;
    ioctl(fd, UI_DEV_DESTROY);
    close(fd);
}

send_input_event :: (fd: s32, event_type: u16, code: u16, value: s32) -> bool {
    event: Input_Event;
    event.type = event_type;
    event.code = code;
    event.value = value;
    size := cast(u64) size_of(event);
    return write(fd, *event, size) == cast(s64) size;
}

gamepad_key :: (button: Gamepad_Code) -> Key_Code {
    return cast(Key_Code) (cast(s64) Key_Code.GAMEPAD_0_BEGIN + cast(s64) button);
}

main :: () {
    lock_fd := open("/dev/uinput", O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    assert(lock_fd >= 0);
    assert(flock(lock_fd, LOCK_EX) == 0);
    defer {
        flock(lock_fd, LOCK_UN);
        close(lock_fd);
    }
    consumer := create_uinput_device(false);
    assert(consumer >= 0);
    defer destroy_uinput_device(consumer);
    init_gamepad();
    assert(!gamepad.connected);
    controller := create_uinput_device(true);
    assert(controller >= 0);
    // Discovery is throttled after the consumer-only scan. Poll as a game would.
    for 0..99 {
        usleep(10_000);
        update_gamepad();
        if gamepad.connected break;
    }
    assert(gamepad.connected);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_X] == -1.0);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_TRIGGER] == 0.0);
    gamepad.generate_events = true;
    assert(send_input_event(controller, EV_KEY, BTN_GAMEPAD, 1));
    assert(send_input_event(controller, EV_KEY, BTN_EAST, 1));
    assert(send_input_event(controller, EV_ABS, ABS_X, 100));
    assert(send_input_event(controller, EV_ABS, ABS_Z, 255));
    assert(send_input_event(controller, EV_ABS, ABS_HAT0_X, 1));
    assert(send_input_event(controller, EV_ABS, ABS_HAT0_Y, -1));
    assert(send_input_event(controller, EV_SYN, SYN_REPORT, 0));
    update_gamepad();
    assert(gamepad.buttons[cast(s64) Gamepad_Code.A]);
    assert(gamepad.buttons[cast(s64) Gamepad_Code.B]);
    assert(gamepad.buttons[cast(s64) Gamepad_Code.DPAD_RIGHT]);
    assert(gamepad.buttons[cast(s64) Gamepad_Code.DPAD_UP]);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_X] == 1.0);
    assert(gamepad.axes[cast(s64) Gamepad_Axis.LEFT_TRIGGER] == 1.0);
    assert(events_this_frame.count == 4);
    saw_a := false;
    saw_b := false;
    saw_right := false;
    saw_up := false;
    for event: events_this_frame {
        if event.type != Event_Type.KEYBOARD || event.key_pressed != 1 continue;
        if event.key_code == gamepad_key(Gamepad_Code.A) saw_a = true;
        if event.key_code == gamepad_key(Gamepad_Code.B) saw_b = true;
        if event.key_code == gamepad_key(Gamepad_Code.DPAD_RIGHT) saw_right = true;
        if event.key_code == gamepad_key(Gamepad_Code.DPAD_UP) saw_up = true;
    }
    assert(saw_a && saw_b && saw_right && saw_up);
    array_reset(*events_this_frame);
    assert(send_input_event(controller, EV_KEY, BTN_GAMEPAD, 0));
    assert(send_input_event(controller, EV_KEY, BTN_EAST, 0));
    assert(send_input_event(controller, EV_ABS, ABS_HAT0_X, 0));
    assert(send_input_event(controller, EV_ABS, ABS_HAT0_Y, 0));
    assert(send_input_event(controller, EV_SYN, SYN_REPORT, 0));
    update_gamepad();
    assert(!gamepad.buttons[cast(s64) Gamepad_Code.A]);
    assert(!gamepad.buttons[cast(s64) Gamepad_Code.B]);
    assert(!gamepad.buttons[cast(s64) Gamepad_Code.DPAD_RIGHT]);
    assert(!gamepad.buttons[cast(s64) Gamepad_Code.DPAD_UP]);
    assert(events_this_frame.count == 4);
    for event: events_this_frame assert(event.key_pressed == 0);

    // Unplug with A held and the stick and trigger still at maximum.
    array_reset(*events_this_frame);
    assert(send_input_event(controller, EV_KEY, BTN_GAMEPAD, 1));
    assert(send_input_event(controller, EV_SYN, SYN_REPORT, 0));
    update_gamepad();
    assert(gamepad.buttons[cast(s64) Gamepad_Code.A]);
    array_reset(*events_this_frame);
    destroy_uinput_device(controller);
    update_gamepad();
    assert(!gamepad.connected);
    for pressed: gamepad.buttons assert(!pressed);
    for axis: gamepad.axes assert(axis == 0.0);
    assert(events_this_frame.count == 1);
    assert(events_this_frame[0].type == Event_Type.KEYBOARD);
    assert(events_this_frame[0].key_code == gamepad_key(Gamepad_Code.A));
    assert(events_this_frame[0].key_pressed == 0);
    array_reset(*events_this_frame);
    update_gamepad();
    assert(!gamepad.connected);
    assert(events_this_frame.count == 0);
}
