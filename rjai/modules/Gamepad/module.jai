#import "Basic";
#import "Input";
#import "Window_Type";

#scope_export

// Dense codes follow the Xbox button order used by Input consumers.
Gamepad_Code :: enum u32 {
    A; B; X; Y;
    LEFT_SHOULDER; RIGHT_SHOULDER;
    BACK; START;
    LEFT_STICK_CLICK; RIGHT_STICK_CLICK;
    DPAD_UP; DPAD_DOWN; DPAD_LEFT; DPAD_RIGHT;
    COUNT;
}

// Axis names, state layout and normalized ranges complete the
// singleton polling API. Sticks are [-1,1], triggers are [0,1].
Gamepad_Axis :: enum u32 {
    LEFT_X; LEFT_Y; RIGHT_X; RIGHT_Y; LEFT_TRIGGER; RIGHT_TRIGGER; COUNT;
}

// The public singleton stores polled buttons and axes directly.
Gamepad :: struct {
    connected: bool;
    generate_events: bool;
    buttons: [Gamepad_Code.COUNT] bool;
    axes: [Gamepad_Axis.COUNT] float;
}

gamepad: Gamepad;

// Single-threaded. Poll after processing window events (on the application
// main thread on macOS). Keep one device until disconnect; its native slot
// never changes the logical GAMEPAD_0 key range. Positive Y points down.
#if OS == .WINDOWS {
    #load "xinput.jai";
} else #if OS == .MACOS {
    #load "game_controller.jai";
} else #if OS == .LINUX {

init_gamepad :: () {
    if device_fd >= 0 return;
    // Polling an unplugged controller should not enumerate every event node
    // (including unrelated keyboards and mice) once per rendered frame.
    now: timespec;
    clock_gettime(.CLOCK_MONOTONIC, *now);
    ms := now.tv_sec * 1000 + now.tv_nsec / 1_000_000;
    if ms < next_scan_ms return;
    next_scan_ms = ms + 250;
    directory := opendir("/dev/input");
    if !directory return;
    defer closedir(directory);
    while true {
        entry := readdir(directory);
        if !entry break;
        name := to_string(entry.d_name.data);
        if name.count < 6 continue;
        if name[0] != #char "e" || name[1] != #char "v" ||
           name[2] != #char "e" || name[3] != #char "n" ||
           name[4] != #char "t" continue;
        path := tprint("/dev/input/%", name);
        fd := open(temp_c_string(path), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        if fd < 0 continue;
        keys: [12] u64;
        if ioctl(fd, EVIOCGBIT_KEY, keys.data) < 0 ||
           !(keys[BTN_GAMEPAD / 64] & (cast(u64) 1 << (BTN_GAMEPAD % 64))) {
            close(fd);
            continue;
        }
        axes: u64;
        if ioctl(fd, EVIOCGBIT_ABS, *axes) < 0 || !has_gamepad_axes(axes) {
            close(fd);
            continue;
        }
        device_fd = fd;
        supported_axes = axes;
        if !read_device_state() { deinit_gamepad(); continue; }
        gamepad.connected = true;
        return;
    }
}

update_gamepad :: () {
    if device_fd < 0 { init_gamepad(); return; }
    while true {
        event: Input_Event;
        count := read(device_fd, *event, size_of(Input_Event));
        if count == size_of(Input_Event) {
            if event.type == EV_SYN && event.code == SYN_DROPPED {
                recovering = true;
            } else if recovering {
                if event.type == EV_SYN && event.code == SYN_REPORT {
                    if !read_device_state() { deinit_gamepad(); return; }
                    recovering = false;
                }
            } else {
                apply_event(event.type, event.code, event.value);
            }
            continue;
        }
        if count < 0 {
            error := errno();
            if error == EINTR continue;
            if error == EAGAIN return;
        }
        deinit_gamepad();
        return;
    }
}

// Close the singleton and release held buttons exactly once. Polling may
// discover a replacement on a later frame.
deinit_gamepad :: () {
    if device_fd >= 0 close(device_fd);
    device_fd = -1;
    recovering = false;
    supported_axes = 0;
    clear_gamepad();
}

#scope_file

#import "POSIX";

device_fd: s32 = -1;
recovering: bool;
next_scan_ms: s64;
supported_axes: u64;

Input_Event :: struct {
    time: timeval;
    type: u16;
    code: u16;
    value: s32;
}
Absolute_Info :: struct {
    value: s32;
    minimum: s32;
    maximum: s32;
    fuzz: s32;
    flat: s32;
    resolution: s32;
}

EV_SYN :: 0;
EV_KEY :: 1;
EV_ABS :: 3;
SYN_REPORT :: 0;
SYN_DROPPED :: 3;
BTN_GAMEPAD :: 0x130;
EVIOCGBIT_KEY :: 0x80604521;
EVIOCGBIT_ABS :: 0x80084523;
EVIOCGKEY :: 0x80604518;
ABS_HAT0_X :: 16;
ABS_HAT0_Y :: 17;
abs_codes :: u16.[0, 1, 3, 4, 2, 5];
button_codes :: u16.[0x130, 0x131, 0x133, 0x134, 0x136, 0x137,
                     0x13a, 0x13b, 0x13d, 0x13e, 0x220, 0x221, 0x222, 0x223];
absolute_info: [Gamepad_Axis.COUNT] Absolute_Info;

// BTN_GAMEPAD also appears on consumer-control devices. Require a
// standard stick, trigger, or first-hat capability before selecting the
// singleton controller.
has_gamepad_axes :: (capabilities: u64) -> bool {
    for code: abs_codes {
        if capabilities & (cast(u64) 1 << code) return true;
    }
    if capabilities & (cast(u64) 1 << ABS_HAT0_X) return true;
    return capabilities & (cast(u64) 1 << ABS_HAT0_Y) != 0;
}

// Resynchronization publishes only net button transitions.
read_device_state :: () -> bool {
    buttons: [Gamepad_Code.COUNT] bool;
    keys: [12] u64;
    if ioctl(device_fd, EVIOCGKEY, keys.data) < 0 return false;
    for code, index: button_codes
        buttons[index] = (keys[code / 64] & (cast(u64) 1 << (code % 64))) != 0;
    for code, index: abs_codes {
        absolute_info[index] = .{};
        if !(supported_axes & (cast(u64) 1 << code)) continue;
        request := 0x80184540 + cast(u64) code;
        if ioctl(device_fd, request, *absolute_info[index]) < 0 return false;
        apply_event(EV_ABS, code, absolute_info[index].value);
    }
    for code: ABS_HAT0_X..ABS_HAT0_Y {
        info: Absolute_Info;
        if !(supported_axes & (cast(u64) 1 << code)) continue;
        if ioctl(device_fd, 0x80184540 + cast(u64) code, *info) < 0 return false;
        if code == ABS_HAT0_X {
            buttons[cast(s64) Gamepad_Code.DPAD_LEFT] = info.value < 0;
            buttons[cast(s64) Gamepad_Code.DPAD_RIGHT] = info.value > 0;
        } else {
            buttons[cast(s64) Gamepad_Code.DPAD_UP] = info.value < 0;
            buttons[cast(s64) Gamepad_Code.DPAD_DOWN] = info.value > 0;
        }
    }
    for pressed, index: buttons set_button(index, pressed);
    return true;
}

apply_event :: (type: u16, code: u16, value: s32) {
    if type == EV_KEY {
        for button, index: button_codes {
            if button != code continue;
            pressed := value != 0;
            set_button(index, pressed);
            return;
        }
    } else if type == EV_ABS {
        if code == ABS_HAT0_X {
            set_button(xx Gamepad_Code.DPAD_LEFT, value < 0);
            set_button(xx Gamepad_Code.DPAD_RIGHT, value > 0);
        } else if code == ABS_HAT0_Y {
            set_button(xx Gamepad_Code.DPAD_UP, value < 0);
            set_button(xx Gamepad_Code.DPAD_DOWN, value > 0);
        } else {
            for axis, index: abs_codes {
                if axis != code continue;
                info := absolute_info[index];
                range := cast(float64) info.maximum - cast(float64) info.minimum;
                if range <= 0 return;
                normalized := (cast(float64) value - cast(float64) info.minimum) / range;
                if normalized < 0 normalized = 0;
                if normalized > 1 normalized = 1;
                if index < 4 normalized = normalized * 2 - 1;
                gamepad.axes[index] = xx normalized;
                return;
            }
        }
    }
}

}

#scope_module

clear_gamepad :: () {
    gamepad.connected = false;
    for index: 0..gamepad.buttons.count - 1 set_button(index, false);
    for * gamepad.axes it.* = 0;
}

set_button :: (index: s64, pressed: bool) {
    if pressed == gamepad.buttons[index] return;
    gamepad.buttons[index] = pressed;
    if !gamepad.generate_events return;
    key := cast(Key_Code) (cast(u32) Key_Code.GAMEPAD_0_BEGIN + cast(u32) index);
    publish_button(INVALID_WINDOW, key, pressed);
}
