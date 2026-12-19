#import "Basic";

State :: enum_flags u32 { DOWN :: 1; START :: 4; END :: 8; }
Event :: struct { time: float64; bits: State; serial: u32; }
Filter :: #type (event: Event, bias: float64, serial: u32, scale: float64) -> Event #c_call;

peer :: #library,no_static_library "mask_peer";
check_mask :: (event: Event, filter: Filter) -> Event #foreign peer;

filter_event :: (event: Event, bias: float64, serial: u32, scale: float64) -> Event #c_call {
    kept := event.bits & ~(.END | .DOWN | .START);
    #assert type_of(kept) == State;
    return .{event.time * scale + bias, kept, event.serial + serial};
}

Modifiers :: enum_flags u16 { DROP :: 4; }
Events :: enum_flags u32 { DROP :: 8; }
Channels :: enum_flags u64 { DROP :: 16; }
Subscription :: struct { modifiers: Modifiers; device_id: u16; events: Events; channels: Channels; }
SubscriptionFilter :: #type (s: Subscription) -> Subscription #c_call;
check_subscription :: (filter: SubscriptionFilter) -> Subscription #foreign peer;

filter_subscription :: (s: Subscription) -> Subscription #c_call {
    modifiers := s.modifiers & ~.DROP;
    events := ~.DROP & s.events;
    channels := s.channels & ~.DROP;
    #assert type_of(modifiers) == Modifiers;
    #assert type_of(events) == Events;
    #assert type_of(channels) == Channels;
    return .{modifiers, s.device_id, events, channels};
}

probe :: () -> bool {
    mask :: ~(State.END | .DOWN | .START);
    #assert type_of(mask) == State;
    if cast(u64) mask != 0xffff_fff2 return false;
    result := check_mask(.{2.25, mask, 23}, filter_event);
    if result.time != 11.5 || cast(u64) result.bits != 0x8000_0042 || result.serial != 71 return false;

    s := check_subscription(filter_subscription);
    if cast(u64) s.modifiers != 0x801b || s.device_id != 0x5a3a return false;
    return cast(u64) s.events == 0x8000_0017 && cast(u64) s.channels == 0x8000_0001_0000_000f;
}

Rect :: struct { x, y, z, w: float64; }
Adjust :: #type (r: Rect, dx: s8, dy: u16) -> Rect #c_call;
check_rect :: (r: Rect, dx: s8, dy: u16, adjust: Adjust) -> Rect #foreign peer;
adjust_rect :: (r: Rect, dx: s8, dy: u16) -> Rect #c_call {
    return .{r.x + cast(float64) dx, r.y + cast(float64) dy, r.w, r.z};
}

Record :: struct { first, middle, last: s64; }
Collect :: #type (first: s64, a, b, c, d, e, f, g: s32, delta: s8, count: u16, tag: s32) -> Record #c_call;
check_record :: (first: s64, collect: Collect, a, b, c, d, e, f: s32, delta: s8, count: u16, tag: s32) -> Record #foreign peer;
collect_record :: (first: s64, a, b, c, d, e, f, g: s32, delta: s8, count: u16, tag: s32) -> Record #c_call {
    if a != 11 || b != 12 || c != 13 || d != 14 || e != 15 || f != 16 || g != 17 return .{0, 0, 0};
    return .{first, cast(s64) delta + cast(s64) count, cast(s64) tag};
}

check_tail :: (fixed: float64, key: s32, tail: ..Any) -> s32 #foreign peer;
probe_tail :: () -> bool {
    delta: s8 = -113;
    scale: float32 = 3.75;
    count: u16 = 62000;
    return check_tail(1.25, 47, delta, scale, count) == 1;
}

probe_rect :: () -> bool {
    r := check_rect(.{1.25, 3.5, 8, 17}, -91, 50000, adjust_rect);
    return r.x == -96.75 && r.y == 110003.5 && r.z == 17 && r.w == 8;
}

probe_record :: () -> bool {
    r := check_record(0x100000001, collect_record, 2, 3, 4, 5, 6, 7, -87, 55000, 123456);
    return r.first == 0x100000004 && r.middle == 60981 && r.last == 358023;
}

#assert #run probe();
#assert #run probe_rect();
#assert #run probe_record();
#assert #run probe_tail();
main :: () -> s32 {
    if !probe() return 1;
    if !probe_rect() return 2;
    if !probe_record() return 3;
    if !probe_tail() return 4;
    print("mask ABI ok\n");
    return 0;
}
