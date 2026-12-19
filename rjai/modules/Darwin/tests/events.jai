// Verify record stride, filter dispatch, user flags and opaque data via libSystem.
#import "macos";
D :: #import "Darwin";

#assert size_of(Kevent64) == 48;
#assert size_of(Kevent_Filter) == 2;
#assert size_of(Kevent_Flags) == 2;
#assert size_of(Kevent_Fflags) == 4;

main :: () -> s32 {
    queue := kqueue();
    if queue < 0 return 1;
    defer close(queue);

    changes: [2] Kevent64;
    for * changes {
        it.ident = cast(u64) it_index + 1;
        it.filter = .USER;
        it.flags = Kevent_Flags.ADD | .ONESHOT;
    }
    changes[1].udata = 0x123456789abcdef0;
    changes[1].fflags = Kevent_Fflags.FFCOPY | .TRIGGER | 1;
    if kevent64(queue, changes.data, 2, null, 0, 0, null) != 0 return 2;

    poll_time: timespec;
    event: D.Kevent64;
    if D.kevent64(queue, null, 0, *event, 1, 0, *poll_time) != 1 return 3;
    if event.flags & .ERROR return 4;
    if event.filter != .USER || event.ident != 2 return 5;
    // Darwin can return the control bits (NOTE_FFCOPY and NOTE_TRIGGER)
    // too. The low 24 bits are the user payload.
    if event.udata != changes[1].udata || (cast(u32) event.fflags & 0x00ffffff) != 1 return 6;
    if kevent64(queue, null, 0, *event, 1, 0, *poll_time) != 0 return 7;
    return 0;
}
