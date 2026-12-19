// sys/event.h: the naturally aligned kevent64_s, not the packed kevent.
#scope_export
Kevent_Filter :: enum s16 {
    READ   :: -1;
    WRITE  :: -2;
    SIGNAL :: -6;
    TIMER  :: -7;
    USER   :: -10;
}

Kevent_Flags :: enum_flags u16 {
    ADD     :: 0x0001;
    DELETE  :: 0x0002;
    ENABLE  :: 0x0004;
    DISABLE :: 0x0008;
    ONESHOT :: 0x0010;
    CLEAR   :: 0x0020;
    RECEIPT :: 0x0040;
    ERROR   :: 0x4000;
    EOF     :: 0x8000;
}

// NOTE_* controls for USER; the low 24 bits hold user flags.
Kevent_Fflags :: enum_flags u32 {
    FFNOP   :: 0;
    FFAND   :: 0x40000000;
    FFOR    :: 0x80000000;
    FFCOPY  :: 0xc0000000;
    TRIGGER :: 0x01000000;
}

Kevent64 :: struct {
    ident:  u64;
    filter: Kevent_Filter;
    flags:  Kevent_Flags;
    fflags: Kevent_Fflags;
    data:   s64;
    udata:  u64;
    ext:    [2] u64;
}

// Close the returned descriptor when done. Closing a watched descriptor
// automatically deletes its registrations. On failure both calls return -1
// and set errno. Inspect ERROR events too: data then holds the error code.
kqueue :: () -> s32 #foreign libc;
// Counts are records, not bytes. A null timeout waits indefinitely when
// nevents > 0; a zero timespec polls. TIMER data defaults to milliseconds.
kevent64 :: (kq: s32, changelist: *Kevent64, nchanges: s32, eventlist: *Kevent64, nevents: s32, flags: u32, timeout: *timespec) -> s32 #foreign libc;
