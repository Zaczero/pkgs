// Linux re-exports POSIX so direct and Linux imports share one owner
// for libc, signal masks, timespecs, and descriptor functions.
#scope_export;
#if OS != .LINUX || (CPU != .X64 && CPU != .ARM64) {
    #load "../POSIX/requires_linux.jai";
} else {
    #import "POSIX";
}

// glibc exposes its EPOLL_EVENTS enum as a Jai flags type, while
// epoll_event.events remains u32 for callers with ordinary event masks.
EPOLL_EVENTS :: enum_flags u32 #specified {
    EPOLLIN        :: 0x00000001;
    EPOLLPRI       :: 0x00000002;
    EPOLLOUT       :: 0x00000004;
    EPOLLRDNORM    :: 0x00000040;
    EPOLLRDBAND    :: 0x00000080;
    EPOLLWRNORM    :: 0x00000100;
    EPOLLWRBAND    :: 0x00000200;
    EPOLLMSG       :: 0x00000400;
    EPOLLERR       :: 0x00000008;
    EPOLLHUP       :: 0x00000010;
    EPOLLRDHUP     :: 0x00002000;
    EPOLLEXCLUSIVE :: 0x10000000;
    EPOLLWAKEUP    :: 0x20000000;
    EPOLLONESHOT   :: 0x40000000;
    EPOLLET        :: 0x80000000;
}

EPOLLIN        :: cast(u32) EPOLL_EVENTS.EPOLLIN;
EPOLLPRI       :: cast(u32) EPOLL_EVENTS.EPOLLPRI;
EPOLLOUT       :: cast(u32) EPOLL_EVENTS.EPOLLOUT;
EPOLLERR       :: cast(u32) EPOLL_EVENTS.EPOLLERR;
EPOLLHUP       :: cast(u32) EPOLL_EVENTS.EPOLLHUP;
EPOLLRDNORM    :: cast(u32) EPOLL_EVENTS.EPOLLRDNORM;
EPOLLRDBAND    :: cast(u32) EPOLL_EVENTS.EPOLLRDBAND;
EPOLLWRNORM    :: cast(u32) EPOLL_EVENTS.EPOLLWRNORM;
EPOLLWRBAND    :: cast(u32) EPOLL_EVENTS.EPOLLWRBAND;
EPOLLMSG       :: cast(u32) EPOLL_EVENTS.EPOLLMSG;
EPOLLRDHUP     :: cast(u32) EPOLL_EVENTS.EPOLLRDHUP;
EPOLLEXCLUSIVE :: cast(u32) EPOLL_EVENTS.EPOLLEXCLUSIVE;
EPOLLWAKEUP    :: cast(u32) EPOLL_EVENTS.EPOLLWAKEUP;
EPOLLONESHOT   :: cast(u32) EPOLL_EVENTS.EPOLLONESHOT;
EPOLLET        :: cast(u32) EPOLL_EVENTS.EPOLLET;
// Jai also exposes the Linux UAPI value omitted from glibc's enum.
EPOLLNVAL :: cast(u32) 0x00000020;

// The operation enum is nominal, signed like C int, and includes
// MOD because it is a sibling operation in epoll_ctl(2).
Epoll_Ctl :: enum s32 #specified {
    ADD :: 1;
    DEL :: 2;
    MOD :: 3;
}

// Retain libc's operation names as constants alongside the nominal
// Jai enum so both C-header and established Jai call spellings are available.
EPOLL_CTL_ADD :: cast(s32) Epoll_Ctl.ADD;
EPOLL_CTL_DEL :: cast(s32) Epoll_Ctl.DEL;
EPOLL_CTL_MOD :: cast(s32) Epoll_Ctl.MOD;

EPOLL_CLOEXEC :: cast(s32) 0x80000;

// The anonymous C flags enum is represented by one nominal Jai flags
// type. signalfd keeps its C int parameter, so existing s32 callers compose it.
SFD :: enum_flags s32 #specified {
    NONBLOCK :: 0x800;
    CLOEXEC  :: 0x80000;
}

SFD_NONBLOCK :: cast(s32) SFD.NONBLOCK;
SFD_CLOEXEC  :: cast(s32) SFD.CLOEXEC;

// Preserve one nominal union for the C tag and typedef spelling.
epoll_data :: union {
    ptr: *void;
    fd: s32;
    _u32: u32;
    _u64: u64;
}

epoll_data_t :: epoll_data;

#if CPU == .X64 {
    // glibc's x86 header packs the outer record; the data union stays aligned
    // naturally when used independently.
    epoll_event :: struct {
        events: u32 #align 1;
        data: epoll_data_t #align 1;
    }
} else {
    // glibc's generic 64-bit header is used on AArch64.
    epoll_event :: struct {
        events: u32;
        data: epoll_data_t;
    }
}

// Complete the public epoll header family, including the ioctl
// argument record. The request numbers use Linux's generic ioctl encoding.
epoll_params :: struct {
    busy_poll_usecs: u32;
    busy_poll_budget: u16;
    prefer_busy_poll: u8;
    __pad: u8;
}

EPOLL_IOC_TYPE :: 0x8a;
EPIOCSPARAMS :: cast(u32) (
    (1 << 30)
    | (size_of(epoll_params) << 16)
    | (EPOLL_IOC_TYPE << 8)
    | 0x01
);
EPIOCGPARAMS :: cast(u32) (
    (2 << 30)
    | (size_of(epoll_params) << 16)
    | (EPOLL_IOC_TYPE << 8)
    | 0x02
);

// fixed-width fields and public record spelling follow
// sys/signalfd.h; pointer-like payloads stay u64 as in the kernel ABI.
signalfd_siginfo :: struct {
    ssi_signo: u32;
    ssi_errno: s32;
    ssi_code: s32;
    ssi_pid: u32;
    ssi_uid: u32;
    ssi_fd: s32;
    ssi_tid: u32;
    ssi_band: u32;
    ssi_overrun: u32;
    ssi_trapno: u32;
    ssi_status: s32;
    ssi_int: s32;
    ssi_ptr: u64;
    ssi_utime: u64;
    ssi_stime: u64;
    ssi_addr: u64;
    ssi_addr_lsb: u16;
    __pad2: u16;
    ssi_syscall: s32;
    ssi_call_addr: u64;
    ssi_arch: u32;
    __pad: [28] u8;
}

#assert size_of(EPOLL_EVENTS) == 4;
#assert size_of(Epoll_Ctl) == 4;
#assert size_of(SFD) == 4;
#assert size_of(epoll_data_t) == 8;
#assert size_of(epoll_params) == 8;
#assert size_of(signalfd_siginfo) == 128;

#if CPU == .X64 {
    #assert size_of(epoll_event) == 12, "Linux x86-64 epoll_event ABI must be 12 bytes.";
} else {
    #assert size_of(epoll_event) == 16, "Linux AArch64 epoll_event ABI must be 16 bytes.";
}

// Keep every C call no-context and C-call-convention, including procedure values.
epoll_create :: (__size: s32) -> s32 #c_call #no_context #foreign libc;
epoll_create1 :: (__flags: s32) -> s32 #c_call #no_context #foreign libc;
epoll_ctl :: (__epfd: s32, __op: Epoll_Ctl, __fd: s32,
              __event: *epoll_event) -> s32 #c_call #no_context #foreign libc;
epoll_wait :: (__epfd: s32, __events: *epoll_event,
               __maxevents: s32, __timeout: s32) -> s32
               #c_call #no_context #foreign libc;
epoll_pwait :: (__epfd: s32, __events: *epoll_event,
                __maxevents: s32, __timeout: s32, __ss: *sigset_t) -> s32
                #c_call #no_context #foreign libc;
epoll_pwait2 :: (__epfd: s32, __events: *epoll_event,
                 __maxevents: s32, __timeout: *timespec, __ss: *sigset_t) -> s32
                 #c_call #no_context #foreign libc;
signalfd :: (__fd: s32, __mask: *sigset_t, __flags: s32) -> s32
             #c_call #no_context #foreign libc;
