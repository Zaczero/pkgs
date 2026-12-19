// Darwin LP64 bindings. Use the SDK's default ABI (64-bit inode numbers);
// symbols here are C linkage names, before Mach-O adds its leading underscore.
#scope_export

libc :: #system_library "System";
clock_t     :: u64;
suseconds_t :: s32;
mode_t      :: u16;
dev_t       :: s32;
nlink_t     :: u16;
blksize_t   :: s32;
nfds_t      :: u32;

// Both spellings refer to the current thread's one errno slot. Do not cache
// its address across threads. strerror_r here is the integer-returning XSI API.
__error :: () -> *s32 #foreign libc;
__errno_location :: __error;
strerror_r :: (__errnum: s32, __buf: *u8, __buflen: size_t) -> s32 #foreign libc;

EDEADLK      :: 11;
EAGAIN       :: 35;
EINPROGRESS  :: 36;
EALREADY     :: 37;
EMSGSIZE     :: 40;
ENOTSUP      :: 45;
EAFNOSUPPORT :: 47;
EADDRINUSE   :: 48;
ENETUNREACH  :: 51;
ECONNABORTED :: 53;
ECONNRESET   :: 54;
EISCONN      :: 56;
ENOTCONN     :: 57;
ETIMEDOUT    :: 60;
ECONNREFUSED :: 61;
ELOOP        :: 62;
ENAMETOOLONG :: 63;
EHOSTUNREACH :: 65;
ENOTEMPTY    :: 66;
ENOSYS       :: 78;
EOVERFLOW    :: 84;
ECANCELED    :: 89;
EOPNOTSUPP   :: 102;

// File descriptors and streams
O_NONBLOCK  :: 0x4;
O_NDELAY    :: O_NONBLOCK;
O_APPEND    :: 0x8;
O_ASYNC     :: 0x40;
O_SYNC      :: 0x80;
O_FSYNC     :: O_SYNC;
O_NOFOLLOW  :: 0x100;
O_CREAT     :: 0x200;
O_TRUNC     :: 0x400;
O_EXCL      :: 0x800;
O_EVTONLY   :: 0x8000;
O_NOCTTY    :: 0x20000;
O_DIRECTORY :: 0x100000;
O_DSYNC     :: 0x400000;
O_CLOEXEC   :: 0x1000000;

F_GETPATH       :: 50;
F_FULLFSYNC     :: 51;
F_DUPFD_CLOEXEC :: 67;
AT_FDCWD            :: -2;
AT_SYMLINK_NOFOLLOW :: 0x20;
AT_REMOVEDIR        :: 0x80;
TIOCGWINSZ :: 0x40087468;
TIOCSWINSZ :: 0x80087467;
POLLWRNORM :: POLLOUT;
POLLWRBAND :: 0x100;

stdin:  *FILE #elsewhere libc "__stdinp";
stdout: *FILE #elsewhere libc "__stdoutp";
stderr: *FILE #elsewhere libc "__stderrp";

fd_set :: struct {
    fds_bits: [32] s32;
}
FD_SET :: (fd: s32, fdsetp: *fd_set) #no_context {
    fdsetp.fds_bits[fd / 32] |= (cast(s32) 1) << (fd % 32);
}
FD_CLR :: (fd: s32, fdsetp: *fd_set) #no_context {
    fdsetp.fds_bits[fd / 32] &= ~((cast(s32) 1) << (fd % 32));
}
FD_ISSET :: (fd: s32, fdsetp: *fd_set) -> bool #no_context {
    return (fdsetp.fds_bits[fd / 32] & ((cast(s32) 1) << (fd % 32))) != 0;
}

// Files and directories. Unlike Linux x64, st_size is at byte 96, not 48,
// even though sizeof(struct stat) is 144 on both targets.
PATH_MAX :: 1024;
stat_t :: struct {
    st_dev: dev_t;
    st_mode: mode_t;
    st_nlink: nlink_t;
    st_ino: ino_t;
    st_uid: uid_t;
    st_gid: gid_t;
    st_rdev: dev_t;
    st_atimespec: timespec;
    st_mtimespec: timespec;
    st_ctimespec: timespec;
    st_birthtimespec: timespec;
    st_size: off_t;
    st_blocks: blkcnt_t;
    st_blksize: blksize_t;
    st_flags: u32;
    st_gen: u32;
    st_lspare: s32;
    st_qspare: [2] s64;
    #overlay(st_atimespec) st_atim: timespec;
    #overlay(st_mtimespec) st_mtim: timespec;
    #overlay(st_ctimespec) st_ctim: timespec;
}

dirent :: struct {
    d_ino: ino_t;
    d_seekoff: u64;
    d_reclen: u16;
    d_namlen: u16;
    d_type: u8;
    d_name: [1024] u8;
}

// Intel also has the legacy 32-bit-inode entry points. ARM64 has only the
// modern ABI, and uses the unsuffixed names for those same records.
#if platform_cpu == .X64 {
    stat     :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc "stat$INODE64";
    lstat    :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc "lstat$INODE64";
    fstat    :: (__fd: s32, __buf: *stat_t) -> s32 #foreign libc "fstat$INODE64";
    opendir  :: (__name: *u8) -> *DIR #foreign libc "opendir$INODE64";
    readdir  :: (__dirp: *DIR) -> *dirent #foreign libc "readdir$INODE64";
} else {
    stat     :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc;
    lstat    :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc;
    fstat    :: (__fd: s32, __buf: *stat_t) -> s32 #foreign libc;
    opendir  :: (__name: *u8) -> *DIR #foreign libc;
    readdir  :: (__dirp: *DIR) -> *dirent #foreign libc;
}
// With a null output pointer, the caller owns the returned buffer (free).
realpath :: (__name: *u8, __resolved: *u8) -> *u8 #foreign libc "realpath$DARWIN_EXTSN";

// Sockets: Darwin uses a length byte and a one-byte address family.
SOL_SOCKET   :: 0xffff;
SO_ERROR     :: 0x1007;
SO_NOSIGPIPE :: 0x1022;
SCM_RIGHTS   :: 1;
MSG_PEEK     :: 0x2;
MSG_CTRUNC   :: 0x20;
MSG_DONTWAIT :: 0x80;
MSG_NOSIGNAL :: 0x80000;

sockaddr_un :: struct {
    sun_len: u8;
    sun_family: u8;
    sun_path: [104] u8;
}
msghdr :: struct {
    msg_name: *void;
    msg_namelen: socklen_t;
    msg_iov: *iovec;
    msg_iovlen: s32;
    msg_control: *void;
    msg_controllen: socklen_t;
    msg_flags: s32;
}
cmsghdr :: struct {
    cmsg_len: socklen_t;
    cmsg_level: s32;
    cmsg_type: s32;
}
accept :: (__fd: s32, __addr: *void, __addr_len: *socklen_t) -> s32 #foreign libc;

// Memory and dynamic loading
MAP_ANON      :: 0x1000;
MAP_ANONYMOUS :: MAP_ANON;
MAP_FAILED    :: cast(*void) -1;
MS_ASYNC      :: 1;
MS_INVALIDATE :: 2;
MS_SYNC       :: 16;
MADV_FREE     :: 5;
RTLD_LOCAL    :: 4;
RTLD_GLOBAL   :: 8;
// Darwin's mode is variadic, hence stack-passed on Apple Silicon.
shm_open :: (__name: *u8, __oflag: s32, __args: ..Any) -> s32 #foreign libc;

// System configuration, users and resource limits
_SC_definitions :: enum s32 #specified {
    _SC_ARG_MAX :: 1;
    _SC_CHILD_MAX :: 2;
    _SC_CLK_TCK :: 3;
    _SC_OPEN_MAX :: 5;
    _SC_PAGESIZE :: 29;
    _SC_PAGE_SIZE :: 29;
    _SC_NPROCESSORS_CONF :: 57;
    _SC_NPROCESSORS_ONLN :: 58;
    _SC_PHYS_PAGES :: 200;
}
_SC_CLK_TCK          :: _SC_definitions._SC_CLK_TCK;
_SC_PAGESIZE         :: _SC_definitions._SC_PAGESIZE;
_SC_PAGE_SIZE        :: _SC_PAGESIZE;
_SC_NPROCESSORS_ONLN :: _SC_definitions._SC_NPROCESSORS_ONLN;
sysconf :: (__name: _SC_definitions) -> s64 #foreign libc;

utsname :: struct {
    sysname, nodename, release, version, machine: [256] u8;
}
passwd :: struct {
    pw_name: *u8;
    pw_passwd: *u8;
    pw_uid: uid_t;
    pw_gid: gid_t;
    pw_change: time_t;
    pw_class: *u8;
    pw_gecos: *u8;
    pw_dir: *u8;
    pw_shell: *u8;
    pw_expire: time_t;
}
RLIMIT_CPU     :: 0;
RLIMIT_FSIZE   :: 1;
RLIMIT_DATA    :: 2;
RLIMIT_STACK   :: 3;
RLIMIT_CORE    :: 4;
RLIMIT_AS      :: 5;
RLIMIT_RSS     :: RLIMIT_AS;
RLIMIT_MEMLOCK :: 6;
RLIMIT_NPROC   :: 7;
RLIMIT_NOFILE  :: 8;
RLIM_INFINITY  :: cast(rlim_t) 0x7fffffffffffffff;

clockid_t :: enum u32 #specified {
    CLOCK_REALTIME :: 0;
    CLOCK_MONOTONIC_RAW :: 4;
    CLOCK_MONOTONIC :: 6;
    CLOCK_UPTIME_RAW :: 8;
    CLOCK_PROCESS_CPUTIME_ID :: 12;
    CLOCK_THREAD_CPUTIME_ID :: 16;
}

// Signals
SIGHUP    :: 1;
SIGINT    :: 2;
SIGQUIT   :: 3;
SIGILL    :: 4;
SIGTRAP   :: 5;
SIGABRT   :: 6;
SIGIOT    :: SIGABRT;
SIGEMT    :: 7;
SIGFPE    :: 8;
SIGKILL   :: 9;
SIGBUS    :: 10;
SIGSEGV   :: 11;
SIGSYS    :: 12;
SIGPIPE   :: 13;
SIGALRM   :: 14;
SIGTERM   :: 15;
SIGURG    :: 16;
SIGSTOP   :: 17;
SIGTSTP   :: 18;
SIGCONT   :: 19;
SIGCHLD   :: 20;
SIGTTIN   :: 21;
SIGTTOU   :: 22;
SIGIO     :: 23;
SIGXCPU   :: 24;
SIGXFSZ   :: 25;
SIGVTALRM :: 26;
SIGPROF   :: 27;
SIGWINCH  :: 28;
SIGINFO   :: 29;
SIGUSR1   :: 30;
SIGUSR2   :: 31;

SIG_BLOCK   :: 1;
SIG_UNBLOCK :: 2;
SIG_SETMASK :: 3;
SA_ONSTACK   :: 1;
SA_RESTART   :: 2;
SA_RESETHAND :: 4;
SA_NOCLDSTOP :: 8;
SA_NODEFER   :: 16;
SA_NOCLDWAIT :: 32;
SA_SIGINFO   :: 64;
SS_ONSTACK   :: 1;
SS_DISABLE   :: 4;
SIGSTKSZ     :: 131072;
MINSIGSTKSZ  :: 32768;

sigset_t :: u32;
siginfo_t :: struct {
    si_signo: s32;
    si_errno: s32;
    si_code: s32;
    si_pid: pid_t;
    si_uid: uid_t;
    si_status: s32;
    si_addr: *void;
    si_value: sigval_t;
    si_band: s64;
    __pad: [7] u64;
}
sigaction_t :: struct {
    __sigaction_u: Signal_Action_Handler;
    #overlay(__sigaction_u.sa_handler) sa_handler: Signal_Handler;
    #overlay(__sigaction_u.sa_sigaction) sa_sigaction: Signal_Info_Handler;
    sa_mask: sigset_t;
    sa_flags: s32;
}
stack_t :: struct {
    ss_sp: *void;
    ss_size: size_t;
    ss_flags: s32;
}

// Threads. Each opaque object has an eight-byte signature and an opaque
// payload. Use pthread_*_init or the matching static initializer, not zeros.
pthread_t :: *_opaque_pthread_t;
_opaque_pthread_t :: struct {}
pthread_key_t :: u64;
pthread_attr_t      :: struct { __sig: s64; __opaque: [56] u8; }
pthread_mutex_t     :: struct { __sig: s64; __opaque: [56] u8; }
pthread_mutexattr_t :: struct { __sig: s64; __opaque: [8] u8; }
pthread_cond_t      :: struct { __sig: s64; __opaque: [40] u8; }
pthread_condattr_t  :: struct { __sig: s64; __opaque: [8] u8; }
pthread_rwlock_t    :: struct { __sig: s64; __opaque: [192] u8; }
pthread_once_t      :: struct { __sig: s64; __opaque: [8] u8; }
PTHREAD_ONCE_INIT         :: pthread_once_t.{__sig = 0x30b1bcba};
PTHREAD_MUTEX_INITIALIZER :: pthread_mutex_t.{__sig = 0x32aaaba7};
PTHREAD_COND_INITIALIZER  :: pthread_cond_t.{__sig = 0x3cb0b1bb};
PTHREAD_CREATE_JOINABLE  :: 1;
PTHREAD_CREATE_DETACHED  :: 2;
PTHREAD_INHERIT_SCHED    :: 1;
PTHREAD_EXPLICIT_SCHED   :: 2;
PTHREAD_PRIO_NONE        :: 0;
PTHREAD_PRIO_INHERIT     :: 1;
PTHREAD_PRIO_PROTECT     :: 2;
PTHREAD_MUTEX_NORMAL     :: 0;
PTHREAD_MUTEX_ERRORCHECK :: 1;
PTHREAD_MUTEX_RECURSIVE  :: 2;
pthread_setname_np :: (__name: *u8) -> s32 #foreign libc;
pthread_threadid_np :: (__thread: pthread_t, __thread_id: *u64) -> s32 #foreign libc;
pthread_cond_timedwait_relative_np :: (__cond: *pthread_cond_t, __mutex: *pthread_mutex_t, __reltime: *timespec) -> s32 #foreign libc;

#assert size_of(stat_t) == 144 && align_of(stat_t) == 8;
#assert size_of(dirent) == 1048 && align_of(dirent) == 8;
#assert size_of(fd_set) == 128 && align_of(fd_set) == 4;
#assert size_of(sockaddr_un) == 106 && align_of(sockaddr_un) == 1;
#assert size_of(msghdr) == 48 && align_of(msghdr) == 8;
#assert size_of(cmsghdr) == 12 && align_of(cmsghdr) == 4;
#assert size_of(utsname) == 1280;
#assert size_of(passwd) == 72;
#assert size_of(rlimit) == 16;
#assert size_of(Dl_info) == 32;
#assert size_of(timespec) == 16;
#assert size_of(tm) == 56;
#assert size_of(siginfo_t) == 104;
#assert size_of(sigaction_t) == 16;
#assert size_of(stack_t) == 24;
#assert size_of(pthread_attr_t) == 64;
#assert size_of(pthread_mutex_t) == 64 && align_of(pthread_mutex_t) == 8;
#assert size_of(pthread_mutexattr_t) == 16;
#assert size_of(pthread_cond_t) == 48 && align_of(pthread_cond_t) == 8;
#assert size_of(pthread_condattr_t) == 16;
#assert size_of(pthread_rwlock_t) == 200;
#assert size_of(pthread_once_t) == 16;
