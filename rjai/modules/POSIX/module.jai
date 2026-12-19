// POSIX declarations common to the supported 64-bit Unix targets come first.
// Platform-specific declarations follow. Strings crossing this
// boundary are caller-owned NUL-terminated buffers; ownership of returned
// storage follows the corresponding C API.

// Use the default instance for target-facing types. Only cross-compilation
// services pass the host tags explicitly for their private native calls.
#scope_module
#module_parameters(platform_os := OS, platform_cpu := CPU);

#if (platform_os != .LINUX && platform_os != .MACOS) || (platform_cpu != .X64 && platform_cpu != .ARM64) {
    #load "requires_unix.jai";
}

#scope_export;

// --- Scalar typedefs ---------------------------------------------------------

size_t     :: u64;
ssize_t    :: s64;
ptrdiff_t  :: s64;
intptr_t   :: s64;
uintptr_t  :: u64;
off_t      :: s64;
time_t     :: s64;
useconds_t :: u32;
pid_t      :: s32;
uid_t      :: u32;
gid_t      :: u32;
ino_t      :: u64;
blkcnt_t   :: s64;
socklen_t  :: u32;
rlim_t     :: u64;

STDIN_FILENO  :: 0;
STDOUT_FILENO :: 1;
STDERR_FILENO :: 2;

// --- errno -------------------------------------------------------------------

// The error code is a signed C int with its own Jai type identity.
OS_Error_Code :: #type,isa s32;

// Read the current thread's integer slot and return a nominal error code.
errno :: () -> OS_Error_Code #no_context { return cast(OS_Error_Code) __errno_location().*; }
strerror :: (__errnum: s32) -> *u8 #foreign libc;

EPERM        :: 1;
ENOENT       :: 2;
ESRCH        :: 3;
EINTR        :: 4;
EIO          :: 5;
E2BIG        :: 7;
EBADF        :: 9;
ECHILD       :: 10;
EWOULDBLOCK  :: EAGAIN;
ENOMEM       :: 12;
EACCES       :: 13;
EFAULT       :: 14;
EBUSY        :: 16;
EEXIST       :: 17;
EXDEV        :: 18;
ENOTDIR      :: 20;
EISDIR       :: 21;
EINVAL       :: 22;
ENFILE       :: 23;
EMFILE       :: 24;
ENOSPC       :: 28;
ESPIPE       :: 29;
EROFS        :: 30;
EPIPE        :: 32;
ERANGE       :: 34;

// --- File descriptors: fcntl.h, unistd.h, poll.h -------------------------------

O_ACCMODE   :: 0x3;
O_RDONLY    :: 0;
O_WRONLY    :: 1;
O_RDWR      :: 2;

F_GETFD :: 1;
F_SETFD :: 2;
F_GETFL :: 3;
F_SETFL :: 4;
FD_CLOEXEC :: 1;

SEEK_SET :: 0;
SEEK_CUR :: 1;
SEEK_END :: 2;

F_OK :: 0;
X_OK :: 1;
W_OK :: 2;
R_OK :: 4;

winsize :: struct {
    ws_row, ws_col: u16;
    ws_xpixel, ws_ypixel: u16;
}

open  :: (__file: *u8, __oflag: s32, __args: ..Any) -> s32 #foreign libc;
close :: (__fd: s32) -> s32 #foreign libc;
read  :: (__fd: s32, __buf: *void, __nbytes: size_t) -> ssize_t #foreign libc;
write :: (__fd: s32, __buf: *void, __n: size_t) -> ssize_t #foreign libc;
pread :: (__fd: s32, __buf: *void, __nbytes: size_t, __offset: off_t) -> ssize_t #foreign libc;
pwrite :: (__fd: s32, __buf: *void, __n: size_t, __offset: off_t) -> ssize_t #foreign libc;
lseek :: (__fd: s32, __offset: off_t, __whence: s32) -> off_t #foreign libc;
fcntl :: (__fd: s32, __cmd: s32, __args: ..Any) -> s32 #foreign libc;
ioctl :: (__fd: s32, __request: u64, __args: ..Any) -> s32 #foreign libc;
dup   :: (__fd: s32) -> s32 #foreign libc;
dup2  :: (__fd: s32, __fd2: s32) -> s32 #foreign libc;
pipe  :: (__pipedes: *[2] s32) -> s32 #foreign libc;
fsync :: (__fd: s32) -> s32 #foreign libc;
ftruncate :: (__fd: s32, __length: off_t) -> s32 #foreign libc;
truncate  :: (__file: *u8, __length: off_t) -> s32 #foreign libc;
isatty :: (__fd: s32) -> s32 #foreign libc;

POLLIN     :: 0x001;
POLLPRI    :: 0x002;
POLLOUT    :: 0x004;
POLLERR    :: 0x008;
POLLHUP    :: 0x010;
POLLNVAL   :: 0x020;
POLLRDNORM :: 0x040;
POLLRDBAND :: 0x080;

pollfd :: struct {
    fd: s32;
    events: s16;
    revents: s16;
}

poll :: (__fds: *pollfd, __nfds: nfds_t, __timeout: s32) -> s32 #foreign libc;

// AF_UNIX descriptor passing.
AF_UNIX :: 1;
SOCK_STREAM :: 1;

socket :: (__domain: s32, __type: s32, __protocol: s32) -> s32 #foreign libc;
bind :: (__fd: s32, __addr: *void, __len: socklen_t) -> s32 #foreign libc;
connect :: (__fd: s32, __addr: *void, __len: socklen_t) -> s32 #foreign libc;
listen :: (__fd: s32, __backlog: s32) -> s32 #foreign libc;
getsockopt :: (__fd: s32, __level: s32, __optname: s32, __optval: *void, __optlen: *socklen_t) -> s32 #foreign libc;
sendmsg :: (__fd: s32, __message: *msghdr, __flags: s32) -> ssize_t #foreign libc;
recvmsg :: (__fd: s32, __message: *msghdr, __flags: s32) -> ssize_t #foreign libc;

timeval :: struct {
    tv_sec: time_t;
    tv_usec: suseconds_t;
}

#if platform_os == .MACOS && platform_cpu == .X64 {
    select :: (__nfds: s32, __readfds: *fd_set, __writefds: *fd_set, __exceptfds: *fd_set, __timeout: *timeval) -> s32 #foreign libc "select$1050";
} else {
    select :: (__nfds: s32, __readfds: *fd_set, __writefds: *fd_set, __exceptfds: *fd_set, __timeout: *timeval) -> s32 #foreign libc;
}

// FD_ZERO operates on the target fd_set layout.
FD_ZERO :: (fdsetp: *fd_set) #no_context {
    for * fdsetp.fds_bits it.* = 0;
}

// --- Files and directories: sys/stat.h, dirent.h -------------------------------

S_IFMT  :: 0xF000;
S_IFREG :: 0x8000;
S_IFDIR :: 0x4000;
S_IFBLK :: 0x6000;
S_IFCHR :: 0x2000;
S_IFIFO :: 0x1000;
S_IFLNK :: 0xA000;
S_IFSOCK :: 0xC000;

// glibc defines S_ISREG as a macro.
S_ISREG :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFREG; }
// glibc defines S_ISDIR as a macro.
S_ISDIR :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFDIR; }
// glibc defines S_ISBLK as a macro.
S_ISBLK :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFBLK; }
// glibc defines S_ISCHR as a macro.
S_ISCHR :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFCHR; }
// glibc defines S_ISFIFO as a macro.
S_ISFIFO :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFIFO; }
// glibc defines S_ISLNK as a macro.
S_ISLNK :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFLNK; }
// glibc defines S_ISSOCK as a macro.
S_ISSOCK :: (mode: u32) -> bool #no_context { return (mode & S_IFMT) == S_IFSOCK; }

chmod    :: (__file: *u8, __mode: mode_t) -> s32 #foreign libc;
fchmod   :: (__fd: s32, __mode: mode_t) -> s32 #foreign libc;
access   :: (__name: *u8, __type: s32) -> s32 #foreign libc;
mkdir    :: (__path: *u8, __mode: mode_t) -> s32 #foreign libc;
rmdir    :: (__path: *u8) -> s32 #foreign libc;
unlink   :: (__name: *u8) -> s32 #foreign libc;
rename   :: (__old: *u8, __new: *u8) -> s32 #foreign libc;
symlink  :: (__from: *u8, __to: *u8) -> s32 #foreign libc;
readlink :: (__path: *u8, __buf: *u8, __len: size_t) -> ssize_t #foreign libc;
mkstemp  :: (__template: *u8) -> s32 #foreign libc;
chdir    :: (__path: *u8) -> s32 #foreign libc;
getcwd   :: (__buf: *u8, __size: size_t) -> *u8 #foreign libc;
getlogin_r :: (__name: *u8, __name_len: size_t) -> s32 #foreign libc;
_remove  :: (__filename: *u8) -> s32 #foreign libc "remove";

DT_UNKNOWN :: 0;
DT_DIR     :: 4;
DT_REG     :: 8;
DT_LNK     :: 10;

// Opaque directory stream; readdir returns storage borrowed from the stream.
DIR :: struct {}

closedir :: (__dirp: *DIR) -> s32 #foreign libc;

// --- Memory: sys/mman.h, string.h -------------------------------------------------

// Allocation and virtual memory.
// POSIX.free releases libc-owned allocations; use Basic.free for memory
// returned by Jai allocators.
malloc  :: (__size: size_t) -> *void #foreign libc;
calloc  :: (__nmemb: size_t, __size: size_t) -> *void #foreign libc;
realloc :: (__ptr: *void, __size: size_t) -> *void #foreign libc;
free    :: (__ptr: *void) #foreign libc;

PROT_NONE  :: 0x0;
PROT_READ  :: 0x1;
PROT_WRITE :: 0x2;
PROT_EXEC  :: 0x4;

MAP_SHARED    :: 0x01;
MAP_PRIVATE   :: 0x02;
MAP_FIXED     :: 0x10;

mmap     :: (__addr: *void, __len: size_t, __prot: s32, __flags: s32, __fd: s32, __offset: off_t) -> *void #foreign libc;
munmap   :: (__addr: *void, __len: size_t) -> s32 #foreign libc;
mprotect :: (__addr: *void, __len: size_t, __prot: s32) -> s32 #foreign libc;
msync    :: (__addr: *void, __len: size_t, __flags: s32) -> s32 #foreign libc;
madvise  :: (__addr: *void, __len: size_t, __advice: s32) -> s32 #foreign libc;
MADV_NORMAL :: 0;
MADV_RANDOM :: 1;
MADV_SEQUENTIAL :: 2;
MADV_WILLNEED :: 3;
MADV_DONTNEED :: 4;
memcmp   :: (__s1: *void, __s2: *void, __n: size_t) -> s32 #foreign libc;
shm_unlink :: (__name: *u8) -> s32 #foreign libc;

// --- Processes: unistd.h, sys/wait.h, sys/resource.h, sys/utsname.h, pwd.h ------------

WNOHANG   :: 1;
WUNTRACED :: 2;

// glibc defines WEXITSTATUS as a macro.
WEXITSTATUS :: (status: s32) -> s32 #no_context { return (status & 0xff00) >> 8; }
// glibc defines WTERMSIG as a macro.
WTERMSIG    :: (status: s32) -> s32 #no_context { return status & 0x7f; }
// glibc defines WIFEXITED as a macro.
WIFEXITED   :: (status: s32) -> bool #no_context { return WTERMSIG(status) == 0; }
// glibc defines WIFSIGNALED as a macro.
WIFSIGNALED :: (status: s32) -> bool #no_context { signal := WTERMSIG(status); return signal != 0 && signal != 0x7f; }

fork    :: () -> pid_t #foreign libc;
execv   :: (__path: *u8, __argv: **u8) -> s32 #foreign libc;
execvp  :: (__file: *u8, __argv: **u8) -> s32 #foreign libc;
execve  :: (__path: *u8, __argv: **u8, __envp: **u8) -> s32 #foreign libc;
waitpid :: (__pid: pid_t, __stat_loc: *s32, __options: s32) -> pid_t #foreign libc;
_exit   :: (__status: s32) #foreign libc;
getpid  :: () -> pid_t #foreign libc;
getppid :: () -> pid_t #foreign libc;
getuid  :: () -> uid_t #foreign libc;
geteuid :: () -> uid_t #foreign libc;
getgid  :: () -> gid_t #foreign libc;
getegid :: () -> gid_t #foreign libc;
kill    :: (__pid: pid_t, __sig: s32) -> s32 #foreign libc;
raise   :: (__sig: s32) -> s32 #foreign libc;
alarm   :: (__seconds: u32) -> u32 #foreign libc;
pause   :: () -> s32 #foreign libc;

getenv   :: (__name: *u8) -> *u8 #foreign libc;
setenv   :: (__name: *u8, __value: *u8, __replace: s32) -> s32 #foreign libc;
unsetenv :: (__name: *u8) -> s32 #foreign libc;
system   :: (__command: *u8) -> s32 #foreign libc;

getpagesize :: () -> s32 #foreign libc;

rlimit :: struct {
    rlim_cur: rlim_t;
    rlim_max: rlim_t;
}

getrlimit :: (__resource: s32, __rlimits: *rlimit) -> s32 #foreign libc;
setrlimit :: (__resource: s32, __rlimits: *rlimit) -> s32 #foreign libc;

uname :: (__name: *utsname) -> s32 #foreign libc;

getpwuid :: (__uid: uid_t) -> *passwd #foreign libc;

// --- Dynamic loading: dlfcn.h ----------------------------------------------------

RTLD_LAZY   :: 1;
RTLD_NOW    :: 2;

dlopen  :: (__file: *u8, __mode: s32) -> *void #foreign libc;
dlsym   :: (__handle: *void, __name: *u8) -> *void #foreign libc;
dlerror :: () -> *u8 #foreign libc;
dlclose :: (__handle: *void) -> s32 #foreign libc;

Dl_info :: struct {
    dli_fname: *u8;
    dli_fbase: *void;
    dli_sname: *u8;
    dli_saddr: *void;
}

dladdr :: (__address: *void, __info: *Dl_info) -> s32 #foreign libc;

// --- Time: time.h ----------------------------------------------------------------

timespec :: struct {
    tv_sec: time_t;
    tv_nsec: s64;
}

tm :: struct {
    tm_sec: s32;
    tm_min: s32;
    tm_hour: s32;
    tm_mday: s32;
    tm_mon: s32;
    tm_year: s32;
    tm_wday: s32;
    tm_yday: s32;
    tm_isdst: s32;
    tm_gmtoff: s64;
    tm_zone: *u8;
}

clock_gettime :: (__clock_id: clockid_t, __tp: *timespec) -> s32 #foreign libc;
nanosleep     :: (__requested_time: *timespec, __remaining: *timespec) -> s32 #foreign libc;
usleep        :: (__useconds: useconds_t) -> s32 #foreign libc;
sleep         :: (__seconds: u32) -> u32 #foreign libc;
time          :: (__timer: *time_t) -> time_t #foreign libc;
gmtime        :: (__timer: *time_t) -> *tm #foreign libc;
localtime     :: (__timer: *time_t) -> *tm #foreign libc;
localtime_r   :: (__timer: *time_t, __tp: *tm) -> *tm #foreign libc;
gmtime_r      :: (__timer: *time_t, __tp: *tm) -> *tm #foreign libc;
mktime        :: (__tp: *tm) -> time_t #foreign libc;
timegm        :: (__tp: *tm) -> time_t #foreign libc;

// --- Signals: signal.h -------------------------------------------------------------

sig_atomic_t :: s32;

sigval_t :: union {
    sival_int: s32;
    sival_ptr: *void;
}

Signal_Handler  :: #type (signal: s32) #c_call #no_context;
Signal_Info_Handler :: #type (signal: s32, info: *siginfo_t, context: *void) #c_call #no_context;

// Both callback names designate the same storage.
Signal_Action_Handler :: union {
    sa_handler: Signal_Handler;
    sa_sigaction: Signal_Info_Handler;
}

SIG_DFL :: cast(Signal_Handler) null;
SIG_IGN :: cast,force(Signal_Handler) cast(intptr_t) 1;
SIG_ERR :: cast,force(Signal_Handler) cast(intptr_t) -1;

signal      :: (__sig: s32, __handler: Signal_Handler) -> Signal_Handler #foreign libc;
sigaction   :: (__sig: s32, __act: *sigaction_t, __oact: *sigaction_t) -> s32 #foreign libc;
sigemptyset :: (__set: *sigset_t) -> s32 #foreign libc;
sigfillset  :: (__set: *sigset_t) -> s32 #foreign libc;
sigaddset   :: (__set: *sigset_t, __signo: s32) -> s32 #foreign libc;
sigdelset   :: (__set: *sigset_t, __signo: s32) -> s32 #foreign libc;
sigismember :: (__set: *sigset_t, __signo: s32) -> s32 #foreign libc;
sigprocmask :: (__how: s32, __set: *sigset_t, __oset: *sigset_t) -> s32 #foreign libc;

sigaltstack :: (__ss: *stack_t, __oss: *stack_t) -> s32 #foreign libc;

// --- Threads: pthread.h, sched.h ---------------------------------------------------

pthread_create  :: (__newthread: *pthread_t, __attr: *pthread_attr_t, __start_routine: #type (arg: *void) -> *void #c_call, __arg: *void) -> s32 #foreign libc;
pthread_once    :: (__once_control: *pthread_once_t, __init_routine: #type () #c_call #no_context) -> s32 #foreign libc;
pthread_join    :: (__th: pthread_t, __thread_return: **void) -> s32 #foreign libc;
pthread_detach  :: (__th: pthread_t) -> s32 #foreign libc;
pthread_cancel  :: (__th: pthread_t) -> s32 #foreign libc;
pthread_testcancel :: () #foreign libc;
pthread_exit    :: (__retval: *void) #foreign libc;
pthread_self    :: () -> pthread_t #foreign libc;
pthread_equal   :: (__thread1: pthread_t, __thread2: pthread_t) -> s32 #foreign libc;
pthread_getname_np :: (__target_thread: pthread_t, __buf: *u8, __buflen: size_t) -> s32 #foreign libc;

pthread_attr_init            :: (__attr: *pthread_attr_t) -> s32 #foreign libc;
pthread_attr_destroy         :: (__attr: *pthread_attr_t) -> s32 #foreign libc;
pthread_attr_setinheritsched :: (__attr: *pthread_attr_t, __inherit: s32) -> s32 #foreign libc;
pthread_attr_setstacksize    :: (__attr: *pthread_attr_t, __stacksize: size_t) -> s32 #foreign libc;
pthread_attr_setdetachstate  :: (__attr: *pthread_attr_t, __detachstate: s32) -> s32 #foreign libc;

pthread_mutex_init    :: (__mutex: *pthread_mutex_t, __mutexattr: *pthread_mutexattr_t) -> s32 #foreign libc;
pthread_mutex_destroy :: (__mutex: *pthread_mutex_t) -> s32 #foreign libc;
pthread_mutex_lock    :: (__mutex: *pthread_mutex_t) -> s32 #foreign libc;
pthread_mutex_trylock :: (__mutex: *pthread_mutex_t) -> s32 #foreign libc;
pthread_mutex_unlock  :: (__mutex: *pthread_mutex_t) -> s32 #foreign libc;

pthread_mutexattr_init        :: (__attr: *pthread_mutexattr_t) -> s32 #foreign libc;
pthread_mutexattr_destroy     :: (__attr: *pthread_mutexattr_t) -> s32 #foreign libc;
pthread_mutexattr_settype     :: (__attr: *pthread_mutexattr_t, __kind: s32) -> s32 #foreign libc;
pthread_mutexattr_setprotocol :: (__attr: *pthread_mutexattr_t, __protocol: s32) -> s32 #foreign libc;

pthread_cond_init      :: (__cond: *pthread_cond_t, __cond_attr: *pthread_condattr_t) -> s32 #foreign libc;
pthread_cond_destroy   :: (__cond: *pthread_cond_t) -> s32 #foreign libc;
pthread_cond_wait      :: (__cond: *pthread_cond_t, __mutex: *pthread_mutex_t) -> s32 #foreign libc;
pthread_cond_timedwait :: (__cond: *pthread_cond_t, __mutex: *pthread_mutex_t, __abstime: *timespec) -> s32 #foreign libc;
pthread_cond_signal    :: (__cond: *pthread_cond_t) -> s32 #foreign libc;
pthread_cond_broadcast :: (__cond: *pthread_cond_t) -> s32 #foreign libc;

pthread_key_create  :: (__key: *pthread_key_t, __destr_function: #type (arg: *void) #c_call) -> s32 #foreign libc;
pthread_key_delete  :: (__key: pthread_key_t) -> s32 #foreign libc;
pthread_getspecific :: (__key: pthread_key_t) -> *void #foreign libc;
pthread_setspecific :: (__key: pthread_key_t, __pointer: *void) -> s32 #foreign libc;

pthread_sigmask :: (__how: s32, __newmask: *sigset_t, __oldmask: *sigset_t) -> s32 #foreign libc;
sched_yield :: () -> s32 #foreign libc;

// --- Scatter-gather buffers: sys/uio.h -------------------------------------------

iovec :: struct {
    iov_base: *void;
    iov_len: size_t;
}

readv            :: (__fd: s32, __iovec: *iovec, __count: s32) -> ssize_t #foreign libc;
writev           :: (__fd: s32, __iovec: *iovec, __count: s32) -> ssize_t #foreign libc;
preadv           :: (__fd: s32, __iovec: *iovec, __count: s32, __offset: off_t) -> ssize_t #foreign libc;
pwritev          :: (__fd: s32, __iovec: *iovec, __count: s32, __offset: off_t) -> ssize_t #foreign libc;

// --- stdio.h ---------------------------------------------------------------------

// Opaque libc stream, shared with File.handle.
_IO_FILE :: struct {}
FILE :: _IO_FILE;

fclose  :: (__stream: *FILE) -> s32 #foreign libc;
tmpfile :: () -> *FILE #foreign libc;
fread   :: (__ptr: *void, __size: size_t, __n: size_t, __stream: *FILE) -> size_t #foreign libc;
fwrite  :: (__ptr: *void, __size: size_t, __n: size_t, __stream: *FILE) -> size_t #foreign libc;
getchar :: () -> s32 #foreign libc;
fseek   :: (__stream: *FILE, __off: off_t, __whence: s32) -> s32 #foreign libc;
ftell   :: (__stream: *FILE) -> off_t #foreign libc;
fseeko  :: (__stream: *FILE, __off: off_t, __whence: s32) -> s32 #foreign libc;
ftello  :: (__stream: *FILE) -> off_t #foreign libc;
getdelim :: (__lineptr: **u8, __n: *size_t, __delimiter: s32, __stream: *FILE) -> ssize_t #foreign libc;
getline  :: (__lineptr: **u8, __n: *size_t, __stream: *FILE) -> ssize_t #foreign libc;
ttyname  :: (__fd: s32) -> *u8 #foreign libc;

fileno :: (__stream: *FILE) -> s32 #foreign libc;

// These records have the same size on both platforms.
#assert size_of(pollfd) == 8;
#assert size_of(fd_set) == 128;
#assert size_of(timeval) == 16;
#assert size_of(iovec) == 16;

// --- Platform ABI and extensions --------------------------------------------------

#scope_file
pthread_attr_size :: ifx platform_cpu == .ARM64 then 64 else 56;
pthread_mutex_size :: ifx platform_cpu == .ARM64 then 48 else 40;
pthread_mutexattr_size :: ifx platform_cpu == .ARM64 then 8 else 4;
pthread_condattr_size :: ifx platform_cpu == .ARM64 then 8 else 4;
pthread_barrierattr_size :: ifx platform_cpu == .ARM64 then 8 else 4;
#scope_export

#if platform_os == .MACOS {
    #load "darwin.jai";
} else {
libc :: #system_library "libc";

off64_t    :: s64;
clock_t    :: s64;
suseconds_t :: s64;
mode_t     :: u32;
dev_t      :: u64;

#if platform_cpu == .ARM64 {
    nlink_t   :: u32;
    blksize_t :: s32;
} else {
    nlink_t   :: u64;
    blksize_t :: s64;
}

nfds_t     :: u64;

__errno_location :: () -> *s32 #foreign libc;

// XSI writes to the caller's buffer and returns status. The unprefixed
// glibc symbol instead returns a pointer, possibly outside that buffer.
strerror_r :: (__errnum: s32, __buf: *u8, __buflen: size_t) -> s32 #foreign libc "__xpg_strerror_r";

EAGAIN       :: 11;
EDEADLK      :: 35;
ENAMETOOLONG :: 36;
ENOSYS       :: 38;
ENOTEMPTY    :: 39;
ELOOP        :: 40;
EOVERFLOW    :: 75;
EOPNOTSUPP   :: 95;
EADDRINUSE   :: 98;
ECONNRESET   :: 104;
ENOTCONN     :: 107;
ETIMEDOUT    :: 110;
ECONNREFUSED :: 111;
EINPROGRESS  :: 115;
ECANCELED    :: 125;

O_CREAT     :: 0x40;
O_EXCL      :: 0x80;
O_NOCTTY    :: 0x100;
O_TRUNC     :: 0x200;
O_APPEND    :: 0x400;
O_NONBLOCK  :: 0x800;
O_DSYNC     :: 0x1000;
O_ASYNC     :: 0x2000;
// glibc defines O_LARGEFILE as 0 on every 64-bit Linux target; the kernel's
// own bit is implied there, so the kernel value is not the header contract.
O_LARGEFILE :: 0;
#if platform_cpu == .ARM64 {
    O_DIRECT    :: 0x10000;
    O_DIRECTORY :: 0x4000;
    O_NOFOLLOW  :: 0x8000;
} else {
    O_DIRECT    :: 0x4000;
    O_DIRECTORY :: 0x10000;
    O_NOFOLLOW  :: 0x20000;
}
O_NOATIME   :: 0x40000;
O_CLOEXEC   :: 0x80000;
O_SYNC      :: 0x101000;
O_PATH      :: 0x200000;
O_TMPFILE   :: 0x400000 | O_DIRECTORY;
O_NDELAY    :: O_NONBLOCK;
O_FSYNC     :: O_SYNC;
O_RSYNC     :: O_SYNC;

F_DUPFD_CLOEXEC :: 1030;

AT_FDCWD              :: -100;
AT_SYMLINK_NOFOLLOW   :: 0x100;
AT_REMOVEDIR          :: 0x200;
AT_EMPTY_PATH         :: 0x1000;
AT_STATX_SYNC_AS_STAT :: 0x0;

// <sys/ioctl.h>: pass a pointer to winsize for both requests.
TIOCGWINSZ :: 0x5413;
TIOCSWINSZ :: 0x5414;

pipe2 :: (__pipedes: *[2] s32, __flags: s32) -> s32 #foreign libc;

POLLWRNORM :: 0x100;
POLLWRBAND :: 0x200;
POLLMSG    :: 0x400;
POLLREMOVE :: 0x1000;
POLLRDHUP  :: 0x2000;

SOCK_NONBLOCK :: O_NONBLOCK;
SOCK_CLOEXEC :: O_CLOEXEC;
SOL_SOCKET :: 1;
SO_PEERCRED :: 17;
SO_ERROR :: 4;
SCM_RIGHTS :: 1;
MSG_DONTWAIT :: 0x40;
MSG_PEEK :: 0x2;
MSG_NOSIGNAL :: 0x4000;
MSG_CMSG_CLOEXEC :: 0x40000000;
MSG_CTRUNC :: 0x8;

sockaddr_un :: struct {
    sun_family: u16;
    sun_path: [108] u8;
}

msghdr :: struct {
    msg_name: *void;
    msg_namelen: socklen_t;
    msg_iov: *iovec;
    msg_iovlen: size_t;
    msg_control: *void;
    msg_controllen: size_t;
    msg_flags: s32;
}

cmsghdr :: struct {
    cmsg_len: size_t;
    cmsg_level: s32;
    cmsg_type: s32;
}

ucred :: struct {
    pid: pid_t;
    uid: uid_t;
    gid: gid_t;
}

accept4 :: (__fd: s32, __addr: *void, __addr_len: *socklen_t, __flags: s32) -> s32 #foreign libc;

memfd_create :: (__name: *u8, __flags: u32) -> s32 #foreign libc;

#assert size_of(sockaddr_un) == 110;
#assert size_of(msghdr) == 56;
#assert size_of(cmsghdr) == 16;
#assert size_of(ucred) == 12;

// select(2) and its fd_set macros.
fd_set :: struct {
    fds_bits: [16] s64;
}

// glibc defines FD_SET as a macro.
FD_SET :: (fd: s32, fdsetp: *fd_set) #no_context {
    fdsetp.fds_bits[fd / 64] |= (cast(s64) 1) << (fd % 64);
}

// glibc defines FD_CLR as a macro.
FD_CLR :: (fd: s32, fdsetp: *fd_set) #no_context {
    fdsetp.fds_bits[fd / 64] &= ~((cast(s64) 1) << (fd % 64));
}

// glibc defines FD_ISSET as a macro.
FD_ISSET :: (fd: s32, fdsetp: *fd_set) -> bool #no_context {
    return (fdsetp.fds_bits[fd / 64] & ((cast(s64) 1) << (fd % 64))) != 0;
}

// Linux event and timer descriptors.
EFD_SEMAPHORE :: 1;
EFD_NONBLOCK  :: 0x800;
EFD_CLOEXEC   :: 0x80000;

TFD_TIMER_ABSTIME :: 1;
TFD_NONBLOCK      :: 0x800;
TFD_CLOEXEC       :: 0x80000;

eventfd :: (__count: u32, __flags: s32) -> s32 #foreign libc;
eventfd_t :: u64;
eventfd_read :: (__fd: s32, __value: *eventfd_t) -> s32 #foreign libc;
eventfd_write :: (__fd: s32, __value: eventfd_t) -> s32 #foreign libc;

#if platform_cpu == .ARM64 {
    // glibc sysdeps/unix/sysv/linux/bits/struct_stat.h: AArch64 uses the
    // generic LP64 layout, including 32-bit link-count and block-size fields.
    stat_t :: struct {
        st_dev: dev_t;
        st_ino: ino_t;
        st_mode: mode_t;
        st_nlink: nlink_t;
        st_uid: uid_t;
        st_gid: gid_t;
        st_rdev: dev_t;
        __pad1: dev_t;
        st_size: off_t;
        st_blksize: blksize_t;
        __pad2: s32;
        st_blocks: blkcnt_t;
        st_atim: timespec;
        st_mtim: timespec;
        st_ctim: timespec;
        __glibc_reserved: [2] s32;
    }
} else {
    // glibc's x86-64 struct stat is 144 bytes; stat writes all of it.
    stat_t :: struct {
        st_dev: dev_t;
        st_ino: ino_t;
        st_nlink: nlink_t;
        st_mode: mode_t;
        st_uid: uid_t;
        st_gid: gid_t;
        __pad0: s32;
        st_rdev: dev_t;
        st_size: off_t;
        st_blksize: blksize_t;
        st_blocks: blkcnt_t;
        st_atim: timespec;
        st_mtim: timespec;
        st_ctim: timespec;
        __glibc_reserved: [3] s64;
    }
}

stat  :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc;
lstat :: (__file: *u8, __buf: *stat_t) -> s32 #foreign libc;
fstat :: (__fd: s32, __buf: *stat_t) -> s32 #foreign libc;

STATX_TYPE        :: 0x1;
STATX_MODE        :: 0x2;
STATX_NLINK       :: 0x4;
STATX_UID         :: 0x8;
STATX_GID         :: 0x10;
STATX_ATIME       :: 0x20;
STATX_MTIME       :: 0x40;
STATX_CTIME       :: 0x80;
STATX_INO         :: 0x100;
STATX_SIZE        :: 0x200;
STATX_BLOCKS      :: 0x400;
STATX_BASIC_STATS :: 0x7ff;
STATX_BTIME       :: 0x800;

statx_timestamp :: struct {
    tv_sec: s64;
    tv_nsec: u32;
    __reserved: s32;
}

statx_t :: struct {
    stx_mask: u32;
    stx_blksize: u32;
    stx_attributes: u64;
    stx_nlink: u32;
    stx_uid: u32;
    stx_gid: u32;
    stx_mode: u16;
    __spare0: u16;
    stx_ino: u64;
    stx_size: u64;
    stx_blocks: u64;
    stx_attributes_mask: u64;
    stx_atime: statx_timestamp;
    stx_btime: statx_timestamp;
    stx_ctime: statx_timestamp;
    stx_mtime: statx_timestamp;
    stx_rdev_major: u32;
    stx_rdev_minor: u32;
    stx_dev_major: u32;
    stx_dev_minor: u32;
    __spare2: [14] u64;
}

statx :: (__dirfd: s32, __path: *u8, __flags: s32, __mask: u32, __buf: *statx_t) -> s32 #foreign libc;

// The longest path, NUL included, that the kernel accepts.
PATH_MAX :: 4096;

realpath :: (__name: *u8, __resolved: *u8) -> *u8 #foreign libc;

dirent :: struct {
    d_ino: ino_t;
    d_off: off_t;
    d_reclen: u16;
    d_type: u8;
    d_name: [256] u8;
}

opendir  :: (__name: *u8) -> *DIR #foreign libc;
readdir  :: (__dirp: *DIR) -> *dirent #foreign libc;

// Memory mapping
#if platform_cpu == .ARM64 {
    PROT_BTI :: 0x10;
    PROT_MTE :: 0x20;
}
PROT_GROWSDOWN :: 0x01000000;
PROT_GROWSUP   :: 0x02000000;

MAP_ANONYMOUS :: 0x20;
MAP_POPULATE  :: 0x8000;
MAP_FAILED    :: cast(*void) -1;
MAP_TYPE      :: 0x0F;
MAP_FILE      :: 0x00;
#if platform_cpu == .X64 {
    MAP_32BIT   :: 0x40;
    MAP_ABOVE4G :: 0x80;
}
MAP_DROPPABLE :: 0x08;
MAP_GROWSDOWN :: 0x100;
MAP_DENYWRITE :: 0x800;
MAP_EXECUTABLE :: 0x1000;
MAP_LOCKED :: 0x2000;
MAP_NORESERVE :: 0x4000;
MAP_NONBLOCK :: 0x10000;
MAP_STACK :: 0x20000;
MAP_HUGETLB :: 0x40000;
MAP_SHARED_VALIDATE :: 0x03;
MAP_SYNC :: 0x80000;
MAP_FIXED_NOREPLACE :: 0x100000;
MAP_HUGE_SHIFT :: 26;
MAP_HUGE_MASK :: 0x3f;
MAP_HUGE_16KB :: (14 << MAP_HUGE_SHIFT);
MAP_HUGE_64KB :: (16 << MAP_HUGE_SHIFT);
MAP_HUGE_256KB :: (18 << MAP_HUGE_SHIFT);
MAP_HUGE_512KB :: (19 << MAP_HUGE_SHIFT);
MAP_HUGE_1MB :: (20 << MAP_HUGE_SHIFT);
MAP_HUGE_2MB :: (21 << MAP_HUGE_SHIFT);
MAP_HUGE_8MB :: (23 << MAP_HUGE_SHIFT);
MAP_HUGE_16MB :: (24 << MAP_HUGE_SHIFT);
MAP_HUGE_32MB :: (25 << MAP_HUGE_SHIFT);
MAP_HUGE_256MB :: (28 << MAP_HUGE_SHIFT);
MAP_HUGE_512MB :: (29 << MAP_HUGE_SHIFT);
MAP_HUGE_1GB :: (30 << MAP_HUGE_SHIFT);
MAP_HUGE_2GB :: (31 << MAP_HUGE_SHIFT);
MAP_HUGE_16GB :: cast(u32) 0x88000000;
// glibc aliases MAP_ANON to MAP_ANONYMOUS.
MAP_ANON :: MAP_ANONYMOUS;

MADV_FREE :: 8;
MADV_REMOVE :: 9;
MADV_DONTFORK :: 10;
MADV_DOFORK :: 11;
MADV_MERGEABLE :: 12;
MADV_UNMERGEABLE :: 13;
MADV_HUGEPAGE :: 14;
MADV_NOHUGEPAGE :: 15;
MADV_DONTDUMP :: 16;
MADV_DODUMP :: 17;
MADV_WIPEONFORK :: 18;
MADV_KEEPONFORK :: 19;
MADV_COLD :: 20;
MADV_PAGEOUT :: 21;
MADV_POPULATE_READ :: 22;
MADV_POPULATE_WRITE :: 23;
MADV_DONTNEED_LOCKED :: 24;
MADV_COLLAPSE :: 25;
MADV_HWPOISON :: 100;
MADV_GUARD_INSTALL :: 102;
MADV_GUARD_REMOVE :: 103;

shm_open   :: (__name: *u8, __oflag: s32, __mode: mode_t) -> s32 #foreign libc;

// sys/prctl.h: the arguments after the option are unsigned longs.
PR_SET_PDEATHSIG :: 1;
prctl :: (__option: s32, __args: ..Any) -> s32 #foreign libc;

#load "sysconf.jai";

RLIMIT_CPU     :: 0;
RLIMIT_FSIZE   :: 1;
RLIMIT_DATA    :: 2;
RLIMIT_STACK  :: 3;
RLIMIT_CORE   :: 4;
RLIMIT_RSS     :: 5;
RLIMIT_NPROC   :: 6;
RLIMIT_NOFILE :: 7;
RLIMIT_MEMLOCK :: 8;
RLIMIT_AS      :: 9;
RLIMIT_LOCKS   :: 10;
RLIMIT_SIGPENDING :: 11;
RLIMIT_MSGQUEUE :: 12;
RLIMIT_NICE    :: 13;
RLIMIT_RTPRIO  :: 14;
RLIMIT_RTTIME  :: 15;
RLIMIT_NLIMITS :: 16;
// glibc aliases RLIMIT_OFILE to RLIMIT_NOFILE.
RLIMIT_OFILE :: RLIMIT_NOFILE;

RLIM_INFINITY  :: cast(rlim_t) 0xffffffffffffffff;
RLIM_SAVED_CUR :: RLIM_INFINITY;
RLIM_SAVED_MAX :: RLIM_INFINITY;
RLIM_NLIMITS :: RLIMIT_NLIMITS;

utsname :: struct {
    sysname: [65] u8;
    nodename: [65] u8;
    release: [65] u8;
    version: [65] u8;
    machine: [65] u8;
    domainname: [65] u8;
}

passwd :: struct {
    pw_name: *u8;
    pw_passwd: *u8;
    pw_uid: uid_t;
    pw_gid: gid_t;
    pw_gecos: *u8;
    pw_dir: *u8;
    pw_shell: *u8;
}

RTLD_GLOBAL :: 0x100;
RTLD_LOCAL  :: 0;

clockid_t :: enum s32 {
    CLOCK_REALTIME;
    CLOCK_MONOTONIC;
    CLOCK_PROCESS_CPUTIME_ID;
    CLOCK_THREAD_CPUTIME_ID;
    CLOCK_MONOTONIC_RAW;
    CLOCK_REALTIME_COARSE;
    CLOCK_MONOTONIC_COARSE;
    CLOCK_BOOTTIME;
    CLOCK_REALTIME_ALARM :: 8;
    CLOCK_BOOTTIME_ALARM :: 9;
    CLOCK_TAI :: 11;
}

itimerspec :: struct {
    it_interval: timespec;
    it_value: timespec;
}

timerfd_create  :: (__clock_id: clockid_t, __flags: s32) -> s32 #foreign libc;
timerfd_settime :: (__ufd: s32, __flags: s32, __utmr: *itimerspec, __otmr: *itimerspec) -> s32 #foreign libc;
timerfd_gettime :: (__ufd: s32, __otmr: *itimerspec) -> s32 #foreign libc;

// Signals
SIGHUP    :: 1;
SIGINT    :: 2;
SIGQUIT   :: 3;
SIGILL    :: 4;
SIGTRAP   :: 5;
SIGABRT   :: 6;
SIGBUS    :: 7;
SIGFPE    :: 8;
SIGKILL   :: 9;
SIGUSR1   :: 10;
SIGSEGV   :: 11;
SIGUSR2   :: 12;
SIGPIPE   :: 13;
SIGALRM   :: 14;
SIGTERM   :: 15;
SIGSTKFLT :: 16;
SIGCHLD   :: 17;
SIGCONT   :: 18;
SIGSTOP   :: 19;
SIGTSTP   :: 20;
SIGTTIN   :: 21;
SIGTTOU   :: 22;
SIGURG    :: 23;
SIGXCPU   :: 24;
SIGXFSZ   :: 25;
SIGVTALRM :: 26;
SIGPROF   :: 27;
SIGWINCH  :: 28;
SIGPOLL   :: 29;
SIGPWR    :: 30;
SIGSYS    :: 31;
SIGIOT    :: SIGABRT;
SIGIO     :: SIGPOLL;
SIGCLD    :: SIGCHLD;

SI_ASYNCNL :: -60;
SI_DETHREAD :: -7;
SI_TKILL :: -6;
SI_SIGIO :: -5;
SI_ASYNCIO :: -4;
SI_MESGQ :: -3;
SI_TIMER :: -2;
SI_QUEUE :: -1;
SI_USER :: 0;
SI_KERNEL :: 0x80;

ILL_ILLOPC :: 1;
ILL_ILLOPN :: 2;
ILL_ILLADR :: 3;
ILL_ILLTRP :: 4;
ILL_PRVOPC :: 5;
ILL_PRVREG :: 6;
ILL_COPROC :: 7;
ILL_BADSTK :: 8;
ILL_BADIADDR :: 9;

FPE_INTDIV :: 1;
FPE_INTOVF :: 2;
FPE_FLTDIV :: 3;
FPE_FLTOVF :: 4;
FPE_FLTUND :: 5;
FPE_FLTRES :: 6;
FPE_FLTINV :: 7;
FPE_FLTSUB :: 8;
FPE_FLTUNK :: 14;
FPE_CONDTRAP :: 15;

SEGV_MAPERR :: 1;
SEGV_ACCERR :: 2;
SEGV_BNDERR :: 3;
SEGV_PKUERR :: 4;
SEGV_ACCADI :: 5;
SEGV_ADIDERR :: 6;
SEGV_ADIPERR :: 7;
SEGV_MTEAERR :: 8;
SEGV_MTESERR :: 9;
SEGV_CPERR :: 10;

BUS_ADRALN :: 1;
BUS_ADRERR :: 2;
BUS_OBJERR :: 3;
BUS_MCEERR_AR :: 4;
BUS_MCEERR_AO :: 5;

TRAP_BRKPT :: 1;
TRAP_TRACE :: 2;
TRAP_BRANCH :: 3;
TRAP_HWBKPT :: 4;
TRAP_UNK :: 5;

CLD_EXITED :: 1;
CLD_KILLED :: 2;
CLD_DUMPED :: 3;
CLD_TRAPPED :: 4;
CLD_STOPPED :: 5;
CLD_CONTINUED :: 6;

POLL_IN :: 1;
POLL_OUT :: 2;
POLL_MSG :: 3;
POLL_ERR :: 4;
POLL_PRI :: 5;
POLL_HUP :: 6;

SA_NOCLDSTOP :: 1;
SA_NOCLDWAIT :: 2;
SA_SIGINFO   :: 4;
SA_ONSTACK   :: 0x08000000;
SA_RESTART   :: 0x10000000;
SA_NODEFER   :: 0x40000000;
SA_RESETHAND :: 0x80000000;

SIG_BLOCK   :: 0;
SIG_UNBLOCK :: 1;
SIG_SETMASK :: 2;

// glibc's public siginfo_t fields overlay its signal-specific payload.
siginfo_t :: struct {
    si_signo: s32;
    si_errno: s32;
    si_code: s32;
    __pad0: s32;
    _sifields: union {
        __pad: [28] s32;
        _kill: struct { si_pid: pid_t; si_uid: uid_t; };
        _timer: struct { si_tid: s32; si_overrun: s32; si_sigval: sigval_t; };
        _rt: struct { si_pid: pid_t; si_uid: uid_t; si_sigval: sigval_t; };
        _sigchld: struct {
            si_pid: pid_t;
            si_uid: uid_t;
            si_status: s32;
            si_utime: clock_t;
            si_stime: clock_t;
        };
        _sigfault: struct {
            si_addr: *void;
            si_addr_lsb: s16;
            _bounds: union {
                _addr_bnd: struct { _lower: *void; _upper: *void; };
                _pkey: u32;
            };
        };
        _sigpoll: struct { si_band: s64; si_fd: s32; };
        _sigsys: struct { _call_addr: *void; _syscall: s32; _arch: u32; };
    };
    #overlay(_sifields._kill.si_pid) si_pid: pid_t;
    #overlay(_sifields._kill.si_uid) si_uid: uid_t;
    #overlay(_sifields._timer.si_tid) si_timerid: s32;
    #overlay(_sifields._timer.si_overrun) si_overrun: s32;
    #overlay(_sifields._rt.si_sigval) si_value: sigval_t;
    #overlay(_sifields._rt.si_sigval.sival_int) si_int: s32;
    #overlay(_sifields._rt.si_sigval.sival_ptr) si_ptr: *void;
    #overlay(_sifields._sigchld.si_status) si_status: s32;
    #overlay(_sifields._sigchld.si_utime) si_utime: clock_t;
    #overlay(_sifields._sigchld.si_stime) si_stime: clock_t;
    #overlay(_sifields._sigfault.si_addr) si_addr: *void;
    #overlay(_sifields._sigfault.si_addr_lsb) si_addr_lsb: s16;
    #overlay(_sifields._sigfault._bounds._addr_bnd._lower) si_lower: *void;
    #overlay(_sifields._sigfault._bounds._addr_bnd._upper) si_upper: *void;
    #overlay(_sifields._sigfault._bounds._pkey) si_pkey: u32;
    #overlay(_sifields._sigpoll.si_band) si_band: s64;
    #overlay(_sifields._sigpoll.si_fd) si_fd: s32;
    #overlay(_sifields._sigsys._call_addr) si_call_addr: *void;
    #overlay(_sifields._sigsys._syscall) si_syscall: s32;
    #overlay(_sifields._sigsys._arch) si_arch: u32;
}

Signal_Restorer :: #type () #c_call #no_context;

sigset_t :: struct {
    __val: [16] u64;
}

sigaction_t :: struct {
    __sigaction_handler: Signal_Action_Handler;
    #overlay(__sigaction_handler.sa_handler) sa_handler: Signal_Handler;
    #overlay(__sigaction_handler.sa_sigaction) sa_sigaction: Signal_Info_Handler;
    sa_mask: sigset_t;
    sa_flags: s32 #align 8;
    sa_restorer: Signal_Restorer;
}

stack_t :: struct {
    ss_sp: *void;
    ss_flags: s32;
    ss_size: size_t;
}

SS_ONSTACK :: 1;
SS_DISABLE :: 2;

// Threads
pthread_t     :: u64;
pthread_key_t :: u32;
pthread_once_t :: s32;
PTHREAD_ONCE_INIT :: 0;

// glibc's opaque pthread objects, sized and aligned as its unions are.
pthread_attr_t :: union {
    __size: [pthread_attr_size] u8;
    __align: s64;
}

pthread_mutex_t :: union {
    __size: [pthread_mutex_size] u8;
    __align: s64;
}

pthread_mutexattr_t :: union {
    __size: [pthread_mutexattr_size] u8;
    __align: s32;
}

pthread_cond_t :: union {
    __size: [48] u8;
    __align: s64;
}

pthread_condattr_t :: union {
    __size: [pthread_condattr_size] u8;
    __align: s32;
}

pthread_barrier_t :: union {
    __size: [32] u8;
    __align: s64;
}

pthread_barrierattr_t :: union {
    __size: [pthread_barrierattr_size] u8;
    __align: s32;
}

pthread_rwlock_t :: union {
    __size: [56] u8;
    __align: s64;
}

cpu_set_t :: struct {
    __bits: [16] u64;
}

PTHREAD_CREATE_JOINABLE :: 0;
PTHREAD_CREATE_DETACHED :: 1;
PTHREAD_INHERIT_SCHED   :: 0;
PTHREAD_EXPLICIT_SCHED  :: 1;
PTHREAD_PRIO_NONE       :: 0;
PTHREAD_PRIO_INHERIT    :: 1;
PTHREAD_PRIO_PROTECT    :: 2;
PTHREAD_MUTEX_NORMAL    :: 0;
PTHREAD_MUTEX_RECURSIVE :: 1;
PTHREAD_MUTEX_ERRORCHECK :: 2;
PTHREAD_BARRIER_SERIAL_THREAD :: -1;

pthread_tryjoin_np   :: (__th: pthread_t, __thread_return: **void) -> s32 #foreign libc;
pthread_timedjoin_np :: (__th: pthread_t, __thread_return: **void, __abstime: *timespec) -> s32 #foreign libc;

pthread_setname_np :: (__target_thread: pthread_t, __name: *u8) -> s32 #foreign libc;

pthread_setaffinity_np :: (__th: pthread_t, __cpusetsize: size_t, __cpuset: *cpu_set_t) -> s32 #foreign libc;

pthread_barrier_init    :: (__barrier: *pthread_barrier_t, __attr: *pthread_barrierattr_t, __count: u32) -> s32 #foreign libc;
pthread_barrier_destroy :: (__barrier: *pthread_barrier_t) -> s32 #foreign libc;
pthread_barrier_wait    :: (__barrier: *pthread_barrier_t) -> s32 #foreign libc;

// --- Semaphores: semaphore.h -----------------------------------------------------

sem_t :: union {
    __size: [32] u8;
    __align: s64;
}

sem_init      :: (__sem: *sem_t, __pshared: s32, __value: u32) -> s32 #foreign libc;
sem_destroy   :: (__sem: *sem_t) -> s32 #foreign libc;
sem_wait      :: (__sem: *sem_t) -> s32 #foreign libc;
sem_timedwait :: (__sem: *sem_t, __abstime: *timespec) -> s32 #foreign libc;
sem_trywait   :: (__sem: *sem_t) -> s32 #foreign libc;
sem_post      :: (__sem: *sem_t) -> s32 #foreign libc;
sem_getvalue  :: (__sem: *sem_t, __sval: *s32) -> s32 #foreign libc;

// --- File-system events: sys/inotify.h -------------------------------------------

IN_CLOEXEC  :: 0x80000;
IN_NONBLOCK :: 0x800;

IN_ACCESS        :: 0x1;
IN_MODIFY        :: 0x2;
IN_ATTRIB        :: 0x4;
IN_CLOSE_WRITE   :: 0x8;
IN_CLOSE_NOWRITE :: 0x10;
IN_CLOSE         :: 0x18;
IN_OPEN          :: 0x20;
IN_MOVED_FROM    :: 0x40;
IN_MOVED_TO      :: 0x80;
IN_MOVE          :: 0xc0;
IN_CREATE        :: 0x100;
IN_DELETE        :: 0x200;
IN_DELETE_SELF   :: 0x400;
IN_MOVE_SELF     :: 0x800;
IN_ALL_EVENTS    :: 0xfff;
IN_UNMOUNT       :: 0x2000;
IN_Q_OVERFLOW    :: 0x4000;
IN_IGNORED       :: 0x8000;
IN_ONLYDIR       :: 0x1000000;
IN_DONT_FOLLOW   :: 0x2000000;
IN_EXCL_UNLINK   :: 0x4000000;
IN_MASK_CREATE   :: 0x10000000;
IN_MASK_ADD      :: 0x20000000;
IN_ISDIR         :: 0x40000000;
IN_ONESHOT       :: 0x80000000;

// A record read from an inotify descriptor; `len` bytes of NUL-padded name
// follow it.
inotify_event :: struct {
    wd: s32;
    mask: u32;
    cookie: u32;
    len: u32;
}

inotify_init       :: () -> s32 #foreign libc;
inotify_init1      :: (__flags: s32) -> s32 #foreign libc;
inotify_add_watch  :: (__fd: s32, __name: *u8, __mask: u32) -> s32 #foreign libc;
inotify_rm_watch   :: (__fd: s32, __wd: s32) -> s32 #foreign libc;

// Jai exposes this Linux x86-64 glibc family with the header's
// parameter spellings; off64_t is the signed 64-bit large-file alias.
UIO_MAXIOV :: cast(s32) 1024;

RWF_HIPRI     :: cast(s32) 0x1;
RWF_DSYNC     :: cast(s32) 0x2;
RWF_SYNC      :: cast(s32) 0x4;
RWF_NOWAIT    :: cast(s32) 0x8;
RWF_APPEND    :: cast(s32) 0x10;
RWF_NOAPPEND  :: cast(s32) 0x20;
RWF_ATOMIC    :: cast(s32) 0x40;
RWF_DONTCACHE :: cast(s32) 0x80;
RWF_NOSIGNAL  :: cast(s32) 0x100;

preadv64         :: (__fd: s32, __iovec: *iovec, __count: s32, __offset: off64_t) -> ssize_t #foreign libc;
pwritev64        :: (__fd: s32, __iovec: *iovec, __count: s32, __offset: off64_t) -> ssize_t #foreign libc;
preadv2          :: (__fp: s32, __iovec: *iovec, __count: s32, __offset: off_t, ___flags: s32) -> ssize_t #foreign libc;
pwritev2         :: (__fd: s32, __iodev: *iovec, __count: s32, __offset: off_t, __flags: s32) -> ssize_t #foreign libc;
preadv64v2       :: (__fp: s32, __iovec: *iovec, __count: s32, __offset: off64_t, ___flags: s32) -> ssize_t #foreign libc;
pwritev64v2      :: (__fd: s32, __iodev: *iovec, __count: s32, __offset: off64_t, __flags: s32) -> ssize_t #foreign libc;
process_vm_readv :: (__pid: pid_t, __lvec: *iovec, __liovcnt: u64, __rvec: *iovec, __riovcnt: u64, __flags: u64) -> ssize_t #foreign libc;
process_vm_writev :: (__pid: pid_t, __lvec: *iovec, __liovcnt: u64, __rvec: *iovec, __riovcnt: u64, __flags: u64) -> ssize_t #foreign libc;

stdin: *FILE #elsewhere libc;
stdout: *FILE #elsewhere libc;
stderr: *FILE #elsewhere libc;

// Linux ABI checks
#if platform_cpu == .ARM64 {
    #assert size_of(nlink_t) == 4;
    #assert size_of(blksize_t) == 4;
} else {
    #assert size_of(nlink_t) == 8;
    #assert size_of(blksize_t) == 8;
}
#if platform_cpu == .ARM64 {
    #assert size_of(stat_t) == 128;
} else {
    #assert size_of(stat_t) == 144;
}
#assert size_of(statx_timestamp) == 16;
#assert size_of(statx_t) == 256;
#assert size_of(dirent) == 280;
#assert size_of(rlimit) == 16;
#assert size_of(utsname) == 390;
#assert size_of(passwd) == 48;
#assert size_of(Dl_info) == 32;
#assert size_of(sig_atomic_t) == 4;
#assert size_of(sigval_t) == 8;
#assert size_of(siginfo_t._sifields._kill) == 8;
#assert size_of(siginfo_t._sifields._timer) == 16;
#assert size_of(siginfo_t._sifields._rt) == 16;
#assert size_of(siginfo_t._sifields._sigchld) == 32;
#assert size_of(siginfo_t._sifields._sigfault._bounds._addr_bnd) == 16;
#assert size_of(siginfo_t._sifields._sigfault._bounds) == 16;
#assert size_of(siginfo_t._sifields._sigfault) == 32;
#assert size_of(siginfo_t._sifields._sigpoll) == 16;
#assert size_of(siginfo_t._sifields._sigsys) == 16;
#assert size_of(siginfo_t._sifields) == 112;
#assert size_of(siginfo_t) == 128;
#assert size_of(Signal_Action_Handler) == 8;
#assert size_of(Signal_Handler) == 8;
#assert size_of(Signal_Info_Handler) == 8;
#assert size_of(Signal_Restorer) == 8;
#assert size_of(stack_t) == 24;
#assert size_of(pthread_once_t) == 4;
#assert size_of(timespec) == 16;
#assert size_of(itimerspec) == 32;
#assert size_of(tm) == 56;
#assert size_of(sigset_t) == 128;
#assert size_of(sigaction_t) == 152;
#if platform_cpu == .ARM64 {
    #assert size_of(pthread_attr_t) == 64;
    #assert size_of(pthread_mutex_t) == 48;
    #assert size_of(pthread_mutexattr_t) == 8;
} else {
    #assert size_of(pthread_attr_t) == 56;
    #assert size_of(pthread_mutex_t) == 40;
    #assert size_of(pthread_mutexattr_t) == 4;
}
#assert size_of(pthread_cond_t) == 48;
#if platform_cpu == .ARM64 {
    #assert size_of(pthread_condattr_t) == 8;
} else {
    #assert size_of(pthread_condattr_t) == 4;
}
#assert size_of(pthread_barrier_t) == 32;
#if platform_cpu == .ARM64 {
    #assert size_of(pthread_barrierattr_t) == 8;
} else {
    #assert size_of(pthread_barrierattr_t) == 4;
}
#assert size_of(pthread_rwlock_t) == 56;
#assert size_of(cpu_set_t) == 128;
#assert size_of(sem_t) == 32;
#assert size_of(inotify_event) == 16;
}
