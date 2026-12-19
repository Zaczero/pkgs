// Build and run on macOS, with a writable current directory.
#import "Darwin";
P :: #import "POSIX";

#assert !#exists(P.accept4);
#assert !#exists(P.pipe2);
#assert !#exists(P.SOCK_CLOEXEC);
#assert !#exists(P.pthread_timedjoin_np);
#assert size_of(mode_t) == 2 && size_of(dev_t) == 4;
#assert size_of(pthread_key_t) == 8;

// Exercise target layout without invoking any target library on the host.
check_offsets :: () -> bool {
    info: stat_t;
    entry: dirent;
    message: msghdr;
    if cast(*u8) *info.st_mtimespec - cast(*u8) *info != 48 return false;
    if cast(*u8) *info.st_size - cast(*u8) *info != 96 return false;
    if entry.d_name.data - cast(*u8) *entry != 21 return false;
    if cast(*u8) *message.msg_flags - cast(*u8) *message != 44 return false;
    return true;
}
#assert #run check_offsets();

main :: () -> s32 {
    if !check_offsets() return 21;
    // The wrong stat entry point can succeed and even write a record of the
    // expected size. Verify its contents via both import paths.
    path := "darwin-abi-XXXXXX";
    name: [32] u8;
    for path name[it_index] = it;
    fd := mkstemp(name.data);
    if fd < 0 return 1;
    defer unlink(name.data);
    defer close(fd);
    if ftruncate(fd, 19) != 0 return 2;
    info: stat_t;
    if P.fstat(fd, *info) != 0 || !S_ISREG(info.st_mode) || info.st_size != 19 return 3;
    by_path: P.stat_t;
    if stat(name.data, *by_path) != 0 || by_path.st_ino != info.st_ino || by_path.st_size != info.st_size return 4;
    if lstat(name.data, *by_path) != 0 || by_path.st_mtimespec.tv_sec != info.st_mtim.tv_sec return 5;
    absolute := realpath(name.data, null);
    if !absolute return 6;
    defer P.free(absolute);
    again := open(absolute, O_RDONLY | O_CLOEXEC);
    if again < 0 return 7;
    defer close(again);
    flags := fcntl(again, F_GETFD);
    if flags < 0 || !(flags & FD_CLOEXEC) return 8;
    // Darwin arm64 passes the anonymous argument on the stack, even
    // with free argument registers. Exercise both values to catch stale data.
    if fcntl(again, F_SETFD, cast(s32) 0) < 0 || fcntl(again, F_GETFD) != 0 return 22;
    if fcntl(again, F_SETFD, cast(s32) FD_CLOEXEC) < 0 || fcntl(again, F_GETFD) != flags return 23;

    dir := opendir(".");
    if !dir return 9;
    defer closedir(dir);
    while true {
        __errno_location().* = 0;
        entry := readdir(dir);
        if !entry return 10;
        if cast(s64) entry.d_namlen == path.count && memcmp(entry.d_name.data, name.data, xx path.count) == 0 {
            if entry.d_ino != info.st_ino return 11;
            break;
        }
    }
    if close(-1) != -1 || errno() != EBADF || __error() != P.__errno_location() return 12;
    if sysconf(_SC_PAGESIZE) != getpagesize() return 13;
    if fileno(stderr) != STDERR_FILENO return 14;

    lock := PTHREAD_MUTEX_INITIALIZER;
    if pthread_mutex_lock(*lock) != 0 return 15;
    if pthread_mutex_unlock(*lock) != 0 return 16;
    if pthread_mutex_destroy(*lock) != 0 return 17;
    semaphore := dispatch_semaphore_create(0);
    if !semaphore return 18;
    defer dispatch_release(semaphore);
    if dispatch_semaphore_wait(semaphore, DISPATCH_TIME_NOW) == 0 return 19;
    dispatch_semaphore_signal(semaphore);
    if dispatch_semaphore_wait(semaphore, DISPATCH_TIME_NOW) != 0 return 20;
    return 0;
}
