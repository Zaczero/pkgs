// Native macOS process, loader and synchronization APIs from libSystem.
// As with Linux, re-export POSIX so both imports share one set of C types.
#scope_module
#module_parameters(darwin_os := OS, darwin_cpu := CPU);
#scope_export
#if darwin_os != .MACOS || (darwin_cpu != .X64 && darwin_cpu != .ARM64) {
    #load "../POSIX/requires_macos.jai";
} else {
    #if darwin_os == OS && darwin_cpu == CPU {
        #import "POSIX";
    } else {
        #import "POSIX"(darwin_os, darwin_cpu);
    }
    #load "events.jai";
    #load "fsevents.jai";

    // dyld writes the required buffer size (including NUL) on a short buffer.
    // The returned path is not necessarily canonical; use realpath if needed.
    _NSGetExecutablePath :: (buf: *u8, bufsize: *u32) -> s32 #foreign libc;
    // Borrowed process state. Environment mutations can invalidate entries.
    _NSGetArgc :: () -> *s32 #foreign libc;
    _NSGetArgv :: () -> ***u8 #foreign libc;
    _NSGetEnviron :: () -> ***u8 #foreign libc;

    // Dispatch semaphores own one reference on successful creation. Balance
    // waits with signals and quiesce users before the final dispatch_release.
    // Wait returns zero on acquisition, nonzero on timeout. A signal returns
    // nonzero when it wakes a waiter (not an error indication).
    dispatch_time_t :: u64;
    dispatch_semaphore_s :: struct {}
    dispatch_semaphore_t :: *dispatch_semaphore_s;
    DISPATCH_TIME_NOW :: cast(dispatch_time_t) 0;
    DISPATCH_TIME_FOREVER :: cast(dispatch_time_t) 0xffffffffffffffff;
    dispatch_time :: (when: dispatch_time_t, delta_nanoseconds: s64) -> dispatch_time_t #foreign libc;
    dispatch_semaphore_create :: (value: s64) -> dispatch_semaphore_t #foreign libc;
    dispatch_semaphore_wait :: (semaphore: dispatch_semaphore_t, timeout: dispatch_time_t) -> s64 #foreign libc;
    dispatch_semaphore_signal :: (semaphore: dispatch_semaphore_t) -> s64 #foreign libc;
    dispatch_release :: (object: *void) #foreign libc;

    // spawn.h: init/destroy each attribute and action list once. These calls
    // return error numbers directly, not via errno. CLOEXEC_DEFAULT makes
    // inheritance explicit via addinherit_np and the other file actions.
    posix_spawnattr_t :: *void;
    posix_spawn_file_actions_t :: *void;
    POSIX_SPAWN_SETPGROUP       :: 0x2;
    POSIX_SPAWN_SETSIGDEF       :: 0x4;
    POSIX_SPAWN_SETSIGMASK      :: 0x8;
    POSIX_SPAWN_CLOEXEC_DEFAULT :: 0x4000;
    posix_spawnattr_init :: (attr: *posix_spawnattr_t) -> s32 #foreign libc;
    posix_spawnattr_destroy :: (attr: *posix_spawnattr_t) -> s32 #foreign libc;
    posix_spawnattr_setflags :: (attr: *posix_spawnattr_t, flags: s16) -> s32 #foreign libc;
    posix_spawnattr_setsigdefault :: (attr: *posix_spawnattr_t, signals: *sigset_t) -> s32 #foreign libc;
    posix_spawnattr_setsigmask :: (attr: *posix_spawnattr_t, signals: *sigset_t) -> s32 #foreign libc;
    posix_spawnattr_setpgroup :: (attr: *posix_spawnattr_t, group: pid_t) -> s32 #foreign libc;
    posix_spawn_file_actions_init :: (actions: *posix_spawn_file_actions_t) -> s32 #foreign libc;
    posix_spawn_file_actions_destroy :: (actions: *posix_spawn_file_actions_t) -> s32 #foreign libc;
    posix_spawn_file_actions_addclose :: (actions: *posix_spawn_file_actions_t, fd: s32) -> s32 #foreign libc;
    posix_spawn_file_actions_adddup2 :: (actions: *posix_spawn_file_actions_t, fd: s32, new_fd: s32) -> s32 #foreign libc;
    posix_spawn_file_actions_addinherit_np :: (actions: *posix_spawn_file_actions_t, fd: s32) -> s32 #foreign libc;
    posix_spawn_file_actions_addchdir_np :: (actions: *posix_spawn_file_actions_t, path: *u8) -> s32 #foreign libc;
    posix_spawn :: (pid: *pid_t, path: *u8, actions: *posix_spawn_file_actions_t, attr: *posix_spawnattr_t, argv: **u8, envp: **u8) -> s32 #foreign libc;
    posix_spawnp :: (pid: *pid_t, file: *u8, actions: *posix_spawn_file_actions_t, attr: *posix_spawnattr_t, argv: **u8, envp: **u8) -> s32 #foreign libc;
}
