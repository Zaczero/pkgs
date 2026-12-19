// A fresh 128 bits for one PCG stream or one keyed table, not a copy of
// the shared process hash key. The caller publishes only on success.
#scope_file

#if OS == .WINDOWS {
    bcrypt :: #system_library "bcrypt";
    BCryptGenRandom :: (algorithm: *void, buffer: *u8, count: u32, flags: u32) -> s32 #foreign bcrypt;
    BCRYPT_USE_SYSTEM_PREFERRED_RNG :: 2;
} else #if OS == .MACOS {
    libSystem :: #system_library "System";
    arc4random_buf :: (buffer: *void, count: u64) #foreign libSystem;
} else #if OS == .LINUX {
    POSIX :: #import "POSIX";
    kernel_libc :: #system_library "libc";
    getrandom :: (buffer: *void, size: u64, flags: u32) -> s64 #foreign kernel_libc;
}

#scope_module

system_entropy :: (key: *[2]u64) -> bool #no_context {
    SIZE :: size_of([2]u64);
    #if OS == .WINDOWS {
        return BCryptGenRandom(null, cast(*u8) key, SIZE, BCRYPT_USE_SYSTEM_PREFERRED_RNG) >= 0;
    } else #if OS == .MACOS {
        arc4random_buf(key, SIZE);
        return true;
    } else #if OS == .LINUX {
        filled: s64;
        while filled < SIZE {
            n := getrandom(cast(*u8) key + filled, cast(u64)(SIZE-filled), 0);
            if n < 0 && POSIX.errno() == POSIX.EINTR continue;
            if n <= 0 return false;
            filled += n;
        }
        return true;
    } else return false;
}
