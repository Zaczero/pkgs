// Anonymous pages shared by the native allocators. A reservation owns its
// whole extent, even if only an initial page-aligned prefix becomes writable.
#scope_file;
#if OS == .WINDOWS {
    W :: #import "Windows";
    kernel32 :: #system_library "kernel32";
    SYSTEM_INFO :: struct {
        dwOemId, dwPageSize: u32;
        lpMinimumApplicationAddress, lpMaximumApplicationAddress: *void;
        dwActiveProcessorMask: u64;
        dwNumberOfProcessors, dwProcessorType, dwAllocationGranularity: u32;
        wProcessorLevel, wProcessorRevision: u16;
    }
    #assert size_of(SYSTEM_INFO) == 48;
    GetSystemInfo :: (info: *SYSTEM_INFO) #foreign kernel32;
} else {
    P :: #import "POSIX";
}

#scope_export;
page_size :: () -> int {
    #if OS == .WINDOWS {
        info: SYSTEM_INFO;
        GetSystemInfo(*info);
        return cast(int)info.dwPageSize;
    } else return cast(int)P.getpagesize();
}

// A writable mapping is acquired in one call for heaps and spans.
reserve :: (bytes: u64, writable := false) -> *void {
    #if OS == .WINDOWS {
        flags: u32 = W.MEM_RESERVE;
        if writable flags = flags | W.MEM_COMMIT;
        return W.VirtualAlloc(null, bytes, flags, W.PAGE_READWRITE);
    } else {
        protection: s32 = P.PROT_NONE;
        if writable protection = P.PROT_READ | P.PROT_WRITE;
        base := P.mmap(null, bytes, protection, P.MAP_PRIVATE | P.MAP_ANONYMOUS, -1, 0);
        if base == P.MAP_FAILED return null;
        return base;
    }
}

commit :: (start: *void, bytes: u64) -> bool {
    #if OS == .WINDOWS {
        return W.VirtualAlloc(start, bytes, W.MEM_COMMIT, W.PAGE_READWRITE) != null;
    } else return P.mprotect(start, bytes, P.PROT_READ | P.PROT_WRITE) == 0;
}

release :: (base: *void, bytes: u64) {
    #if OS == .WINDOWS {
        W.VirtualFree(base, 0, W.MEM_RELEASE);
    } else P.munmap(base, bytes);
}

// Leave the final page inaccessible; never publish an unguarded payload.
reserve_guarded :: (extent: u64, writable: u64) -> *void {
    base := reserve(extent);
    if !base return null;
    if commit(base, writable) return base;
    #if OS == .WINDOWS {
        error := W.GetLastError();
        release(base, extent);
        W.SetLastError(error);
    } else {
        error := P.__errno_location().*;
        release(base, extent);
        P.__errno_location().* = error;
    }
    return null;
}
