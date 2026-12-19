// System libcurl. See provider.md for ABI and installation details.
#scope_module
libcurl :: #library,system "libcurl";
#scope_export
// Use curl_long for LONG options and their getinfo output storage, never
// curl_off_t (which remains signed 64-bit even on Windows).
#if OS == .WINDOWS {
    curl_long :: s32;
    curl_ulong :: u32;
} else {
    curl_long :: s64;
    curl_ulong :: u64;
}
#if (OS == .WINDOWS || OS == .LINUX || OS == .MACOS) && (CPU == .X64 || CPU == .ARM64) {
    #load "generated.jai";
} else {
    #load "../POSIX/requires_linux.jai";
}
