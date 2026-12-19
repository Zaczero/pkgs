// Win32 registry queries (winreg.h). Predefined keys are borrowed pseudo-handles:
// Windows sign-extends their LONG values to pointer width. Do not close them.
#scope_export
#if OS != .WINDOWS || (CPU != .X64 && CPU != .ARM64) {
    #assert false, "Windows_Registry requires Windows x64 or ARM64";
} else {
    HKEY :: #type,distinct *u8;
    HKEY_CURRENT_USER  :: cast(HKEY) 0xffffffff80000001;
    HKEY_LOCAL_MACHINE :: cast(HKEY) 0xffffffff80000002;

    RRF_RT_REG_SZ       :: 0x00000002;
    // Select at most one view when supplying a subkey. Omit both for the process default.
    RRF_SUBKEY_WOW6464KEY :: 0x00010000;
    RRF_SUBKEY_WOW6432KEY :: 0x00020000;

    // Return the system error directly (zero on success), not via GetLastError.
    // With null data, bytes reports a buffer capacity that can exceed the
    // payload. Pass that capacity in bytes to the read. On a successful read
    // use only the returned byte count, including any string terminators.
    // W uses UTF-16. A uses the Windows ANSI code page, not necessarily UTF-8.
    RegGetValueW :: (key: HKEY, subkey: *u16, name: *u16, flags: u32, kind: *u32, data: *void, bytes: *u32) -> s32 #foreign advapi32;
    RegGetValueA :: (key: HKEY, subkey: *u8, name: *u8, flags: u32, kind: *u32, data: *void, bytes: *u32) -> s32 #foreign advapi32;
}

#scope_file
advapi32 :: #system_library "advapi32";
