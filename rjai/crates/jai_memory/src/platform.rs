#[cfg(any(test, all(target_arch = "x86_64", target_os = "linux")))]
const LINUX_HWCAP2_FSGSBASE: u64 = 1 << 1;

/// Whether Linux allows this x86-64 process to execute FSGSBASE instructions.
pub fn linux_x86_fsgsbase_enabled() -> bool {
    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    {
        use std::ffi::c_ulong;

        unsafe extern "C" {
            fn getauxval(tag: c_ulong) -> c_ulong;
        }

        const AT_HWCAP2: c_ulong = 26;

        // SAFETY: `getauxval` reads this process's auxiliary vector and takes
        // a constant tag; it neither receives nor returns a pointer.
        linux_x86_fsgsbase_from_hwcaps2(unsafe { getauxval(AT_HWCAP2) } as u64)
    }
    #[cfg(not(all(target_arch = "x86_64", target_os = "linux")))]
    false
}

#[cfg(any(test, all(target_arch = "x86_64", target_os = "linux")))]
const fn linux_x86_fsgsbase_from_hwcaps2(hwcaps2: u64) -> bool {
    hwcaps2 & LINUX_HWCAP2_FSGSBASE != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fsgsbase_hwcaps_are_not_confused_with_other_bits() {
        assert!(linux_x86_fsgsbase_from_hwcaps2(LINUX_HWCAP2_FSGSBASE));
        assert!(!linux_x86_fsgsbase_from_hwcaps2(1));
        assert!(!linux_x86_fsgsbase_from_hwcaps2(0));
    }
}
