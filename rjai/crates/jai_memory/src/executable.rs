//! Machine code the process can call.
//!
//! Callers choose code for the host instruction set and calling convention.
//! Pages are written first and made executable afterwards, never both at
//! once. Host policy may deny the transition; propagate that error.

#[cfg(unix)]
use memmap2::{Mmap, MmapMut};

use crate::MemoryError;

pub struct ExecutableCode {
    #[cfg(unix)]
    mapping: Mmap,
    #[cfg(windows)]
    mapping: crate::Arena,
}

impl ExecutableCode {
    /// Copy `code` into fresh pages and make them executable.
    pub fn new(code: &[u8]) -> Result<Self, MemoryError> {
        if code.is_empty() {
            return Err(MemoryError::InvalidSize);
        }
        #[cfg(unix)]
        let mapping = {
            let mut mapping = MmapMut::map_anon(code.len()).map_err(mapping_error)?;
            mapping.copy_from_slice(code);
            #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
            {
                unsafe extern "C" {
                    fn __clear_cache(start: *mut u8, end: *mut u8);
                }
                let bytes = mapping.as_mut_ptr_range();
                // SAFETY: the compiler runtime synchronizes D/I caches for
                // this live half-open range after its last write, before RX.
                unsafe { __clear_cache(bytes.start, bytes.end) };
            }
            let mapping = mapping.make_exec().map_err(mapping_error)?;
            #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
            {
                unsafe extern "C" {
                    fn sys_icache_invalidate(start: *mut std::ffi::c_void, len: usize);
                }
                // SAFETY: invalidate the instruction cache over the complete
                // live mapping before publishing it. No bytes are modified.
                unsafe { sys_icache_invalidate(mapping.as_ptr().cast_mut().cast(), mapping.len()) };
            }
            mapping
        };
        #[cfg(windows)]
        let mapping = {
            use windows_sys::Win32::System::Diagnostics::Debug::FlushInstructionCache;
            use windows_sys::Win32::System::Memory::{PAGE_EXECUTE_READ, VirtualProtect};
            use windows_sys::Win32::System::Threading::GetCurrentProcess;
            // memmap2 creates an initially RWX view on Windows. Use private
            // pages instead, then remove write permission before publication.
            let arena = crate::Arena::for_code(code.len())?;
            let span = arena.commit(0, code.len())?;
            let mut old = 0;
            // SAFETY: exclusive committed storage, disjoint source. Only
            // this immutable owner retains the pages after the RX transition.
            unsafe {
                span.write_bytes(code)?;
                let ptr = span.native_pointer().cast();
                if VirtualProtect(ptr, code.len(), PAGE_EXECUTE_READ, &mut old) == 0
                    || FlushInstructionCache(GetCurrentProcess(), ptr, code.len()) == 0
                {
                    return Err(MemoryError::last_mapping_error());
                }
            }
            arena
        };
        Ok(Self { mapping })
    }

    /// The entry remains callable only while this executable mapping is retained.
    pub fn address(&self) -> *const () {
        #[cfg(unix)]
        {
            self.mapping.as_ptr().cast()
        }
        #[cfg(windows)]
        {
            self.mapping.base() as *const ()
        }
    }
}

#[cfg(unix)]
fn mapping_error(error: std::io::Error) -> MemoryError {
    MemoryError::MappingFailed(error.raw_os_error().unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::ExecutableCode;
    use crate::MemoryError;

    #[test]
    fn empty_code_is_rejected() {
        assert!(matches!(
            ExecutableCode::new(&[]),
            Err(MemoryError::InvalidSize)
        ));
    }

    #[cfg(windows)]
    #[test]
    fn published_executable_mapping_is_readable_executable_and_not_writable() {
        use windows_sys::Win32::System::Memory::{
            MEMORY_BASIC_INFORMATION, PAGE_EXECUTE_READ, VirtualQuery,
        };
        let code = ExecutableCode::new(&[0xC3]).unwrap();
        let mut info = MEMORY_BASIC_INFORMATION::default();
        let len = size_of::<MEMORY_BASIC_INFORMATION>();
        // SAFETY: query this live mapping into a sized record.
        let written = unsafe { VirtualQuery(code.address().cast(), &mut info, len) };
        assert_eq!(written, len);
        assert_eq!(info.Protect, PAGE_EXECUTE_READ);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn published_executable_mapping_is_readable_executable_and_not_writable() {
        let code = ExecutableCode::new(&[0xC3]).unwrap();
        let address = code.mapping.as_ptr() as usize;
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        let permissions = maps
            .lines()
            .find_map(|line| {
                let mut columns = line.split_whitespace();
                let range = columns.next()?;
                let (start, end) = range.split_once('-')?;
                let start = usize::from_str_radix(start, 16).ok()?;
                let end = usize::from_str_radix(end, 16).ok()?;
                (start <= address && address < end).then(|| columns.next().unwrap())
            })
            .expect("published executable mapping");

        assert!(permissions.starts_with("r-x"), "{permissions}");
    }

    #[test]
    fn published_executable_mapping_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ExecutableCode>();
    }

    #[test]
    fn shared_executable_mapping_survives_its_publisher_and_runs_on_entering_threads() {
        use std::sync::{Arc, Barrier};

        // add qword ptr [first C argument], 7; ret (RCX on Win64, RDI on SysV).
        #[cfg(target_arch = "x86_64")]
        let instructions: &[u8] = &[
            0x48,
            0x83,
            if cfg!(windows) { 0x01 } else { 0x07 },
            0x07,
            0xC3,
        ];

        #[cfg(target_arch = "aarch64")]
        let instructions = [
            0xD503245F_u32, // bti c
            0xF9400009,     // ldr x9, [x0]
            0x91001D29,     // add x9, x9, #7
            0xF9000009,     // str x9, [x0]
            0xD65F03C0,     // ret
        ]
        .map(u32::to_le_bytes);
        #[cfg(target_arch = "aarch64")]
        let instructions = instructions.as_flattened();
        let code = Arc::new(ExecutableCode::new(instructions).unwrap());
        let weak = Arc::downgrade(&code);
        let ready = Arc::new(Barrier::new(3));
        let workers = [55u64, 73].map(|initial| {
            let code = Arc::clone(&code);
            let ready = Arc::clone(&ready);
            std::thread::spawn(move || {
                let mut value = initial;
                ready.wait();
                // SAFETY: this C-ABI leaf writes one aligned u64 owned only by
                // this entering thread; code custody spans its complete call.
                unsafe {
                    let entry: extern "C" fn(u64) = std::mem::transmute(code.address());
                    entry((&raw mut value) as u64);
                };
                value
            })
        });
        drop(code);
        assert!(weak.upgrade().is_some());
        ready.wait();
        let [first, second] = workers.map(|worker| worker.join().unwrap());
        assert_eq!([first, second], [62, 80]);
        assert!(weak.upgrade().is_none());
    }
}
