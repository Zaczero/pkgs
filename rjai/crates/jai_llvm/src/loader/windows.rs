//! Find the LLVM Windows C API DLL and load it with per-call search flags.

use std::ffi::OsString;
use std::os::windows::ffi::OsStringExt;
use std::path::{Path, PathBuf};

use libloading::os::windows::{
    LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR, LOAD_LIBRARY_SEARCH_SYSTEM32, Library,
};
use windows_sys::Win32::Foundation::HMODULE;
use windows_sys::Win32::System::LibraryLoader::GetModuleFileNameW;

pub(super) const INSTALL_HINT: &str = "install LLVM 20+ for Windows matching the compiler architecture, put the LLVM bin directory containing LLVM-C.dll on PATH, or set JAI_LIBLLVM to the full LLVM-C.dll path";

pub(super) fn candidates() -> impl Iterator<Item = PathBuf> {
    let executable = std::env::current_exe().ok();
    let program_files = [
        std::env::var_os("ProgramFiles"),
        std::env::var_os("ProgramW6432"),
    ];
    library_candidates(
        executable,
        std::env::var_os("PATH"),
        program_files.into_iter().flatten(),
    )
}

fn library_candidates(
    executable: Option<PathBuf>,
    path: Option<OsString>,
    program_files: impl Iterator<Item = OsString>,
) -> impl Iterator<Item = PathBuf> {
    executable
        .and_then(|path| path.parent().map(Path::to_owned))
        .into_iter()
        .chain(super::absolute_path_entries(path))
        .chain(program_files.map(|dir| PathBuf::from(dir).join("LLVM").join("bin")))
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join("LLVM-C.dll"))
}

pub(super) fn open(path: &Path) -> Result<libloading::Library, Box<dyn std::error::Error>> {
    let expected = path.canonicalize()?;
    // SAFETY: this is a trusted native library from an explicit path or a
    // discovered installation. Dependencies come from beside it or System32;
    // this call does not change the process's search settings.
    let library = unsafe {
        Library::load_with_flags(
            &expected,
            LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32,
        )
    }?;
    let handle = library.into_raw();
    // SAFETY: restore the same owned module handle before querying its path.
    let library = unsafe { Library::from_raw(handle) };
    let actual = image_path(handle as HMODULE)?;
    if actual.canonicalize()? != expected {
        return Err(std::io::Error::other(format!(
            "Windows selected a different LLVM image at {}",
            actual.display()
        ))
        .into());
    }
    Ok(library.into())
}

fn image_path(handle: HMODULE) -> std::io::Result<PathBuf> {
    // Max Win32 extended-length path is 32,767 UTF-16 code units plus NUL.
    let mut path = vec![0u16; 512];
    loop {
        // SAFETY: the module handle remains owned by the caller and the buffer
        // is writable for exactly path.len() code units.
        let length =
            unsafe { GetModuleFileNameW(handle, path.as_mut_ptr(), path.len() as u32) } as usize;
        if length == 0 || (length == path.len() && path.len() == 32_768) {
            return Err(std::io::Error::last_os_error());
        }
        if length < path.len() {
            return Ok(PathBuf::from(OsString::from_wide(&path[..length])));
        }
        path.resize(path.len() * 2, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_the_native_dll_in_package_path_and_llvm_installation() {
        let root = jai_test_support::TestRoot::new("jai-llvm-windows-layout");
        let executable = root.join("package").join("jai.exe");
        let tools = root.join("LLVM tools with Unicode 名");
        let install = root.join("Program Files");
        let path = std::env::join_paths([Path::new(""), &tools]).unwrap();
        let found = library_candidates(
            Some(executable.clone()),
            Some(path),
            [install.clone().into_os_string()].into_iter(),
        )
        .collect::<Vec<_>>();
        assert_eq!(found, [
            executable.with_file_name("LLVM-C.dll"),
            tools.join("LLVM-C.dll"),
            install.join("LLVM/bin/LLVM-C.dll"),
        ]);
    }
}
