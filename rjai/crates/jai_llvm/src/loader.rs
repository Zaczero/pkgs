//! Keep one configured LLVM provider and its process-wide initialization alive.

use std::ffi::{CStr, c_char};
use std::path::PathBuf;
use std::sync::OnceLock;

use crate::bindings;

/// The boundary at which an LLVM operation was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LlvmErrorKind {
    /// Executing an LLVM backend operation failed.
    Backend,
    /// No usable LLVM library could be opened or the selected version is too old.
    LibraryUnavailable,
    /// The selected library lacks required entry points.
    MissingSymbols,
    /// Requested options cannot be honored by the selected backend.
    UnsupportedOption,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct LlvmError {
    message: String,
    kind: LlvmErrorKind,
}

impl LlvmError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: LlvmErrorKind::Backend,
        }
    }

    #[cfg(not(feature = "static-llvm"))]
    fn library_unavailable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: LlvmErrorKind::LibraryUnavailable,
        }
    }

    #[cfg(not(feature = "static-llvm"))]
    fn missing_symbols(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: LlvmErrorKind::MissingSymbols,
        }
    }

    pub(crate) fn unsupported_option(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: LlvmErrorKind::UnsupportedOption,
        }
    }

    /// Distinguish provider setup and unsupported options from backend failures.
    pub fn kind(&self) -> LlvmErrorKind {
        self.kind
    }
}

struct LoadedLlvm {
    api: bindings::Api,
    source: LlvmSource,
}

/// How this process obtained its LLVM C implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LlvmSource {
    /// Selected path or system-loader library name (not necessarily absolute).
    SharedLibrary(PathBuf),
    /// Components linked into the executable at build time.
    Linked,
}

impl std::fmt::Display for LlvmSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SharedLibrary(path) => std::fmt::Display::fmt(&path.display(), formatter),
            Self::Linked => formatter.write_str("statically linked LLVM"),
        }
    }
}

/// Access to the process provider on a thread prepared to call it.
#[derive(Clone)]
pub struct Llvm {
    loaded: &'static LoadedLlvm,
    _thread: std::marker::PhantomData<*mut ()>,
}

impl Llvm {
    /// Initialize the configured LLVM provider once per process. Its function table
    /// is shared; contexts and modules remain owned by their callers.
    pub fn load() -> Result<Self, LlvmError> {
        static LLVM: OnceLock<Result<LoadedLlvm, LlvmError>> = OnceLock::new();
        let loaded = LLVM
            .get_or_init(|| {
                #[cfg(not(feature = "static-llvm"))]
                let (api, source) = dynamic::load_configured()?;
                #[cfg(feature = "static-llvm")]
                let (api, source) = (bindings::Api::linked(), LlvmSource::Linked);
                Ok(LoadedLlvm::initialize(api, source))
            })
            .as_ref()
            .map_err(Clone::clone)?;
        #[cfg(all(not(feature = "static-llvm"), target_os = "linux", target_env = "gnu"))]
        dynamic::prepare_thread(&loaded.api.library)?;
        Ok(Self {
            loaded,
            _thread: std::marker::PhantomData,
        })
    }

    /// Identify the provider used by this process.
    pub fn source(&self) -> &LlvmSource {
        &self.loaded.source
    }

    pub fn version(&self) -> (u32, u32, u32) {
        provider_version(self.api())
    }

    /// Whether this LLVM library recognizes the full intrinsic name.
    pub fn recognizes_intrinsic(&self, name: &str) -> bool {
        // SAFETY: LLVM reads exactly `name.len()` bytes from this live string.
        unsafe {
            self.api()
                .LLVMLookupIntrinsicID(name.as_ptr().cast(), name.len())
                != 0
        }
    }

    pub(crate) fn api(&self) -> &bindings::Api {
        &self.loaded.api
    }

    pub(crate) fn same_provider(&self, other: &Llvm) -> bool {
        std::ptr::eq(self.loaded, other.loaded)
    }
}

fn provider_version(api: &bindings::Api) -> (u32, u32, u32) {
    let mut major = 0;
    let mut minor = 0;
    let mut patch = 0;
    // SAFETY: LLVMGetVersion writes each non-null pointer to one u32.
    unsafe {
        api.LLVMGetVersion(&mut major, &mut minor, &mut patch);
    }
    (major, minor, patch)
}

#[cfg(not(feature = "static-llvm"))]
mod dynamic;

#[cfg(not(feature = "static-llvm"))]
pub use dynamic::library_search_candidates;

/// Library candidates used by dynamic builds; linked builds never search.
#[cfg(feature = "static-llvm")]
pub fn library_search_candidates() -> Vec<PathBuf> {
    Vec::new()
}

impl LoadedLlvm {
    fn initialize(api: bindings::Api, source: LlvmSource) -> Self {
        // LLVM's fatal handler is process-global within the loaded library. Fatal
        // conditions are unrecoverable, so report them and terminate the compiler.
        // SAFETY: the static callback uses LLVM's declared C ABI and remains
        // available for the process lifetime.
        unsafe {
            api.LLVMInstallFatalErrorHandler(Some(llvm_fatal_error));
        }
        Self { api, source }
    }
}

/// # Safety
/// `reason` must be null or a NUL-terminated string live for this callback.
unsafe extern "C" fn llvm_fatal_error(reason: *const c_char) {
    let reason = if reason.is_null() {
        "LLVM reported a fatal error".into()
    } else {
        // SAFETY: LLVM passes a NUL-terminated diagnostic string for the
        // lifetime of this callback.
        unsafe { CStr::from_ptr(reason) }.to_string_lossy()
    };
    eprintln!("fatal error from LLVM: {reason}");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_provider_reports_its_c_api_version() {
        let llvm = Llvm::load().expect("initialize configured LLVM");
        let (major, ..) = llvm.version();
        assert!(major >= 20);
        #[cfg(target_arch = "x86_64")]
        {
            assert!(crate::host_cpu_name().is_some());
            assert!(crate::host_cpu_features().is_some());
        }
        match llvm.source() {
            #[cfg(not(feature = "static-llvm"))]
            LlvmSource::SharedLibrary(path) => assert!(!path.as_os_str().is_empty()),
            #[cfg(feature = "static-llvm")]
            LlvmSource::Linked => assert!(library_search_candidates().is_empty()),
            other => panic!("unexpected LLVM provider {other:?}"),
        }
    }

    #[test]
    fn configured_provider_resolves_intrinsic_names() {
        let llvm = Llvm::load().expect("initialize configured LLVM");
        assert!(llvm.recognizes_intrinsic("llvm.trap"));
        assert!(llvm.recognizes_intrinsic("llvm.ctpop.i32"));
        assert!(!llvm.recognizes_intrinsic("llvm.no_such_rjai_intrinsic"));
    }
}
