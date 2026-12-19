//! The native-loader boundary for compile-time foreign calls.
//!
//! Library handles and symbol addresses are intentionally opaque. No caller
//! receives a `libloading::Symbol` or a borrowed library reference; a
//! `LoadedSymbol` carries the dependent-use claim needed by ABI invocation.
//! Actual invocation belongs in the ABI-plan-driven call layer.

#![feature(current_thread_id)]

mod bridge;
mod call;
mod callback;
mod errno;
mod error;
mod floating_point;
mod library;
mod padding;
pub use padding::PaddingRanges;
mod scalar;
mod signature;
#[cfg(test)]
mod test_support;
mod transfer;
mod value;

#[cfg(target_arch = "x86_64")]
pub use bridge::call_assembly;
pub use call::call;
pub use callback::{
    CallbackRegistration, CallbackRetirement, CallbackRetirementWait, CallbackRouteHandle, callback,
};
pub use errno::{
    BookkeepingMutex, errno, lock_preserving_errno, preserving_native_errno, set_errno,
};
pub use error::{FfiError, ForeignValueClass, ForeignValueLayout, ForeignValuePosition};
pub use floating_point::{CallbackEnvironment, NativeEnvironment, NativeFpSnapshot};
pub use library::{
    LibraryLease, LibraryLoadCompletion, LibraryLoadPreparation, LibraryStore, LoadedSymbol,
    NativeLoaderAdmission, PreparedLibraryLoad, PreparedSymbolLookup,
};
pub use scalar::{CScalar, PreparedScalarArg, Scalar, ScalarValue};
pub use signature::{
    NativePointeeLayout, NativeSignature, NativeSignatureKey, NativeValueKind, host_storage_layout,
    host_storage_layout_with_store,
};
pub use value::{FfiArgument, FfiValue};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LibraryId(u32);

impl LibraryId {
    pub fn from_raw(raw: u64) -> Option<Self> {
        u32::try_from(raw).ok().map(Self)
    }
    pub fn as_raw(self) -> u64 {
        self.0 as u64
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SymbolAddress(u64);

impl SymbolAddress {
    pub fn from_raw(raw: u64) -> Option<Self> {
        (raw != 0).then_some(Self(raw))
    }
    pub fn as_u64(self) -> u64 {
        self.0
    }
    pub(crate) fn as_ptr(self) -> *const () {
        self.0 as usize as *const ()
    }
}

/// A callable native address. `LoadedSymbol` keeps its issuing library live
/// while the value is held; a raw address carries no library ownership.
pub trait NativeSymbol {
    fn address(&self) -> SymbolAddress;
}

impl NativeSymbol for SymbolAddress {
    fn address(&self) -> SymbolAddress {
        *self
    }
}

impl NativeSymbol for LoadedSymbol {
    fn address(&self) -> SymbolAddress {
        self.address()
    }
}

/// Whether `symbol` is the C library's `exit`, which ends the calling
/// process instead of returning. Compare addresses rather than intercepting
/// a provider's own unrelated export named `exit`.
pub fn is_process_exit(symbol: SymbolAddress) -> bool {
    #[cfg(all(windows, target_env = "msvc", not(target_feature = "crt-static")))]
    {
        // MSVC may take the address of a local import thunk. The IAT entry
        // holds the actual UCRT address returned by GetProcAddress.
        unsafe extern "C" {
            #[link_name = "__imp_exit"]
            static EXIT_ADDRESS: unsafe extern "C" fn(i32) -> !;
        }
        // SAFETY: this is the executable's immutable, resolved exit import.
        if symbol.0 == unsafe { EXIT_ADDRESS } as *const () as usize as u64 {
            return true;
        }
    }
    symbol.0 == libc::exit as *const () as usize as u64
}
