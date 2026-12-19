//! Publication of the lexical Context for consumers outside the Jai call ABI.

pub(crate) use jai_runtime_abi::CURRENT_CONTEXT_TLS_SYMBOL;

/// How ContextPush and ContextRestore make the current binding observable.
/// Jai calls always receive their lexical Context pointer independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextPublication {
    /// No secondary publication or runtime storage.
    LexicalOnly,
    /// Store directly in the executable's current-Context cell.
    ExecutableCell,
    /// Store directly in a cell that may be loaded after process startup.
    LibraryCell,
    /// Use the TLS block initialized for each shared-memory Wasm instance.
    SharedMemoryCell,
}

impl ContextPublication {
    /// Definitions and references must agree. A single initial-exec access in
    /// a DSO reserves static TLS for the whole image, which can exhaust the
    /// loader's surplus at dlopen. PIEs also use PIC but are present at startup.
    pub(crate) fn tls_mode(
        self,
        target: &jai_semantic_model::FrozenTarget,
    ) -> Option<jai_llvm::ThreadLocalMode> {
        use jai_llvm::ThreadLocalMode;
        use jai_semantic_model::TargetOs;
        match target.physical().os() {
            TargetOs::Linux if self != Self::LibraryCell || target.freestanding() => {
                Some(ThreadLocalMode::InitialExec)
            },
            TargetOs::Windows if target.standalone_coff() => None,
            TargetOs::Linux | TargetOs::Windows | TargetOs::Macos => {
                Some(ThreadLocalMode::GeneralDynamic)
            },
            TargetOs::Wasm if self == Self::SharedMemoryCell => Some(ThreadLocalMode::InitialExec),
            TargetOs::Wasm => None,
        }
    }
}
