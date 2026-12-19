//! Hosted process policy and per-thread Context routing.

use crate::{CodegenError, EmittedLlvmModule};

mod native;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContextStack {
    CellOnly,
    Hosted,
    Unhosted,
}

/// Native startup or standalone Context support. Only hosted Unix executables
/// install the SIGPIPE policy before the CRT calls the program entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeHostedStartup {
    hosted_executable: bool,
    context_stack: ContextStack,
}

impl NativeHostedStartup {
    /// Emit hosted initialization support for a binary with an authored `main`.
    pub fn for_external_main() -> Self {
        Self {
            hosted_executable: true,
            context_stack: ContextStack::Hosted,
        }
    }

    pub fn without_context_runtime(mut self) -> Self {
        self.context_stack = ContextStack::CellOnly;
        self
    }

    /// Define only the TLS cell used by direct ContextPush/Restore lowering.
    pub fn context_storage_only() -> Self {
        Self {
            hosted_executable: false,
            context_stack: ContextStack::CellOnly,
        }
    }

    /// Define context stack hooks without a C main or hosted constructor array.
    pub fn context_runtime_only() -> Self {
        Self {
            hosted_executable: false,
            context_stack: ContextStack::Hosted,
        }
    }

    /// The program explicitly uses the TLS hooks but owns startup, so a
    /// stack overflow must trap rather than relying on an initialized libc.
    pub fn direct_context_runtime() -> Self {
        Self {
            hosted_executable: false,
            context_stack: ContextStack::Unhosted,
        }
    }

    /// Match the TLS model of the startup definition. Both direct and
    /// hosted executables are present at process startup.
    pub fn context_publication(&self) -> crate::ContextPublication {
        if self.hosted_executable || self.context_stack == ContextStack::Unhosted {
            crate::ContextPublication::ExecutableCell
        } else {
            crate::ContextPublication::LibraryCell
        }
    }

    pub fn emit_llvm_ir(
        &self,
        target: &jai_semantic_model::FrozenTarget,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let context = jai_llvm::Context::new(jai_llvm::Llvm::load()?)?;
        let module = self.build(&context, target)?;
        module.set_target_triple(target.codegen_triple())?;
        module.verify()?;
        Ok(EmittedLlvmModule::without_snapshot_requirements(
            module.print_ir()?,
        ))
    }
}

/// Runtime providers for a hosted WebAssembly module. The host calls the
/// exported Jai entry point; this object supplies process arguments and
/// per-thread Context routing without libc.
///
/// In a shared-memory build, wasm-ld initializes shared data and the primary's
/// static TLS; the primary runtime entry initializes process arguments before
/// workers join. The primary allocates each joining instance's stack and TLS
/// through the selected allocator. Before entering source code the host sets
/// `__stack_pointer` to the aligned stack top, sets `__jai_wasm_stack_floor`
/// (when exported) to its nonzero base, and calls `__wasm_init_tls`. Retain
/// both allocations until the worker has finished and joined.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WasmHostedStartup {
    shared_memory_context: bool,
}

impl WasmHostedStartup {
    pub fn new() -> Self {
        Self::default()
    }

    /// Use TLS for Context routing when the final link explicitly selects
    /// shared memory. Its host initializes a distinct TLS block per instance.
    pub fn with_shared_memory_context(mut self) -> Self {
        self.shared_memory_context = true;
        self
    }

    /// Code and startup must agree whether the cell lives in instance TLS.
    pub fn context_publication(&self) -> crate::ContextPublication {
        if self.shared_memory_context {
            crate::ContextPublication::SharedMemoryCell
        } else {
            crate::ContextPublication::ExecutableCell
        }
    }

    pub fn emit_llvm_ir(
        &self,
        target: &jai_semantic_model::FrozenTarget,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let context = jai_llvm::Context::new(jai_llvm::Llvm::load()?)?;
        let module = self.build(&context, target)?;
        module.set_target_triple(target.codegen_triple())?;
        module.verify()?;
        Ok(EmittedLlvmModule::without_snapshot_requirements(
            module.print_ir()?,
        ))
    }
}
