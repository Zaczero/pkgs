//! Runtime check procedures and target-specific fault delivery.

use jai_semantic_model::CallingConvention;

use super::*;

/// Program-wide definitions available to all code generation units.
#[derive(Clone, Copy, Default)]
pub(super) struct CheckHooks([Option<CallingConvention>; CheckHook::ALL.len()]);

impl CheckHooks {
    pub(super) fn select_external(&mut self, hook: CheckHook) {
        self.0[hook as usize] = Some(CallingConvention::C);
    }

    pub(super) fn convention(&self, hook: CheckHook) -> Option<CallingConvention> {
        self.0[hook as usize]
    }

    /// Standalone emission opts in by name. A local provider supersedes
    /// the external C default, but cannot enable an unselected check.
    pub(super) fn resolve_local(
        &mut self,
        symbol: &str,
        body: &LlvmEmissionFunction<'_>,
        types: &TypeInterner,
    ) -> Result<(), CodegenError> {
        if matches!(body, LlvmEmissionFunction::Standalone(_))
            && CheckHook::from_symbol(symbol).is_some_and(|hook| self.contains(hook))
        {
            self.admit(symbol, || body.function(), types)?;
        }
        Ok(())
    }

    /// Inspect the actual definition, including when published under an alias,
    /// before any module can issue an implicitly typed call to it.
    pub(super) fn admit<'a>(
        &mut self,
        symbol: &str,
        body: impl FnOnce() -> &'a Function,
        types: &TypeInterner,
    ) -> Result<(), CodegenError> {
        if let Some(hook) = CheckHook::from_symbol(symbol) {
            let function = body();
            let signature = &function.signatures[&function.signature];
            let Some(convention) = hook.convention(signature, types) else {
                let params = hook.parameter_names().collect::<Vec<_>>().join(", ");
                return Err(CodegenError::SourceOperation {
                    message: format!(
                        "incompatible signature for runtime check hook `{symbol}`: expected ({params}) with #no_context or #c_call and no return values"
                    ),
                });
            };
            self.0[hook as usize] = Some(convention);
        }
        Ok(())
    }

    pub(super) fn contains(&self, hook: CheckHook) -> bool {
        self.convention(hook).is_some()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DivisionByZeroFault {
    /// An x86 hardware divide fault provides the target's arithmetic signal.
    X86HardwareDivide,
    /// Hosted Linux AArch64 raises the target's SIGFPE through libc.
    LinuxSignal,
    /// Hosted Windows ARM64 raises EXCEPTION_INT_DIVIDE_BY_ZERO through kernel32.
    WindowsException,
    /// Hosted wasm reports through the selected runtime before trapping.
    WasmReport,
    /// LLVM's trap intrinsic is available without a hosted runtime.
    LlvmTrap,
}
impl<'a> LlvmModuleEmitter<'a> {
    /// Select the divide-by-zero mechanism from target and delivery capabilities.
    pub(crate) fn division_by_zero_fault(&self) -> DivisionByZeroFault {
        match (self.target.physical(), self.target.delivery()) {
            (physical, _) if physical.supports_x64_asm() => DivisionByZeroFault::X86HardwareDivide,
            (
                jai_semantic_model::Target::LinuxArm64,
                jai_semantic_model::TargetDelivery::Hosted,
            ) => DivisionByZeroFault::LinuxSignal,
            (
                jai_semantic_model::Target::WindowsArm64,
                jai_semantic_model::TargetDelivery::Hosted,
            ) => DivisionByZeroFault::WindowsException,
            (jai_semantic_model::Target::Wasm64, jai_semantic_model::TargetDelivery::Hosted) => {
                DivisionByZeroFault::WasmReport
            },
            _ => DivisionByZeroFault::LlvmTrap,
        }
    }
}
