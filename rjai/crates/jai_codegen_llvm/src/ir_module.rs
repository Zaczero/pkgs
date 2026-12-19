//! Module inputs and IR inspection after native construction and verification.

use super::*;
pub(crate) enum ModuleFunctions<'f> {
    Standalone(&'f [(&'f str, &'f Function)]),
    Certified {
        program: &'f jai_jir::CertifiedJirProgram,
        functions: &'f [(&'f str, jai_jir::CertifiedJirFunction<'f>)],
        debug: Option<&'f jai_jir::PreparedNativeDebug<'f>>,
    },
}

impl TypeCache<'_, '_, '_> {
    pub(crate) fn validate_wasm_memory_intrinsic_signature(
        &self,
        intrinsic: crate::wasm_intrinsics::WasmMemoryIntrinsic,
        signature: &jai_semantic_model::ExecutableSignature,
    ) -> Result<(), CodegenError> {
        let expected_parameters = intrinsic.parameters();
        if signature.has_context()
            || signature.variadic
            || signature.parameters.len() != expected_parameters.len()
            || signature.returns.len() != 1
            || self.ty(signature.returns[0])?.integer_width() != Some(64)
        {
            return Err(CodegenError::SourceOperation {
                message: format!(
                    "`{}` has an invalid wasm64 intrinsic signature",
                    intrinsic.symbol()
                ),
            });
        }
        for (index, expected) in expected_parameters.iter().enumerate() {
            if self.ty(signature.parameters[index])?.integer_width() != Some(*expected) {
                return Err(CodegenError::SourceOperation {
                    message: format!(
                        "`{}` parameter {index} must have LLVM type i{expected}",
                        intrinsic.symbol()
                    ),
                });
            }
        }
        Ok(())
    }
}

impl LlvmModuleEmitter<'_> {
    pub(crate) fn validate_wasm_intrinsic_target(&self, symbol: &str) -> Result<(), CodegenError> {
        if crate::wasm_intrinsics::WasmMemoryIntrinsic::is_unsupported_memory32(symbol) {
            return Err(CodegenError::SourceOperation {
                message: format!("`{symbol}` is not supported by the wasm64 target"),
            });
        }
        if crate::wasm_intrinsics::WasmMemoryIntrinsic::from_symbol(symbol).is_some()
            && !self.is_wasm64()
        {
            return Err(CodegenError::SourceOperation {
                message: format!("`{symbol}` requires a wasm64 target"),
            });
        }
        Ok(())
    }
    pub(crate) fn emit_module_with_typed_environment_impl(
        &self,
        input: ModuleFunctions<'_>,
        provided: Option<&TypedConstantEnvironment<'_>>,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        self.emit_module_partition(input, provided, None)
    }

    pub(crate) fn emit_module_partition(
        &self,
        input: ModuleFunctions<'_>,
        provided: Option<&TypedConstantEnvironment<'_>>,
        partition: Option<crate::cgu::Partition<'_>>,
    ) -> Result<EmittedLlvmModule, CodegenError> {
        let llvm = jai_llvm::Llvm::load()?;
        let context = jai_llvm::Context::new(llvm)?;
        let (module, snapshot_requirements) = crate::build_module(
            self,
            &context,
            input,
            provided,
            partition,
            LlvmOutputFormat::Ir,
        )?;
        module.set_target_triple(self.target.codegen_triple())?;
        module.verify()?;
        Ok(EmittedLlvmModule {
            ir: module.print_ir()?,
            snapshot_requirements,
        })
    }
}
