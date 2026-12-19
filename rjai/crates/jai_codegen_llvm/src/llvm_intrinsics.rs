//! Resolve intrinsic overload spellings and signatures against the loaded LLVM.

use super::*;

/// Check an LLVM intrinsic spelling against the loaded code-generation provider.
pub(crate) fn validate_llvm_intrinsic_name(
    symbol: &str,
    source: jai_jir::SourceSpan,
) -> Result<(), CodegenError> {
    let llvm = jai_llvm::Llvm::load()?;
    if !llvm.recognizes_intrinsic(symbol) {
        return Err(CodegenError::UnsupportedInstruction(format!(
            "unknown or malformed LLVM intrinsic `{symbol}`"
        ))
        .at_source(Some(source)));
    }
    Ok(())
}

impl LlvmModuleEmitter<'_> {
    /// Validate a concrete intrinsic declaration and retain its source location.
    pub fn validate_llvm_intrinsic_declaration(
        &self,
        symbol: &str,
        ty: Option<jai_semantic_model::TypeId>,
        source: jai_jir::SourceSpan,
    ) -> Result<(), CodegenError> {
        validate_llvm_intrinsic_name(symbol, source)?;
        let Some(jai_semantic_model::Type::Procedure {
            parameters,
            returns,
            generic_parameters,
            variadic_parameter,
            ..
        }) = ty.and_then(|ty| self.types.get(ty))
        else {
            return Err(CodegenError::InvalidFunction(format!(
                "LLVM intrinsic `{symbol}` has no checked procedure signature"
            ))
            .at_source(Some(source)));
        };
        // The base must exist even for an unused generic, but its
        // overload spelling is checked only after a concrete specialization.
        if !generic_parameters.is_empty()
            || parameters.iter().any(|parameter| {
                parameter.policy != jai_semantic_model::ProcedureParameterPolicy::Runtime
            })
        {
            return Ok(());
        }
        if !symbol.split('.').all(|part| {
            !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        }) {
            return Err(CodegenError::UnsupportedInstruction(format!(
                "unknown or malformed LLVM intrinsic `{symbol}`"
            ))
            .at_source(Some(source)));
        }
        let signature = jai_semantic_model::ExecutableSignature {
            parameters: parameters.iter().map(|parameter| parameter.ty).collect(),
            returns: returns.clone(),
            calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
            context_type: None,
            variadic: variadic_parameter.is_some(),
            compile_time_only: false,
        };
        self.llvm_intrinsic_name(symbol, &signature)
            .map(|_| ())
            .map_err(|error| error.at_source(Some(source)))
    }

    pub(crate) fn llvm_intrinsic_name(
        &self,
        symbol: &str,
        signature: &jai_semantic_model::ExecutableSignature,
    ) -> Result<String, CodegenError> {
        let llvm = jai_llvm::Llvm::load()?;
        if !llvm.recognizes_intrinsic(symbol) {
            return Err(CodegenError::UnsupportedInstruction(format!(
                "unknown LLVM intrinsic `{symbol}`"
            )));
        }
        if signature.has_context() || signature.variadic {
            return Err(CodegenError::UnsupportedInstruction(format!(
                "LLVM intrinsic `{symbol}` cannot have a context or variadic signature"
            )));
        }
        let context = Context::new(llvm)?;
        let types = TypeCache::new(self, &context);
        types.canonical_intrinsic(symbol, &types.intrinsic_type(signature)?)
    }
}

impl<'ctx> TypeCache<'_, '_, 'ctx> {
    pub(crate) fn intrinsic_type(
        &self,
        sig: &jai_semantic_model::ExecutableSignature,
    ) -> Result<jai_llvm::FunctionType<'ctx>, CodegenError> {
        let params = sig
            .parameters
            .iter()
            .map(|&id| self.ty(id))
            .collect::<Result<Vec<_>, _>>()?;
        let ret = match sig.returns.as_slice() {
            [] => self.context.void_type()?,
            [one] => self.ty(*one)?,
            many => self.context.struct_type(
                &many
                    .iter()
                    .map(|&id| self.ty(id))
                    .collect::<Result<Vec<_>, _>>()?,
                false,
            )?,
        };
        Ok(self.context.function_type(ret, &params, false)?)
    }

    pub(crate) fn canonical_intrinsic(
        &self,
        symbol: &str,
        ty: &jai_llvm::FunctionType<'ctx>,
    ) -> Result<String, CodegenError> {
        let (base, canonical) = self.context.intrinsic_names(symbol, ty).map_err(|error| {
            CodegenError::UnsupportedInstruction(format!(
                "invalid declaration for LLVM intrinsic `{symbol}`: {error}"
            ))
        })?;
        if symbol != base && symbol != canonical {
            return Err(CodegenError::UnsupportedInstruction(format!(
                "malformed LLVM intrinsic `{symbol}` for its signature (expected `{canonical}`)"
            )));
        }
        Ok(canonical)
    }
}
