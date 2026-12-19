//! The native Output host effect transfers its result along the resume edge.

use super::*;

pub(crate) enum OutputData<'a> {
    Bytes(&'a [u8]),
    String(ValueId),
}

pub(crate) struct OutputEffect<'a> {
    pub data: OutputData<'a>,
    pub error: bool,
    pub result: Option<ValueId>,
    pub resume: BlockId,
}

impl LlvmModuleEmitter<'_> {
    /// The one native protocol shared by execution and residual code.
    pub(crate) fn output_effect<'a>(
        &self,
        function: &Function,
        effect: &'a jai_jir::HostEffect,
    ) -> Option<OutputEffect<'a>> {
        let jai_jir::HostEffectRequest::Output { bytes, error } = &effect.request else {
            return None;
        };
        if !effect.additional_results.is_empty() || !effect.resume_arguments.is_empty() {
            return None;
        }
        let data = match effect.arguments.as_slice() {
            [] if !bytes.is_empty() => OutputData::Bytes(bytes),
            [format, text]
                if matches!(
                    self.defining_constant(function, *format),
                    Some(ConstantValue::String(raw)) if raw == b"%s"
                ) && self.is_primitive_type(
                    function.values[text.0 as usize].ty,
                    PrimitiveType::String,
                ) =>
            {
                OutputData::String(*text)
            },
            _ => return None,
        };
        Some(OutputEffect {
            data,
            error: *error,
            result: effect.result,
            resume: effect.resume,
        })
    }
}

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn emit_output(&mut self, effect: OutputEffect<'_>) -> Result<(), CodegenError> {
        let OutputEffect {
            data,
            error,
            result,
            resume,
        } = effect;
        let (data, count) = match data {
            OutputData::Bytes(bytes) => (
                self.static_bytes(StaticBytes::Output(bytes))?,
                self.module
                    .const_int(self.types.int(64)?, bytes.len() as u64, false)?,
            ),
            OutputData::String(id) => {
                let value = self.value(id)?;
                (
                    self.builder.build_extract_value(&value, 1, c"")?,
                    self.builder.build_extract_value(&value, 0, c"")?,
                )
            },
        };
        let value = self.write_output(data, count, error)?;
        let destination = resume.0 as usize;
        if let Some(result) = result {
            // Result names the resume parameter, not a standalone JIR SSA row.
            let phi = self.value(result)?;
            let converted = self.integer_cast(&value, phi.ty(), false)?;
            let value = converted.as_ref().unwrap_or(&value);
            phi.add_incoming(&[(value, &self.builder.insertion_block()?)])?;
        }
        self.builder.build_br(&self.blocks[destination])?;
        Ok(())
    }

    pub(super) fn write_output(
        &mut self,
        data: Value<'m, 'ctx>,
        count: Value<'m, 'ctx>,
        error: bool,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let count_ty = self.types.int(64)?;
        let value = if self.types.emitter.is_wasm64() {
            self.wasm_write_string_call(&count, &data, error)?;
            count
        } else {
            let fd = self
                .module
                .const_int(count_ty, if error { 2 } else { 1 }, false)?;
            self.named_call(jai_runtime_abi::WRITE_BYTES_SYMBOL, count_ty, &[
                &fd, &data, &count,
            ])?
        };
        Ok(value)
    }
}
