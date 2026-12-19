//! Materialize the exact effects and results of one proved call at its
//! authored instruction, rejoining the ordinary call on a guard miss.

use super::*;
use crate::evaluate::{CallResult, Effect, LocalAddress, LocalWrite, Stored};

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn folded_call(
        &mut self,
        instruction: &Instruction,
        plan: &evaluate::Replacement,
        temporary: Option<&Value<'m, 'ctx>>,
    ) -> Result<(), CodegenError> {
        let Some(validation) = &plan.validation else {
            return self.replace_call(instruction, plan, temporary);
        };
        let context = self.value(validation.context)?;
        let slow = self.module.append_basic_block(self.native, "original")?;
        let done = self.module.append_basic_block(self.native, "join")?;
        // Test in read order: don't speculate later loads across an earlier
        // mismatch. Neither branch has yet executed the original effect.
        for read in &validation.reads {
            let next = self.module.append_basic_block(self.native, "matches")?;
            let ty = self.types.int(read.bytes as u32 * 8)?;
            let address = self.bytes_at(&context, read.offset as u64)?;
            let actual = self.load(ty, &address, 1)?;
            let expected = data_image::integer(self.module, ty, read.bits)?;
            let matches = self
                .builder
                .build_icmp(Ip::Equal, &actual, &expected, c"")?;
            self.builder.build_cond_br(&matches, &next, &slow)?;
            self.builder.position_at_end(&next)?;
        }
        self.replace_call(instruction, plan, temporary)?;
        let fast = self.builder.insertion_block()?;
        let results = instruction
            .results
            .iter()
            .map(|&id| self.value(id))
            .collect::<Result<Vec<_>, _>>()?;
        self.builder.build_br(&done)?;
        self.builder.position_at_end(&slow)?;
        let InstructionKind::Call {
            callee,
            context,
            arguments,
            inlining,
        } = &instruction.kind
        else {
            unreachable!("only calls have guarded replacements")
        };
        // Preserve the original site (including inherited definition policy)
        // unless this particular residual call needs a stack boundary.
        let request = match validation.fallback {
            jai_base::Inlining::Never => jai_base::Inlining::Never,
            _ => *inlining,
        };
        self.emit_call(instruction, callee, *context, arguments, request)?;
        self.builder.build_br(&done)?;
        let original = self.builder.insertion_block()?;
        self.builder.position_at_end(&done)?;
        for (&id, value) in instruction.results.iter().zip(results) {
            let phi = self.builder.build_phi(value.ty(), c"")?;
            let other = self.value(id)?;
            phi.add_incoming(&[(&value, &fast), (&other, &original)])?;
            self.bind(id, Rc::new(phi));
        }
        Ok(())
    }

    fn local_address(&mut self, at: LocalAddress) -> Result<Value<'m, 'ctx>, CodegenError> {
        let slot = self.place(at.place)?;
        self.bytes_at(&slot, at.offset.into())
    }

    pub(super) fn write_locals(&mut self, writes: &[LocalWrite]) -> Result<(), CodegenError> {
        for write in writes {
            let destination = self.local_address(write.destination)?;
            match &write.value {
                Stored::Bytes(bytes) => {
                    let source = self.static_bytes(StaticBytes::Initializer(bytes))?;
                    self.copy_disjoint(&destination, &source, bytes.len() as u64)?;
                },
                Stored::Pointer(at) => {
                    let pointer = self.local_address(*at)?;
                    self.store(&pointer, &destination, 1)?;
                },
            }
        }
        Ok(())
    }

    fn replace_call(
        &mut self,
        instruction: &Instruction,
        plan: &evaluate::Replacement,
        temporary: Option<&Value<'m, 'ctx>>,
    ) -> Result<(), CodegenError> {
        match &plan.effect {
            Effect::Pure => {},
            Effect::Writes(writes) => self.write_locals(writes)?,
            Effect::Output(output) => {
                let size = output.bytes.len() as u64;
                let initial = self.static_bytes(StaticBytes::Output(&output.bytes))?;
                let data = if let Some(scratch) = temporary {
                    self.copy_disjoint(scratch, &initial, size)?;
                    scratch
                } else {
                    &initial
                };
                let count = self.module.const_int(self.types.int(64)?, size, false)?;
                self.write_output(data.clone(), count, output.error)?;
            },
        }
        for (&id, result) in instruction.results.iter().zip(&plan.results) {
            let ty = self.lir_type(id);
            let v = match result {
                CallResult::Aggregate(bytes) => {
                    // Read exactly like an ordinary output slot. In particular do
                    // not cache a raw pointer that bypasses a guarded result phi.
                    let slot = self.static_bytes(StaticBytes::Result(bytes, ty))?;
                    self.read_value(slot, ty)?
                },
                CallResult::Scalar(bits) => {
                    let native = self.types.ty(ty)?;
                    if let Some(width) = self.types.emitter.float_bits(ty) {
                        let int =
                            data_image::integer(self.module, self.types.int(width.into())?, *bits)?;
                        self.module.const_bitcast(&int, native)?
                    } else {
                        data_image::integer(self.module, native, *bits)?
                    }
                },
            };
            self.bind(id, Rc::new(v));
        }
        Ok(())
    }
}
