//! The native builder's location policy and its ordered variable records.

use jai_llvm::{DebugLocation, DiBuilder, FunctionType};

use super::*;
use crate::debug::{DebugConstantOperand, DebugEvent, FunctionDebug};

#[derive(Clone, Copy)]
pub(super) enum DebugPolicy<'m, 'ctx> {
    None,
    Located(DebugLocation<'m, 'ctx>),
    /// Suppressed instructions and prologue setup have no ordinary location;
    /// calls still need the containing subprogram's line-zero location.
    Unlocated(DebugLocation<'m, 'ctx>),
}

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn set_debug_policy(
        &mut self,
        policy: DebugPolicy<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let old = std::mem::replace(&mut self.debug_policy, policy);
        if matches!(policy, DebugPolicy::None) && !matches!(old, DebugPolicy::None) {
            self.builder.set_current_debug_location2(None)?;
        }
        self.set_location(false)
    }

    pub(super) fn set_location(&mut self, call: bool) -> Result<(), CodegenError> {
        let loc = match self.debug_policy {
            DebugPolicy::Located(loc) => Some(loc),
            DebugPolicy::Unlocated(loc) if call => Some(loc),
            _ => None,
        };
        // Plain builds never call the debug setter, including for every call.
        if loc.is_none() && matches!(self.debug_policy, DebugPolicy::None) {
            return Ok(());
        }
        Ok(self.builder.set_current_debug_location2(loc)?)
    }

    pub(super) fn call_with_location(
        &mut self,
        signature: &FunctionType<'ctx>,
        function: &Value<'_, 'ctx>,
        args: &[&Value<'_, 'ctx>],
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        self.located_call(|b| b.build_call2(signature, function, args, c""))
    }

    pub(super) fn located_call(
        &mut self,
        call: impl FnOnce(&mut Builder<'m, 'ctx>) -> Result<Value<'m, 'ctx>, jai_llvm::LlvmError>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        if matches!(self.debug_policy, DebugPolicy::Unlocated(_)) {
            self.set_location(true)?;
        }
        let value = call(&mut self.builder)?;
        if matches!(self.debug_policy, DebugPolicy::Unlocated(_)) {
            self.set_location(false)?;
        }
        Ok(value)
    }

    pub(super) fn asm(&mut self, template: &str, constraints: &str) -> Result<(), CodegenError> {
        if matches!(self.debug_policy, DebugPolicy::Unlocated(_)) {
            self.set_location(true)?;
        }
        super::asm(
            self.types,
            self.module,
            &mut self.builder,
            template,
            constraints,
        )?;
        if matches!(self.debug_policy, DebugPolicy::Unlocated(_)) {
            self.set_location(false)?;
        }
        Ok(())
    }

    /// Only a place bound to the incoming ABI pointer needs a separate
    /// address home. A local copy has its own stable storage already.
    pub(super) fn incoming_home(&self, id: ValueId, place: PlaceId) -> bool {
        self.raw_values
            .get(&id)
            .zip(self.places[place.0 as usize].as_ref())
            .is_some_and(|(raw, home)| Rc::ptr_eq(raw, home))
    }

    pub(super) fn debug_parameters(
        &self,
        di: &DiBuilder<'m, 'ctx>,
        debug: &FunctionDebug<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let block = self.builder.insertion_block()?;
        for &(id, pointer, variable) in &debug.entry {
            let (value, expression) = if let Some(place) = pointer {
                (self.place(place)?, debug.expressions.empty)
            } else if self
                .types
                .emitter
                .uses_aggregate_storage(self.lir_type(id))?
            {
                (self.value(id)?, debug.expressions.deref)
            } else {
                (self.value(id)?, debug.expressions.empty)
            };
            di.insert_dbg_value_record_at_end(
                &value,
                variable.node,
                expression,
                debug.unattributed,
                &block,
            )?;
        }
        Ok(())
    }

    /// The caller emits all rows before the current JIR terminator. Internal
    /// check/comparison continuations have already positioned the body builder.
    pub(super) fn debug_events(
        &mut self,
        di: &DiBuilder<'m, 'ctx>,
        debug: &FunctionDebug<'m, 'ctx>,
        events: &[DebugEvent<'m, 'ctx>],
    ) -> Result<(), CodegenError> {
        let block = self.builder.insertion_block()?;
        for event in events {
            let (value, variable, expression) = match event {
                DebugEvent::Unavailable(variable) => (
                    Rc::new(self.module.get_poison(self.types.ptr()?)?),
                    *variable,
                    debug.expressions.empty,
                ),
                // A lifetime-wide declare would falsely make locals available
                // before assignment; emit the address value at the store instead.
                DebugEvent::Place(place, spill, variable) => {
                    let home = self.place(*place)?;
                    if let Some(spill) = spill {
                        // A call can clobber a computed or incoming
                        // address register. Save just the address so the debugger
                        // follows assignments without relying on DW_OP_entry_value.
                        let alignment = align(self.types.emitter.target.pointer_align())?;
                        let slot = self.slot(self.types.ptr()?, alignment)?;
                        self.store(&home, &slot, alignment)?;
                        if spill.reload_parameter {
                            // End the ABI register's live range at the prologue
                            // store. Otherwise LLVM spills it before the first
                            // CodeView record, losing arguments at entry. Only
                            // rebind the initialized home, never the SSA input.
                            let address = self.load(self.types.ptr()?, &slot, alignment)?;
                            self.places[place.0 as usize] = Some(Rc::new(address));
                        }
                        (Rc::new(slot), *variable, spill.expression)
                    } else {
                        (home, *variable, debug.expressions.deref)
                    }
                },
                DebugEvent::Constant(part, variable) => {
                    let value = match part.native {
                        DebugConstantOperand::Scalar {
                            ty,
                            constant: Some(id),
                        } => data_image::constant(self.types, self.module, self.symbols, ty, id)?,
                        DebugConstantOperand::Scalar { ty, constant: None } => {
                            self.module.const_null(self.types.ty(ty)?)?
                        },
                        DebugConstantOperand::ZeroInteger(bits) => {
                            self.module.const_null(self.types.int(bits)?)?
                        },
                        DebugConstantOperand::NullPointer => {
                            self.module.const_null(self.types.ptr()?)?
                        },
                    };
                    let expression = if let Some((offset, size)) = part.fragment {
                        di.create_expression(&[0x1000, offset, size])?
                    } else {
                        debug.expressions.empty
                    };
                    (Rc::new(value), *variable, expression)
                },
            };
            di.insert_dbg_value_record_at_end(
                &value,
                variable.node,
                expression,
                variable.loc,
                &block,
            )?;
        }
        Ok(())
    }
}
