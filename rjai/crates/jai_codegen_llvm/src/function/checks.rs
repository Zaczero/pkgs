//! Checked scalar operations and their target-native failure edges.

use jai_base::RuntimeCheckMode;
use jai_llvm::{Attribute, AttributeIndex};

use super::*;
use crate::runtime_checks::DivisionByZeroFault;

struct CheckSite<'m, 'ctx> {
    line: u64,
    file: CheckFile<'m, 'ctx>,
    frame: Option<(Native<'m, 'ctx>, u32)>,
}

/// Private arithmetic helpers share one line argument. Most calls need
/// just the operation line; only expansions can suspend on a different line.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ArithmeticTrace {
    Untraced,
    Direct,
    Expanded,
}

/// One validated ABI per hook and code generation unit. The C boundary
/// belongs to the provider, never to a private forwarding call.
pub(super) struct Provider<'m, 'ctx> {
    forwarder: std::cell::OnceCell<LlFunction<'m, 'ctx>>,
    signature: abi::LoweredSignature<'ctx>,
    function: Native<'m, 'ctx>,
}

impl<'m, 'ctx> Provider<'m, 'ctx> {
    fn build_forwarder(
        &self,
        module: &'m Module<'ctx>,
        emitter: &LlvmModuleEmitter<'_>,
        hook: CheckHook,
    ) -> Result<LlFunction<'m, 'ctx>, CodegenError> {
        let helper =
            module.add_function(&format!("jai.report.{}", hook.symbol()), &self.signature.ty)?;
        helper.as_value()?.set_linkage(Linkage::Private)?;
        abi::target_definition_attributes(emitter, &helper)?;
        let mut builder = module.builder()?;
        builder.position_at_end(&module.append_basic_block(&helper, "entry")?)?;
        let args = (0..self.signature.parameters.len())
            .map(|i| helper.parameter(i))
            .collect::<Result<Vec<_>, _>>()?;
        self.emit(&mut builder, &args.iter().collect::<Vec<_>>())?;
        builder.build_ret_void()?;
        Ok(helper)
    }

    fn emit(
        &self,
        builder: &mut Builder<'m, 'ctx>,
        args: &[&Value<'m, 'ctx>],
    ) -> Result<Value<'m, 'ctx>, jai_llvm::LlvmError> {
        let call = builder.build_call2(&self.signature.ty, &self.function, args, c"")?;
        self.signature.apply_to_call(&call)?;
        call.add_call_site_attribute(AttributeIndex::Function, Attribute::Cold)?;
        Ok(call)
    }
}

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn guard<F>(
        &mut self,
        condition: &Value<'m, 'ctx>,
        fatal: bool,
        failure: F,
    ) -> Result<(), CodegenError>
    where
        F: FnOnce(&mut Self) -> Result<(), CodegenError>,
    {
        self.guard_when(condition, true, fatal, failure)
    }
    fn guard_when<F>(
        &mut self,
        condition: &Value<'m, 'ctx>,
        valid_if_set: bool,
        fatal: bool,
        failure: F,
    ) -> Result<(), CodegenError>
    where
        F: FnOnce(&mut Self) -> Result<(), CodegenError>,
    {
        // LLVM's builder may already have folded the check (e.g. fixed[1]).
        // Returning checks still need the failure edge for provider validation
        // and any values merged at the continuation.
        if fatal && condition.constant_u64_bits()? == Some(u64::from(valid_if_set)) {
            return Ok(());
        }
        // At O0 keep each debug check, report and continuation together.
        // Interleaving unrelated statements splits a single source line into
        // multiple breakpoint addresses in CDB and repeated steps in GDB.
        let (ok, fail) =
            if !self.types.emitter.optimized && self.types.emitter.debug_format.is_some() {
                let fail = self.builder.insertion_block()?.insert_after("guard.fail")?;
                (fail.insert_after("guard.ok")?, fail)
            } else {
                (
                    self.module.append_basic_block(self.native, "guard.ok")?,
                    self.module.append_basic_block(self.native, "guard.fail")?,
                )
            };
        // Optimizing pipelines lower expect to branch weights. At O0 an
        // intervening intrinsic can force the compare into a register.
        let likely;
        let condition = if self.types.emitter.optimized {
            let expected = self
                .module
                .const_int(condition.ty(), u64::from(valid_if_set), false)?;
            let ty = condition.ty();
            let signature = self.types.context.function_type(ty, &[ty, ty], false)?;
            let name = "llvm.expect.i1";
            let callee = if let Some(value) = self.symbols.get(name) {
                Rc::clone(value)
            } else {
                let function = self.module.get_or_add_function(name, &signature)?;
                let value = Rc::new(function.as_value()?);
                self.symbols.insert(name.into(), Rc::clone(&value));
                value
            };
            likely = self.call_with_location(&signature, &callee, &[condition, &expected])?;
            &likely
        } else {
            condition
        };
        let (yes, no) = if valid_if_set {
            (&ok, &fail)
        } else {
            (&fail, &ok)
        };
        self.builder.build_cond_br(condition, yes, no)?;
        self.builder.position_at_end(&fail)?;
        failure(self)?;
        if fatal {
            self.call_intrinsic("llvm.trap", &[], &[])?;
            self.builder.build_unreachable()?;
        } else {
            self.builder.build_br(&ok)?;
        }
        self.builder.position_at_end(&ok)?;
        Ok(())
    }

    pub(super) fn wasm_write_string_call(
        &mut self,
        count: &Value<'m, 'ctx>,
        data: &Value<'m, 'ctx>,
        error: bool,
    ) -> Result<(), CodegenError> {
        let flag_ty = match self
            .wasm_output_flag
            .filter(|ty| ty.integer_width().is_some())
        {
            Some(ty) => ty,
            None => self.types.int(32)?,
        };
        let flag = self.module.const_int(flag_ty, u64::from(error), false)?;
        let call = self.named_call(WASM_WRITE_STRING, self.types.context.void_type()?, &[
            count, data, &flag,
        ])?;
        if flag_ty.integer_width() == Some(1) {
            call.add_call_site_attribute(AttributeIndex::Parameter(2), Attribute::ZeroExt)?;
        }
        Ok(())
    }

    pub(super) fn named_call(
        &mut self,
        symbol: &'static str,
        result: LlType<'ctx>,
        args: &[&Value<'m, 'ctx>],
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let sig = self.types.context.function_type(
            result,
            &args.iter().map(|value| value.ty()).collect::<Vec<_>>(),
            false,
        )?;
        let name = self.types.emitter.symbol(symbol);
        let function = if let Some(value) = self.symbols.get(&name) {
            Rc::clone(value)
        } else {
            let function = self.module.add_function(&name, &sig)?;
            abi::declaration_attributes(self.types.emitter, &function, symbol, None)?;
            let value = Rc::new(function.as_value()?);
            self.symbols.insert(name, Rc::clone(&value));
            value
        };
        self.call_with_location(&sig, &function, args)
    }

    /// Inline reports retain their location; outlined helpers use their own
    /// builder. Both use the same per-module provider signature and cold edge.
    fn check_call(
        &mut self,
        hook: CheckHook,
        args: &[&Value<'m, 'ctx>],
        outlined: Option<&mut Builder<'m, 'ctx>>,
    ) -> Result<(), CodegenError> {
        let provider = &mut self.checks.providers[hook as usize];
        let (provider, repeated) = if let Some(provider) = provider {
            (Rc::clone(provider), true)
        } else {
            let convention = self
                .checks
                .hooks
                .convention(hook)
                .ok_or_else(|| invalid("missing check provider"))?;
            let signature = abi::LoweredSignature::check_hook(
                self.types,
                hook,
                convention,
                args.iter().map(|value| value.ty()).collect(),
            )?;
            let name = self.types.emitter.symbol(hook.symbol());
            let function = if let Some(value) = self.symbols.get(&name) {
                Rc::clone(value)
            } else {
                let value = Rc::new(signature.declare(self.module, &name)?.as_value()?);
                self.symbols.insert(name, Rc::clone(&value));
                value
            };
            let resolved = Rc::new(Provider {
                signature,
                function,
                forwarder: Default::default(),
            });
            *provider = Some(Rc::clone(&resolved));
            (resolved, false)
        };
        // Wasm FastISel spills even constant narrow C arguments around
        // redundant masks. Share that work on repeated failure edges only.
        // Widening the C signature instead breaks bitcode linking with Clang.
        // Native debuggers need `up` from the hook to reach the original call.
        let emitter = self.types.emitter;
        if repeated
            && !emitter.optimized
            && emitter.is_wasm64()
            && outlined.is_none()
            && provider.signature.has_integer_extension()
        {
            let forwarder = provider
                .forwarder
                .get_or_try_init(|| provider.build_forwarder(self.module, emitter, hook))?;
            let call = self.located_call(|b| b.call(forwarder, args, ""))?;
            call.add_call_site_attribute(AttributeIndex::Function, Attribute::Cold)?;
            return Ok(());
        }
        match outlined {
            Some(builder) => provider.emit(builder, args)?,
            None => self.located_call(|builder| provider.emit(builder, args))?,
        };
        Ok(())
    }

    pub(super) fn check_report(
        &mut self,
        instruction: &Instruction,
        hook: CheckHook,
        args: &[&Value<'m, 'ctx>],
    ) -> Result<(), CodegenError> {
        if !self.types.emitter.check_hooks.contains(hook) {
            return Ok(());
        }
        let site = self.check_site(instruction)?;
        if let Some((slot, line)) = &site.frame {
            let line = self
                .module
                .const_int(self.types.int(32)?, u64::from(*line), false)?;
            self.store(&line, slot, 1)?;
        }
        let line = self
            .module
            .const_int(self.types.int(64)?, site.line, false)?;
        let mut args = args.to_vec();
        args.extend([&line, &site.file.address]);
        self.check_call(hook, &args, None)
    }

    fn check_site(
        &mut self,
        instruction: &Instruction,
    ) -> Result<CheckSite<'m, 'ctx>, CodegenError> {
        let int = self.types.int(64)?;
        let metadata = self.body.function().instruction_metadata(instruction.id);
        let (line, file) = if let Some(site) = &metadata.runtime_source {
            let filename = site.filename();
            let file = if let Some(file) = self.checks.files.get(filename) {
                file.clone()
            } else {
                let path = jai_base::path_to_bytes(&jai_base::path_from_string(filename));
                let initializer = self.module.const_string_in_context2(&path, true)?;
                let global = self
                    .module
                    .add_global(initializer.ty(), "__jai_check_file")?;
                global.set_global_constant(true)?;
                global.set_initializer(&initializer)?;
                global.as_value().set_linkage(Linkage::Private)?;
                global
                    .as_value()
                    .set_unnamed_addr(jai_llvm::UnnamedAddress::Global)?;
                let address = Rc::new(self.module.const_gep2(
                    self.types.int(8)?,
                    global.as_value(),
                    &[&self.module.const_null(int)?],
                )?);
                let file = CheckFile {
                    id: self.checks.files.len() + 1,
                    address,
                };
                self.checks.files.insert(filename.to_owned(), file.clone());
                file
            };
            (site.line_number(), file)
        } else if metadata.source.is_some() {
            return Err(invalid(format!(
                "runtime check instruction {} has no settled source site",
                instruction.id.0
            )));
        } else {
            (0, CheckFile {
                id: 0,
                address: Rc::new(self.module.const_null(self.types.ptr()?)?),
            })
        };
        // A generated report suspends its caller just like an explicit call.
        // Keep the operation line for the hook and the invocation for the node.
        let line = if line != 0
            && self.plan.canonical().context().is_none()
            && self
                .types
                .emitter
                .check_hooks
                .contains(CheckHook::CastBoundsDetailed)
        {
            line | jai_runtime_abi::CHECK_SITE_NO_CONTEXT
        } else {
            line
        };
        let frame = if let Some((slot, invocation)) =
            self.body.function().trace_check_site(instruction.id)
        {
            let operation =
                u32::try_from(line).map_err(|_| invalid("invalid traced runtime check line"))?;
            Some((self.place(slot)?, invocation.map_or(operation, |n| n.get())))
        } else {
            None
        };
        Ok(CheckSite { line, file, frame })
    }

    pub(super) fn emit_check(
        &mut self,
        instruction: &Instruction,
        kind: CheckKind,
        input: ValueId,
    ) -> Result<(), CodegenError> {
        match kind {
            CheckKind::Null(_) if !self.types.emitter.null_pointer_check => Ok(()),
            CheckKind::Null(site) => {
                let value = self.value(input)?;
                let zero = self.module.const_null(value.ty())?;
                let non_null = self.builder.build_icmp(Ip::NotEqual, &value, &zero, c"")?;
                self.guard(&non_null, true, |state| {
                    let ordinal =
                        jai_runtime_abi::null_pointer_check_argument_index(site.argument_ordinal());
                    let ordinal =
                        state
                            .module
                            .const_int(state.types.int(64)?, ordinal as u64, false)?;
                    state.check_report(instruction, CheckHook::NullPointer, &[&ordinal])
                })
            },
            CheckKind::Assert => {
                let value = self.value(input)?;
                self.guard(&value, true, |state| {
                    const MESSAGE: &str = "Assertion failed: assertion\n";
                    let text = if let Some(text) = &state.checks.assertion {
                        Rc::clone(text)
                    } else {
                        let text = Rc::new(
                            state
                                .module
                                .add_private_constant_string("__jai_assert_message", MESSAGE)?,
                        );
                        text.set_unnamed_addr(jai_llvm::UnnamedAddress::Global)?;
                        state.checks.assertion = Some(Rc::clone(&text));
                        text
                    };
                    let int = state.types.int(64)?;
                    let count = state.module.const_int(int, MESSAGE.len() as u64, false)?;
                    if state.types.emitter.is_wasm64() {
                        state.wasm_write_string_call(&count, &text, true)
                    } else {
                        let stderr = state.module.const_int(int, 2, false)?;
                        state
                            .named_call(jai_runtime_abi::WRITE_BYTES_SYMBOL, int, &[
                                &stderr, &text, &count,
                            ])
                            .map(drop)
                    }
                })
            },
            CheckKind::Overflow => Err(CodegenError::UnsupportedInstruction(
                "overflow checks require arithmetic overflow metadata".into(),
            )),
        }
    }

    pub(super) fn integer_cast(
        &mut self,
        value: &Value<'m, 'ctx>,
        target: LlType<'ctx>,
        signed: bool,
    ) -> Result<Option<Value<'m, 'ctx>>, CodegenError> {
        cast_integer(&mut self.builder, value, target, signed)
    }

    // Use the same decision for block outlining and actual guard emission.
    pub(super) fn needs_arithmetic_guard(&self, instruction: &Instruction) -> bool {
        let InstructionKind::Binary {
            op: op @ (BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul),
            overflow: OverflowMode::Checked,
            lhs,
            rhs,
        } = instruction.kind
        else {
            return false;
        };
        let e = self.types.emitter;
        e.arithmetic_overflow_check != RuntimeCheckMode::OFF
            && !e.is_float(self.lir_type(lhs))
            && self.arithmetic_fits(op, lhs, rhs) != Some(true)
    }

    // Only look through a single value-preserving integer extension. In
    // particular, a failed checked cast can report and return its residue.
    fn arithmetic_fits(&self, op: BinaryOp, lhs: ValueId, rhs: ValueId) -> Option<bool> {
        use jai_base::scalar::{IntRepr, IntWidth};

        let e = self.types.emitter;
        let repr = |id| {
            let ty = self.lir_type(id);
            let width = IntWidth::from_bits(e.integer_bits(ty)?.into())?;
            Some(IntRepr::new(width, e.is_signed_integer(ty)))
        };
        let target = repr(lhs)?;
        let endpoints = |id| {
            let def = crate::body::defining_instruction(self.body.function(), id)?;
            match def.kind {
                InstructionKind::Constant { constant } => {
                    let ConstantValue::Integer(value) = e.constants.get(constant)? else {
                        return None;
                    };
                    let bits = data_image::integer_bits(value).ok()?;
                    Some([bits; 2])
                },
                InstructionKind::Cast {
                    value,
                    kind:
                        CastKind::Numeric
                        | CastKind::Explicit
                        | CastKind::AutoCoerce
                        | CastKind::Unchecked,
                    ..
                } => {
                    let source = repr(value)?;
                    if source.bits() >= target.bits() || !source.widens_to(target) {
                        return None;
                    }
                    let w = source.width;
                    Some(if source.signed {
                        [w.min_signed_i128() as u128, w.max_signed_i128() as u128]
                    } else {
                        [0, w.mask_u128()]
                    })
                },
                _ => None,
            }
        };
        // Add, sub and mul are affine in each operand separately, so their
        // extrema occur at corners. Use JIR's exact-width overflow semantics.
        let left = endpoints(lhs)?;
        let right = endpoints(rhs)?;
        Some(left.into_iter().all(|a| {
            right.into_iter().all(|b| {
                op.integer((target, a), (target, b))
                    .is_ok_and(|r| !r.overflowed)
            })
        }))
    }

    fn overflow_report(
        &mut self,
        instruction: &Instruction,
        operation: BinaryOp,
        ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        // A missing hook still observes the selected trap/continue policy,
        // but has no ABI operands to widen or retain.
        if !self
            .types
            .emitter
            .check_hooks
            .contains(CheckHook::ArithmeticOverflow)
        {
            return Ok(());
        }
        let signed = self.types.emitter.is_signed_integer(ty);
        let fatal = self.types.emitter.arithmetic_overflow_check == RuntimeCheckMode::FATAL;
        let code = overflow_code(operation, left.ty(), signed, fatal)?;
        let code = self
            .module
            .const_int(self.types.int(16)?, u64::from(code), false)?;
        let int = self.types.int(64)?;
        let wide_left = self.integer_cast(left, int, signed)?;
        let wide_right = self.integer_cast(right, int, signed)?;
        self.check_report(instruction, CheckHook::ArithmeticOverflow, &[
            wide_left.as_ref().unwrap_or(left),
            wide_right.as_ref().unwrap_or(right),
            &code,
        ])
    }

    pub(super) fn checked_binary(
        &mut self,
        instruction: &Instruction,
        operation: BinaryOp,
        semantic: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let signed = self.types.emitter.is_signed_integer(semantic);
        let intrinsic = match (operation, signed) {
            (BinaryOp::Add, true) => "llvm.sadd.with.overflow",
            (BinaryOp::Add, false) => "llvm.uadd.with.overflow",
            (BinaryOp::Sub, true) => "llvm.ssub.with.overflow",
            (BinaryOp::Sub, false) => "llvm.usub.with.overflow",
            (BinaryOp::Mul, true) => "llvm.smul.with.overflow",
            (BinaryOp::Mul, false) => "llvm.umul.with.overflow",
            _ => return Err(invalid("unsupported checked binary operation")),
        };
        // A returning check is particularly expensive at -O0: every failure
        // edge rejoins the hot path, forcing fast register allocation to spill
        // live intermediates. Keep those diamonds in a shared operation. Fatal
        // checks retain their instruction-local trap PC, and optimized code
        // retains the inline intrinsic so LLVM can prove overflow impossible.
        if self.outline_arithmetic {
            // Keep the filename relocation on the cold edge, not in every caller.
            let site = self.check_site(instruction)?;
            let (trace, word) = match &site.frame {
                None => (ArithmeticTrace::Untraced, site.line),
                Some((_, line)) if u64::from(*line) == site.line => {
                    (ArithmeticTrace::Direct, site.line)
                },
                Some((_, invocation)) => (
                    ArithmeticTrace::Expanded,
                    site.line | (u64::from(*invocation) << 32),
                ),
            };
            let key = (
                intrinsic,
                left.ty().integer_width().unwrap(),
                site.file.id,
                trace,
            );
            let helper = if let Some(helper) = self.checks.arithmetic.get(&key) {
                Rc::clone(helper)
            } else {
                let code = overflow_code(operation, left.ty(), signed, false)?;
                let helper = Rc::new(self.arithmetic_helper(
                    intrinsic,
                    left.ty(),
                    signed,
                    code,
                    &site.file.address,
                    trace,
                )?);
                self.checks.arithmetic.insert(key, Rc::clone(&helper));
                helper
            };
            let line = self.module.const_int(self.types.int(64)?, word, false)?;
            return self.located_call(|b| match &site.frame {
                Some((slot, _)) => b.call(&helper, &[left, right, &line, slot], ""),
                None => b.call(&helper, &[left, right, &line], ""),
            });
        }
        let pair = self.call_intrinsic(intrinsic, &[left.ty()], &[left, right])?;
        let value = self.builder.build_extract_value(&pair, 0, c"")?;
        let overflow = self.builder.build_extract_value(&pair, 1, c"")?;
        let fatal = self.types.emitter.arithmetic_overflow_check == RuntimeCheckMode::FATAL;
        self.guard_when(&overflow, false, fatal, |state| {
            state.overflow_report(instruction, operation, semantic, left, right)
        })?;
        Ok(value)
    }

    fn arithmetic_helper(
        &mut self,
        intrinsic: &str,
        ty: LlType<'ctx>,
        signed: bool,
        code: u16,
        file: &Value<'m, 'ctx>,
        trace: ArithmeticTrace,
    ) -> Result<LlFunction<'m, 'ctx>, CodegenError> {
        let word = self.types.int(64)?;
        let tag = self
            .module
            .const_int(self.types.int(16)?, u64::from(code), false)?;
        let context = self.types.context;
        let sig = if trace == ArithmeticTrace::Untraced {
            context.function_type(ty, &[ty, ty, word], false)?
        } else {
            context.function_type(ty, &[ty, ty, word, self.types.ptr()?], false)?
        };
        let helper = self
            .module
            .add_function(&format!("jai.checked.{code}"), &sig)?;
        helper.as_value()?.set_linkage(Linkage::Private)?;
        abi::target_definition_attributes(self.types.emitter, &helper)?;
        let [left, right, line] = [
            helper.parameter(0)?,
            helper.parameter(1)?,
            helper.parameter(2)?,
        ];
        let entry = self.module.append_basic_block(&helper, "entry")?;
        let done = self.module.append_basic_block(&helper, "done")?;
        let report = self.module.append_basic_block(&helper, "report")?;
        let mut b = self.module.builder()?;
        b.position_at_end(&entry)?;
        let checked = self.module.get_intrinsic_declaration(intrinsic, &[ty])?;
        let pair = b.call(&checked, &[&left, &right], "")?;
        let result = b.build_extract_value(&pair, 0, c"")?;
        let overflow = b.build_extract_value(&pair, 1, c"")?;
        b.build_cond_br(&overflow, &report, &done)?;
        b.position_at_end(&report)?;
        // Only a failed check suspends the activation. In particular don't
        // pass an expansion's high word to the hook: there bit 32 means
        // CHECK_SITE_NO_CONTEXT. Untraced sites keep their full hook word.
        let line = if trace == ArithmeticTrace::Untraced {
            line
        } else {
            let u32_ty = self.types.int(32)?;
            let operation = b.build_cast(Cast::Trunc, &line, u32_ty, c"")?;
            let slot = helper.parameter(3)?;
            if trace == ArithmeticTrace::Expanded {
                let shift = self.module.const_int(word, 32, false)?;
                let high =
                    b.build_binary(Bin::LShr, &line, &shift, IntegerFlags::default(), c"")?;
                let invocation = b.build_cast(Cast::Trunc, &high, u32_ty, c"")?;
                b.build_store(&invocation, &slot)?.set_alignment(1)?;
                b.build_cast(Cast::ZExt, &operation, word, c"")?
            } else {
                b.build_store(&operation, &slot)?.set_alignment(1)?;
                line
            }
        };
        let left = cast_integer(&mut b, &left, word, signed)?.unwrap_or(left);
        let right = cast_integer(&mut b, &right, word, signed)?.unwrap_or(right);
        self.check_call(
            CheckHook::ArithmeticOverflow,
            &[&left, &right, &tag, &line, file],
            Some(&mut b),
        )?;
        b.build_br(&done)?;
        b.position_at_end(&done)?;
        b.build_ret(&result)?;
        Ok(helper)
    }

    pub(super) fn divide(
        &mut self,
        instruction: &Instruction,
        operation: BinaryOp,
        semantic: TypeId,
        overflow: OverflowMode,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = left.ty();
        let zero = self.module.const_null(ty)?;
        let nonzero = self.builder.build_icmp(Ip::NotEqual, right, &zero, c"")?;
        let fault = self.types.emitter.division_by_zero_fault();
        self.guard(&nonzero, true, |state| match fault {
            DivisionByZeroFault::X86HardwareDivide => state.asm(
                "xorq %rax, %rax; xorq %rdx, %rdx; divq %rdx",
                "~{rax},~{rdx},~{dirflag},~{fpsr},~{flags}",
            ),
            DivisionByZeroFault::LinuxSignal => {
                let ty = state.types.int(32)?;
                let signal = state.module.const_int(ty, 8, false)?;
                state.named_call("raise", ty, &[&signal]).map(drop)
            },
            DivisionByZeroFault::WindowsException => {
                let ty = state.types.int(32)?;
                let divide_by_zero = state.module.const_int(ty, 0xC000_0094, false)?;
                let noncontinuable = state.module.const_int(ty, 1, false)?;
                let count = state.module.const_null(ty)?;
                let args = state.module.const_null(state.types.ptr()?)?;
                state
                    .named_call("RaiseException", state.types.context.void_type()?, &[
                        &divide_by_zero,
                        &noncontinuable,
                        &count,
                        &args,
                    ])
                    .map(drop)
            },
            DivisionByZeroFault::WasmReport => {
                state.check_report(instruction, CheckHook::DivisionByZero, &[])
            },
            DivisionByZeroFault::LlvmTrap => Ok(()),
        })?;
        let signed = self.types.emitter.is_signed_integer(semantic);
        let op = match (operation, signed) {
            (BinaryOp::Div, true) => Bin::SDiv,
            (BinaryOp::Div, false) => Bin::UDiv,
            (_, true) => Bin::SRem,
            (_, false) => Bin::URem,
        };
        if !signed {
            return self.binary(op, left, right);
        }
        // Inspect the folded predicate, not a possibly wider divisor. This
        // also handles i128 constants without truncating them to a host word.
        let minus_one = data_image::integer(self.module, ty, u128::MAX)?;
        let is_minus_one = self.builder.build_icmp(Ip::Equal, right, &minus_one, c"")?;
        let known = is_minus_one.constant_u64_bits()?;
        if known == Some(0) {
            return self.binary(op, left, right);
        }
        let rule = jai_base::signed_min_neg_one(if operation == BinaryOp::Div {
            jai_base::DivRem::Div
        } else {
            jai_base::DivRem::Rem
        });
        let minimum = data_image::integer(self.module, ty, 1 << (ty.integer_width().unwrap() - 1))?;
        let is_min = self.builder.build_icmp(Ip::Equal, left, &minimum, c"")?;
        let overflowed = if known == Some(1) {
            is_min
        } else {
            self.binary(Bin::And, &is_min, &is_minus_one)?
        };
        let mode = self.types.emitter.arithmetic_overflow_check;
        let report = rule.reports_overflow
            && overflow == OverflowMode::Checked
            && mode != RuntimeCheckMode::OFF;
        let fatal = report && mode == RuntimeCheckMode::FATAL;
        // Even srem has undefined behavior for MIN % -1. A divisor of
        // +1 yields both the wrapped quotient and the correct remainder.
        // Select before a returning guard so the predicate need not spill.
        let selected;
        let divisor = if fatal {
            right
        } else {
            let one = data_image::integer(self.module, ty, 1)?;
            selected = self.builder.build_select(&overflowed, &one, right, c"")?;
            &selected
        };
        if report {
            self.guard_when(&overflowed, false, fatal, |state| {
                state.overflow_report(instruction, operation, semantic, left, right)
            })?;
        }
        self.binary(op, left, divisor)
    }

    pub(super) fn shift_or_rotate(
        &mut self,
        instruction: &Instruction,
        operation: BinaryOp,
        ty: TypeId,
        count_ty: TypeId,
        left: &Value<'m, 'ctx>,
        right: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let width = left
            .ty()
            .integer_width()
            .ok_or_else(|| invalid("shift needs an integer operand"))?;
        let count_width = right
            .ty()
            .integer_width()
            .ok_or_else(|| invalid("shift needs an integer count"))?;
        let count_signed = self.types.emitter.is_signed_integer(count_ty);
        let zero = self.module.const_null(right.ty())?;
        if count_signed {
            let valid = self
                .builder
                .build_icmp(Ip::SignedGreaterEqual, right, &zero, c"")?;
            self.guard(&valid, true, |state| {
                let hook = CheckHook::NegativeShift;
                if !state.types.emitter.check_hooks.contains(hook) {
                    return Ok(());
                }
                let word = state.types.int(64)?;
                let low = state.integer_cast(right, word, true)?;
                // The count is negative, so a narrow input sign-extends to all ones.
                let high = if count_width == 128 {
                    let shift = state.module.const_int(right.ty(), 64, false)?;
                    let shifted = state.binary(Bin::LShr, right, &shift)?;
                    state.builder.build_cast(Cast::Trunc, &shifted, word, c"")?
                } else {
                    state.module.const_int(word, u64::MAX, false)?
                };
                state.check_report(instruction, hook, &[low.as_ref().unwrap_or(right), &high])
            })?;
        }
        // Funnel shifts reduce modulo the operand width. All supported
        // widths are powers of two, so conversion preserves the residue.
        let converted = self.integer_cast(right, left.ty(), false)?;
        let count = converted.as_ref().unwrap_or(right);
        if matches!(operation, BinaryOp::Rotl | BinaryOp::Rotr) {
            return self.call_intrinsic(
                if operation == BinaryOp::Rotl {
                    "llvm.fshl"
                } else {
                    "llvm.fshr"
                },
                &[left.ty()],
                &[left, left, count],
            );
        }
        let maximum = u128::MAX >> (128 - count_width + u32::from(count_signed));
        let op = if operation == BinaryOp::Shl {
            Bin::Shl
        } else if self.types.emitter.is_signed_integer(ty) {
            Bin::AShr
        } else {
            Bin::LShr
        };
        let in_range = if maximum < u128::from(width) {
            None
        } else {
            let limit = self.module.const_int(right.ty(), u64::from(width), false)?;
            Some(
                self.builder
                    .build_icmp(Ip::UnsignedLess, right, &limit, c"")?,
            )
        };
        let Some(in_range) = in_range else {
            return self.binary(op, left, count);
        };
        if op == Bin::AShr {
            // Shifting by W-1 already fills every bit with the sign.
            let last = self
                .module
                .const_int(left.ty(), u64::from(width - 1), false)?;
            let clamped = self.builder.build_select(&in_range, count, &last, c"")?;
            return self.binary(op, left, &clamped);
        }
        // LLVM select masks poison from an overwide logical shift. Always
        // decide using the original count, not its possibly truncated bits.
        let shifted = self.binary(op, left, count)?;
        let zero = self.module.const_null(left.ty())?;
        Ok(self.builder.build_select(&in_range, &shifted, &zero, c"")?)
    }
}

fn overflow_code(
    operation: BinaryOp,
    ty: LlType<'_>,
    signed: bool,
    fatal: bool,
) -> Result<u16, CodegenError> {
    use jai_runtime_abi::ArithmeticOverflowOperator as Operator;
    let operator = match operation {
        BinaryOp::Add => Operator::Add,
        BinaryOp::Sub => Operator::Subtract,
        BinaryOp::Mul => Operator::Multiply,
        BinaryOp::Div | BinaryOp::Rem => Operator::Divide,
        _ => return Err(invalid("unsupported overflow operator")),
    };
    Ok(jai_runtime_abi::arithmetic_overflow_type_code(
        (ty.integer_width().unwrap() / 8) as u8,
        signed,
        operator,
        fatal,
    ))
}

fn cast_integer<'m, 'ctx>(
    builder: &mut Builder<'m, 'ctx>,
    value: &Value<'m, 'ctx>,
    target: LlType<'ctx>,
    signed: bool,
) -> Result<Option<Value<'m, 'ctx>>, CodegenError> {
    use std::cmp::Ordering;
    let Some(old) = value.ty().integer_width() else {
        return Err(invalid("integer widening needs an integer operand"));
    };
    let Some(new) = target.integer_width() else {
        return Err(invalid("integer widening needs an integer result"));
    };
    let op = match old.cmp(&new) {
        Ordering::Equal => return Ok(None),
        Ordering::Greater => Cast::Trunc,
        Ordering::Less if signed => Cast::SExt,
        Ordering::Less => Cast::ZExt,
    };
    Ok(Some(builder.build_cast(op, value, target, c"")?))
}
