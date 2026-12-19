//! Register-bound x86 assembly using the selected JIR register constraints.

use jai_asm_x64::{InlineAsmByteRanges, InlineAsmRegisterClass as Register};

use super::*;

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    pub(super) fn inline_asm(
        &mut self,
        instruction: &Instruction,
        region: &jai_jir::InlineAsmRegion,
        inputs: &[ValueId],
        clobbers: &[jai_base::TextRange],
    ) -> Result<(), CodegenError> {
        let emitter = self.types.emitter;
        let source_error = |message: String| CodegenError::SourceOperation { message };
        if !emitter.target.physical().supports_x64_asm() {
            return Err(source_error(format!(
                "#asm requires an x86-64 target, not `{}`",
                emitter.target.codegen_triple()
            )));
        }
        if !clobbers.is_empty() {
            return Err(source_error(
                "#asm explicit clobber syntax is not yet supported".into(),
            ));
        }
        let template = crate::inline_asm::template(region)?;
        let mut inputs = inputs.iter().copied();
        let mut writebacks = instruction.results.iter().copied();
        let mut results = Vec::new();
        let mut outputs = Vec::new();
        let mut tied_inputs = Vec::new();
        let mut args = Vec::new();
        for (index, binding) in region.bindings.iter().enumerate() {
            let index =
                u32::try_from(index).map_err(|_| invalid("too many inline-assembly bindings"))?;
            let extent = region
                .binding_transport_extent(index)
                .ok_or_else(|| invalid("inline-assembly binding has no transport extent"))?;
            let result = if binding.destination.writes_back() {
                Some(
                    writebacks
                        .next()
                        .ok_or_else(|| invalid("missing inline-assembly writeback"))?,
                )
            } else {
                None
            };
            let requested = result
                .map(|id| emitter.layout_size(self.lir_type(id)))
                .transpose()?
                .or(binding.value_extent.map(u64::from))
                .or(binding.storage_extent.map(u64::from))
                .unwrap_or(u64::from(extent));
            if requested > u64::from(extent) {
                return Err(source_error(format!(
                    "#asm binding {} exceeds its register",
                    binding.name
                )));
            }
            let output_lanes = if result.is_some() {
                InlineAsmByteRanges::prefix(requested as u8)
            } else {
                InlineAsmByteRanges::empty()
            };
            let needs_input = region
                .binding_boundary(index, extent, &output_lanes)
                .is_some_and(|boundary| !boundary.incoming.is_empty());
            let source = if let Some(expected) = binding.source_value {
                let selected = inputs
                    .next()
                    .filter(|&source| source == expected)
                    .ok_or_else(|| invalid("inline-assembly JIR input order mismatch"))?;
                Some(selected)
            } else {
                None
            };
            let fixed = region
                .statements
                .iter()
                .filter_map(|statement| statement.plan.as_ref())
                .flat_map(|plan| plan.binding_constraints())
                .find(|constraint| constraint.slot == index)
                .map(|constraint| constraint.fixed_register)
                .or(binding.fixed_register)
                .or_else(|| {
                    region
                        .pins
                        .iter()
                        .find(|pin| pin.name == binding.name)
                        .map(|pin| pin.register)
                });
            let extent = crate::inline_asm::carrier_extent(
                binding.class,
                extent,
                fixed.is_some(),
                needs_input,
                result.is_some(),
            );
            let word = self.types.int(64)?;
            let (ty, register_bytes, class_constraint) = match binding.class {
                Register::Gpr => (word, 8, "r"),
                Register::Vec if extent <= 16 => {
                    (self.types.context.vector_type(word, 2)?, 16, "x")
                },
                Register::Vec if extent <= 32 => {
                    (self.types.context.vector_type(word, 4)?, 32, "x")
                },
                _ => {
                    return Err(source_error(format!(
                        "unsupported #asm register width {extent}"
                    )));
                },
            };
            let constraint =
                fixed.map_or_else(|| class_constraint.to_owned(), |reg| format!("{{{reg}}}"));
            outputs.push(format!(
                "{}{constraint}",
                if !needs_input && fixed.is_none() {
                    "=&"
                } else {
                    "="
                }
            ));
            results.push((ty, result, register_bytes));
            if needs_input {
                let input = source.ok_or_else(|| {
                    source_error(format!(
                        "#asm binding {} reads an uninitialized register",
                        binding.name
                    ))
                })?;
                let value = self.value(input)?;
                let semantic = self.lir_type(input);
                let indirect = emitter.uses_aggregate_storage(semantic)?;
                let native = if !indirect && value.ty() == ty {
                    value
                } else if !indirect
                    && binding.class == Register::Gpr
                    && value.ty().kind() == TypeKind::Pointer
                {
                    Rc::new(
                        self.builder
                            .build_cast(Cast::PointerToInteger, &value, ty, c"")?,
                    )
                } else if binding.class == Register::Gpr
                    && value.ty().integer_width().is_some_and(|bits| bits < 64)
                {
                    // A partial register contains the low bytes of the Jai
                    // value with a zeroed high part, even for signed inputs.
                    Rc::new(self.builder.build_cast(Cast::ZExt, &value, ty, c"")?)
                } else {
                    if emitter.layout_size(semantic)? > register_bytes {
                        return Err(source_error(format!(
                            "#asm binding {} exceeds its register",
                            binding.name
                        )));
                    }
                    let slot = self.slot(ty, 1)?;
                    self.store(&self.module.const_null(ty)?, &slot, 1)?;
                    if indirect {
                        self.copy_disjoint(&slot, &value, emitter.layout_size(semantic)?)?;
                    } else {
                        self.store(&value, &slot, 1)?;
                    }
                    Rc::new(self.load(ty, &slot, 1)?)
                };
                tied_inputs.push(index.to_string());
                args.push(native);
            }
        }
        if inputs.next().is_some() || writebacks.next().is_some() {
            return Err(invalid("inline-assembly binding count disagrees with JIR"));
        }
        let mut clobbers = BTreeSet::new();
        let mut flags = false;
        for statement in &region.statements {
            if let Some(plan) = &statement.plan {
                clobbers.extend(plan.llvm_clobbers());
                flags |= plan.clobbers_flags();
            }
        }
        clobbers.remove("flags");
        outputs.extend(tied_inputs);
        outputs.extend(clobbers.into_iter().map(|name| format!("~{{{name}}}")));
        if flags {
            outputs.push("~{flags}".into());
        }
        outputs.push("~{memory}".into());
        let result_type = match results.as_slice() {
            [] => self.types.context.void_type()?,
            [(ty, ..)] => *ty,
            results => self.types.context.struct_type(
                &results.iter().map(|(ty, ..)| *ty).collect::<Vec<_>>(),
                false,
            )?,
        };
        let signature = self.types.context.function_type(
            result_type,
            &args.iter().map(|v| v.ty()).collect::<Vec<_>>(),
            false,
        )?;
        let callee = self.module.get_inline_asm(
            &signature,
            template.as_bytes(),
            outputs.join(",").as_bytes(),
            jai_llvm::InlineAsmOptions {
                side_effects: true,
                intel: true,
                ..Default::default()
            },
        )?;
        let result = if results.iter().any(|&(_, _, capacity)| capacity == 32) {
            self.wide_asm_call(&signature, &callee, result_type, &args)?
        } else {
            self.call_with_location(
                &signature,
                &callee,
                &args.iter().map(Rc::as_ref).collect::<Vec<_>>(),
            )?
        };
        for (index, &(register, id, _)) in results.iter().enumerate() {
            let Some(id) = id else {
                continue;
            };
            let value = if results.len() == 1 {
                result.clone()
            } else {
                self.builder
                    .build_extract_value(&result, index as u32, c"")?
            };
            let ty = self.lir_type(id);
            let native = self.types.ty(ty)?;
            let indirect = emitter.uses_aggregate_storage(ty)?;
            // Writeback size was checked against the bank above. Pass scalar
            // results directly to the JIR writer, which owns any source home.
            let value = if !indirect && native == register {
                value
            } else if !indirect
                && register.integer_width().is_some()
                && native.kind() == TypeKind::Pointer
            {
                self.builder
                    .build_cast(Cast::IntegerToPointer, &value, native, c"")?
            } else if register.integer_width().is_some()
                && let Some(width) = native.integer_width()
            {
                if width == 1 {
                    let byte =
                        self.builder
                            .build_cast(Cast::Trunc, &value, self.types.int(8)?, c"")?;
                    self.bool_from_byte(&byte)?
                } else {
                    self.builder.build_cast(Cast::Trunc, &value, native, c"")?
                }
            } else {
                let slot = self.slot(register, 1)?;
                self.store(&value, &slot, 1)?;
                if indirect {
                    slot
                } else {
                    self.load(native, &slot, 1)?
                }
            };
            self.bind(id, Rc::new(value));
        }
        Ok(())
    }
    /// A YMM constraint needs AVX in LLVM's register allocator. Keep that
    /// feature inside this assembly site, not on the whole program (or even
    /// the enclosing function, which may guard this block with a CPUID test).
    /// Pointer-only transport gives both sides the same ABI on baseline x64.
    fn wide_asm_call(
        &mut self,
        signature: &jai_llvm::FunctionType<'ctx>,
        callee: &Value<'m, 'ctx>,
        result_ty: LlType<'ctx>,
        args: &[Rc<Value<'m, 'ctx>>],
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let ty = self.types.context.function_type(
            self.types.context.void_type()?,
            &vec![self.types.ptr()?; args.len() + 1],
            false,
        )?;
        let helper = self.module.add_function(".jai.asm.avx", &ty)?;
        abi::target_definition_attributes(self.types.emitter, &helper)?;
        let function = helper.as_value()?;
        function.set_linkage(Linkage::Internal)?;
        helper.add_string_attribute("target-features", "+avx")?;
        helper.add_attribute(
            jai_llvm::AttributeIndex::Function,
            jai_llvm::Attribute::NoInline,
        )?;
        let bb = self.module.append_basic_block(&helper, "entry")?;
        let mut builder = self.module.builder()?;
        builder.position_at_end(&bb)?;
        let result = self.slot(result_ty, 1)?;
        let mut pointers = Vec::new();
        let mut operands = Vec::new();
        for (i, arg) in args.iter().enumerate() {
            let ptr = self.slot(arg.ty(), 1)?;
            self.store(arg, &ptr, 1)?;
            pointers.push(ptr);
            let operand = builder.build_load2(arg.ty(), &helper.parameter(i + 1)?, c"")?;
            operand.set_alignment(1)?;
            operands.push(operand);
        }
        let output =
            builder.build_call2(signature, callee, &operands.iter().collect::<Vec<_>>(), c"")?;
        builder
            .build_store(&output, &helper.parameter(0)?)?
            .set_alignment(1)?;
        builder.build_ret_void()?;
        self.call_with_location(
            &ty,
            &function,
            &std::iter::once(&result)
                .chain(&pointers)
                .collect::<Vec<_>>(),
        )?;
        self.load(result_ty, &result, 1)
    }
}
