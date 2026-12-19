//! Checked numeric conversion: preserve low bits without creating LLVM poison.
use jai_base::RuntimeCheckMode;
use jai_semantic_model::FloatWidth;

use super::*;

impl<'m, 'ctx> FunctionBuilderState<'_, '_, '_, 'm, 'ctx> {
    // Called only on the failed edge. Keep legacy providers' residue and
    // selector semantics unchanged, including absent float payloads.
    fn cast_report(
        &mut self,
        instruction: &Instruction,
        (from, bits): (TypeId, &Value<'m, 'ctx>),
        (to, residue): (TypeId, Option<&Value<'m, 'ctx>>),
        fatal: bool,
    ) -> Result<(), CodegenError> {
        let hook = CheckHook::CastBoundsDetailed;
        let e = self.types.emitter;
        let float = e.float_bits(from);
        if !e.check_hooks.contains(hook) {
            return self.legacy_cast_report(
                instruction,
                float.is_none().then_some((from, bits)),
                residue.map(|value| (to, value)),
                fatal,
            );
        }
        let word = self.types.int(64)?;
        let int = self.types.int(32)?;
        let width = |ty, n: u16| {
            let n = i32::from(n);
            let code = if e.is_signed_integer(ty) { -n } else { n };
            self.module.const_int(int, code as u64, true)
        };
        let source = width(from, float.or_else(|| e.integer_bits(from)).unwrap())?;
        let destination = width(to, e.integer_bits(to).unwrap())?;
        let byte = self.types.int(8)?;
        let ieee = self
            .module
            .const_int(byte, u64::from(float.is_some()), false)?;
        let fatal = self.module.const_int(byte, u64::from(fatal), false)?;
        let low = self.integer_cast(bits, word, e.is_signed_integer(from))?;
        let high = if bits.ty().integer_width() == Some(128) {
            let shift = self.module.const_int(bits.ty(), 64, false)?;
            let shifted = self.binary(Bin::LShr, bits, &shift)?;
            self.builder.build_cast(Cast::Trunc, &shifted, word, c"")?
        } else {
            self.module.const_null(word)?
        };
        self.check_report(instruction, hook, &[
            low.as_ref().unwrap_or(bits),
            &high,
            &source,
            &ieee,
            &destination,
            &fatal,
        ])
    }

    fn legacy_cast_report(
        &mut self,
        instruction: &Instruction,
        before: Option<(TypeId, &Value<'m, 'ctx>)>,
        after: Option<(TypeId, &Value<'m, 'ctx>)>,
        fatal: bool,
    ) -> Result<(), CodegenError> {
        let hook = CheckHook::CastBounds;
        let e = self.types.emitter;
        if !e.check_hooks.contains(hook) {
            if !fatal {
                return Err(invalid(
                    "nonfatal cast checks require __cast_bounds_check_fail in Runtime_Support",
                ));
            }
            return Ok(());
        }
        let word = self.types.int(64)?;
        let int = self.types.int(32)?;
        let zero = self.module.const_null(word)?;
        let flags = |value: Option<(TypeId, &Value<'m, 'ctx>)>| {
            value.map_or(0, |(ty, _)| {
                jai_runtime_abi::cast_bounds_check_integer_flags(e.is_signed_integer(ty))
            })
        };
        let mut flags_before = self
            .module
            .const_int(int, u64::from(flags(before)), false)?;
        let flags_after = self.module.const_int(int, u64::from(flags(after)), false)?;
        let widen = |this: &mut Self, operand: Option<(TypeId, &Value<'m, 'ctx>)>| {
            operand
                .map(|(ty, value)| this.integer_cast(value, word, e.is_signed_integer(ty)))
                .transpose()
                .map(Option::flatten)
        };
        let wide_before = widen(self, before)?;
        // Unlike the post-cast residue, the reported source must be exact.
        // Clear its selector if the hook's word loses any significant bits.
        if let (Some((ty, original)), Some(payload)) = (before, &wide_before)
            && original.ty().integer_width() == Some(128)
        {
            let extend = if e.is_signed_integer(ty) {
                Cast::SExt
            } else {
                Cast::ZExt
            };
            let restored = self
                .builder
                .build_cast(extend, payload, original.ty(), c"")?;
            let fits = self
                .builder
                .build_icmp(Ip::Equal, original, &restored, c"")?;
            flags_before = self.builder.build_select(
                &fits,
                &flags_before,
                &self.module.const_null(int)?,
                c"",
            )?;
        }
        let wide_after = widen(self, after)?;
        let fatal = self
            .module
            .const_int(self.types.int(8)?, u64::from(fatal), false)?;
        self.check_report(instruction, hook, &[
            wide_before
                .as_ref()
                .or(before.map(|(_, value)| value))
                .unwrap_or(&zero),
            &flags_before,
            wide_after
                .as_ref()
                .or(after.map(|(_, value)| value))
                .unwrap_or(&zero),
            &flags_after,
            &fatal,
        ])
    }

    pub(super) fn integer_cast_guard(
        &mut self,
        instruction: &Instruction,
        from: TypeId,
        to: TypeId,
        before: &Value<'m, 'ctx>,
        after: &Value<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let e = self.types.emitter;
        let mode = e.cast_bounds_check;
        let (Some(source), Some(target)) = (e.integer_bits(from), e.integer_bits(to)) else {
            return Ok(());
        };
        if mode == RuntimeCheckMode::OFF {
            return Ok(());
        }
        let signed_source = e.is_signed_integer(from);
        let signed_target = e.is_signed_integer(to);
        // A signed narrowing fits iff sign-extending its residue restores
        // the input. All other narrowings have a nonnegative valid range,
        // so an unsigned upper bound also rejects negative inputs.
        let valid = if signed_source && signed_target && target < source {
            let restored = self
                .builder
                .build_cast(Cast::SExt, after, before.ty(), c"")?;
            self.builder.build_icmp(Ip::Equal, before, &restored, c"")?
        } else if target < source || (target == source && !signed_source && signed_target) {
            let magnitude = target - u16::from(signed_target);
            let max = data_image::integer(self.module, before.ty(), (1u128 << magnitude) - 1)?;
            self.builder
                .build_icmp(Ip::UnsignedLessEqual, before, &max, c"")?
        } else if signed_source && !signed_target {
            let zero = self.module.const_null(before.ty())?;
            self.builder
                .build_icmp(Ip::SignedGreaterEqual, before, &zero, c"")?
        } else {
            return Ok(());
        };
        let fatal = mode == RuntimeCheckMode::FATAL;
        self.guard(&valid, fatal, |state| {
            state.cast_report(instruction, (from, before), (to, Some(after)), fatal)
        })
    }

    pub(super) fn float_to_integer(
        &mut self,
        instruction: &Instruction,
        from: TypeId,
        to: TypeId,
        kind: CastKind,
        value: &Value<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let e = self.types.emitter;
        let width = match e.float_bits(from) {
            Some(32) => FloatWidth::F32,
            Some(64) => FloatWidth::F64,
            _ => return Err(unsupported_type(from, "unsupported float width")),
        };
        let dest = self.types.ty(to)?;
        let bits = dest
            .integer_width()
            .ok_or_else(|| unsupported_type(to, "float conversion requires integer result"))?;
        if bits == 1 {
            let zero = self.module.const_null(value.ty())?;
            return Ok(self
                .builder
                .build_fcmp(Fp::UnorderedNotEqual, value, &zero, c"")?);
        }
        if !matches!(bits, 8 | 16 | 32 | 64 | 128) {
            return Err(unsupported_type(to, "unsupported float conversion width"));
        }
        let mode = e.cast_bounds_check;
        let signed = e.is_signed_integer(to);
        let op = if signed {
            Cast::FloatToSigned
        } else {
            Cast::FloatToUnsigned
        };
        // OFF leaves unrepresentable results unspecified. Freeze confines poison
        // to an arbitrary integer without adding a range branch or requiring
        // saturation. i128 still needs bit lowering to avoid
        // __fix*ti libcalls in freestanding links.
        if mode == RuntimeCheckMode::OFF && bits <= 64 {
            let converted = self.builder.build_cast(op, value, dest, c"")?;
            return Ok(self.builder.build_freeze(&converted, c"")?);
        }
        let format = width.ieee_format();
        let word = self.types.int(u32::from(format.total_bits))?;
        let raw = self.builder.build_cast(Cast::Bitcast, value, word, c"")?;
        let check_domain = mode != RuntimeCheckMode::OFF;
        let check_range = check_domain
            && matches!(
                kind,
                CastKind::LiteralFit | CastKind::Explicit | CastKind::AutoCoerce
            );
        let range_fatal = mode == RuntimeCheckMode::FATAL;
        let legacy = !e.check_hooks.contains(CheckHook::CastBoundsDetailed)
            && e.check_hooks.contains(CheckHook::CastBounds);
        // Nonfinite inputs are fatal even when the range check may return
        // or is suppressed. Share the ordered comparisons only if both
        // failures have the same action and hook payload.
        if check_domain && (!check_range || !range_fatal || legacy) {
            let mask = self.module.const_int(
                word,
                format.exponent_mask() << format.fraction_bits,
                false,
            )?;
            let exp = self.binary(Bin::And, &raw, &mask)?;
            let finite = self.builder.build_icmp(Ip::NotEqual, &exp, &mask, c"")?;
            self.guard(&finite, true, |state| {
                state.cast_report(instruction, (from, &raw), (to, None), true)
            })?;
        }
        if !check_range {
            return self.float_residue(width, &raw, dest);
        }

        // Truncation toward zero accepts (MIN - 1, MAX + 1). When MIN - 1
        // is not exactly representable there is no float between it and MIN.
        let exponent = bits - u32::from(signed);
        let upper = 2.0_f64.powi(exponent as i32);
        let (predicate, lower) = if !signed {
            (Fp::OrderedGreater, -1.0)
        } else if exponent > u32::from(format.fraction_bits) {
            (Fp::OrderedGreaterEqual, -upper)
        } else {
            (Fp::OrderedGreater, -upper - 1.0)
        };
        let lower = self.module.const_real(value.ty(), lower)?;
        let upper = self.module.const_real(value.ty(), upper)?;
        let above = self.builder.build_fcmp(predicate, value, &lower, c"")?;
        let below = self
            .builder
            .build_fcmp(Fp::OrderedLess, value, &upper, c"")?;
        let valid = self.binary(Bin::And, &above, &below)?;
        if bits == 128 {
            let result = self.float_residue(width, &raw, dest)?;
            self.guard(&valid, range_fatal, |state| {
                state.cast_report(instruction, (from, &raw), (to, Some(&result)), range_fatal)
            })?;
            return Ok(result);
        }
        if range_fatal {
            self.guard(&valid, true, |state| {
                let residue = legacy
                    .then(|| state.float_residue(width, &raw, dest))
                    .transpose()?;
                state.cast_report(instruction, (from, &raw), (to, residue.as_ref()), true)
            })?;
            return Ok(self.builder.build_cast(op, value, dest, c"")?);
        }

        // Out of range the conversion is poison: consume it only via the
        // valid incoming edge. A returning handler gets the exact low bits.
        let fast = self.builder.build_cast(op, value, dest, c"")?;
        let start = self.builder.insertion_block()?;
        let mut fallback = None;
        self.guard(&valid, false, |state| {
            let result = state.float_residue(width, &raw, dest)?;
            state.cast_report(instruction, (from, &raw), (to, Some(&result)), false)?;
            fallback = Some((result, state.builder.insertion_block()?));
            Ok(())
        })?;
        let Some((slow, failed)) = fallback else {
            return Ok(fast);
        };
        let result = self.builder.build_phi(dest, c"")?;
        result.add_incoming(&[(&fast, &start), (&slow, &failed)])?;
        Ok(result)
    }

    fn float_residue(
        &mut self,
        width: FloatWidth,
        raw: &Value<'m, 'ctx>,
        dest: LlType<'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        let format = width.ieee_format();
        let bits = dest.integer_width().unwrap();
        let word = raw.ty();
        let i32 = self.types.int(32)?;
        let work_bits = bits.max(u32::from(format.total_bits));
        let work = self.types.int(work_bits)?;
        let module = self.module;
        let cword = |n| module.const_int(word, n, false);
        let sign = self
            .builder
            .build_icmp(Ip::SignedLess, raw, &cword(0)?, c"")?;
        let frac_shift = cword(u64::from(format.fraction_bits))?;
        let biased = self.binary(Bin::LShr, raw, &frac_shift)?;
        let exp_mask = cword(format.exponent_mask())?;
        let exp = self.binary(Bin::And, &biased, &exp_mask)?;
        // Treat zero/subnormals as normalized here. Their exponent yields
        // a right shift of 150 or 1075, so the residue is still zero.
        let fraction = self.binary(Bin::And, raw, &cword(format.fraction_mask())?)?;
        let significand = self.binary(Bin::Or, &fraction, &cword(1 << format.fraction_bits)?)?;
        let wide = self.integer_cast(&significand, work, false)?;
        let wide = wide.as_ref().unwrap_or(&significand);
        let resized = self.integer_cast(&exp, i32, false)?;
        let exponent = resized.as_ref().unwrap_or(&exp);
        let origin = self.module.const_int(
            i32,
            (format.bias() + i32::from(format.fraction_bits)) as u64,
            false,
        )?;
        let shift = self.binary(Bin::Sub, exponent, &origin)?;
        let zero32 = self.module.const_null(i32)?;
        let negative = self
            .builder
            .build_icmp(Ip::SignedLess, &shift, &zero32, c"")?;
        let opposite = self.binary(Bin::Sub, &zero32, &shift)?;
        let distance = self
            .builder
            .build_select(&negative, &opposite, &shift, c"")?;
        let limit = self.module.const_int(i32, u64::from(work_bits), false)?;
        let bounded = self
            .builder
            .build_icmp(Ip::UnsignedLess, &distance, &limit, c"")?;
        let checked = self
            .builder
            .build_select(&bounded, &distance, &zero32, c"")?;
        let count = self.integer_cast(&checked, work, false)?;
        let count = count.as_ref().unwrap_or(&checked);
        let left = self.binary(Bin::Shl, wide, count)?;
        let right = self.binary(Bin::LShr, wide, count)?;
        let either = self.builder.build_select(&negative, &right, &left, c"")?;
        let zero = self.module.const_null(work)?;
        let magnitude = self.builder.build_select(&bounded, &either, &zero, c"")?;
        let negated = self.binary(Bin::Sub, &zero, &magnitude)?;
        let residue = self
            .builder
            .build_select(&sign, &negated, &magnitude, c"")?;
        let result = if bits == work_bits {
            residue
        } else {
            self.builder.build_cast(Cast::Trunc, &residue, dest, c"")?
        };
        Ok(result)
    }
}
