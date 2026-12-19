//! Wasm64 legalization ABI helpers, built directly from word operations.

use jai_llvm::{
    BinaryOperation as Bin, Builder, CastOperation, IntPredicate as Ip, IntegerFlags,
    Type as LlType,
};

use super::*;

pub(super) fn emit<'m>(
    types: &TypeCache<'_, '_, 'm>,
    module: &'m Module<'m>,
    symbols: &NamedValues<'_, '_>,
) -> Result<(), CodegenError> {
    if !symbols.contains_key("__multi3") {
        product(types, module)?;
    }
    for (name, kind) in [
        ("__ashlti3", Shift::Left),
        ("__ashrti3", Shift::SignedRight),
        ("__lshrti3", Shift::Right),
    ] {
        if !symbols.contains_key(name) {
            shift(types, module, name, kind)?;
        }
    }
    Ok(())
}

fn helper<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    name: &str,
    params: &[LlType<'ctx>],
) -> Result<LlFunction<'m, 'ctx>, CodegenError> {
    let signature = types
        .context
        .function_type(types.context.void_type()?, params, false)?;
    let function = module.add_function(name, &signature)?;
    abi::target_definition_attributes(types.emitter, &function)?;
    let value = function.as_value()?;
    value.set_linkage(Linkage::Weak)?;
    value.set_visibility(Visibility::Hidden)?;
    Ok(function)
}

fn op<'m, 'ctx>(
    b: &mut Builder<'m, 'ctx>,
    operation: Bin,
    lhs: &Value<'_, 'ctx>,
    rhs: &Value<'_, 'ctx>,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    Ok(b.build_binary(operation, lhs, rhs, IntegerFlags::default(), c"")?)
}

fn write_words<'m, 'ctx>(
    module: &'m Module<'ctx>,
    b: &mut Builder<'m, 'ctx>,
    dest: &Value<'m, 'ctx>,
    low: &Value<'m, 'ctx>,
    high: &Value<'m, 'ctx>,
) -> Result<(), CodegenError> {
    b.build_store(low, dest)?.set_alignment(8)?;
    let one = module.const_int(low.ty(), 1, false)?;
    let high_ptr = b.build_gep2(low.ty(), dest, &[&one], c"")?;
    b.build_store(high, &high_ptr)?.set_alignment(8)?;
    b.build_ret_void()?;
    Ok(())
}

fn product<'m>(types: &TypeCache<'_, '_, 'm>, module: &'m Module<'m>) -> Result<(), CodegenError> {
    let word = types.int(64)?;
    let function = helper(types, module, "__multi3", &[
        types.ptr()?,
        word,
        word,
        word,
        word,
    ])?;
    let dest = function.parameter(0)?;
    let al = function.parameter(1)?;
    let ah = function.parameter(2)?;
    let bl = function.parameter(3)?;
    let bh = function.parameter(4)?;
    let entry = module.append_basic_block(&function, "entry")?;
    let mut b = module.builder()?;
    b.position_at_end(&entry)?;
    let mask = module.const_int(word, u64::from(u32::MAX), false)?;
    let half = module.const_int(word, 32, false)?;
    let a0 = op(&mut b, Bin::And, &al, &mask)?;
    let a1 = op(&mut b, Bin::LShr, &al, &half)?;
    let b0 = op(&mut b, Bin::And, &bl, &mask)?;
    let b1 = op(&mut b, Bin::LShr, &bl, &half)?;
    let p00 = op(&mut b, Bin::Mul, &a0, &b0)?;
    let p01 = op(&mut b, Bin::Mul, &a0, &b1)?;
    let p10 = op(&mut b, Bin::Mul, &a1, &b0)?;
    let mut high = op(&mut b, Bin::Mul, &a1, &b1)?;
    let mut middle = op(&mut b, Bin::LShr, &p00, &half)?;
    for partial in [&p01, &p10] {
        let digit = op(&mut b, Bin::And, partial, &mask)?;
        let carry = op(&mut b, Bin::LShr, partial, &half)?;
        middle = op(&mut b, Bin::Add, &middle, &digit)?;
        high = op(&mut b, Bin::Add, &high, &carry)?;
    }
    let carry = op(&mut b, Bin::LShr, &middle, &half)?;
    high = op(&mut b, Bin::Add, &high, &carry)?;
    for (a, c) in [(&al, &bh), (&ah, &bl)] {
        let cross = op(&mut b, Bin::Mul, a, c)?;
        high = op(&mut b, Bin::Add, &high, &cross)?;
    }
    let bottom = op(&mut b, Bin::And, &p00, &mask)?;
    let top = op(&mut b, Bin::Shl, &middle, &half)?;
    let low = op(&mut b, Bin::Or, &bottom, &top)?;
    write_words(module, &mut b, &dest, &low, &high)
}

#[derive(Clone, Copy)]
enum Shift {
    Left,
    Right,
    SignedRight,
}

fn shift<'m>(
    types: &TypeCache<'_, '_, 'm>,
    module: &'m Module<'m>,
    name: &str,
    kind: Shift,
) -> Result<(), CodegenError> {
    let word = types.int(64)?;
    let count = types.int(32)?;
    let function = helper(types, module, name, &[types.ptr()?, word, word, count])?;
    let dest = function.parameter(0)?;
    let low = function.parameter(1)?;
    let high = function.parameter(2)?;
    let amount = function.parameter(3)?;
    let [entry, unchanged, classify, small, large, store] =
        ["entry", "unchanged", "classify", "small", "large", "store"]
            .map(|name| module.append_basic_block(&function, name))
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .try_into()
            .map_err(|_| invalid("shift helper block count"))?;
    let mut b = module.builder()?;
    b.position_at_end(&entry)?;
    let zero = module.const_null(count)?;
    let is_zero = b.build_icmp(Ip::Equal, &amount, &zero, c"")?;
    b.build_cond_br(&is_zero, &unchanged, &classify)?;
    b.position_at_end(&unchanged)?;
    b.build_br(&store)?;
    b.position_at_end(&classify)?;
    let boundary = module.const_int(count, 64, false)?;
    let wide = b.build_icmp(Ip::UnsignedGreaterEqual, &amount, &boundary, c"")?;
    b.build_cond_br(&wide, &large, &small)?;
    let shift_op = match kind {
        Shift::Left => Bin::Shl,
        Shift::Right => Bin::LShr,
        Shift::SignedRight => Bin::AShr,
    };
    b.position_at_end(&small)?;
    let count64 = b.build_cast(CastOperation::ZExt, &amount, word, c"")?;
    let sixty_four = module.const_int(word, 64, false)?;
    let inv = op(&mut b, Bin::Sub, &sixty_four, &count64)?;
    let (near_low, near_high) = if matches!(kind, Shift::Left) {
        let left = op(&mut b, Bin::Shl, &low, &count64)?;
        let right = op(&mut b, Bin::Shl, &high, &count64)?;
        let carry = op(&mut b, Bin::LShr, &low, &inv)?;
        (left, op(&mut b, Bin::Or, &right, &carry)?)
    } else {
        let left = op(&mut b, Bin::LShr, &low, &count64)?;
        let right = op(&mut b, shift_op, &high, &count64)?;
        let carry = op(&mut b, Bin::Shl, &high, &inv)?;
        (op(&mut b, Bin::Or, &left, &carry)?, right)
    };
    b.build_br(&store)?;
    b.position_at_end(&large)?;
    let reduced = op(&mut b, Bin::Sub, &amount, &boundary)?;
    let reduced = b.build_cast(CastOperation::ZExt, &reduced, word, c"")?;
    let (far_low, far_high) = match kind {
        Shift::Left => (
            module.const_null(word)?,
            op(&mut b, Bin::Shl, &low, &reduced)?,
        ),
        Shift::Right => (
            op(&mut b, shift_op, &high, &reduced)?,
            module.const_null(word)?,
        ),
        Shift::SignedRight => {
            let sign_bit = module.const_int(word, 63, false)?;
            (
                op(&mut b, shift_op, &high, &reduced)?,
                op(&mut b, Bin::AShr, &high, &sign_bit)?,
            )
        },
    };
    b.build_br(&store)?;
    b.position_at_end(&store)?;
    let out_low = b.build_phi(word, c"")?;
    let out_high = b.build_phi(word, c"")?;
    out_low.add_incoming(&[(&low, &unchanged), (&near_low, &small), (&far_low, &large)])?;
    out_high.add_incoming(&[
        (&high, &unchanged),
        (&near_high, &small),
        (&far_high, &large),
    ])?;
    write_words(module, &mut b, &dest, &out_low, &out_high)
}
