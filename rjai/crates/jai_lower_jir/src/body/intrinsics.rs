//! Resolve compiler intrinsics once, without imposing a procedure-call ABI.
use jai_jir::ScalarIntrinsic as Op;

use super::*;

impl Body<'_, '_, '_> {
    pub(super) fn break_at(&mut self, expr: LocalExprId) -> Result<Vec<ValueId>> {
        let source = self
            .work
            .bridge
            .inputs
            .facts
            .debug_source(self.frame.checked.fragment)
            .ok_or_else(|| self.unsupported(expr, "breakpoint without source"))?;
        let span =
            jai_base::DiagnosticSourceSpan::new(source.clone(), self.frame.ir.expr_span(expr))
                .map_err(|_| self.unsupported(expr, "breakpoint outside source"))?;
        self.builder
            .append_debug_break(self.here()?, jai_jir::DebugSourcePosition::source(span))?;
        Ok(Vec::new())
    }
    pub(super) fn intrinsic(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        symbol: &str,
    ) -> Result<Option<Vec<ValueId>>> {
        let pool = self.work.bridge.inputs.pool;
        let sig = pool.proc_sig(call.signature);
        if matches!(symbol, "memcpy" | "memmove" | "memset" | "memcmp") {
            let ptr = pool.intern_type(TypeView::Pointer {
                pointee: TypeId::VOID,
            });
            let input = if symbol == "memset" { TypeId::U8 } else { ptr };
            let returns: &[TypeId] = if symbol == "memcmp" {
                &[TypeId::S16]
            } else {
                &[]
            };
            if sig.params.as_slice() != [ptr, input, TypeId::S64]
                || sig.returns.as_slice() != returns
                || sig.varargs != jai_intern::Varargs::None
            {
                return Err(self.unsupported(expr, "invalid byte intrinsic signature"));
            }
            return self
                .special_call(expr, call, |this, values| {
                    let args = complete_arguments(values.slots)?;
                    if symbol == "memcmp" {
                        let result = this.work.bridge.ty(TypeId::S16)?;
                        return Ok(vec![this.builder.append_byte_compare(
                            this.here()?,
                            result,
                            args[0],
                            args[1],
                            args[2],
                        )?]);
                    }
                    let source = match symbol {
                        "memcpy" => jai_jir::ByteSource::Copy(args[1]),
                        "memmove" => jai_jir::ByteSource::Move(args[1]),
                        _ => jai_jir::ByteSource::Fill(args[1]),
                    };
                    this.builder
                        .append_byte_transfer(this.here()?, args[0], source, args[2])?;
                    Ok(Vec::new())
                })
                .map(Some);
        }
        let error = || self.unsupported(expr, "invalid scalar intrinsic signature");
        if symbol == "llvm.debugtrap" {
            if !sig.params.is_empty()
                || !sig.returns.is_empty()
                || sig.varargs != jai_intern::Varargs::None
            {
                return Err(error());
            }
            return self
                .special_call(expr, call, |this, _| this.break_at(expr))
                .map(Some);
        }
        let Some((op, suffix)) = Op::from_symbol(symbol) else {
            return Ok(None);
        };
        let [ty] = sig.returns.as_slice() else {
            return Err(error());
        };
        let ty = *ty;
        let (class, bits) = match (op, pool.type_view(ty)) {
            (
                Op::Sqrt,
                TypeView::Float {
                    bits: bits @ (32 | 64),
                },
            ) => ('f', bits),
            (Op::Sqrt, _) => return Err(error()),
            (_, TypeView::Int { bits, .. }) if op != Op::ByteSwap || bits % 16 == 0 => ('i', bits),
            _ => return Err(error()),
        };
        let shape = if op.zero_flag() {
            sig.params.as_slice() == [ty, TypeId::BOOL]
        } else if op.funnel() {
            sig.params.as_slice() == [ty, ty, ty]
        } else {
            sig.params.as_slice() == [ty]
        };
        if !shape
            || suffix.is_some_and(|s| s != format!("{class}{bits}"))
            || sig.varargs != jai_intern::Varargs::None
        {
            return Err(error());
        }
        // Evaluate all authored operands, including the zero-is-poison flag.
        // Returning the width for zero is permitted for either flag value.
        self.special_call(expr, call, |this, values| {
            let args = complete_arguments(values.slots)?;
            let funnel = if op.funnel() {
                Some([args[1], args[2]])
            } else {
                None
            };
            let ty = this.work.bridge.ty(ty)?;
            Ok(vec![this.builder.append_scalar_intrinsic(
                this.here()?,
                ty,
                op,
                args[0],
                funnel,
            )?])
        })
        .map(Some)
    }
}
