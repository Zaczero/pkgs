//! Canonical intrinsic names from the loaded LLVM provider.

use rustc_hash::FxHashSet;

use super::*;

impl bindings::Api {
    /// # Safety
    /// `ty` must be a live function type owned by this provider's context.
    pub(super) unsafe fn parameters(
        &self,
        ty: bindings::LLVMTypeRef,
    ) -> Vec<bindings::LLVMTypeRef> {
        // SAFETY: ty remains unchanged between the count and fill.
        unsafe {
            let mut params = vec![null_mut(); self.LLVMCountParamTypes(ty) as usize];
            if !params.is_empty() {
                self.LLVMGetParamTypes(ty, params.as_mut_ptr());
            }
            params
        }
    }

    /// # Safety
    /// `ty` must be a live struct type owned by this provider's context.
    unsafe fn defined_fields(&self, ty: bindings::LLVMTypeRef) -> Vec<bindings::LLVMTypeRef> {
        // SAFETY: never query the body of an opaque struct, and fill the exact
        // number of slots reported by the same, unchanged type.
        unsafe {
            if self.LLVMIsOpaqueStruct(ty) != 0 {
                return Vec::new();
            }
            let mut fields = vec![null_mut(); self.LLVMCountStructElementTypes(ty) as usize];
            if !fields.is_empty() {
                self.LLVMGetStructElementTypes(ty, fields.as_mut_ptr());
            }
            fields
        }
    }
}

impl Context {
    /// Resolve a source intrinsic spelling against an exact, unconstrained LLVM
    /// function type. The bitcode reader asks LLVM to remangle the declaration;
    /// the C API has no remangle-by-signature entry point. Only this one prototype
    /// crosses the buffer boundary, never the program being compiled.
    pub fn intrinsic_names(
        &self,
        symbol: &str,
        ty: &FunctionType<'_>,
    ) -> Result<(String, String), LlvmError> {
        let probe = self.module("intrinsic signature")?;
        probe.add_function(symbol, ty)?;
        // SAFETY: this is a live module, and the returned buffer is owned by us.
        let bytes = unsafe { self.llvm.api().LLVMWriteBitcodeToMemoryBuffer(probe.raw) };
        if bytes.is_null() {
            return Err(LlvmError::new(
                "LLVM could not serialize the intrinsic signature",
            ));
        }
        self.clear_diagnostics();
        let canonical = self.read_module_buffer(bytes)?;
        canonical.verify()?;
        canonical.sole_intrinsic_names()
    }
}

impl Module<'_> {
    /// Construct the base and canonical names of the module's sole intrinsic declaration.
    ///
    /// The declaration must already be parsed and verified. Overload types are
    /// recovered from its concrete LLVM function type; LLVM owns their mangling.
    pub fn sole_intrinsic_names(&self) -> Result<(String, String), LlvmError> {
        let api = self.context.llvm.api();
        let canonical = self.sole_function_name()?;
        // SAFETY: the module and its first function remain live and unchanged
        // for this operation. All returned type handles belong to its context.
        let function = unsafe { api.LLVMGetFirstFunction(self.raw) };
        // SAFETY: sole_function_name established that function is non-null
        // and the module has not been mutated.
        let id = unsafe { api.LLVMGetIntrinsicID(function) };
        if id == 0 {
            return Err(LlvmError::new("the LLVM declaration is not an intrinsic"));
        }
        let mut base_len = 0;
        // SAFETY: the nonzero ID came from LLVM; the returned static name lives
        // for the loaded library's lifetime.
        let base_ptr = unsafe { api.LLVMIntrinsicGetName(id, &mut base_len) };
        if base_ptr.is_null() {
            return Err(LlvmError::new("LLVM returned no intrinsic base name"));
        }
        // SAFETY: LLVM returned base_len bytes owned by the loaded library.
        let base = std::str::from_utf8(unsafe {
            std::slice::from_raw_parts(base_ptr.cast::<u8>(), base_len)
        })
        .map_err(|_| LlvmError::new("LLVM intrinsic base name is not UTF-8"))?;
        // SAFETY: id is a nonzero intrinsic ID returned by this library.
        if unsafe { api.LLVMIntrinsicIsOverloaded(id) } == 0 {
            return Ok((base.to_owned(), base.to_owned()));
        }
        let suffix = canonical
            .strip_prefix(base)
            .ok_or_else(|| LlvmError::new("LLVM intrinsic name has the wrong base"))?;

        // SAFETY: function is a live function belonging to this module.
        let function_type = unsafe { api.LLVMGlobalGetValueType(function) };
        // SAFETY: LLVMGlobalGetValueType returned this function's type.
        let mut pending = unsafe { api.parameters(function_type) };
        // SAFETY: function_type is the live function type from this context.
        pending.push(unsafe { api.LLVMGetReturnType(function_type) });
        let mut seen = FxHashSet::default();
        let mut candidates = Vec::new();
        while let Some(ty) = pending.pop() {
            if ty.is_null() || !seen.insert(ty) {
                continue;
            }
            // SAFETY: the non-null type came from the live function type or
            // one of its recursively queried element types.
            let kind = unsafe { api.LLVMGetTypeKind(ty) };
            use bindings::LLVMTypeKind as K;
            match kind {
                K::LLVMStructTypeKind => {
                    // LLVM's name API may assert on a partial overload list
                    // containing an unnamed identified struct. Jai emits
                    // structural aggregates, so omit those unnameable types.
                    // SAFETY: the kind check established a live struct type.
                    let literal = unsafe { api.LLVMIsLiteralStruct(ty) } != 0;
                    // SAFETY: ty is a live struct in this context.
                    let named = !unsafe { api.LLVMGetStructName(ty) }.is_null();
                    if literal || named {
                        candidates.push(ty);
                    }
                    // SAFETY: ty is a live struct in this context.
                    pending.extend(unsafe { api.defined_fields(ty) });
                },
                K::LLVMArrayTypeKind | K::LLVMVectorTypeKind | K::LLVMScalableVectorTypeKind => {
                    candidates.push(ty);
                    // SAFETY: the kind check admits array and vector types.
                    pending.push(unsafe { api.LLVMGetElementType(ty) });
                },
                K::LLVMVoidTypeKind
                | K::LLVMHalfTypeKind
                | K::LLVMFloatTypeKind
                | K::LLVMDoubleTypeKind
                | K::LLVMX86_FP80TypeKind
                | K::LLVMFP128TypeKind
                | K::LLVMPPC_FP128TypeKind
                | K::LLVMIntegerTypeKind
                | K::LLVMPointerTypeKind
                | K::LLVMMetadataTypeKind
                | K::LLVMBFloatTypeKind
                | K::LLVMX86_AMXTypeKind
                | K::LLVMByteTypeKind => candidates.push(ty),
                _ => {},
            }
        }

        let mut pieces = Vec::new();
        for ty in candidates {
            // SAFETY: candidates came from the live module's context.
            if !unsafe { self.overload_type_has_name(ty) } {
                continue;
            }
            // SAFETY: id and ty came from this LLVM provider and context.
            let name = unsafe { self.intrinsic_name_for_types(id, &mut [ty]) }?;
            let piece = name.strip_prefix(base).ok_or_else(|| {
                LlvmError::new("LLVM constructed an intrinsic with the wrong base")
            })?;
            pieces.push((piece.to_owned(), ty));
        }

        // Each name piece is generated by LLVM, including target-specific and
        // aggregate mangling. Dynamic programming avoids guessing type order
        // or enumerating combinations of overload types.
        let mut previous = vec![None; suffix.len() + 1];
        previous[0] = Some((0, 0));
        for offset in 0..suffix.len() {
            if previous[offset].is_none() {
                continue;
            }
            let Some(rest) = suffix.get(offset..) else {
                continue;
            };
            for (index, (piece, _)) in pieces.iter().enumerate() {
                if piece.is_empty() || !rest.starts_with(piece) {
                    continue;
                }
                let next = offset + piece.len();
                if previous[next].is_none() {
                    previous[next] = Some((offset, index));
                }
            }
        }
        if previous[suffix.len()].is_none() {
            return Err(LlvmError::new(
                "LLVM intrinsic overload types could not be recovered from its signature",
            ));
        }
        let mut types = Vec::new();
        let mut offset = suffix.len();
        while offset != 0 {
            let (prior, index) = previous[offset].expect("reachable overload-name prefix");
            types.push(pieces[index].1);
            offset = prior;
        }
        types.reverse();
        // SAFETY: all retained types and the ID came from this provider and
        // the live module's context.
        let constructed = unsafe { self.intrinsic_name_for_types(id, &mut types) }?;
        if constructed != canonical {
            return Err(LlvmError::new(
                "LLVM intrinsic canonical-name construction disagreed with its declaration",
            ));
        }
        Ok((base.to_owned(), constructed))
    }

    /// # Safety
    /// `ty` must be a live type from this module's context.
    unsafe fn overload_type_has_name(&self, ty: bindings::LLVMTypeRef) -> bool {
        let api = self.context.llvm.api();
        let mut pending = vec![ty];
        let mut seen = FxHashSet::default();
        while let Some(ty) = pending.pop() {
            if ty.is_null() || !seen.insert(ty) {
                continue;
            }
            // SAFETY: the handles were obtained from this live context, and
            // each type-specific query is guarded by its LLVM type kind.
            match unsafe { api.LLVMGetTypeKind(ty) } {
                bindings::LLVMTypeKind::LLVMStructTypeKind => {
                    // SAFETY: the kind check established a live struct type.
                    let literal = unsafe { api.LLVMIsLiteralStruct(ty) } != 0;
                    let named = if literal {
                        true
                    } else {
                        // SAFETY: ty is a live struct in this context.
                        !unsafe { api.LLVMGetStructName(ty) }.is_null()
                    };
                    if !literal && !named {
                        return false;
                    }
                    // SAFETY: ty is a live struct in this context.
                    pending.extend(unsafe { api.defined_fields(ty) });
                },
                bindings::LLVMTypeKind::LLVMArrayTypeKind
                | bindings::LLVMTypeKind::LLVMVectorTypeKind
                | bindings::LLVMTypeKind::LLVMScalableVectorTypeKind => {
                    // SAFETY: the kind check admits array and vector types.
                    pending.push(unsafe { api.LLVMGetElementType(ty) });
                },
                _ => {},
            }
        }
        true
    }

    /// # Safety
    /// `id` must identify an intrinsic in this library and every type must be
    /// live in this module's context and suitable for LLVM intrinsic mangling.
    unsafe fn intrinsic_name_for_types(
        &self,
        id: u32,
        types: &mut [bindings::LLVMTypeRef],
    ) -> Result<String, LlvmError> {
        let api = self.context.llvm.api();
        let mut length = 0;
        // SAFETY: every type was obtained from this live module's context, the
        // ID belongs to this provider, and the API copies the resulting name.
        let name = unsafe {
            api.LLVMIntrinsicCopyOverloadedName2(
                self.raw,
                id,
                types.as_mut_ptr(),
                types.len(),
                &mut length,
            )
        };
        if name.is_null() {
            return Err(LlvmError::new("LLVM could not construct an intrinsic name"));
        }
        // SAFETY: LLVM returned an owned allocation with length initialized
        // bytes, which remain live until the disposal below.
        let result =
            std::str::from_utf8(unsafe { std::slice::from_raw_parts(name.cast::<u8>(), length) })
                .map(str::to_owned)
                .map_err(|_| LlvmError::new("LLVM intrinsic name is not UTF-8"));
        // SAFETY: LLVM returns an owned message-compatible allocation.
        unsafe { api.LLVMDisposeMessage(name) };
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_intrinsic_names_use_the_loaded_provider_and_concrete_signature() {
        let context = Context::new(Llvm::load().unwrap()).unwrap();
        for (declaration, expected) in [
            ("declare void @llvm.trap()", "llvm.trap"),
            ("declare i32 @llvm.ctpop(i32)", "llvm.ctpop.i32"),
            ("declare i64 @llvm.ctpop.wrong(i64)", "llvm.ctpop.i64"),
            (
                "declare { i32, i1 } @llvm.sadd.with.overflow(i32, i32)",
                "llvm.sadd.with.overflow.i32",
            ),
            (
                "declare i64 @llvm.experimental.constrained.fptosi(float, metadata)",
                "llvm.experimental.constrained.fptosi.i64.f32",
            ),
            (
                "declare void @llvm.memcpy.p0.p0.i64(ptr, ptr, i64, i1)",
                "llvm.memcpy.p0.p0.i64",
            ),
        ] {
            let module = context
                .parse_ir(declaration, "canonical-intrinsic.ll")
                .unwrap();
            module.verify().unwrap();
            let (_, canonical) = module.sole_intrinsic_names().unwrap();
            assert_eq!(canonical, expected);
        }
    }
}
