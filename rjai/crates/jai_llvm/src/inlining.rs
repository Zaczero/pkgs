use crate::{LlvmError, Module, bindings};

pub(crate) fn disable_module_inlining(module: &Module<'_>) -> Result<(), LlvmError> {
    let api = module.context().llvm().api();
    let index = bindings::_bindgen_ty_1::LLVMAttributeFunctionIndex as u32;
    // SAFETY: the static C string contains the specified number of bytes.
    let noinline =
        unsafe { api.LLVMGetEnumAttributeKindForName(c"noinline".as_ptr(), "noinline".len()) };
    // SAFETY: the static C string contains the specified number of bytes.
    let alwaysinline = unsafe {
        api.LLVMGetEnumAttributeKindForName(c"alwaysinline".as_ptr(), "alwaysinline".len())
    };
    if noinline == 0 || alwaysinline == 0 {
        return Err(LlvmError::new(
            "LLVM does not expose the inlining attributes",
        ));
    }
    // SAFETY: noinline was resolved by this library and the module retains its
    // live context.
    let attribute = unsafe { api.LLVMCreateEnumAttribute(module.context().raw(), noinline, 0) };
    if attribute.is_null() {
        return Err(LlvmError::new(
            "LLVMCreateEnumAttribute returned null for `noinline`",
        ));
    }
    // The global debugging option overrides explicit source requests,
    // including call-site requests, which otherwise override function noinline.
    // SAFETY: the module remains live for the traversal.
    let mut function = unsafe { api.LLVMGetFirstFunction(module.raw()) };
    while !function.is_null() {
        // SAFETY: function belongs to this live module and attribute was
        // created in its context; the index selects function attributes.
        unsafe {
            api.LLVMRemoveEnumAttributeAtIndex(function, index, alwaysinline);
            if api.LLVMIsDeclaration(function) == 0 {
                api.LLVMAddAttributeAtIndex(function, index, attribute);
            }
        }
        // SAFETY: function is a live member of the module.
        let mut block = unsafe { api.LLVMGetFirstBasicBlock(function) };
        while !block.is_null() {
            // SAFETY: block belongs to the live function.
            let mut instruction = unsafe { api.LLVMGetFirstInstruction(block) };
            while !instruction.is_null() {
                // SAFETY: instruction belongs to the live block; the
                // call-site attribute operation is guarded by LLVMIsACallInst.
                unsafe {
                    if !api.LLVMIsACallInst(instruction).is_null() {
                        api.LLVMRemoveCallSiteEnumAttribute(instruction, index, alwaysinline);
                    }
                    instruction = api.LLVMGetNextInstruction(instruction);
                }
            }
            // SAFETY: block remains live; changing attributes does not remove it.
            block = unsafe { api.LLVMGetNextBasicBlock(block) };
        }
        // SAFETY: function remains live; changing attributes does not remove it.
        function = unsafe { api.LLVMGetNextFunction(function) };
    }
    Ok(())
}
