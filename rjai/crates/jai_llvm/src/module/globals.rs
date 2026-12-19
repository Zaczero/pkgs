//! Module-owned symbols and object-file attributes. Stock LLVM has no C API
//! to set dso_local explicitly; internal linkage and hidden visibility carry
//! the usual symbol binding guarantees without a private C++ ABI dependency.

use super::*;

macro_rules! llvm_enum {
    ($name:ident, $ffi:ident, $($case:ident = $value:ident),* $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u32)]
        pub enum $name { $($case = bindings::$ffi::$value,)* }
    };
}
pub(super) use llvm_enum;

llvm_enum!(
    Linkage,
    LLVMLinkage,
    External = LLVMExternalLinkage,
    Internal = LLVMInternalLinkage,
    Private = LLVMPrivateLinkage,
    LinkOnceOdr = LLVMLinkOnceODRLinkage,
    WeakOdr = LLVMWeakODRLinkage,
    Weak = LLVMWeakAnyLinkage,
    ExternalWeak = LLVMExternalWeakLinkage,
    Common = LLVMCommonLinkage,
    Appending = LLVMAppendingLinkage,
    AvailableExternally = LLVMAvailableExternallyLinkage
);
llvm_enum!(
    Visibility,
    LLVMVisibility,
    Default = LLVMDefaultVisibility,
    Hidden = LLVMHiddenVisibility,
    Protected = LLVMProtectedVisibility
);
llvm_enum!(
    DllStorageClass,
    LLVMDLLStorageClass,
    Default = LLVMDefaultStorageClass,
    Import = LLVMDLLImportStorageClass,
    Export = LLVMDLLExportStorageClass
);
llvm_enum!(
    UnnamedAddress,
    LLVMUnnamedAddr,
    None = LLVMNoUnnamedAddr,
    Local = LLVMLocalUnnamedAddr,
    Global = LLVMGlobalUnnamedAddr
);
llvm_enum!(
    ThreadLocalMode,
    LLVMThreadLocalMode,
    None = LLVMNotThreadLocal,
    GeneralDynamic = LLVMGeneralDynamicTLSModel,
    LocalDynamic = LLVMLocalDynamicTLSModel,
    InitialExec = LLVMInitialExecTLSModel,
    LocalExec = LLVMLocalExecTLSModel
);
llvm_enum!(
    ComdatSelection,
    LLVMComdatSelectionKind,
    Any = LLVMAnyComdatSelectionKind,
    ExactMatch = LLVMExactMatchComdatSelectionKind,
    Largest = LLVMLargestComdatSelectionKind,
    NoDuplicates = LLVMNoDeduplicateComdatSelectionKind,
    SameSize = LLVMSameSizeComdatSelectionKind
);

pub struct Global<'m, 'ctx> {
    value: Value<'m, 'ctx>,
    element: Type<'ctx>,
}
pub struct Comdat<'m, 'ctx> {
    module: &'m Module<'ctx>,
    generation: u64,
    raw: bindings::LLVMComdatRef,
}

impl<'ctx> Module<'ctx> {
    pub fn add_global(&self, ty: Type<'ctx>, name: &str) -> Result<Global<'_, 'ctx>, LlvmError> {
        self.add_global_in_address_space(ty, 0, name)
    }
    pub fn add_global_in_address_space(
        &self,
        ty: Type<'ctx>,
        address_space: u32,
        name: &str,
    ) -> Result<Global<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if !ty.kind.is_first_class() || !ty.is_sized() || address_space >= (1 << 24) {
            return Err(LlvmError::new(
                "invalid LLVM global storage type or address space",
            ));
        }
        let name = c_string(name, "global name")?;
        // SAFETY: type and address space were checked and the live module owns the returned global.
        let raw = unsafe {
            self.context.llvm.api().LLVMAddGlobalInAddressSpace(
                self.raw,
                ty.raw,
                name.as_ptr(),
                address_space,
            )
        };
        Ok(Global {
            value: self.wrap_value(raw)?,
            element: ty,
        })
    }
    pub fn add_alias2(
        &self,
        ty: Type<'ctx>,
        aliasee: &Value<'_, 'ctx>,
        name: &str,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        self.check_constant(aliasee)?;
        let Some(address_space) = aliasee.ty.address_space() else {
            return Err(LlvmError::new("LLVM aliasee must be a constant pointer"));
        };
        if !(ty.kind == TypeKind::Function || ty.kind.is_first_class() && ty.is_sized()) {
            return Err(LlvmError::new("invalid LLVM alias type"));
        }
        let name = c_string(name, "alias name")?;
        // SAFETY: the alias type and its constant pointer share this live context.
        self.wrap_value(unsafe {
            self.context.llvm.api().LLVMAddAlias2(
                self.raw,
                ty.raw,
                address_space,
                aliasee.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn append_inline_asm(&self, asm: &[u8]) {
        // SAFETY: LLVM copies the supplied bytes while this slice and module are live.
        unsafe {
            self.context.llvm.api().LLVMAppendModuleInlineAsm(
                self.raw,
                asm.as_ptr().cast::<c_char>(),
                asm.len(),
            )
        };
    }
    pub fn get_or_insert_comdat(&self, name: &str) -> Result<Comdat<'_, 'ctx>, LlvmError> {
        let name = c_string(name, "COMDAT name")?;
        // SAFETY: module and NUL-terminated name are live through insertion.
        let raw = unsafe {
            self.context
                .llvm
                .api()
                .LLVMGetOrInsertComdat(self.raw, name.as_ptr())
        };
        if raw.is_null() {
            return Err(LlvmError::new("LLVM returned a null COMDAT"));
        }
        Ok(Comdat {
            module: self,
            generation: self.generation.get(),
            raw,
        })
    }
}

impl Comdat<'_, '_> {
    pub fn set_selection(&self, selection: ComdatSelection) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        // SAFETY: the COMDAT is live in the current module generation and selection is a valid C discriminant.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetComdatSelectionKind(self.raw, selection as u32)
        };
        Ok(())
    }
}

impl<'m, 'ctx> Global<'m, 'ctx> {
    pub fn as_value(&self) -> &Value<'m, 'ctx> {
        &self.value
    }
    pub fn element_type(&self) -> Type<'ctx> {
        self.element
    }
    pub fn set_initializer(&self, initializer: &Value<'_, 'ctx>) -> Result<(), LlvmError> {
        let module = self.value.module;
        module.check_handle(module, self.value.generation)?;
        module.check_constant(initializer)?;
        if initializer.ty != self.element {
            return Err(LlvmError::new("LLVM global initializer type mismatch"));
        }
        // SAFETY: this live global and the constant initializer have matching storage type.
        unsafe {
            module
                .context
                .llvm
                .api()
                .LLVMSetInitializer(self.value.raw, initializer.raw)
        };
        Ok(())
    }
    pub fn set_global_constant(&self, constant: bool) -> Result<(), LlvmError> {
        let module = self.value.module;
        module.check_handle(module, self.value.generation)?;
        // SAFETY: the handle is a live global variable.
        unsafe {
            module
                .context
                .llvm
                .api()
                .LLVMSetGlobalConstant(self.value.raw, i32::from(constant))
        };
        Ok(())
    }
    pub fn set_thread_local_mode(&self, mode: ThreadLocalMode) -> Result<(), LlvmError> {
        let module = self.value.module;
        module.check_handle(module, self.value.generation)?;
        // SAFETY: a live global variable and a checked TLS model.
        unsafe {
            module
                .context
                .llvm
                .api()
                .LLVMSetThreadLocalMode(self.value.raw, mode as u32)
        };
        Ok(())
    }
    pub fn set_comdat(&self, comdat: &Comdat<'_, 'ctx>) -> Result<(), LlvmError> {
        let module = self.value.module;
        module.check_handle(module, self.value.generation)?;
        module.check_handle(comdat.module, comdat.generation)?;
        // SAFETY: the live global variable and COMDAT were checked to share this module.
        unsafe {
            module
                .context
                .llvm
                .api()
                .LLVMSetComdat(self.value.raw, comdat.raw)
        };
        Ok(())
    }
}

impl<'m, 'ctx> Function<'m, 'ctx> {
    pub fn as_value(&self) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        self.module.wrap_value(self.raw)
    }
    /// The physical result type established by this function's declaration.
    pub fn return_type(&self) -> Type<'ctx> {
        self.function_type.result
    }
    pub fn parameter(&self, index: usize) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        if index >= self.function_type.parameters.len() {
            return Err(LlvmError::new("LLVM function parameter index out of range"));
        }
        // SAFETY: this is a live function and index was checked against its exact parameter count.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMGetParam(self.raw, index as u32)
        })
    }
    pub fn set_comdat(&self, comdat: &Comdat<'_, 'ctx>) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        self.module.check_handle(comdat.module, comdat.generation)?;
        // SAFETY: the live function and COMDAT were checked to share this module.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetComdat(self.raw, comdat.raw)
        };
        Ok(())
    }
}

macro_rules! symbol_setters {
    ($name:ident, $ffi:ident, $ty:ty) => {
        pub fn $name(&self, value: $ty) -> Result<(), LlvmError> {
            self.module.check_handle(self.module, self.generation)?;
            self.check_global_value()?;
            // SAFETY: handle is a live LLVM GlobalValue and value is a checked C discriminant.
            unsafe { self.module.context.llvm.api().$ffi(self.raw, value as u32) };
            Ok(())
        }
    };
}

impl Value<'_, '_> {
    fn check_global_value(&self) -> Result<(), LlvmError> {
        // SAFETY: callers already checked this value's generation.
        match unsafe { self.module.context.llvm.api().LLVMGetValueKind(self.raw) } {
            bindings::LLVMValueKind::LLVMFunctionValueKind
            | bindings::LLVMValueKind::LLVMGlobalVariableValueKind
            | bindings::LLVMValueKind::LLVMGlobalAliasValueKind => Ok(()),
            _ => Err(LlvmError::new("operation requires an LLVM symbol")),
        }
    }
    symbol_setters!(set_linkage, LLVMSetLinkage, Linkage);
    symbol_setters!(set_visibility, LLVMSetVisibility, Visibility);
    symbol_setters!(
        set_dll_storage_class,
        LLVMSetDLLStorageClass,
        DllStorageClass
    );
    symbol_setters!(set_unnamed_addr, LLVMSetUnnamedAddress, UnnamedAddress);

    pub fn set_section(&self, name: &str) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let name = c_string(name, "section name")?;
        let api = self.module.context.llvm.api();
        // SAFETY: value is live and only GlobalObjects can have sections.
        match unsafe { api.LLVMGetValueKind(self.raw) } {
            bindings::LLVMValueKind::LLVMFunctionValueKind
            | bindings::LLVMValueKind::LLVMGlobalVariableValueKind => {},
            _ => {
                return Err(LlvmError::new(
                    "only LLVM functions and globals own sections",
                ));
            },
        }
        // SAFETY: checked GlobalObject and live C string.
        unsafe { api.LLVMSetSection(self.raw, name.as_ptr()) };
        Ok(())
    }
}
