use std::cell::{Cell, RefCell};
use std::ffi::{CStr, CString, c_char, c_void};
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::ptr::{NonNull, null_mut};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::loader::{Llvm, LlvmError};
use crate::{Diagnostic, DiagnosticSeverity, bindings};

#[path = "module/intrinsics.rs"]
mod intrinsics;

mod builder;
mod constants;
mod debug_info;
mod globals;
mod types;

pub use builder::{
    AtomicOrdering, AtomicRmw, Attribute, AttributeIndex, BinaryOperation, CallConvention,
    CastOperation, FloatPredicate, InlineAsmOptions, IntPredicate, IntegerFlags, TailCall,
};
pub use debug_info::{
    CompileUnit, DebugEmission, DebugEnumerator, DebugExpression, DebugFile, DebugGlobal,
    DebugLocalScope, DebugLocation, DebugMember, DebugRecord, DebugScope, DebugStruct,
    DebugSubprogram, DebugSubroutineType, DebugType, DebugTypeTracker, DebugVariable, DiBuilder,
    DwarfCompositeTag, DwarfEncoding, GlobalDebugExpression, Metadata, ModuleFlagBehavior,
    ReplaceableDebugType, Subprogram, TrackedDebugType,
};
pub use globals::{
    Comdat, ComdatSelection, DllStorageClass, Global, Linkage, ThreadLocalMode, UnnamedAddress,
    Visibility,
};
pub use types::TypeKind;
use types::{collect_raw, with_operands};

struct DiagnosticCollector {
    api: *const bindings::Api,
    messages: RefCell<Vec<Diagnostic>>,
    callback_failed: AtomicBool,
}

pub struct Context {
    llvm: Llvm,
    raw: bindings::LLVMContextRef,
    diagnostics: NonNull<DiagnosticCollector>,
    _not_send_or_sync: PhantomData<Rc<()>>,
}

impl Context {
    pub fn new(llvm: Llvm) -> Result<Self, LlvmError> {
        let api = llvm.api();
        // SAFETY: the loaded library is retained by llvm.
        let raw = unsafe { api.LLVMContextCreate() };
        if raw.is_null() {
            return Err(LlvmError::new(format!(
                "LLVMContextCreate failed in {}",
                llvm.source()
            )));
        }
        let diagnostics = NonNull::new(Box::into_raw(Box::new(DiagnosticCollector {
            api,
            messages: RefCell::new(Vec::new()),
            callback_failed: AtomicBool::new(false),
        })))
        .expect("Box::into_raw cannot return null");
        // SAFETY: raw is live. Keep ownership as a raw pointer so moving the
        // Context never reasserts Box exclusivity over LLVM's callback data.
        unsafe {
            api.LLVMContextSetDiagnosticHandler(
                raw,
                Some(collect_diagnostic),
                diagnostics.as_ptr().cast(),
            );
        }
        Ok(Self {
            llvm,
            raw,
            diagnostics,
            _not_send_or_sync: PhantomData,
        })
    }

    pub fn module(&self, name: &str) -> Result<Module<'_>, LlvmError> {
        let name = c_string(name, "module name")?;
        // SAFETY: the context is live and name is a NUL-terminated string.
        let raw = unsafe {
            self.llvm
                .api()
                .LLVMModuleCreateWithNameInContext(name.as_ptr(), self.raw)
        };
        if raw.is_null() {
            return Err(LlvmError::new(format!(
                "LLVMModuleCreateWithNameInContext failed for {}",
                self.llvm.source()
            )));
        }
        Ok(Module {
            context: self,
            raw,
            generation: Cell::new(0),
            debug_builders: Cell::new(0),
            debug_builder_failed: Cell::new(false),
            debug_metadata_epoch: Cell::new(0),
        })
    }

    /// Parse an LLVM IR snapshot in this context. The parser takes ownership
    /// of the memory buffer, so it is not disposed separately.
    pub fn parse_ir(&self, ir: &str, source_name: &str) -> Result<Module<'_>, LlvmError> {
        let source_name = c_string(source_name, "IR source name")?;
        self.clear_diagnostics();
        let api = self.llvm.api();
        // SAFETY: LLVM copies the initialized IR bytes and reads source_name
        // only during this call; both inputs remain live for that duration.
        let buffer = unsafe {
            api.LLVMCreateMemoryBufferWithMemoryRangeCopy(
                ir.as_ptr().cast::<c_char>(),
                ir.len(),
                source_name.as_ptr(),
            )
        };
        if buffer.is_null() {
            return Err(LlvmError::new(format!(
                "LLVM could not allocate an IR buffer for {}",
                source_name.to_string_lossy()
            )));
        }
        self.read_module_buffer(buffer)
    }

    /// Consume an LLVM-owned buffer containing either assembly or bitcode.
    fn read_module_buffer(
        &self,
        buffer: bindings::LLVMMemoryBufferRef,
    ) -> Result<Module<'_>, LlvmError> {
        let api = self.llvm.api();
        let mut raw = null_mut();
        let mut parse_message = null_mut();
        // SAFETY: the context and buffer are live; the parser consumes buffer
        // and writes the two local output slots.
        let failed =
            unsafe { api.LLVMParseIRInContext(self.raw, buffer, &mut raw, &mut parse_message) }
                != 0;
        // SAFETY: the parser returned either null or an owned LLVM message.
        let parse_message = unsafe { take_message(api, parse_message) };
        if failed || raw.is_null() {
            if !raw.is_null() {
                // SAFETY: a non-null output module is owned by this call.
                unsafe { api.LLVMDisposeModule(raw) };
            }
            let diagnostics = self.take_diagnostics();
            return Err(LlvmError::new(join_diagnostics(
                "LLVM IR parse failed",
                parse_message,
                &diagnostics,
            )));
        }

        let module = Module {
            context: self,
            raw,
            generation: Cell::new(0),
            debug_builders: Cell::new(0),
            debug_builder_failed: Cell::new(false),
            debug_metadata_epoch: Cell::new(0),
        };
        let diagnostics = self.take_diagnostics();
        if let Some(message) = diagnostics.iter().find(|diagnostic| {
            matches!(
                diagnostic.severity,
                DiagnosticSeverity::Error | DiagnosticSeverity::Warning
            )
        }) {
            drop(module);
            return Err(LlvmError::new(format!(
                "LLVM IR parse emitted a diagnostic: {}",
                message.message
            )));
        }
        Ok(module)
    }

    pub fn int_type(&self, bits: u32) -> Result<Type<'_>, LlvmError> {
        if !(1..=(1 << 23)).contains(&bits) {
            return Err(LlvmError::new("LLVM integer width must be in 1..=2^23"));
        }
        // SAFETY: self retains the live context and LLVM accepts this width.
        let raw = unsafe { self.llvm.api().LLVMIntTypeInContext(self.raw, bits) };
        self.non_null_type(raw, "LLVMIntTypeInContext")
    }

    pub fn pointer_type(&self, address_space: u32) -> Result<Type<'_>, LlvmError> {
        if address_space >= (1 << 24) {
            return Err(LlvmError::new("LLVM pointer address space exceeds 24 bits"));
        }
        // SAFETY: self retains the live context and address_space is an LLVM
        // address-space number.
        let raw = unsafe {
            self.llvm
                .api()
                .LLVMPointerTypeInContext(self.raw, address_space)
        };
        if raw.is_null() {
            return Err(LlvmError::new(
                "LLVMPointerTypeInContext returned a null type",
            ));
        }
        Ok(Type {
            context: self,
            raw,
            kind: TypeKind::Pointer,
        })
    }

    pub fn function_type<'ctx>(
        &'ctx self,
        result: Type<'ctx>,
        parameters: &[Type<'ctx>],
        variadic: bool,
    ) -> Result<FunctionType<'ctx>, LlvmError> {
        if !std::ptr::eq(result.context, self)
            || parameters
                .iter()
                .any(|parameter| !std::ptr::eq(parameter.context, self))
        {
            return Err(LlvmError::new(
                "LLVM function type contains a type from another context",
            ));
        }
        if !(result.kind == TypeKind::Void || result.kind.is_first_class())
            || parameters.iter().any(|ty| !ty.kind.is_first_class())
        {
            return Err(LlvmError::new(
                "invalid LLVM function parameter or result type",
            ));
        }
        let mut parameter_types = collect_raw(parameters.iter().map(|parameter| parameter.raw));
        let raw = with_operands(&mut parameter_types, |parameter_types, len| {
            // SAFETY: all types were checked to belong to this live context; the
            // pointer array contains len elements and remains live.
            unsafe {
                self.llvm.api().LLVMFunctionType(
                    result.raw,
                    parameter_types,
                    len,
                    i32::from(variadic),
                )
            }
        })?;
        if raw.is_null() {
            return Err(LlvmError::new("LLVMFunctionType returned a null type"));
        }
        Ok(FunctionType {
            context: self,
            raw,
            result,
            parameters: parameters.to_vec(),
            variadic,
        })
    }

    fn collector(&self) -> &DiagnosticCollector {
        // SAFETY: only Drop frees this allocation; the callback also uses
        // shared references and all mutation is internal to the collector.
        unsafe { self.diagnostics.as_ref() }
    }

    pub fn take_diagnostics(&self) -> Vec<Diagnostic> {
        let mut diagnostics = std::mem::take(&mut *self.collector().messages.borrow_mut());
        if self
            .collector()
            .callback_failed
            .swap(false, Ordering::Relaxed)
        {
            diagnostics.push(Diagnostic {
                severity: DiagnosticSeverity::Error,
                message: "LLVM diagnostic callback panicked while recording a diagnostic".into(),
            });
        }
        diagnostics
    }

    pub(crate) fn clear_diagnostics(&self) {
        self.collector().messages.borrow_mut().clear();
    }

    pub(crate) fn llvm(&self) -> &Llvm {
        &self.llvm
    }

    pub(crate) fn raw(&self) -> bindings::LLVMContextRef {
        self.raw
    }

    fn non_null_type<'ctx>(
        &'ctx self,
        raw: bindings::LLVMTypeRef,
        operation: &str,
    ) -> Result<Type<'ctx>, LlvmError> {
        if raw.is_null() {
            return Err(LlvmError::new(format!("{operation} returned a null type")));
        }
        Ok(Type {
            context: self,
            raw,
            kind: TypeKind::Integer,
        })
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        // SAFETY: raw is uniquely owned here; detaching the callback precedes
        // disposal while its collector and loaded library are still alive.
        unsafe {
            self.llvm
                .api()
                .LLVMContextSetDiagnosticHandler(self.raw, None, null_mut());
            self.llvm.api().LLVMContextDispose(self.raw);
            // No LLVM callback can access the Box::into_raw allocation now.
            drop(Box::from_raw(self.diagnostics.as_ptr()));
        }
    }
}

/// # Safety
/// LLVM must provide a live diagnostic and the collector installed with its
/// context; the callback must run before that handler is detached.
unsafe extern "C" fn collect_diagnostic(
    diagnostic_info: bindings::LLVMDiagnosticInfoRef,
    opaque: *mut c_void,
) {
    if diagnostic_info.is_null() || opaque.is_null() {
        return;
    }
    // A panic must never unwind through LLVM's C callback.
    // SAFETY: the context installs a stable collector and keeps it
    // alive until after LLVM's diagnostic handler is detached.
    let collector = unsafe { &*opaque.cast::<DiagnosticCollector>() };
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: the collector points into the LLVM library retained by the
        // context for the entire installed-handler lifetime.
        let api = unsafe { &*collector.api };
        // SAFETY: LLVM supplies a live diagnostic for the callback duration.
        let severity = unsafe { api.LLVMGetDiagInfoSeverity(diagnostic_info) };
        // SAFETY: the same live diagnostic is valid for description retrieval.
        let description = unsafe { api.LLVMGetDiagInfoDescription(diagnostic_info) };
        // SAFETY: LLVM returned an owned message from this library.
        let message = unsafe { take_message(api, description) };
        let severity = match severity {
            bindings::LLVMDiagnosticSeverity::LLVMDSError => DiagnosticSeverity::Error,
            bindings::LLVMDiagnosticSeverity::LLVMDSWarning => DiagnosticSeverity::Warning,
            bindings::LLVMDiagnosticSeverity::LLVMDSRemark => DiagnosticSeverity::Remark,
            bindings::LLVMDiagnosticSeverity::LLVMDSNote => DiagnosticSeverity::Note,
            other => DiagnosticSeverity::Unknown(other),
        };
        collector
            .messages
            .borrow_mut()
            .push(Diagnostic { severity, message });
    }))
    .is_err()
    {
        collector.callback_failed.store(true, Ordering::Relaxed);
    }
}

pub struct Module<'ctx> {
    pub(crate) context: &'ctx Context,
    pub(crate) raw: bindings::LLVMModuleRef,
    generation: Cell<u64>,
    debug_builders: Cell<usize>,
    debug_builder_failed: Cell<bool>,
    debug_metadata_epoch: Cell<u64>,
}

impl<'ctx> Module<'ctx> {
    pub fn set_target_triple(&self, triple: &str) -> Result<(), LlvmError> {
        let triple =
            CString::new(triple).map_err(|_| LlvmError::new("target triple contains NUL"))?;
        // SAFETY: LLVM copies the triple into this live module.
        unsafe {
            self.context
                .llvm
                .api()
                .LLVMSetTarget(self.raw, triple.as_ptr())
        };
        Ok(())
    }

    pub fn target_triple(&self) -> Option<String> {
        // SAFETY: self retains the live module and its library.
        let triple = unsafe { self.context.llvm.api().LLVMGetTarget(self.raw) };
        if triple.is_null() {
            return None;
        }
        // SAFETY: LLVM returns a NUL-terminated string owned by the live
        // module; it is copied before any module mutation.
        let triple = unsafe { CStr::from_ptr(triple) }
            .to_string_lossy()
            .into_owned();
        (!triple.is_empty()).then_some(triple)
    }

    pub fn verify(&self) -> Result<(), LlvmError> {
        self.check_debug_finalized()?;
        self.context.clear_diagnostics();
        let mut error_message = null_mut();
        // SAFETY: self is a live module and error_message is a writable local
        // output slot; the chosen action returns rather than aborting.
        let failed = unsafe {
            self.context.llvm.api().LLVMVerifyModule(
                self.raw,
                bindings::LLVMVerifierFailureAction::LLVMReturnStatusAction,
                &mut error_message,
            )
        } != 0;
        // SAFETY: verification returned null or an owned LLVM message.
        let error_message = unsafe { take_message(self.context.llvm.api(), error_message) };
        let diagnostics = self.context.take_diagnostics();
        if failed {
            return Err(LlvmError::new(join_diagnostics(
                "LLVM module verification failed",
                error_message,
                &diagnostics,
            )));
        }
        if let Some(diagnostic) = diagnostics
            .iter()
            .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        {
            return Err(LlvmError::new(format!(
                "LLVM module verification emitted an error: {}",
                diagnostic.message
            )));
        }
        Ok(())
    }

    pub fn print_ir(&self) -> Result<String, LlvmError> {
        self.check_debug_finalized()?;
        // SAFETY: self is a live module belonging to this library.
        let message = unsafe { self.context.llvm.api().LLVMPrintModuleToString(self.raw) };
        if message.is_null() {
            return Err(LlvmError::new("LLVMPrintModuleToString returned null"));
        }
        // SAFETY: LLVM returned a live NUL-terminated message owned here.
        Ok(unsafe { take_message(self.context.llvm.api(), message) })
    }

    /// Returns the name of the only function in a module.
    pub fn sole_function_name(&self) -> Result<String, LlvmError> {
        let api = self.context.llvm.api();
        // SAFETY: The module is live and retains both function handles for
        // this borrow. LLVM owns the returned name bytes until module mutation.
        unsafe {
            let function = api.LLVMGetFirstFunction(self.raw);
            if function.is_null() || !api.LLVMGetNextFunction(function).is_null() {
                return Err(LlvmError::new("expected one LLVM function"));
            }
            let mut length = 0;
            let name = api.LLVMGetValueName2(function, &mut length);
            if name.is_null() {
                return Err(LlvmError::new("LLVM function has no name"));
            }
            let bytes = std::slice::from_raw_parts(name.cast::<u8>(), length);
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| LlvmError::new("LLVM function name is not UTF-8"))
        }
    }

    /// Links `source` into the destination, returning it only on success.
    /// LLVM consumes the source module on both success and failure.
    pub fn link(self, source: Module<'ctx>) -> Result<Self, LlvmError> {
        if !std::ptr::eq(self.context, source.context) {
            return Err(LlvmError::new(
                "LLVM source module belongs to another context",
            ));
        }
        self.check_debug_finalized()?;
        source.check_debug_finalized()?;
        self.context.clear_diagnostics();
        let source = ManuallyDrop::new(source);
        // SAFETY: both live modules share a context; LLVM consumes source on
        // success or failure, and ManuallyDrop prevents a second disposal.
        let failed = unsafe {
            self.context
                .llvm
                .api()
                .LLVMLinkModules2(self.raw, source.raw)
        } != 0;
        let diagnostics = self.context.take_diagnostics();
        if failed {
            return Err(LlvmError::new(join_diagnostics(
                "LLVM module linking failed",
                String::new(),
                &diagnostics,
            )));
        }
        if let Some(diagnostic) = diagnostics
            .iter()
            .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        {
            return Err(LlvmError::new(format!(
                "LLVM module linking emitted an error: {}",
                diagnostic.message
            )));
        }
        Ok(self)
    }

    pub fn add_function<'module>(
        &'module self,
        name: &str,
        function_type: &FunctionType<'ctx>,
    ) -> Result<Function<'module, 'ctx>, LlvmError> {
        if !std::ptr::eq(function_type.context, self.context) {
            return Err(LlvmError::new(
                "LLVM function type belongs to another context",
            ));
        }
        let name = c_string(name, "function name")?;
        // SAFETY: the function type was checked against this live context;
        // name is a live C string and self owns the destination module.
        let raw = unsafe {
            self.context
                .llvm
                .api()
                .LLVMAddFunction(self.raw, name.as_ptr(), function_type.raw)
        };
        if raw.is_null() {
            return Err(LlvmError::new(format!(
                "LLVMAddFunction failed for `{}`",
                name.to_string_lossy()
            )));
        }
        Ok(Function {
            module: self,
            generation: self.generation.get(),
            raw,
            function_type: function_type.clone(),
        })
    }

    /// Return an existing function declaration with the exact `function_type`
    /// if one is already present in this module, or add a new declaration.
    ///
    /// Intrinsics may enter the module either through `get_intrinsic_declaration`
    /// (from compiler-generated runtime checks or traps) or through explicit
    /// `#intrinsic` call sites; reusing the existing declaration avoids LLVM
    /// auto-renaming the second declaration to `@llvm.<name>.1`.
    pub fn get_or_add_function<'module>(
        &'module self,
        name: &str,
        function_type: &FunctionType<'ctx>,
    ) -> Result<Function<'module, 'ctx>, LlvmError> {
        if !std::ptr::eq(function_type.context, self.context) {
            return Err(LlvmError::new(
                "LLVM function type belongs to another context",
            ));
        }
        let c_name = c_string(name, "function name")?;
        let api = self.context.llvm.api();
        // SAFETY: self owns the live module and c_name is a live NUL-terminated string.
        let existing = unsafe { api.LLVMGetNamedFunction(self.raw, c_name.as_ptr()) };
        if !existing.is_null() {
            // SAFETY: existing is a live LLVM function value belonging to this module.
            let existing_type = unsafe { api.LLVMGlobalGetValueType(existing) };
            if existing_type != function_type.raw {
                return Err(LlvmError::new(format!(
                    "LLVM function `{name}` already declared with a different signature"
                )));
            }
            return Ok(Function {
                module: self,
                generation: self.generation.get(),
                raw: existing,
                function_type: function_type.clone(),
            });
        }
        self.add_function(name, function_type)
    }

    pub fn add_private_constant_string<'module>(
        &'module self,
        name: &str,
        value: &str,
    ) -> Result<Value<'module, 'ctx>, LlvmError> {
        let name = c_string(name, "global name")?;
        let bytes = value.as_bytes();
        let api = self.context.llvm.api();
        // SAFETY: the context is live and bytes contains the specified number
        // of initialized bytes, which LLVM copies during this call.
        let initializer = unsafe {
            api.LLVMConstStringInContext2(
                self.context.raw,
                bytes.as_ptr().cast::<c_char>(),
                bytes.len(),
                0,
            )
        };
        if initializer.is_null() {
            return Err(LlvmError::new("LLVMConstStringInContext2 returned null"));
        }
        // SAFETY: initializer is a live constant from this context.
        let global_type = unsafe { api.LLVMTypeOf(initializer) };
        // SAFETY: the type belongs to this context, self is a live module and
        // name is a live C string.
        let global = unsafe { api.LLVMAddGlobal(self.raw, global_type, name.as_ptr()) };
        if global.is_null() {
            return Err(LlvmError::new(format!(
                "LLVMAddGlobal failed for `{}`",
                name.to_string_lossy()
            )));
        }
        // SAFETY: global and initializer belong to this context; global is a
        // newly created global value with the initializer's type.
        unsafe {
            api.LLVMSetInitializer(global, initializer);
            api.LLVMSetGlobalConstant(global, 1);
            api.LLVMSetLinkage(global, bindings::LLVMLinkage::LLVMPrivateLinkage);
        }
        // SAFETY: global is a live value in this module.
        let raw_type = unsafe { api.LLVMTypeOf(global) };
        if raw_type.is_null() {
            return Err(LlvmError::new("LLVMTypeOf returned null for a global"));
        }
        Ok(Value {
            module: self,
            generation: self.generation.get(),
            raw: global,
            ty: Type {
                context: self.context,
                raw: raw_type,
                kind: TypeKind::Pointer,
            },
        })
    }

    pub fn builder(&self) -> Result<Builder<'_, 'ctx>, LlvmError> {
        // SAFETY: self retains the live context and library.
        let raw = unsafe {
            self.context
                .llvm
                .api()
                .LLVMCreateBuilderInContext(self.context.raw)
        };
        if raw.is_null() {
            return Err(LlvmError::new("LLVMCreateBuilderInContext returned null"));
        }
        Ok(Builder {
            module: self,
            generation: self.generation.get(),
            raw,
            return_type: None,
            block: null_mut(),
        })
    }

    /// Use the low `width` bits; when widening beyond 64 bits, `sign_extend`
    /// selects signed rather than unsigned extension of the input word.
    pub fn constant_int<'module>(
        &'module self,
        ty: Type<'ctx>,
        value: u64,
        sign_extend: bool,
    ) -> Result<Value<'module, 'ctx>, LlvmError> {
        if !std::ptr::eq(ty.context, self.context) {
            return Err(LlvmError::new(
                "LLVM integer constant type belongs to another context",
            ));
        }
        let Some(width) = ty.integer_width() else {
            return Err(LlvmError::new(
                "LLVM integer constant requires an integer type",
            ));
        };
        // LLVMConstInt requires the input to fit. Noncanonical high bits may
        // survive in an APInt even though printing the module hides them.
        let value = value & (u64::MAX >> 64u32.saturating_sub(width));
        let sign_extend = sign_extend && width > 64;
        // SAFETY: ty was checked to be an integer type in this live context.
        let raw = unsafe {
            self.context
                .llvm
                .api()
                .LLVMConstInt(ty.raw, value, i32::from(sign_extend))
        };
        if raw.is_null() {
            return Err(LlvmError::new("LLVMConstInt returned null"));
        }
        Ok(Value {
            module: self,
            generation: self.generation.get(),
            raw,
            ty,
        })
    }

    pub(crate) fn raw(&self) -> bindings::LLVMModuleRef {
        self.raw
    }

    pub(crate) fn invalidate_handles(&self) -> Result<(), LlvmError> {
        self.check_debug_finalized()?;
        let next = self
            .generation
            .get()
            .checked_add(1)
            .ok_or_else(|| LlvmError::new("LLVM module handle generation exhausted"))?;
        self.generation.set(next);
        Ok(())
    }

    pub(crate) fn check_debug_finalized(&self) -> Result<(), LlvmError> {
        if self.debug_builders.get() != 0 {
            return Err(LlvmError::new(
                "finalize the LLVM debug builder before consuming the module",
            ));
        }
        if self.debug_builder_failed.get() {
            return Err(LlvmError::new(
                "LLVM debug builder has abandoned composite placeholders",
            ));
        }
        Ok(())
    }

    fn check_handle(&self, module: &Module<'_>, generation: u64) -> Result<(), LlvmError> {
        if !std::ptr::eq(self, module) {
            return Err(LlvmError::new("LLVM handle belongs to another module"));
        }
        if self.generation.get() != generation {
            return Err(LlvmError::new(
                "LLVM handle was invalidated by an optimization pipeline",
            ));
        }
        Ok(())
    }

    pub(crate) fn context(&self) -> &Context {
        self.context
    }
}

impl Drop for Module<'_> {
    fn drop(&mut self) {
        // SAFETY: self uniquely owns the module and its context remains live.
        unsafe { self.context.llvm.api().LLVMDisposeModule(self.raw) };
    }
}

pub struct Type<'ctx> {
    context: &'ctx Context,
    raw: bindings::LLVMTypeRef,
    kind: TypeKind,
}

impl Copy for Type<'_> {}

impl Clone for Type<'_> {
    fn clone(&self) -> Self {
        *self
    }
}

impl PartialEq for Type<'_> {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.context, other.context) && self.raw == other.raw
    }
}

impl Eq for Type<'_> {}

pub struct FunctionType<'ctx> {
    context: &'ctx Context,
    raw: bindings::LLVMTypeRef,
    result: Type<'ctx>,
    parameters: Vec<Type<'ctx>>,
    variadic: bool,
}

impl Clone for FunctionType<'_> {
    fn clone(&self) -> Self {
        Self {
            context: self.context,
            raw: self.raw,
            result: self.result,
            parameters: self.parameters.clone(),
            variadic: self.variadic,
        }
    }
}

pub struct Function<'module, 'ctx> {
    module: &'module Module<'ctx>,
    generation: u64,
    raw: bindings::LLVMValueRef,
    function_type: FunctionType<'ctx>,
}

pub struct BasicBlock<'module, 'ctx> {
    module: &'module Module<'ctx>,
    generation: u64,
    raw: bindings::LLVMBasicBlockRef,
    return_type: Type<'ctx>,
}

#[derive(Clone)]
pub struct Value<'module, 'ctx> {
    module: &'module Module<'ctx>,
    generation: u64,
    raw: bindings::LLVMValueRef,
    ty: Type<'ctx>,
}

pub struct Builder<'module, 'ctx> {
    module: &'module Module<'ctx>,
    generation: u64,
    raw: bindings::LLVMBuilderRef,
    return_type: Option<Type<'ctx>>,
    block: bindings::LLVMBasicBlockRef,
}

impl<'module, 'ctx> BasicBlock<'module, 'ctx> {
    /// Insert a block directly after this one, without changing any control-flow edges.
    pub fn insert_after(&self, name: &str) -> Result<Self, LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let name = c_string(name, "basic block name")?;
        let context = self.module.context;
        let api = context.llvm.api();
        // SAFETY: this live attached block and its successor (if present)
        // belong to the same function and context. The name outlives the call.
        let raw = unsafe {
            let next = api.LLVMGetNextBasicBlock(self.raw);
            if next.is_null() {
                api.LLVMAppendBasicBlockInContext(
                    context.raw,
                    api.LLVMGetBasicBlockParent(self.raw),
                    name.as_ptr(),
                )
            } else {
                api.LLVMInsertBasicBlockInContext(context.raw, next, name.as_ptr())
            }
        };
        if raw.is_null() {
            return Err(LlvmError::new("LLVM basic block insertion returned null"));
        }
        Ok(Self { raw, ..*self })
    }
}

impl<'ctx> Module<'ctx> {
    pub fn append_basic_block<'module>(
        &'module self,
        function: &Function<'module, 'ctx>,
        name: &str,
    ) -> Result<BasicBlock<'module, 'ctx>, LlvmError> {
        self.check_handle(function.module, function.generation)?;
        let name = c_string(name, "basic block name")?;
        // SAFETY: the function belongs to this live module and context; name
        // is a live C string for the duration of the call.
        let raw = unsafe {
            self.context.llvm.api().LLVMAppendBasicBlockInContext(
                self.context.raw,
                function.raw,
                name.as_ptr(),
            )
        };
        if raw.is_null() {
            return Err(LlvmError::new(
                "LLVMAppendBasicBlockInContext returned null",
            ));
        }
        Ok(BasicBlock {
            module: self,
            generation: self.generation.get(),
            raw,
            return_type: function.function_type.result,
        })
    }
}

impl<'module, 'ctx> Builder<'module, 'ctx> {
    pub fn position_at_end(&mut self, block: &BasicBlock<'module, 'ctx>) -> Result<(), LlvmError> {
        self.module.check_handle(block.module, block.generation)?;
        self.generation = self.module.generation.get();
        // SAFETY: the block was checked to belong to the builder's module;
        // both builder and block remain live.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMPositionBuilderAtEnd(self.raw, block.raw);
        }
        self.return_type = Some(block.return_type);
        self.block = block.raw;
        Ok(())
    }

    pub fn insertion_block(&self) -> Result<BasicBlock<'module, 'ctx>, LlvmError> {
        self.ensure_position()?;
        Ok(BasicBlock {
            module: self.module,
            generation: self.generation,
            raw: self.block,
            return_type: self
                .return_type
                .expect("positioned builder has a return type"),
        })
    }

    pub fn call(
        &mut self,
        function: &Function<'module, 'ctx>,
        arguments: &[&Value<'module, 'ctx>],
        name: &str,
    ) -> Result<Value<'module, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.module
            .check_handle(function.module, function.generation)?;
        for value in arguments {
            self.check_operand(value)?;
        }
        if arguments.len() < function.function_type.parameters.len()
            || (!function.function_type.variadic
                && arguments.len() != function.function_type.parameters.len())
        {
            return Err(LlvmError::new(format!(
                "LLVM function call expects {} argument(s), received {}",
                function.function_type.parameters.len(),
                arguments.len()
            )));
        }
        for (index, (argument, expected)) in arguments
            .iter()
            .zip(&function.function_type.parameters)
            .enumerate()
        {
            if argument.ty != *expected {
                return Err(LlvmError::new(format!(
                    "LLVM call argument {} has a different type from its parameter",
                    index + 1
                )));
            }
        }
        if function.function_type.result.kind == TypeKind::Void && !name.is_empty() {
            return Err(LlvmError::new("a void call cannot have a result name"));
        }
        let name = c_string(name, "call result name")?;
        let mut arguments = collect_raw(arguments.iter().map(|argument| argument.raw));
        let raw = with_operands(&mut arguments, |arguments, len| {
            // SAFETY: the builder is positioned; the callee and arguments belong
            // to this module, their types and count were checked, and the argument
            // array and C-string name remain live for this call.
            unsafe {
                self.module.context.llvm.api().LLVMBuildCall2(
                    self.raw,
                    function.function_type.raw,
                    function.raw,
                    arguments,
                    len,
                    name.as_ptr(),
                )
            }
        })?;
        if raw.is_null() {
            return Err(LlvmError::new("LLVMBuildCall2 returned null"));
        }
        Ok(Value {
            module: self.module,
            generation: self.generation,
            raw,
            ty: function.function_type.result,
        })
    }

    pub fn ret(&mut self, value: &Value<'module, 'ctx>) -> Result<(), LlvmError> {
        self.ensure_position()?;
        self.check_operand(value)?;
        if !self
            .return_type
            .is_some_and(|expected| expected == value.ty)
        {
            return Err(LlvmError::new(
                "LLVM return value does not match the current function return type",
            ));
        }
        // SAFETY: the builder is positioned and the value belongs to this
        // module with the current function's checked return type.
        let returned = unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildRet(self.raw, value.raw)
        };
        if returned.is_null() {
            return Err(LlvmError::new("LLVMBuildRet returned null"));
        }
        Ok(())
    }
}

impl Drop for Builder<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: self uniquely owns this builder and retains its context.
        unsafe { self.module.context.llvm.api().LLVMDisposeBuilder(self.raw) };
    }
}

fn c_string(value: &str, description: &str) -> Result<CString, LlvmError> {
    CString::new(value)
        .map_err(|_| LlvmError::new(format!("{description} contains an interior NUL")))
}

/// # Safety
/// A non-null `message` must be an owned LLVM message from `api`.
pub(crate) unsafe fn take_message(api: &bindings::Api, message: *mut c_char) -> String {
    if message.is_null() {
        return String::new();
    }
    // SAFETY: the caller transfers a valid NUL-terminated LLVM message.
    let text = unsafe { CStr::from_ptr(message) }
        .to_string_lossy()
        .into_owned();
    // SAFETY: the caller transferred ownership and the message is still live.
    unsafe { api.LLVMDisposeMessage(message) };
    text
}

fn join_diagnostics(title: &str, primary: String, diagnostics: &[Diagnostic]) -> String {
    let mut messages = Vec::with_capacity(diagnostics.len() + 1);
    if !primary.is_empty() {
        messages.push(primary);
    }
    messages.extend(
        diagnostics
            .iter()
            .map(|diagnostic| format!("{:?}: {}", diagnostic.severity, diagnostic.message)),
    );
    if messages.is_empty() {
        title.to_owned()
    } else {
        format!("{title}: {}", messages.join("\n"))
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;
    use crate::{CodeGenLevel, Llvm, TargetMachine};

    // Target registration and object emission must not depend on the host backend.
    #[test]
    fn emits_objects_for_the_admitted_cross_targets() {
        use jai_semantic_model::{FrozenTarget, Target};

        let llvm = crate::CodegenProcess::claim(crate::CodegenMode::Normal, &[]).unwrap();
        let context = llvm.context().unwrap();
        let emit = |target, triple| {
            let module = context
                .parse_ir("define void @entry() { ret void }\n", "cross-target.ll")
                .unwrap();
            let machine = TargetMachine::new(
                &llvm,
                &FrozenTarget::of(target),
                "",
                "",
                CodeGenLevel::None,
                crate::RelocationModel::Default,
            )
            .unwrap();
            module.set_target(&machine).unwrap();
            assert_eq!(module.target_triple().as_deref(), Some(triple));
            machine.emit_object(&module).unwrap()
        };
        let wasm = emit(Target::Wasm64, "wasm64-unknown-unknown");
        assert!(wasm.starts_with(b"\0asm"));
        let aarch64 = emit(Target::LinuxArm64, "aarch64-unknown-linux-gnu");
        assert!(aarch64.starts_with(b"\x7fELF\x02\x01"));
        assert_eq!(&aarch64[18..20], &183u16.to_le_bytes()); // ELF e_machine: EM_AARCH64.
    }

    #[test]
    fn llvm_contexts_release_during_unwind_and_allow_a_retry() {
        struct RecordDrop<'a>(&'a std::cell::Cell<bool>);
        impl Drop for RecordDrop<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }

        let llvm = Llvm::load().unwrap();
        let dropped = std::cell::Cell::new(false);
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _record = RecordDrop(&dropped);
            let context = Context::new(llvm.clone()).unwrap();
            let module = context
                .parse_ir("define void @attempt() { ret void }\n", "attempt.ll")
                .unwrap();
            module.verify().unwrap();
            std::panic::panic_any("abandon LLVM attempt");
        }));
        assert_eq!(
            failure.unwrap_err().downcast_ref::<&str>(),
            Some(&"abandon LLVM attempt")
        );
        assert!(dropped.get());
        let context = Context::new(llvm).unwrap();
        context
            .parse_ir("define void @retry() { ret void }\n", "retry.ll")
            .unwrap()
            .verify()
            .unwrap();
    }

    #[test]
    fn builds_verifies_emits_links_and_runs_a_puts_module() {
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return;
        }
        jai_test_support::require_host_tool("cc");
        let llvm = Llvm::load().unwrap();
        if let crate::LlvmSource::SharedLibrary(path) = llvm.source()
            && let Some(override_path) = std::env::var_os("JAI_LIBLLVM")
        {
            assert_eq!(path, std::path::Path::new(&override_path));
        }
        let llvm = crate::CodegenProcess::claim(crate::CodegenMode::Normal, &[]).unwrap();
        let context = llvm.context().unwrap();
        let module = context.module("puts_probe").unwrap();
        let i32_type = context.int_type(32).unwrap();
        let pointer = context.pointer_type(0).unwrap();
        let puts_type = context.function_type(i32_type, &[pointer], false).unwrap();
        let puts = module.add_function("puts", &puts_type).unwrap();
        let main_type = context.function_type(i32_type, &[], false).unwrap();
        let main = module.add_function("main", &main_type).unwrap();
        let entry = module.append_basic_block(&main, "entry").unwrap();
        let mut builder = module.builder().unwrap();
        builder.position_at_end(&entry).unwrap();
        let message = module
            .add_private_constant_string(".message", "hello from in-process LLVM")
            .unwrap();
        builder.call(&puts, &[&message], "status").unwrap();
        assert!(builder.ret(&message).is_err());
        let zero = module.constant_int(i32_type, 0, false).unwrap();
        builder.ret(&zero).unwrap();
        module.verify().unwrap();

        let target = TargetMachine::new(
            &llvm,
            &jai_semantic_model::FrozenTarget::default(),
            "",
            "",
            CodeGenLevel::None,
            crate::RelocationModel::Default,
        )
        .unwrap();
        module.set_target(&target).unwrap();
        let object = target.emit_object(&module).unwrap();
        let root = jai_test_support::TestRoot::new("jai-llvm-puts");
        let object_path = root.join("puts.o");
        let executable = root.join("puts");
        std::fs::write(&object_path, object).unwrap();
        let link = Command::new(jai_test_support::require_host_tool("cc"))
            .arg(&object_path)
            .arg("-o")
            .arg(&executable)
            .output()
            .unwrap();
        assert!(
            link.status.success(),
            "link failed: {}",
            String::from_utf8_lossy(&link.stderr)
        );
        let output = Command::new(&executable).output().unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"hello from in-process LLVM\n");
    }

    #[test]
    fn parses_and_verifies_text_ir_in_process() {
        let llvm = Llvm::load().unwrap();
        let context = Context::new(llvm).unwrap();
        let module = context
            .parse_ir(
                "target triple = \"x86_64-unknown-linux-gnu\"\ndefine i32 @answer() { ret i32 42 }\n",
                "answer.ll",
            )
            .unwrap();
        assert_eq!(
            module.target_triple().as_deref(),
            Some("x86_64-unknown-linux-gnu")
        );
        module.verify().unwrap();
    }

    #[test]
    fn module_link_consumes_the_destination_on_failure() {
        let llvm = Llvm::load().unwrap();
        let context = Context::new(llvm).unwrap();
        let destination = context
            .parse_ir(
                "define i32 @duplicate() { ret i32 1 }\n",
                "destination-duplicate.ll",
            )
            .unwrap();
        let source = context
            .parse_ir(
                "define i32 @duplicate() { ret i32 2 }\n",
                "source-duplicate.ll",
            )
            .unwrap();

        let error = match destination.link(source) {
            Ok(_) => panic!("LLVM accepted duplicate strong definitions"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("link"),
            "unexpected module link error: {error}"
        );
    }

    #[test]
    fn diagnostic_callback_panic_is_reported_after_llvm_returns() {
        let llvm = Llvm::load().unwrap();
        let context = Context::new(llvm).unwrap();
        let destination = context
            .parse_ir("define i32 @duplicate() { ret i32 1 }\n", "first.ll")
            .unwrap();
        let source = context
            .parse_ir("define i32 @duplicate() { ret i32 2 }\n", "second.ll")
            .unwrap();
        let source = ManuallyDrop::new(source);
        let held = context.collector().messages.borrow_mut();
        // SAFETY: both modules belong to this context and LLVM consumes source.
        let failed = unsafe {
            context
                .llvm
                .api()
                .LLVMLinkModules2(destination.raw, source.raw)
        };
        drop(held);

        assert_ne!(failed, 0, "duplicate definitions must fail to link");
        let diagnostics = context.take_diagnostics();
        assert!(
            diagnostics.iter().any(|diagnostic| {
                diagnostic.severity == DiagnosticSeverity::Error
                    && diagnostic.message.contains("diagnostic callback panicked")
            }),
            "callback failure was not retained: {diagnostics:?}"
        );
    }

    #[test]
    fn module_link_rejects_different_contexts() {
        let llvm = Llvm::load().unwrap();
        let destination_context = Context::new(llvm.clone()).unwrap();
        let source_context = Context::new(llvm).unwrap();
        let destination = destination_context
            .parse_ir(
                "define void @destination() { ret void }\n",
                "destination.ll",
            )
            .unwrap();
        let source = source_context
            .parse_ir("define void @source() { ret void }\n", "source.ll")
            .unwrap();

        let error = match destination.link(source) {
            Ok(_) => panic!("LLVM linked modules from different contexts"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("another context"));
    }
}

#[cfg(test)]
mod construction_tests;
