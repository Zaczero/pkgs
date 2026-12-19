//! Native construction of the built-in hosted startup and Context providers.
use jai_llvm::{
    AtomicOrdering, BinaryOperation as Op, Builder, Context, Function, Global, IntPredicate as Cmp,
    IntegerFlags, Linkage, Module, ThreadLocalMode as Tls, Type, Value,
};
use jai_semantic_model::{FrozenTarget, ObjectFormat, Target, TargetOs};

use super::*;
use crate::{LlvmCodegenOptions, LlvmOutputFormat, LlvmToolchain};

impl NativeHostedStartup {
    pub(crate) fn build<'ctx>(
        &self,
        context: &'ctx Context,
        target: &FrozenTarget,
    ) -> Result<Module<'ctx>, CodegenError> {
        let Some(tls) = self.context_publication().tls_mode(target) else {
            return Err(bad_target("native", target));
        };
        if self.hosted_executable && target.freestanding() {
            return Err(bad_target("hosted", target));
        }
        let module = context.module("native startup")?;
        let native = Runtime::new(context, &module, target.physical().object_format())?;
        let stack = match self.context_stack {
            ContextStack::Hosted if target.freestanding() => ContextStack::Unhosted,
            mode => mode,
        };
        native.context_stack(Some(tls), true, stack)?;
        if self.hosted_executable {
            match target.physical().os() {
                TargetOs::Linux => native.init_sigpipe(".init_array")?,
                TargetOs::Macos => native.init_sigpipe("__DATA,__mod_init_func,mod_init_funcs")?,
                TargetOs::Windows | TargetOs::Wasm => {},
            }
        }
        Ok(module)
    }

    pub fn compile_object(
        &self,
        toolchain: &LlvmToolchain,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
    ) -> Result<Vec<u8>, CodegenError> {
        let llvm = toolchain.prepare_process(LlvmOutputFormat::Object)?;
        let context = llvm.context()?;
        let module = self.build(&context, target)?;
        Ok(toolchain
            .compile_module(
                &llvm,
                module,
                Vec::new(),
                target,
                options,
                LlvmOutputFormat::Object,
                &[],
            )?
            .0)
    }
}

impl WasmHostedStartup {
    pub(super) fn build<'ctx>(
        &self,
        context: &'ctx Context,
        target: &FrozenTarget,
    ) -> Result<Module<'ctx>, CodegenError> {
        if target.physical() != Target::Wasm64 {
            return Err(bad_target("WebAssembly", target));
        }
        let module = context.module("wasm startup")?;
        let native = Runtime::new(context, &module, target.physical().object_format())?;
        native.context_stack(
            self.context_publication().tls_mode(target),
            false,
            ContextStack::Unhosted,
        )?;
        native.program_arguments()?;
        native.heap_lock(self.shared_memory_context)?;
        Ok(module)
    }

    pub fn compile_object(
        &self,
        toolchain: &LlvmToolchain,
        target: &FrozenTarget,
        options: &LlvmCodegenOptions,
    ) -> Result<Vec<u8>, CodegenError> {
        let llvm = toolchain.prepare_process(LlvmOutputFormat::Object)?;
        let context = llvm.context()?;
        let module = self.build(&context, target)?;
        Ok(toolchain
            .compile_module(
                &llvm,
                module,
                Vec::new(),
                target,
                options,
                LlvmOutputFormat::Object,
                &[],
            )?
            .0)
    }
}

fn bad_target(provider: &str, target: &FrozenTarget) -> CodegenError {
    CodegenError::InvalidFunction(format!(
        "{provider} startup support cannot target `{}`",
        target.codegen_triple()
    ))
}

struct Runtime<'m, 'ctx> {
    context: &'ctx Context,
    module: &'m Module<'ctx>,
    format: ObjectFormat,
    void: Type<'ctx>,
    boolean: Type<'ctx>,
    int: Type<'ctx>,
    word: Type<'ctx>,
    ptr: Type<'ctx>,
}

impl<'m, 'ctx> Runtime<'m, 'ctx> {
    fn new(
        context: &'ctx Context,
        module: &'m Module<'ctx>,
        format: ObjectFormat,
    ) -> Result<Self, CodegenError> {
        Ok(Self {
            context,
            module,
            format,
            void: context.void_type()?,
            boolean: context.int_type(1)?,
            int: context.int_type(32)?,
            word: context.int_type(64)?,
            ptr: context.pointer_type(0)?,
        })
    }

    // Every native object, including executable startup, may supply Context.
    // Select each definition independently: a cell-only object lacks the hooks.
    // Weak, not weak_odr: hosted overflow exits, direct overflow traps. COFF
    // requires COMDAT to merge definitions; Mach-O cannot represent one.
    fn context_definition(
        &self,
        name: &str,
        value: &Value<'m, 'ctx>,
    ) -> Result<Option<jai_llvm::Comdat<'m, 'ctx>>, CodegenError> {
        if self.format == ObjectFormat::Wasm || !jai_runtime_abi::is_native_context_symbol(name) {
            return Ok(None);
        }
        value.set_linkage(Linkage::Weak)?;
        if self.format == ObjectFormat::MachO {
            return Ok(None);
        }
        let group = self.module.get_or_insert_comdat(name)?;
        group.set_selection(jai_llvm::ComdatSelection::Any)?;
        Ok(Some(group))
    }

    fn global(
        &self,
        name: &str,
        ty: Type<'ctx>,
        alignment: u32,
        tls: Option<Tls>,
        private: bool,
    ) -> Result<Global<'m, 'ctx>, CodegenError> {
        let global = self.module.add_global(ty, name)?;
        global.set_initializer(&self.module.const_null(ty)?)?;
        global.as_value().set_alignment(alignment)?;
        if let Some(tls) = tls {
            global.set_thread_local_mode(tls)?;
        }
        if private {
            global.as_value().set_linkage(Linkage::Internal)?;
        } else if let Some(group) = self.context_definition(name, global.as_value())? {
            global.set_comdat(&group)?;
        }
        Ok(global)
    }

    fn function(
        &self,
        name: &str,
        result: Type<'ctx>,
        params: &[Type<'ctx>],
    ) -> Result<Function<'m, 'ctx>, CodegenError> {
        let function = self
            .module
            .add_function(name, &self.context.function_type(result, params, false)?)?;
        if let Some(group) = self.context_definition(name, &function.as_value()?)? {
            function.set_comdat(&group)?;
        }
        Ok(function)
    }

    fn entry(&self, f: &Function<'m, 'ctx>) -> Result<Builder<'m, 'ctx>, CodegenError> {
        if self.format == ObjectFormat::Coff {
            f.add_attribute(
                jai_llvm::AttributeIndex::Function,
                jai_llvm::Attribute::UWTableAsync,
            )?;
        }
        let mut b = self.module.builder()?;
        b.position_at_end(&self.module.append_basic_block(f, "entry")?)?;
        Ok(b)
    }

    fn context_stack(
        &self,
        tls: Option<Tls>,
        public_cells: bool,
        mode: ContextStack,
    ) -> Result<(), CodegenError> {
        let current = self.global(
            crate::context::CURRENT_CONTEXT_TLS_SYMBOL,
            self.ptr,
            8,
            tls,
            false,
        )?;
        let current = current.as_value();
        if mode == ContextStack::CellOnly {
            return Ok(());
        }
        let stack_ty = self
            .context
            .array_type2(self.ptr, jai_runtime_abi::CONTEXT_STACK_CAPACITY)?;
        let stack = self.global(
            jai_runtime_abi::CONTEXT_STACK_TLS_SYMBOL,
            stack_ty,
            8,
            tls,
            !public_cells,
        )?;
        let depth = self.global(
            jai_runtime_abi::CONTEXT_DEPTH_TLS_SYMBOL,
            self.word,
            8,
            tls,
            !public_cells,
        )?;
        let stack = stack.as_value();
        let depth = depth.as_value();
        let word = |n| self.module.const_int(self.word, n, false);
        let zero = word(0)?;
        let one = word(1)?;
        let push = self.function(jai_runtime_abi::RUNTIME_PUSH_CONTEXT_SYMBOL, self.void, &[
            self.ptr,
        ])?;
        let mut b = self.entry(&push)?;
        let overflow = self.module.append_basic_block(&push, "context_overflow")?;
        let next = self.module.append_basic_block(&push, "push")?;
        let level = b.build_load2(self.word, depth, c"")?;
        level.set_alignment(8)?;
        let exhausted = b.build_icmp(
            Cmp::UnsignedGreaterEqual,
            &level,
            &word(jai_runtime_abi::CONTEXT_STACK_CAPACITY)?,
            c"",
        )?;
        b.build_cond_br(&exhausted, &overflow, &next)?;
        b.position_at_end(&overflow)?;
        if mode == ContextStack::Hosted {
            let exit = self.function("exit", self.void, &[self.int])?;
            exit.add_attribute(
                jai_llvm::AttributeIndex::Function,
                jai_llvm::Attribute::NoReturn,
            )?;
            b.call(&exit, &[&self.module.const_int(self.int, 127, false)?], "")?;
        } else {
            b.call(
                &self.module.get_intrinsic_declaration("llvm.trap", &[])?,
                &[],
                "",
            )?;
        }
        b.build_unreachable()?;
        b.position_at_end(&next)?;
        let cell = b.build_inbounds_gep2(stack_ty, stack, &[&zero, &level], c"")?;
        // Lexical scopes can publish directly between hook calls.
        // Save the actual binding even when this is the first hook push.
        let previous = b.build_load2(self.ptr, current, c"")?;
        previous.set_alignment(8)?;
        b.build_store(&previous, &cell)?.set_alignment(8)?;
        let next = b.build_binary(Op::Add, &level, &one, IntegerFlags::default(), c"")?;
        b.build_store(&next, depth)?.set_alignment(8)?;
        b.build_store(&push.parameter(0)?, current)?
            .set_alignment(8)?;
        b.build_ret_void()?;

        let pop = self.function(jai_runtime_abi::RUNTIME_POP_CONTEXT_SYMBOL, self.void, &[])?;
        let mut b = self.entry(&pop)?;
        let pop_one = self.module.append_basic_block(&pop, "pop")?;
        let done = self.module.append_basic_block(&pop, "done")?;
        let level = b.build_load2(self.word, depth, c"")?;
        level.set_alignment(8)?;
        let empty = b.build_icmp(Cmp::Equal, &level, &zero, c"")?;
        b.build_cond_br(&empty, &done, &pop_one)?;
        b.position_at_end(&pop_one)?;
        let next = b.build_binary(Op::Sub, &level, &one, IntegerFlags::default(), c"")?;
        b.build_store(&next, depth)?.set_alignment(8)?;
        let cell = b.build_inbounds_gep2(stack_ty, stack, &[&zero, &next], c"")?;
        let loaded = b.build_load2(self.ptr, &cell, c"")?;
        loaded.set_alignment(8)?;
        b.build_store(&loaded, current)?.set_alignment(8)?;
        b.build_br(&done)?;
        b.position_at_end(&done)?;
        b.build_ret_void()?;

        let query = self.function(
            jai_runtime_abi::RUNTIME_CURRENT_CONTEXT_SYMBOL,
            self.ptr,
            &[],
        )?;
        self.getter(&query, self.ptr, current, 8)?;
        Ok(())
    }

    fn init_sigpipe(&self, section: &str) -> Result<(), CodegenError> {
        let signal = self.function("signal", self.ptr, &[self.int, self.ptr])?;
        let init = self.function("jai_runtime_ignore_sigpipe", self.void, &[])?;
        let init_ptr = init.as_value()?;
        init_ptr.set_linkage(Linkage::Internal)?;
        let mut b = self.entry(&init)?;
        let signum = self.module.const_int(self.int, 13, false)?;
        let ignore = self
            .module
            .const_int_to_ptr(&self.module.const_int(self.word, 1, false)?, self.ptr)?;
        b.call(&signal, &[&signum, &ignore], "")?;
        b.build_ret_void()?;
        let values = self.module.const_array2(self.ptr, &[&init_ptr])?;
        let init_array = self.module.add_global(values.ty(), "__jai_init_array")?;
        init_array.set_initializer(&values)?;
        init_array.as_value().set_section(section)?;
        init_array.as_value().set_linkage(Linkage::Internal)?;
        init_array.as_value().set_alignment(8)?;
        crate::module::retain_globals(self.module, &[init_array.as_value()])
    }

    fn getter(
        &self,
        f: &Function<'m, 'ctx>,
        ty: Type<'ctx>,
        storage: &Value<'m, 'ctx>,
        align: u32,
    ) -> Result<(), CodegenError> {
        let mut b = self.entry(f)?;
        let value = b.build_load2(ty, storage, c"")?;
        value.set_alignment(align)?;
        b.build_ret(&value)?;
        Ok(())
    }

    fn program_arguments(&self) -> Result<(), CodegenError> {
        let flag = self.global("jai_runtime_wasm_initialized", self.boolean, 1, None, true)?;
        let argc = self.global("jai_runtime_hosted_argc_storage", self.int, 4, None, false)?;
        let argv = self.global("jai_runtime_hosted_argv_storage", self.ptr, 8, None, false)?;
        self.getter(
            &self.function(jai_runtime_abi::RUNTIME_HOSTED_ARGC_SYMBOL, self.int, &[])?,
            self.int,
            argc.as_value(),
            4,
        )?;
        self.getter(
            &self.function(jai_runtime_abi::RUNTIME_HOSTED_ARGV_SYMBOL, self.ptr, &[])?,
            self.ptr,
            argv.as_value(),
            8,
        )?;
        let init = self.function("jai_runtime_wasm_init", self.void, &[self.int, self.ptr])?;
        let mut b = self.entry(&init)?;
        let initialize = self.module.append_basic_block(&init, "initialize")?;
        let done = self.module.append_basic_block(&init, "done")?;
        let published = b.build_load2(self.boolean, flag.as_value(), c"")?;
        published.set_alignment(1)?;
        b.build_cond_br(&published, &done, &initialize)?;
        b.position_at_end(&initialize)?;
        b.build_store(&init.parameter(0)?, argc.as_value())?
            .set_alignment(4)?;
        b.build_store(&init.parameter(1)?, argv.as_value())?
            .set_alignment(8)?;
        b.build_store(
            &self.module.const_int(self.boolean, 1, false)?,
            flag.as_value(),
        )?
        .set_alignment(1)?;
        b.build_br(&done)?;
        b.position_at_end(&done)?;
        b.build_ret_void()?;
        Ok(())
    }

    fn heap_lock(&self, shared: bool) -> Result<(), CodegenError> {
        let lock = self.function(jai_runtime_abi::WASM_HEAP_LOCK_SYMBOL, self.void, &[])?;
        let unlock = self.function(jai_runtime_abi::WASM_HEAP_UNLOCK_SYMBOL, self.void, &[])?;
        let mut enter = self.entry(&lock)?;
        let mut leave = self.entry(&unlock)?;
        if shared {
            let mutex = self.global("__jai_wasm_heap_mutex", self.int, 4, None, true)?;
            let zero = self.module.const_null(self.int)?;
            let one = self.module.const_int(self.int, 1, false)?;
            let acquire = self.module.append_basic_block(&lock, "acquire")?;
            let done = self.module.append_basic_block(&lock, "done")?;
            enter.build_br(&acquire)?;
            enter.position_at_end(&acquire)?;
            let attempt = enter.build_atomic_cmp_xchg(
                mutex.as_value(),
                &zero,
                &one,
                AtomicOrdering::Acquire,
                AtomicOrdering::Monotonic,
                false,
            )?;
            let won = enter.build_extract_value(&attempt, 1, c"")?;
            enter.build_cond_br(&won, &done, &acquire)?;
            enter.position_at_end(&done)?;
            let release = leave.build_store(&zero, mutex.as_value())?;
            release.set_ordering(AtomicOrdering::Release)?;
            release.set_alignment(4)?;
        }
        enter.build_ret_void()?;
        leave.build_ret_void()?;
        Ok(())
    }
}
