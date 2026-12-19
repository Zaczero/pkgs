//! Module-bound debug metadata and LLVM-native debug records.

use super::globals::llvm_enum;
use super::types::{collect_raw, with_operands};
use super::*;

llvm_enum!(
    DebugEmission,
    LLVMDWARFEmissionKind,
    Full = LLVMDWARFEmissionFull,
    LineTablesOnly = LLVMDWARFEmissionLineTablesOnly
);
llvm_enum!(
    ModuleFlagBehavior,
    LLVMModuleFlagBehavior,
    Error = LLVMModuleFlagBehaviorError,
    Warning = LLVMModuleFlagBehaviorWarning,
    Override = LLVMModuleFlagBehaviorOverride
);

/// DWARF discriminants used by DIBuilder and by textual debug metadata.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum DwarfEncoding {
    Boolean = 2,
    Float = 4,
    Signed = 5,
    Unsigned = 7,
}

impl DwarfEncoding {
    pub fn spelling(self) -> &'static str {
        match self {
            Self::Boolean => "DW_ATE_boolean",
            Self::Float => "DW_ATE_float",
            Self::Signed => "DW_ATE_signed",
            Self::Unsigned => "DW_ATE_unsigned",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum DwarfCompositeTag {
    Structure = 0x13,
    Union = 0x17,
}

/// One context-interned node issued by LLVM, logically owned by this module.
pub struct Metadata<'m, 'ctx, Kind> {
    module: &'m Module<'ctx>,
    generation: u64,
    // LLVM may re-unique and delete unresolved users when a placeholder is replaced.
    provisional_epoch: Option<u64>,
    raw: bindings::LLVMMetadataRef,
    kind: PhantomData<fn() -> Kind>,
}

impl<Kind> Copy for Metadata<'_, '_, Kind> {}
impl<Kind> Clone for Metadata<'_, '_, Kind> {
    fn clone(&self) -> Self {
        *self
    }
}

macro_rules! metadata_kinds {
    ($($name:ident: $tag:ident),* $(,)?) => {$ (
        #[doc(hidden)] pub enum $tag {}
        pub type $name<'m, 'ctx> = Metadata<'m, 'ctx, $tag>;
    )*};
}
metadata_kinds!(DebugFile: FileKind, DebugScope: ScopeKind, DebugType: TypeNodeKind,
    DebugVariable: VariableKind, DebugLocation: LocationKind, DebugExpression: ExpressionKind,
    CompileUnit: UnitKind, Subprogram: SubprogramKind, GlobalDebugExpression: GlobalExpressionKind,
    DebugEnumerator: EnumeratorKind, DebugSubroutineType: SubroutineKind, DebugLocalScope: LocalScopeKind);

impl<'m, 'ctx, Kind> Metadata<'m, 'ctx, Kind> {
    fn as_kind<Other>(self) -> Metadata<'m, 'ctx, Other> {
        Metadata {
            module: self.module,
            generation: self.generation,
            provisional_epoch: self.provisional_epoch,
            raw: self.raw,
            kind: PhantomData,
        }
    }
}

impl<Kind> Metadata<'_, '_, Kind> {
    fn checked_raw(self, module: &Module<'_>) -> Result<bindings::LLVMMetadataRef, LlvmError> {
        module.check_handle(self.module, self.generation)?;
        if self
            .provisional_epoch
            .is_some_and(|epoch| epoch != module.debug_metadata_epoch.get())
        {
            return Err(LlvmError::new(
                "LLVM debug handle was invalidated by placeholder replacement",
            ));
        }
        Ok(self.raw)
    }
}

/// One temporary composite type owned by an open DIBuilder.
/// Replace it before finalization. Dropping or forgetting the handle does not
/// finalize it: the builder cleans abandoned nodes and refuses module consumption.
#[must_use = "replace the temporary debug type before finalizing its builder"]
pub struct ReplaceableDebugType<'di, 'm, 'ctx> {
    builder: &'di DiBuilder<'m, 'ctx>,
    raw: bindings::LLVMMetadataRef,
}

impl<'ctx> ReplaceableDebugType<'_, '_, 'ctx> {
    /// A borrowed placeholder for building pointer-to-self or member metadata.
    pub fn ty(&self) -> DebugType<'_, 'ctx> {
        self.builder
            .wrap(self.raw)
            .expect("non-null temporary debug type")
    }

    pub fn scope(&self) -> DebugScope<'_, 'ctx> {
        self.ty().as_kind()
    }

    /// Replace the temporary with a permanent debug node and consume the token.
    /// Attach finished but potentially unresolved nodes before replacing: LLVM
    /// updates native references, but borrowed Rust handles issued while any
    /// placeholder was pending are invalidated to guard against re-uniquing.
    pub fn replace_with(self, replacement: DebugType<'_, 'ctx>) -> Result<(), LlvmError> {
        let builder = self.builder;
        let replacement = builder.check(replacement)?;
        let mut pending = builder.pending.borrow_mut();
        if pending.contains(&replacement) {
            return Err(LlvmError::new(
                "LLVM debug type replacement must not itself be temporary",
            ));
        }
        let index = pending
            .iter()
            .position(|&raw| raw == self.raw)
            .expect("live placeholder token");
        builder.invalidate_provisional_handles();
        // SAFETY: the unique token names a pending temporary. The replacement
        // is live in this builder's module and cannot be another temporary.
        unsafe {
            builder
                .module
                .context
                .llvm
                .api()
                .LLVMMetadataReplaceAllUsesWith(self.raw, replacement)
        };
        pending.swap_remove(index);
        Ok(())
    }
}

/// Temporary LLVM-owned roots for debug types which may be re-uniqued while
/// resolving a graph of mutually recursive types. This module is never emitted.
pub struct DebugTypeTracker<'di, 'm, 'ctx> {
    builder: &'di DiBuilder<'m, 'ctx>,
    scratch: Module<'ctx>,
    next: Cell<usize>,
}

/// One type root tracked by LLVM across metadata replacement. Reborrow its
/// handle after each replacement; previously borrowed handles can be stale.
pub struct TrackedDebugType<'t, 'di, 'm, 'ctx> {
    tracker: &'t DebugTypeTracker<'di, 'm, 'ctx>,
    key: String,
}

impl<'di, 'm, 'ctx> DebugTypeTracker<'di, 'm, 'ctx> {
    pub fn track(
        &self,
        ty: DebugType<'_, 'ctx>,
    ) -> Result<TrackedDebugType<'_, 'di, 'm, 'ctx>, LlvmError> {
        let raw = self.builder.check(ty)?;
        let index = self.next.get();
        self.next.set(
            index
                .checked_add(1)
                .ok_or_else(|| LlvmError::new("debug type tracker is full"))?,
        );
        let key = index.to_string();
        // SAFETY: both modules share a live LLVM context. The flag's MDNode
        // tracks this valid type operand through any metadata re-uniquing.
        unsafe {
            self.scratch.context.llvm.api().LLVMAddModuleFlag(
                self.scratch.raw,
                ModuleFlagBehavior::Warning as u32,
                text(&key),
                key.len(),
                raw,
            );
        }
        Ok(TrackedDebugType { tracker: self, key })
    }
}

impl<'m, 'ctx> TrackedDebugType<'_, '_, 'm, 'ctx> {
    pub fn resolve(&self) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let scratch = &self.tracker.scratch;
        // SAFETY: the unique flag key was installed by track and is never
        // modified outside LLVM's own tracked replacement of its type operand.
        let raw = unsafe {
            scratch.context.llvm.api().LLVMGetModuleFlag(
                scratch.raw,
                text(&self.key),
                self.key.len(),
            )
        };
        self.tracker.builder.wrap(raw)
    }
}

impl<'m, 'ctx> DebugFile<'m, 'ctx> {
    pub fn scope(self) -> DebugScope<'m, 'ctx> {
        self.as_kind()
    }
}
impl<'m, 'ctx> CompileUnit<'m, 'ctx> {
    pub fn scope(self) -> DebugScope<'m, 'ctx> {
        self.as_kind()
    }
}
impl<'m, 'ctx> Subprogram<'m, 'ctx> {
    pub fn scope(self) -> DebugScope<'m, 'ctx> {
        self.as_kind()
    }
    pub fn local_scope(self) -> DebugLocalScope<'m, 'ctx> {
        self.as_kind()
    }
}
impl<'m, 'ctx> DebugLocalScope<'m, 'ctx> {
    pub fn scope(self) -> DebugScope<'m, 'ctx> {
        self.as_kind()
    }
}
impl<'m, 'ctx> DebugSubroutineType<'m, 'ctx> {
    pub fn ty(self) -> DebugType<'m, 'ctx> {
        self.as_kind()
    }
}

pub struct DebugRecord<'m, 'ctx> {
    _module: &'m Module<'ctx>,
    _raw: bindings::LLVMDbgRecordRef,
}

/// Bits and bit offsets are target layout facts, not host byte counts.
pub struct DebugStruct<'a, 'm, 'ctx> {
    pub name: &'a str,
    pub scope: DebugScope<'m, 'ctx>,
    pub file: DebugFile<'m, 'ctx>,
    pub line: u32,
    pub size_bits: u64,
    pub align_bits: u32,
    pub flags: u32,
    pub unique_id: &'a str,
}

pub struct DebugMember<'a, 'm, 'ctx> {
    pub record: DebugStruct<'a, 'm, 'ctx>,
    pub offset_bits: u64,
    pub ty: DebugType<'m, 'ctx>,
}

pub struct DebugSubprogram<'a, 'm, 'ctx> {
    pub name: &'a str,
    pub linkage_name: &'a str,
    pub scope: DebugScope<'m, 'ctx>,
    pub file: DebugFile<'m, 'ctx>,
    pub line: u32,
    pub scope_line: u32,
    pub ty: DebugSubroutineType<'m, 'ctx>,
    pub local: bool,
    pub definition: bool,
    pub optimized: bool,
    pub flags: u32,
}

impl DebugSubprogram<'_, '_, '_> {
    pub const FLAG_ARTIFICIAL: u32 = bindings::LLVMDIFlags::LLVMDIFlagArtificial;
}

pub struct DebugGlobal<'a, 'm, 'ctx> {
    pub name: &'a str,
    pub linkage_name: &'a str,
    pub scope: DebugScope<'m, 'ctx>,
    pub file: DebugFile<'m, 'ctx>,
    pub line: u32,
    pub ty: DebugType<'m, 'ctx>,
    pub local: bool,
    pub expression: DebugExpression<'m, 'ctx>,
    pub align_bits: u32,
}

/// An open LLVM debug builder. Finalize after emitting its records and before
/// verification, optimization or object emission. Drop also finalizes abandoned
/// builders; forgetting one leaves the module closed to those consumers.
#[must_use = "finalize debug metadata before consuming the module"]
pub struct DiBuilder<'m, 'ctx> {
    module: &'m Module<'ctx>,
    raw: bindings::LLVMDIBuilderRef,
    pending: RefCell<Vec<bindings::LLVMMetadataRef>>,
}

impl<'ctx> Module<'ctx> {
    /// For a single-file assembly listing, replace locations outside `file`
    /// with the nearest real call site in it. Preserve absent locations and
    /// line-zero leaves in `file`; they do not identify authored instructions.
    /// This discards inline frames, so use only on a final inspection module.
    pub fn project_inlined_debug_locations(
        &self,
        file: DebugFile<'_, 'ctx>,
    ) -> Result<(), LlvmError> {
        self.check_debug_finalized()?;
        let file = file.checked_raw(self)?;
        let api = self.context.llvm.api();
        // SAFETY: all non-null functions, blocks and instructions come from
        // this live module. Only the instruction's debug attachment changes,
        // never the lists being traversed. Each replacement is an existing
        // suffix of its DILocation chain, retaining the same outer subprogram.
        unsafe {
            let in_file = |loc| {
                let scope = api.LLVMDILocationGetScope(loc);
                !scope.is_null() && api.LLVMDIScopeGetFile(scope) == file
            };
            let mut function = api.LLVMGetFirstFunction(self.raw);
            while !function.is_null() {
                let mut block = api.LLVMGetFirstBasicBlock(function);
                while !block.is_null() {
                    let mut inst = api.LLVMGetFirstInstruction(block);
                    while !inst.is_null() {
                        let leaf = api.LLVMInstructionGetDebugLoc(inst);
                        if !leaf.is_null() && !in_file(leaf) {
                            let mut caller = api.LLVMDILocationGetInlinedAt(leaf);
                            while !caller.is_null() {
                                if in_file(caller) && api.LLVMDILocationGetLine(caller) != 0 {
                                    api.LLVMInstructionSetDebugLoc(inst, caller);
                                    break;
                                }
                                caller = api.LLVMDILocationGetInlinedAt(caller);
                            }
                        }
                        inst = api.LLVMGetNextInstruction(inst);
                    }
                    block = api.LLVMGetNextBasicBlock(block);
                }
                function = api.LLVMGetNextFunction(function);
            }
        }
        Ok(())
    }

    pub fn di_builder(&self) -> Result<DiBuilder<'_, 'ctx>, LlvmError> {
        self.check_debug_finalized()?;
        // SAFETY: the module is live and no other debug builder is open.
        unsafe {
            self.context
                .llvm
                .api()
                .LLVMSetIsNewDbgInfoFormat(self.raw, 1)
        };
        self.open_debug_builder()
    }

    fn open_debug_builder(&self) -> Result<DiBuilder<'_, 'ctx>, LlvmError> {
        let count = self
            .debug_builders
            .get()
            .checked_add(1)
            .ok_or_else(|| LlvmError::new("too many LLVM debug builders"))?;
        // SAFETY: the module stays live and cannot be consumed until every
        // independent compile unit has finalized its own DIBuilder.
        let raw = unsafe { self.context.llvm.api().LLVMCreateDIBuilder(self.raw) };
        nonnull(raw)?;
        self.debug_builders.set(count);
        Ok(DiBuilder {
            module: self,
            raw,
            pending: RefCell::new(Vec::new()),
        })
    }

    pub fn debug_metadata_version(&self) -> u32 {
        // SAFETY: this takes no inputs; the API table retains its provider.
        unsafe { self.context.llvm.api().LLVMDebugMetadataVersion() }
    }

    /// Add a constant integer module flag. List-valued flag behaviors are
    /// deliberately not accepted by this integer API.
    pub fn add_module_flag(
        &self,
        behavior: ModuleFlagBehavior,
        key: &str,
        value: u32,
    ) -> Result<(), LlvmError> {
        let value = self.const_int(self.context.int_type(32)?, u64::from(value), false)?;
        let api = self.context.llvm.api();
        // SAFETY: the value is a live integer constant from this module's context.
        unsafe {
            api.LLVMAddModuleFlag(
                self.raw,
                behavior as u32,
                text(key),
                key.len(),
                api.LLVMValueAsMetadata(value.raw),
            )
        };
        Ok(())
    }
}

fn text(value: &str) -> *const c_char {
    value.as_ptr().cast()
}
fn nonnull<T>(raw: *mut T) -> Result<(), LlvmError> {
    if raw.is_null() {
        Err(LlvmError::new("LLVM returned a null debug handle"))
    } else {
        Ok(())
    }
}

impl<'m, 'ctx> DiBuilder<'m, 'ctx> {
    /// LLVM associates one compile unit with each builder. Units in one
    /// module can share resolved types, but a temporary can invalidate all
    /// its users, so its owner must have exclusive access until replacement.
    pub fn additional_unit_builder(&self) -> Result<Self, LlvmError> {
        if !self.pending.borrow().is_empty() {
            return Err(LlvmError::new(
                "resolve LLVM debug types before adding a compile unit",
            ));
        }
        self.module.open_debug_builder()
    }

    pub fn finalize(mut self) {
        self.finish();
    }

    pub fn track_types(&self) -> Result<DebugTypeTracker<'_, 'm, 'ctx>, LlvmError> {
        Ok(DebugTypeTracker {
            builder: self,
            scratch: self.module.context.module("debug type roots")?,
            next: Cell::new(0),
        })
    }

    fn invalidate_provisional_handles(&self) {
        let epoch = &self.module.debug_metadata_epoch;
        epoch.set(
            epoch
                .get()
                .checked_add(1)
                .expect("LLVM debug metadata epoch exhausted"),
        );
    }

    fn finish(&mut self) {
        if self.raw.is_null() {
            return;
        }
        let api = self.module.context.llvm.api();
        if !self.pending.get_mut().is_empty() {
            self.module.debug_builder_failed.set(true);
            self.invalidate_provisional_handles();
            for temporary in self.pending.get_mut().drain(..) {
                // SAFETY: these are still distinct owned temporary MDNodes.
                // Null clears their tracked uses and LLVM deletes the temporary.
                unsafe { api.LLVMMetadataReplaceAllUsesWith(temporary, null_mut()) };
            }
        }
        // SAFETY: this object exclusively owns the builder; the originating
        // module remains live and cannot run passes until this has completed.
        unsafe {
            api.LLVMDIBuilderFinalize(self.raw);
            api.LLVMDisposeDIBuilder(self.raw);
        }
        self.raw = null_mut();
        self.module
            .debug_builders
            .set(self.module.debug_builders.get() - 1);
    }

    fn wrap<Kind>(
        &self,
        raw: bindings::LLVMMetadataRef,
    ) -> Result<Metadata<'m, 'ctx, Kind>, LlvmError> {
        nonnull(raw)?;
        Ok(Metadata {
            module: self.module,
            generation: self.module.generation.get(),
            provisional_epoch: (!self.pending.borrow().is_empty())
                .then(|| self.module.debug_metadata_epoch.get()),
            raw,
            kind: PhantomData,
        })
    }

    fn check<Kind>(
        &self,
        meta: Metadata<'_, 'ctx, Kind>,
    ) -> Result<bindings::LLVMMetadataRef, LlvmError> {
        meta.checked_raw(self.module)
    }

    pub fn create_file(
        &self,
        file: &str,
        directory: &str,
    ) -> Result<DebugFile<'m, 'ctx>, LlvmError> {
        self.create_file_bytes(file.as_bytes(), directory.as_bytes())
    }

    /// Preserve source path bytes even when they are not valid UTF-8.
    pub fn create_file_bytes(
        &self,
        filename: &[u8],
        directory: &[u8],
    ) -> Result<DebugFile<'m, 'ctx>, LlvmError> {
        // SAFETY: the builder is live and LLVM copies both byte strings.
        self.wrap(unsafe {
            self.module.context.llvm.api().LLVMDIBuilderCreateFile(
                self.raw,
                filename.as_ptr().cast(),
                filename.len(),
                directory.as_ptr().cast(),
                directory.len(),
            )
        })
    }

    pub fn create_compile_unit(
        &self,
        file: DebugFile<'_, 'ctx>,
        producer: &str,
        optimized: bool,
        emission: DebugEmission,
    ) -> Result<CompileUnit<'m, 'ctx>, LlvmError> {
        let file = self.check(file)?;
        let empty = c"".as_ptr();
        // SAFETY: the live file handle has the correct metadata kind and all strings are length-bounded.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateCompileUnit(
                    self.raw,
                    bindings::LLVMDWARFSourceLanguage::LLVMDWARFSourceLanguageC,
                    file,
                    text(producer),
                    producer.len(),
                    i32::from(optimized),
                    empty,
                    0,
                    0,
                    empty,
                    0,
                    emission as u32,
                    0,
                    0,
                    0,
                    empty,
                    0,
                    empty,
                    0,
                )
        })
    }

    pub fn create_subprogram(
        &self,
        program: &DebugSubprogram<'_, '_, 'ctx>,
    ) -> Result<Subprogram<'m, 'ctx>, LlvmError> {
        let scope = self.check(program.scope)?;
        let file = self.check(program.file)?;
        let ty = self.check(program.ty)?;
        // SAFETY: the typed metadata operands are live and both strings remain valid during this call.
        self.wrap(unsafe {
            self.module.context.llvm.api().LLVMDIBuilderCreateFunction(
                self.raw,
                scope,
                text(program.name),
                program.name.len(),
                text(program.linkage_name),
                program.linkage_name.len(),
                file,
                program.line,
                ty,
                i32::from(program.local),
                i32::from(program.definition),
                program.scope_line,
                program.flags,
                i32::from(program.optimized),
            )
        })
    }

    pub fn create_lexical_block(
        &self,
        scope: DebugLocalScope<'_, 'ctx>,
        file: DebugFile<'_, 'ctx>,
        line: u32,
        column: u32,
    ) -> Result<DebugLocalScope<'m, 'ctx>, LlvmError> {
        let scope = self.check(scope)?;
        let file = self.check(file)?;
        // SAFETY: both checked handles are live nodes of the required kinds.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateLexicalBlock(self.raw, scope, file, line, column)
        })
    }

    pub fn create_lexical_block_file(
        &self,
        scope: DebugLocalScope<'_, 'ctx>,
        file: DebugFile<'_, 'ctx>,
        discriminator: u32,
    ) -> Result<DebugLocalScope<'m, 'ctx>, LlvmError> {
        let scope = self.check(scope)?;
        let file = self.check(file)?;
        // SAFETY: the builder and both typed metadata handles are live.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateLexicalBlockFile(self.raw, scope, file, discriminator)
        })
    }

    /// Create a DWARF composite placeholder (`tag` is the DW_TAG value).
    pub fn create_replaceable_composite_type(
        &self,
        tag: u32,
        layout: &DebugStruct<'_, '_, 'ctx>,
    ) -> Result<ReplaceableDebugType<'_, 'm, 'ctx>, LlvmError> {
        if self.module.debug_builders.get() != 1 {
            return Err(LlvmError::new(
                "temporary debug types require one exclusive builder",
            ));
        }
        let scope = self.check(layout.scope)?;
        let file = self.check(layout.file)?;
        // SAFETY: the scope and file have the required kinds, and LLVM copies the text.
        let raw = unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateReplaceableCompositeType(
                    self.raw,
                    tag,
                    text(layout.name),
                    layout.name.len(),
                    scope,
                    file,
                    layout.line,
                    0,
                    layout.size_bits,
                    layout.align_bits,
                    layout.flags,
                    text(layout.unique_id),
                    layout.unique_id.len(),
                )
        };
        nonnull(raw)?;
        self.pending.borrow_mut().push(raw);
        Ok(ReplaceableDebugType { builder: self, raw })
    }

    pub fn create_basic_type(
        &self,
        name: &str,
        size_bits: u64,
        dwarf_encoding: u32,
        flags: u32,
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        // SAFETY: debug type encoding and flags are open integer fields; LLVM copies the name.
        self.wrap(unsafe {
            self.module.context.llvm.api().LLVMDIBuilderCreateBasicType(
                self.raw,
                text(name),
                name.len(),
                size_bits,
                dwarf_encoding,
                flags,
            )
        })
    }

    pub fn create_pointer_type(
        &self,
        pointee: Option<DebugType<'_, 'ctx>>,
        size_bits: u64,
        align_bits: u32,
        address_space: u32,
        name: &str,
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let pointee = pointee
            .map(|ty| self.check(ty))
            .transpose()?
            .unwrap_or(null_mut());
        // SAFETY: pointee is a live debug type or null (void), and name points to live bytes.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreatePointerType(
                    self.raw,
                    pointee,
                    size_bits,
                    align_bits,
                    address_space,
                    text(name),
                    name.len(),
                )
        })
    }

    pub fn create_struct_type(
        &self,
        layout: &DebugStruct<'_, '_, 'ctx>,
        members: &[DebugType<'_, 'ctx>],
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        self.composite(layout, members, false)
    }
    pub fn create_union_type(
        &self,
        layout: &DebugStruct<'_, '_, 'ctx>,
        members: &[DebugType<'_, 'ctx>],
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        self.composite(layout, members, true)
    }
    fn composite(
        &self,
        layout: &DebugStruct<'_, '_, 'ctx>,
        members: &[DebugType<'_, 'ctx>],
        union: bool,
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let scope = self.check(layout.scope)?;
        let file = self.check(layout.file)?;
        for &member in members {
            self.check(member)?;
        }
        let mut raw = collect_raw(members.iter().map(|member| member.raw));
        let api = self.module.context.llvm.api();
        self.wrap(with_operands(&mut raw, |raw, len| {
            // SAFETY: typed metadata and the complete member buffer remain live through construction.
            unsafe {
                if union {
                    api.LLVMDIBuilderCreateUnionType(
                        self.raw,
                        scope,
                        text(layout.name),
                        layout.name.len(),
                        file,
                        layout.line,
                        layout.size_bits,
                        layout.align_bits,
                        layout.flags,
                        raw,
                        len,
                        0,
                        text(layout.unique_id),
                        layout.unique_id.len(),
                    )
                } else {
                    api.LLVMDIBuilderCreateStructType(
                        self.raw,
                        scope,
                        text(layout.name),
                        layout.name.len(),
                        file,
                        layout.line,
                        layout.size_bits,
                        layout.align_bits,
                        layout.flags,
                        null_mut(),
                        raw,
                        len,
                        0,
                        null_mut(),
                        text(layout.unique_id),
                        layout.unique_id.len(),
                    )
                }
            }
        })?)
    }

    pub fn create_member_type(
        &self,
        member: &DebugMember<'_, '_, 'ctx>,
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let layout = &member.record;
        let scope = self.check(layout.scope)?;
        let file = self.check(layout.file)?;
        let ty = self.check(member.ty)?;
        // SAFETY: checked operands are metadata of the exact required kinds.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateMemberType(
                    self.raw,
                    scope,
                    text(layout.name),
                    layout.name.len(),
                    file,
                    layout.line,
                    layout.size_bits,
                    layout.align_bits,
                    member.offset_bits,
                    layout.flags,
                    ty,
                )
        })
    }

    pub fn create_array_type(
        &self,
        size_bits: u64,
        align_bits: u32,
        element: DebugType<'_, 'ctx>,
        dimensions: &[(i64, u64)],
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let ty = self.check(element)?;
        if dimensions.iter().any(|&(_, count)| count > i64::MAX as u64) {
            return Err(LlvmError::new("debug array extent exceeds i64"));
        }
        let api = self.module.context.llvm.api();
        let mut subscripts = collect_raw(dimensions.iter().map(|&(lower, count)| {
            // SAFETY: this debug builder is live and counts fit LLVM's signed range.
            unsafe { api.LLVMDIBuilderGetOrCreateSubrange(self.raw, lower, count as i64) }
        }));
        self.wrap(with_operands(&mut subscripts, |subscripts, len| {
            // SAFETY: all subscripts were created by this LLVM builder and the length is exact.
            unsafe {
                api.LLVMDIBuilderCreateArrayType(
                    self.raw, size_bits, align_bits, ty, subscripts, len,
                )
            }
        })?)
    }

    /// Element zero is the result (`None` for void); remaining elements are
    /// parameter types (`None` at the end denotes a variadic tail).
    pub fn create_subroutine_type(
        &self,
        file: DebugFile<'_, 'ctx>,
        types: &[Option<DebugType<'_, 'ctx>>],
        flags: u32,
    ) -> Result<DebugSubroutineType<'m, 'ctx>, LlvmError> {
        let file = self.check(file)?;
        for &ty in types.iter().flatten() {
            self.check(ty)?;
        }
        let mut nodes = collect_raw(types.iter().map(|ty| ty.map_or(null_mut(), |ty| ty.raw)));
        self.wrap(with_operands(&mut nodes, |nodes, len| {
            // SAFETY: this checked metadata buffer contains types or LLVM's admissible null entries.
            unsafe {
                self.module
                    .context
                    .llvm
                    .api()
                    .LLVMDIBuilderCreateSubroutineType(self.raw, file, nodes, len, flags)
            }
        })?)
    }

    pub fn create_enumerator(
        &self,
        name: &str,
        bits: i64,
        unsigned: bool,
    ) -> Result<DebugEnumerator<'m, 'ctx>, LlvmError> {
        // SAFETY: name is a live length-bounded string given to the live builder.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateEnumerator(
                    self.raw,
                    text(name),
                    name.len(),
                    bits,
                    i32::from(unsigned),
                )
        })
    }

    pub fn create_enumeration_type(
        &self,
        layout: &DebugStruct<'_, '_, 'ctx>,
        repr: DebugType<'_, 'ctx>,
        members: &[DebugEnumerator<'_, 'ctx>],
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let scope = self.check(layout.scope)?;
        let file = self.check(layout.file)?;
        let base = self.check(repr)?;
        for &member in members {
            self.check(member)?;
        }
        let mut raw = collect_raw(members.iter().map(|member| member.raw));
        self.wrap(with_operands(&mut raw, |raw, len| {
            // SAFETY: typed metadata and the enumerator buffer are live in this module.
            unsafe {
                self.module
                    .context
                    .llvm
                    .api()
                    .LLVMDIBuilderCreateEnumerationType(
                        self.raw,
                        scope,
                        text(layout.name),
                        layout.name.len(),
                        file,
                        layout.line,
                        layout.size_bits,
                        layout.align_bits,
                        raw,
                        len,
                        base,
                    )
            }
        })?)
    }

    pub fn create_typedef(
        &self,
        layout: &DebugStruct<'_, '_, 'ctx>,
        target: DebugType<'_, 'ctx>,
    ) -> Result<DebugType<'m, 'ctx>, LlvmError> {
        let scope = self.check(layout.scope)?;
        let file = self.check(layout.file)?;
        let target = self.check(target)?;
        // SAFETY: the scope, file, target type and byte string are all live and correctly typed.
        self.wrap(unsafe {
            self.module.context.llvm.api().LLVMDIBuilderCreateTypedef(
                self.raw,
                target,
                text(layout.name),
                layout.name.len(),
                file,
                layout.line,
                scope,
                layout.align_bits,
            )
        })
    }

    pub fn create_auto_variable(
        &self,
        scope: DebugLocalScope<'_, 'ctx>,
        file: DebugFile<'_, 'ctx>,
        name: &str,
        line: u32,
        ty: DebugType<'_, 'ctx>,
        align_bits: u32,
    ) -> Result<DebugVariable<'m, 'ctx>, LlvmError> {
        let scope = self.check(scope)?;
        let file = self.check(file)?;
        let ty = self.check(ty)?;
        // SAFETY: operands are live typed metadata in this module.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateAutoVariable(
                    self.raw,
                    scope,
                    text(name),
                    name.len(),
                    file,
                    line,
                    ty,
                    1,
                    0,
                    align_bits,
                )
        })
    }

    /// `argument` is the source parameter number, starting at one.
    pub fn create_parameter_variable(
        &self,
        scope: DebugLocalScope<'_, 'ctx>,
        file: DebugFile<'_, 'ctx>,
        name: &str,
        line: u32,
        ty: DebugType<'_, 'ctx>,
        argument: u32,
    ) -> Result<DebugVariable<'m, 'ctx>, LlvmError> {
        if !(1..=u32::from(u16::MAX)).contains(&argument) {
            return Err(LlvmError::new("invalid source parameter number"));
        }
        let scope = self.check(scope)?;
        let file = self.check(file)?;
        let ty = self.check(ty)?;
        // SAFETY: argument is representable and the metadata and string operands remain live.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateParameterVariable(
                    self.raw,
                    scope,
                    text(name),
                    name.len(),
                    argument,
                    file,
                    line,
                    ty,
                    1,
                    0,
                )
        })
    }

    pub fn create_expression(
        &self,
        operations: &[u64],
    ) -> Result<DebugExpression<'m, 'ctx>, LlvmError> {
        let mut ops = collect_raw(operations.iter().copied());
        self.wrap(with_operands(&mut ops, |ops, len| {
            // SAFETY: LLVM copies operations.len() initialized words from the input buffer.
            unsafe {
                self.module
                    .context
                    .llvm
                    .api()
                    .LLVMDIBuilderCreateExpression(self.raw, ops, len)
            }
        })?)
    }

    pub fn create_global_variable_expression(
        &self,
        global: &DebugGlobal<'_, '_, 'ctx>,
    ) -> Result<GlobalDebugExpression<'m, 'ctx>, LlvmError> {
        let scope = self.check(global.scope)?;
        let file = self.check(global.file)?;
        let ty = self.check(global.ty)?;
        let expr = self.check(global.expression)?;
        // SAFETY: all typed nodes are live in the builder's module and both length-bounded strings remain live.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateGlobalVariableExpression(
                    self.raw,
                    scope,
                    text(global.name),
                    global.name.len(),
                    text(global.linkage_name),
                    global.linkage_name.len(),
                    file,
                    global.line,
                    ty,
                    i32::from(global.local),
                    expr,
                    null_mut(),
                    global.align_bits,
                )
        })
    }

    pub fn create_debug_location(
        &self,
        line: u32,
        column: u32,
        scope: DebugLocalScope<'_, 'ctx>,
        inlined_at: Option<DebugLocation<'_, 'ctx>>,
    ) -> Result<DebugLocation<'m, 'ctx>, LlvmError> {
        let scope = self.check(scope)?;
        let inlined_at = inlined_at
            .map(|location| self.check(location))
            .transpose()?
            .unwrap_or(null_mut());
        // SAFETY: the location's scope and optional parent are typed live metadata nodes.
        self.wrap(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderCreateDebugLocation(
                    self.module.context.raw,
                    line,
                    column,
                    scope,
                    inlined_at,
                )
        })
    }

    /// Append a debug declaration at the current end of `block`. Call this before
    /// inserting the block's terminator: LLVM's verifier rejects records
    /// left trailing after a terminator.
    pub fn insert_dbg_declare_record_at_end(
        &self,
        value: &Value<'_, 'ctx>,
        variable: DebugVariable<'_, 'ctx>,
        expression: DebugExpression<'_, 'ctx>,
        location: DebugLocation<'_, 'ctx>,
        block: &BasicBlock<'_, 'ctx>,
    ) -> Result<DebugRecord<'m, 'ctx>, LlvmError> {
        self.module.check_handle(value.module, value.generation)?;
        self.module.check_handle(block.module, block.generation)?;
        if value.ty.kind != TypeKind::Pointer {
            return Err(LlvmError::new(
                "debug declaration storage must be a pointer",
            ));
        }
        let variable = self.check(variable)?;
        let expr = self.check(expression)?;
        let location = self.check(location)?;
        // SAFETY: checked live module-local operands; opening the builder selected the DbgRecord format.
        let raw = unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderInsertDeclareRecordAtEnd(
                    self.raw, value.raw, variable, expr, location, block.raw,
                )
        };
        nonnull(raw)?;
        Ok(DebugRecord {
            _module: self.module,
            _raw: raw,
        })
    }

    /// Append a debug value at the current end of `block`. Call this before
    /// inserting the block's terminator: LLVM's verifier rejects records
    /// left trailing after a terminator.
    pub fn insert_dbg_value_record_at_end(
        &self,
        value: &Value<'_, 'ctx>,
        variable: DebugVariable<'_, 'ctx>,
        expression: DebugExpression<'_, 'ctx>,
        location: DebugLocation<'_, 'ctx>,
        block: &BasicBlock<'_, 'ctx>,
    ) -> Result<DebugRecord<'m, 'ctx>, LlvmError> {
        self.module.check_handle(value.module, value.generation)?;
        self.module.check_handle(block.module, block.generation)?;
        if !value.ty.kind.is_first_class() {
            return Err(LlvmError::new("invalid debug value type"));
        }
        let variable = self.check(variable)?;
        let expr = self.check(expression)?;
        let location = self.check(location)?;
        // SAFETY: checked live module-local operands; opening the builder selected the DbgRecord format.
        let raw = unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMDIBuilderInsertDbgValueRecordAtEnd(
                    self.raw, value.raw, variable, expr, location, block.raw,
                )
        };
        nonnull(raw)?;
        Ok(DebugRecord {
            _module: self.module,
            _raw: raw,
        })
    }
}

impl Drop for DiBuilder<'_, '_> {
    fn drop(&mut self) {
        self.finish();
    }
}

impl<'ctx> Builder<'_, 'ctx> {
    pub fn set_current_debug_location2(
        &mut self,
        location: Option<DebugLocation<'_, 'ctx>>,
    ) -> Result<(), LlvmError> {
        let raw = if let Some(location) = location {
            location.checked_raw(self.module)?
        } else {
            null_mut()
        };
        // SAFETY: the live builder receives a live DILocation from this module, or clears it with null.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetCurrentDebugLocation2(self.raw, raw)
        };
        Ok(())
    }
}

impl<'ctx> Function<'_, 'ctx> {
    pub fn set_subprogram(&self, subprogram: Subprogram<'_, 'ctx>) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let subprogram = subprogram.checked_raw(self.module)?;
        // SAFETY: function and typed DISubprogram both belong to the live module.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetSubprogram(self.raw, subprogram)
        };
        Ok(())
    }
}

impl Module<'_> {
    /// Whether a global can carry more than one `!dbg` attachment.
    pub fn supports_multiple_global_debug_attachments(&self) -> bool {
        self.context.llvm.api().LLVMGlobalAddMetadata.is_some()
    }
}

impl<'ctx> Global<'_, 'ctx> {
    pub fn global_add_metadata(
        &self,
        metadata: GlobalDebugExpression<'_, 'ctx>,
    ) -> Result<(), LlvmError> {
        self.as_value().global_add_metadata(metadata)
    }
}

impl<'ctx> Value<'_, 'ctx> {
    /// Append rather than replace !dbg on a global variable, preserving all
    /// source names associated with the same physical storage. Providers without
    /// append support can set the first attachment but reject a second rather
    /// than silently replacing an existing source name.
    pub fn global_add_metadata(
        &self,
        metadata: GlobalDebugExpression<'_, 'ctx>,
    ) -> Result<(), LlvmError> {
        let module = self.module;
        module.check_handle(module, self.generation)?;
        let metadata = metadata.checked_raw(module)?;
        let api = module.context.llvm.api();
        // SAFETY: this is a live LLVM value; reading its tag does not mutate it.
        if unsafe { api.LLVMGetValueKind(self.raw) }
            != bindings::LLVMValueKind::LLVMGlobalVariableValueKind
        {
            return Err(LlvmError::new(
                "debug global attachment requires a global variable",
            ));
        }
        // SAFETY: the live global and the typed expression belong to the same module.
        unsafe {
            let dbg = api.LLVMGetMDKindIDInContext(module.context.raw, c"dbg".as_ptr(), 3);
            if let Some(append) = api.LLVMGlobalAddMetadata {
                append(self.raw, dbg, metadata);
            } else {
                // Older providers can only replace attachments. Inspect the global
                // itself: it may already carry metadata from parsed or linked IR.
                let mut len = 0;
                let entries = api.LLVMGlobalCopyAllMetadata(self.raw, &mut len);
                let has_debug = u32::try_from(len).map(|len| {
                    (0..len).any(|i| api.LLVMValueMetadataEntriesGetKind(entries, i) == dbg)
                });
                api.LLVMDisposeValueMetadataEntries(entries);
                if has_debug.map_err(|_| LlvmError::new("too many LLVM metadata entries"))? {
                    return Err(LlvmError::unsupported_option(
                        "multiple debug names on one global require LLVMGlobalAddMetadata; select LLVM 22 or newer via JAI_LIBLLVM",
                    ));
                }
                api.LLVMGlobalSetMetadata(self.raw, dbg, metadata);
            }
        }
        Ok(())
    }
}
