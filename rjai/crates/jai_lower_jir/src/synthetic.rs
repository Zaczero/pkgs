//! Runtime_Support entry and initializer helpers are graph bodies, not
//! external symbols that the linker would need to discover independently.

use jai_check::FacetKey;
use jai_intern::TypeId;
use jai_jir::{
    Callee, CastKind, DirectCallTarget, ExecutableBodyIdentity, ExecutableBodyKey,
    ExecutableBodyOrigin, ExecutableInstructionSite, ExecutableStage, Function, FunctionBuilder,
    SignatureId, Terminator, ValueClass,
};
use jai_semantic_model::{
    ExecutableCallingConvention, ExecutableSignature, InitializerSource, SemanticFingerprint,
};

use crate::certify::{SelectedBody, SelectedBodyOrder, Work, ready_body};
use crate::{AbiType, LowerError};
type Result<T> = std::result::Result<T, LowerError>;

pub(crate) fn type_table(
    work: &mut Work<'_, '_>,
    info: TypeId,
    selection: crate::TypeSelection<'_>,
) -> Result<SelectedBody> {
    let pool = work.bridge.inputs.pool;
    let elem = pool.intern_type(jai_intern::TypeView::Pointer { pointee: info });
    let (ty, constants) = match selection {
        crate::TypeSelection::Workspace => {
            let table = pool.intern_type(jai_intern::TypeView::Slice { elem });
            (work.bridge.ty(table)?, vec![work.bridge.type_table(table)?])
        },
        crate::TypeSelection::Roots(roots) | crate::TypeSelection::CodeRoots(roots) => {
            if matches!(selection, crate::TypeSelection::CodeRoots(_)) {
                work.bridge.recovers_descriptor_types = true;
            }
            let values = roots
                .iter()
                .map(|&ty| work.bridge.descriptor(ty))
                .collect::<Result<Vec<_>>>()?;
            (work.bridge.ty(elem)?, values)
        },
    };
    let sig = no_context(
        Vec::new(),
        vec![ty; constants.len()],
        ExecutableCallingConvention::Jai,
    );
    let mut builder = work.bridge.generated_body(sig)?;
    builder.set_runtime(false);
    let block = builder.create_block();
    let values = constants
        .into_iter()
        .map(|value| builder.append_constant(block, ty, value, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    builder.set_terminator(block, Terminator::Return { values }, None)?;
    let key = ExecutableBodyIdentity {
        universe: work.bridge.universe(),
        stage: work.stage(),
        specialization: None,
        origin: ExecutableBodyOrigin::WorkspaceTypeTable,
    }
    .into();
    publish(
        work,
        key,
        "__jai_workspace_type_table".into(),
        builder.finish_for_graph(),
    )
}

pub(crate) fn entry(work: &mut Work<'_, '_>, main: FacetKey) -> Result<SelectedBody> {
    let selected = work.select(main)?;
    let source = ready_body(work.bridge.inputs, main)?;
    let callee_sig = work.bridge.signature_id(source.signature)?;
    let exit_type = work.bridge.ty(TypeId::S32)?;
    let main_sig = work.bridge.definition(callee_sig);
    if !main_sig.parameters.is_empty()
        || !(main_sig.returns.is_empty() || main_sig.returns == [exit_type])
    {
        return Err(LowerError::InvalidHostedEntry(main));
    }
    let has_context = main_sig.has_context();
    let context = work.bridge.abi_type(AbiType::Context)?;
    let context = work.bridge.pointer(context)?;
    let sig = no_context(
        vec![context],
        vec![exit_type],
        ExecutableCallingConvention::C,
    );
    let mut b = work.bridge.generated_body(sig)?;
    b.set_runtime(true);
    // The wrapper belongs to main's document, but none of its operations
    // (including the call to main) is an authored source location.
    let debug = work.bridge.inputs.facts.debug_procedure(main);
    b.set_debug(debug.is_some());
    if let Some(debug) = debug {
        b.set_debug_definition(jai_jir::DebugSourcePosition::source(debug.definition));
    }
    let block = b.create_block();
    let incoming = b.add_block_parameter(block, context, ValueClass::Runtime)?;
    work.bridge.register_signature(&mut b, callee_sig);
    let push = if has_context {
        let push = b.append_context_push(block, incoming, None)?;
        b.set_context_value(Some(incoming));
        Some(push)
    } else {
        None
    };
    let mut exit = b.append_call(
        block,
        Callee::Direct {
            symbol: selected.name,
            signature: callee_sig,
        },
        Vec::new(),
        None,
        jai_base::Inlining::Automatic,
    )?;
    let instruction = b.last_instruction().expect("main call emitted");
    if let Some(push) = push {
        b.append_context_restore(block, push, None)?;
    }
    if exit.is_empty() {
        let zero = work.bridge.constant(jai_intern::ConstId::ZERO_I64)?;
        exit.push(b.append_constant(block, exit_type, zero, None)?);
    }
    b.set_terminator(block, Terminator::Return { values: exit }, None)?;
    let key = ExecutableBodyIdentity {
        universe: work.bridge.universe(),
        stage: work.stage(),
        specialization: None,
        origin: ExecutableBodyOrigin::GeneratedEntryWrapper {
            source: source.provider.source,
            declaration_slot: source.provider.declaration_slot,
            declaration_fingerprint: source.provider.declaration_fingerprint,
        },
    }
    .into();
    let result = publish(
        work,
        key,
        jai_semantic_model::CONTEXT_ENTRY_WRAPPER_SYMBOL.into(),
        b.finish_for_graph(),
    )?;
    work.graph
        .add_direct_call(
            ExecutableInstructionSite::new(result.key.clone(), instruction),
            DirectCallTarget::Body(selected.key),
        )
        .map_err(|error| LowerError::Graph(vec![error]))?;
    work.graph.add_root(result.key.clone());
    Ok(result)
}

/// The descriptor belongs to constructed Contexts, not borrowed ones. A
/// CTFE entry can defer emitting this store until its callees are known.
pub(crate) struct ContextInitializer {
    block: jai_jir::BlockId,
    place: jai_jir::PlaceId,
    context: TypeId,
    base: TypeId,
    index: u32,
}

impl ContextInitializer {
    pub(crate) fn select(
        work: &Work<'_, '_>,
        block: jai_jir::BlockId,
        place: jai_jir::PlaceId,
        context: TypeId,
    ) -> Result<Option<Self>> {
        let facts = work.bridge.inputs.facts;
        // Reduced Preloads can omit the metadata service or the slot itself.
        if facts.abi_type(AbiType::Context) != Some(context)
            || facts.abi_type(AbiType::TypeInfo).is_none()
        {
            return Ok(None);
        }
        let base = work.bridge.context_base()?;
        Ok(work
            .bridge
            .named_field(base, "context_info")?
            .map(|index| Self {
                block,
                place,
                context,
                base,
                index,
            }))
    }

    pub(crate) fn member(&self) -> jai_check::ContextMemberRef {
        jai_check::ContextMember::BaseField(self.index)
    }

    pub(crate) fn initialize_extensions(
        &self,
        work: &mut Work<'_, '_>,
        builder: &mut FunctionBuilder,
        pending: &[u32],
    ) -> Result<()> {
        let facts = work.bridge.inputs.facts;
        let block = self.block;
        builder.before_context_push(block, |b| {
            for &index in pending {
                let field = &facts.context_extensions()[index as usize];
                let member = jai_check::ContextMember::ExtStorageField(index);
                let index = facts
                    .context_field_index(member)
                    .ok_or(LowerError::InvalidInput("unpublished Context extension"))?;
                let (projection, ty) = work.bridge.field_projection(self.context, index)?;
                let place = b.append_project_member(block, self.place, projection, None)?;
                let default = work.bridge.field_default(ty, field.default)?;
                let ty = work.bridge.ty(ty)?;
                let value = b.append_constant(block, ty, default, None)?;
                b.append_store(block, place, value, None)?;
            }
            Ok(())
        })
    }

    pub(crate) fn initialize_entry(
        self,
        work: &mut Work<'_, '_>,
        builder: &mut FunctionBuilder,
    ) -> Result<()> {
        builder.before_context_push(self.block, |b| self.emit(work, b))
    }

    fn emit(self, work: &mut Work<'_, '_>, b: &mut FunctionBuilder) -> Result<()> {
        let block = self.block;
        let (base, _) = work.bridge.field_projection(self.context, 0)?;
        let base = b.append_project_member(block, self.place, base, None)?;
        let (field, ptr) = work.bridge.field_projection(self.base, self.index)?;
        let field = b.append_project_member(block, base, field, None)?;
        let descriptor = work.bridge.descriptor(self.context)?;
        let ptr = work.bridge.ty(ptr)?;
        let value = b.append_constant(block, ptr, descriptor, None)?;
        b.append_store(block, field, value, None)?;
        Ok(())
    }
}

pub(crate) fn initializer(
    work: &mut Work<'_, '_>,
    caller: &ExecutableBodyKey,
    ty: TypeId,
    signature: SignatureId,
) -> Result<SelectedBody> {
    let source = match &caller.origin {
        ExecutableBodyOrigin::Declaration { provider, .. } => provider.source,
        _ => {
            return Err(LowerError::InvalidInput(
                "initializer use has no source declaration",
            ));
        },
    };
    initializer_body(work, InitializerSource::Authored(source), ty, signature)
}

fn initializer_body(
    work: &mut Work<'_, '_>,
    source: InitializerSource,
    ty: TypeId,
    signature: SignatureId,
) -> Result<SelectedBody> {
    if let Some(body) = work.initializers.get(&ty) {
        return Ok(body.clone());
    }
    let &[ptr_void] = work.bridge.definition(signature).parameters.as_slice() else {
        return Err(LowerError::InvalidInput(
            "initializer must receive one destination",
        ));
    };
    let target = work.bridge.ty(ty)?;
    let pointer = work.bridge.pointer(ty)?;
    let alignment = u32::try_from(work.bridge.alignment(ty)?)
        .map_err(|_| LowerError::InvalidInput("initializer alignment does not fit JIR"))?;
    let default = work.bridge.default_constant(ty)?;
    let mut b = work.bridge.function(signature);
    b.set_runtime(work.stage() == ExecutableStage::Runtime);
    let block = b.create_block();
    let ptr = b.add_block_parameter(block, ptr_void, ValueClass::Runtime)?;
    let ptr = b.append_cast(block, pointer, ptr, CastKind::Pointer, None)?;
    let place = b.append_project_dereference(block, ptr, target, alignment, None)?;
    let value = b.append_constant(block, target, default, None)?;
    b.append_store(block, place, value, None)?;
    if let Some(init) = ContextInitializer::select(work, block, place, ty)? {
        init.emit(work, &mut b)?;
    }
    b.set_terminator(block, Terminator::Return { values: Vec::new() }, None)?;
    let number = work.generated.len();
    let mut seed = [0; 32];
    seed[..8].copy_from_slice(&(number as u64).to_le_bytes());
    let fingerprint = SemanticFingerprint(seed);
    let key = ExecutableBodyIdentity {
        universe: work.bridge.universe(),
        stage: work.stage(),
        specialization: None,
        origin: ExecutableBodyOrigin::GeneratedInitializer {
            source,
            target,
            target_fingerprint: fingerprint,
            initializer_fingerprint: fingerprint,
        },
    }
    .into();
    let body = publish(
        work,
        key,
        format!("__jai_initializer_{number}"),
        b.finish_for_graph(),
    )?;
    work.initializers.insert(ty, body.clone());
    Ok(body)
}

/// A metadata address is a static graph root just like an exported callable.
pub(crate) fn reflected_initializer(
    work: &mut Work<'_, '_>,
    ty: TypeId,
) -> Result<(jai_vm::Value, jai_jir::NativeFunctionTarget)> {
    let pool = work.bridge.inputs.pool;
    let jai_intern::TypeView::Nominal(nominal) = pool.type_view(ty) else {
        return Err(LowerError::InvalidInput(
            "reflected initializer is not an aggregate",
        ));
    };
    // Unlike an authored initializer_of expression, a descriptor need not
    // have a caller (e.g. an exported global's Type_Info in a library).
    let source = match pool.nominal(nominal).origin {
        jai_intern::NominalOrigin::BuiltinContext => InitializerSource::BuiltinContext,
        jai_intern::NominalOrigin::Source { file, .. } => {
            let path = work.bridge.inputs.facts.source_path(file);
            InitializerSource::Authored(jai_semantic_model::ExecutableSourceIdentity {
                owner: jai_base::InstanceSourceOwner {
                    unit: jai_base::UnitId(file.0),
                    instance: jai_base::UnitInstanceFingerprint::standalone(
                        path.and_then(std::path::Path::to_str)
                            .unwrap_or("<builtin>"),
                        "reflected initializer",
                        "",
                        "jai-lower-jir",
                    ),
                }
                .into(),
                revision: jai_base::SourceRevision(0),
            })
        },
    };
    let (selected, pointer) = initializer_root(work, source, ty)?;
    let callable = selected
        .key
        .callable_identity()
        .ok_or(LowerError::InvalidInput(
            "reflected initializer has no callable identity",
        ))?;
    Ok((
        jai_vm::Value::FunctionRef {
            symbol: selected.name,
            callable: Box::new(callable),
            signature: Some(pointer),
        },
        jai_jir::NativeFunctionTarget::Body(selected.key),
    ))
}

/// Reflection and retained storage take the same context-free function address.
pub(crate) fn initializer_root(
    work: &mut Work<'_, '_>,
    source: InitializerSource,
    ty: TypeId,
) -> Result<(SelectedBody, jai_semantic_model::TypeId)> {
    let pool = work.bridge.inputs.pool;
    let signature = pool.intern_proc_sig(&jai_intern::ProcSig {
        params: std::iter::once(TypeId::PTR_VOID).collect(),
        flags: jai_intern::ProcFlags::NO_CONTEXT,
        ..Default::default()
    });
    let abi = work.bridge.signature_id(signature)?;
    let pointer = work
        .bridge
        .ty(pool.intern_type(jai_intern::TypeView::Procedure(signature)))?;
    let selected = initializer_body(work, source, ty, abi)?;
    work.graph.add_root(selected.key.clone());
    Ok((selected, pointer))
}

/// A CTFE call and a function reference select the same admitted adapter.
pub(crate) fn runtime_service(
    work: &mut Work<'_, '_>,
    def: jai_check::DefId,
    foreign: &crate::ForeignProcedure,
) -> Result<Option<SelectedBody>> {
    if work.stage() != ExecutableStage::CompileTime || foreign.library.is_some() {
        return Ok(None);
    }
    if let Some(selected) = work.services.get(&def) {
        return Ok(Some(selected.clone()));
    }
    let Some((module, file)) = work.bridge.inputs.facts.runtime_service_source(def) else {
        return Ok(None);
    };
    let Some(service) = module
        .services()
        .iter()
        .copied()
        .find(|service| service.symbol() == foreign.symbol)
    else {
        return Ok(None);
    };
    let Some(source) = jai_semantic_model::CompilerRuntimeSource::from_shipped_source(
        module,
        std::sync::Arc::new(file.clone()),
    ) else {
        return Ok(None);
    };
    let witness = work.bridge.runtime_service(&source, foreign, service)?;
    let id = work.bridge.signature_id(foreign.signature)?;
    let signature = work.bridge.definition(id);
    let mut b = work.bridge.function(id);
    b.set_runtime(false);
    let block = b.create_block();
    let arguments = signature
        .parameters
        .iter()
        .map(|&ty| b.add_block_parameter(block, ty, ValueClass::Runtime))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let values = b.append_compile_time_values(
        block,
        &signature.returns,
        jai_jir::CompileTimeOp::RuntimeService {
            witness: std::sync::Arc::new(witness),
            arguments,
        },
        None,
    )?;
    b.set_terminator(block, Terminator::Return { values }, None)?;
    let key = ExecutableBodyIdentity {
        universe: work.bridge.universe(),
        stage: work.stage(),
        specialization: None,
        origin: ExecutableBodyOrigin::Declaration {
            provider: foreign.provider,
            body_slot: 0,
            body_fingerprint: foreign.provider.declaration_fingerprint,
        },
    }
    .into();
    let body = publish(work, key, foreign.symbol.clone(), b.finish_for_graph())?;
    work.services.insert(def, body.clone());
    Ok(Some(body))
}

fn no_context(
    parameters: Vec<jai_semantic_model::TypeId>,
    returns: Vec<jai_semantic_model::TypeId>,
    calling_convention: ExecutableCallingConvention,
) -> ExecutableSignature {
    ExecutableSignature {
        parameters,
        returns,
        calling_convention,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

fn publish(
    work: &mut Work<'_, '_>,
    key: ExecutableBodyKey,
    name: String,
    function: Function,
) -> Result<SelectedBody> {
    let instance = u32::try_from(work.generated.len())
        .map_err(|_| LowerError::InvalidInput("too many generated bodies"))?;
    let order = SelectedBodyOrder::Generated { instance };
    work.graph
        .insert_function(key.clone(), function)
        .map_err(|error| LowerError::Graph(vec![error]))?;
    let selected = SelectedBody { key, name, order };
    work.generated.push(selected.clone());
    Ok(selected)
}
