use super::*;

pub(super) fn derive_selected_foreign_uses(
    graph: &ExecutableGraph,
) -> Result<BTreeMap<ExecutableBodyKey, Arc<[SelectedForeignUse]>>, Vec<VerifyError>> {
    let mut rows = BTreeMap::new();
    let mut errors = Vec::new();
    for (body, function) in graph.functions() {
        let mut uses = BTreeMap::<ForeignUseSite, SelectedForeignUse>::new();
        for instruction in &function.instructions {
            if let InstructionKind::FunctionRef {
                symbol,
                signature,
                foreign_library: Some(library),
            } = &instruction.kind
            {
                let binding = &library.binding;
                let signature_matches = function
                    .signatures
                    .get(signature)
                    .is_some_and(|signature| signature == binding.provider().signature());
                if binding.shape() != &jai_semantic_model::ForeignUseShape::Reference
                    || binding.symbol().as_ref() != symbol.as_str()
                    || binding.provider().universe() != body.universe
                    || binding.library().universe() != body.universe
                    || !signature_matches
                {
                    errors.push(graph_error_for_body(
                        body.clone(),
                        "foreign procedure reference disagrees with its selected binding",
                    ));
                }
                let site = ForeignUseSite::Instruction(ExecutableInstructionSite::new(
                    body.clone(),
                    instruction.id,
                ));
                if uses
                    .insert(
                        site.clone(),
                        SelectedForeignUse::new(
                            site,
                            binding.clone(),
                            function.instruction_metadata(instruction.id).source,
                        ),
                    )
                    .is_some()
                {
                    errors.push(graph_error_for_body(
                        body.clone(),
                        "multiple foreign bindings occupy one instruction site",
                    ));
                }
            }
        }
        for block in &function.blocks {
            if let Some(Terminator::HostEffect(crate::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::CallForeignByName { binding },
                arguments,
                result,
                ..
            })) = &block.terminator
            {
                let call_shape_matches = match binding.shape() {
                    jai_semantic_model::ForeignUseShape::Call(shape) => {
                        let argument_types_match = arguments.len() == shape.argument_types().len()
                            && arguments.iter().zip(shape.argument_types()).all(
                                |(argument, expected)| {
                                    function
                                        .values
                                        .get(argument.0 as usize)
                                        .is_some_and(|value| value.ty == *expected)
                                },
                            );
                        let result_type_matches = match (shape.result_type(), result) {
                            (Some(expected), Some(result)) => function
                                .values
                                .get(result.0 as usize)
                                .is_some_and(|value| value.ty == expected),
                            (None, None) => true,
                            _ => false,
                        };
                        argument_types_match && result_type_matches
                    },
                    jai_semantic_model::ForeignUseShape::Reference => false,
                };
                if !call_shape_matches
                    || binding.provider().universe() != body.universe
                    || binding.library().universe() != body.universe
                {
                    errors.push(graph_error_for_body(
                        body.clone(),
                        "foreign call disagrees with its selected binding",
                    ));
                }
                let site = ForeignUseSite::Terminator {
                    body: body.clone(),
                    block: block.id,
                };
                if uses
                    .insert(
                        site.clone(),
                        SelectedForeignUse::new(
                            site,
                            binding.clone(),
                            block.terminator_metadata().source,
                        ),
                    )
                    .is_some()
                {
                    errors.push(graph_error_for_body(
                        body.clone(),
                        "multiple foreign bindings occupy one terminator site",
                    ));
                }
            }
        }
        rows.insert(body.clone(), uses.into_values().collect());
    }
    if errors.is_empty() {
        Ok(rows)
    } else {
        Err(errors)
    }
}

impl NativeEmissionInputs {
    /// Register procedure constants selected by lowering. Body targets explain
    /// address roots; only physical uses retain foreign bindings after sealing.
    pub fn with_static_callables(
        mut self,
        targets: impl IntoIterator<
            Item = (
                jai_semantic_model::ExecutableCallableIdentity,
                NativeFunctionTarget,
            ),
        >,
    ) -> Result<Self, &'static str> {
        use std::collections::btree_map::Entry;
        for (identity, target) in targets {
            let address = match target {
                NativeFunctionTarget::External(address) => address,
                NativeFunctionTarget::Body(body) => {
                    if body.callable_identity().as_ref() != Some(&identity) {
                        return Err("static callable identity disagrees with its selected body");
                    }
                    self.static_bodies.push(body);
                    continue;
                },
            };
            match self.external_callables.entry(identity) {
                Entry::Vacant(slot) => {
                    slot.insert(address);
                },
                Entry::Occupied(slot) if slot.get() != &address => {
                    return Err("distinct foreign targets share a callable identity");
                },
                Entry::Occupied(_) => {},
            }
        }
        Ok(self)
    }
}

/// Native spelling shared by the linker boundary check and emission. An
/// external declaration can refer to an implementation even when the source
/// spellings differ. Never let it bypass the callable ABI.
pub fn native_symbol(name: &str) -> std::borrow::Cow<'_, str> {
    use std::borrow::Cow;
    fn allowed(c: char) -> bool {
        c.is_ascii_alphanumeric() || matches!(c, '_' | '$')
    }
    if name.chars().all(allowed) {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(
            name.chars()
                .map(|c| if allowed(c) { c } else { '_' })
                .collect(),
        )
    }
}

/// Only a program may specialize a private callee's transport. Standalone
/// artifacts keep the callable ABI even when their labels are local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    Program,
    Artifact,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Use {
    Uncalled(Scope),
    DirectOnly(Scope),
    Callable,
    /// A root not yet accounted for by a stored address stays visible.
    Root,
    /// Entry, named export, foreign symbol or assembly relocation.
    Published,
}

/// One row per native body, derived during sealing. The same proof governs
/// transport, inter-unit visibility and whether a call can be evaluated.
#[derive(Debug, Default)]
pub(super) struct NativeCalls(Vec<Use>);

impl NativeCalls {
    pub(super) fn for_graph(
        graph: &ExecutableGraph,
        role: &JirRootKind,
        inputs: &NativeEmissionInputs,
    ) -> Self {
        Self(
            graph
                .functions()
                .map(|(key, function)| {
                    if key.stage != ExecutableStage::Runtime {
                        return Use::Published;
                    }
                    // A stored address or an alias needs an exact callable, not
                    // a second public symbol. Keep unknown root reasons visible.
                    if matches!(role, JirRootKind::Artifact)
                        && inputs.generated_declaration_names
                        && inputs.output_projection.target().physical()
                            != jai_semantic_model::Target::Wasm64
                        && matches!(
                            key.origin,
                            ExecutableBodyOrigin::Declaration { .. }
                                | ExecutableBodyOrigin::GeneratedInitializer { .. }
                                | ExecutableBodyOrigin::GeneratedLambda { .. }
                        )
                    {
                        return if graph.is_root(key) {
                            Use::Root
                        } else {
                            Use::Callable
                        };
                    }
                    if function
                        .signatures
                        .get(&function.signature)
                        .is_none_or(|sig| {
                            sig.calling_convention != ExecutableCallingConvention::Jai
                        })
                    {
                        return Use::Published;
                    }
                    if matches!(role, JirRootKind::Artifact) {
                        return if inputs.generated_declaration_names
                            && matches!(key.origin, ExecutableBodyOrigin::Declaration { .. })
                            && !graph.is_root(key)
                            && !function.flags.policy.is_no_call()
                        {
                            Use::Uncalled(Scope::Artifact)
                        } else {
                            Use::Published
                        };
                    }
                    if graph.is_root(key) {
                        // Generated entry points and other product roots can have
                        // uses outside the JIR edges. Require a known root reason.
                        if matches!(key.origin, ExecutableBodyOrigin::Declaration { .. }) {
                            Use::Root
                        } else {
                            Use::Published
                        }
                    } else if function.flags.policy.is_no_call() {
                        Use::Callable
                    } else {
                        Use::Uncalled(Scope::Program)
                    }
                })
                .collect(),
        )
    }

    pub(super) fn require_callable(&mut self, ordinal: usize) {
        let usage = &mut self.0[ordinal];
        *usage = match *usage {
            Use::Uncalled(scope) | Use::DirectOnly(scope) => match scope {
                Scope::Program => Use::Callable,
                Scope::Artifact => Use::Published,
            },
            used => used,
        };
    }

    fn has_candidates(&self) -> bool {
        self.0
            .iter()
            .any(|u| matches!(u, Use::Uncalled(_) | Use::Root))
    }

    pub(super) fn can_use_direct_abi(&self, ordinal: u32) -> bool {
        self.0.get(ordinal as usize) == Some(&Use::DirectOnly(Scope::Program))
    }

    pub(super) fn is_local(&self, ordinal: u32) -> bool {
        matches!(
            self.0.get(ordinal as usize),
            Some(Use::Uncalled(Scope::Program) | Use::DirectOnly(_) | Use::Callable)
        )
    }

    fn take_address(&mut self, graph: &ExecutableGraph, key: &ExecutableBodyKey) {
        if let Some(ordinal) = graph.ordinal(key) {
            let usage = &mut self.0[ordinal as usize];
            if *usage == Use::Root {
                *usage = Use::Callable;
            } else {
                self.require_callable(ordinal as usize);
            }
        }
    }

    fn publish(&mut self, graph: &ExecutableGraph, key: &ExecutableBodyKey) {
        if let Some(ordinal) = graph.ordinal(key) {
            self.0[ordinal as usize] = Use::Published;
        }
    }

    fn observe_edges(
        &mut self,
        graph: &ExecutableGraph,
        inputs: &NativeEmissionInputs,
        symbols: &jai_base::HashMap<std::borrow::Cow<'_, str>, &ExecutableBodyKey>,
        errors: &mut Vec<VerifyError>,
    ) {
        for edge in graph.procedure_uses() {
            let symbol = edge.symbol;
            let linked = symbols.get(&native_symbol(symbol)).copied();
            match edge.target {
                DirectCallTarget::Body(body) => {
                    if linked != Some(body) {
                        errors.push(graph_error_for_body(
                            edge.caller.clone(),
                            format!("native reference `{symbol}` does not name its selected body"),
                        ));
                    }
                    let ordinal = graph.ordinal(body).expect("admitted edge") as usize;
                    if edge.takes_address {
                        self.require_callable(ordinal);
                    } else if let Use::Uncalled(scope) = self.0[ordinal] {
                        self.0[ordinal] = Use::DirectOnly(scope);
                    }
                },
                DirectCallTarget::External | DirectCallTarget::Foreign(_) => {
                    if let Some(body) = linked {
                        self.publish(graph, body);
                    }
                },
            }
        }
        for key in graph.data_targets() {
            self.take_address(graph, key);
        }
        for name in inputs
            .foreign_addresses()
            .map(|address| address.symbol.as_str())
            .chain(graph.external_data().map(|(name, _)| name))
        {
            if let Some(key) = symbols.get(&native_symbol(name)) {
                self.publish(graph, key);
            }
        }
    }
}

pub(super) fn validate_native_inputs(
    graph: &ExecutableGraph,
    image: &FrozenSemanticImage,
    inputs: &mut NativeEmissionInputs,
    role: &JirRootKind,
    target: &TargetSpec,
    calls: &mut NativeCalls,
    errors: &mut Vec<VerifyError>,
) {
    if inputs.output_projection.target().semantic() != target {
        errors.push(graph_error(
            "native output projection belongs to a different target",
        ));
    }
    let graph_bodies = graph
        .functions()
        .map(|(key, _)| key)
        .collect::<BTreeSet<_>>();
    let named_bodies = inputs.emission_names.keys().collect::<BTreeSet<_>>();
    if graph_bodies != named_bodies {
        errors.push(graph_error(
            "native emission names must cover every executable body exactly",
        ));
    }
    let ordered_bodies = inputs.body_order.iter().collect::<BTreeSet<_>>();
    if ordered_bodies.len() != inputs.body_order.len() || ordered_bodies != graph_bodies {
        errors.push(graph_error(
            "native body order must select every executable body exactly once",
        ));
    }
    let mut emitted_symbols = jai_base::HashMap::default();
    for (key, name) in &inputs.emission_names {
        if name.is_empty() {
            errors.push(graph_error_for_body(
                key.clone(),
                "native emission symbol is empty",
            ));
        }
        if emitted_symbols.insert(native_symbol(name), key).is_some() {
            errors.push(graph_error(format!(
                "native emission symbol `{name}` is assigned to multiple bodies"
            )));
        }
    }

    // Type translation selects procedure defaults even if no instruction or
    // relocation ends up using them (notably the default Context callbacks).
    // These are address roots, not requests for a linker-visible definition.
    let static_bodies = std::mem::take(&mut inputs.static_bodies);
    if matches!(role, JirRootKind::Artifact) && inputs.generated_declaration_names {
        for key in static_bodies {
            calls.take_address(graph, &key);
        }
    }
    for key in &inputs.check_hooks {
        if !graph.is_root(key)
            || inputs
                .emission_names
                .get(key)
                .and_then(|name| jai_semantic_model::CheckHook::from_symbol(name))
                .is_none()
        {
            errors.push(graph_error_for_body(
                key.clone(),
                "native check provider is not a named executable hook root",
            ));
        } else if let Some(ordinal) = graph.ordinal(key) {
            // Even a C hook in a standalone object is private behind any
            // explicit aliases. A direct export or entry still wins below.
            calls.0[ordinal as usize] = Use::Callable;
        }
    }
    if let JirRootKind::Program { entry } = role {
        calls.publish(graph, entry);
    }
    let mut exports = BTreeSet::new();
    for export in &inputs.exports {
        if inputs.emission_names.get(&export.body) == Some(&export.exported_symbol)
            || (!inputs.check_hooks.contains(&export.body)
                && !matches!(role, JirRootKind::Artifact))
        {
            calls.publish(graph, &export.body);
        } else {
            // Never undo a direct export, regardless of alias order.
            calls.take_address(graph, &export.body);
        }
        if !graph.is_root(&export.body) {
            errors.push(graph_error_for_body(
                export.body.clone(),
                "native procedure export is not an exact executable root",
            ));
        }
        if !inputs.emission_names.contains_key(&export.body) {
            errors.push(graph_error_for_body(
                export.body.clone(),
                "native procedure export has no emitted body name",
            ));
        }
        if export.exported_symbol.is_empty() {
            errors.push(graph_error_for_body(
                export.body.clone(),
                "native procedure export symbol is empty",
            ));
        }
        if !exports.insert(&export.exported_symbol) {
            errors.push(graph_error(format!(
                "native procedure export symbol `{}` is duplicated",
                export.exported_symbol
            )));
        }
    }
    let mut exported_storage = BTreeSet::new();
    for export in &inputs.global_exports {
        exported_storage.insert(&export.storage_symbol);
        if export.exported_symbol.is_empty() || export.exported_symbol.contains('\0') {
            errors.push(graph_error("invalid native global export symbol"));
        }
        if emitted_symbols.contains_key(&native_symbol(&export.exported_symbol)) {
            errors.push(graph_error(format!(
                "native global export `{}` collides with an emitted procedure",
                export.exported_symbol
            )));
        }
        if !exports.insert(&export.exported_symbol) {
            errors.push(graph_error(format!(
                "native export symbol `{}` is duplicated",
                export.exported_symbol
            )));
        }
    }

    let mut function_relocations = BTreeSet::<NativeDataSite>::new();
    // Lowering a nominal type also translates its defaults. A default that was
    // overridden at every use must not introduce a linker input.
    let has_candidates = calls.has_candidates();
    if has_candidates || !inputs.external_callables.is_empty() {
        let mut candidates = std::mem::take(&mut inputs.external_callables);
        for (_, callable, ty) in native_callable_constants(
            graph.functions().map(|(_, function)| function),
            image.constants(),
        ) {
            if has_candidates {
                let key = ExecutableBodyKey::from_callable_identity(
                    callable,
                    image.universe_id(),
                    ExecutableStage::Runtime,
                );
                calls.take_address(graph, &key);
            }
            if let Some((id, address)) = candidates.remove_entry(callable) {
                if !matches!(
                    &callable.origin,
                    jai_semantic_model::ExecutableCallableOrigin::Declaration { provider, .. }
                        if *provider == address.provider
                ) || address.symbol.is_empty()
                {
                    errors.push(graph_error(
                        "foreign callable constant disagrees with its selected provider",
                    ));
                }
                inputs.external_callables.insert(id, address);
            }
            if let Some(address) = inputs.external_callable(callable)
                && ty.is_some_and(|ty| !external_signature_matches(image, ty, &address.signature))
            {
                errors.push(graph_error(
                    "foreign callable constant disagrees with its selected signature",
                ));
            }
        }
    }
    if errors.is_empty() {
        calls.observe_edges(graph, inputs, &emitted_symbols, errors);
        if let Some(named) = &mut inputs.named_storage {
            named.extend(
                graph
                    .external_data()
                    .map(|(name, _)| native_symbol(name).into_owned()),
            );
        }
    }
    let mut allocations = jai_base::HashMap::default();
    if let Some(data_image) = &inputs.data_image {
        allocations = data_image
            .validated_allocations(target.pointer_size(), |symbol| {
                inputs.opaque_globals.contains_key(symbol)
            })
            .unwrap_or_else(|error| {
                errors.push(graph_error(format!(
                    "native data image is malformed: {error}"
                )));
                // Preserve first-match diagnostics even for duplicate symbols.
                data_image
                    .allocations
                    .iter()
                    .rev()
                    .map(|a| (a.symbol.as_str(), a))
                    .collect()
            });
        let mut layouts = LayoutStore::new();
        for root in &data_image.roots {
            exported_storage.remove(&root.symbol);
            if image.get_type(root.ty).is_none() {
                errors.push(graph_error(format!(
                    "native data image root `{}` has unauthorized type {}",
                    root.symbol, root.ty.0
                )));
                continue;
            }
            let Some(allocation) = allocations.get(root.symbol.as_str()) else {
                continue;
            };
            let layout = layouts.layout_of(image.types(), image.aggregates(), root.ty, target);
            match layout {
                Ok(layout_id) => match layouts.get(layout_id) {
                    Some(layout) if layout.allocation_size() == allocation.size => {}
                    Some(layout) => errors.push(graph_error(format!(
                        "native data image root `{}` has allocation size {} for type {}, expected {} (ABI size {})",
                        root.symbol, allocation.size, root.ty.0, layout.allocation_size(), layout.size
                    ))),
                    None => errors.push(graph_error(format!(
                        "native data image root `{}` has no target layout",
                        root.symbol
                    ))),
                },
                Err(error) => errors.push(graph_error(format!(
                    "native data image root `{}` cannot be laid out: {error:?}",
                    root.symbol
                ))),
            }
        }
    }
    for missing in exported_storage {
        errors.push(graph_error(format!(
            "native global export source `{missing}` is not a data image root"
        )));
    }
    let pointer_size = usize::try_from(target.pointer_size()).ok();
    for (name, flags) in &inputs.compiler_sections {
        if !flags.supports_section(name, target.object_format()) {
            errors.push(graph_error(format!(
                "Compiler section `{name}` cannot be emitted on {}",
                target.name()
            )));
        }
    }
    for (symbol, global) in &inputs.opaque_globals {
        if let jai_semantic_model::NativeDataPlacement::Segment { name, section } =
            &global.placement
            && inputs.compiler_sections.get(name) != Some(section)
        {
            errors.push(graph_error(format!("Compiler global `{symbol}` lacks its declared section `{name}` with matching permissions")));
        }
        if global.alignment == 0
            || !global.alignment.is_power_of_two()
            || if global.placement.section().is_zero_fill() {
                !global.bytes.is_empty() || !global.relocations.is_empty()
            } else {
                global.logical_size > global.bytes.len() as u64
            }
        {
            errors.push(graph_error(format!(
                "Compiler global `{symbol}` has an invalid alignment or logical size"
            )));
        }
        let mut extents = Vec::new();
        for relocation in &global.relocations {
            let Some((start, end)) = usize::try_from(relocation.offset)
                .ok()
                .zip(pointer_size)
                .and_then(|(offset, size)| offset.checked_add(size).map(|end| (offset, end)))
                .filter(|(_, end)| *end <= global.bytes.len())
            else {
                errors.push(graph_error(format!(
                    "Compiler global `{symbol}` has a relocation outside its allocation"
                )));
                continue;
            };
            if global.bytes[start..end].iter().any(|byte| *byte != 0) {
                errors.push(graph_error(format!(
                    "Compiler global `{symbol}` relocation at {} contains process data",
                    relocation.offset
                )));
            }
            if let jai_semantic_model::DataImageRelocationTarget::Allocation(target) =
                &relocation.target
                && !allocations.contains_key(target.as_str())
                && !inputs.opaque_globals.contains_key(target)
            {
                errors.push(graph_error(format!(
                    "Compiler global `{symbol}` relocation names missing allocation `{target}`"
                )));
            }
            extents.push((relocation.offset, end as u64));
        }
        extents.sort_unstable();
        for pair in extents.windows(2) {
            if pair[1].0 < pair[0].1 {
                errors.push(graph_error(format!(
                    "Compiler global `{symbol}` relocations overlap at {} and {}",
                    pair[0].0, pair[1].0
                )));
            }
        }
    }
    for (site, relocation) in
        native_data_relocations(inputs.data_image.as_ref(), &inputs.opaque_globals)
    {
        let jai_semantic_model::DataImageRelocationTarget::Function(symbol) = &relocation.target
        else {
            if relocation.callable.is_some() || relocation.callable_signature.is_some() {
                errors.push(graph_error(format!(
                    "native allocation relocation {site} carries callable provenance"
                )));
            }
            continue;
        };
        function_relocations.insert(site.clone());
        let Some(callable) = relocation.callable.as_ref() else {
            errors.push(graph_error(format!(
                "native function relocation {site} has no source-owned callable identity"
            )));
            continue;
        };
        if let Some(signature) = relocation.callable_signature
            && !matches!(image.get_type(signature), Some(Type::Procedure { .. }))
        {
            errors.push(graph_error(format!(
                "native function relocation {site} has a non-procedure callable signature"
            )));
        }
        let Some(target) = inputs.function_relocations.get(&site) else {
            errors.push(graph_error(format!(
                "native function relocation {site} for `{symbol}` has no exact callable binding"
            )));
            continue;
        };
        match target {
            NativeFunctionTarget::Body(key) => {
                // Only an assembly directive needs a spelling LLVM cannot
                // otherwise see. Ordinary LLVM initializers keep an address.
                let assembly = match &site {
                    NativeDataSite::ImageRelocation { .. } => false,
                    NativeDataSite::CompilerGlobalRelocation { symbol, .. } => {
                        let placement = &inputs.opaque_globals[symbol].placement;
                        placement.segment_name().is_some_and(|name| {
                            !matches!(
                                placement
                                    .section()
                                    .section_emission(name, image.target().object_format()),
                                Some(jai_semantic_model::NativeSectionEmission::IrGlobal)
                            )
                        })
                    },
                };
                if assembly {
                    calls.publish(graph, key);
                } else {
                    calls.take_address(graph, key);
                }
                if key.stage != ExecutableStage::Runtime
                    || !graph.is_root(key)
                    || graph.function(key).is_none()
                {
                    errors.push(graph_error_for_body(
                        key.clone(),
                        format!(
                            "native function relocation {site} is not bound to an exact Runtime root"
                        ),
                    ));
                }
                if key.callable_identity().as_ref() != Some(callable) {
                    errors.push(graph_error_for_body(
                        key.clone(),
                        format!(
                            "native function relocation {site} is bound to a different callable identity"
                        ),
                    ));
                }
                if !inputs.emission_names.contains_key(key) {
                    errors.push(graph_error_for_body(
                        key.clone(),
                        format!("native function relocation {site} has no emitted body name"),
                    ));
                }
                if let Some(signature_type) = relocation.callable_signature
                    && !graph
                        .function(key)
                        .and_then(|function| function.signatures.get(&function.signature))
                        .is_some_and(|signature| {
                            external_signature_matches(image, signature_type, signature)
                        })
                {
                    errors.push(graph_error_for_body(
                        key.clone(),
                        format!(
                            "native function relocation {site} has a mismatched callable signature"
                        ),
                    ));
                }
            },
            NativeFunctionTarget::External(address) => {
                let signature_matches = relocation.callable_signature.is_some_and(|signature| {
                    external_signature_matches(image, signature, &address.signature)
                });
                if !signature_matches {
                    errors.push(graph_error(format!(
                        "native function relocation {site} has no matching admitted external signature"
                    )));
                }
                if address.symbol != *symbol {
                    errors.push(graph_error(format!(
                        "native function relocation {site} names `{symbol}` but its provider binding names `{}`",
                        address.symbol
                    )));
                }
                if !matches!(
                    &callable.origin,
                    jai_semantic_model::ExecutableCallableOrigin::Declaration {
                        provider,
                        ..
                    } if *provider == address.provider
                ) {
                    errors.push(graph_error(format!(
                        "native function relocation {site} has an external binding from a different provider"
                    )));
                }
                if address.symbol.is_empty() {
                    errors.push(graph_error(format!(
                        "native function relocation {site} has an empty external symbol"
                    )));
                }
            },
        }
    }
    for site in inputs.function_relocations.keys() {
        if !function_relocations.contains(site) {
            errors.push(graph_error(format!(
                "native callable binding {site} does not name a function relocation occurrence"
            )));
        }
    }
    let mut external_symbols = BTreeMap::new();
    for address in inputs.foreign_addresses() {
        if external_symbols
            .insert(address.symbol.as_str(), &address.signature)
            .is_some_and(|previous| previous != &address.signature)
        {
            errors.push(graph_error(format!(
                "external data symbol `{}` has conflicting signatures",
                address.symbol
            )));
        }
    }
    if !external_symbols.is_empty() {
        for edge in graph.external_instructions() {
            if let Some(&expected) = external_symbols.get(edge.symbol)
                && edge.signature != Some(expected)
            {
                errors.push(graph_error_for_body(edge.caller.clone(), format!("external call at {:?} disagrees with the retained data callable signature for `{}`", edge.instruction, edge.symbol)));
            }
        }
    }
}

pub(super) fn external_signature_matches(
    image: &FrozenSemanticImage,
    signature_type: TypeId,
    signature: &jai_semantic_model::ExecutableSignature,
) -> bool {
    let Some(
        procedure @ Type::Procedure {
            returns,
            calling_convention,
            context,
            ..
        },
    ) = image.get_type(signature_type)
    else {
        return false;
    };
    let Some((variadic, parameters)) = procedure.runtime_parameters(|ty| image.types().find(ty))
    else {
        return false;
    };
    let convention_matches = match calling_convention {
        jai_semantic_model::CallingConvention::Jai => {
            signature.calling_convention == jai_semantic_model::ExecutableCallingConvention::Jai
        },
        jai_semantic_model::CallingConvention::C => matches!(
            signature.calling_convention,
            jai_semantic_model::ExecutableCallingConvention::C
                | jai_semantic_model::ExecutableCallingConvention::CxxNonPod
        ),
    };

    convention_matches
        && parameters
            .map(|slot| slot.resolve(|ty| image.types().find(ty)))
            .eq(signature.parameters.iter().copied().map(Some))
        && returns == &signature.returns
        && *context == signature.has_context()
        && signature.context_type.is_some() == *context
        && variadic == signature.variadic
        && !signature.compile_time_only
        && signature
            .parameters
            .iter()
            .chain(&signature.returns)
            .chain(signature.context_type.iter())
            .all(|ty| image.get_type(*ty).is_some())
}
