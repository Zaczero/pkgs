use super::*;

impl DescriptorInitializers {
    fn seal(
        image: &FrozenSemanticImage,
        globals: &jai_semantic_model::DataImage,
        owner: Arc<jai_semantic_model::DataImage>,
        declarations: Vec<(u32, TypeId)>,
        foreign: Vec<SelectedForeignUse>,
    ) -> Result<Self, Vec<VerifyError>> {
        let invalid = || vec![graph_error("invalid CTFE descriptor initializer owner")];
        let index = owner
            .storage_index()
            .map_err(|error| vec![graph_error(error)])?;
        index
            .checked_relocations(image.target().pointer_size(), |_| false)
            .map_err(|error| vec![graph_error(error)])?;
        let global = globals
            .storage_index()
            .map_err(|error| vec![graph_error(error)])?;
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let mut arrays = jai_base::HashMap::default();
        if !image.execution_type_infos().is_some_and(|store| {
            store.iter().any(|info| {
                index.root(&info.id.image_symbol()).is_some()
                    && image
                        .get_type_info(image.execution_owner(), info.id)
                        .is_some()
            })
        }) {
            return Err(invalid());
        }
        for (site, ty) in declarations {
            let name = ctfe_literal_symbol(image.execution_owner(), site);
            let root = index.root(&name).ok_or_else(invalid)?;
            let allocation = index.root_allocation(&name).ok_or_else(invalid)?;
            // No second definition, even when its size, type or bytes agree.
            if global.root(&name).is_some()
                || global.allocation(&name).is_some()
                || root.ty != ty
                || root.one_past
                || root.offset != allocation.offset
                || allocation.symbol != name
                || allocation.origin != jai_semantic_model::DataImageAllocationOrigin::ImageOwned
                || !matches!(image.get_type(ty), Some(Type::FixedArray { .. }))
            {
                return Err(invalid());
            }
            let id = layouts
                .layout_of(image.types(), image.aggregates(), ty, image.target())
                .map_err(|_| invalid())?;
            let layout = layouts.get(id).ok_or_else(invalid)?;
            if layout.allocation_size() != allocation.size
                || layout.align > allocation.align
                || arrays.insert(name, layout.size).is_some()
            {
                return Err(invalid());
            }
        }
        if arrays.is_empty() && foreign.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            image: owner,
            foreign,
            arrays,
        })
    }
}

impl CtfeResultUse {
    fn admits(self, signature: &ExecutableSignature, image: &FrozenSemanticImage) -> bool {
        use jai_semantic_model::PrimitiveType;
        if signature.has_context()
            || signature.variadic
            || signature.calling_convention != ExecutableCallingConvention::Jai
        {
            return false;
        }
        match self {
            Self::Run => signature.parameters.is_empty(),
            Self::Modify => {
                let [status, reason, bindings @ ..] = signature.returns.as_slice() else {
                    return false;
                };
                matches!(
                    image.get_type(*status),
                    Some(Type::Primitive(PrimitiveType::Bool))
                ) && matches!(
                    image.get_type(*reason),
                    Some(Type::Primitive(PrimitiveType::String))
                ) && bindings == signature.parameters
            },
        }
    }
}

impl CertifiedJirProgram {
    /// Qualify a genuine callable definition without executing it or inventing
    /// a wrapper body. The ordinary Program entry is the selected body itself.
    pub fn seal_callable_value(
        graph: ExecutableGraph,
        image: FrozenSemanticImage,
        root: CallableValueRoot,
        identity: JirCertificationIdentity,
    ) -> Result<Self, Vec<VerifyError>> {
        let error = |message: String| vec![graph_error_for_body(root.body.clone(), message)];
        let Some(actual) = root.body.callable_identity() else {
            return Err(error("callable value root has no source identity".into()));
        };
        let specialization_matches = match (&root.callable.specialization, &actual.specialization) {
            (Some(wanted), Some(actual)) => {
                wanted.substitution == actual.substitution
                    && wanted.specialization == actual.specialization
                    && wanted
                        .body_bindings
                        .as_ref()
                        .is_none_or(|bindings| actual.body_bindings.as_ref() == Some(bindings))
                    && wanted
                        .body_version
                        .as_ref()
                        .is_none_or(|version| actual.body_version.as_ref() == Some(version))
            },
            (None, Some(actual)) => {
                actual.substitution.iter().next().is_none() && actual.specialization.is_empty()
            },
            (Some(wanted), None) => {
                wanted.substitution.iter().next().is_none()
                    && wanted.specialization.is_empty()
                    && wanted.body_bindings.is_none()
                    && wanted.body_version.is_none()
            },
            (None, None) => true,
        };
        if root.callable.origin != actual.origin || !specialization_matches {
            return Err(error(
                "callable value selects another source or specialization".into(),
            ));
        }
        if root.body.stage != ExecutableStage::CompileTime
            || !graph.is_root(&root.body)
            || graph
                .function(&root.body)
                .is_none_or(|body| body.signatures.get(&body.signature) != Some(&root.signature))
        {
            return Err(error(
                "callable value selects another graph root, stage or signature".into(),
            ));
        }
        if !image.matches_callable_signature(root.source_type, &image, &root.signature) {
            return Err(error(
                "callable value's source type has another executable signature".into(),
            ));
        }
        let mut program = Self::seal(
            graph,
            image,
            JirRootKind::Program {
                entry: root.body.clone(),
            },
            identity,
            JirCapabilitySet::compile_time_vm(),
            None,
        )?;
        if program
            .callable_targets
            .get(&root.callable)
            .is_some_and(|body| body != &root.body)
        {
            return Err(error(
                "callable value already selects another certified body".into(),
            ));
        }
        program.callable_targets.insert(root.callable, root.body);
        Ok(program)
    }

    /// Seal global initializer dependencies with their original immutable
    /// images. Only selected descriptor arrays enter the writable symbol table.
    pub fn seal_ctfe_with_globals(
        graph: ExecutableGraph,
        image: FrozenSemanticImage,
        root_kind: JirRootKind,
        identity: JirCertificationIdentity,
        images: CtfeGlobalImages,
        providers: &rustc_hash::FxHashMap<
            jai_semantic_model::ExecutableCallableIdentity,
            Arc<jai_semantic_model::SelectedForeignProvider>,
        >,
        jobs: std::num::NonZeroU8,
    ) -> Result<Self, Vec<VerifyError>> {
        let mut program = Self::seal_with_jobs(
            graph,
            image,
            root_kind,
            identity,
            JirCapabilitySet::compile_time_vm(),
            None,
            jobs,
        )?;
        if !matches!(&program.root_kind, JirRootKind::Program { entry } if entry.stage == ExecutableStage::CompileTime)
        {
            return Err(vec![graph_error("CTFE initializers require a CTFE entry")]);
        }
        let image = program.image();
        let CtfeGlobalImages {
            globals: data,
            descriptors,
        } = images;
        let descriptors = descriptors
            .map(
                |CtfeDescriptorImage {
                     image: owner,
                     arrays: declarations,
                 }| {
                    let foreign = program.select_image_foreign(&owner, providers, |offset| {
                        ForeignUseSite::Descriptor { offset }
                    })?;
                    DescriptorInitializers::seal(image, &data, owner, declarations, foreign)
                },
            )
            .transpose()?;
        let global_foreign = program
            .select_image_foreign(&data, providers, |offset| ForeignUseSite::Global { offset })?;
        if descriptors.is_some() || !global_foreign.is_empty() {
            program.ctfe_globals = Some(Box::new(CtfeGlobals {
                data,
                foreign: global_foreign,
                descriptors,
            }));
        }
        Ok(program)
    }

    fn select_image_foreign(
        &self,
        data: &jai_semantic_model::DataImage,
        providers: &rustc_hash::FxHashMap<
            jai_semantic_model::ExecutableCallableIdentity,
            Arc<jai_semantic_model::SelectedForeignProvider>,
        >,
        site: impl Fn(u64) -> ForeignUseSite,
    ) -> Result<Vec<SelectedForeignUse>, Vec<VerifyError>> {
        let image = self.image();
        let mut selected = Vec::new();
        let mut offsets = BTreeSet::new();
        for relocation in &data.relocations {
            let Some(provider) = relocation
                .callable
                .as_ref()
                .and_then(|id| providers.get(id))
            else {
                continue;
            };
            let callable = provider.callable_identity();
            let Some(signature) = relocation.callable_signature else {
                return Err(vec![graph_error(
                    "foreign initializer has no original signature",
                )]);
            };
            if provider.symbol().is_empty()
                || provider.universe() != image.universe_id()
                || provider.library().universe() != image.universe_id()
                || Some(&callable) != relocation.callable.as_ref()
                || self.callable_targets.contains_key(&callable)
                || !matches!(&relocation.target, jai_semantic_model::DataImageRelocationTarget::Function(name) if name.as_str() == provider.symbol().as_ref())
                || relocation.addend != 0
                || !offsets.insert(relocation.offset)
                || !native_inputs::external_signature_matches(
                    image,
                    signature,
                    provider.signature(),
                )
            {
                return Err(vec![graph_error(
                    "foreign initializer disagrees with its selected declaration and ABI",
                )]);
            }
            selected.push(SelectedForeignUse::new(
                site(relocation.offset),
                provider.bind_reference(),
                None,
            ));
        }
        Ok(selected)
    }

    /// Seal one exact execution or native-output root set against independently
    /// retained semantic identity.
    pub fn seal(
        graph: ExecutableGraph,
        image: FrozenSemanticImage,
        root_kind: JirRootKind,
        identity: JirCertificationIdentity,
        capabilities: JirCapabilitySet,
        native_inputs: Option<NativeEmissionInputs>,
    ) -> Result<Self, Vec<VerifyError>> {
        Self::seal_with_jobs(
            graph,
            image,
            root_kind,
            identity,
            capabilities,
            native_inputs,
            std::num::NonZeroU8::MIN,
        )
    }

    /// Seal with at most `jobs` concurrent verifiers. Error order is the same
    /// as serial certification, independent of which verifier finishes first.
    pub fn seal_with_jobs(
        mut graph: ExecutableGraph,
        image: FrozenSemanticImage,
        root_kind: JirRootKind,
        identity: JirCertificationIdentity,
        capabilities: JirCapabilitySet,
        mut native_inputs: Option<NativeEmissionInputs>,
        jobs: std::num::NonZeroU8,
    ) -> Result<Self, Vec<VerifyError>> {
        let mut errors = Vec::new();
        if let Err(graph_errors) = graph.admit() {
            errors.extend(
                graph_errors
                    .into_iter()
                    .map(|error| graph_error(error.to_string())),
            );
        }

        if let Err(error) = image.validate_identity(
            identity.universe,
            &identity.target,
            identity.execution_owner,
        ) {
            errors.push(graph_error(format!(
                "frozen semantic image does not match executable program: {error}"
            )));
        }

        let stage = match &root_kind {
            JirRootKind::Program { entry } => {
                if entry.universe != identity.universe {
                    errors.push(graph_error_for_body(
                        entry.clone(),
                        "program entry belongs to a different semantic universe",
                    ));
                }
                if graph.function(entry).is_none() {
                    errors.push(graph_error_for_body(
                        entry.clone(),
                        "executable program entry body is missing",
                    ));
                } else if !graph.is_root(entry) {
                    errors.push(graph_error_for_body(
                        entry.clone(),
                        "executable program entry is not a graph root",
                    ));
                }
                Some(entry.stage)
            },
            JirRootKind::Artifact => {
                if !capabilities.contains(JirCapability::NativeOutput)
                    || !capabilities.contains(JirCapability::Runtime)
                    || !capabilities.contains(JirCapability::Llvm)
                {
                    errors.push(graph_error(
                        "native artifact requires Runtime, NativeOutput, and a native executor",
                    ));
                }
                if native_inputs.is_none() {
                    errors.push(graph_error(
                        "native artifact is missing its sealed emission inputs",
                    ));
                }
                Some(ExecutableStage::Runtime)
            },
        };
        // NativeOutput also authorizes compiler services called by the VM.
        // Backend emission inputs belong to native executors, not those services.
        let native_executor = capabilities.contains(JirCapability::Llvm);
        if native_executor != native_inputs.is_some() {
            errors.push(graph_error(
                "native emission inputs must be present exactly when a native executor is admitted",
            ));
        }
        if native_inputs.is_some()
            && (!capabilities.contains(JirCapability::Runtime)
                || !capabilities.contains(JirCapability::Llvm)
                || stage != Some(ExecutableStage::Runtime))
        {
            errors.push(graph_error(
                "native emission inputs require a Runtime program and a native executor",
            ));
        }
        if native_inputs.as_ref().is_some_and(|inputs| {
            inputs.data_image.is_some()
                || !inputs.opaque_globals.is_empty()
                || !inputs.compiler_sections.is_empty()
        }) && !capabilities.contains(JirCapability::DataImage)
        {
            errors.push(graph_error(
                "native data inputs require the DataImage capability",
            ));
        }

        let mut calls = native_inputs
            .as_ref()
            .map(|inputs| native_inputs::NativeCalls::for_graph(&graph, &root_kind, inputs));
        for (ordinal, (key, function)) in graph.functions().enumerate() {
            if key.universe != identity.universe {
                errors.push(graph_error_for_body(
                    key.clone(),
                    "executable body belongs to a different semantic universe",
                ));
            }
            if Some(key.stage) != stage {
                errors.push(graph_error_for_body(
                    key.clone(),
                    "executable body stage does not match its sealed root role",
                ));
            }
            if let Some(usage) = function.flags.ctfe_result_use
                && (key.stage != ExecutableStage::CompileTime
                    || !graph.is_root(key)
                    || !function
                        .signatures
                        .get(&function.signature)
                        .is_some_and(|signature| usage.admits(signature, &image)))
            {
                errors.push(graph_error_for_body(
                    key.clone(),
                    "invalid compile-time result consumer or entry signature",
                ));
            }
            for instruction in &function.instructions {
                if matches!(instruction.kind, InstructionKind::RawBytes { .. })
                    && let Some(calls) = &mut calls
                {
                    // Read the instructions, not the unverified producer's effect cache.
                    calls.require_callable(ordinal);
                }
                let crate::InstructionKind::CompileTime(crate::CompileTimeOp::RuntimeService {
                    witness,
                    ..
                }) = &instruction.kind
                else {
                    continue;
                };
                if key.stage != ExecutableStage::CompileTime
                    || key.universe != witness.universe()
                    || witness.target() != image.target()
                    || function.signatures.get(&function.signature) != Some(witness.signature())
                    || !matches!(
                        key.origin,
                        crate::ExecutableBodyOrigin::Declaration {
                            provider,
                            body_slot: _,
                            body_fingerprint,
                        } if provider == witness.provider()
                            && body_fingerprint == provider.declaration_fingerprint
                    )
                {
                    errors.push(graph_error_for_body(
                        key.clone(),
                        "runtime-service operation does not belong to its admitted source adapter",
                    ));
                    continue;
                }

                let mut layouts = jai_semantic_model::LayoutStore::new();
                for (types, admitted) in [
                    (
                        witness.signature().parameters.as_slice(),
                        witness.argument_layouts(),
                    ),
                    (
                        witness.signature().returns.as_slice(),
                        witness.result_layouts(),
                    ),
                ] {
                    let valid = types.len() == admitted.len()
                        && types.iter().zip(admitted).all(|(ty, admitted)| {
                            layouts
                                .layout_of(image.types(), image.aggregates(), *ty, image.target())
                                .ok()
                                .and_then(|id| layouts.get(id))
                                .is_some_and(|layout| {
                                    layout.size == admitted.size && layout.align == admitted.align
                                })
                        });
                    if !valid {
                        errors.push(graph_error_for_body(
                            key.clone(),
                            "runtime-service source layouts do not match the immutable semantic image",
                        ));
                    }
                }
            }
        }

        for (caller, reference) in graph.certified_data_references() {
            if !reference
                .program()
                .image()
                .target()
                .same_semantics(&identity.target)
            {
                errors.push(graph_error_for_body(
                    caller.clone(),
                    "data callable belongs to a different execution target",
                ));
            }
            if !reference
                .program()
                .capabilities()
                .contains(JirCapability::Vm)
            {
                errors.push(graph_error_for_body(
                    caller.clone(),
                    "data callable has no certified VM executor",
                ));
            }
        }

        let mut calls = calls.unwrap_or_default();
        if let Some(native_inputs) = &mut native_inputs {
            validate_native_inputs(
                &graph,
                &image,
                native_inputs,
                &root_kind,
                &identity.target,
                &mut calls,
                &mut errors,
            );
        }
        let mut classifier =
            jai_abi::AbiClassifier::new(image.types(), image.aggregates(), *image.target());
        if let Some(native_inputs) = &mut native_inputs {
            for (index, target) in &native_inputs.function_relocations {
                let NativeFunctionTarget::External(address) = target else {
                    continue;
                };
                match derive_external_abi_plan(&mut classifier, &address.signature, &[]) {
                    Ok(plan) => {
                        native_inputs.external_abi_plans.insert(index.clone(), plan);
                    },
                    Err(error) => errors.push(graph_error(format!(
                        "native external relocation {index} has no valid ABI plan: {error:?}"
                    ))),
                }
            }
        }

        if graph.functions().next().is_none() && matches!(&root_kind, JirRootKind::Program { .. }) {
            errors.push(graph_error("executable program has no body"));
        }

        let mut callable_targets = BTreeMap::new();
        for (key, _) in graph.functions() {
            if let Some(identity) = key.callable_identity()
                && let Some(existing) = callable_targets.insert(identity.clone(), key.clone())
                && existing != *key
            {
                errors.push(graph_error_for_body(
                    key.clone(),
                    format!(
                        "callable identity {identity:?} resolves to multiple executable bodies"
                    ),
                ));
            }
        }

        if !errors.is_empty() {
            return Err(errors);
        }

        // An indirect call selects its actual procedure value at execution.
        // A root's binding cannot specialize a shared helper's call site.
        let effects = EffectSummary::for_executable_graph(&graph);
        let environment = TypedConstantEnvironment::from_frozen(&image);
        environment.verify_executable_bodies(&graph, capabilities, &effects, jobs)?;
        let abi_plans = derive_abi_plans(&graph, &calls, &mut classifier)?;
        let selected_foreign_uses = derive_selected_foreign_uses(&graph)?;

        Ok(Self {
            graph,
            image,
            incarnation: JirProgramIncarnation::fresh(),
            root_kind,
            callable_targets,
            capabilities,
            effects,
            abi_plans,
            selected_foreign_uses,
            ctfe_globals: None,
            native_calls: calls,
            native_inputs,
        })
    }
}

impl FrozenSemanticImage {
    /// Check a source procedure type against a body's actual ABI. The two
    /// images own their local type numbers; this grants no access to the body.
    pub fn matches_callable_signature(
        &self,
        source_type: jai_semantic_model::TypeId,
        executable: &Self,
        signature: &jai_semantic_model::ExecutableSignature,
    ) -> bool {
        let same_type = |source, actual| {
            crate::CallableTypes::Frozen(self).matches(
                source,
                crate::CallableTypes::Frozen(executable),
                actual,
            )
        };
        self.target().same_semantics(executable.target())
            && self.records().type_record(source_type).is_some_and(|ty| {
                let jai_semantic_model::Type::Procedure {
                    returns,
                    calling_convention,
                    context,
                    ..
                } = ty.as_ref()
                else {
                    return false;
                };
                let convention = match calling_convention {
                    jai_semantic_model::CallingConvention::Jai => {
                        jai_semantic_model::ExecutableCallingConvention::Jai
                    }
                    jai_semantic_model::CallingConvention::C => {
                        jai_semantic_model::ExecutableCallingConvention::C
                    }
                };
                let Some((variadic, mut runtime)) = ty.runtime_parameters(|ty| self.types().find(ty)) else {
                    return false;
                };
                let parameters_match = signature.parameters.iter().all(|&actual| {
                    match runtime.next() {
                        Some(jai_semantic_model::RuntimeParameter::Value(source)) => same_type(source, actual),
                        Some(jai_semantic_model::RuntimeParameter::Pack { element }) => {
                            executable.records().type_record(actual).is_some_and(|ty| {
                                matches!(ty.as_ref(), Type::ArrayView { element: actual } if same_type(element, *actual))
                            })
                        }
                        None => false,
                    }
                }) && runtime.next().is_none();
                parameters_match
                    && returns.len() == signature.returns.len()
                    && returns
                        .iter()
                        .zip(&signature.returns)
                        .all(|(&source, &actual)| same_type(source, actual))
                    && convention == signature.calling_convention
                    && signature.has_context()
                        == (*context
                            && convention == jai_semantic_model::ExecutableCallingConvention::Jai)
                    && signature.variadic == variadic
            })
    }
}
