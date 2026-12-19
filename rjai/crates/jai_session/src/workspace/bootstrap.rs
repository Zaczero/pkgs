//! Compiler-owned target bindings and module parameters. The runtime receives
//! build intent, while ordinary modules evaluate their authored defaults.

use jai_check::{ConstExpressionInput, UsingFilter, check_const_expression};
use jai_core::DiagSink;
use jai_intern::ConstView;
use jai_ir::SyntaxExpressionRef;
use jai_semantic_model::RuntimeDefinitionValue;

use super::*;

pub(super) struct ModuleExpression {
    expression: SyntaxExpressionRef,
    scope: ScopeId,
    header: parameters::FormalType,
}

pub(super) enum Binding {
    StaticReceiver(jai_check::RuntimeReceiver),
    ConstantProjection(std::sync::Arc<jai_check::body::ConstantProjection>),
    GlobalField(jai_check::GlobalField),
    TargetTag {
        nominal: NominalId,
        member: SymId,
    },
    Constant(ConstId, TypeId, Option<u16>),
    Callback(ConstId, TypeId, jai_check::CallInterface),
    Alias(jai_check::TypeAnnotation),
    Overloads(std::sync::Arc<[jai_check::LookupHit]>),
    Module(ModuleInstanceId),
    Forward(jai_check::RequestedConstant),
    DependentConstant(ConstId, TypeId, Option<jai_check::ParameterInterface>),
    Runtime(RuntimeDefinition),
    Expression(ModuleExpression),
    Actual {
        import: FacetKey,
        program: Option<FileId>,
        input: ModuleExpression,
    },
    ProgramParameter {
        file: FileId,
        default: Option<ModuleExpression>,
    },
    Missing,
}

impl Binding {
    pub(super) fn parameter(
        world: &Workspace,
        scope: ScopeId,
        value: ConstId,
        ty: TypeId,
        interface: Option<jai_check::ParameterInterface>,
    ) -> Self {
        match interface {
            Some(source) => Self::Callback(value, ty, source.bind(world, scope, ty)),
            None => Self::Constant(value, ty, None),
        }
    }
}

impl From<jai_check::body::CapturedConstant> for Binding {
    fn from(value: jai_check::body::CapturedConstant) -> Self {
        use jai_check::body::CapturedConstant;
        match value {
            CapturedConstant::Value {
                value,
                ty,
                mask_bits,
                interface,
            } => match interface {
                Some(interface) => Self::Callback(value, ty, interface),
                None => Self::Constant(value, ty, mask_bits),
            },
            CapturedConstant::Alias(alias) => Self::Alias(alias),
            CapturedConstant::Overloads(hits) => Self::Overloads(hits),
            CapturedConstant::Module(module) => Self::Module(module),
        }
    }
}

#[derive(Default)]
pub(super) struct ProgramParameter {
    explicit: Option<(ConstId, TypeId)>,
    // Every supplied expression runs; readers need only one checked result.
    suppliers: Vec<FacetKey>,
    // One reader joins the suppliers. Other readers wait on that reader.
    reader: Option<DefId>,
    defaults: Vec<DefId>,
}

impl DefaultRecipe {
    pub(super) fn parameters<'a>(
        &self,
        world: &'a Workspace,
    ) -> Fact<&'a [jai_check::ParameterHeader]> {
        if self.prefix == 0 {
            return Ok(&[]);
        }
        let params = world
            .call_parameters(match self.owner {
                DefaultOwner::Procedure(proc) => jai_check::CallInterface::Procedure(proc),
                DefaultOwner::Foreign(def) => jai_check::CallInterface::Foreign(def),
                DefaultOwner::Annotation(id) => jai_check::CallInterface::Annotation(id),
            })?
            .expect("admitted default interface");
        Ok(&params.fixed[..self.prefix as usize])
    }

    /// Record the slots referenced by this expression or its inline children.
    /// Parameter positions are the original fixed slots, not a new ABI.
    pub(super) fn publish(&mut self, pool: &InternPool, body: &CheckedBody) {
        if !body.requires_context {
            let mut signature = pool.proc_sig(self.signature).clone();
            signature.flags.insert(jai_intern::ProcFlags::NO_CONTEXT);
            self.signature = pool.intern_proc_sig(&signature);
        }
        if self.prefix != 0 {
            self.inputs = body.default_inputs(self.prefix);
        }
    }
}

impl Workspace {
    pub(super) fn bootstrap_runtime(&mut self, file: FileId) -> FacetKey {
        let runtime = self.new_module(false);
        self.runtime = Some(runtime);
        let key = self.module_key(file, None);
        self.module_paths.insert(key, runtime);
        let unit = self.admit_file(file, runtime);
        self.module_root_files.insert(runtime, unit);
        let key = FacetKey::ModuleInstance(runtime);
        let span = TextRange::new(0, 0);
        self.register(unit, span, key, Lane::Coordinator, 1, runtime.to_u32());
        let id =
            UsingEdgeId::from_u32(u32::try_from(self.usings.len()).expect("using edge overflow"));
        self.scopes[PRELOAD].kind = ScopeKind::Preload { runtime: Some(id) };
        self.usings.push(ImportEdge {
            edge: UsingEdge {
                id,
                owner: PRELOAD,
                span,
                is_as: false,
                static_only: None,
            },
            resolved: ResolvedUsing::Module {
                target: runtime,
                filter: UsingFilter::All,
            },
        });
        key
    }

    pub(super) fn seed_target_tags(&mut self, unit: ScopeFileId) {
        // Preload alone chooses its fallback services. Do not expose a new
        // universal name or infer the physical runtime from the public OS tag.
        self.bind(
            unit,
            self.files[unit].scope,
            SymId::intern("__has_runtime_provider"),
            TextRange::new(0, 0),
            Binding::Constant(
                if self.target.has_runtime_provider() {
                    ConstId::TRUE
                } else {
                    ConstId::FALSE
                },
                TypeId::BOOL,
                None,
            ),
        );
        let (host_os, host_cpu) = Target::HOST.public_tag_names();
        let file = self.files[unit].scope;
        for ((binding, member), (declared, private, host)) in
            self.target.compile_time_enum_bindings().into_iter().zip([
                ("Operating_System_Tag", "__host_os", host_os),
                ("CPU_Tag", "__host_cpu", host_cpu),
            ])
        {
            if let Some(&nominal) = self.descriptors.get(&SymId::intern(declared)) {
                for (scope, name, tag) in [(PRELOAD, binding, member), (file, private, host)] {
                    self.bind(
                        unit,
                        scope,
                        SymId::intern(name),
                        TextRange::new(0, 0),
                        Binding::TargetTag {
                            nominal,
                            member: SymId::intern(tag),
                        },
                    );
                }
            }
        }
    }

    pub(super) fn bind(
        &mut self,
        file: ScopeFileId,
        scope: ScopeId,
        name: SymId,
        span: TextRange,
        binding: Binding,
    ) -> DefId {
        let def = self.issue_binding(file, scope, name, span, binding);
        if let Err(bypass) = self.declare_source_name(scope, name, def) {
            let blame = bypass.span;
            self.diags.push(diagnostic(
                self.files[file].file,
                blame,
                "SCOPE_MUTATION",
                format!("binding {name} would change an earlier lookup"),
            ));
        }
        def
    }

    /// One identity per forward declaration. A detached namespace may publish
    /// its name; a Code target needs only the identity, not a new scope.
    pub(super) fn retain_forward(
        &mut self,
        scope: ScopeId,
        name: SymId,
        site: jai_check::StmtRef,
        owner: jai_check::LocalDeclOwner,
    ) -> DefId {
        if let Some(&known) = self.captured_constants.get(&site) {
            return known;
        }
        let source = self
            .fragments
            .get(site.fragment.to_u32())
            .expect("active capture has a fragment");
        let def = self.issue_binding(
            self.owner(site.fragment),
            scope,
            name,
            source.stmt_span(site.id),
            Binding::Forward(jai_check::RequestedConstant { site, name, owner }),
        );
        self.captured_constants.insert(site, def);
        def
    }

    pub(super) fn issue_binding(
        &mut self,
        file: ScopeFileId,
        scope: ScopeId,
        name: SymId,
        span: TextRange,
        binding: Binding,
    ) -> DefId {
        let header = self.reserve_fragment(file);
        let def = self.defs.push(Decl {
            file,
            authored: None,
            scope,
            name,
            kind: DeclKind::Const,
            span,
            header,
            proc: None,
            nominal: None,
        });
        let has_value = !matches!(
            binding,
            Binding::GlobalField(_) | Binding::StaticReceiver(_) | Binding::ConstantProjection(_)
        );
        if let Binding::Runtime(binding) = binding {
            self.runtime_bindings.push((binding, def));
        }
        self.bindings.insert(def, binding);
        self.register(
            file,
            span,
            FacetKey::Header(HeaderKey::Decl(def)),
            Lane::Pure,
            1,
            def.to_u32(),
        );
        if has_value {
            self.register(
                file,
                span,
                FacetKey::Value(def),
                Lane::Pure,
                3,
                def.to_u32(),
            );
        }
        def
    }

    pub(super) fn default_recipe(&self, proc: ProcId) -> &DefaultRecipe {
        let ProcOrigin::ParameterDefault(id) = self.procs[proc].origin else {
            unreachable!("selected parameter default")
        };
        &self.default_recipes[id]
    }

    pub(super) fn register_parameter_defaults(
        &mut self,
        def: DefId,
        header: &mut jai_check::ProcedureHeader,
    ) {
        let source = self.defs[def];
        // Even a concrete `$m: int = n` can depend on the selected prefix.
        // Static arguments are checked while matching, and the instance
        // owns the runtime recipes. A partial bake is not yet a call.
        if header.generic {
            return;
        }
        if self.bakes.headers.contains_key(&def) {
            self.register_bound_defaults(
                source.file,
                source.scope,
                DefaultOwner::Procedure(header.proc.expect("baked procedure")),
                &mut header.params,
                &mut header.variadic,
            );
            return;
        }
        let interface = header
            .proc
            .map_or(DefaultOwner::Foreign(def), DefaultOwner::Procedure);
        for (index, param) in header.params.iter().chain(&header.variadic).enumerate() {
            let Some(jai_check::ParameterDefault::Value(site)) = param.default else {
                continue;
            };
            if self.defaults.contains_key(&site) {
                continue;
            }
            self.register_default_body(
                source.file,
                source.scope,
                site,
                site,
                (param.binder, param.ty),
                (interface, index),
            );
        }
    }

    /// Omitted arguments of a generic procedure are evaluated in the selected
    /// parameter scope. Each instance gets a distinct source site.
    pub(super) fn register_instance_defaults(
        &mut self,
        instance: jai_check::ProcInstId,
        header: &mut jai_check::ProcedureHeader,
    ) {
        let decl = self.defs[self.instances[instance].def];
        let scope = self.procedure_scope(ProcOrigin::Specialized(instance), decl.file);
        self.register_bound_defaults(
            decl.file,
            scope,
            DefaultOwner::Procedure(header.proc.expect("specialized procedure")),
            &mut header.params,
            &mut header.variadic,
        );
    }

    /// A source parameter can appear in more than one lexical instance or
    /// expected signature. Give each typed recipe a distinct demand key.
    pub(super) fn register_bound_defaults(
        &mut self,
        file: ScopeFileId,
        scope: ScopeId,
        owner: DefaultOwner,
        params: &mut [jai_check::ParameterHeader],
        variadic: &mut Option<jai_check::ParameterHeader>,
    ) {
        use jai_check::ParameterDefault;
        for (index, param) in params.iter_mut().chain(variadic).enumerate() {
            let Some(ParameterDefault::Value(source)) = param.default else {
                continue;
            };
            let site = NodeRef {
                fragment: self.reserve_fragment(file),
                ..source
            };
            self.register_default_body(
                file,
                scope,
                source,
                site,
                (param.binder, param.ty),
                (owner, index),
            );
            param.default = Some(ParameterDefault::Value(site));
        }
    }

    /// Two different inputs to #modify may select one concrete signature.
    /// Retain the origin only for defaults with already admitted sites.
    pub(super) fn admit_resumed_default(
        &mut self,
        site: NodeRef,
        origin: DefaultOrigin,
    ) -> Result<(), String> {
        if self.generic_scopes.resumed.contains_key(&(site, origin)) {
            return Ok(());
        }
        let recipe = self.default_recipe(self.defaults[&site]);
        let scope = recipe.scope;
        let owner = (recipe.owner, recipe.prefix as usize);
        let param = (
            recipe.binder,
            self.pool.proc_sig(recipe.signature).returns[0],
        );
        let file = self.owner(site.fragment);
        let next = NodeRef {
            fragment: self.reserve_fragment(file),
            ..site
        };
        self.register_default_body(file, scope, site, next, param, owner);
        self.generic_scopes
            .default_origins
            .insert(next.fragment, origin);
        self.generic_scopes.resumed.insert((site, origin), next);
        Ok(())
    }

    /// Reuse expression-body checking: a foldable default is a constant;
    /// otherwise this body runs at the call site with the caller's context.
    fn register_default_body(
        &mut self,
        file: ScopeFileId,
        scope: ScopeId,
        source: NodeRef,
        site: NodeRef,
        (binder, ty): (jai_check::ParameterBinder, TypeId),
        (owner, index): (DefaultOwner, usize),
    ) {
        let expr = jai_ir::LocalExprId::from_u32(source.index);
        let ir = self
            .fragments
            .get(source.fragment.to_u32())
            .expect("published default expression");
        let span = ir.expr_span(expr);
        let prefix = if binder == jai_check::ParameterBinder::TypeParameter
            || matches!(ir.expr(expr), jai_ir::ExprView::Literal { .. })
        {
            0
        } else {
            index as u32
        };
        let body = ir
            .subfragment(jai_ir::FragmentRoot::Expression(expr))
            .expect("default expression root");
        let fragment = if site.fragment == source.fragment {
            self.reserve_fragment(file)
        } else {
            site.fragment
        };
        assert!(
            self.fragments
                .insert(fragment.to_u32(), Box::new(body))
                .is_ok()
        );
        let signature = self.pool.intern_proc_sig(&jai_intern::ProcSig {
            returns: smallvec::smallvec![ty],
            ..Default::default()
        });
        let recipe = self.default_recipes.push(DefaultRecipe {
            scope,
            signature,
            binder,
            owner,
            prefix,
            inputs: Box::new([]),
        });
        let proc = self.issue_procedure(Procedure {
            origin: ProcOrigin::ParameterDefault(recipe),
            file,
            span,
            body: fragment,
        });
        self.defaults.insert(site, proc);
        self.register(
            file,
            span,
            self.proc_facet(proc),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
    }

    /// Actuals have their own lexical sites. The import itself can be
    /// blocked on an unrelated actual or even a reader of this setting.
    pub(super) fn module_actual(
        &mut self,
        task: Task,
        (unit, scope): (ScopeFileId, ScopeId),
        param: jai_ir::ModuleParameter,
        argument: &jai_ir::ModuleArgument,
        header: parameters::FormalType,
        program: Option<FileId>,
    ) -> (DefId, bool) {
        let key = (task.key, argument.value);
        if let Some(&known) = self.import_actuals.get(&key) {
            return (known, false);
        }
        let expression = ModuleExpression {
            expression: argument.value,
            scope,
            header,
        };
        let binding = Binding::Actual {
            import: task.key,
            program,
            input: expression,
        };
        let def = self.issue_binding(unit, scope, param.name, argument.range, binding);
        self.import_actuals.insert(key, def);
        (def, true)
    }

    pub(super) fn offer_program_argument(&mut self, file: FileId, def: DefId) {
        let setting = (file, self.defs[def].name);
        let parameter = self.program_parameters.entry(setting).or_default();
        if parameter.suppliers.is_empty() {
            self.setting_changes.supplied.push(setting);
        }
        parameter.suppliers.push(FacetKey::Value(def));
    }

    pub(super) fn unsupplied_program_parameter(
        &self,
        key: FacetKey,
    ) -> Option<crate::scheduler::Setting> {
        if let FacetKey::Value(def) = key
            && let Some(Binding::ProgramParameter { file, .. }) = self.bindings.get(&def)
        {
            let setting = (*file, self.defs[def].name);
            return self
                .program_parameters
                .get(&setting)
                .is_none_or(|parameter| parameter.suppliers.is_empty())
                .then_some(setting);
        }
        None
    }

    pub(super) fn select_program_reader(&mut self, def: DefId) {
        let Some(Binding::ProgramParameter { file, default }) = self.bindings.get_mut(&def) else {
            return;
        };
        let parameter = self
            .program_parameters
            .entry((*file, self.defs[def].name))
            .or_default();
        if parameter.suppliers.is_empty() {
            // A started fallback retains its lexical instance through waits.
            // A later actual must agree, not override it mid-evaluation.
            parameter.defaults.push(def);
            let binding = default.take().map_or(Binding::Missing, Binding::Expression);
            self.bindings.insert(def, binding);
        } else {
            parameter.reader.get_or_insert(def);
        }
    }

    pub(super) fn program_suppliers(&self, reader: FacetKey) -> &[FacetKey] {
        if let FacetKey::Value(def) = reader
            && let Some(&Binding::ProgramParameter { file, .. }) = self.bindings.get(&def)
            && let Some(parameter) = self.program_parameters.get(&(file, self.defs[def].name))
            && parameter.reader == Some(def)
            && parameter.explicit.is_none()
        {
            return &parameter.suppliers;
        }
        &[]
    }

    /// Publish at the actual's commit, never speculatively from a group of
    /// partly checked arguments. A later independent supplier can unblock
    /// the first one via the reader, even in the same pure wave.
    pub(super) fn publish_program_argument(
        &mut self,
        def: DefId,
        value: (ConstId, TypeId),
        recheck: &mut Vec<Recheck>,
    ) -> Result<(), String> {
        let Some(&Binding::Actual {
            program: Some(file),
            ..
        }) = self.bindings.get(&def)
        else {
            return Ok(());
        };
        let name = self.defs[def].name;
        let parameter = self
            .program_parameters
            .get_mut(&(file, name))
            .expect("active program argument");
        if let Some(prior) = parameter.explicit {
            if prior != value {
                return Err(format!("conflicting program-wide module argument {name}"));
            }
            return Ok(());
        }
        for &def in &parameter.defaults {
            match self.facets.get(FacetKey::Value(def)) {
                Some(&FacetSlot::Ready(Value::Const(id, ty))) if (id, ty) == value => {},
                _ => {
                    return Err(format!(
                        "program-wide module argument {name} was supplied after its default was used"
                    ));
                },
            }
        }
        if let Some(reader) = parameter.reader {
            recheck.push(Recheck::Partial(FacetKey::Value(reader)));
        }
        parameter.explicit = Some(value);
        Ok(())
    }

    fn bound_runtime_bindings(&self) -> impl Iterator<Item = (RuntimeDefinition, DefId)> {
        self.runtime_bindings.iter().copied().filter(|&(_, def)| {
            matches!(
                self.facets.get(FacetKey::Value(def)),
                Some(FacetSlot::Ready(_))
            )
        })
    }

    pub(crate) fn has_bound_system_entry(&self) -> bool {
        let entry = RuntimeDefinition::SystemEntryPoint;
        self.runtime_definitions.value(entry) == RuntimeDefinitionValue::Flag(true)
            && self
                .bound_runtime_bindings()
                .any(|(formal, _)| formal == entry)
    }

    /// A declaration alone does not freeze its value. Once published, though,
    /// the binding can already have selected a branch in this workspace.
    pub(crate) fn validate_runtime_definitions(
        &self,
        next: RuntimeDefinitionInputs,
    ) -> Result<(), SessionError> {
        for (formal, def) in self.bound_runtime_bindings() {
            if next.value(formal) != self.runtime_definitions.value(formal) {
                let decl = self.defs[def];
                if decl.span.is_empty() {
                    return Err(SessionError::Entry(format!(
                        "cannot change {formal} after it was used; set the build option before adding source"
                    )));
                }
                let source = self.source(decl.file);
                let pos = source.lines().position(decl.span.start);
                return Err(SessionError::Entry(format!(
                    "cannot change {formal} after it was used (declared at {}:{}:{})",
                    source.path.display(),
                    pos.line + 1,
                    pos.column + 1
                )));
            }
        }
        Ok(())
    }

    pub(super) fn module_parameters(&mut self, task: Task, mutation: Mutation) -> Report {
        if mutation.root.common {
            return Outcome::error(diagnostic(
                task.file,
                task.span,
                "JAI_CHECK",
                "nested `#module_parameters` is not allowed inside a module common-code block"
                    .to_string(),
            ))
            .into();
        }
        let source = self.source(mutation.file).outline_ir();
        let Some(site) = source
            .module_parameters()
            .find(|site| site.directive_token == mutation.root.token)
        else {
            return self.unsupported(task, "missing parser-owned module parameter declaration");
        };
        let parameters: Vec<_> = site
            .groups
            .iter()
            .flat_map(|group| group.parameters.iter().map(|&param| (group.kind, param)))
            .collect();
        let module = self.files[mutation.file].module;
        for (kind, param) in parameters {
            let value = self.modules[module].arguments.get(&param.name).copied();
            // Export controls who can read the binding, not where the authored
            // default resolves its own (possibly private) names.
            self.bind_module_parameter(
                mutation.file,
                mutation.scope,
                self.files[mutation.file].scope,
                kind,
                param,
                value,
            );
        }
        Outcome::Ready(Value::Unit).into()
    }

    pub(super) fn bind_module_parameter(
        &mut self,
        unit: ScopeFileId,
        destination: ScopeId,
        scope: ScopeId,
        kind: jai_ir::ModuleParameterGroup,
        param: jai_ir::ModuleParameter,
        value: Option<(ConstId, TypeId)>,
    ) -> DefId {
        let file = self.files[unit].file;
        let name = param.name;
        let binding = if let Some((id, ty)) = value {
            Binding::Constant(id, ty, None)
        } else if self.runtime == Some(self.files[unit].module)
            && let Some(formal) = RuntimeDefinition::module_parameter(name.as_str())
        {
            Binding::Runtime(formal)
        } else {
            let default = param.default.map(|expression| ModuleExpression {
                expression,
                scope,
                header: self.module_header(file, scope, param),
            });
            if kind == jai_ir::ModuleParameterGroup::Program {
                Binding::ProgramParameter { file, default }
            } else {
                default.map_or(Binding::Missing, Binding::Expression)
            }
        };
        self.bind(unit, destination, name, param.range, binding)
    }

    pub(super) fn bound_header(&self, task: Task, def: DefId) -> Report {
        let projection = match self.bindings[&def] {
            Binding::Alias(alias) => Some(Header::Alias(alias)),
            Binding::Overloads(ref hits) => Some(Header::Overloads(hits.clone())),
            Binding::GlobalField(field) => Some(Header::GlobalField(field)),
            Binding::ConstantProjection(ref field) => {
                Some(Header::ConstantProjection(field.clone()))
            },
            Binding::Module(module) => Some(Header::Module(module)),
            Binding::StaticReceiver(receiver) => Some(Header::StaticReceiver(receiver)),
            _ => None,
        };
        if let Some(header) = projection {
            return Outcome::Ready(Value::Header(Box::new(header))).into();
        }
        match self.facets.get(FacetKey::Value(def)) {
            Some(FacetSlot::Ready(Value::Const(id, ty))) => {
                let header = if let ConstView::Type(ty) = self.pool.const_view(*id) {
                    Header::Alias(ty.into())
                } else {
                    let (mask_bits, interface) = match self.bindings[&def] {
                        Binding::Constant(_, _, mask_bits) => (mask_bits, None),
                        Binding::Callback(_, _, interface) => (None, Some(interface)),
                        Binding::DependentConstant(_, _, Some(source)) => {
                            (None, Some(source.bind(self, self.defs[def].scope, *ty)))
                        },
                        _ => (None, None),
                    };
                    Header::Constant {
                        ty: *ty,
                        mask_bits,
                        interface,
                    }
                };
                Outcome::Ready(Value::Header(Box::new(header))).into()
            },
            _ => self.wait(FacetKey::Value(def).into(), task.span),
        }
    }

    pub(super) fn bound_value(&self, task: Task, def: DefId, binding: &Binding) -> Report {
        let decl = self.defs[def];
        match binding {
            Binding::GlobalField(_)
            | Binding::StaticReceiver(_)
            | Binding::ConstantProjection(_) => {
                unreachable!("a projection has no independent value facet")
            },
            &Binding::Alias(alias) => Outcome::Ready(Value::Const(
                self.pool.intern_const(ConstView::Type(alias.ty)),
                TypeId::TYPE,
            ))
            .into(),
            &Binding::Constant(id, ty, _) | &Binding::Callback(id, ty, _) => {
                Outcome::Ready(Value::Const(id, ty)).into()
            },
            // An already-retained forward can have a header waiting for
            // this facet. Wake it without manufacturing a runtime value.
            Binding::Overloads(_) => Outcome::Ready(Value::Unit).into(),
            &Binding::Module(module) => {
                Outcome::Ready(Value::Module(self.modules[module].exports)).into()
            },
            &Binding::Forward(request) => {
                let owner = request.owner.task;
                if matches!(self.facets.get(owner), Some(FacetSlot::Ready(_))) {
                    return self.unsupported(task, "captured name did not produce a constant");
                }
                self.wait(owner.into(), task.span)
            },
            &Binding::DependentConstant(id, ty, _) => self.with_projection_reader(task, |reader| {
                match self.concrete_parameter_type(decl.scope, ty, reader) {
                    Ok(Ok(ty)) => Outcome::Ready(Value::Const(id, ty)).into(),
                    Ok(Err(jai_check::rules::generics::SpecializationError::Unbound)) => {
                        self.unsupported(task, "template binding type has an unbound parameter")
                    },
                    Ok(Err(reason)) => self.unsupported(task, reason.render(self)),
                    Err(wait) => self.wait(wait, task.span),
                }
            }),
            &Binding::TargetTag { nominal, member } => match self.aggregate_shape(nominal) {
                Ok(shape) => match shape.variants.named(member) {
                    Some((_, variant)) => {
                        Outcome::Ready(Value::Const(variant.value, shape.ty)).into()
                    },
                    None => self.unsupported(
                        task,
                        format!("Preload target enum does not declare {member}"),
                    ),
                },
                Err(wait) => self.wait(wait, task.span),
            },
            &Binding::Runtime(binding) => {
                let (value, ty) = match self.runtime_definitions.value(binding) {
                    RuntimeDefinitionValue::Flag(flag) => (ConstView::Bool(flag), TypeId::BOOL),
                    RuntimeDefinitionValue::Bytes(bytes) => (ConstView::I64(bytes), TypeId::S64),
                };
                Outcome::Ready(Value::Const(self.pool.intern_const(value), ty)).into()
            },
            Binding::Expression(input) => self.module_expression(task, decl, input),
            Binding::Actual { program, input, .. } => {
                if let Some(file) = program {
                    let parameter = &self.program_parameters[&(*file, decl.name)];
                    if parameter.explicit.is_none() {
                        for &def in &parameter.defaults {
                            let key = FacetKey::Value(def);
                            if !matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
                                return self.wait(key.into(), task.span);
                            }
                        }
                    }
                }
                self.module_expression(task, decl, input)
            },
            Binding::ProgramParameter { file, .. } => {
                let parameter = &self.program_parameters[&(*file, decl.name)];
                if let Some((id, ty)) = parameter.explicit {
                    Outcome::Ready(Value::Const(id, ty)).into()
                } else {
                    // The first edge supplies a wakeup, not an election. Any
                    // checked supplier can publish and recheck this reader.
                    let reader = parameter.reader.expect("prepared setting");
                    let key = if def == reader {
                        parameter.suppliers[0]
                    } else {
                        FacetKey::Value(reader)
                    };
                    self.wait(key.into(), task.span)
                }
            },
            Binding::Missing => self.unsupported(
                task,
                format!("module parameter {} requires an explicit value", decl.name),
            ),
        }
    }

    fn module_expression(&self, task: Task, decl: Decl, input: &ModuleExpression) -> Report {
        let Some(fragment) = self.fragment(decl.header, || {
            self.source(decl.file)
                .outline_ir()
                .lower_syntax_expression(&input.expression)
        }) else {
            return self.unsupported(task, "module parameter expression could not be lowered");
        };
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        let input = ConstExpressionInput {
            consumer: task.key,
            scope: input.scope,
            fragment_id: decl.header,
            fragment,
            expected: match self.module_expected(input.header) {
                Ok(expected) => expected,
                Err(wait) => return self.wait(wait, task.span),
            },
        };
        let result = check_const_expression(self, input, &mut diagnostics, &mut bypasses);
        super::tasks::report(result, &diagnostics, bypasses, |result| {
            Value::Const(result.value, result.ty)
        })
    }
}
