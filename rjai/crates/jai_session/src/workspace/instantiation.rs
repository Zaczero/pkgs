//! Coordinator-owned generic instance and expansion admission. Polymorphic
//! arguments are normalized before the request reaches this boundary.

use jai_check::rules::generics::{
    PolyBindings, SpecializationError, specialize_type, type_binders,
};
use jai_check::{
    AggregateHeader, BinderType, ExpansionPlan, ParameterBinder, ParameterDefault,
    PolyStructInstId, ProcInstId, ProcedureHeader, StmtRef,
};
use jai_intern::{ConstView, NominalDecl, PolyArg, PolyArgsId, TypeView};
use jai_ir::{ExprRef, FragmentOrigin, LocalExprId, SyntaxContextKind};

use super::*;

// Instances are admitted in deterministic wave order. Keep the first use only;
// a hit on an existing instance neither extends nor rewrites this chain.
#[derive(Clone, Copy)]
pub(super) struct Demand {
    site: (FileId, TextRange),
    parent: Option<Specialization>,
    depth: i64,
}

#[derive(Clone, Copy)]
enum Specialization {
    Procedure(ProcInstId),
    Aggregate(PolyStructInstId),
    Modify(jai_check::ModifyKey),
    Staged(StageId),
}

// Defaults may run before any instance exists; a concrete bake never
// needs an instance. Neither has a selected row to hold its first use.
jai_core::define_index!(struct StageId, unordered);

#[derive(Clone, Copy)]
pub(super) enum Stage {
    Default(DefId, ScopeId),
    Bake(DefId),
}

struct TemplateDefault {
    scope: ScopeId,
    site: NodeRef,
    expected: Option<TypeId>,
    stage: StageId,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct DefaultWait {
    pub def: DefId,
    pub scope: ScopeId,
    pub source: NodeRef,
    pub operand: TextRange,
    pub wait: WaitTarget,
}

/// A pending admission starts at the outermost call. Only a cache miss
/// consumes the inline default frames, ending at the actual operand.
pub(super) struct Caller {
    pub key: FacetKey,
    pub site: (FileId, TextRange),
    pending: Option<jai_check::DefaultWaitId>,
    stage: Option<StageId>,
}

impl Caller {
    pub(super) fn in_default(&self) -> bool {
        self.pending.is_some() || self.stage.is_some()
    }
    pub(super) fn new(key: FacetKey, site: (FileId, TextRange), wait: WaitTarget) -> Self {
        Self {
            key,
            site,
            pending: wait.inline_default(),
            stage: None,
        }
    }
}

pub(super) struct Instance {
    demand: Demand,
    pub(super) infer_result: bool,
    pub def: DefId,
    args: PolyArgsId,
    signature: jai_intern::ProcSigId,
    scope: ScopeId,
    pub(super) proc: ProcId,
    bindings: InstanceBindings,
}

/// One complete argument row, irrespective of how a literal is called.
/// The first admitted executable takes ownership of the prepared bindings.
pub(super) enum ProcedureRow {
    Prepared(Box<(ScopeId, PolyBindings)>),
    Selected(SmallVec<[ProcInstId; 3]>),
}

impl ProcedureRow {
    fn instance(
        &self,
        instances: &IndexVec<ProcInstId, Instance>,
        signature: jai_intern::ProcSigId,
    ) -> Option<ProcInstId> {
        let Self::Selected(ids) = self else {
            return None;
        };
        ids.iter()
            .copied()
            .find(|&id| instances[id].signature == signature)
    }
}

enum InstanceBindings {
    Owned(PolyBindings),
    Shared(ProcInstId),
}

impl Instance {
    pub(super) fn bindings<'a>(
        &'a self,
        instances: &'a IndexVec<ProcInstId, Self>,
    ) -> &'a PolyBindings {
        match &self.bindings {
            InstanceBindings::Owned(bindings) => bindings,
            InstanceBindings::Shared(owner) => match &instances[*owner].bindings {
                InstanceBindings::Owned(bindings) => bindings,
                InstanceBindings::Shared(_) => unreachable!("first instance owns the bindings"),
            },
        }
    }
}

pub(super) struct StructInstance {
    demand: Demand,
    pub header: AggregateHeader,
    pub scope: ScopeId,
    pub fragment: FragmentId,
}

pub(super) type ParameterRows = SmallVec<[((SymId, BinderType), Option<PolyArg>); 4]>;

#[derive(Default)]
pub(super) struct GenericScopes {
    detached: Map<FragmentId, Specialization>,
    stages: IndexVec<StageId, (Stage, Demand)>,
    default_waits: std::sync::OnceLock<Box<jai_core::ShardedInterner<DefaultWait, 0, 8>>>,
    inline_defaults: Map<(ScopeId, NodeRef), StageId>,
    /// None is an introduced Type in a partial default scope. Unlike
    /// absence, it stops both ordinary and polymorphic lookup here.
    pub bindings: Map<(ScopeId, SymId), Option<PolyArg>>,
    pub struct_keys: Map<(DefId, PolyArgsId), PolyStructInstId>,
    pub structs: IndexVec<PolyStructInstId, StructInstance>,
    pub struct_nominals: Map<NominalId, PolyStructInstId>,
    pub for_expansions: Map<(StmtRef, ProcId), ExpansionPlan>,
    pub resumed: Map<(NodeRef, DefaultOrigin), NodeRef>,
    pub default_origins: Map<FragmentId, DefaultOrigin>,
    pub default_scopes: Map<jai_check::DefaultScope, ScopeId>,
    defaults: Map<TemplateDefaultKey, TemplateDefault>,
}

impl GenericScopes {
    pub(super) fn detached_default(&self, body: FragmentId) -> Option<ScopeId> {
        let Specialization::Staged(stage) = *self.detached.get(&body)? else {
            return None;
        };
        match self.stages[stage].0 {
            Stage::Default(_, scope) => Some(scope),
            Stage::Bake(_) => None,
        }
    }
}

fn rejected_instance(key: jai_check::ModifyKey) -> Report {
    Outcome::Ready(Value::Header(Box::new(Header::RejectedInstance(key)))).into()
}

impl Workspace {
    // Attach observations even when a later read blocks, or the projection
    // rejects a candidate. The scheduler flushes them before admitting waits.
    pub(super) fn with_projection_reader(
        &self,
        task: Task,
        read: impl FnOnce(&mut jai_check::ProjectionReader<'_>) -> Report,
    ) -> Report {
        let mut bypasses = Vec::new();
        let mut reads = jai_check::FacetReads::default();
        let mut report = read(&mut jai_check::ProjectionReader {
            consumer: task.key,
            span: task.span,
            type_query: false,
            bypasses: &mut bypasses,
            reads: &mut reads,
        });
        if !bypasses.is_empty() {
            bypasses.append(&mut report.bypasses);
            report.bypasses = bypasses;
        }
        // A blocked request drives admission itself. Do not schedule reads
        // for an unadmitted request, especially on an admission error.
        if matches!(report.outcome, Outcome::Ready(_)) {
            report.demands.extend_from_slice(reads.as_slice());
        }
        report
    }

    pub(super) fn instance_inputs(&self, id: ProcInstId) -> HeaderKey {
        if self.instances[id].infer_result {
            HeaderKey::ArrowInputs(id)
        } else {
            HeaderKey::Instance(id)
        }
    }

    /// Knowing the target does not mean the caller supplied its captures.
    /// A source-aligned direct call and a call through the selected value
    /// can both have a direct edge, but only the latter moves provider notes.
    pub(super) fn projected_provider(
        &self,
        proc: ProcId,
        signature: jai_intern::ProcSigId,
    ) -> Option<&ProcedureHeader> {
        let header = self.selected_instance(proc, None).ok()??;
        (header.parameter_projection().is_some() && header.signature != signature).then_some(header)
    }

    pub(super) fn procedure_inputs(
        &self,
        origin: ProcOrigin,
    ) -> Fact<Option<(DefId, &ProcedureHeader)>> {
        self.procedure_header(origin, |id| self.instance_inputs(id))
    }

    pub(super) fn procedure_signature(
        &self,
        origin: ProcOrigin,
    ) -> Fact<Option<(DefId, &ProcedureHeader)>> {
        self.procedure_header(origin, HeaderKey::Instance)
    }

    pub(super) fn procedure_key(
        &self,
        origin: ProcOrigin,
        key: impl FnOnce(ProcInstId) -> HeaderKey,
    ) -> Option<(DefId, HeaderKey)> {
        match origin {
            ProcOrigin::Declaration(def) => Some((def, HeaderKey::Decl(def))),
            ProcOrigin::Specialized(id) => Some((self.instances[id].def, key(id))),
            _ => None,
        }
    }

    fn procedure_header(
        &self,
        origin: ProcOrigin,
        key: impl FnOnce(ProcInstId) -> HeaderKey,
    ) -> Fact<Option<(DefId, &ProcedureHeader)>> {
        let Some((def, key)) = self.procedure_key(origin, key) else {
            return Ok(None);
        };
        Ok(match self.header(key)? {
            Header::Procedure(header) => Some((def, header)),
            _ => None,
        })
    }

    pub(super) fn procedure_scope(&self, origin: ProcOrigin, file: ScopeFileId) -> ScopeId {
        match origin {
            ProcOrigin::Run(eval) => self.evaluations[eval].scope,
            ProcOrigin::Declaration(def) => self.defs[def].scope,
            ProcOrigin::Specialized(id) => self.instances[id].scope,
            ProcOrigin::Modify(key) => self.modify_hooks[&key].scope,
            ProcOrigin::ParameterDefault(id) => self.default_recipes[id].scope,
            ProcOrigin::Anonymous(idx) => self.anonymous_procs[idx as usize].scope,
            _ => self.files[file].scope,
        }
    }

    /// A detached check belongs to the specialization that created it, not to
    /// a later reader of its result. It adds no level of its own. Use the
    /// reserved body identity, shared by the header, revisions and evaluator.
    pub(super) fn inherit_specialization(&mut self, caller: &Caller, body: FragmentId) {
        if let Some(owner) = self.parent_demand(caller) {
            self.generic_scopes.detached.insert(body, owner);
        }
    }

    pub(super) fn attach_stage(&mut self, body: FragmentId, stage: Stage, demand: Demand) {
        let id = self.generic_scopes.stages.push((stage, demand));
        self.generic_scopes
            .detached
            .insert(body, Specialization::Staged(id));
    }

    pub(super) fn issue_local_procedure(
        &mut self,
        caller: &Caller,
        procedure: Procedure,
    ) -> ProcId {
        self.inherit_specialization(caller, procedure.body);
        self.issue_procedure(procedure)
    }

    // A concrete member, including a nested non-polymorphic struct, belongs
    // to the nearest enclosing instance. Never charge a shared top-level
    // definition to the first procedure that happens to call it.
    fn aggregate_specialization(&self, mut owner: NominalId) -> Option<Specialization> {
        loop {
            if let Some(&id) = self.generic_scopes.struct_nominals.get(&owner) {
                return Some(Specialization::Aggregate(id));
            }
            if let Some(local) = self.aggregate_names.shapes.get(&owner) {
                return self.generic_scopes.detached.get(&local.fragment).copied();
            }
            owner = self.pool.nominal(owner).parent?;
        }
    }

    // A returned interface can outlive its defining call, while a named global
    // alias never belongs to its reader. Follow the bound annotation itself.
    fn annotation_specialization(&self, id: jai_check::ProcedureTypeId) -> Option<Specialization> {
        let site = self.procedure_types.site(id);
        if let Some(&owner) = self.generic_scopes.detached.get(&site.fragment) {
            return Some(owner);
        }
        let mut scope = site.scope;
        loop {
            match self.scopes[scope].kind {
                ScopeKind::ProcedureParameters(proc) => {
                    return self.specialization(self.proc_facet(proc));
                },
                ScopeKind::AggregateMembers(owner) | ScopeKind::EnumInitializer(owner, _) => {
                    return self.aggregate_specialization(owner);
                },
                _ => scope = self.scopes[scope].parent?,
            }
        }
    }

    fn specialization(&self, key: FacetKey) -> Option<Specialization> {
        let detached = |proc: ProcId| {
            self.generic_scopes
                .detached
                .get(&self.procs[proc].body)
                .copied()
        };
        let declaration = |def: DefId| {
            // A local template checks its own parameter types before any
            // instance exists. Those demands belong to its lexical owner.
            if self.defs[def].nominal.is_some()
                && let Some(&owner) = self.generic_scopes.detached.get(&self.defs[def].header)
            {
                return Some(owner);
            }
            self.defs[def].proc.and_then(detached).or_else(|| {
                let owner = self.field_owner(FacetKey::Header(HeaderKey::Decl(def)))?;
                self.aggregate_specialization(owner)
            })
        };
        match key {
            FacetKey::Body(mut proc, _) | FacetKey::BodyCheck(mut proc, _) => {
                // A default has its own body, but belongs to the instance
                // that supplied the recipe. It is not a new depth root.
                if let ProcOrigin::ParameterDefault(id) = self.procs[proc].origin {
                    proc = match self.default_recipes[id].owner {
                        DefaultOwner::Procedure(owner) => owner,
                        DefaultOwner::Annotation(id) => return self.annotation_specialization(id),
                        DefaultOwner::Foreign(_) => return None,
                    };
                }
                match self.procs[proc].origin {
                    ProcOrigin::Specialized(id) => Some(Specialization::Procedure(id)),
                    ProcOrigin::Modify(key) => Some(Specialization::Modify(key)),
                    ProcOrigin::Declaration(def) => declaration(def),
                    _ => detached(proc),
                }
            },
            FacetKey::Header(HeaderKey::Decl(def)) | FacetKey::Value(def) => declaration(def),
            FacetKey::ComptimeEval(EvalKey::Site(eval)) => detached(self.evaluations[eval].proc),
            FacetKey::ComptimeEval(EvalKey::SignatureType(key)) => Some(Specialization::Staged(
                self.generic_scopes.defaults[&key].stage,
            )),
            FacetKey::ModifyHook(key) => Some(Specialization::Modify(key)),
            FacetKey::Header(HeaderKey::Instance(id) | HeaderKey::ArrowInputs(id)) => {
                Some(Specialization::Procedure(id))
            },
            FacetKey::Nominal(NominalKey::Instance(id)) => Some(Specialization::Aggregate(id)),
            FacetKey::AggregateShape(owner) | FacetKey::FieldType(owner, _) => {
                self.aggregate_specialization(owner)
            },
            FacetKey::MemberSelection(site) => {
                self.aggregate_specialization(self.active_owner(site)?)
            },
            FacetKey::AggregateAssert(assertion) => {
                let ScopeKind::AggregateMembers(owner) = self.scopes[assertion.scope].kind else {
                    return None;
                };
                self.aggregate_specialization(owner)
            },
            _ => None,
        }
    }

    fn demand(&self, instance: Specialization) -> Demand {
        match instance {
            Specialization::Procedure(id) => self.instances[id].demand,
            Specialization::Aggregate(id) => self.generic_scopes.structs[id].demand,
            Specialization::Modify(key) => self.modify_hooks[&key].demand,
            Specialization::Staged(id) => self.generic_scopes.stages[id].1,
        }
    }

    fn specialization_name(&self, def: DefId) -> &str {
        match self.defs[def].name {
            SymId::EMPTY => "<anonymous>",
            name => name.as_str(),
        }
    }

    pub(super) fn default_waits(&self) -> &jai_core::ShardedInterner<DefaultWait, 0, 8> {
        self.generic_scopes
            .default_waits
            .get_or_init(Default::default)
    }

    pub(super) fn underlying_wait(&self, mut wait: WaitTarget) -> WaitTarget {
        while let WaitTarget::InlineDefault(id) = wait {
            wait = self.default_waits().get(id.to_u32()).unwrap().wait;
        }
        wait
    }

    // A cached result does not incur a fresh specialization, even when
    // used deep in a default. Only enter these frames after a cache miss.
    pub(super) fn enter_defaults(&mut self, caller: &mut Caller) -> Result<(), String> {
        while let Some(id) = caller.pending {
            let frame = *self.default_waits().get(id.to_u32()).unwrap();
            let key = (frame.scope, frame.source);
            let stage = if let Some(&known) = self.generic_scopes.inline_defaults.get(&key) {
                known
            } else {
                let demand = self.child_demand(frame.def, caller)?;
                let stage = self
                    .generic_scopes
                    .stages
                    .push((Stage::Default(frame.def, frame.scope), demand));
                self.generic_scopes.inline_defaults.insert(key, stage);
                stage
            };
            caller.stage = Some(stage);
            caller.pending = frame.wait.inline_default();
            caller.site = (
                self.files[self.owner(frame.source.fragment)].file,
                frame.operand,
            );
        }
        Ok(())
    }

    pub(super) fn new_demand(&mut self, def: DefId, caller: &mut Caller) -> Result<Demand, String> {
        self.enter_defaults(caller)?;
        self.child_demand(def, caller)
    }

    fn parent_demand(&self, caller: &Caller) -> Option<Specialization> {
        caller
            .stage
            .map(Specialization::Staged)
            .or_else(|| self.specialization(caller.key))
    }

    fn child_demand(&self, def: DefId, caller: &Caller) -> Result<Demand, String> {
        let parent = self.parent_demand(caller);
        let parent_depth = parent.map_or(0, |id| self.demand(id).depth);
        let limit = self.maximum_polymorph_depth;
        // A new root has depth one. Compare before incrementing so all
        // validated positive s64 limits work, including s64's maximum.
        if parent_depth >= limit {
            return Err(format!(
                "specialization depth exceeds {limit} in `{}` (maximum_polymorph_depth)",
                self.specialization_name(def)
            ));
        }
        Ok(Demand {
            site: caller.site,
            parent,
            depth: parent_depth + 1,
        })
    }

    pub(super) fn explain_specialization(
        &self,
        key: FacetKey,
        caller: Option<&Caller>,
        diag: &mut Diag,
    ) {
        let mut next = caller
            .and_then(|c| c.stage)
            .map(Specialization::Staged)
            .or_else(|| self.specialization(key));
        let mut shown = 0;
        while let Some(instance) = next {
            let demand = self.demand(instance);
            next = demand.parent;
            if shown == 3 && next.is_some() {
                let omitted = demand.depth - 1;
                diag.notes.push(jai_core::DiagNote::note(
                    None,
                    format!(
                        "{omitted} intermediate specialization{} omitted",
                        if omitted == 1 { "" } else { "s" }
                    ),
                ));
                shown += 1;
                continue;
            }
            if shown > 3 && next.is_some() {
                continue;
            }
            let message = match instance {
                Specialization::Procedure(id) => {
                    let instance = &self.instances[id];
                    let mut note = format!("called `{}`", self.specialization_name(instance.def));
                    self.append_bindings(instance, &mut note);
                    note
                },
                Specialization::Aggregate(id) => format!(
                    "instantiated `{}`",
                    self.pool
                        .display_type(self.generic_scopes.structs[id].header.ty)
                ),
                Specialization::Modify(key) => {
                    format!(
                        "checking `#modify` for `{}`",
                        self.specialization_name(key.decl)
                    )
                },
                Specialization::Staged(id) => match self.generic_scopes.stages[id].0 {
                    Stage::Default(def, _) => {
                        format!("checking default for `{}`", self.specialization_name(def))
                    },
                    Stage::Bake(def) => format!("baked `{}`", self.specialization_name(def)),
                },
            };
            diag.notes
                .push(jai_core::DiagNote::note(Some(demand.site), message));
            shown += 1;
        }
    }

    /// Render in the template's binder order, not hash iteration order.
    pub(super) fn append_instance_bindings(&self, proc: ProcId, note: &mut String) {
        let ProcOrigin::Specialized(id) = self.procs[proc].origin else {
            return;
        };
        self.append_bindings(&self.instances[id], note);
    }

    fn append_bindings(&self, instance: &Instance, note: &mut String) {
        use std::fmt::Write;
        let Ok(Header::Procedure(template)) = self.header(HeaderKey::Decl(instance.def)) else {
            return;
        };
        let start = note.len();
        let slots = template.specialization_binders(&self.pool);
        for ((name, binder), &arg) in slots.into_iter().zip(self.pool.poly_args(instance.args)) {
            // Synthesized binders are not authored $ names.
            if name.as_str().starts_with('#') {
                continue;
            }
            note.push_str(if note.len() == start { " (" } else { ", " });
            match arg {
                arg if binder.is_runtime(arg) => write!(note, "`$${name}` is a runtime value"),
                PolyArg::Type(ty) => write!(note, "`${name} = {}`", self.pool.display_type(ty)),
                PolyArg::Const(id) => write!(note, "`${name} = {}`", self.pool.display_const(id)),
            }
            .expect("writing to String");
        }
        if note.len() != start {
            note.push(')');
        }
    }

    /// The hook sees the incoming bindings. Only a complete row can also
    /// own a selected body; open slots belong exclusively to this hook.
    pub(super) fn modify_parameter_scope(
        &mut self,
        key: jai_check::ModifyKey,
    ) -> Result<ScopeId, String> {
        let inputs = self.pool.modify_inputs(key.inputs);
        if let Some(mut args) = inputs.iter().copied().collect::<Option<SmallVec<[_; 4]>>>() {
            // CTFE returns procedure values pinned to a body, not declaration
            // aliases. Select the same revision here so an unchanged callback
            // owns one signature, without conflating distinct body revisions.
            for arg in &mut args {
                if let PolyArg::Const(id) = arg
                    && let ConstView::Proc(proc) = self.pool.const_view(*id)
                {
                    *id = self.pool.intern_const(ConstView::RetainedProc {
                        proc,
                        revision: self.active_body_rev[proc],
                    });
                }
            }
            let args = self.pool.intern_poly_args(&args);
            let row = (key.decl, args);
            if let Some(prepared) = self.specializations.get(&row) {
                return Ok(match prepared {
                    ProcedureRow::Prepared(parameters) => parameters.0,
                    ProcedureRow::Selected(ids) => self.instances[ids[0]].scope,
                });
            }
            let parameters = self.bind_complete_parameters(key.decl, args)?;
            let scope = parameters.0;
            self.specializations
                .insert(row, ProcedureRow::Prepared(Box::new(parameters)));
            Ok(scope)
        } else {
            let rows = self.parameter_rows(key.decl, inputs.iter().copied())?;
            Ok(self.bind_parameters(key.decl, &rows)?.0)
        }
    }

    pub(super) fn admit_default_scope(
        &mut self,
        key: jai_check::DefaultScope,
    ) -> Result<(), String> {
        if !self.generic_scopes.default_scopes.contains_key(&key) {
            let jai_check::DefaultScope {
                decl: def,
                inputs,
                retry,
            } = key;
            let rows = self.parameter_rows(def, self.pool.modify_inputs(inputs).iter().copied())?;
            // Type inputs are visible throughout the signature, including
            // in their own default. Missing static values, packs and runtime
            // automatic parameters have different visibility rules.
            let (scope, _) = self.bind_parameters(def, &rows)?;
            for ((name, binder), arg) in rows {
                if arg.is_none()
                    && matches!(
                        binder,
                        BinderType::Inferred | BinderType::Declared(TypeId::TYPE, _)
                    )
                {
                    self.generic_scopes.bindings.insert((scope, name), None);
                }
            }
            if let Some((source, previous)) = retry {
                self.retries.root(source, scope, previous);
            }
            self.generic_scopes.default_scopes.insert(key, scope);
        }
        Ok(())
    }

    pub(super) fn parameter_rows(
        &self,
        def: DefId,
        args_row: impl ExactSizeIterator<Item = Option<PolyArg>>,
    ) -> Result<ParameterRows, String> {
        let Header::Procedure(header) = self
            .header(HeaderKey::Decl(def))
            .map_err(|wait| format!("specialization has unready source header: {wait:?}"))?
        else {
            return Err("specialization owner is not a procedure".into());
        };
        let binders = header.specialization_binders(&self.pool);
        if binders.len() != args_row.len() {
            return Err("procedure specialization argument count differs from binder count".into());
        }
        Ok(binders.into_iter().zip(args_row).collect())
    }

    fn bind_parameters(
        &mut self,
        def: DefId,
        rows: &ParameterRows,
    ) -> Result<(ScopeId, PolyBindings), String> {
        let decl = self.defs[def];
        let scope = self.new_scope(Some(decl.scope), ScopeKind::Parameters);
        let mut bindings = PolyBindings::default();
        for &((name, ty), arg) in rows {
            let Some(arg) = arg else { continue };
            if !ty.is_runtime(arg) {
                if !bindings.bind(name, arg) {
                    return Err(format!("conflicting procedure bindings for ${name}"));
                }
                self.bind_poly(decl, scope, name, ty, arg)?;
            }
        }
        self.bind_baked_callbacks(def, decl, scope);
        Ok((scope, bindings))
    }

    fn bind_complete_parameters(
        &mut self,
        def: DefId,
        args: PolyArgsId,
    ) -> Result<(ScopeId, PolyBindings), String> {
        let rows = self.parameter_rows(def, self.pool.poly_args(args).iter().copied().map(Some))?;
        self.bind_parameters(def, &rows)
    }

    pub(super) fn specialization_instance(&self, key: ProcInstanceKey) -> Option<ProcInstId> {
        self.specializations
            .get(&(key.decl, key.args))?
            .instance(&self.instances, key.signature)
    }

    pub(super) fn specialize(
        &mut self,
        key: ProcInstanceKey,
        caller: &mut Caller,
    ) -> Result<(), String> {
        let ProcInstanceKey {
            decl: def,
            args,
            signature,
        } = key;
        let row = (def, args);
        if self.specialization_instance(key).is_some() {
            return Ok(());
        }
        let demand = self.new_demand(def, caller)?;
        let id = ProcInstId::from_u32(
            u32::try_from(self.instances.len()).expect("procedure instance overflow"),
        );
        let first = || ProcedureRow::Selected(SmallVec::from_slice(&[id]));
        let (scope, bindings) = match self.specializations.get_mut(&row) {
            Some(ProcedureRow::Selected(ids)) => {
                let owner = ids[0];
                ids.push(id);
                (self.instances[owner].scope, InstanceBindings::Shared(owner))
            },
            Some(prepared @ ProcedureRow::Prepared(_)) => {
                let ProcedureRow::Prepared(parameters) = std::mem::replace(prepared, first())
                else {
                    unreachable!("row was prepared by #modify");
                };
                let (scope, bindings) = *parameters;
                (scope, InstanceBindings::Owned(bindings))
            },
            None => {
                let (scope, bindings) = self.bind_complete_parameters(def, args)?;
                self.specializations.insert(row, first());
                (scope, InstanceBindings::Owned(bindings))
            },
        };
        let decl = self.defs[def];
        let body = self.reserve_fragment(decl.file);
        let proc = self.issue_procedure(Procedure {
            origin: ProcOrigin::Specialized(id),
            file: decl.file,
            span: decl.span,
            body,
        });
        // A row owns one scope even when several ABIs select it. Keep the
        // first owner for shared interfaces, but distinguish body-local ones.
        match &bindings {
            InstanceBindings::Owned(_) => {
                self.scopes[scope].kind = ScopeKind::ProcedureParameters(proc);
            },
            InstanceBindings::Shared(_) => {
                self.generic_scopes
                    .detached
                    .insert(body, Specialization::Procedure(id));
            },
        }
        // A literal may already have taken its result from the callback slot.
        let infer_result =
            self.pool.proc_sig(signature).returns.is_empty() && self.infers_result(def);
        if infer_result {
            self.register(
                decl.file,
                decl.span,
                FacetKey::Header(HeaderKey::ArrowInputs(id)),
                Lane::Pure,
                1,
                id.to_u32(),
            );
        }
        self.instances.push(Instance {
            infer_result,
            demand,
            def,
            args,
            signature,
            scope,
            proc,
            bindings,
        });
        self.register(
            decl.file,
            decl.span,
            FacetKey::Header(HeaderKey::Instance(id)),
            Lane::Pure,
            1,
            id.to_u32(),
        );
        self.register(
            decl.file,
            decl.span,
            FacetKey::Body(proc, 0),
            Lane::Pure,
            4,
            id.to_u32(),
        );
        Ok(())
    }

    // Infer once from the original expression. Checking a callback's type
    // must not make its executable body or its ordinary defaults live.
    pub(super) fn instance_header(&self, task: Task, id: ProcInstId) -> Report {
        let instance = &self.instances[id];
        if task.key != FacetKey::Header(self.instance_inputs(id)) {
            // The input types alone may already rule out this candidate.
            // Never demand an arrow's body to rediscover that rejection.
            let inputs = match self.header(HeaderKey::ArrowInputs(id)) {
                Ok(Header::Procedure(inputs)) => inputs,
                Ok(Header::RejectedInstance(key)) => return rejected_instance(*key),
                Ok(_) => unreachable!("arrow inputs have an instance header"),
                Err(wait) => return self.wait(wait, task.span),
            };
            let signature = match self.inferred_signature(instance.proc) {
                Ok(signature) => signature,
                Err(wait) => return self.wait(wait, task.span),
            };
            let header = ProcedureHeader {
                signature,
                ..inputs.clone()
            };
            return Outcome::Ready(Value::Header(Box::new(Header::Procedure(header)))).into();
        }
        self.with_projection_reader(task, |reader| {
            let source = match self.header(HeaderKey::Decl(instance.def)) {
                Ok(Header::Procedure(header)) => header,
                Ok(_) => return self.unsupported(task, "specialization source is not a procedure"),
                Err(wait) => return self.wait(wait, task.span),
            };
            let prototype = self
                .pool
                .intern_type(TypeView::Procedure(instance.signature));
            let bindings = instance.bindings(&self.instances);
            let ty = match specialize_type(self, prototype, bindings, reader) {
                Ok(Ok(ty)) => ty,
                Ok(Err(SpecializationError::Rejected(key))) => return rejected_instance(key),
                Ok(Err(reason)) => return self.unsupported(task, reason.render(self)),
                Err(wait) => return self.wait(wait, task.span),
            };
            let TypeView::Procedure(signature) = self.pool.type_view(ty) else {
                unreachable!("signature substitution preserved procedure kind");
            };
            let sig = self.pool.proc_sig(signature);
            let mut params = source.params.clone();
            // The final slots are the fixed `$$` formals in declaration order.
            // Pair them from the back: an extent or lexical parent with the
            // same name must not turn a runtime argument into its constant.
            let mut row = self.pool.poly_args(instance.args).iter().rev();
            for (param, &ty) in params.iter_mut().zip(&sig.params).rev() {
                param.ty = ty;
                if param.binder == ParameterBinder::AutoBake
                    && matches!(
                        row.next().expect("admitted automatic parameter"),
                        PolyArg::Type(_)
                    )
                {
                    param.binder = ParameterBinder::Runtime;
                }
                if param.default.is_some() && param.captures_value() {
                    // This argument was already evaluated to select the row.
                    // Never re-run its default or recapture its caller syntax.
                    let value = param.captured_value(&self.pool, bindings);
                    param.default = Some(ParameterDefault::Captured(value));
                }
            }
            let mut variadic = source.variadic;
            if let (Some(pack), Some(ty)) = (&mut variadic, sig.varargs.element()) {
                pack.ty = ty;
            }
            let header = ProcedureHeader {
                generics: None,
                proc: Some(instance.proc),
                signature,
                params,
                results: source.results.clone(),
                variadic,
                linkage: source.linkage.clone(),
                policy: source.policy,
                deprecated: source.deprecated,
                generic: false,
                has_modify: false,
            };
            Outcome::Ready(Value::Header(Box::new(Header::Procedure(header)))).into()
        })
    }

    pub(super) fn bind_poly(
        &mut self,
        decl: Decl,
        scope: ScopeId,
        name: SymId,
        ty: BinderType,
        arg: PolyArg,
    ) -> Result<(), String> {
        let pattern = matches!(ty, BinderType::Pattern(_)) && matches!(arg, PolyArg::Const(_));
        let (declared, interface) = ty.declaration();
        let (value, declared_ty) = self.poly_binding_value(name, declared, arg)?;
        let ty = if matches!(ty, BinderType::Declared(..)) {
            jai_check::rules::captured_parameter_type(self, value, declared_ty)
        } else {
            declared_ty
        };
        self.generic_scopes
            .bindings
            .insert((scope, name), Some(arg));
        let binding = if !pattern && type_binders(&self.pool, ty).is_empty() {
            super::bootstrap::Binding::parameter(self, scope, value, ty, interface)
        } else {
            // A binding's constant may already be known while its authored
            // type still names preceding parameters (e.g. (Key_Type) -> u32).
            // Resolve that type in the ordinary value facet, where it can wait
            // for any concrete aggregate applications it discovers.
            super::bootstrap::Binding::DependentConstant(value, ty, interface)
        };
        self.bind(decl.file, scope, name, decl.span, binding);
        Ok(())
    }

    pub(super) fn poly_binding_value(
        &self,
        name: SymId,
        ty: Option<TypeId>,
        arg: PolyArg,
    ) -> Result<(ConstId, TypeId), String> {
        Ok(match arg {
            PolyArg::Type(ty) => (self.pool.intern_const(ConstView::Type(ty)), TypeId::TYPE),
            PolyArg::Const(value) => (value, match ty {
                Some(ty) => ty,
                None => match self.pool.const_view(value) {
                    ConstView::I64(_) => TypeId::S64,
                    ConstView::U64(_) => TypeId::U64,
                    ConstView::Wide(value) => value.default_type(),
                    ConstView::F32(_) => TypeId::F32,
                    ConstView::F64(_) | ConstView::Decimal { .. } => TypeId::F64,
                    ConstView::Bool(_) => TypeId::BOOL,
                    ConstView::Null => TypeId::NULL,
                    ConstView::String(_) | ConstView::Bytes(_) => TypeId::STRING,
                    ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => view.ty,
                    ConstView::Placed(placed) => placed.ty,
                    ConstView::Aggregate(aggregate) => aggregate.ty,
                    _ => return Err(format!("value binder ${name} has no concrete type")),
                },
            }),
        })
    }

    pub(super) fn concrete_parameter_type(
        &self,
        scope: ScopeId,
        ty: TypeId,
        reader: &mut jai_check::ProjectionReader<'_>,
    ) -> Fact<Result<TypeId, SpecializationError>> {
        let names = type_binders(&self.pool, ty);
        let mut bindings = PolyBindings::default();
        for name in names {
            let Some(value) = self.polymorphic_binding(scope, name) else {
                return Ok(Err(SpecializationError::Unbound));
            };
            assert!(bindings.bind(name, value));
        }
        specialize_type(self, ty, &bindings, reader)
    }

    pub(super) fn specialize_struct(
        &mut self,
        def: DefId,
        args: PolyArgsId,
        caller: &mut Caller,
    ) -> Result<(), String> {
        if self.generic_scopes.struct_keys.contains_key(&(def, args)) {
            return Ok(());
        }
        let demand = self.new_demand(def, caller)?;
        let decl = self.defs[def];
        let mut header = match self.header(HeaderKey::Decl(def)) {
            Ok(Header::Aggregate(header)) => header.clone(),
            _ => return Err("specialization owner is not a checked aggregate template".into()),
        };
        let args_row = self.pool.poly_args(args);
        if header.parameters().is_empty() || header.binding_count(&self.pool) != args_row.len() {
            return Err("aggregate specialization argument count differs from template".into());
        }
        let slots: SmallVec<[_; 4]> = header
            .specialization_binders(&self.pool)
            .zip(args_row.iter().copied())
            .collect();
        let template = self.pool.nominal(header.nominal);
        let nominal = self.pool.register_nominal(NominalDecl {
            kind: template.kind,
            name: template.name,
            file: self.files[decl.file].file,
            range: decl.span,
            parent: template.parent,
            template: Some((header.template_id().expect("aggregate template"), args)),
        });
        // A specialization owns its parameters as namespace members. Bind
        // them once, in the same scope that will admit its authored declarations.
        let scope = self.new_scope(Some(decl.scope), ScopeKind::AggregateMembers(nominal));
        for ((name, binder), arg) in slots {
            self.bind_poly(decl, scope, name, binder, arg)?;
        }
        header.nominal = nominal;
        header.ty = self.pool.nominal(nominal).ty;
        header.template = None;
        let fragment = self.reserve_fragment(decl.file);
        let id = self.generic_scopes.structs.push(StructInstance {
            demand,
            header,
            scope,
            fragment,
        });
        self.generic_scopes.struct_keys.insert((def, args), id);
        self.generic_scopes.struct_nominals.insert(nominal, id);
        self.nominal_defs.insert(nominal, def);
        self.register(
            decl.file,
            decl.span,
            FacetKey::Nominal(NominalKey::Instance(id)),
            Lane::Pure,
            0,
            id.to_u32(),
        );
        self.register(
            decl.file,
            decl.span,
            FacetKey::AggregateShape(nominal),
            Lane::Pure,
            2,
            nominal.to_u32(),
        );
        Ok(())
    }

    pub(super) fn admit_template_default(
        &mut self,
        key: TemplateDefaultKey,
        caller: &mut Caller,
    ) -> Result<(), String> {
        if self.generic_scopes.defaults.contains_key(&key) {
            return Ok(());
        }
        let def = key.decl;
        let decl = self.defs[def];
        let Header::Aggregate(template) = self
            .header(HeaderKey::Decl(def))
            .map_err(|wait| format!("template header is not ready: {wait:?}"))?
        else {
            return Err("a template default needs an aggregate template".into());
        };
        let param = key.parameter_index();
        let Some(parameter) = template.parameters().get(param) else {
            return Err("template default parameter is out of range".into());
        };
        let Some(jai_check::ParameterDefault::Value(site)) = parameter.default else {
            return Err("template parameter has no default expression".into());
        };
        // An introducing default supplies evidence itself. Other defaults
        // still receive their concrete incoming type (not the hook's output).
        let introduces_type = !template.introduced_by(&self.pool, param).1.is_empty();
        let expected = (!introduces_type).then_some(parameter.ty);
        let mut args = self.pool.poly_args(key.prefix).iter().copied();
        let mut bindings = SmallVec::<[_; 4]>::new();
        for (name, binder) in template.binders_before(&self.pool, param) {
            let arg = args.next().ok_or("incomplete template default prefix")?;
            bindings.push((name, binder, arg));
        }
        if args.next().is_some() {
            return Err("excess arguments in template default prefix".into());
        }
        let demand = self.new_demand(def, caller)?;
        let scope = self.new_scope(Some(decl.scope), ScopeKind::Parameters);
        for (name, binder, arg) in bindings {
            self.bind_poly(decl, scope, name, binder, arg)?;
        }
        let stage = self
            .generic_scopes
            .stages
            .push((Stage::Default(def, scope), demand));
        self.generic_scopes.defaults.insert(key, TemplateDefault {
            scope,
            site,
            expected,
            stage,
        });
        self.register(
            decl.file,
            decl.span,
            FacetKey::ComptimeEval(EvalKey::SignatureType(key)),
            Lane::Pure,
            3,
            def.to_u32(),
        );
        Ok(())
    }

    pub(super) fn template_default_value(&self, task: Task, key: TemplateDefaultKey) -> Report {
        self.with_projection_reader(task, |reader| {
            let TemplateDefault {
                scope,
                site,
                expected,
                ..
            } = self.generic_scopes.defaults[&key];
            let expected = match expected {
                None => jai_check::ExpectedType::None,
                Some(ty) => match self.concrete_parameter_type(scope, ty, reader) {
                    Ok(Ok(ty)) => jai_check::ExpectedType::Concrete(ty),
                    Ok(Err(SpecializationError::Unbound)) => {
                        return self
                            .unsupported(task, "template default type has an unbound parameter");
                    },
                    Ok(Err(reason)) => return self.unsupported(task, reason.render(self)),
                    Err(wait) => return self.wait(wait, task.span),
                },
            };
            let Some(fragment) = self.fragments.get(site.fragment.to_u32()) else {
                return self.unsupported(task, "missing template default expression fragment");
            };
            let input = jai_check::ConstExpressionInput {
                consumer: task.key,
                scope,
                fragment_id: site.fragment,
                fragment,
                expected,
            };
            let mut diagnostics = jai_core::DiagSink::default();
            let mut bypasses = Vec::new();
            let checked = jai_check::check_const_at(
                self,
                input,
                LocalExprId::from_u32(site.index),
                &mut diagnostics,
                &mut bypasses,
            );
            super::tasks::report(checked, &diagnostics, bypasses, |result| {
                Value::Const(result.value, result.ty)
            })
        })
    }

    pub(super) fn admit_expansion(
        &mut self,
        task: Task,
        site: ExprRef,
        proc: ProcId,
    ) -> Result<(), String> {
        if self.expansions.contains_key(&(site, proc)) {
            return Ok(());
        }
        let call = NodeRef {
            fragment: site.fragment,
            index: site.id.to_u32(),
        };
        let plan = self.expansion_plan(task, call, proc)?;
        self.resume_inline(
            call,
            plan.fragment,
            jai_check::body::InlineSource::Call(proc),
        );
        self.expansions.insert((site, proc), plan);
        Ok(())
    }

    pub(super) fn admit_for_expansion(
        &mut self,
        task: Task,
        site: StmtRef,
        proc: ProcId,
    ) -> Result<(), String> {
        if self
            .generic_scopes
            .for_expansions
            .contains_key(&(site, proc))
        {
            return Ok(());
        }
        let call = NodeRef {
            fragment: site.fragment,
            index: site.id.to_u32(),
        };
        let plan = self.expansion_plan(task, call, proc)?;
        self.resume_inline(
            call,
            plan.fragment,
            jai_check::body::InlineSource::For(proc),
        );
        self.generic_scopes
            .for_expansions
            .insert((site, proc), plan);
        Ok(())
    }

    fn expansion_plan(
        &mut self,
        task: Task,
        call_site: NodeRef,
        proc: ProcId,
    ) -> Result<ExpansionPlan, String> {
        let procedure = self.procs[proc];
        let def = self
            .authored_definition(procedure.origin)
            .ok_or("expansion producer has no authored definition")?;
        let decl = self.defs[def];
        let caller_scope = self.fragment_scope(task, call_site.fragment);
        let caller_ctx = self
            .fragments
            .get(call_site.fragment.to_u32())
            .ok_or("expansion caller is missing its source")?
            .context();
        let def_scope = self.procedure_scope(procedure.origin, decl.file);
        let Some(fragment) = self.authored_procedure_fragment(def) else {
            return Err("expansion body could not be lowered".into());
        };
        let scope = self.new_scope(Some(def_scope), ScopeKind::Block);
        let context = self.syntax.append(SyntaxContextKind::Expand {
            caller_ctx,
            caller_scope,
            def_ctx: fragment.context(),
            def_scope,
            expand_local_scope: scope,
            call_site,
        });
        let fragment = fragment.instantiated(FragmentOrigin::Expand { call_site }, context);
        let id = self.reserve_fragment(decl.file);
        assert!(
            self.fragments
                .insert(id.to_u32(), Box::new(fragment))
                .is_ok()
        );
        self.expansion_scopes.insert(id, scope);
        Ok(ExpansionPlan {
            fragment: id,
            constant_empty_pack: self.basic_assertion_source(proc).is_some(),
            lexical_owner: self.local_proc_owners.get(&def).copied(),
        })
    }
}
