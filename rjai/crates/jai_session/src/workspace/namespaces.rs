//! Aggregate declarations contribute names independently of instance storage.
//! Index immediate declarations on first namespace or shape demand.

mod enum_values;
mod selection;

use jai_check::{AnonymousTypeRef, ParameterInterface, ProcedureTypeId, ProcedureTypeRef};
use jai_intern::{ConstView, NominalDecl, NominalKind};
use jai_ir::{DeclTarget, DeclarationKind, FragmentRoot, Initializer, TypeSyntaxAggregateKind};

use super::*;

/// Local evaluations are keyed by the occurrence and the publications that
/// can affect it. Two lexical interpretations of a literal have different
/// bodies, but identical directive indices in the same authored syntax.
/// Share a key only: admission always receives the actual body and scope.
#[derive(Default)]
pub(super) struct LocalRuns {
    sites: Map<jai_check::LocalRun, EvalId>,
    // Both maps stay empty until a literal captures argument publications.
    first: Map<jai_check::AnonymousProcRef, (FragmentId, ScopeId)>,
    variants: Map<FragmentId, LiteralVariant>,
}

struct LiteralVariant {
    source: (FragmentId, ScopeId),
    context: Option<jai_check::ArgumentContextId>,
}

impl LocalRuns {
    fn register_literal(
        &mut self,
        site: jai_check::AnonymousProcRef,
        body: (FragmentId, ScopeId),
        original: impl FnOnce(jai_check::AnonymousProcRef) -> Option<(FragmentId, ScopeId)>,
    ) {
        let context = site.context;
        // The first variant need not be the one with an empty delta.
        let source = if context.is_some() {
            let base = jai_check::AnonymousProcRef {
                context: None,
                ..site
            };
            *self
                .first
                .entry(base)
                .or_insert_with(|| original(base).unwrap_or(body))
        } else if let Some(&first) = self.first.get(&site) {
            first
        } else {
            return;
        };
        self.variants
            .insert(body.0, LiteralVariant { source, context });
    }

    pub(super) fn literal_context(
        &self,
        fragment: FragmentId,
    ) -> Option<jai_check::ArgumentContextId> {
        self.variants.get(&fragment)?.context
    }

    fn key(&self, mut request: jai_check::LocalRun) -> jai_check::LocalRun {
        if let Some(variant) = self.variants.get(&request.site.fragment) {
            (request.site.fragment, request.activation) = variant.source;
        }
        request
    }

    pub(super) fn get(&self, request: jai_check::LocalRun) -> Option<EvalId> {
        self.sites.get(&self.key(request)).copied()
    }

    fn insert(&mut self, request: jai_check::LocalRun, id: EvalId) {
        let key = self.key(request);
        self.sites.insert(key, id);
    }
}

/// Describing a callback does not schedule any of its default expressions.
/// Trials can issue immutable descriptions; only the coordinator may publish
/// the runtime slots, once a consumer needs names or defaults.
#[derive(Default)]
pub(super) struct ProcedureTypes(jai_core::ShardedInterner<ProcedureType, 0, 8>);

struct ProcedureType {
    site: ProcedureTypeRef,
    // Two signatures with the same ABI can expose different nested interfaces.
    nested: Box<[Option<ParameterInterface>]>,
    results: Box<[Option<ParameterInterface>]>,
    params: std::sync::OnceLock<(ScopeId, RuntimeParameters)>,
}

impl std::ops::Index<ProcedureTypeId> for ProcedureTypes {
    type Output = RuntimeParameters;

    fn index(&self, id: ProcedureTypeId) -> &Self::Output {
        self.parameters(id).expect("admitted procedure type")
    }
}

impl ProcedureTypes {
    fn entry(&self, id: ProcedureTypeId) -> &ProcedureType {
        self.0.get(id.to_u32()).expect("issued procedure type")
    }

    fn intern(
        &self,
        site: ProcedureTypeRef,
        nested: impl Iterator<Item = Option<ParameterInterface>> + Clone,
        results: impl Iterator<Item = Option<ParameterInterface>> + Clone,
    ) -> ProcedureTypeId {
        use std::hash::BuildHasher;
        let hash = rustc_hash::FxBuildHasher;
        ProcedureTypeId::from_u32(self.0.intern_with(
            hash.hash_one(site),
            |entry| {
                entry.site == site
                    && entry.nested.iter().copied().eq(nested.clone())
                    && entry.results.iter().copied().eq(results.clone())
            },
            |entry| hash.hash_one(entry.site),
            |_| ProcedureType {
                site,
                nested: nested.clone().collect(),
                results: results.clone().collect(),
                params: Default::default(),
            },
        ))
    }

    pub(super) fn describe(
        &self,
        site: ProcedureTypeRef,
        header: &jai_check::ProcedureHeader,
    ) -> ProcedureTypeId {
        let params = header
            .params
            .iter()
            .rposition(|p| p.interface.is_some())
            .map_or(0, |i| i + 1);
        let results = header
            .results
            .iter()
            .rposition(|r| r.interface.is_some())
            .map_or(0, |i| i + 1);
        self.intern(
            site,
            header.params[..params].iter().map(|p| p.interface),
            header.results[..results].iter().map(|r| r.interface),
        )
    }

    pub(super) fn result(
        &self,
        id: ProcedureTypeId,
        index: usize,
    ) -> Option<(ParameterInterface, ScopeId)> {
        let entry = self.entry(id);
        let interface = entry.results.get(index).copied().flatten()?;
        // A storage annotation can capture local constants. A deferred inline
        // annotation is already bound to its declaration's instance.
        let scope = entry
            .params
            .get()
            .map_or(entry.site.scope, |(scope, _)| *scope);
        Some((interface, scope))
    }

    pub(super) fn bind(
        &self,
        id: ProcedureTypeId,
        scope: ScopeId,
        signature: jai_intern::ProcSigId,
    ) -> ProcedureTypeId {
        let entry = self.entry(id);
        let site = ProcedureTypeRef {
            scope,
            signature,
            ..entry.site
        };
        if site == entry.site {
            return id;
        }
        self.intern(
            site,
            entry.nested.iter().copied(),
            entry.results.iter().copied(),
        )
    }

    pub(super) fn site(&self, id: ProcedureTypeId) -> ProcedureTypeRef {
        self.entry(id).site
    }

    pub(super) fn parameters(&self, id: ProcedureTypeId) -> Fact<&RuntimeParameters> {
        self.entry(id)
            .params
            .get()
            .map(|(_, params)| params)
            .ok_or(WaitTarget::ProcedureType(id))
    }
}

#[derive(Default)]
pub(super) struct AggregateNamespaces {
    pub anonymous: Map<AnonymousTypeRef, NominalId>,
    pub shapes: Map<NominalId, AnonymousShape>,
    pending_fields: Map<NominalId, PendingFields>,
    selections: selection::Selections,
    enums: Map<NominalId, enum_values::EnumSources>,
    pub(super) padding_ordinals: Map<DefId, usize>,
    scopes: Map<NominalId, ScopeId>,
    pub inline_regions: rustc_hash::FxHashSet<jai_check::StmtRef>,
}

impl AggregateNamespaces {
    pub(super) fn has_field_index(&self, owner: NominalId) -> bool {
        self.selections.has_field_index(owner)
    }
}

// A member can determine a later field's extent. Only that member and
// declarations it demands in this exact instance can read the prefix.
struct PendingFields {
    readers: rustc_hash::FxHashSet<FacetKey>,
    types: rustc_hash::FxHashMap<SymId, TypeId>,
}

pub(super) struct AnonymousShape {
    pub header: jai_check::AggregateHeader,
    pub fragment: FragmentId,
    pub source: FragmentId,
    pub backing: Option<jai_ir::LocalTypeId>,
    pub tag: Option<jai_ir::UnionTag>,
}

impl Workspace {
    pub(super) fn query_field_type(
        &self,
        owner: NominalId,
        consumer: FacetKey,
        name: SymId,
        span: TextRange,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Fact<Option<TypeId>> {
        if let Some(result) = self.selection_field_type(owner, consumer, name, span, bypasses) {
            return result;
        }
        let key = FacetKey::AggregateShape(owner);
        match self.facets.get(key) {
            Some(FacetSlot::Ready(Value::Shape(shape))) => {
                Ok(shape.fields.named(name).map(|(_, f)| f.ty))
            },
            // An uninstantiated template supplies a namespace but no storage.
            Some(FacetSlot::Ready(Value::Unit)) => Ok(None),
            None => self
                .aggregate_names
                .pending_fields
                .get(&owner)
                .filter(|fields| fields.readers.contains(&consumer))
                .map(|fields| fields.types.get(&name).copied())
                .ok_or(key.into()),
            _ => Err(key.into()),
        }
    }

    /// Include #run evaluations as well as the checkers they directly or
    /// transitively demand. Each step must belong to this exact instance.
    pub(super) fn field_owner(&self, key: FacetKey) -> Option<NominalId> {
        let mut scope = match key {
            FacetKey::Header(HeaderKey::Decl(def)) | FacetKey::Value(def) => self.defs[def].scope,
            FacetKey::Body(proc, _) | FacetKey::BodyCheck(proc, _) => {
                let procedure = self.procs[proc];
                self.procedure_scope(procedure.origin, procedure.file)
            },
            FacetKey::ComptimeEval(EvalKey::Site(id)) => self.evaluations[id].scope,
            FacetKey::MemberSelection(site) => return self.active_owner(site),
            FacetKey::FieldType(owner, _) => return Some(owner),
            _ => return None,
        };
        loop {
            match self.scopes[scope].kind {
                ScopeKind::AggregateMembers(owner) | ScopeKind::EnumInitializer(owner, _) => {
                    return Some(owner);
                },
                ScopeKind::LocalLevel { .. }
                | ScopeKind::Block
                | ScopeKind::LocalImports(_)
                | ScopeKind::HostRun(_) => {
                    scope = self.scopes[scope].parent?;
                },
                _ => return None,
            }
        }
    }

    pub(super) fn commit_field_prefix(&mut self, owner: NominalId, report: &mut Report) {
        if !matches!(report.outcome, Outcome::Blocked(..)) {
            self.finish_field_sources(owner);
        }
        if let Outcome::Blocked(WaitTarget::Facet(member), _) = report.outcome
            && self.field_owner(member) == Some(owner)
            && let Some(draft) = report.draft.as_deref_mut()
        {
            self.aggregate_names
                .pending_fields
                .insert(owner, PendingFields {
                    readers: Default::default(),
                    types: draft.take_field_types(),
                });
            if !draft.has_shape_progress() {
                report.draft = None;
            }
        }
    }

    /// Before dispatching the next wave no pure reader still borrows the
    /// prefix. Transfer it back to the parked checker without copying.
    pub(super) fn resume_field_prefix(
        &mut self,
        owner: NominalId,
        draft: Option<&mut jai_check::BodyDraft>,
    ) {
        if let Some(prefix) = self.aggregate_names.pending_fields.remove(&owner)
            && let Some(draft) = draft
        {
            draft.restore_field_types(prefix.types);
        }
    }

    pub(super) fn forward_field_prefix(&mut self, caller: FacetKey, dependency: FacetKey) -> bool {
        if self.forward_selection(caller, dependency) {
            return true;
        }
        if !self.aggregate_names.pending_fields.is_empty()
            && let Some(owner) = self.field_owner(dependency)
            && let Some(fields) = self.aggregate_names.pending_fields.get_mut(&owner)
            && (caller == FacetKey::AggregateShape(owner) || fields.readers.contains(&caller))
        {
            return fields.readers.insert(dependency);
        }
        false
    }

    /// Resolve only authored Preload declarations. A missing namespace yields
    /// its owner's exact shape facet, not a miss on the child name.
    pub(super) fn preload_descriptor(&self, name: &str) -> Result<Option<NominalId>, FacetKey> {
        let mut path = name.split('.');
        let root = path.next().expect("split always has a first component");
        let Some(mut nominal) = self.descriptors.get(&SymId::intern(root)).copied() else {
            return Ok(None);
        };
        for component in path {
            let scope = self
                .aggregate_names
                .scopes
                .get(&nominal)
                .ok_or(FacetKey::AggregateShape(nominal))?;
            let [def] = self.scopes[*scope].direct_declarations_named(SymId::intern(component))
            else {
                return Ok(None);
            };
            let Some((child, _)) = self.defs[*def].nominal else {
                return Ok(None);
            };
            nominal = child;
        }
        Ok(Some(nominal))
    }

    pub(super) fn ready_aggregate_scope(&self, nominal: NominalId) -> Fact<ScopeId> {
        if let Some(&scope) = self.aggregate_names.scopes.get(&nominal) {
            return Ok(scope);
        }
        let Some(&def) = self.nominal_defs.get(&nominal) else {
            return Err(FacetKey::AggregateShape(nominal).into());
        };
        self.header(HeaderKey::Decl(def))?;
        Err(WaitTarget::AggregateNamespace(nominal))
    }

    pub(super) fn ready_aggregate_member(
        &self,
        nominal: NominalId,
        name: SymId,
        reader: Option<FacetKey>,
    ) -> Fact<Option<AggregateMember>> {
        // Builtin-only Context has no source namespace.
        if !self.nominal_defs.contains_key(&nominal)
            && !self.aggregate_names.shapes.contains_key(&nominal)
        {
            return Ok(None);
        }
        let scope = self.ready_aggregate_scope(nominal)?;
        let direct = self.scopes[scope].direct_declarations_named(name);
        if direct.is_empty() {
            self.await_qualified(scope, name, reader)?;
        }
        let procedures = direct.iter().any(|&def| self.is_procedure(def));
        if procedures && self.aggregate_names.selections.has_pending(scope) {
            return Ok(Some(AggregateMember::Candidates(scope)));
        }
        if direct.is_empty() || procedures {
            for selected in self.scopes[scope].module_selections(self) {
                if selected?.contains(&name) {
                    return Ok(Some(AggregateMember::Candidates(scope)));
                }
            }
        }
        Ok(match direct {
            [] => None,
            // A specialization binds its parameters in this lexical scope too.
            // They project through each receiver, not as static declarations
            // shared by all promotion paths to the same instance.
            [def] if self.bindings.contains_key(def) => None,
            [def] => Some(AggregateMember::Single(*def)),
            _ => Some(AggregateMember::Candidates(scope)),
        })
    }

    pub(super) fn aggregate_fragment(&self, def: DefId, id: FragmentId) -> Option<&Fragment> {
        self.fragment(id, || {
            // Bindings and member scopes belong to each instance, but all resume
            // the same declaration's member syntax on the same token stream.
            let (_, owner) = self.defs[def].nominal?;
            if id != owner {
                let body = self.aggregate_fragment(def, owner)?;
                return body.subfragment(body.root());
            }
            let declaration = self.declaration_fragment(def)?;
            let FragmentRoot::Declaration(decl) = declaration.root() else {
                return None;
            };
            let Initializer::Aggregate(aggregate) = declaration.declaration(decl).initializer
            else {
                return None;
            };
            declaration.lower_aggregate_body(aggregate)
        })
    }

    pub(super) fn admit_anonymous_type(
        &mut self,
        caller: &mut instantiation::Caller,
        site: AnonymousTypeRef,
        local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        if self.aggregate_names.anonymous.contains_key(&site) {
            return Ok(());
        }
        self.enter_defaults(caller)?;
        let file = self.owner(site.fragment);
        let scope = local.parent.unwrap_or(site.activation);
        let parent = match caller.key {
            // An aggregate member can be the first consumer of an
            // unrelated default. It doesn't declare the default's types.
            _ if caller.in_default() => None,
            FacetKey::AggregateShape(id) | FacetKey::FieldType(id, _) => Some(id),
            FacetKey::AggregateAssert(_) => match self.scopes[scope].kind {
                ScopeKind::AggregateMembers(id) => Some(id),
                _ => None,
            },
            _ => None,
        };
        let origin = self
            .fragments
            .get(site.fragment.to_u32())
            .ok_or("anonymous type has no source fragment")?;
        let aggregate = origin.aggregate(site.id);
        let (kind, storage) = match aggregate.kind {
            TypeSyntaxAggregateKind::Struct => {
                (jai_check::AggregateKind::Struct, NominalKind::Struct)
            },
            TypeSyntaxAggregateKind::Union => (jai_check::AggregateKind::Union, NominalKind::Union),
            TypeSyntaxAggregateKind::Enum => (jai_check::AggregateKind::Enum, NominalKind::Enum),
            TypeSyntaxAggregateKind::EnumFlags => {
                (jai_check::AggregateKind::EnumFlags, NominalKind::Enum)
            },
            _ => return Err("anonymous aggregate is not a storage type".into()),
        };
        if aggregate.parameters.is_some() {
            let (Some(name), Some((decl, span))) = (local.name, local.aggregate) else {
                return Err("anonymous aggregate cannot have an unbound parameter list".into());
            };
            let kind = match storage {
                NominalKind::Struct => DeclKind::Struct,
                NominalKind::Union => DeclKind::Union,
                NominalKind::Enum => DeclKind::Enum,
                NominalKind::DistinctAlias => unreachable!(),
            };
            let scope = self.local_definition_scope(file, scope, span, local, None);
            let header = self.reserve_fragment(file);
            self.inherit_specialization(caller, header);
            let row = Member {
                source: DeclarationSource::Fragment(site.fragment, decl),
                target: 0,
                name,
                span,
                kind,
            };
            let def = self.add_fragment_declaration(parent, row, file, scope, header);
            self.scopes[scope].declare(name, def).map_err(|_| {
                format!("admitting local type {name} would change an earlier lookup")
            })?;
            let (nominal, _) = self.defs[def].nominal.expect("aggregate declaration");
            self.aggregate_names.anonymous.insert(site, nominal);
            return Ok(());
        }
        let backing = aggregate.backing;
        let tag = aggregate.tag;
        let layout_modifiers = aggregate.layout_modifiers(origin, site.fragment);
        let metadata = jai_check::AggregateMetadata::from_source(origin, aggregate)
            .map_err(|_| "aggregate note is not valid UTF-8")?;
        let span = aggregate
            .syntax
            .and_then(|at| origin.syntax_span(at))
            .unwrap_or(aggregate.body_range);
        let fragment = origin
            .lower_aggregate_body(site.id)
            .ok_or("anonymous aggregate body could not be lowered")?;
        let nominal = self.pool.register_nominal(NominalDecl {
            kind: storage,
            name: local.name.unwrap_or_else(|| SymId::intern("<anonymous>")),
            file: self.files[file].file,
            range: span,
            parent,
            template: None,
        });
        let scope = self.local_definition_scope(file, scope, span, local, Some(nominal));
        let members = self.new_scope(Some(scope), ScopeKind::AggregateMembers(nominal));
        let id = self.reserve_fragment(file);
        self.inherit_specialization(caller, id);
        let rows = fragment_rows(id, &fragment);
        assert!(
            self.fragments
                .insert(id.to_u32(), Box::new(fragment))
                .is_ok()
        );
        self.index_aggregate_members(nominal, rows, file, members, Some(id));
        self.aggregate_names.shapes.insert(nominal, AnonymousShape {
            header: jai_check::AggregateHeader {
                layout_modifiers,
                nominal,
                ty: self.pool.nominal(nominal).ty,
                kind,
                backing: None,
                tag: None,
                metadata,
                template: None,
            },
            fragment: id,
            source: site.fragment,
            backing,
            tag,
        });
        self.aggregate_names.anonymous.insert(site, nominal);
        self.register(
            file,
            span,
            FacetKey::AggregateShape(nominal),
            Lane::Pure,
            2,
            nominal.to_u32(),
        );
        Ok(())
    }

    pub(super) fn index_aggregate_namespace(&mut self, nominal: NominalId) {
        if self.aggregate_names.scopes.contains_key(&nominal) {
            return;
        }
        let Some(&def) = self.nominal_defs.get(&nominal) else {
            return;
        };
        let Ok(Header::Aggregate(header)) = self.header(HeaderKey::Decl(def)) else {
            return;
        };
        let concrete = header.parameters().is_empty()
            || self.generic_scopes.struct_nominals.contains_key(&nominal);
        let decl = self.defs[def];
        let Some((_, id)) = decl.nominal else { return };
        let (id, instance_scope) =
            self.generic_scopes
                .struct_nominals
                .get(&nominal)
                .map_or((id, None), |&instance| {
                    let instance = &self.generic_scopes.structs[instance];
                    (instance.fragment, Some(instance.scope))
                });
        let Some(fragment) = self.aggregate_fragment(def, id) else {
            return;
        };
        let rows = fragment_rows(id, fragment);
        let scope = instance_scope.unwrap_or_else(|| {
            self.new_scope(Some(decl.scope), ScopeKind::AggregateMembers(nominal))
        });
        self.index_aggregate_members(nominal, rows, decl.file, scope, concrete.then_some(id));
    }

    pub(super) fn admit_member_region(
        &mut self,
        task: Task,
        site: jai_check::StmtRef,
    ) -> Result<(), String> {
        let (FacetKey::AggregateShape(nominal) | FacetKey::TemplateShape(nominal)) = task.key
        else {
            return Err("member region has no aggregate owner".into());
        };
        // Inline selections can be retried. Concrete selections instead consume
        // their unique producer in publish_selection before declaring its roots.
        if self.aggregate_names.inline_regions.insert(site) {
            self.declare_region(nominal, site)
                .map_err(|diag| diag.message)?;
        }
        Ok(())
    }

    fn declare_region(
        &mut self,
        nominal: NominalId,
        site: jai_check::StmtRef,
    ) -> Result<ScopeId, Diag> {
        let fragment = self
            .fragments
            .get(site.fragment.to_u32())
            .expect("active member source");
        let rows = member_rows(site.fragment, fragment, site.id);
        let scope = self
            .ready_insertion(site.fragment)
            .map_or(self.aggregate_names.scopes[&nominal], |source| source.scope);
        // Inserted names are local before a hygiene redirect, but they name
        // members of the destination aggregate, not a second set of values.
        self.scopes[scope].kind = ScopeKind::AggregateMembers(nominal);
        self.declare_members(nominal, rows, self.owner(site.fragment), scope)?;
        Ok(scope)
    }

    pub(super) fn publish_assertions(
        &mut self,
        nominal: NominalId,
        assertions: &[jai_check::AggregateAssertion],
        demands: &mut Vec<FacetKey>,
    ) {
        for &assertion in assertions {
            let site = assertion.site;
            let fragment = self
                .fragments
                .get(site.fragment.to_u32())
                .expect("checked aggregate source");
            let key = FacetKey::AggregateAssert(assertion);
            self.register(
                self.owner(site.fragment),
                fragment.stmt_span(site.id),
                key,
                Lane::Pure,
                3,
                nominal.to_u32(),
            );
            demands.push(key);
        }
    }

    fn index_aggregate_members(
        &mut self,
        nominal: NominalId,
        rows: Vec<Member>,
        file: ScopeFileId,
        scope: ScopeId,
        concrete: Option<FragmentId>,
    ) {
        debug_assert_eq!(
            self.scopes[scope].kind,
            ScopeKind::AggregateMembers(nominal)
        );
        self.aggregate_names.scopes.insert(nominal, scope);
        let has_members = !rows.is_empty();
        self.declare_members(nominal, rows, file, scope)
            .expect("initial members precede lookup");
        if let Some(fragment) = concrete
            && let FragmentRoot::Statement(id) = self
                .fragments
                .get(fragment.to_u32())
                .expect("member source")
                .root()
        {
            let root = jai_check::StmtRef { fragment, id };
            if has_members && self.pool.nominal(nominal).kind != jai_intern::NominalKind::Enum {
                self.aggregate_names.selections.begin_fields(nominal, root);
            }
            self.index_selectors(nominal, root, scope, &[]);
        }
    }

    fn declare_members(
        &mut self,
        nominal: NominalId,
        rows: Vec<Member>,
        file: ScopeFileId,
        scope: ScopeId,
    ) -> Result<(), Diag> {
        let is_enum = self.pool.nominal(nominal).kind == NominalKind::Enum;
        // member_rows emits a declaration's bindings consecutively. A shared
        // annotation denotes one type here just as it does at file scope.
        let mut previous = None;
        for row in rows {
            if is_enum
                && row.kind == DeclKind::Const
                && jai_check::EnumVariant::binding(row.name).is_none()
            {
                continue;
            }
            let name = row.name;
            let namespace = self.aggregate_names.scopes[&nominal];
            if self.aggregate_names.selections.protects(namespace, name) {
                return Err(diagnostic(
                    self.files[file].file,
                    row.span,
                    "SCOPE_MUTATION",
                    format!("admitting {name} would change an earlier lookup"),
                ));
            }
            let header = match previous {
                Some((source, header)) if source == row.source => header,
                _ => self.reserve_fragment(file),
            };
            previous = Some((row.source, header));
            let def = self.add_aggregate_member(nominal, row, file, scope, header);
            if scope != namespace {
                self.scopes[scope]
                    .declare(name, def)
                    .expect("insertion-local scope");
            }
            self.scopes[namespace]
                .declare(name, def)
                .expect("aggregate member scope");
        }
        Ok(())
    }

    pub(super) fn add_aggregate_member(
        &mut self,
        parent: NominalId,
        row: Member,
        file: ScopeFileId,
        scope: ScopeId,
        header: FragmentId,
    ) -> DefId {
        self.add_fragment_declaration(Some(parent), row, file, scope, header)
    }

    fn add_fragment_declaration(
        &mut self,
        parent: Option<NominalId>,
        row: Member,
        file: ScopeFileId,
        scope: ScopeId,
        header: FragmentId,
    ) -> DefId {
        let def = DefId::from_u32(u32::try_from(self.defs.len()).expect("declaration overflow"));
        let kind = row.kind;
        // Enum constants depend on the backing type and progression. Generated
        // files may carry a syntax error outside the declaration fragment.
        let literal = if kind == DeclKind::Const
            && let DeclarationSource::Fragment(id, decl) = row.source
            && parent.is_some_and(|id| self.pool.nominal(id).kind != NominalKind::Enum)
            && !self.source(file).is_generated()
            && let Some(fragment) = self.fragments.get(id.to_u32())
        {
            jai_check::MemberLiteral::check(&self.pool, fragment, decl, row.target)
        } else {
            None
        };
        self.declaration_sources.insert(def, DeclarationBinding {
            source: row.source,
            target: row.target,
            literal,
        });
        let nominal = match kind {
            DeclKind::Struct | DeclKind::Union | DeclKind::Enum => {
                let kind = match kind {
                    DeclKind::Struct => NominalKind::Struct,
                    DeclKind::Union => NominalKind::Union,
                    _ => NominalKind::Enum,
                };
                let nominal = self.pool.register_nominal(NominalDecl {
                    kind,
                    name: row.name,
                    file: self.files[file].file,
                    range: row.span,
                    parent,
                    template: None,
                });
                let fragment = self.reserve_fragment(file);
                self.nominal_defs.insert(nominal, def);
                self.register(
                    file,
                    row.span,
                    FacetKey::Nominal(NominalKey::Decl(def)),
                    Lane::Pure,
                    0,
                    def.to_u32(),
                );
                self.register(
                    file,
                    row.span,
                    FacetKey::AggregateShape(nominal),
                    Lane::Pure,
                    2,
                    def.to_u32(),
                );
                Some((nominal, fragment))
            },
            _ => None,
        };
        let proc = (kind == DeclKind::Proc).then(|| {
            let body = self.reserve_fragment(file);
            self.issue_procedure(Procedure {
                origin: ProcOrigin::Declaration(def),
                file,
                span: row.span,
                body,
            })
        });
        assert_eq!(
            self.defs.push(Decl {
                file,
                authored: None,
                scope,
                name: row.name,
                kind,
                span: row.span,
                header,
                proc,
                nominal
            }),
            def
        );
        self.register(
            file,
            row.span,
            FacetKey::Header(HeaderKey::Decl(def)),
            Lane::Pure,
            1,
            def.to_u32(),
        );
        if matches!(kind, DeclKind::Const | DeclKind::Alias) {
            self.register(
                file,
                row.span,
                FacetKey::Value(def),
                Lane::Pure,
                3,
                def.to_u32(),
            );
        }
        if let Some(proc) = proc {
            self.register(
                file,
                row.span,
                FacetKey::Body(proc, 0),
                Lane::Pure,
                4,
                proc.to_u32(),
            );
        }
        def
    }

    pub(super) fn authored_procedure_header(&self, def: DefId) -> Option<&jai_ir::Procedure> {
        let header = self.declaration_fragment(def)?;
        Some(header.procedure(Self::procedure_id(header)?))
    }

    fn procedure_id(header: &Fragment) -> Option<jai_ir::LocalProcId> {
        if let FragmentRoot::Expression(expr) = header.root()
            && let jai_ir::ExprView::Procedure { header: id }
            | jai_ir::ExprView::Lambda {
                header: Some(id), ..
            } = header.expr(expr)
        {
            return Some(id);
        }
        let FragmentRoot::Declaration(decl) = header.root() else {
            return None;
        };
        let Initializer::Procedure(proc) = header.declaration(decl).initializer else {
            return None;
        };
        Some(proc)
    }

    /// The coordinator already owns one revision-zero body per procedure.
    /// Bakes, nested declarations and module instances can share the source
    /// with a different procedure; only those need a second level of sharing.
    pub(super) fn concrete_procedure_fragment(&self, def: DefId) -> Option<Fragment> {
        let decl = self.defs[def];
        if decl.authored.is_some()
            && matches!(
                self.modules[self.files[decl.file].module].origin,
                ModuleOrigin::Authored
            )
            && !self.bakes.headers.contains_key(&def)
        {
            let header = self.declaration_fragment(def)?;
            header.lower_single_procedure_body(Self::procedure_id(header)?)
        } else {
            self.authored_procedure_fragment(def)
        }
    }

    pub(super) fn authored_procedure_fragment(&self, def: DefId) -> Option<Fragment> {
        let header = self.declaration_fragment(def)?;
        header.lower_procedure_body(Self::procedure_id(header)?)
    }

    /// One ordinary value facet per captured site. First demand asks the
    /// parked owner for the value; publication wakes that exact reader even
    /// when the owner's body is still waiting on its detached child.
    pub(super) fn commit_local_captures(
        &mut self,
        task: Task,
        report: &mut Report,
        recheck: &mut Vec<Recheck>,
    ) {
        if let FacetKey::Value(def) = task.key
            && matches!(report.outcome, Outcome::Blocked(..))
            && let Some(&bootstrap::Binding::Forward(request)) = self.bindings.get(&def)
        {
            self.request_lexical(LexicalRequest::Constant(request), recheck);
        }
        if let Some(draft) = report.draft.as_mut() {
            for (def, constant) in draft.take_captured_constants() {
                let Some(binding) = self.bindings.get_mut(&def) else {
                    unreachable!("admitted local")
                };
                let bootstrap::Binding::Forward(request) = *binding else {
                    // An enclosing retry may have checked this local again.
                    continue;
                };
                *binding = constant.into();
                self.retire_lexical(request.producer(), |r| {
                    r == LexicalRequest::Constant(request)
                });
                // The value task may already be running in this wave, before
                // its wait on the owner has been recorded by the coordinator.
                recheck.push(Recheck::Partial(FacetKey::Value(def)));
            }
        }
    }

    pub(super) fn publish_history(
        &mut self,
        file: ScopeFileId,
        table: ScopeId,
        span: TextRange,
        changes: Vec<jai_check::body::LocalChange>,
    ) {
        use jai_check::body::LocalEntry;
        for change in changes {
            let value = match change.value {
                LocalEntry::Known(binding) => binding,
                LocalEntry::Issue(capture) => jai_check::SnapshotBinding::Definition(
                    self.local_capture_id(file, table, span, change.name, capture),
                ),
            };
            self.scopes[table].append_local(change.at, change.name, change.promoted, value);
        }
    }

    pub(super) fn publish_local_capture(
        &mut self,
        file: ScopeFileId,
        table: ScopeId,
        span: TextRange,
        name: SymId,
        capture: jai_check::body::LocalCapture,
    ) {
        if let jai_check::body::LocalCapture::PendingProcedure(site, owner) = capture {
            self.scopes[table].capture_procedure(name, site, owner);
            return;
        }
        let def = self.local_capture_id(file, table, span, name, capture);
        self.declare_source_name(table, name, def)
            .expect("new lexical capture scope");
    }

    fn local_capture_id(
        &mut self,
        file: ScopeFileId,
        table: ScopeId,
        span: TextRange,
        name: SymId,
        capture: jai_check::body::LocalCapture,
    ) -> DefId {
        use jai_check::body::LocalCapture;
        match capture {
            LocalCapture::Declaration(def) => def,
            LocalCapture::ConstantProjection(field) => self.issue_binding(
                file,
                table,
                name,
                span,
                bootstrap::Binding::ConstantProjection(field),
            ),
            LocalCapture::PendingProcedure(..) => {
                unreachable!("procedure retains its issuing site")
            },
            LocalCapture::Constant(value, location) => {
                // A declaration exported by generated text belongs to a
                // different source buffer than either of its readers.
                let source = location.and_then(|site| {
                    let fragment = self.signature_fragment(site.fragment)?;
                    let range = fragment.syntax_span(fragment.declaration(site.id).syntax)?;
                    Some((self.owner(site.fragment), range))
                });
                let (origin, range) = source.unwrap_or((file, TextRange::new(0, 0)));
                self.issue_binding(origin, table, name, range, value.into())
            },
            LocalCapture::Receiver(ty) => self.issue_binding(
                file,
                table,
                name,
                span,
                bootstrap::Binding::StaticReceiver(ty),
            ),
            LocalCapture::Pending { site, owner } => self.retain_forward(table, name, site, owner),
        }
    }

    pub(super) fn local_definition_scope(
        &mut self,
        file: ScopeFileId,
        parent: ScopeId,
        span: TextRange,
        local: jai_check::LocalAdmission,
        nominal: Option<NominalId>,
    ) -> ScopeId {
        let mut scope = parent;
        for (index, level) in local.levels.into_iter().enumerate().rev() {
            let siblings = level.siblings.map(|key| {
                if let Some(&known) = self.local_proc_scopes.get(&key) {
                    known
                } else {
                    let table = self.new_scope(Some(scope), ScopeKind::Block);
                    self.local_proc_scopes.insert(key, table);
                    table
                }
            });
            // Keep borrowed caller indexes and projected arms private to this
            // reader. Neither may add procedures to the splice's own table.
            let mut projected = level.sources;
            if let (Some(table), Some((fragment, activation, _))) = (siblings, level.siblings) {
                let mut i = 0;
                while i < projected.len() {
                    if !projected[i].shared_by(fragment, activation) {
                        i += 1;
                    } else {
                        self.scopes[table].register_siblings(projected.swap_remove(i));
                    }
                }
            }
            let imports = level.imports;
            if projected.is_empty()
                && level.base.is_none()
                && level.overlay.is_empty()
                && (index != 0 || local.name.is_none())
            {
                // Reuse a single existing table only if its continuation is
                // exactly this definition's outer environment.
                match (siblings, imports) {
                    (None, None) => continue,
                    (Some(table), None) | (None, Some(table))
                        if self.scopes[table].parent == Some(scope) =>
                    {
                        scope = table;
                        continue;
                    },
                    _ => {},
                }
            }
            scope = self.new_scope(Some(scope), ScopeKind::LocalLevel { siblings, imports });
            for source in projected {
                self.scopes[scope].register_siblings(source);
            }
            self.scopes[scope].attach_snapshot(
                level.base,
                level.receivers,
                local.name.filter(|_| index == 0),
            );
            self.publish_history(file, scope, span, level.overlay);
        }
        if let (Some(name), Some(nominal)) = (local.name, nominal) {
            let value = self
                .pool
                .intern_const(ConstView::Type(self.pool.nominal(nominal).ty));
            self.bind(
                file,
                scope,
                name,
                span,
                bootstrap::Binding::Constant(value, TypeId::TYPE, None),
            );
        }
        scope
    }

    pub(super) fn admit_local_run(
        &mut self,
        caller: &mut instantiation::Caller,
        request: jai_check::LocalRun,
        run_use: jai_ir::ResultUse,
        local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        if self.local_runs.get(request).is_some() {
            return Ok(());
        }
        let earlier = self.previous_run(request);
        if let Some(eval) = earlier
            && matches!(
                self.facets.get(FacetKey::ComptimeEval(EvalKey::Site(eval))),
                Some(FacetSlot::Ready(Value::Run(_)))
            )
        {
            self.local_runs.insert(request, eval);
            return Ok(());
        }
        self.enter_defaults(caller)?;
        let parent = self
            .fragments
            .get(request.site.fragment.to_u32())
            .ok_or("local #run source is not published")?;
        let node = parent.directive(request.site.id);
        let file = self.owner(request.site.fragment);
        let assertion = node.kind == jai_ir::DirectiveKind::Assert;
        let fragment = if assertion {
            // The optional message is checked only after a failed condition.
            parent
                .list(node.arguments)
                .next()
                .and_then(|expr| parent.subfragment(FragmentRoot::Expression(expr)))
        } else if let jai_ir::DirectivePayload::Run {
            body: Some(anchor), ..
        } = node.payload
        {
            parent.lower_syntax_body(anchor)
        } else {
            parent
                .list(node.arguments)
                .next_back()
                .and_then(|operand| match parent.expr(operand) {
                    jai_ir::ExprView::Procedure { header }
                        if matches!(request.kind, jai_check::LocalRunKind::InsertBody(_)) =>
                    {
                        parent.lower_procedure_body(header)
                    },
                    jai_ir::ExprView::Block { body } => {
                        parent.subfragment(FragmentRoot::Statement(body))
                    },
                    _ => parent.subfragment(FragmentRoot::Expression(operand)),
                })
        }
        .ok_or("invalid local #run operand")?;
        let span = node.span;
        let mut parent = local.parent.unwrap_or(request.activation);
        if matches!(node.payload, jai_ir::DirectivePayload::Run {
            host: true,
            ..
        }) {
            parent = self.host_run_scope(file, parent);
        }
        let scope = self.local_definition_scope(file, parent, span, local, None);
        let eval =
            EvalId::from_u32(u32::try_from(self.evaluations.len()).expect("evaluation overflow"));
        let body = self.reserve_fragment(file);
        assert!(
            self.fragments
                .insert(body.to_u32(), Box::new(fragment))
                .is_ok()
        );
        let proc = self.issue_local_procedure(caller, Procedure {
            origin: ProcOrigin::Run(eval),
            file,
            span,
            body,
        });
        let selector = match caller.key {
            FacetKey::MemberSelection(site) => Some(site),
            FacetKey::Body(proc, _) | FacetKey::BodyCheck(proc, _) => {
                match self.procs[proc].origin {
                    ProcOrigin::Run(parent) => self.evaluations[parent].source.selector(),
                    _ => None,
                }
            },
            _ => None,
        };
        self.evaluations.push(EvalSite {
            proc,
            scope,
            source: EvalSource::Local {
                request,
                run_use,
                selector,
                assertion,
            },
        });
        self.local_runs.insert(request, eval);
        if let Some(old) = earlier {
            // A blocked outer run still needs its new scope, but a child
            // may have completed before the outer operand suspended.
            let site = self.evaluations[old];
            self.retries
                .child(body, scope, self.procs[site.proc].body, site.scope);
        }
        self.resume_run(request, body);
        self.register(
            file,
            span,
            FacetKey::Body(proc, 0),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        self.register(
            file,
            span,
            FacetKey::ComptimeEval(EvalKey::Site(eval)),
            Lane::Coordinator,
            5,
            eval.to_u32(),
        );
        Ok(())
    }

    /// Optional demands follow lexical ownership, not the current reader. A
    /// used child of a specialization can itself be an ordinary declaration;
    /// checking its unused siblings or children could instantiate the template
    /// again with different arguments, indefinitely.
    fn concrete_scope(&self, mut scope: ScopeId) -> bool {
        loop {
            match self.scopes[scope].kind {
                // Procedure specializations and bakes. Module parameter scopes
                // are also excluded: imports are never additional roots.
                ScopeKind::Parameters | ScopeKind::ProcedureParameters(_) => return false,
                ScopeKind::AggregateMembers(owner)
                    if self.generic_scopes.struct_nominals.contains_key(&owner)
                        || self.facets.is_registered(FacetKey::TemplateShape(owner)) =>
                {
                    return false;
                },
                _ => {},
            }
            let Some(parent) = self.scopes[scope].parent else {
                return true;
            };
            scope = parent;
        }
    }

    /// Admission has established the lexical environment. A pointer need not
    /// read the shape of an anonymous aggregate, even in a field or signature.
    pub(super) fn demand_unused_local(&self, target: WaitTarget, demands: &mut Vec<FacetKey>) {
        match target {
            WaitTarget::LocalProcedure(site @ jai_check::LocalCallable::Named(_)) => {
                let decl = self.defs[self.local_procs[&site]];
                if self.is_program_file(decl.file) && self.concrete_scope(decl.scope) {
                    self.demand_definition(decl, demands);
                }
            },
            WaitTarget::AnonymousType(site) if self.is_program_file(self.owner(site.fragment)) => {
                let id = self.aggregate_names.anonymous[&site];
                let scope = self.nominal_defs.get(&id).map_or_else(
                    || self.aggregate_names.scopes[&id],
                    |&def| self.defs[def].scope,
                );
                if self.concrete_scope(scope) {
                    demands.push(FacetKey::AggregateShape(id));
                }
            },
            _ => {},
        }
    }

    /// Only a published layout has a complete set of active member regions.
    pub(super) fn demand_unused_members(&self, nominal: NominalId, demands: &mut Vec<FacetKey>) {
        let Ok(scope) = self.ready_aggregate_scope(nominal) else {
            return;
        };
        if self.concrete_scope(scope) {
            for (_, def) in self.scopes[scope].direct_declarations() {
                let decl = self.defs[def];
                if self.is_program_file(decl.file) {
                    self.demand_definition(decl, demands);
                }
            }
        }
    }

    pub(super) fn admit_local_procedure(
        &mut self,
        caller: &mut instantiation::Caller,
        site: jai_check::LocalCallable,
        local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        if self.local_procs.contains_key(&site) {
            return Ok(());
        }
        self.enter_defaults(caller)?;
        let (source, root, owner_scope) = match site {
            jai_check::LocalCallable::Named(site) => (
                site.fragment,
                FragmentRoot::Declaration(site.decl),
                site.owner_scope,
            ),
            jai_check::LocalCallable::Literal {
                fragment,
                expr,
                owner_scope,
                ..
            } => (fragment, FragmentRoot::Expression(expr), owner_scope),
        };
        let level = local.levels.first();
        let sibling_key = level.and_then(|l| l.siblings);
        let imports = level.and_then(|l| l.imports);
        let owner = jai_check::ExpansionOwner {
            fragment: source,
            block: sibling_key.and_then(|(_, _, block)| block),
            imports,
            enclosing_loop: local.enclosing_loop,
        };
        let source_fragment = self
            .fragments
            .get(source.to_u32())
            .ok_or("local procedure source is not published")?;
        let header = source_fragment
            .subfragment(root)
            .ok_or("local procedure source is not published")?;
        let file = self.owner(source);
        let span = header.span();
        let (name, scope) = if let FragmentRoot::Declaration(decl) = root {
            let decl = header.declaration(decl);
            let [DeclTarget::Bind { name, .. }] = decl.targets.as_ref() else {
                return Err("local procedure needs a named binding".into());
            };
            if !matches!(decl.initializer, Initializer::Procedure(_))
                || decl.kind != DeclarationKind::Constant
            {
                return Err("local procedure needs a constant procedure initializer".into());
            }
            let name = name.symbol;
            // Siblings share a block, not every active scope of the fragment.
            // A forward call may admit an inner procedure before any outer one.
            let parent = local.parent.unwrap_or(owner_scope);
            let scope = self.local_definition_scope(file, parent, span, local, None);
            let siblings =
                self.local_proc_scopes[&sibling_key.ok_or("missing named procedure block")?];
            let def =
                DefId::from_u32(u32::try_from(self.defs.len()).expect("declaration overflow"));
            self.scopes[siblings].declare(name, def).map_err(|_| {
                format!("admitting local procedure {name} would change an earlier lookup")
            })?;
            (name, scope)
        } else {
            // Preserve a direct constant's spelling for specialization traces.
            // The declaration, not the literal, owns the lexical binding.
            let name = if let (FragmentRoot::Declaration(id), FragmentRoot::Expression(expr)) =
                (source_fragment.root(), root)
                && let jai_ir::Declaration {
                    kind: DeclarationKind::Constant,
                    targets,
                    initializer: Initializer::Values(list),
                    ..
                } = source_fragment.declaration(id)
                && let [DeclTarget::Bind { name, .. }] = targets.as_ref()
                && source_fragment.list(*list).eq([expr])
            {
                name.symbol
            } else {
                SymId::EMPTY
            };
            (
                name,
                self.local_definition_scope(
                    file,
                    local.parent.unwrap_or(owner_scope),
                    span,
                    local,
                    None,
                ),
            )
        };
        let def = DefId::from_u32(u32::try_from(self.defs.len()).expect("declaration overflow"));
        let header_id = self.reserve_fragment(file);
        assert!(
            self.fragments
                .insert(header_id.to_u32(), Box::new(header))
                .is_ok()
        );
        let body = self.reserve_fragment(file);
        let proc = self.issue_local_procedure(caller, Procedure {
            origin: ProcOrigin::Declaration(def),
            file,
            span,
            body,
        });
        assert_eq!(
            self.defs.push(Decl {
                file,
                authored: None,
                scope,
                name,
                kind: DeclKind::Proc,
                span,
                header: header_id,
                proc: Some(proc),
                nominal: None,
            }),
            def
        );
        self.register(
            file,
            span,
            FacetKey::Header(HeaderKey::Decl(def)),
            Lane::Pure,
            1,
            def.to_u32(),
        );
        self.register(
            file,
            span,
            self.proc_facet(proc),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        self.local_procs.insert(site, def);
        self.local_proc_owners.insert(def, owner);
        // Admission alone doesn't demand the body. A caller, procedure value
        // or explicit unused-declaration check can now select it.
        Ok(())
    }

    pub(super) fn admit_procedure_type(
        &mut self,
        id: ProcedureTypeId,
        local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        let entry = self.procedure_types.entry(id);
        if entry.params.get().is_some() {
            return Ok(());
        }
        let site = entry.site;
        let ir = self
            .fragments
            .get(site.fragment.to_u32())
            .ok_or("procedure type has no source fragment")?;
        let span = ir.span();
        let mut params = self.runtime_parameters(site, &entry.nested)?;
        let file = self.owner(site.fragment);
        let scope = self.local_definition_scope(
            file,
            local.parent.unwrap_or(site.scope),
            span,
            local,
            None,
        );
        self.register_bound_defaults(
            file,
            scope,
            DefaultOwner::Annotation(id),
            &mut params.fixed,
            &mut params.variadic,
        );
        assert!(
            self.procedure_types
                .entry(id)
                .params
                .set((scope, params))
                .is_ok()
        );
        Ok(())
    }

    /// Join the syntax-owned parameter names and recipes to the selected
    /// signature once.
    fn runtime_parameters(
        &self,
        site: jai_check::ProcedureTypeRef,
        interfaces: &[Option<jai_check::ParameterInterface>],
    ) -> Result<RuntimeParameters, String> {
        let ir = self
            .fragments
            .get(site.fragment.to_u32())
            .ok_or("procedure parameters have no source fragment")?;
        let procedure = ir.procedure(site.header);
        let sig = self.pool.proc_sig(site.signature);
        let mut fixed = Vec::with_capacity(sig.params.len());
        let mut variadic = None;
        for parameter in &procedure.params {
            let default = parameter
                .default
                .map(|expr| jai_check::ParameterDefault::from_expr(ir, site.fragment, expr));
            let formal = |name, ty| jai_check::ParameterHeader {
                interface: None,
                stage: jai_check::BindingStage::INDEPENDENT,
                using: parameter.using,
                name,
                ty,
                default,
                binder: jai_check::ParameterBinder::Runtime,
            };
            if parameter.spread.is_some() {
                let name = parameter
                    .bindings
                    .first()
                    .map_or(SymId::EMPTY, |binding| binding.name.symbol);
                variadic = Some(formal(name, sig.varargs.element().unwrap_or(TypeId::ANY)));
                continue;
            }
            for i in 0..parameter.bindings.len().max(1) {
                let name = parameter
                    .bindings
                    .get(i)
                    .map_or(SymId::EMPTY, |binding| binding.name.symbol);
                let &ty = sig
                    .params
                    .get(fixed.len())
                    .ok_or("more procedure parameters than runtime slots")?;
                let mut param = formal(name, ty);
                param.interface = interfaces.get(fixed.len()).copied().flatten();
                fixed.push(param);
            }
        }
        if fixed.len() != sig.params.len() {
            return Err("fewer procedure parameters than runtime slots".into());
        }
        Ok(RuntimeParameters {
            checks: super::procedure_checks(procedure),
            fixed: fixed.into_boxed_slice(),
            variadic,
        })
    }

    pub(super) fn admit_anonymous_procedure(
        &mut self,
        caller: &mut instantiation::Caller,
        site: jai_check::AnonymousProcRef,
        mut local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        if self.anonymous_proc_map.contains_key(&site) {
            return Ok(());
        }
        self.enter_defaults(caller)?;
        let source_fragment = self
            .fragments
            .get(site.fragment.to_u32())
            .ok_or_else(|| "anonymous procedure source fragment was not published".to_string())?;
        let header_id = match source_fragment.expr(site.expr) {
            jai_ir::ExprView::Procedure { header }
            | jai_ir::ExprView::Lambda {
                header: Some(header),
                ..
            } => header,
            _ => return Err("anonymous procedure site is not a procedure expression".into()),
        };
        let header = source_fragment.procedure(header_id);
        let no_debug = procedure_no_debug(header);
        let body_kind = if site.infer_return {
            jai_check::BodyKind::Inferred
        } else if !header.explicit_returns
            && self.pool.proc_sig(site.signature).returns.is_empty()
            && matches!(
                source_fragment.expr(site.expr),
                jai_ir::ExprView::Lambda { .. }
            )
        {
            jai_check::BodyKind::EffectArrow
        } else {
            jai_check::BodyKind::Procedure
        };
        let span = source_fragment.expr_span(site.expr);
        let file = self.owner(site.fragment);
        let body = source_fragment
            .lower_procedure_body(header_id)
            .ok_or_else(|| "anonymous procedure body could not be lowered".to_string())?;
        let results = std::mem::take(&mut local.results);
        let mut params = self.runtime_parameters(
            jai_check::ProcedureTypeRef {
                fragment: site.fragment,
                header: header_id,
                scope: site.owner_scope,
                context: site.context,
                signature: site.signature,
            },
            &local.parameter_interfaces,
        )?;
        let scope = self.local_definition_scope(
            file,
            local.parent.unwrap_or(site.owner_scope),
            span,
            local,
            None,
        );
        let body_id = self.reserve_fragment(file);
        assert!(
            self.fragments
                .insert(body_id.to_u32(), Box::new(body))
                .is_ok()
        );
        let idx = u32::try_from(self.anonymous_procs.len()).expect("anonymous procedure overflow");
        let proc = self.issue_local_procedure(caller, Procedure {
            origin: ProcOrigin::Anonymous(idx),
            file,
            span,
            body: body_id,
        });
        self.register_bound_defaults(
            file,
            scope,
            DefaultOwner::Procedure(proc),
            &mut params.fixed,
            &mut params.variadic,
        );
        self.local_runs
            .register_literal(site, (body_id, scope), |base| {
                let &index = self.anonymous_proc_map.get(&base)?;
                let original = &self.anonymous_procs[index as usize];
                Some((self.procs[original.proc].body, original.scope))
            });
        self.anonymous_procs.push(AnonymousProc {
            scope,
            signature: site.signature,
            body_kind,
            policy: site.policy,
            no_debug,
            results,
            params,
            proc,
        });
        self.anonymous_proc_map.insert(site, idx);
        self.retry_literal(site, body_id, scope);
        self.resume_literal(site, body_id);
        self.register(
            file,
            span,
            self.proc_facet(proc),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        Ok(())
    }
}

pub(super) struct Member {
    pub source: DeclarationSource,
    pub target: u32,
    pub name: SymId,
    pub span: TextRange,
    pub kind: DeclKind,
}

fn fragment_rows(id: FragmentId, fragment: &Fragment) -> Vec<Member> {
    let FragmentRoot::Statement(root) = fragment.root() else {
        return Vec::new();
    };
    member_rows(id, fragment, root)
}

fn member_rows(id: FragmentId, fragment: &Fragment, root: jai_ir::LocalStmtId) -> Vec<Member> {
    let mut rows = Vec::new();
    for (stmt, decl_id) in jai_check::member_region_declarations(fragment, root) {
        let decl = fragment.declaration(decl_id);
        let kind = match decl.initializer {
            Initializer::Aggregate(id) => match fragment.aggregate(id).kind {
                TypeSyntaxAggregateKind::Struct => DeclKind::Struct,
                TypeSyntaxAggregateKind::Union => DeclKind::Union,
                TypeSyntaxAggregateKind::Enum | TypeSyntaxAggregateKind::EnumFlags => {
                    DeclKind::Enum
                },
                _ => continue,
            },
            Initializer::Procedure(_) => DeclKind::Proc,
            _ if decl.kind == DeclarationKind::Constant => DeclKind::Const,
            _ => continue,
        };
        for (target, item) in decl.targets.iter().enumerate() {
            let DeclTarget::Bind { name, .. } = *item else {
                continue;
            };
            rows.push(Member {
                source: DeclarationSource::Fragment(id, decl_id),
                target: u32::try_from(target).expect("binding target overflow"),
                name: name.symbol,
                span: fragment.stmt_span(stmt),
                kind,
            });
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_instances_share_member_syntax_but_not_layout() {
        use crate::scheduler::{Runner, SessionStep};

        jai_base::run_on_compiler_stack(|| {
            let path = Path::new("/instances.jai");
            let mut world = Workspace::new(
                path,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap();
            let source = r#"
                Parcel :: struct(N: s64) { payload: [N] u8; }
                Shipment :: struct { a: Parcel(3); b: Parcel(6); c: Parcel(8); }
            "#;
            let file = world.admit_source(path, source.as_bytes().into());
            let root = FacetKey::FileIndex(world.admit_file(file, PROGRAM));
            let mut runner = Runner::new(world, [root], 1, false, false, None);
            let mut comptime = Comptime::new(&crate::SessionConfig::default());
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let (world, report) = runner.into_parts();
            assert!(report.diagnostics.is_empty(), "{:?}", report.diagnostics);

            let member = |id: FragmentId| {
                let body = world.fragments.get(id.to_u32()).unwrap();
                let FragmentRoot::Statement(root) = body.root() else {
                    panic!("expected member block")
                };
                let (_, field) = jai_check::member_region_declarations(body, root)
                    .next()
                    .unwrap();
                body.declaration(field)
            };
            let template = world
                .defs
                .iter()
                .find(|def| def.name.as_str() == "Parcel")
                .unwrap()
                .nominal
                .unwrap()
                .1;
            let mut sizes = Vec::new();
            for instance in world.generic_scopes.structs.iter() {
                assert_ne!(instance.fragment, template);
                assert!(std::ptr::eq(member(template), member(instance.fragment)));
                sizes.push(
                    world
                        .aggregate_shape(instance.header.nominal)
                        .unwrap()
                        .layout
                        .size,
                );
            }
            sizes.sort_unstable();
            assert_eq!(sizes, [3, 6, 8]);
        });
    }

    #[test]
    fn callback_sites_keep_trial_metadata_separate() {
        let sites = ProcedureTypes::default();
        let site = ProcedureTypeRef {
            fragment: FragmentId::ROOT,
            header: jai_ir::LocalProcId::from_u32(0),
            scope: ScopeId::from_u32(0),
            context: None,
            signature: jai_intern::ProcSigId::from_u32(0),
        };
        let trial = sites.intern(
            site,
            [Some(ParameterInterface::Erased)].into_iter(),
            std::iter::empty(),
        );
        let nested = Some(ParameterInterface::Named(trial));
        let selected = sites.intern(site, [nested].into_iter(), std::iter::empty());
        assert_ne!(trial, selected);
        let factory = sites.intern(site, std::iter::empty(), [nested].into_iter());
        assert_ne!(factory, selected);
        let scope = ScopeId::from_u32(1);
        let bound = sites.bind(factory, scope, site.signature);
        assert_eq!(
            sites.result(bound, 0),
            Some((ParameterInterface::Named(trial), scope))
        );
        assert!(sites.parameters(bound).is_err());
        assert_eq!(
            selected,
            sites.intern(site, [nested].into_iter(), std::iter::empty())
        );
        let child = sites.bind(selected, ScopeId::from_u32(1), site.signature);
        assert_ne!(child, selected);
        assert_eq!(sites.entry(child).nested.as_ref(), &[nested]);
        assert_ne!(
            sites.bind(selected, site.scope, jai_intern::ProcSigId::from_u32(1)),
            selected
        );
        assert!(
            matches!(sites.parameters(selected), Err(WaitTarget::ProcedureType(id)) if id == selected)
        );
    }
}
