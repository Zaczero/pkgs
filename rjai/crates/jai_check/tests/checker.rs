//! Public-path witnesses from authored IR through the checker boundary.

use std::sync::atomic::{AtomicUsize, Ordering};

use jai_base::{FileId, TextRange};
use jai_check::*;
use jai_core::{DiagSink, SymId};
use jai_intern::{
    ConstId, ConstView, InferredBinder, InternPool, NominalDecl, NominalId, NominalKind, PolyArg,
    PolyArgsId, ProcSig, SyntaxContextId, TargetLayoutSpec, TypeId,
};
use jai_ir::{
    Fragment, FragmentId, FragmentRoot, Initializer, IrFile, NodeRef, ROOT_SYNTAX_CONTEXT,
};
use rustc_hash::FxHashMap;

const ROOT: ScopeId = ScopeId::from_u32(0);
const PROC: ProcId = ProcId::from_u32(0);
const DEF: DefId = DefId::from_u32(0);
const SITE: EvalId = EvalId::from_u32(0);
const FILE: FileId = FileId(7);

const EXPANSION: FragmentId = FragmentId::from_u32(10);
const EXPANSION_CONTEXT: SyntaxContextId = SyntaxContextId::from_u32(1);
const INSERTED: FragmentId = FragmentId::from_u32(11);
const CODE: CodeId = CodeId::from_u32(4);

fn expanded(fragment: Fragment) -> Fragment {
    let call_site = NodeRef {
        fragment: FragmentId::ROOT,
        index: 0,
    };
    fragment.instantiated(
        jai_ir::FragmentOrigin::Expand { call_site },
        EXPANSION_CONTEXT,
    )
}

fn projection_reader<'a>(
    bypasses: &'a mut Vec<PendingBypass>,
    reads: &'a mut FacetReads,
) -> ProjectionReader<'a> {
    ProjectionReader {
        consumer: FacetKey::Body(PROC, 0),
        span: TextRange::new(0, 0),
        type_query: false,
        bypasses,
        reads,
    }
}

#[test]
fn bound_member_projection_records_shape_and_header_reads() {
    use jai_check::rules::generics::{PolyBindings, specialize_type};
    use jai_intern::TypeView;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        b"Container :: struct { stored: s32; }".as_slice().into(),
    );
    let (container, shape) =
        authored_aggregate(&mut world, &file, "Container", NominalKind::Struct);
    world.extra_shapes.insert(container.nominal, shape);
    let alias = DefId::from_u32(1);
    let item = SymId::intern("Item");
    world.members.insert((container.nominal, item), alias);
    world
        .extra_headers
        .insert(alias, Header::Alias(TypeId::U8.into()));

    let name = SymId::intern("T");
    let owner = world.pool.intern_type(TypeView::PolymorphicVar(name));
    let mut bindings = PolyBindings::default();
    assert!(bindings.bind(name, PolyArg::Type(container.ty)));
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    for (name, ty) in [(SymId::intern("stored"), TypeId::S32), (item, TypeId::U8)] {
        let pattern = world.pool.intern_type(TypeView::MemberType {
            owner,
            name,
            allow_field: true,
        });
        assert_eq!(
            specialize_type(&world, pattern, &bindings, &mut reader)
                .unwrap()
                .unwrap(),
            ty,
        );
    }
    assert_eq!(reads.as_slice(), [
        FacetKey::AggregateShape(container.nominal),
        FacetKey::Header(HeaderKey::Decl(alias)),
    ]);
}

struct Inlined {
    plan: ExpansionPlan,
    expansion: Fragment,
    inserted: Fragment,
    destination: InsertDestination,
    for_owner: Option<FragmentId>,
    hooks: jai_ir::InsertHooks,
}

struct World {
    pool: InternPool,
    scopes: Vec<Scope>,
    edges: Vec<UsingEdge>,
    using: Vec<Option<ResolvedUsing>>,
    cyclic: bool,
    has_run: bool,
    header: Option<Header>,
    nominal: Option<TypeId>,
    shape: Option<AggregateShape>,
    extra_shapes: FxHashMap<NominalId, AggregateShape>,
    members: FxHashMap<(NominalId, SymId), DefId>,
    extra_headers: FxHashMap<DefId, Header>,
    values: FxHashMap<DefId, ConstId>,
    import_reads: AtomicUsize,
    header_reads: AtomicUsize,
    inline: Option<Inlined>,
    signature_ir: Option<Fragment>,
    flags: Option<TypeId>,
    chosen_struct: Option<(DefId, jai_intern::PolyArgsId, NominalId)>,
    chosen_proc: Option<(ProcInstanceKey, Header)>,
    chosen_modify: Option<(ModifyKey, PolyArgsId)>,
    chosen_default: Option<(TemplateDefaultKey, TypeId, ConstId)>,
    reflection: Option<TypeId>,
    anonymous: Option<TypeId>,
    context: Option<ContextRegistry>,
    poly_binding: Option<(ScopeId, SymId, PolyArg)>,
    local_proc: Option<DefId>,
    defer_procedure_types: bool,
}

impl Default for World {
    fn default() -> Self {
        Self {
            pool: InternPool::new(TargetLayoutSpec::linux_x86_64()),
            scopes: vec![Scope::new(
                ROOT,
                None,
                ScopeKind::ModulePrivate(ModuleInstanceId::from_u32(0)),
            )],
            edges: Vec::new(),
            using: Vec::new(),
            cyclic: false,
            has_run: false,
            header: None,
            nominal: None,
            shape: None,
            extra_shapes: FxHashMap::default(),
            members: FxHashMap::default(),
            extra_headers: FxHashMap::default(),
            values: FxHashMap::default(),
            import_reads: AtomicUsize::new(0),
            header_reads: AtomicUsize::new(0),
            inline: None,
            signature_ir: None,
            flags: None,
            chosen_struct: None,
            chosen_proc: None,
            chosen_modify: None,
            chosen_default: None,
            reflection: None,
            anonymous: None,
            context: None,
            poly_binding: None,
            local_proc: None,
            defer_procedure_types: false,
        }
    }
}

impl CheckWorld for World {
    fn procedure_type(
        &self,
        _site: ProcedureTypeRef,
        _header: &ProcedureHeader,
        defer: bool,
    ) -> Fact<Option<ProcedureTypeId>> {
        if self.defer_procedure_types && !defer {
            Err(WaitTarget::ProcedureType(ProcedureTypeId::from_u32(0)))
        } else {
            Ok(None)
        }
    }
    fn local_procedure(&self, site: LocalCallable) -> Fact<Option<DefId>> {
        self.local_proc
            .map(Some)
            .ok_or(WaitTarget::LocalProcedure(site))
    }
    fn context(&self) -> Option<&ContextRegistry> {
        self.context.as_ref()
    }
    fn polymorphic_binding(&self, scope: ScopeId, name: SymId) -> Option<PolyArg> {
        self.poly_binding
            .filter(|&(s, n, _)| (s, n) == (scope, name))
            .map(|(_, _, arg)| arg)
    }
    fn pool(&self) -> &InternPool {
        &self.pool
    }
    fn target(&self) -> TargetLayoutSpec {
        self.pool.target()
    }
    fn scope(&self, id: ScopeId) -> &Scope {
        &self.scopes[id.index()]
    }
    fn using_edge(&self, id: UsingEdgeId) -> &UsingEdge {
        &self.edges[id.index()]
    }
    fn resolve_using(&self, id: UsingEdgeId) -> Fact<&ResolvedUsing> {
        self.using[id.index()]
            .as_ref()
            .ok_or_else(|| FacetKey::UsingEdge(id).into())
    }
    fn local_import(&self, request: LocalImport) -> Fact<Option<LocalImportBinding>> {
        assert!(matches!(request, LocalImport::Named(_)));
        self.import_reads.fetch_add(1, Ordering::Relaxed);
        Ok(Some(LocalImportBinding {
            module: ModuleInstanceId::from_u32(1),
            scope: None,
        }))
    }
    fn local_variant(&self, request: LocalVariant) -> Fact<Option<TypeId>> {
        let id = self.pool.register_variant(
            NominalDecl {
                kind: NominalKind::DistinctAlias,
                name: request.name,
                file: FILE,
                range: TextRange::new(0, 0),
                parent: None,
                template: None,
            },
            request.underlying,
            request.flags,
        );
        Ok(Some(self.pool.nominal(id).ty))
    }
    fn module_export_scope(&self, id: ModuleInstanceId) -> Fact<ScopeId> {
        Ok(ScopeId::from_u32(id.to_u32()))
    }
    fn classify_scope_mutators(&self, _consumer: FacetKey, scope: ScopeId) -> MutatorState {
        if self.cyclic {
            MutatorState::Cyclic
        } else {
            MutatorState::Wait(WaitTarget::ScopeMutators(scope))
        }
    }
    fn is_procedure(&self, def: DefId) -> bool {
        let header = if def == DEF {
            self.header.as_ref()
        } else {
            self.extra_headers.get(&def)
        };
        matches!(header, Some(Header::Procedure(_)))
    }
    fn procedure_target(
        &self,
        proc: ProcId,
        _observer: Option<FacetKey>,
    ) -> Option<(DefId, HeaderKey)> {
        if let Some((key, Header::Procedure(header))) = &self.chosen_proc
            && header.proc == Some(proc)
        {
            return Some((key.decl, HeaderKey::Instance(ProcInstId::from_u32(0))));
        }
        self.header
            .iter()
            .map(|header| (&DEF, header))
            .chain(&self.extra_headers)
            .find_map(|(&def, header)| {
                matches!(header, Header::Procedure(p) if p.proc == Some(proc))
                    .then_some((def, HeaderKey::Decl(def)))
            })
    }
    fn header(&self, key: HeaderKey) -> Fact<&Header> {
        self.header_reads.fetch_add(1, Ordering::Relaxed);
        self.header
            .as_ref()
            .filter(|_| key == HeaderKey::Decl(DEF))
            .or_else(|| match key {
                HeaderKey::Decl(def) => self.extra_headers.get(&def),
                HeaderKey::Instance(id) if id.to_u32() == 0 => {
                    self.chosen_proc.as_ref().map(|(_, header)| header)
                },
                _ => None,
            })
            .ok_or_else(|| FacetKey::Header(key).into())
    }
    fn value(&self, def: DefId) -> Fact<ConstId> {
        self.values
            .get(&def)
            .copied()
            .ok_or_else(|| FacetKey::Value(def).into())
    }
    fn nominal(&self, key: NominalKey) -> Fact<TypeId> {
        self.nominal.ok_or_else(|| FacetKey::Nominal(key).into())
    }
    fn aggregate_shape(&self, id: NominalId) -> Fact<&AggregateShape> {
        self.shape
            .as_ref()
            .filter(|shape| shape.nominal == id)
            .or_else(|| self.extra_shapes.get(&id))
            .ok_or_else(|| FacetKey::AggregateShape(id).into())
    }
    fn aggregate_member(
        &self,
        id: NominalId,
        name: SymId,
        _reader: Option<FacetKey>,
    ) -> Fact<Option<AggregateMember>> {
        Ok(self
            .members
            .get(&(id, name))
            .copied()
            .map(AggregateMember::Single))
    }
    fn specialized_struct(
        &self,
        def: DefId,
        args: jai_intern::PolyArgsId,
    ) -> Fact<Option<NominalId>> {
        self.chosen_struct
            .filter(|&(d, a, _)| d == def && a == args)
            .map(|(_, _, nominal)| Some(nominal))
            .ok_or(WaitTarget::SpecializeStruct(def, args))
    }
    fn modify(&self, key: ModifyKey) -> Fact<ModifyOutcome> {
        self.chosen_modify
            .filter(|&(input, _)| input == key)
            .map(|(_, output)| ModifyOutcome::Accepted(output))
            .ok_or(WaitTarget::ModifyHook(key))
    }
    fn template_default(&self, key: TemplateDefaultKey) -> Fact<Option<(TypeId, ConstId)>> {
        Ok(self
            .chosen_default
            .filter(|&(k, ..)| k == key)
            .map(|(_, ty, value)| (ty, value)))
    }
    fn specialized_header(&self, key: ProcInstanceKey) -> Fact<Option<HeaderKey>> {
        self.chosen_proc
            .as_ref()
            .filter(|(chosen, _)| *chosen == key)
            .map(|_| Some(HeaderKey::Instance(ProcInstId::from_u32(0))))
            .ok_or(WaitTarget::Specialize(key))
    }
    fn signature_fragment(&self, id: FragmentId) -> Option<&Fragment> {
        self.signature_ir
            .as_ref()
            .filter(|_| id == FragmentId::ROOT)
    }
    fn expand_call(&self, site: jai_ir::ExprRef, proc: ProcId) -> Fact<Option<&ExpansionPlan>> {
        self.inline
            .as_ref()
            .map(|inline| Some(&inline.plan))
            .ok_or(WaitTarget::Expand(site, proc))
    }
    fn expand_for(&self, site: StmtRef, proc: ProcId) -> Fact<Option<&ExpansionPlan>> {
        self.inline
            .as_ref()
            .map(|inline| Some(&inline.plan))
            .ok_or(WaitTarget::ExpandFor(site, proc))
    }
    fn expansion_source(&self, id: FragmentId) -> Option<ExpansionSource<'_>> {
        (id == EXPANSION).then_some(ExpansionSource {
            fragment: &self.inline.as_ref()?.expansion,
            signature_scope: ROOT,
            body_scope: ROOT,
        })
    }
    fn hygiene(&self, syntax: SyntaxContextId) -> HygieneFrame {
        match syntax {
            ROOT_SYNTAX_CONTEXT => HygieneFrame::Root,
            EXPANSION_CONTEXT => HygieneFrame::Expand {
                definition: ROOT_SYNTAX_CONTEXT,
                caller: LookupSite {
                    scope: ROOT,
                    syntax: ROOT_SYNTAX_CONTEXT,
                },
            },
            _ => panic!("unknown fixture syntax context: {syntax:?}"),
        }
    }
    fn capture_code(&self, site: CodeCapture) -> Fact<CodeId> {
        self.inline
            .as_ref()
            .map(|_| CODE)
            .ok_or(WaitTarget::CaptureCode(site))
    }
    fn insertion(&self, request: InsertRequest) -> Fact<FragmentId> {
        match request.operand {
            InsertOperand::Code(code) if code == CODE && self.inline.is_some() => Ok(INSERTED),
            InsertOperand::Text(text)
                if self.inline.is_some()
                    && matches!(
                        self.pool.const_view(text),
                        ConstView::Bytes(b"42" | GUARD_INSERT)
                    ) =>
            {
                Ok(INSERTED)
            },
            _ => Err(WaitTarget::AdmitInsert(request)),
        }
    }
    fn insert_fragment(&self, id: FragmentId) -> Option<InsertionSource<'_>> {
        let inline = self.inline.as_ref()?;
        (id == INSERTED).then_some(InsertionSource {
            fragment: &inline.inserted,
            scope: ROOT,
            destination: inline.destination,
            locals: None,
            for_owner: inline.for_owner,
            hooks: inline.hooks,
        })
    }
    fn for_flags_type(&self) -> Fact<Option<TypeId>> {
        Ok(self.flags)
    }
    fn reflection_type(&self, _target: TypeId) -> Fact<Option<TypeId>> {
        Ok(self.reflection)
    }
    fn anonymous_type(
        &self,
        site: jai_check::AnonymousTypeRef,
        _: Option<ScopeId>,
    ) -> Fact<Option<TypeId>> {
        self.anonymous
            .map(Some)
            .ok_or(WaitTarget::AnonymousType(site))
    }
    fn directive_eval_site(&self, _at: jai_ir::DirectiveRef) -> Option<EvalId> {
        Some(SITE)
    }
    fn run_results(&self, site: EvalId) -> Fact<&[RunResult]> {
        if self.has_run {
            Ok(&[RunResult {
                value: ConstId::ONE_I64,
                ty: TypeId::S64,
            }])
        } else {
            Err(FacetKey::ComptimeEval(EvalKey::Site(site)).into())
        }
    }
}

impl World {
    fn add_scope(&mut self, parent: Option<ScopeId>) -> ScopeId {
        let id = ScopeId::from_u32(self.scopes.len() as u32);
        self.scopes
            .push(Scope::new(id, parent, ScopeKind::ModuleExport));
        id
    }

    fn using(
        &mut self,
        owner: ScopeId,
        target: Option<ScopeId>,
        only: Option<SymId>,
    ) -> UsingEdgeId {
        let id = UsingEdgeId::from_u32(self.edges.len() as u32);
        self.edges.push(UsingEdge {
            id,
            owner,
            span: TextRange::new(1, 2),
            is_as: false,
            static_only: only.map(|name| [name].into_iter().collect()),
        });
        self.using.push(target.map(|target| ResolvedUsing::Module {
            target: ModuleInstanceId::from_u32(target.to_u32()),
            filter: UsingFilter::All,
        }));
        self.scopes[owner.index()]
            .add_using(id, |_| DefBucket::new())
            .unwrap();
        id
    }
}

fn find(
    world: &World,
    scope: ScopeId,
    name: SymId,
    bypasses: &mut Vec<PendingBypass>,
) -> Result<LookupAnswer, LookupError> {
    lookup(
        world,
        LookupRequest {
            site: LookupSite {
                scope,
                syntax: ROOT_SYNTAX_CONTEXT,
            },
            backticks: 0,
            symbol: name,
            kind: LookupKind::Single,
            type_query: false,
            span: TextRange::new(10, 13),
            consumer: FacetKey::Body(PROC, 0),
        },
        bypasses,
    )
}

#[test]
fn using_cycles_and_diamond_keep_identity_and_skip_unready_only_miss() {
    let mut world = World::default();
    let a = world.add_scope(None);
    let b = world.add_scope(None);
    let c = world.add_scope(None);
    world.using(ROOT, None, Some(SymId::PRINT));
    world.using(ROOT, Some(a), None);
    world.using(ROOT, Some(b), None);
    world.using(a, Some(c), None);
    world.using(b, Some(c), None);
    world.using(c, Some(a), None);
    world.scopes[c.index()].declare(SymId::DATA, DEF).unwrap();
    let mut bypasses = Vec::new();
    assert!(
        matches!(find(&world, ROOT, SymId::DATA, &mut bypasses), Ok(LookupAnswer::Single(hit)) if hit.def == DEF)
    );
    let distinct = DefId::from_u32(1);
    world.scopes[b.index()]
        .declare(SymId::DATA, distinct)
        .unwrap();
    assert!(
        matches!(find(&world, ROOT, SymId::DATA, &mut bypasses), Ok(LookupAnswer::Ambiguous(hits)) if hits.len() == 2)
    );
    assert!(bypasses.is_empty());
}

#[test]
fn only_cyclic_mutators_can_bypass_and_invalidation_keeps_the_old_answer() {
    let mut world = World::default();
    let scope = world.add_scope(Some(ROOT));
    world.scopes[ROOT.index()].poke(SymId::DATA, DEF).unwrap();
    let mut bypasses = Vec::new();
    let mutator = MutatorId::from_u32(0);
    world.scopes[scope.index()].register_mutator(mutator);
    assert_eq!(
        find(&world, scope, SymId::DATA, &mut bypasses),
        Err(LookupError::Wait(WaitTarget::ScopeMutators(scope)))
    );
    assert!(bypasses.is_empty());
    world.cyclic = true;
    assert!(
        matches!(find(&world, scope, SymId::DATA, &mut bypasses), Ok(LookupAnswer::Single(hit)) if hit.def == DEF)
    );
    assert_eq!(
        find(&world, scope, SymId::PRINT, &mut bypasses),
        Ok(LookupAnswer::NotFound)
    );
    assert_eq!(bypasses.len(), 2);
    let child = &mut world.scopes[scope.index()];
    for record in bypasses.drain(..) {
        child.record_bypass(record);
    }
    let added = DefId::from_u32(9);
    assert_eq!(
        child.declare(SymId::DATA, added).unwrap_err().span,
        TextRange::new(10, 13)
    );
    assert_eq!(
        child.declare(SymId::PRINT, added).unwrap_err().observed,
        ObservedAnswer::NotFound
    );
    let nested = MutatorId::from_u32(1);
    child.register_mutator(nested);
    assert!(!child.finish_mutator(mutator));
    assert!(child.finish_mutator(nested));
    assert!(child.bypassed_lookups().is_empty());
    assert!(
        matches!(find(&world, scope, SymId::DATA, &mut bypasses), Ok(LookupAnswer::Single(hit)) if hit.def == DEF)
    );
}

fn declare(
    world: &mut World,
    file: &IrFile,
    name: SymId,
) -> (jai_ir::LocalDeclId, jai_ir::Fragment) {
    let id = file.outline().lookup(name)[0];
    world.scopes[ROOT.index()].declare(name, DEF).unwrap();
    (id, file.lower_declaration(id).unwrap())
}

#[test]
fn selecting_a_binding_in_shared_syntax_checks_its_ordinal() {
    let mut world = World::default();
    let file = IrFile::parse(FILE, (&b"x, y := 1, true;"[..]).into());
    let (_, fragment) = declare(&mut world, &file, SymId::intern("y"));
    let binding = |index| DeclInput::binding(DEF, None, ROOT, FragmentId::ROOT, &fragment, index);
    assert!(binding(2).is_none());
    assert!(DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &fragment).is_none());
    let input = binding(1).unwrap();
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let header = check_header(&world, input, &mut diagnostics, &mut bypasses);
    assert!(matches!(
        header,
        CheckOutcome::Ready(Header::Global {
            ty: TypeId::BOOL,
            ..
        })
    ));
    let value = check_value(
        &world,
        input,
        ValueTarget::Global(TypeId::BOOL),
        &mut diagnostics,
        &mut bypasses,
    );
    assert!(matches!(
        value,
        CheckOutcome::Ready(CheckedValue::Global {
            ty: TypeId::BOOL,
            ..
        })
    ));
}

#[test]
fn checking_body_parks_then_resumes_without_replaying_completed_statements() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"main :: () -> s64 { a := 41; push_context,defer_pop; b: s64 = #run f(); return a + b; }"[..]).into(),
    );
    let (main, header_ir) = declare(&mut world, &file, SymId::MAIN);
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let outcome = check_header(
        &world,
        DeclInput::standalone(DEF, Some(PROC), ROOT, FragmentId::ROOT, &header_ir).unwrap(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(Header::Procedure(header)) = outcome else {
        panic!("{outcome:?}: {:?}", diagnostics.as_slice());
    };
    let fragment = file.lower_procedure_body(main).unwrap();
    let input = BodyInput {
        proc: PROC,
        revision: 3,
        fragment_id: FragmentId::from_u32(1),
        fragment: &fragment,
        scope: ROOT,
        results: &[],
        signature: header.signature,
        params: &header.params,
    };
    let mut draft = BodyDraft::default();
    let eval = FacetKey::ComptimeEval(EvalKey::Site(SITE));
    let first = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
    assert!(
        matches!(first, CheckOutcome::Blocked { target, .. } if target == eval.into()),
        "expected Blocked({eval:?}), got {first:?}; diagnostics={:?}\nir:\n{}",
        diagnostics.as_slice(),
        jai_ir::dump_fragment(&fragment)
    );
    world.has_run = true;
    let outcome = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
    let CheckOutcome::Ready(body) = outcome else {
        panic!("{outcome:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(body.locals.len(), 2);
    assert!(body.requires_context, "lost the pre-wait push's source");
    assert!(body.demanded_deps.contains(&eval));
    assert!(body.bindings.iter().any(|(_, binding)| matches!(binding, Binding::Const(value) if world.pool.const_view(*value) == ConstView::I64(41))));
    assert!(diagnostics.as_slice().is_empty());
}

#[test]
fn aggregate_layout_resumes_after_each_member_header_and_value() {
    use std::fmt::Write;
    let mut source = String::new();
    for i in 0..DELAYED_MEMBERS {
        writeln!(source, "WIDTH_{i} :: 2; f{i}: [WIDTH_{i}]u8;").unwrap();
    }
    let (world, shape) = delayed_layout(&source);
    assert_eq!(shape.layout.size, (DELAYED_MEMBERS * 2) as u64);
    assert_eq!(shape.fields.len(), DELAYED_MEMBERS);
    assert_eq!(shape.associated.len(), DELAYED_MEMBERS);
    for (i, member) in shape.associated.iter().enumerate() {
        assert_eq!(member.before_field as usize, i);
        assert_eq!(member.def, DefId::from_u32(i as u32 + 1));
        assert!(!member.procedure);
    }
    // One header check and one extent lookup per pair, each allowed a retry.
    let reads = world.header_reads.load(Ordering::Relaxed);
    assert!(
        reads <= DELAYED_MEMBERS * 4,
        "replayed completed members: {reads} header reads"
    );
}

#[test]
fn array_field_resumes_at_the_first_unfinished_element() {
    let elements = (0..DELAYED_MEMBERS)
        .map(|i| format!("WIDTH_{i} + {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let (world, shape) = delayed_layout(&format!("table: [{DELAYED_MEMBERS}]int = .[{elements}];"));
    let ConstView::Aggregate(table) = world.pool.const_view(shape.fields[0].default.unwrap())
    else {
        panic!("expected a constant array")
    };
    assert_eq!(table.elements.len(), DELAYED_MEMBERS);
    for (i, &id) in table.elements.iter().enumerate() {
        assert_eq!(world.pool.const_view(id), ConstView::I64(2 + i as i64));
    }
    // Each element may wait for its header, then its value, before succeeding.
    let reads = world.header_reads.load(Ordering::Relaxed);
    assert!(
        reads <= DELAYED_MEMBERS * 3,
        "replayed array elements: {reads} header reads"
    );
}

const DELAYED_MEMBERS: usize = 16;

fn delayed_layout(members: &str) -> (World, AggregateShape) {
    let mut world = World::default();
    let source = format!("Block :: struct {{ {members} }}");
    for i in 0..DELAYED_MEMBERS {
        world.scopes[ROOT.index()]
            .declare(
                SymId::intern(&format!("WIDTH_{i}")),
                DefId::from_u32(i as u32 + 1),
            )
            .unwrap();
    }
    let file = IrFile::parse(FILE, source.into_bytes().into());
    let name = SymId::intern("Block");
    let declaration = file
        .lower_declaration(file.outline().lookup(name)[0])
        .unwrap();
    let (header, fragment) =
        aggregate_body(&mut world, DEF, name, NominalKind::Struct, &declaration);
    let input = AggregateInput {
        header,
        scope: ROOT,
        fragment_id: FragmentId::from_u32(1),
        fragment: &fragment,
    };
    let mut diagnostics = DiagSink::default();
    let mut draft = BodyDraft::default();
    loop {
        let outcome = check_aggregate_shape(
            &world,
            input.clone(),
            &mut draft,
            &mut diagnostics,
            &mut Vec::new(),
        );
        match outcome {
            CheckOutcome::Blocked {
                target: WaitTarget::Facet(FacetKey::Header(HeaderKey::Decl(def))),
                ..
            } => {
                let header = Header::Constant {
                    interface: None,
                    ty: TypeId::S64,
                    mask_bits: None,
                };
                assert!(world.extra_headers.insert(def, header).is_none());
            },
            CheckOutcome::Blocked {
                target: WaitTarget::Facet(FacetKey::Value(def)),
                ..
            } => {
                let value = world.pool.intern_const(ConstView::I64(2));
                assert!(world.values.insert(def, value).is_none());
            },
            CheckOutcome::Ready(shape) => return (world, shape),
            other => panic!("{other:?}: {:?}", diagnostics.as_slice()),
        }
    }
}

#[test]
fn pointer_recursion_does_not_demand_own_layout() {
    let mut world = World::default();
    let name = SymId::intern("Node");
    let file = IrFile::parse(
        FILE,
        (&b"Node :: struct { payload: s64; next: *Node; }"[..]).into(),
    );
    let (_, fragment) = declare(&mut world, &file, name);
    let nominal = world.pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name,
        file: FILE,
        range: fragment.span(),
        parent: None,
        template: None,
    });
    world.nominal = Some(world.pool.nominal(nominal).ty);
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let header = check_header(
        &world,
        DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &fragment).unwrap(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(Header::Aggregate(header)) = header else {
        panic!("{header:?}: {:?}", diagnostics.as_slice());
    };
    world.header = Some(Header::Aggregate(header.clone()));
    let FragmentRoot::Declaration(decl) = fragment.root() else {
        panic!("declaration root");
    };
    let Initializer::Aggregate(agg) = fragment.declaration(decl).initializer else {
        panic!("aggregate header");
    };
    let body = fragment.lower_aggregate_body(agg).unwrap();
    let result = check_aggregate_shape(
        &world,
        AggregateInput {
            header,
            scope: ROOT,
            fragment_id: FragmentId::from_u32(1),
            fragment: &body,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(shape) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(shape.layout.field_offsets.as_slice(), [0, 8]);
    assert_eq!(shape.layout.size, 16);
}

#[test]
fn checking_one_hundred_nested_direct_calls_does_not_replay_operands() {
    let mut world = World::default();
    let f = SymId::intern("f");
    let text = format!(
        "main :: () -> s64 {{
            result := 0;
            {{
                a := {}1{};
                b: s64 = #run f(1);
                result = a + b;
            }}
            return result;
        }}",
        "f(".repeat(100),
        ")".repeat(100)
    );
    let file = IrFile::parse(FILE, text.into_bytes().into());
    let decl = file.outline().lookup(SymId::MAIN)[0];
    let fragment = file.lower_procedure_body(decl).unwrap();
    world.scopes[ROOT.index()].declare(f, DEF).unwrap();
    let signature = world.pool.intern_proc_sig(&ProcSig {
        params: smallvec::smallvec![TypeId::S64],
        returns: smallvec::smallvec![TypeId::S64],
        ..ProcSig::default()
    });
    let entry = world.pool.intern_proc_sig(&ProcSig {
        returns: smallvec::smallvec![TypeId::S64],
        ..ProcSig::default()
    });
    world.header = Some(Header::Procedure(ProcedureHeader {
        generics: None,
        proc: Some(ProcId::from_u32(1)),
        signature,
        params: Box::new([ParameterHeader {
            interface: None,
            stage: BindingStage::INDEPENDENT,
            using: false,
            name: SymId::TEMP,
            ty: TypeId::S64,
            default: None,
            binder: ParameterBinder::Runtime,
        }]),
        results: Box::new([]),
        variadic: None,
        linkage: ProcedureLinkage::Defined,
        policy: Default::default(),
        deprecated: None,
        generic: false,
        has_modify: false,
    }));
    let input = BodyInput {
        proc: PROC,
        revision: 0,
        fragment_id: FragmentId::ROOT,
        fragment: &fragment,
        scope: ROOT,
        results: &[],
        signature: entry,
        params: &[],
    };
    let mut draft = BodyDraft::default();
    let mut diagnostics = DiagSink::default();
    let first = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
    let eval = FacetKey::ComptimeEval(EvalKey::Site(SITE));
    assert!(
        matches!(first, CheckOutcome::Blocked { target, .. } if target == eval.into()),
        "{first:?}: {:?}",
        diagnostics.as_slice()
    );
    assert_eq!(world.header_reads.load(Ordering::Relaxed), 100);

    world.has_run = true;
    let outcome = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
    let CheckOutcome::Ready(body) = outcome else {
        panic!("{outcome:?}: {:?}", diagnostics.as_slice());
    };
    assert!(diagnostics.as_slice().is_empty());
    assert!(body.demanded_deps.contains(&eval));
    assert_eq!(body.calls.len(), 100);
    assert_eq!(world.header_reads.load(Ordering::Relaxed), 100);
    assert!(
        body.demanded_deps
            .contains(&FacetKey::Body(ProcId::from_u32(1), 0))
    );
}

#[test]
fn nested_generic_identity_calls_do_not_replay_checked_operands() {
    const DEPTH: usize = 6;
    let mut world = World::default();
    let name = SymId::intern("identity");
    let instance = ProcId::from_u32(1);
    let text = format!(
        "identity :: (x: $T) -> T {{ return x; }}
         caller :: (seed: s64) -> s64 {{ return {}seed{}; }}",
        "identity(".repeat(DEPTH),
        ")".repeat(DEPTH),
    );
    let file = IrFile::parse(FILE, text.into_bytes().into());
    let (mut template, _) = procedure_parts(&world, &file, name, instance);
    template.proc = None;

    // Supply the ready instance; inference and argument checking still use authored syntax.
    let mut signature = world.pool.proc_sig(template.signature).clone();
    signature.params[0] = TypeId::S64;
    signature.returns[0] = TypeId::S64;
    let signature = world.pool.intern_proc_sig(&signature);
    let mut selected = template.clone();
    selected.proc = Some(instance);
    selected.signature = signature;
    selected.params[0].ty = TypeId::S64;
    selected.generics = None;
    selected.generic = false;
    let args = world.pool.intern_poly_args(&[PolyArg::Type(TypeId::S64)]);
    world.chosen_proc = Some((
        ProcInstanceKey {
            decl: DEF,
            args,
            signature: template.signature,
        },
        Header::Procedure(selected),
    ));
    world.header = Some(Header::Procedure(template));
    world.scopes[ROOT.index()].declare(name, DEF).unwrap();

    let (caller, fragment) = procedure_parts(&world, &file, SymId::intern("caller"), PROC);
    let before = world.header_reads.load(Ordering::Relaxed);
    let body = checked_procedure(&world, &caller, &fragment);
    assert_eq!(body.calls.len(), DEPTH);
    for (expr, call) in &body.calls {
        assert_eq!(call.target, CallTarget::Direct(instance));
        assert_eq!(call.signature, signature);
        assert_eq!(body.expr_type(*expr), TypeId::S64);
    }

    // Each visit needs the template and its instance. Count visits discarded
    // during inference too, which would not show up in the committed call rows.
    let reads = world.header_reads.load(Ordering::Relaxed) - before;
    assert!(
        (1..=3 * DEPTH).contains(&reads),
        "{DEPTH} nested generic calls took {reads} header reads"
    );
}

#[test]
fn a_named_default_after_variadic_keeps_its_abi_position() {
    use jai_intern::Varargs;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        print :: (format_string: string, args: ..Any, to_standard_error := false) {}
        main :: () { print("%", 7, to_standard_error = true); }
    "#[..])
            .into(),
    );
    let (_, declaration) = declare(&mut world, &file, SymId::PRINT);
    let mut diagnostics = DiagSink::default();
    let declared = check_header(
        &world,
        DeclInput::standalone(
            DEF,
            Some(ProcId::from_u32(1)),
            ROOT,
            FragmentId::ROOT,
            &declaration,
        )
        .unwrap(),
        &mut diagnostics,
        &mut Vec::new(),
    );
    let CheckOutcome::Ready(Header::Procedure(header)) = declared else {
        panic!("{declared:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(
        world.pool.proc_sig(header.signature).varargs,
        Varargs::AnyAt(1)
    );
    assert_eq!(header.params[1].ty, TypeId::BOOL);
    world.header = Some(Header::Procedure(header));
    let entry = file.outline().lookup(SymId::MAIN)[0];
    let ir = file.lower_procedure_body(entry).unwrap();
    let checked = BodyKind::Procedure.check(
        &world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::from_u32(1),
            fragment: &ir,
            scope: ROOT,
            results: &[],
            signature: world.pool.intern_proc_sig(&ProcSig::default()),
            params: &[],
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    let CheckOutcome::Ready(checked) = checked else {
        panic!("{checked:?}: {:?}", diagnostics.as_slice());
    };
    let (_, call) = &checked.calls[0];
    assert_eq!(call.pack, PackPlan::AnyAt { start: 2, index: 1 });
    assert_eq!(call.evaluation_order.as_slice(), [0, 2, 1]);
    assert_eq!(call.args[1].conversion.to, TypeId::BOOL);
}

#[test]
fn mixed_shifts_and_pointer_offsets_do_not_enable_truthy_assignment() {
    use jai_check::rules::conversions::Conversion;

    fn check(source: &[u8]) -> (CheckOutcome<CheckedBody>, DiagSink) {
        let world = World::default();
        let file = IrFile::parse(FILE, source.into());
        let entry = file.outline().lookup(SymId::MAIN)[0];
        let body = file.lower_procedure_body(entry).unwrap();
        let mut diagnostics = DiagSink::default();
        let result = BodyKind::Procedure.check(
            &world,
            BodyInput {
                proc: PROC,
                revision: 0,
                fragment_id: FragmentId::ROOT,
                fragment: &body,
                scope: ROOT,
                results: &[],
                signature: world.pool.intern_proc_sig(&ProcSig::default()),
                params: &[],
            },
            &mut BodyDraft::default(),
            &mut diagnostics,
        );
        (result, diagnostics)
    }

    let (result, diagnostics) = check(
        b"main :: () { n: s64 = 2; v := cast(u64) 1 << n; p: *u8 = null; q := p + n; if v {} }",
    );
    let CheckOutcome::Ready(body) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(body.locals.as_slice()[1].ty, TypeId::U64);
    assert_eq!(body.locals.as_slice()[3].ty, TypeId::PTR_U8);
    assert!(
        body.operations
            .iter()
            .any(|(_, op)| matches!(op, CheckedOperation::PointerOffset(PointerOperation::Add)))
    );
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.kind == Conversion::ToBool)
    );
    let (negative, diagnostics) = check(b"main :: () { v: bool = 1; }");
    assert!(matches!(negative, CheckOutcome::Failed(_)));
    assert!(diagnostics.as_slice()[0].message.contains("cannot convert"));
}

#[test]
fn field_placement_keeps_checked_offsets_and_selected_ordinals() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        Nested :: struct { padding: s64; inner: s64; }
        Outer :: struct {
            head: u8;
            anchor: Nested #align 16;
            #place anchor.inner;
            placed: u32;
            #overlay(anchor.inner) overlaid: u16;
        }
    "#[..])
            .into(),
    );
    let register = |name| {
        world.pool.register_nominal(NominalDecl {
            kind: NominalKind::Struct,
            name,
            file: FILE,
            range: TextRange::new(0, 0),
            parent: None,
            template: None,
        })
    };
    let nested_name = SymId::intern("Nested");
    let inner = register(nested_name);
    let outer = register(SymId::intern("Outer"));
    let header = |nominal| AggregateHeader {
        layout_modifiers: Default::default(),
        nominal,
        ty: world.pool.nominal(nominal).ty,
        kind: AggregateKind::Struct,
        backing: None,
        tag: None,
        metadata: Default::default(),
        template: None,
    };
    let inner_header = header(inner);
    let outer_header = header(outer);
    world.scopes[0].declare(nested_name, DEF).unwrap();
    world.header = Some(Header::Aggregate(inner_header.clone()));
    let body = |name| {
        let decl = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let FragmentRoot::Declaration(id) = decl.root() else {
            panic!("expected declaration");
        };
        let Initializer::Aggregate(aggregate) = decl.declaration(id).initializer else {
            panic!("expected aggregate");
        };
        decl.lower_aggregate_body(aggregate).unwrap()
    };
    let check = |world: &World, name, header| {
        let fragment = body(name);
        let mut diagnostics = DiagSink::default();
        let result = check_aggregate_shape(
            world,
            AggregateInput {
                header,
                scope: ROOT,
                fragment_id: FragmentId::ROOT,
                fragment: &fragment,
            },
            &mut BodyDraft::default(),
            &mut diagnostics,
            &mut Vec::new(),
        );
        let CheckOutcome::Ready(result) = result else {
            panic!("{result:?}: {:?}", diagnostics.as_slice());
        };
        result
    };
    world.shape = Some(check(&world, "Nested", inner_header));
    let shape = check(&world, "Outer", outer_header);
    assert_eq!(shape.layout.field_offsets.as_slice(), [0, 16, 24, 24]);
    assert_eq!(shape.fields[1].alignment, Some(16));
    assert_eq!(shape.fields[1].placement, FieldPlacement::Absent);
    assert_eq!(shape.fields[2].placement, FieldPlacement::Path {
        owner: 1,
        members: Box::new([jai_base::PlacementStep::Field(1)]),
        overlay: false
    });
    assert_eq!(shape.fields[3].placement, FieldPlacement::Path {
        owner: 1,
        members: Box::new([jai_base::PlacementStep::Field(1)]),
        overlay: true
    });
    assert_eq!(shape.fields[3].offset, 24);
}

#[test]
fn foreign_library_headers_retain_quoted_paths_and_system_mode() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        libc :: #system_library "libc";
        x11 :: #library,system "libX11";
        external :: #foreign_library "other";
    "#[..])
            .into(),
    );
    for (name, expected_path, expected_system) in [
        ("libc", "libc", true),
        ("x11", "libX11", true),
        ("external", "other", false),
    ] {
        let source = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let mut diagnostics = DiagSink::default();
        let outcome = check_header(
            &world,
            DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &source).unwrap(),
            &mut diagnostics,
            &mut Vec::new(),
        );
        let CheckOutcome::Ready(Header::ForeignLibrary { path, system, .. }) = outcome else {
            panic!("{name}: {outcome:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(&*path, expected_path.as_bytes());
        assert_eq!(system, expected_system);
    }
}

#[test]
fn a_procedure_type_alias_is_the_type_of_an_aggregate_field() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        Allocator_Proc :: #type (mode: s64, old_memory: *void) -> *void;
        S :: struct { proc: Allocator_Proc; }
    "#[..])
            .into(),
    );
    let alias = SymId::intern("Allocator_Proc");
    let (_, fragment) = declare(&mut world, &file, alias);
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let result = check_header(
        &world,
        DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &fragment).unwrap(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(Header::Alias(alias)) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    let jai_intern::TypeView::Procedure(signature) = world.pool.type_view(alias.ty) else {
        panic!("expected a procedure type");
    };
    assert_eq!(world.pool.proc_sig(signature).returns.as_slice(), [
        TypeId::PTR_VOID
    ]);
    world.header = Some(Header::Alias(alias));
    let name = SymId::intern("S");
    let fragment = file
        .lower_declaration(file.outline().lookup(name)[0])
        .unwrap();
    let FragmentRoot::Declaration(decl) = fragment.root() else {
        panic!("expected a declaration");
    };
    let Initializer::Aggregate(shape) = fragment.declaration(decl).initializer else {
        panic!("expected an aggregate");
    };
    let body = fragment.lower_aggregate_body(shape).unwrap();
    let nominal = world.pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name,
        file: FILE,
        range: fragment.span(),
        parent: None,
        template: None,
    });
    let result = check_aggregate_shape(
        &world,
        AggregateInput {
            header: AggregateHeader {
                layout_modifiers: Default::default(),
                nominal,
                ty: world.pool.nominal(nominal).ty,
                kind: AggregateKind::Struct,
                backing: None,
                tag: None,
                metadata: Default::default(),
                template: None,
            },
            scope: ROOT,
            fragment_id: FragmentId::from_u32(1),
            fragment: &body,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(shape) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(shape.fields[0].ty, alias.ty);
}

fn authored_aggregate(
    world: &mut World,
    file: &IrFile,
    name: &str,
    kind: NominalKind,
) -> (AggregateHeader, AggregateShape) {
    let name = SymId::intern(name);
    let declaration = file
        .lower_declaration(file.outline().lookup(name)[0])
        .unwrap();
    check_aggregate_declaration(world, DEF, name, kind, &declaration)
}

fn aggregate_body(
    world: &mut World,
    def: DefId,
    name: SymId,
    kind: NominalKind,
    declaration: &Fragment,
) -> (AggregateHeader, Fragment) {
    let nominal = world.pool.register_nominal(NominalDecl {
        kind,
        name,
        file: FILE,
        range: declaration.span(),
        parent: None,
        template: None,
    });
    world.nominal = Some(world.pool.nominal(nominal).ty);
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let result = check_header(
        world,
        DeclInput::standalone(def, None, ROOT, FragmentId::ROOT, declaration).unwrap(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(Header::Aggregate(header)) = result else {
        panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(header.nominal, nominal);
    let FragmentRoot::Declaration(decl) = declaration.root() else {
        panic!("expected declaration");
    };
    let Initializer::Aggregate(agg) = declaration.declaration(decl).initializer else {
        panic!("expected aggregate");
    };
    let fragment = declaration.lower_aggregate_body(agg).unwrap();
    (header, fragment)
}

fn check_aggregate_declaration(
    world: &mut World,
    def: DefId,
    name: SymId,
    kind: NominalKind,
    declaration: &Fragment,
) -> (AggregateHeader, AggregateShape) {
    let (header, fragment) = aggregate_body(world, def, name, kind, declaration);
    let mut diagnostics = DiagSink::default();
    let mut bypasses = Vec::new();
    let result = check_aggregate_shape(
        world,
        AggregateInput {
            header: header.clone(),
            scope: ROOT,
            fragment_id: FragmentId::from_u32(1),
            fragment: &fragment,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
        &mut bypasses,
    );
    let CheckOutcome::Ready(shape) = result else {
        panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
    };
    (header, shape)
}

#[test]
fn named_struct_field_default_folds_explicit_and_omitted_values() {
    use jai_check::rules::const_eval::as_integer;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        Format :: struct {
            allocator: *void;
            base: s64 = 10;
            minimum_digits: s64 = 3;
            padding: u8 = #char " ";
            separator: string = ",";
        }
        Style :: struct {
            format: Format = .{separator = "_", padding = #char "0", base = 16};
        }
    "#[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Format", NominalKind::Struct);
    world.scopes[0]
        .declare(SymId::intern("Format"), DEF)
        .unwrap();
    world.header = Some(Header::Aggregate(header.clone()));
    world.shape = Some(shape);
    let (_, style) = authored_aggregate(&mut world, &file, "Style", NominalKind::Struct);
    let ConstView::Aggregate(format) = world.pool.const_view(style.fields[0].default.unwrap())
    else {
        panic!("expected a constant Format initializer");
    };
    assert_eq!(format.ty, header.ty);
    assert_eq!(format.elements.len(), 5);
    let value = |ordinal: usize| world.pool.const_view(format.elements[ordinal]);
    assert_eq!(value(0), ConstView::Default(TypeId::PTR_VOID));
    assert_eq!(as_integer(value(1)), Some(16));
    assert_eq!(as_integer(value(2)), Some(3));
    assert_eq!(as_integer(value(3)), Some(i128::from(b'0')));
    assert!(matches!(value(4), ConstView::Bytes(b"_")));
}

#[test]
fn file_assert_checks_the_condition_and_keeps_its_failure_message() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        #assert size_of(u64) == 8;
        #assert size_of(u64) == 7 "u64 layout mismatch";
    "#[..])
            .into(),
    );
    let roots = file.outline().roots();
    assert_eq!(roots.len(), 2);
    for (index, &root) in roots.iter().enumerate() {
        assert_eq!(root.kind, jai_ir::MandatoryKind::Assert);
        let fragment = file.lower_mandatory(root).unwrap();
        let (result, diagnostics) = authored_body(&world, &fragment, ProcSig::default());
        if index == 0 {
            assert!(
                matches!(result, CheckOutcome::Ready(_)),
                "{result:?}: {:?}",
                diagnostics.as_slice()
            );
            assert!(diagnostics.as_slice().is_empty());
        } else {
            assert!(matches!(result, CheckOutcome::Failed(_)), "{result:?}");
            assert_eq!(diagnostics.as_slice().len(), 1);
            let diagnostic = &diagnostics.as_slice()[0];
            assert!(diagnostic.message.contains("compile-time assertion failed"));
            assert!(diagnostic.message.contains("u64 layout mismatch"));
        }
    }
}

fn authored_body(
    world: &World,
    fragment: &jai_ir::Fragment,
    sig: ProcSig,
) -> (CheckOutcome<CheckedBody>, DiagSink) {
    authored_body_with_draft(world, fragment, sig, &mut BodyDraft::default())
}

fn authored_body_with_draft(
    world: &World,
    fragment: &Fragment,
    sig: ProcSig,
    draft: &mut BodyDraft,
) -> (CheckOutcome<CheckedBody>, DiagSink) {
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Procedure.check(
        world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment,
            scope: ROOT,
            results: &[],
            signature: world.pool.intern_proc_sig(&sig),
            params: &[],
        },
        draft,
        &mut diagnostics,
    );
    (result, diagnostics)
}

#[test]
fn procedure_type_admission_skips_local_capture_for_literal_and_caller_defaults() {
    use jai_check::body::{CapturedConstant, LocalCapture, LocalEntry};
    use jai_check::rules::const_eval::as_integer;

    let mut world = World {
        defer_procedure_types: true,
        ..World::default()
    };
    for (declaration, captures) in [
        ("A :: #type (x: s32 = 22) -> s32;", false),
        ("f: (x: s32 = 22, call := #caller_code) -> s32;", false),
        (
            "B :: #type (x: s32 = 22, y: s32 = amount + 1) -> s32;",
            true,
        ),
    ] {
        let source = format!("main :: () {{ amount :: 17; {declaration} }}");
        let file = IrFile::parse(FILE, source.as_bytes().into());
        let (_, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
        let mut draft = BodyDraft::default();
        let (result, diagnostics) =
            authored_body_with_draft(&world, &fragment, ProcSig::default(), &mut draft);
        assert!(
            matches!(result, CheckOutcome::Blocked {
                target: WaitTarget::ProcedureType(_),
                ..
            }),
            "{source}: {result:?}: {:?}",
            diagnostics.as_slice()
        );
        let local = draft.take_local_admission();
        assert_eq!(local.is_some(), captures, "{source}");
        if let Some(mut local) = local {
            // As in Workspace::admit_request, resolve committed history on the
            // suspended draft. `direct` belongs to prefix imports, not this view.
            let mut amounts = Vec::new();
            for level in &mut local.levels {
                let Some((_, _, changes)) = draft.resolve_level(&mut world, level, |world| {
                    let id = ScopeId::from_u32(world.scopes.len() as u32);
                    world.scopes.push(Scope::new(id, None, ScopeKind::Block));
                    id
                }) else {
                    continue;
                };
                for change in changes {
                    if change.name.as_str() == "amount" {
                        let LocalEntry::Issue(LocalCapture::Constant(
                            CapturedConstant::Value { value, .. },
                            _,
                        )) = change.value
                        else {
                            panic!("{source}: expected a completed local constant");
                        };
                        amounts.push(as_integer(world.pool.const_view(value)));
                    }
                }
            }
            assert_eq!(amounts, [Some(17)], "{source}");
        }
    }
}

#[test]
fn dot_members_inherit_the_nominal_enum_in_binary_and_compound_operations() {
    use jai_check::rules::conversions::Conversion;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Caps :: enum_flags u32 { A :: 1; B :: 2; }
        main :: () -> *void {
            caps := Caps.A;
            caps |= .B;
            caps &= .A;
            caps ^= .B;
            left := .A | caps;
            equal := left == .B;
            ordered := .A < caps;
            counter: u32 = 3;
            counter += 2;
            counter &= 4;
            return cast(*void) (Caps.A | .B);
        }
    "[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Caps", NominalKind::Enum);
    publish_raw_variants(&mut world, &shape);
    world.scopes[0].declare(SymId::intern("Caps"), DEF).unwrap();
    world.header = Some(Header::Aggregate(header.clone()));
    world.shape = Some(shape);
    let fragment = file
        .lower_procedure_body(file.outline().lookup(SymId::MAIN)[0])
        .unwrap();
    let (result, diagnostics) = authored_body(&world, &fragment, ProcSig {
        returns: smallvec::smallvec![TypeId::PTR_VOID],
        ..ProcSig::default()
    });
    let CheckOutcome::Ready(body) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    let types: Vec<_> = body
        .locals
        .as_slice()
        .iter()
        .map(|local| local.ty)
        .collect();
    assert_eq!(types, [
        header.ty,
        header.ty,
        TypeId::BOOL,
        TypeId::BOOL,
        TypeId::U32
    ]);
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.to == TypeId::PTR_VOID && plan.kind == Conversion::IntToPointer)
    );
}

#[test]
fn enum_compound_operators_do_not_bypass_binary_legality() {
    for (kind, expression) in [
        ("enum_flags", "mask = Mask.A + 1"),
        ("enum_flags", "mask -= 1"),
        ("enum_flags", "mask += .A"),
        ("enum_flags", "mask *= .A"),
        ("enum", "mask = mask - Mask.A"),
        ("enum", "mask = 1 + mask"),
        ("enum", "mask = mask * 1"),
        ("enum", "mask -= .A"),
        ("enum", "mask += cast(u8) 1"),
    ] {
        let mut world = World::default();
        let source = format!(
            "Mask :: {kind} u8 {{ A :: 1; B :: 2; }}\nmain :: () {{ mask: Mask = .B; {expression}; }}"
        );
        let file = IrFile::parse(FILE, source.into_bytes().into());
        let (header, shape) = authored_aggregate(&mut world, &file, "Mask", NominalKind::Enum);
        publish_raw_variants(&mut world, &shape);
        world.scopes[0].declare(SymId::intern("Mask"), DEF).unwrap();
        world.header = Some(Header::Aggregate(header));
        world.shape = Some(shape);
        let fragment = file
            .lower_procedure_body(file.outline().lookup(SymId::MAIN)[0])
            .unwrap();
        let (result, diagnostics) = authored_body(&world, &fragment, ProcSig::default());
        let diagnostics = diagnostics.as_slice();
        assert!(
            matches!(result, CheckOutcome::Failed(_)),
            "{kind}: {expression}: {result:?}: {diagnostics:?}"
        );
        assert_eq!(
            diagnostics.len(),
            1,
            "{kind}: {expression}: {diagnostics:?}"
        );
        assert_eq!(diagnostics[0].message, "invalid binary operation");
    }
}

#[test]
fn foreign_procedure_headers_keep_library_and_optional_linker_name() {
    let mut world = World::default();
    let handle = DefId::from_u32(17);
    world.scopes[ROOT.index()]
        .declare(SymId::intern("libc"), handle)
        .unwrap();
    let file = IrFile::parse(
        FILE,
        (&br#"
        getpid :: () -> s32 #foreign libc;
        say :: (message: *u8) -> s32 #foreign /* library */ libc "puts";
        write_stdout :: () #foreign "wr" "\x69te";
    "#[..])
            .into(),
    );
    for (name, library, rename) in [
        ("getpid", Some(handle), None),
        ("say", Some(handle), Some("puts")),
        ("write_stdout", None, Some("write")),
    ] {
        let fragment = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let mut diagnostics = DiagSink::default();
        let input =
            DeclInput::standalone(DEF, Some(PROC), ROOT, FragmentId::ROOT, &fragment).unwrap();
        if name == "getpid" {
            assert!(matches!(
                check_header(&world, input, &mut diagnostics, &mut Vec::new()),
                CheckOutcome::Blocked { target: WaitTarget::Facet(FacetKey::Header(HeaderKey::Decl(def))), .. } if def == handle
            ));
            world.extra_headers.insert(handle, Header::ForeignLibrary {
                path: b"c".as_slice().into(),
                system: true,
                link_always: false,
                selection: LibrarySelection::Default,
            });
        }
        let result = check_header(&world, input, &mut diagnostics, &mut Vec::new());
        let CheckOutcome::Ready(Header::Procedure(header)) = result else {
            panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
        };
        let linkage = header.foreign().unwrap();
        assert_eq!(
            linkage.library.map(LibraryHandle::definition),
            library,
            "{name}"
        );
        assert_eq!(linkage.symbol.as_deref(), rename, "{name}");
        assert!(
            world
                .pool
                .proc_sig(header.signature)
                .flags
                .contains(jai_intern::ProcFlags::C_CALL)
        );
    }
}

// Model the aggregate namespace's ordinary declaration rows for explicit
// enum values. The unqualified integer initializer must not shadow the
// nominally typed value selected from the enum's checked shape.
fn publish_raw_variants(world: &mut World, shape: &AggregateShape) {
    for variant in &shape.variants {
        let Some(name) = variant.name else { continue };
        let def = DefId::from_u32(u32::try_from(world.extra_headers.len() + 1).unwrap());
        world.members.insert((shape.nominal, name), def);
        world.extra_headers.insert(def, Header::Constant {
            interface: None,
            ty: TypeId::S64,
            mask_bits: None,
        });
        world.values.insert(def, variant.value);
    }
}

fn procedure_parts(
    world: &World,
    file: &IrFile,
    name: SymId,
    proc: ProcId,
) -> (ProcedureHeader, Fragment) {
    let id = file.outline().lookup(name)[0];
    let fragment = file.lower_declaration(id).unwrap();
    let mut diagnostics = DiagSink::default();
    let result = check_header(
        world,
        DeclInput::standalone(DEF, Some(proc), ROOT, FragmentId::ROOT, &fragment).unwrap(),
        &mut diagnostics,
        &mut Vec::new(),
    );
    let CheckOutcome::Ready(Header::Procedure(header)) = result else {
        panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
    };
    (header, file.lower_procedure_body(id).unwrap())
}

fn checked_procedure(world: &World, header: &ProcedureHeader, fragment: &Fragment) -> CheckedBody {
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Procedure.check(
        world,
        BodyInput {
            proc: header.proc.unwrap(),
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment,
            scope: ROOT,
            results: &[],
            signature: header.signature,
            params: &header.params,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    let CheckOutcome::Ready(body) = result else {
        panic!(
            "{result:?}: {:?}\n{}",
            diagnostics.as_slice(),
            jai_ir::dump_fragment(fragment)
        );
    };
    body
}

#[test]
fn runtime_switch_resumes_at_the_waiting_arm_in_source_order() {
    let mut world = World::default();
    let ready = DefId::from_u32(1);
    let later = DefId::from_u32(2);
    for (name, def) in [("READY", ready), ("LATER", later)] {
        world.scopes[0].declare(SymId::intern(name), def).unwrap();
        world.extra_headers.insert(def, Header::Constant {
            interface: None,
            ty: TypeId::S64,
            mask_bits: None,
        });
    }
    world.values.insert(ready, ConstId::ONE_I64);
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (x: s64) -> s64 {
            {
                if x == {
                    case 1; tmp := READY; return tmp;
                    case 2, 3: { tmp := x; return tmp + LATER; }
                    case; tmp := x; value: s64 = #run f(); return tmp + value;
                }
            }
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let input = BodyInput {
        proc: PROC,
        revision: 0,
        fragment_id: FragmentId::ROOT,
        fragment: &fragment,
        scope: ROOT,
        results: &[],
        signature: header.signature,
        params: &header.params,
    };
    let mut draft = BodyDraft::default();
    let mut diagnostics = DiagSink::default();
    world.header_reads.store(0, Ordering::Relaxed);
    let eval = FacetKey::ComptimeEval(EvalKey::Site(SITE));
    for expected in [FacetKey::Value(later), eval] {
        let result = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
        assert!(
            matches!(result, CheckOutcome::Blocked { target, .. } if target == expected.into()),
            "{result:?}: {:?}",
            diagnostics.as_slice()
        );
        if expected == eval {
            world.has_run = true;
        } else {
            world.values.insert(later, ConstId::ONE_I64);
        }
    }
    let result = BodyKind::Procedure.check(&world, input, &mut draft, &mut diagnostics);
    let CheckOutcome::Ready(body) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    // READY once, LATER once to wait and once to succeed. Neither may be
    // reread to finish the default arm, and no retry may leak a local slot.
    assert_eq!(world.header_reads.load(Ordering::Relaxed), 3);
    assert_eq!(
        body.locals
            .iter()
            .filter(|l| l.name == SymId::intern("tmp"))
            .count(),
        3
    );
    assert_eq!(body.controls.len(), 1);
    assert!(body.demanded_deps.contains(&eval));
    assert!(diagnostics.as_slice().is_empty());
}

#[test]
fn runtime_switch_rewinds_before_servicing_forward_constants() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (x: s64) -> s64 {
            {
                if x == {
                    case 1; tmp := x; return tmp;
                    case 2; tmp := x; return tmp + INNER;
                    case; return OUTER;
                }
                INNER :: 12;
            }
            OUTER :: 15;
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert_eq!(body.controls.len(), 1);
    assert_eq!(
        body.locals
            .iter()
            .filter(|l| l.name == SymId::intern("tmp"))
            .count(),
        2
    );
}

#[test]
fn switch_keeps_integer_patterns_and_only_empty_case_is_default() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (size: s64) -> s64 {
            if size == {
                case 1; return 10;
                case 2; return 20;
                case 4, 8: { return 40; }
                case; return 0;
            }
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let labels: Vec<Vec<_>> = fragment
        .stmt_ids()
        .filter_map(|stmt| {
            let jai_ir::StmtView::Case { values, .. } = fragment.stmt(stmt) else {
                return None;
            };
            Some(
                fragment
                    .list(values)
                    .map(|id| {
                        let Some(Binding::Const(value)) = body.binding(id) else {
                            panic!("unchecked case label");
                        };
                        jai_check::rules::const_eval::as_integer(world.pool.const_view(value))
                            .unwrap()
                    })
                    .collect(),
            )
        })
        .collect();
    assert_eq!(labels, [vec![1], vec![2], vec![4, 8], vec![]]);
}

#[test]
fn switch_checks_dot_labels_as_the_selectors_enum_type() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Mode :: enum s64 { A :: 1; B :: 3; }
        main :: (mode: Mode) -> s64 {
            if mode == {
                case .A; return 10;
                case .B; return 20;
                case; return 0;
            }
        }
    "[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Mode", NominalKind::Enum);
    world.scopes[0].declare(SymId::intern("Mode"), DEF).unwrap();
    world.header = Some(Header::Aggregate(header.clone()));
    world.shape = Some(shape);
    let (procedure, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &procedure, &fragment);
    let variants: Vec<_> = body
        .bindings
        .iter()
        .filter_map(|(_, binding)| match *binding {
            Binding::EnumVariant { nominal, index, .. } => Some((nominal, index)),
            _ => None,
        })
        .collect();
    assert_eq!(variants, [(header.nominal, 0), (header.nominal, 1)]);
}

#[test]
fn qualified_flag_default_infers_parameter_type_and_hints_named_argument() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Flags :: enum_flags u32 { NONE :: 0; ERROR :: 1; }
        sink :: (flags := Flags.NONE) {}
        main :: (flags := Flags.NONE) { sink(flags = flags | .ERROR); }
    "[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Flags", NominalKind::Enum);
    publish_raw_variants(&mut world, &shape);
    world.scopes[0]
        .declare(SymId::intern("Flags"), DEF)
        .unwrap();
    world.header = Some(Header::Aggregate(header.clone()));
    world.shape = Some(shape);
    let sink = SymId::intern("sink");
    let (callee, _) = procedure_parts(&world, &file, sink, ProcId::from_u32(1));
    let callee_def = DefId::from_u32(100);
    world.scopes[0].declare(sink, callee_def).unwrap();
    world
        .extra_headers
        .insert(callee_def, Header::Procedure(callee));
    let (procedure, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    assert_eq!(procedure.params[0].ty, header.ty);
    let body = checked_procedure(&world, &procedure, &fragment);
    assert_eq!(body.calls[0].1.args[0].conversion.to, header.ty);
}

#[test]
fn pointer_fields_inferred_from_qualified_nested_enum_keep_their_type() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Format :: struct {
            mode := Mode.DECIMAL;
            zero_removal := Mode.YES;
            Mode :: enum s64 { DECIMAL :: 0; SHORTEST :: 1; YES :: 2; NO :: 3; }
        }
        main :: (format: *Format) -> bool {
            shortest := format.mode == .SHORTEST;
            return shortest || format.zero_removal != .NO;
        }
    "[..])
            .into(),
    );
    let outer = file
        .lower_declaration(file.outline().lookup(SymId::intern("Format"))[0])
        .unwrap();
    let FragmentRoot::Declaration(decl) = outer.root() else {
        panic!("Format declaration");
    };
    let Initializer::Aggregate(agg) = outer.declaration(decl).initializer else {
        panic!("Format body");
    };
    let fields = outer.lower_aggregate_body(agg).unwrap();
    let nested = fields
        .stmt_ids()
        .find_map(|stmt| {
            let jai_ir::StmtView::Decl { decl } = fields.stmt(stmt) else {
                return None;
            };
            let decl = fields.declaration(decl);
            matches!(decl.initializer, Initializer::Aggregate(_)).then_some(decl.syntax)
        })
        .unwrap();
    let mode_decl = file.lower_declaration_at(nested).unwrap();
    let name = SymId::intern("Mode");
    let (mode, shape) =
        check_aggregate_declaration(&mut world, DEF, name, NominalKind::Enum, &mode_decl);
    publish_raw_variants(&mut world, &shape);
    let mode_def = DefId::from_u32(100);
    world.scopes[0].declare(name, mode_def).unwrap();
    let (mode_nominal, mode_ty) = (mode.nominal, mode.ty);
    world
        .extra_headers
        .insert(mode_def, Header::Aggregate(mode));
    world.extra_shapes.insert(mode_nominal, shape);
    let (format, shape) = authored_aggregate(&mut world, &file, "Format", NominalKind::Struct);
    assert_eq!(shape.fields[0].ty, mode_ty);
    assert_eq!(shape.fields[1].ty, mode_ty);
    world.scopes[0]
        .declare(SymId::intern("Format"), DEF)
        .unwrap();
    world.header = Some(Header::Aggregate(format));
    world.shape = Some(shape);
    let (procedure, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &procedure, &fragment);
    let variants: Vec<_> = body
        .bindings
        .iter()
        .filter_map(|(_, binding)| match *binding {
            Binding::EnumVariant { nominal, index, .. } => Some((nominal, index)),
            _ => None,
        })
        .collect();
    assert_eq!(variants, [(mode_nominal, 1), (mode_nominal, 3)]);
}

#[test]
fn prefixed_array_constants_use_the_prefix_as_element_type() {
    use jai_intern::TypeView;

    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        powers :: float64.[0.1, -5.551115123125783e-18, 1.0e-22];
        rows :: [2] s32.[s32.[1, 2], s32.[3, 4], s32.[5, 6]];
    "[..])
            .into(),
    );
    let row = world.pool.intern_type(TypeView::FixedArray {
        elem: TypeId::S32,
        len: 2,
    });
    for (name, elem) in [("powers", TypeId::F64), ("rows", row)] {
        let fragment = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        let input = DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &fragment).unwrap();
        let result = check_header(&world, input, &mut diagnostics, &mut bypasses);
        let CheckOutcome::Ready(Header::Constant { ty, .. }) = result else {
            panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(world.pool.type_view(ty), TypeView::FixedArray {
            elem,
            len: 3
        });
        let result = check_value(
            &world,
            input,
            ValueTarget::Constant(ty),
            &mut diagnostics,
            &mut bypasses,
        );
        let CheckOutcome::Ready(CheckedValue::Constant(value)) = result else {
            panic!("{name}: {result:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(value.ty, ty);
        let ConstView::Aggregate(array) = world.pool.const_view(value.value) else {
            panic!("{name} must fold to an array");
        };
        assert_eq!(array.ty, ty);
        assert_eq!(array.elements.len(), 3);
        if elem == TypeId::F64 {
            for (&id, expected) in array
                .elements
                .iter()
                .zip([0.1, -5.551115123125783e-18, 1.0e-22])
            {
                assert_eq!(world.pool.const_view(id), ConstView::F64(expected));
            }
        } else {
            let ConstView::Aggregate(last) = world.pool.const_view(array.elements[2]) else {
                panic!("last element must be an array");
            };
            assert_eq!(last.ty, row);
            let values: Vec<_> = last
                .elements
                .iter()
                .map(|&id| {
                    jai_check::rules::const_eval::as_integer(world.pool.const_view(id)).unwrap()
                })
                .collect();
            assert_eq!(values, [5, 6]);
        }
    }
}

#[test]
fn prefixed_runtime_array_keeps_its_extent_before_slice_conversion() {
    use jai_check::rules::conversions::Conversion;
    use jai_intern::TypeView;

    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (first: float64) -> float64 {
            fixed := float64.[first, -5.551115123125783e-18];
            view: [] float64 = float64.[first, 0.1, 0.01];
            return fixed[1] + view[0];
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let slice = world
        .pool
        .intern_type(TypeView::Slice { elem: TypeId::F64 });
    assert_eq!(
        world.pool.type_view(body.locals.as_slice()[1].ty),
        TypeView::FixedArray {
            elem: TypeId::F64,
            len: 2
        }
    );
    assert_eq!(body.locals.as_slice()[2].ty, slice);
    let (source, _) = body
        .conversions
        .iter()
        .find(|(_, plan)| plan.to == slice && plan.kind == Conversion::Slice)
        .expect("fixed array to slice conversion");
    assert_eq!(
        world.pool.type_view(body.expr_type(*source)),
        TypeView::FixedArray {
            elem: TypeId::F64,
            len: 3
        }
    );
}

#[test]
fn ifx_platform_constant_drives_the_aligned_stack_extent() {
    use jai_intern::TypeView;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Operating_System_Tag :: enum { OTHER :: 0; LINUX :: 1; }
        ALTERNATE_STACK_SIZE :: ifx OS == .LINUX then 64 * 1024 else 1;
        alternate_signal_stack: [ALTERNATE_STACK_SIZE] u8 #align 16;
    "[..])
            .into(),
    );
    let (os, shape) =
        authored_aggregate(&mut world, &file, "Operating_System_Tag", NominalKind::Enum);
    let other = shape.variants[0].value;
    let linux = shape.variants[1].value;
    world.shape = Some(shape);
    world.header = Some(Header::Constant {
        interface: None,
        ty: os.ty,
        mask_bits: None,
    });
    world.scopes[0].declare(SymId::intern("OS"), DEF).unwrap();
    let size = DefId::from_u32(1);
    let stack = DefId::from_u32(2);
    world.scopes[0]
        .declare(SymId::intern("ALTERNATE_STACK_SIZE"), size)
        .unwrap();
    let declaration = |name| {
        file.lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap()
    };
    let size_source = declaration("ALTERNATE_STACK_SIZE");
    let stack_source = declaration("alternate_signal_stack");
    for (platform, extent) in [(linux, 65_536), (other, 1)] {
        world.values.insert(DEF, platform);
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        let input = |def, fragment| {
            DeclInput::standalone(def, None, ROOT, FragmentId::ROOT, fragment).unwrap()
        };
        let size_input = input(size, &size_source);
        let header = check_header(&world, size_input, &mut diagnostics, &mut bypasses);
        let CheckOutcome::Ready(Header::Constant { ty, .. }) = header else {
            panic!("{header:?}: {:?}", diagnostics.as_slice());
        };
        let result = check_value(
            &world,
            size_input,
            ValueTarget::Constant(ty),
            &mut diagnostics,
            &mut bypasses,
        );
        let CheckOutcome::Ready(CheckedValue::Constant(folded)) = result else {
            panic!("{result:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(world.pool.const_view(folded.value), ConstView::I64(extent));
        world.extra_headers.insert(size, Header::Constant {
            interface: None,
            ty,
            mask_bits: None,
        });
        world.values.insert(size, folded.value);
        let global = input(stack, &stack_source);
        let header = check_header(&world, global, &mut diagnostics, &mut bypasses);
        let CheckOutcome::Ready(Header::Global { ty, .. }) = header else {
            panic!("{header:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(world.pool.type_view(ty), TypeView::FixedArray {
            elem: TypeId::U8,
            len: extent as u64
        });
        let result = check_value(
            &world,
            global,
            ValueTarget::Global(ty),
            &mut diagnostics,
            &mut bypasses,
        );
        let CheckOutcome::Ready(CheckedValue::Global {
            alignment,
            initializer: CheckedInitializer::Constant(value),
            ..
        }) = result
        else {
            panic!("{result:?}: {:?}", diagnostics.as_slice());
        };
        assert_eq!(alignment, std::num::NonZeroU64::new(16));
        assert_eq!(world.pool.const_view(value), ConstView::Default(ty));
    }
}

#[test]
fn ifx_result_uses_the_selected_value_and_the_common_type() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (runtime: u64) {
            known := ifx false then runtime else 19;
            mixed := ifx true then 7 else 2.5;
            lazy := #ifx false then unavailable else 42;
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let get = |name| {
        let local = body
            .locals
            .as_slice()
            .iter()
            .find(|local| local.name.as_str() == name)
            .unwrap();
        let expr = local.initializer.unwrap();
        let value = body.values.iter().find(|(id, _)| *id == expr).unwrap().1;
        (local.ty, world.pool.const_view(value))
    };
    assert_eq!(get("known"), (TypeId::U64, ConstView::I64(19)));
    assert_eq!(get("mixed"), (TypeId::F32, ConstView::F64(7.0)));
    assert_eq!(get("lazy"), (TypeId::S64, ConstView::I64(42)));
}

#[test]
fn using_as_storage_retains_a_contextual_constant_default() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Expression :: struct { kind: s32; }
        Literal :: struct { using #as _expression: Expression = .{kind = 7}; }
    "[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Expression", NominalKind::Struct);
    world.header = Some(Header::Aggregate(header));
    world.shape = Some(shape);
    world.scopes[0]
        .declare(SymId::intern("Expression"), DEF)
        .unwrap();
    let (_, shape) = authored_aggregate(&mut world, &file, "Literal", NominalKind::Struct);
    let field = &shape.fields[0];
    assert!(field.using && field.as_conversion);
    let ConstView::Aggregate(default) = world.pool.const_view(field.default.unwrap()) else {
        panic!("expected inherited field default");
    };
    assert_eq!(default.ty, field.ty);
    assert_eq!(
        world.pool.const_view(default.elements[0]),
        ConstView::I64(7)
    );
}

fn remove_hook(
    fragment: &Fragment,
    enclosing: FragmentId,
) -> (jai_ir::LocalStmtId, jai_ir::InsertHook) {
    let stmt = fragment
        .stmt_ids()
        .find_map(|stmt| match fragment.stmt(stmt) {
            jai_ir::StmtView::Directive { directive } => fragment.insert_hook_body(
                directive,
                jai_ir::DirectiveInsertOptionKind::RemoveReplacement,
            ),
            _ => None,
        })
        .expect("authored remove hook");
    (stmt, jai_ir::InsertHook {
        body: NodeRef {
            fragment: enclosing,
            index: stmt.to_u32(),
        },
        scope: ROOT,
        context: fragment.node_context(jai_ir::LocalNode::Statement(stmt)),
    })
}

fn check_remove_target(ir: &Fragment, checked: &CheckedBody, hook: jai_ir::InsertHook) {
    let stmt = ir
        .stmt_ids()
        .find(|&stmt| matches!(ir.stmt(stmt), jai_ir::StmtView::Remove { .. }))
        .expect("authored remove statement");
    assert_eq!(
        checked.controls.last_for(stmt),
        Some(&CheckedControl::LoopHook(hook))
    );
}

#[test]
fn insert_remove_replacement_is_checked_in_the_enclosing_scope() {
    use jai_ir::{ExprView, Operator, StmtView};

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (entry_hash: u32, count: s64) {
            flag: bool;
            body :: #code { remove; };
            #insert (remove = { flag := 9; entry_hash = 1; count -= 1; }) body;
            flag = true;
        }
    "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let inserted = fragment
        .expr_ids()
        .find_map(|expr| match fragment.expr(expr) {
            ExprView::Quoted { syntax } => fragment.lower_quote(syntax),
            _ => None,
        })
        .unwrap();
    let (stmt, hook) = remove_hook(&fragment, FragmentId::ROOT);
    world.inline = Some(Inlined {
        plan: ExpansionPlan {
            constant_empty_pack: false,
            fragment: EXPANSION,
            lexical_owner: None,
        },
        expansion: fragment.subfragment(fragment.root()).unwrap(),
        inserted,
        for_owner: None,
        destination: InsertDestination::Insertion,
        hooks: jai_ir::InsertHooks {
            on_remove: Some(hook),
            ..jai_ir::InsertHooks::default()
        },
    });
    let body = checked_procedure(&world, &header, &fragment);
    let StmtView::Block { statements } = fragment.stmt(stmt) else {
        panic!("expected a replacement block");
    };
    let mut assignments = fragment
        .list(statements)
        .filter_map(|stmt| match fragment.stmt(stmt) {
            StmtView::Expr { values } => fragment.list(values).next(),
            _ => None,
        });
    for (index, ty, operator) in [
        (0, TypeId::U32, Operator::Assign),
        (1, TypeId::S64, Operator::SubAssign),
    ] {
        let expr = assignments.next().unwrap();
        let ExprView::Binary { op, lhs, rhs } = fragment.expr(expr) else {
            panic!("expected a replacement assignment");
        };
        assert_eq!(op, operator);
        assert_eq!(body.expr_type(expr), TypeId::VOID);
        assert_eq!(body.expr_type(lhs), ty);
        assert_ne!(body.expr_type(rhs), TypeId::ERROR);
        assert_eq!(
            body.binding(lhs),
            Some(Binding::Local(LocalSlotId::from_u32(index)))
        );
        assert!(body.values.iter().any(|&(id, _)| id == rhs));
        if operator == Operator::SubAssign {
            assert!(
                body.operations.iter().any(|(id, op)| *id == expr
                    && matches!(op, CheckedOperation::Compound(Operator::Minus)))
            );
        }
    }
    assert!(assignments.next().is_none());
    let flag = SymId::intern("flag");
    let after_hook = fragment
        .expr_ids()
        .find_map(|expr| match fragment.expr(expr) {
            ExprView::Binary {
                op: Operator::Assign,
                lhs,
                ..
            } if matches!(fragment.expr(lhs), ExprView::Ident { symbol, .. } if symbol == flag) => {
                Some(lhs)
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(
        body.binding(after_hook),
        Some(Binding::Local(LocalSlotId::from_u32(2)))
    );
    let insertion = &body.insertions[0].1;
    check_remove_target(
        &world.inline.as_ref().unwrap().inserted,
        &insertion.body,
        hook,
    );
}

#[test]
fn callback_projection_waits_for_the_owner_without_committing_partial_evidence() {
    use jai_check::rules::generics::{PolyBindings, unify_poly_type};
    use jai_intern::TypeView;

    let mut world = World::default();
    let file = IrFile::parse(FILE, (&b"Record :: struct { payload: u8; }"[..]).into());
    let (record, shape) = authored_aggregate(&mut world, &file, "Record", NominalKind::Struct);
    let pool = &world.pool;
    let name = SymId::intern("T");
    let owner = pool.intern_type(TypeView::PolymorphicVar(name));
    let member = pool.intern_type(TypeView::MemberType {
        owner,
        name: SymId::intern("payload"),
        allow_field: true,
    });
    let callback = |params: [TypeId; 2]| {
        pool.intern_type(TypeView::Procedure(pool.intern_proc_sig(&ProcSig {
            params: params.into_iter().collect(),
            ..ProcSig::default()
        })))
    };
    let formal = callback([member, owner]);
    let actual = callback([TypeId::U8, record.ty]);
    let wrong = callback([TypeId::S32, record.ty]);
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    let mut bindings = PolyBindings::default();
    assert_eq!(
        unify_poly_type(&world, formal, actual, &mut bindings, &mut reader),
        Err(FacetKey::AggregateShape(record.nominal).into())
    );
    assert_eq!(bindings.get(name), None);
    world.shape = Some(shape);
    assert!(!unify_poly_type(&world, formal, wrong, &mut bindings, &mut reader).unwrap());
    assert_eq!(bindings.get(name), None);
    for (pattern, value) in [
        (formal, actual),
        (callback([owner, member]), callback([record.ty, TypeId::U8])),
    ] {
        let mut fresh = PolyBindings::default();
        assert!(unify_poly_type(&world, pattern, value, &mut fresh, &mut reader).unwrap());
        assert_eq!(fresh.get(name), Some(PolyArg::Type(record.ty)));
    }
}

#[test]
fn type_pack_positions_are_exact_and_share_one_deduction() {
    use jai_check::rules::generics::{
        PolyBindings, remap_poly_pattern, specialize_type, type_binders, unify_poly_type,
    };
    use jai_intern::{ApplicationKind, TypeView};

    let mut world = World::default();
    let pool = &world.pool;
    let name = SymId::intern("T");
    let other = SymId::intern("U");
    let variable = pool.intern_type(TypeView::PolymorphicVar(name));
    let element = pool.intern_type(TypeView::PolymorphicVar(other));
    let view = pool.intern_type(TypeView::Slice { elem: element });
    let pack_template = pool.intern_template(DEF.to_u32(), &[]);
    // The constructor hole is not a reference to the like-named outer T.
    let constructor = pool.intern_type(TypeView::PolyApplication {
        kind: ApplicationKind::Partial,
        def: pool.intern_template(1, &[]),
        args: pool.intern_poly_args(&[PolyArg::Type(variable)]),
    });
    let pack = pool.intern_type_pack(&[variable, view, variable, constructor]);
    let formal = pool.intern_type(TypeView::PolyApplication {
        kind: ApplicationKind::Structural,
        def: pack_template,
        args: pool.intern_poly_args(&[PolyArg::Type(pool.intern_type(TypeView::TypePack(pack)))]),
    });
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    let mut baked = PolyBindings::default();
    assert!(baked.bind(name, PolyArg::Type(TypeId::U8)));
    assert!(baked.bind(other, PolyArg::Type(element)));
    let remapped = remap_poly_pattern(&world, formal, &baked, &mut reader)
        .unwrap()
        .unwrap();
    assert_eq!(&type_binders(pool, remapped)[..], &[other]);

    let instance = |types: &[TypeId]| {
        let values = types
            .iter()
            .map(|&ty| pool.intern_const(ConstView::Type(ty)))
            .collect();
        let args = pool.intern_poly_args(&[PolyArg::Const(
            pool.intern_constant_pack(TypeId::TYPE, values),
        )]);
        let id = pool.register_nominal(NominalDecl {
            kind: NominalKind::Struct,
            name: SymId::intern("Pack"),
            file: FILE,
            range: TextRange::new(0, 0),
            parent: None,
            template: Some((pack_template, args)),
        });
        (args, id)
    };
    let slice = pool.intern_type(TypeView::Slice { elem: TypeId::S32 });
    let array = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::S32,
        len: 2,
    });
    let mut bindings = PolyBindings::default();
    for wrong in [
        &[TypeId::U8, slice, TypeId::U8][..],
        &[TypeId::U8, array, TypeId::U8, constructor],
        &[TypeId::U8, slice, TypeId::S32, constructor],
    ] {
        let ty = pool.nominal(instance(wrong).1).ty;
        assert!(!unify_poly_type(&world, formal, ty, &mut bindings, &mut reader).unwrap());
        assert_eq!(bindings.get(name), None);
        assert_eq!(bindings.get(other), None);
    }
    let (args, id) = instance(&[TypeId::U8, slice, TypeId::U8, constructor]);
    world.chosen_struct = Some((DEF, args, id));
    let actual = pool.nominal(id).ty;
    assert!(unify_poly_type(&world, remapped, actual, &mut bindings, &mut reader).unwrap());
    assert_eq!(bindings.get(other), Some(PolyArg::Type(TypeId::S32)));
    assert_eq!(
        specialize_type(&world, remapped, &bindings, &mut reader)
            .unwrap()
            .unwrap(),
        actual
    );
}

#[test]
fn generic_for_expansion_binds_value_arguments_and_exports_iteration_slots() {
    use jai_check::rules::generics::{PolyBindings, specialize_type, unify_poly_type};
    use jai_intern::{PolyArg, ProcFlags, TypeView};

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        For_Flags :: enum_flags u8 { POINTER :: 1; REVERSE :: 2; }
        Bucket_Array :: struct(T: Type, N: s64) {}
        for_expansion :: (bucket: *Bucket_Array($T, $N), body: Code, flags: For_Flags) #expand {
            DO_POINTER :: cast(bool) (flags & .POINTER);
            #if DO_POINTER { index := 10; `it_index := 0; }
            index += 2;
            for `it: 0..1 {
                offset := 0;
                observed := it;
                #insert (remove = { offset += 1; }) body;
                it_index += 1;
                `it_index += 1;
            }
        }
        inserted :: () { observed := row; position := index; remove; }
        main :: (bucket: Bucket_Array(u8, 64)) {
            for * row, index: bucket { observed := row; position := index; remove; }
        }
    "[..])
            .into(),
    );
    let (flags, shape) = authored_aggregate(&mut world, &file, "For_Flags", NominalKind::Enum);
    world.extra_shapes.insert(flags.nominal, shape);
    world.flags = Some(flags.ty);
    world.header = Some(Header::Aggregate(flags));
    world.scopes[0]
        .declare(SymId::intern("For_Flags"), DEF)
        .unwrap();
    let template = DefId::from_u32(1);
    let bucket_name = SymId::intern("Bucket_Array");
    let bucket_decl = file
        .lower_declaration(file.outline().lookup(bucket_name)[0])
        .unwrap();
    let (bucket, _) = check_aggregate_declaration(
        &mut world,
        template,
        bucket_name,
        NominalKind::Struct,
        &bucket_decl,
    );
    let template_id = bucket.template_id().unwrap();
    world
        .extra_headers
        .insert(template, Header::Aggregate(bucket));
    world.scopes[0].declare(bucket_name, template).unwrap();
    let length = world.pool.intern_const(ConstView::I64(64));
    let args = world
        .pool
        .intern_poly_args(&[PolyArg::Type(TypeId::U8), PolyArg::Const(length)]);
    let concrete = world.pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name: bucket_name,
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: Some((template_id, args)),
    });
    world.chosen_struct = Some((template, args, concrete));
    let expansion = SymId::intern("for_expansion");
    let expanded_proc = ProcId::from_u32(1);
    let (formal, expansion_ir) = procedure_parts(&world, &file, expansion, expanded_proc);
    let actual = world.pool.intern_type(TypeView::Pointer {
        pointee: world.pool.nominal(concrete).ty,
    });
    let mut bindings = PolyBindings::default();
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    assert!(
        unify_poly_type(
            &world,
            formal.params[0].ty,
            actual,
            &mut bindings,
            &mut reader
        )
        .unwrap()
    );
    assert_eq!(
        bindings.get(SymId::intern("T")),
        Some(PolyArg::Type(TypeId::U8))
    );
    assert_eq!(
        bindings.get(SymId::intern("N")),
        Some(PolyArg::Const(length))
    );
    let instantiated = specialize_type(&world, formal.params[0].ty, &bindings, &mut reader)
        .unwrap()
        .unwrap();
    assert_eq!(instantiated, actual);
    let def = DefId::from_u32(2);
    let mut params = formal.params.clone();
    params[0].ty = actual;
    let signature = world.pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::EXPAND,
        params: params.iter().map(|param| param.ty).collect(),
        ..ProcSig::default()
    });
    world.chosen_proc = Some((
        ProcInstanceKey {
            decl: def,
            args,
            signature: formal.signature,
        },
        Header::Procedure(ProcedureHeader {
            generics: None,
            proc: Some(expanded_proc),
            signature,
            params,
            variadic: None,
            linkage: ProcedureLinkage::Defined,
            policy: Default::default(),
            deprecated: None,
            results: Box::new([]),
            generic: false,
            has_modify: false,
        }),
    ));
    world.extra_headers.insert(def, Header::Procedure(formal));
    world.scopes[0].declare(expansion, def).unwrap();
    let expansion_ir = expanded(expansion_ir);
    let (_, inserted) = procedure_parts(&world, &file, SymId::intern("inserted"), PROC);
    let (_, hook) = remove_hook(&expansion_ir, EXPANSION);
    world.inline = Some(Inlined {
        plan: ExpansionPlan {
            constant_empty_pack: false,
            fragment: EXPANSION,
            lexical_owner: None,
        },
        expansion: expansion_ir,
        inserted,
        for_owner: Some(FragmentId::ROOT),
        destination: InsertDestination::Anchored(LookupSite {
            scope: ROOT,
            syntax: ROOT_SYNTAX_CONTEXT,
        }),
        hooks: jai_ir::InsertHooks {
            on_remove: Some(hook),
            ..jai_ir::InsertHooks::default()
        },
    });
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let expanded = &body.for_expansions[0].1;
    assert!(expanded.address);
    let macro_body = &expanded.expansion.body;
    let source = world.inline.as_ref().unwrap();
    let ident = |fragment: &Fragment, name, ticks| {
        fragment
            .expr_ids()
            .find(|&id| {
                matches!(fragment.expr(id), jai_ir::ExprView::Ident { symbol, backticks }
                if symbol == name && backticks == ticks)
            })
            .unwrap()
    };
    let insertion = &macro_body.insertions[0].1;
    for (authored, exposed) in [(SymId::IT_INDEX, "index"), (SymId::IT, "row")] {
        let (_, outer) = macro_body
            .outer_declarations
            .iter()
            .find(|&&(local, _)| macro_body.locals[local].name == authored)
            .unwrap();
        assert_eq!(outer.depth, 1);
        let caller_name = SymId::intern(exposed);
        assert_eq!(body.locals[outer.slot].name, caller_name);
        let alias = Binding::OuterLocal {
            depth: 1,
            slot: outer.slot,
        };
        assert_eq!(
            macro_body.binding(ident(&source.expansion, authored, 0)),
            Some(alias)
        );
        if authored == SymId::IT_INDEX {
            assert_eq!(
                macro_body.binding(ident(&source.expansion, authored, 1)),
                Some(alias)
            );
        }
        assert_eq!(
            insertion
                .body
                .binding(ident(&source.inserted, caller_name, 0)),
            Some(Binding::OuterLocal {
                depth: 2,
                slot: outer.slot
            })
        );
    }
    let Some(Binding::Local(macro_index)) =
        macro_body.binding(ident(&source.expansion, SymId::intern("index"), 0))
    else {
        panic!("the macro's own index must not refer to the caller's slot");
    };
    assert_eq!(macro_body.locals[macro_index].name, SymId::intern("index"));
    check_remove_target(&source.inserted, &insertion.body, hook);
}

#[test]
fn omitted_result_default_keeps_its_expansion_actual_live() {
    for returned in ["return;", "return x;"] {
        let mut world = World::default();
        let source = format!(
            "select :: (x: s64) -> (value: s64 = x) #expand {{ {returned} }}\nmain :: (n: s64) -> s64 {{ return select(n); }}"
        );
        let file = IrFile::parse(FILE, source.into_bytes().into());
        let select = SymId::intern("select");
        let (header, expansion) = procedure_parts(&world, &file, select, ProcId::from_u32(1));
        world.header = Some(Header::Procedure(header));
        world.scopes[0].declare(select, DEF).unwrap();
        world.signature_ir = file.lower_declaration(file.outline().lookup(select)[0]);
        let (main, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
        world.inline = Some(Inlined {
            plan: ExpansionPlan {
                constant_empty_pack: false,
                fragment: EXPANSION,
                lexical_owner: None,
            },
            expansion,
            inserted: file
                .lower_procedure_body(file.outline().lookup(SymId::MAIN)[0])
                .unwrap(),
            for_owner: None,
            destination: InsertDestination::Insertion,
            hooks: jai_ir::InsertHooks::default(),
        });
        let body = checked_procedure(&world, &main, &fragment);
        let [(_, frame)] = body.expansions.as_slice() else {
            panic!("missing expansion")
        };
        assert!(
            frame.live_formals.contains(0),
            "lost actual used by {returned}"
        );
    }
}

const GUARD_INSERT: &[u8] = b"`defer {}";

fn checked_guard(source: &[u8]) -> (Fragment, CheckedBody) {
    let mut world = World::default();
    let file = IrFile::parse(FILE, source.into());
    let guard = SymId::intern("guard");
    let (header, expansion) = procedure_parts(&world, &file, guard, ProcId::from_u32(1));
    world.header = Some(Header::Procedure(header));
    world.scopes[0].declare(guard, DEF).unwrap();
    let (inserted, diagnostics) = Fragment::parse_generated_statements(
        FILE,
        GUARD_INSERT.into(),
        jai_ir::FragmentOrigin::InsertText {
            site: NodeRef {
                fragment: EXPANSION,
                index: 0,
            },
        },
    );
    assert!(diagnostics.is_empty());
    world.inline = Some(Inlined {
        plan: ExpansionPlan {
            constant_empty_pack: false,
            fragment: EXPANSION,
            lexical_owner: None,
        },
        expansion: expanded(expansion),
        inserted,
        for_owner: None,
        destination: InsertDestination::Insertion,
        hooks: jai_ir::InsertHooks::default(),
    });
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    (fragment, body)
}

#[test]
fn skipped_expansion_operands_do_not_reserve_caller_storage() {
    for (result, selected) in [("0", false), ("x", true)] {
        let source = format!(
            "guard :: (x: s64) -> s64 #expand {{
                for i: 0..1 {{ `push_context,defer_pop; `defer {{}} }}
                return {result};
            }}
            main :: (items: []s64, flag: bool) {{
                for item: items {{
                    n := guard(ifx flag then {{ remove; guard(item); }} else 2);
                }}
            }}"
        );
        let (_, body) = checked_guard(source.as_bytes());
        // Both invocations are checked. Only the outer one always runs;
        // the conditional arm needs storage only when guard reads x.
        assert_eq!(body.expansions.len(), 2);
        let removes = body
            .controls
            .iter()
            .any(|(_, op)| matches!(op, CheckedControl::Remove { .. }));
        assert_eq!(removes, selected);
        let controls = || {
            body.children()
                .flat_map(|child| child.body.controls.iter().map(|(_, op)| op))
        };
        let active = if selected { 2 } else { 1 };
        assert_eq!(
            controls()
                .filter(|op| matches!(op, CheckedControl::PushContext { .. }))
                .count(),
            active
        );
        assert_eq!(
            controls()
                .filter(|op| matches!(op, CheckedControl::ExpandDefer { .. }))
                .count(),
            active
        );
    }
}

#[test]
fn cleanup_cycles_stop_at_the_owning_iteration_but_include_while_tests() {
    for (caller, repeated) in [
        ("for i: 0..guard() {}", false),
        ("for i: 0..1 { n := guard(); }", false),
        ("for i: 0..1 { while guard() == 1 {} }", true),
    ] {
        let source = format!(
            "guard :: () -> s64 #expand {{ `push_context,defer_pop; `defer {{}} return 0; }} main :: () {{ {caller} }}"
        );
        let (fragment, body) = checked_guard(source.as_bytes());
        let expected = repeated.then(|| {
            let test = fragment
                .stmt_ids()
                .find(|&stmt| matches!(fragment.stmt(stmt), jai_ir::StmtView::While { .. }))
                .unwrap();
            CleanupCycle::WhileTest(test)
        });
        let nested = &body.expansions[0].1.body;
        let registrations: Vec<_> = nested
            .controls
            .iter()
            .filter_map(|&(_, control)| match control {
                CheckedControl::ExpandDefer { depth: 1, cycle }
                | CheckedControl::PushContext {
                    depth: 1, cycle, ..
                } => Some(cycle),
                _ => None,
            })
            .collect();
        assert_eq!(registrations, [expected; 2], "{caller}");
    }
}

#[test]
fn text_splice_skips_a_boundary_but_keeps_the_repeated_invocation() {
    let (_, body) = checked_guard(
        br#"
        guard :: () #expand { for i: 0..1 { #insert "`defer {}"; } }
        main :: () { guard(); }
    "#,
    );
    let nested = &body.expansions[0].1.body;
    let inserted = &nested.insertions[0].1.body;
    assert!(matches!(&inserted.controls[..], [(
        _,
        CheckedControl::ExpandDefer {
            depth: 2,
            cycle: Some(CleanupCycle::Invocation)
        }
    )]));
}

#[test]
fn expand_defer_is_checked_against_the_callers_frame() {
    let (_, body) = checked_guard(
        b"
        guard :: () #expand {
            for i: 0..1 { while i == 0 { `defer { `saved += 1; } break; } }
        }
        main :: () { saved := 1; guard(); }
    ",
    );
    let nested = &body.expansions[0].1.body;
    assert!(nested.controls.iter().any(|(_, control)| matches!(
        control,
        CheckedControl::ExpandDefer {
            depth: 1,
            cycle: Some(CleanupCycle::Invocation)
        }
    )));
    assert!(nested.bindings.iter().any(|(_, binding)| *binding
        == Binding::OuterLocal {
            depth: 1,
            slot: LocalSlotId::from_u32(0)
        }));
}

#[test]
fn modify_wrapper_accepts_the_short_return_and_publishes_mutable_binders() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"to_integer :: (a: $T) -> s64 #modify { T = u64; return T == u64; } { return 7; }"[..])
            .into(),
    );
    let decl = file
        .lower_declaration(file.outline().lookup(SymId::intern("to_integer"))[0])
        .unwrap();
    let FragmentRoot::Declaration(root) = decl.root() else {
        panic!("procedure declaration");
    };
    let Initializer::Procedure(proc) = decl.declaration(root).initializer else {
        panic!("procedure initializer");
    };
    let fragment = file
        .lower_syntax_body(decl.procedure(proc).modify.unwrap())
        .unwrap();
    let params = [ParameterHeader {
        interface: None,
        stage: BindingStage::INDEPENDENT,
        using: false,
        name: SymId::intern("T"),
        ty: TypeId::TYPE,
        default: None,
        binder: ParameterBinder::Runtime,
    }];
    let signature = modify_signature(&world.pool, &params);
    assert_eq!(world.pool.proc_sig(signature).returns.as_slice(), [
        TypeId::BOOL,
        TypeId::STRING,
        TypeId::TYPE
    ]);
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Modify.check(
        &world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment: &fragment,
            scope: ROOT,
            results: &[],
            signature,
            params: &params,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    let CheckOutcome::Ready(body) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    assert_eq!(body.modify_signature(), Some(signature));
    let mut slots = body.modify_slots(&world.pool).unwrap();
    assert_eq!(slots.len(), 1);
    let binder = &body.locals[slots.next().unwrap()];
    assert!(binder.mutable);
    assert_eq!(binder.ty, TypeId::TYPE);
}

#[test]
fn text_insertion_can_supply_a_constant_expression_value() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"main :: () -> s64 { return #insert \"42\"; } inserted :: #run 42;"[..]).into(),
    );
    let run = file
        .outline()
        .roots()
        .iter()
        .find(|root| matches!(root.kind, jai_ir::MandatoryKind::Run(_)))
        .copied()
        .unwrap();
    let inserted = file.lower_run_operand(run).unwrap();
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let expansion = file
        .lower_procedure_body(file.outline().lookup(SymId::MAIN)[0])
        .unwrap();
    world.inline = Some(Inlined {
        plan: ExpansionPlan {
            constant_empty_pack: false,
            fragment: EXPANSION,
            lexical_owner: None,
        },
        expansion,
        inserted,
        for_owner: None,
        destination: InsertDestination::Insertion,
        hooks: jai_ir::InsertHooks::default(),
    });
    let body = checked_procedure(&world, &header, &fragment);
    let (directive, source) = &body.insertions[0];
    assert_eq!(source.body.fragment, INSERTED);
    let active = fragment.expr_ids().find(|&id| matches!(fragment.expr(id), jai_ir::ExprView::Directive { directive: id } if id == *directive)).unwrap();
    assert!(
        body.values
            .iter()
            .any(|&(id, value)| id == active && world.pool.const_view(value) == ConstView::I64(42))
    );
}

#[test]
fn size_of_applies_an_aggregate_template_without_changing_procedure_calls() {
    use jai_intern::PolyArg;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Buffer :: struct(Count: s64) #modify { Count += 1; } {}
        Buffer_4 :: struct { items: [4] u8; }
        value :: () -> u64 { return 7; }
        main :: () -> s64 {
            ordinary := size_of(value());
            return size_of(Buffer(3));
        }
        "[..])
            .into(),
    );
    let (template, _) = authored_aggregate(&mut world, &file, "Buffer", NominalKind::Struct);
    assert!(template.has_modify());
    let (instance, shape) = authored_aggregate(&mut world, &file, "Buffer_4", NominalKind::Struct);
    let pre = world.pool.intern_const(ConstView::I64(3));
    let post = world.pool.intern_const(ConstView::I64(4));
    let pre = world
        .pool
        .intern_modify_inputs(&[Some(PolyArg::Const(pre))]);
    let post = world.pool.intern_poly_args(&[PolyArg::Const(post)]);
    world.chosen_modify = Some((
        ModifyKey {
            decl: DEF,
            inputs: pre,
        },
        post,
    ));
    world.chosen_struct = Some((DEF, post, instance.nominal));
    world.shape = Some(shape);
    world.header = Some(Header::Aggregate(template));
    world.scopes[0]
        .declare(SymId::intern("Buffer"), DEF)
        .unwrap();
    let value = SymId::intern("value");
    let value_proc = ProcId::from_u32(1);
    let (header, _) = procedure_parts(&world, &file, value, value_proc);
    let value_def = DefId::from_u32(1);
    world
        .extra_headers
        .insert(value_def, Header::Procedure(header));
    world.scopes[0].declare(value, value_def).unwrap();
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let sizes: Vec<_> = body
        .values
        .iter()
        .filter(|&&(id, _)| {
            matches!(fragment.expr(id), jai_ir::ExprView::Builtin {
                kind: jai_ir::Builtin::SizeOf,
                ..
            })
        })
        .map(|&(_, value)| world.pool.const_view(value))
        .collect();
    assert_eq!(sizes.len(), 2);
    assert!(sizes.contains(&ConstView::I64(8)));
    assert!(sizes.contains(&ConstView::I64(4)));
    assert_eq!(body.calls.len(), 1);
    assert_eq!(body.calls[0].1.target, CallTarget::Direct(value_proc));
}

#[test]
fn aggregate_patterns_add_type_bindings_after_the_authored_slots() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Table :: struct (T: Type, a, b: T, map: ($X, T) -> $Y, again: X, items: ..$P) {}
    "[..])
            .into(),
    );
    let (header, _) = authored_aggregate(&mut world, &file, "Table", NominalKind::Struct);
    let pool = &world.pool;
    let [x, y, p] = ["X", "Y", "P"].map(SymId::intern);
    assert_eq!(header.parameters().len(), 6);
    assert_eq!(header.dependent_parameters(), &[1, 2, 3, 4]);
    assert_eq!(
        header.inferred_parameters(pool),
        &[(x, 3), (y, 3), (p, 5)].map(|(name, owner)| InferredBinder {
            name,
            owner,
            direct: false,
        })
    );
    assert_eq!(header.binding_count(pool), 9);
    assert_eq!(header.binders_before(pool, 3).count(), 3);
    assert_eq!(
        header
            .binders_before(pool, 4)
            .map(|(name, _)| name)
            .collect::<Vec<_>>(),
        ["T", "a", "b", "map", "X", "Y"].map(SymId::intern)
    );
    assert!(matches!(
        header.specialization_binders(pool).nth(5),
        Some((_, BinderType::Pack(_)))
    ));
    assert_eq!(
        header
            .specialization_binders(pool)
            .skip(6)
            .map(|(name, binder)| {
                assert!(matches!(binder, BinderType::Inferred));
                name
            })
            .collect::<Vec<_>>(),
        [x, y, p]
    );
}

#[test]
fn template_default_keys_preserve_parameter_indices_beyond_u16() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let prefix = pool.intern_poly_args(&[]);
    let index = usize::from(u16::MAX) + 1;
    let key = TemplateDefaultKey::new(DEF, prefix, index as u32);
    assert_eq!(key.parameter_index(), index);
    assert_ne!(
        EvalKey::SignatureType(key),
        EvalKey::SignatureType(TemplateDefaultKey::new(DEF, prefix, 0)),
    );
}

#[test]
fn aggregate_parameter_type_and_default_use_the_bound_prefix() {
    use jai_check::rules::generics::{PolyBindings, specialize_type};
    use jai_intern::{PolyArg, TypeView};

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Table :: struct (K: Type, V: Type, hash: (K) -> u32 = null) {}
        hash_key :: (key: s64) -> u32 { return 1; }
        explicit :: (table: Table(s64, s64, hash_key)) {}
        main :: (table: Table(s64, s64)) {}
        "[..])
            .into(),
    );
    let (template, _) = authored_aggregate(&mut world, &file, "Table", NominalKind::Struct);
    let template_id = template.template_id().unwrap();
    let hash = template.parameters()[2];
    let pool = &world.pool;
    let TypeView::Procedure(pattern) = pool.type_view(hash.ty) else {
        panic!("expected a procedure type");
    };
    let k = SymId::intern("K");
    assert_eq!(
        pool.type_view(pool.proc_sig(pattern).params[0]),
        TypeView::PolymorphicVar(k)
    );
    let Some(ParameterDefault::Value(site)) = hash.default else {
        panic!("expected the authored null default");
    };
    let mut bindings = PolyBindings::default();
    assert!(bindings.bind(k, PolyArg::Type(TypeId::S64)));
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    let expected = specialize_type(&world, hash.ty, &bindings, &mut reader)
        .unwrap()
        .unwrap();
    let TypeView::Procedure(concrete) = pool.type_view(expected) else {
        panic!("expected a concrete procedure type");
    };
    assert_eq!(pool.proc_sig(concrete).params.as_slice(), [TypeId::S64]);
    let name = SymId::intern("Table");
    let declaration = file
        .lower_declaration(file.outline().lookup(name)[0])
        .unwrap();
    let mut diags = DiagSink::default();
    let eval = FacetKey::ComptimeEval(EvalKey::Site(SITE));
    let result = check_const_at(
        &world,
        ConstExpressionInput {
            consumer: eval,
            scope: ROOT,
            fragment_id: site.fragment,
            fragment: &declaration,
            expected: ExpectedType::Concrete(expected),
        },
        jai_ir::LocalExprId::from_u32(site.index),
        &mut diags,
        &mut Vec::new(),
    );
    let CheckOutcome::Ready(default) = result else {
        panic!("{result:?}: {:?}", diags.as_slice());
    };
    assert_eq!(default.ty, expected);
    assert_eq!(pool.const_view(default.value), ConstView::Null);
    let prefix = [PolyArg::Type(TypeId::S64); 2];
    world.chosen_default = Some((
        TemplateDefaultKey::new(DEF, pool.intern_poly_args(&prefix), 2),
        default.ty,
        default.value,
    ));
    let args = pool.intern_poly_args(&[prefix[0], prefix[1], PolyArg::Const(default.value)]);
    let nominal = NominalDecl {
        kind: NominalKind::Struct,
        name,
        file: FILE,
        range: declaration.span(),
        parent: None,
        template: Some((template_id, args)),
    };
    let instance = pool.register_nominal(nominal);
    world.chosen_struct = Some((DEF, args, instance));
    world.header = Some(Header::Aggregate(template));
    world.scopes[0].declare(name, DEF).unwrap();
    let (header, _) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    assert_eq!(header.params[0].ty, world.pool.nominal(instance).ty);

    let hash_name = SymId::intern("hash_key");
    let hash_proc = ProcId::from_u32(1);
    let (header, _) = procedure_parts(&world, &file, hash_name, hash_proc);
    let hash_def = DefId::from_u32(1);
    world
        .extra_headers
        .insert(hash_def, Header::Procedure(header));
    world.scopes[0].declare(hash_name, hash_def).unwrap();
    let pool = &world.pool;
    let callback = pool.intern_const(ConstView::Proc(hash_proc));
    let args = pool.intern_poly_args(&[prefix[0], prefix[1], PolyArg::Const(callback)]);
    let instance = pool.register_nominal(NominalDecl {
        template: Some((template_id, args)),
        ..nominal
    });
    world.chosen_struct = Some((DEF, args, instance));
    let (header, _) = procedure_parts(&world, &file, SymId::intern("explicit"), PROC);
    assert_eq!(header.params[0].ty, world.pool.nominal(instance).ty);
}

#[test]
fn struct_instance_parameters_are_constant_members_not_storage() {
    use jai_intern::PolyArg;
    use jai_ir::ExprView;

    let mut world = World::default();
    let source = IrFile::parse(
        FILE,
        (&b"
        Table :: struct (Key_Type: Type, Value_Type: Type, LOAD_FACTOR_PERCENT: u32 = 70) {
            stored: u32;
        }
        main :: (ptr: *Table(s64, s64), table: Table(s64, s64)) -> u32 {
            #assert ptr.LOAD_FACTOR_PERCENT > 0;
            #assert table.LOAD_FACTOR_PERCENT == 70;
            #assert Table(s64, s64).LOAD_FACTOR_PERCENT == 70;
            #assert ptr.Key_Type == s64;
            #assert table.Key_Type == s64;
            #assert Table(s64, s64).Key_Type == s64;
            local: Table(s64, s64).Key_Type;
            return ptr.LOAD_FACTOR_PERCENT + table.stored;
        }
        "[..])
            .into(),
    );
    let (template, mut shape) =
        authored_aggregate(&mut world, &source, "Table", NominalKind::Struct);
    assert!(matches!(
        template.parameters()[2].default,
        Some(ParameterDefault::Value(_))
    ));
    let pool = &world.pool;
    let factor = pool.intern_const(ConstView::U64(70));
    let prefix = [PolyArg::Type(TypeId::S64); 2];
    world.chosen_default = Some((
        TemplateDefaultKey::new(DEF, pool.intern_poly_args(&prefix), 2),
        TypeId::U32,
        factor,
    ));
    let args = pool.intern_poly_args(&[prefix[0], prefix[1], PolyArg::Const(factor)]);
    let name = SymId::intern("Table");
    let instance = pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name,
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: Some((template.template_id().unwrap(), args)),
    });
    let key = pool.intern_const(ConstView::Type(TypeId::S64));
    shape.nominal = instance;
    shape.ty = pool.nominal(instance).ty;
    world.shape = Some(shape);
    world.header = Some(Header::Aggregate(template));
    world.chosen_struct = Some((DEF, args, instance));
    world.scopes[0].declare(name, DEF).unwrap();

    let (header, fragment) = procedure_parts(&world, &source, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let factor_name = SymId::intern("LOAD_FACTOR_PERCENT");
    let key_name = SymId::intern("Key_Type");
    let mut counts = [0; 2];
    for id in fragment.expr_ids() {
        let ExprView::Member { name, .. } = fragment.expr(id) else {
            continue;
        };
        let (index, ty, value) = match name {
            name if name == factor_name => (0, TypeId::U32, factor),
            name if name == key_name => (1, TypeId::TYPE, key),
            _ => continue,
        };
        assert_eq!(body.expr_type(id), ty);
        assert_eq!(body.binding(id), Some(Binding::Const(value)));
        assert_eq!(body.place(id), None);
        counts[index] += 1;
    }
    assert_eq!(counts, [4, 3]);
    assert!(
        body.locals
            .iter()
            .any(|local| local.name.as_str() == "local" && local.ty == TypeId::S64)
    );
    let stored = SymId::intern("stored");
    let projected = fragment
        .expr_ids()
        .find(|&id| matches!(fragment.expr(id), ExprView::Member {name, ..} if name == stored))
        .unwrap();
    assert!(matches!(
        body.place(projected),
        Some(Place::Projection { .. })
    ));
}

#[test]
fn static_string_index_reads_counted_bytes_without_folding_runtime_loads() {
    let world = World::default();
    let source = IrFile::parse(
        FILE,
        r#"
        main :: () -> u8 {
            TEXT :: "é\0b";
            #assert "a"[0] == 97;
            #assert TEXT[1] == 169;
            #assert TEXT[2] == 0;
            #assert TEXT[TEXT.count - 1] == 98;
            return TEXT[1];
        }
        "#
        .as_bytes()
        .into(),
    );
    let (header, fragment) = procedure_parts(&world, &source, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert!(
        body.places
            .iter()
            .any(|(_, place)| matches!(place, Place::Index { .. }))
    );
}

#[test]
fn explicit_fixed_array_extent_and_constant_index() {
    use jai_intern::TypeView;
    use jai_ir::ExprView;

    let world = World::default();
    let source = IrFile::parse(
        FILE,
        (&b"
        main :: () -> u64 {
            SEED :: [2] u64.[0x0706050403020100, 0x0f0e0d0c0b0a0908];
            #assert SEED[0] == 0x0706050403020100;
            return SEED[1];
        }
        "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &source, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let array = fragment
        .expr_ids()
        .find(|&id| {
            matches!(fragment.expr(id), ExprView::Aggregate {
                is_array: true,
                ..
            })
        })
        .unwrap();
    let ty = body.expr_type(array);
    assert_eq!(world.pool.type_view(ty), TypeView::FixedArray {
        elem: TypeId::U64,
        len: 2
    });
    let value = body.values.iter().find(|&&(id, _)| id == array).unwrap().1;
    let ConstView::Aggregate(array) = world.pool.const_view(value) else {
        panic!("expected a constant array")
    };
    assert_eq!(array.ty, ty);
    let index = fragment
        .expr_ids()
        .filter(|&id| matches!(fragment.expr(id), ExprView::Index { .. }))
        .max_by_key(|&id| fragment.expr_span(id).start)
        .unwrap();
    assert_eq!(body.expr_type(index), TypeId::U64);
    assert_eq!(body.place(index), None);
    assert!(body.values.iter().any(|&(id, value)| {
        id == index
            && jai_check::rules::const_eval::as_integer(world.pool.const_view(value))
                == Some(0x0F0E0D0C0B0A0908)
    }));
}

#[test]
fn type_info_members_fold_in_static_conditions_and_runtime_operands() {
    use jai_intern::TypeView;
    use jai_ir::ExprView;

    let mut world = World::default();
    let source = IrFile::parse(
        FILE,
        (&b"
        Type_Info_Tag :: enum u32 { INTEGER :: 41; FLOAT :: 42; }
        Type_Info :: struct { type: Type_Info_Tag; runtime_size: s64; }
        Type_Info_Integer :: struct { using info: Type_Info; signed: bool; }
        main :: (value: s64) -> s64 {
            #if type_info(s64).type != .FLOAT && type_info(s64).type == .INTEGER
                && (type_info(s64).runtime_size == 8 || 1 / 0 == 1) {
                return value + type_info(s64).runtime_size;
            } else {
                return inactive_branch;
            }
        }
        "[..])
            .into(),
    );
    let (tag, shape) = authored_aggregate(&mut world, &source, "Type_Info_Tag", NominalKind::Enum);
    let integer = shape.variants[0].value;
    world.extra_shapes.insert(tag.nominal, shape);
    world.header = Some(Header::Aggregate(tag));
    world.scopes[0]
        .declare(SymId::intern("Type_Info_Tag"), DEF)
        .unwrap();
    let (base, shape) = authored_aggregate(&mut world, &source, "Type_Info", NominalKind::Struct);
    let base_def = DefId::from_u32(1);
    world.extra_shapes.insert(base.nominal, shape);
    world
        .extra_headers
        .insert(base_def, Header::Aggregate(base));
    world.scopes[0]
        .declare(SymId::intern("Type_Info"), base_def)
        .unwrap();
    let (integer_record, shape) = authored_aggregate(
        &mut world,
        &source,
        "Type_Info_Integer",
        NominalKind::Struct,
    );
    world.extra_shapes.insert(integer_record.nominal, shape);
    world.reflection = Some(world.pool.intern_type(TypeView::Pointer {
        pointee: integer_record.ty,
    }));
    let (header, fragment) = procedure_parts(&world, &source, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let size = world.pool.intern_const(ConstView::I64(8));
    for id in fragment.expr_ids() {
        if let ExprView::Member {
            base: Some(_),
            name,
        } = fragment.expr(id)
        {
            let expected = match name.as_str() {
                "type" => integer,
                "runtime_size" => size,
                _ => unreachable!(),
            };
            assert_eq!(body.binding(id), Some(Binding::Const(expected)));
            assert_eq!(body.place(id), None);
        }
    }
}

#[test]
fn rotate_counts_keep_their_own_type_and_wrap_by_the_word_width() {
    use jai_ir::{ExprView, Operator};

    let world = World::default();
    let source = IrFile::parse(
        FILE,
        (&b"
        main :: (word: u8, amount: s64) -> u8 {
            #assert ((cast(u8) 0x81) <<< 257) == 3;
            #assert ((cast(u8) 3) >>> 1) == 0x81;
            word <<<= amount;
            word >>>= amount;
            return word <<< amount;
        }
        "[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &source, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    for op in [Operator::RotateLeft, Operator::RotateRight] {
        assert!(body.operations.iter().any(
            |(_, checked)| matches!(checked, CheckedOperation::Compound(value) if *value == op)
        ));
    }
    let runtimes = fragment
        .expr_ids()
        .filter_map(|id| match fragment.expr(id) {
            ExprView::Binary {
                op: Operator::RotateLeft | Operator::RotateLeftAssign | Operator::RotateRightAssign,
                lhs,
                rhs,
            } if body.expr_type(lhs) == TypeId::U8 && body.expr_type(rhs) == TypeId::S64 => {
                Some(rhs)
            },
            _ => None,
        });
    let mut count = 0;
    for rhs in runtimes {
        assert!(!body.conversions.iter().any(|(expr, _)| *expr == rhs));
        count += 1;
    }
    assert_eq!(count, 3);
}

#[test]
fn pointer_type_values_form_aliases_in_expression_position() {
    use jai_intern::TypeView;
    let world = World::default();
    let file = IrFile::parse(FILE, (&b"CXFile :: *void; PP :: **s32;"[..]).into());
    let pool = &world.pool;
    let p = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::S32,
    });
    let pp = pool.intern_type(TypeView::Pointer { pointee: p });
    for (name, expected) in [("CXFile", TypeId::PTR_VOID), ("PP", pp)] {
        let fragment = file
            .lower_declaration(file.outline().lookup(SymId::intern(name))[0])
            .unwrap();
        let mut diagnostics = DiagSink::default();
        let result = check_header(
            &world,
            DeclInput::standalone(DEF, None, ROOT, FragmentId::ROOT, &fragment).unwrap(),
            &mut diagnostics,
            &mut Vec::new(),
        );
        assert!(
            matches!(result, CheckOutcome::Ready(Header::Alias(alias)) if alias.ty == expected),
            "{name}: {result:?}: {:?}",
            diagnostics.as_slice()
        );
    }
}

#[test]
fn aggregate_type_queries_see_earlier_fields_without_storage() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Seed :: enum u8 { X :: 0; Y :: 1; }
        S :: struct {
            a: enum u8 { X :: 0; Y :: 1; } = .X;
            b: type_of(a) = .Y;
            storage: [size_of(a)] u8;
        }
        "[..])
            .into(),
    );
    let (header, shape) = authored_aggregate(&mut world, &file, "Seed", NominalKind::Enum);
    // The test world supplies the admitted identity of the inline enum.
    let y = shape.variants[1].value;
    world.anonymous = Some(header.ty);
    world.extra_shapes.insert(header.nominal, shape);
    let (_, shape) = authored_aggregate(&mut world, &file, "S", NominalKind::Struct);
    assert_eq!(shape.fields[0].ty, header.ty);
    assert_eq!(shape.fields[1].ty, header.ty);
    assert_eq!(shape.fields[1].default, Some(y));
    assert_eq!(
        world.pool.type_view(shape.fields[2].ty),
        jai_intern::TypeView::FixedArray {
            elem: TypeId::U8,
            len: 1
        }
    );
}

#[test]
fn multi_result_call_is_checked_once_per_group_and_keeps_output_ordinals() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        pair :: () -> s32, bool, u8 { return 7, true, 9; }
        main :: () { x, y := pair(); x, y = pair(); _, y = pair(); }
        too_many :: () { a, b, c, d := pair(); }
        "[..])
            .into(),
    );
    let name = SymId::intern("pair");
    let callee = ProcId::from_u32(1);
    let (header, _) = procedure_parts(&world, &file, name, callee);
    world.scopes[0].declare(name, DEF).unwrap();
    world.header = Some(Header::Procedure(header));
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert_eq!(body.calls.len(), 3);
    let [(_, declaration)] = body.multi_declarations.as_slice() else {
        panic!("expected one declaration plan")
    };
    let [(_, assignment), (_, discarded)] = body.multi_assignments.as_slice() else {
        panic!("expected two assignment plans")
    };
    for plan in [declaration, assignment, discarded] {
        assert_eq!(
            body.call(match plan.source {
                MultiSource::Call(call) => call,
                _ => panic!("expected a call source"),
            })
            .unwrap()
            .target,
            CallTarget::Direct(callee)
        );
        assert_eq!(plan.outputs.len(), 2);
    }
    let [
        MultiOutput::Store {
            target: MultiTarget::Local(x),
            conversion: first,
        },
        MultiOutput::Store {
            target: MultiTarget::Local(y),
            conversion: second,
        },
    ] = &*declaration.outputs
    else {
        panic!("expected new bindings")
    };
    assert_eq!(
        (body.locals[*x].name.as_str(), first.to),
        ("x", TypeId::S32)
    );
    assert_eq!(
        (body.locals[*y].name.as_str(), second.to),
        ("y", TypeId::BOOL)
    );
    let [
        MultiOutput::Store {
            target: MultiTarget::Place(first),
            ..
        },
        MultiOutput::Store {
            target: MultiTarget::Place(second),
            ..
        },
    ] = &*assignment.outputs
    else {
        panic!("expected assignments to existing places")
    };
    assert_eq!(body.binding(*first), Some(Binding::Local(*x)));
    assert_eq!(body.binding(*second), Some(Binding::Local(*y)));
    assert!(matches!(discarded.outputs[0], MultiOutput::Discard));

    let (header, fragment) = procedure_parts(&world, &file, SymId::intern("too_many"), PROC);
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Procedure.check(
        &world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment: &fragment,
            scope: ROOT,
            results: &[],
            signature: header.signature,
            params: &header.params,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    assert!(matches!(result, CheckOutcome::Failed(_)));
    assert_eq!(
        diagnostics.as_slice()[0].message,
        "more assignment targets than call results: 4 targets, 3 results"
    );
}

#[test]
fn lookup_namespace_does_not_inherit_lexical_parent_names() {
    let mut world = World::default();
    let child = world.add_scope(Some(ROOT));
    world.scopes[ROOT.index()]
        .declare(SymId::DATA, DEF)
        .unwrap();
    let request = LookupRequest {
        site: LookupSite {
            scope: child,
            syntax: ROOT_SYNTAX_CONTEXT,
        },
        backticks: 0,
        symbol: SymId::DATA,
        kind: LookupKind::OverloadSet,
        type_query: false,
        span: TextRange::new(0, 0),
        consumer: FacetKey::Body(PROC, 0),
    };
    let mut bypasses = Vec::new();
    assert!(matches!(
        lookup(&world, request, &mut bypasses),
        Ok(LookupAnswer::Single(_))
    ));
    assert_eq!(
        lookup_namespace(&world, request, &mut bypasses),
        Ok(LookupAnswer::NotFound)
    );
    world.scopes[child.index()].register_mutator(MutatorId::from_u32(0));
    assert_eq!(
        lookup_namespace(&world, request, &mut bypasses),
        Err(LookupError::Wait(WaitTarget::ScopeMutators(child)))
    );
    world.cyclic = true;
    assert_eq!(
        lookup_namespace(&world, request, &mut bypasses),
        Ok(LookupAnswer::NotFound)
    );
    assert_eq!(bypasses[0].observed, ObservedAnswer::NotFound);
}

#[test]
fn explicit_type_binder_specializes_the_return_and_stays_constant_in_the_body() {
    use jai_check::rules::generics::{PolyBindings, specialize_type};
    use jai_intern::TypeView;

    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        New :: ($T: Type, initialized := true) -> *T {
            #assert size_of(T) == 4;
            value: T;
            return cast(*T) null;
        }
        main :: () -> *s32 { return New(s32); }
        "[..])
            .into(),
    );
    let name = SymId::intern("New");
    let t = SymId::intern("T");
    let proc = ProcId::from_u32(1);
    let (mut original, source) = procedure_parts(&world, &file, name, proc);
    let pool = &world.pool;
    assert_eq!(original.params[0].binder, ParameterBinder::TypeParameter);
    let TypeView::Pointer { pointee } =
        pool.type_view(pool.proc_sig(original.signature).returns[0])
    else {
        panic!("expected a pointer return")
    };
    assert_eq!(pool.type_view(pointee), TypeView::PolymorphicVar(t));
    let mut bindings = PolyBindings::default();
    let arg = PolyArg::Type(TypeId::S32);
    assert!(bindings.bind(t, arg));
    let pattern = pool.intern_type(TypeView::Procedure(original.signature));
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    let concrete = specialize_type(&world, pattern, &bindings, &mut reader)
        .unwrap()
        .unwrap();
    let TypeView::Procedure(signature) = pool.type_view(concrete) else {
        panic!("expected a concrete procedure")
    };
    let ty = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::S32,
    });
    assert_eq!(pool.proc_sig(signature).returns.as_slice(), [ty]);
    let args = pool.intern_poly_args(&[arg]);
    let selected = ProcedureHeader {
        generics: None,
        signature,
        results: Box::new([]),
        generic: false,
        ..original.clone()
    };
    original.proc = None;
    world.chosen_proc = Some((
        ProcInstanceKey {
            decl: DEF,
            args,
            signature: original.signature,
        },
        Header::Procedure(selected.clone()),
    ));
    world.header = Some(Header::Procedure(original));
    world.scopes[0].declare(name, DEF).unwrap();
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let (id, call) = &body.calls[0];
    assert_eq!(call.target, CallTarget::Direct(proc));
    assert_eq!(call.signature, signature);
    assert_eq!(body.expr_type(*id), ty);

    world.poly_binding = Some((ROOT, t, arg));
    let body = checked_procedure(&world, &selected, &source);
    assert!(
        body.locals
            .iter()
            .any(|local| local.name.as_str() == "value" && local.ty == TypeId::S32)
    );
    assert!(body.bindings.iter().any(|(_, binding)| matches!(binding, Binding::Const(value) if world.pool.const_view(*value) == ConstView::Type(TypeId::S32))));
}

#[test]
fn dynamic_array_allocator_is_a_projection_with_the_context_allocator_type() {
    use jai_intern::{FieldLayoutInput, StructLayout};
    let mut world = World::default();
    let layout = FieldLayoutInput::new(8, 8);
    world.context = Some(
        ContextRegistry::from_preload(
            StructLayout::structure(&[layout]).unwrap(),
            Box::new([ContextField {
                name: SymId::ALLOCATOR,
                def: DEF,
                ty: TypeId::U64,
                interface: None,
                offset: 0,
                storage: layout,
                default: None,
            }]),
        )
        .unwrap(),
    );
    let file = IrFile::parse(
        FILE,
        (&b"main :: (arr: [..] s32) -> u64 { arr.allocator = 7; return arr.allocator; }"[..])
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert_eq!(body.places.len(), 2);
    for (expr, place) in &body.places {
        assert_eq!(body.expr_type(*expr), TypeId::U64);
        assert!(
            matches!(place, Place::Projection { path, .. } if path.as_slice() == [PlaceStep::Allocator])
        );
    }
}

#[test]
fn bare_import_qualifiers_preserve_unqualified_types_and_local_shadows() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        File :: struct { file_open: s64; }
        Color :: enum { RED; }
        main :: (plain: File, qualified: File.File) -> s64 {
            #assert Color.RED == .RED;
            return File.file_open;
        }
        local :: (File: File) -> s64 { return File.file_open; }
        "[..])
            .into(),
    );
    let file_scope = world.add_scope(Some(ROOT));
    let file_module = ModuleInstanceId::from_u32(file_scope.to_u32());
    let color_scope = world.add_scope(Some(ROOT));
    let color_module = ModuleInstanceId::from_u32(color_scope.to_u32());
    let file_name = SymId::intern("File");
    let color_name = SymId::intern("Color");
    let open = SymId::intern("file_open");
    let (file_header, file_shape) =
        authored_aggregate(&mut world, &file, "File", NominalKind::Struct);
    let file_ty = file_header.ty;
    world.extra_shapes.insert(file_header.nominal, file_shape);
    let (color_header, color_shape) =
        authored_aggregate(&mut world, &file, "Color", NominalKind::Enum);
    world.extra_shapes.insert(color_header.nominal, color_shape);
    world.header = Some(Header::Aggregate(file_header));
    world.scopes[file_scope.index()]
        .declare(file_name, DEF)
        .unwrap();
    let color_def = DefId::from_u32(1);
    world
        .extra_headers
        .insert(color_def, Header::Aggregate(color_header));
    world.scopes[color_scope.index()]
        .declare(color_name, color_def)
        .unwrap();
    let open_def = DefId::from_u32(2);
    world.extra_headers.insert(open_def, Header::Constant {
        interface: None,
        ty: TypeId::S64,
        mask_bits: None,
    });
    world.values.insert(open_def, ConstId::ONE_I64);
    world.scopes[file_scope.index()]
        .declare(open, open_def)
        .unwrap();
    world.using(ROOT, Some(file_scope), None);
    world.using(ROOT, Some(color_scope), None);
    world.scopes[0].add_bare_import(file_name, file_module);
    world.scopes[0].add_bare_import(file_name, file_module);
    world.scopes[0].add_bare_import(color_name, color_module);
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    assert!(header.params.iter().all(|param| param.ty == file_ty));
    let body = checked_procedure(&world, &header, &fragment);
    assert!(
        body.bindings
            .iter()
            .any(|(_, binding)| *binding == Binding::Const(ConstId::ONE_I64))
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::intern("local"), PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert!(
        matches!(body.places.as_slice(), [(_, Place::Projection { path, .. })] if path.as_slice() == [PlaceStep::Field(0)])
    );
}

#[test]
fn enum_truth_bool_cast_and_allocated_compose_with_forward_returns() {
    use jai_check::rules::conversions::Conversion;
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        State :: enum u8 { EMPTY :: 0; FULL :: 1; }
        pair :: (state: State, rows: [..]s64) -> (u8, s64) {
            if state return cast(u8) true, rows.allocated;
            return 0, 0;
        }
        main :: (state: State, rows: [..]s64) -> (u64, s64) { return pair(state, rows); }
        "[..])
            .into(),
    );
    let (state, shape) = authored_aggregate(&mut world, &file, "State", NominalKind::Enum);
    world.extra_shapes.insert(state.nominal, shape);
    world.header = Some(Header::Aggregate(state));
    world.scopes[0]
        .declare(SymId::intern("State"), DEF)
        .unwrap();
    let name = SymId::intern("pair");
    let proc = ProcId::from_u32(1);
    let (pair, ir) = procedure_parts(&world, &file, name, proc);
    let body = checked_procedure(&world, &pair, &ir);
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.kind == Conversion::ToBool)
    );
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.kind == Conversion::BoolToNumeric)
    );
    assert!(
        body.values
            .iter()
            .any(|&(_, value)| value == ConstId::ONE_I64)
    );
    assert!(
        matches!(body.places.as_slice(), [(_, Place::Projection { path, .. })] if path.as_slice() == [PlaceStep::Capacity])
    );
    let def = DefId::from_u32(1);
    world.scopes[0].declare(name, def).unwrap();
    world.extra_headers.insert(def, Header::Procedure(pair));
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.calls.len(), 1);
    let [(_, plan)] = body.multi_returns.as_slice() else {
        panic!("expected a forwarded return")
    };
    assert_eq!(
        body.call(plan.call).unwrap().target,
        CallTarget::Direct(proc)
    );
    assert_eq!(plan.conversions[0].to, TypeId::U64);
    assert_eq!(plan.conversions[0].kind, Conversion::Numeric);
    assert_eq!(plan.conversions[1].to, TypeId::S64);
}

#[test]
fn initializer_of_distinguishes_recursive_zero_and_nonzero_defaults() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Inner :: struct { number: s32 = 23; }
        main :: (data: *void) {
            no_init :: initializer_of([0]Inner);
            initialize :: initializer_of([2]Inner);
            #if no_init { inactive(); }
            #if initialize { initialize(data); } else { inactive(); }
        }
        "[..])
            .into(),
    );
    let (inner, shape) = authored_aggregate(&mut world, &file, "Inner", NominalKind::Struct);
    let target = world.pool.intern_type(jai_intern::TypeView::FixedArray {
        elem: inner.ty,
        len: 2,
    });
    world.extra_shapes.insert(inner.nominal, shape);
    world.header = Some(Header::Aggregate(inner));
    world.scopes[0]
        .declare(SymId::intern("Inner"), DEF)
        .unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert!(body.values.iter().any(|&(_, value)| value == ConstId::NULL));
    assert!(
        body.values
            .iter()
            .any(|&(_, value)| world.pool.const_view(value) == ConstView::Initializer(target))
    );
    assert!(matches!(body.calls.as_slice(), [(_, ResolvedCall {
        target: CallTarget::Indirect { .. },
        ..
    })]));
}

#[test]
fn retyped_foreign_call_uses_the_destination_signature_indirectly() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        abs :: (n: s32, args: ..Any) -> s32 #foreign;
        main :: () -> s32 { return (cast((s32) -> s32 #c_call) abs)(-42); }
        "[..])
            .into(),
    );
    let name = SymId::intern("abs");
    let fragment = file
        .lower_declaration(file.outline().lookup(name)[0])
        .unwrap();
    let mut diagnostics = DiagSink::default();
    let input = DeclInput::standalone(
        DEF,
        Some(ProcId::from_u32(1)),
        ROOT,
        FragmentId::ROOT,
        &fragment,
    )
    .unwrap();
    let CheckOutcome::Ready(header) =
        check_header(&world, input, &mut diagnostics, &mut Vec::new())
    else {
        panic!("{:?}", diagnostics.as_slice());
    };
    world.header = Some(header);
    world.scopes[0].declare(name, DEF).unwrap();
    let (main, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &main, &fragment);
    let [
        (
            _,
            ResolvedCall {
                target: CallTarget::Indirect { signature, .. },
                ..
            },
        ),
    ] = body.calls.as_slice()
    else {
        panic!("cast recovered the declaration instead of calling indirectly");
    };
    let sig = world.pool.proc_sig(*signature);
    assert_eq!(sig.params.as_slice(), [TypeId::S32]);
    assert_eq!(sig.returns.as_slice(), [TypeId::S32]);
    assert_eq!(sig.varargs, jai_intern::Varargs::None);
    assert_eq!(sig.flags, jai_intern::ProcFlags::C_CALL);
}

#[test]
fn local_procedure_names_have_no_storage_and_restore_outer_values() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        prototype :: (value: s32 = 5) -> s32 { return value; }
        main :: () -> s32 {
            local := cast(s32) 7;
            {
                local :: (value: s32 = 5) -> s32 { return value; }
                local();
                procedure_value := local;
            }
            return local;
        }
        "[..])
            .into(),
    );
    let proc = ProcId::from_u32(1);
    let (header, _) = procedure_parts(&world, &file, SymId::intern("prototype"), proc);
    world.header = Some(Header::Procedure(header));
    world.local_proc = Some(DEF);
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    let [(_, call)] = body.calls.as_slice() else {
        panic!("expected one local call")
    };
    assert_eq!(call.target, CallTarget::Direct(proc));
    assert!(matches!(call.args[0].source, ArgSource::Default(_)));
    assert_eq!(body.locals.len(), 2);
    assert_eq!(body.locals[LocalSlotId::from_u32(0)].ty, TypeId::S32);
    assert!(
        body.bindings
            .iter()
            .any(|&(_, binding)| binding == Binding::Local(LocalSlotId::from_u32(0)))
    );
    assert_eq!(
        body.bindings
            .iter()
            .filter(|(_, binding)| *binding == Binding::ProcValue(proc))
            .count(),
        2
    );
}

#[test]
fn qualified_overload_calls_keep_defaults_and_local_module_precedence() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        own :: (value: s64, adjust: s64 = 3) -> s64 { return value; }
        imported :: (value: s64, adjust: s64 = 3) -> s64 { return value; }
        text :: (value: string) -> s64 { return value.count; }
        main :: () { pick(1); Alias.pick(1); Provider.pick(\"abc\"); }
        "[..])
            .into(),
    );
    let exports = world.add_scope(None);
    world.scopes[exports.index()].kind = ScopeKind::ModuleExport;
    world.scopes[0].parent = Some(exports);
    let foreign = world.add_scope(None);
    let module = ModuleInstanceId::from_u32(foreign.to_u32());
    let pick = SymId::intern("pick");
    for (index, name, scope) in [
        (1, "own", exports),
        (2, "imported", foreign),
        (3, "text", foreign),
    ] {
        let def = DefId::from_u32(index);
        let (header, _) =
            procedure_parts(&world, &file, SymId::intern(name), ProcId::from_u32(index));
        world.extra_headers.insert(def, Header::Procedure(header));
        world.scopes[scope.index()].declare(pick, def).unwrap();
    }
    world.using(ROOT, Some(foreign), None);
    world.scopes[0].add_bare_import(SymId::intern("Provider"), module);
    world.extra_headers.insert(DEF, Header::Module(module));
    world.scopes[0]
        .declare(SymId::intern("Alias"), DEF)
        .unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.calls.len(), 3);
    for (index, (_, call)) in (1..=3).zip(&body.calls) {
        assert_eq!(call.target, CallTarget::Direct(ProcId::from_u32(index)));
        if index != 3 {
            assert!(matches!(call.args[1].source, ArgSource::Default(_)));
        }
    }
}

#[test]
fn generic_named_contextual_literals_and_variadic_spreads_share_the_inferred_element() {
    use jai_check::rules::conversions::Conversion;
    use jai_check::rules::generics::{PolyBindings, specialize_type};
    use jai_intern::{TypeView, Varargs};
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Row :: struct { value: s64; }
        select :: (rows: []$T, item: T, rest: ..T) {}
        main :: (rows: [..]Row, rest: []Row) {
            select(item = .{ value = 7 }, rows = rows, ..rest);
            select(item = { value = 8 }, rows = rows, ..rest);
        }
        "[..])
            .into(),
    );
    let (row, shape) = authored_aggregate(&mut world, &file, "Row", NominalKind::Struct);
    let row_ty = row.ty;
    world.extra_shapes.insert(row.nominal, shape);
    world.header = Some(Header::Aggregate(row));
    world.scopes[0].declare(SymId::intern("Row"), DEF).unwrap();
    let proc = ProcId::from_u32(1);
    let name = SymId::intern("select");
    let (header, _) = procedure_parts(&world, &file, name, proc);
    let pool = &world.pool;
    let mut bindings = PolyBindings::default();
    assert!(bindings.bind(SymId::intern("T"), PolyArg::Type(row_ty)));
    let signature = pool.intern_type(TypeView::Procedure(header.signature));
    let (mut bypasses, mut reads) = Default::default();
    let mut reader = projection_reader(&mut bypasses, &mut reads);
    let concrete = specialize_type(&world, signature, &bindings, &mut reader)
        .unwrap()
        .unwrap();
    let TypeView::Procedure(signature) = pool.type_view(concrete) else {
        panic!("procedure signature")
    };
    assert_eq!(pool.proc_sig(signature).varargs, Varargs::Typed(row_ty));
    let mut selected = header.clone();
    selected.signature = signature;
    selected.generic = false;
    for (param, &ty) in selected
        .params
        .iter_mut()
        .zip(&pool.proc_sig(signature).params)
    {
        param.ty = ty;
    }
    let def = DefId::from_u32(1);
    let args = pool.intern_poly_args(&[PolyArg::Type(row_ty)]);
    world.chosen_proc = Some((
        ProcInstanceKey {
            decl: def,
            args,
            signature: header.signature,
        },
        Header::Procedure(selected),
    ));
    world.extra_headers.insert(def, Header::Procedure(header));
    world.scopes[0].declare(name, def).unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.calls.len(), 2);
    for (_, call) in &body.calls {
        assert_eq!(call.target, CallTarget::Direct(proc));
        assert_eq!(call.args[0].conversion.kind, Conversion::Slice);
        assert_eq!(call.args[1].conversion.to, row_ty);
        assert!(call.args[2].spread);
        assert_eq!(call.evaluation_order.as_slice(), [1, 0, 2]);
    }
}

#[test]
fn untyped_bare_braces_do_not_infer_an_aggregate_type() {
    let world = World::default();
    let file = IrFile::parse(FILE, (&b"main :: () { x := {1, 2}; }"[..]).into());
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Procedure.check(
        &world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment: &fragment,
            scope: ROOT,
            signature: header.signature,
            params: &header.params,
            results: &header.results,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    assert!(matches!(result, CheckOutcome::Failed(_)));
    assert!(diagnostics.as_slice().iter().any(|diag| {
        diag.message
            .contains("bare-brace literal needs an expected")
    }));
}

#[test]
fn c_string_conversion_uses_constant_bytes_and_does_not_win_over_string() {
    use jai_check::rules::conversions::Conversion;
    use jai_ir::ExprView;
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&br#"
        c_only :: (value: *u8) {}
        text :: (value: string) {}
        main :: (buffer: string) {
            key :: "CC";
            c_only("LIBCLANG_PATH");
            c_only(key);
            pick("literal");
            buffer[0] = #char "_";
        }
        "#[..])
            .into(),
    );
    let c = ProcId::from_u32(1);
    let text = ProcId::from_u32(2);
    let c_name = SymId::intern("c_only");
    let pick = SymId::intern("pick");
    let (header, _) = procedure_parts(&world, &file, c_name, c);
    world.header = Some(Header::Procedure(header));
    world.scopes[0].declare(c_name, DEF).unwrap();
    world.scopes[0].declare(pick, DEF).unwrap();
    let (header, _) = procedure_parts(&world, &file, SymId::intern("text"), text);
    let text_def = DefId::from_u32(1);
    world
        .extra_headers
        .insert(text_def, Header::Procedure(header));
    world.scopes[0].declare(pick, text_def).unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    let [(_, literal), (_, constant), (_, preferred)] = body.calls.as_slice() else {
        panic!("expected three checked calls")
    };
    for plan in [literal, constant] {
        assert_eq!(plan.target, CallTarget::Direct(c));
        let Conversion::StaticLiteral(id) = plan.args[0].conversion.kind else {
            panic!("expected a constant pointer")
        };
        assert!(matches!(world.pool.const_view(id), ConstView::CString(_)));
    }
    assert_eq!(preferred.target, CallTarget::Direct(text));
    assert_eq!(preferred.args[0].conversion.kind, Conversion::Identity);
    let index = ir
        .expr_ids()
        .find(|&id| matches!(ir.expr(id), ExprView::Index { .. }))
        .unwrap();
    assert_eq!(body.expr_type(index), TypeId::U8);
    assert!(matches!(body.place(index), Some(Place::Index { .. })));
}

#[test]
fn ifx_infers_both_enum_arm_directions_and_checks_block_tails() {
    use jai_check::rules::conversions::Conversion;
    use jai_ir::ExprView;
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Mode :: enum u8 { A :: 1; B :: 2; }
        main :: (condition: bool) -> u16 {
            first := ifx condition then Mode.A else .B;
            second := ifx condition then .A else Mode.B;
            tail := ifx condition { saved := first; ifx condition then saved else .B; } else second;
            pointer := cast(*void) 1;
            folded :: cast(u16) Mode.B;
            #assert folded == 2;
            return cast(u16) tail + folded;
        }
        "[..])
            .into(),
    );
    let (mode, shape) = authored_aggregate(&mut world, &file, "Mode", NominalKind::Enum);
    let ty = mode.ty;
    world.extra_shapes.insert(mode.nominal, shape);
    world.header = Some(Header::Aggregate(mode));
    world.scopes[0].declare(SymId::intern("Mode"), DEF).unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    for name in ["first", "second", "tail"] {
        assert!(
            body.locals
                .iter()
                .any(|local| local.name.as_str() == name && local.ty == ty)
        );
    }
    let block = ir
        .expr_ids()
        .find(|&expr| matches!(ir.expr(expr), ExprView::Block { .. }))
        .unwrap();
    assert_eq!(body.expr_type(block), ty);
    assert!(body.values.iter().all(|&(expr, _)| expr != block));
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.kind == Conversion::NumericChecked && plan.to == TypeId::U16)
    );
    assert!(
        body.conversions
            .iter()
            .any(|(_, plan)| plan.kind == Conversion::IntToPointer && plan.to == TypeId::PTR_VOID)
    );
}

#[test]
fn descriptor_literals_publish_physical_ordinals_for_typed_fields() {
    use jai_intern::{FieldLayoutInput, StructLayout};
    let mut world = World::default();
    let layout = FieldLayoutInput::new(8, 8);
    world.context = Some(
        ContextRegistry::from_preload(
            StructLayout::structure(&[layout]).unwrap(),
            Box::new([ContextField {
                name: SymId::ALLOCATOR,
                def: DEF,
                ty: TypeId::U64,
                interface: None,
                offset: 0,
                storage: layout,
                default: None,
            }]),
        )
        .unwrap(),
    );
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (pointer: *u8, a: u64) {
            text: string = .{data = pointer, count = 2};
            view: []u8 = .{2, pointer};
            dyn: [..]u8 = .{allocator = a, allocated = 4, data = pointer, count = 2};
        }
        "[..])
            .into(),
    );
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.initializers.len(), 3);
    for (id, fields) in &body.initializers {
        let ty = world.pool.type_view(body.expr_type(*id));
        let expected: &[u32] = match ty {
            jai_intern::TypeView::String => &[1, 0],
            jai_intern::TypeView::Slice { .. } => &[0, 1],
            jai_intern::TypeView::DynArray { .. } => &[3, 2, 1, 0],
            _ => panic!("expected a descriptor"),
        };
        assert!(
            fields
                .iter()
                .map(|(path, _)| {
                    assert_eq!(path.len(), 1);
                    path[0]
                })
                .eq(expected.iter().copied())
        );
    }
}

#[test]
fn arrays_use_their_count_as_conditions() {
    use jai_check::rules::conversions::Conversion;
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        main :: (view: []u8, growing: [..]u8, fixed: [2]u8) -> bool {
            if view && growing && fixed return true;
            return false;
        }
        "[..])
            .into(),
    );
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    let converted = body
        .conversions
        .iter()
        .filter(|(_, plan)| plan.kind == Conversion::ToBool)
        .count();
    assert_eq!(converted, 3);
}

#[test]
fn local_nominal_is_a_type_value_and_does_not_escape_its_block() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Local_Identity :: struct { payload: s64; }
        S :: struct { outer: u8; }
        main :: () {
            {
                S :: struct { payload: s64; }
                items: [..] S;
                record: S = S.{payload = 4};
                #assert size_of(S) == 8;
            }
            #assert size_of(S) == 1;
        }
        "[..])
            .into(),
    );
    let (inner, shape) =
        authored_aggregate(&mut world, &file, "Local_Identity", NominalKind::Struct);
    world.extra_shapes.insert(inner.nominal, shape);
    world.anonymous = Some(inner.ty);
    let (outer, shape) = authored_aggregate(&mut world, &file, "S", NominalKind::Struct);
    world.extra_shapes.insert(outer.nominal, shape);
    world.header = Some(Header::Aggregate(outer));
    world.scopes[0].declare(SymId::intern("S"), DEF).unwrap();
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.declarations.len(), 2);
    assert_eq!(body.locals.len(), 2);
    assert_eq!(body.locals[LocalSlotId::from_u32(1)].ty, inner.ty);
    assert_eq!(
        world
            .pool
            .type_view(body.locals[LocalSlotId::from_u32(0)].ty),
        jai_intern::TypeView::DynArray { elem: inner.ty }
    );
    assert!(
        body.values
            .iter()
            .any(|&(_, value)| world.pool.const_view(value) == ConstView::Type(inner.ty))
    );
}

#[test]
fn file_import_overloads_do_not_hide_outer_exact_matches() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"
        Process :: struct { pid: s64; }
        basic_deinit :: (value: *void) {}
        process_deinit :: (value: *Process) {}
        basic_same :: (value: *Process) {}
        process_same :: (value: *Process) {}
        main :: (value: *Process) { defer deinit(value); same(value); }
        "[..])
            .into(),
    );
    let outer = world.add_scope(None);
    let exports = world.add_scope(Some(outer));
    let private = world.add_scope(Some(exports));
    world.scopes[private.index()].kind = ScopeKind::ModulePrivate(ModuleInstanceId::from_u32(1));
    world.scopes[0].kind = ScopeKind::File;
    world.scopes[0].parent = Some(private);
    let basic = world.add_scope(None);
    world.using(ROOT, Some(basic), None);
    let (process, shape) = authored_aggregate(&mut world, &file, "Process", NominalKind::Struct);
    world.extra_shapes.insert(process.nominal, shape);
    world.header = Some(Header::Aggregate(process));
    world.scopes[exports.index()]
        .declare(SymId::intern("Process"), DEF)
        .unwrap();
    for (index, authored, name, scope) in [
        (1, "basic_deinit", "deinit", basic),
        (2, "process_deinit", "deinit", exports),
        (3, "basic_same", "same", basic),
        (4, "process_same", "same", exports),
    ] {
        let def = DefId::from_u32(index);
        let (header, _) = procedure_parts(
            &world,
            &file,
            SymId::intern(authored),
            ProcId::from_u32(index),
        );
        world.extra_headers.insert(def, Header::Procedure(header));
        world.scopes[scope.index()]
            .declare(SymId::intern(name), def)
            .unwrap();
    }
    let (header, ir) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &ir);
    assert_eq!(body.calls.len(), 2);
    assert!(
        body.calls
            .iter()
            .any(|(_, call)| call.target == CallTarget::Direct(ProcId::from_u32(2)))
    );
    assert!(
        body.calls
            .iter()
            .any(|(_, call)| call.target == CallTarget::Direct(ProcId::from_u32(3)))
    );

    world.scopes[outer.index()].register_mutator(MutatorId::from_u32(0));
    world.cyclic = true;
    let mut bypasses = Vec::new();
    let answer = lookup(
        &world,
        LookupRequest {
            site: LookupSite {
                scope: ROOT,
                syntax: ROOT_SYNTAX_CONTEXT,
            },
            backticks: 0,
            symbol: SymId::intern("deinit"),
            kind: LookupKind::OverloadSet,
            type_query: false,
            span: TextRange::new(0, 0),
            consumer: FacetKey::Body(PROC, 0),
        },
        &mut bypasses,
    );
    assert!(matches!(answer, Ok(LookupAnswer::Overloads(hits)) if hits.len() == 2));
    assert_eq!(bypasses.len(), 1);
    assert_eq!(bypasses[0].scope, outer);
    assert_eq!(bypasses[0].observed, ObservedAnswer::NotFound);
}

#[test]
fn a_result_label_does_not_replace_the_input_binding() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        b"pick :: (n:s32) -> n:s32 { return n; }".as_slice().into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::intern("pick"), PROC);
    let mut diagnostics = DiagSink::default();
    let result = BodyKind::Procedure.check(
        &world,
        BodyInput {
            proc: PROC,
            revision: 0,
            fragment_id: FragmentId::ROOT,
            fragment: &fragment,
            scope: ROOT,
            results: &header.results,
            signature: header.signature,
            params: &header.params,
        },
        &mut BodyDraft::default(),
        &mut diagnostics,
    );
    let CheckOutcome::Ready(body) = result else {
        panic!("{result:?}: {:?}", diagnostics.as_slice());
    };
    let (_, Binding::Local(input)) = body.bindings[0] else {
        panic!("return should read a local");
    };
    assert_eq!(
        body.locals[input].parameter,
        Some(jai_check::FormalId::from_u32(0))
    );
    assert_ne!(body.named_results[0], Some(input));
}

#[test]
fn broadcast_call_preserves_one_call_and_distinct_destinations() {
    let mut world = World::default();
    let file = IrFile::parse(
        FILE,
        b"next :: () -> s32 { return 7; } main :: () { a,b := next(); a,b += next(); }"
            .as_slice()
            .into(),
    );
    let name = SymId::intern("next");
    let (header, _) = procedure_parts(&world, &file, name, ProcId::from_u32(1));
    world.scopes[0].declare(name, DEF).unwrap();
    world.header = Some(Header::Procedure(header));
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert_eq!(body.calls.len(), 2);
    let declaration = &body.multi_declarations[0].1;
    let assignment = &body.multi_assignments[0].1;
    for plan in [declaration, assignment] {
        let MultiSource::Broadcast(expr) = plan.source else {
            panic!("expected one scalar input")
        };
        assert!(body.call(expr).is_some());
        assert_eq!(plan.outputs.len(), 2);
    }
    assert!(
        declaration
            .outputs
            .iter()
            .all(|output| matches!(output, MultiOutput::Store { .. }))
    );
    assert!(
        assignment
            .outputs
            .iter()
            .all(|output| matches!(output, MultiOutput::Compound {
                op: jai_ir::Operator::Plus,
                ..
            }))
    );
}

#[test]
fn local_group_import_resolves_once_for_both_qualifiers() {
    let mut world = World::default();
    let exports = world.add_scope(Some(ROOT));
    world.scopes[exports.index()]
        .declare(SymId::intern("answer"), DEF)
        .unwrap();
    world.header = Some(Header::Constant {
        ty: TypeId::S64,
        interface: None,
        mask_bits: None,
    });
    world.values.insert(DEF, ConstId::ONE_I64);
    let file = IrFile::parse(
        FILE,
        br#"main :: () { A, B :: #import "Provider"; #assert A.answer == B.answer; }"#
            .as_slice()
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    checked_procedure(&world, &header, &fragment);
    assert_eq!(world.import_reads.load(Ordering::Relaxed), 1);
}

#[test]
fn local_group_distinct_types_belong_to_each_name() {
    let world = World::default();
    let source = b"main :: () {
        A, B :: #type,distinct s64;
        #assert A != B;
        #assert A != s64;
        #assert B != s64;
        C, n :: #type,distinct s64, 3;
        #assert C != s64;
        #assert n == 3;
    }";
    let file = IrFile::parse(FILE, source.as_slice().into());
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    checked_procedure(&world, &header, &fragment);
}

#[test]
fn local_group_rejects_invalid_imports_and_partial_initializer_lists() {
    let world = World::default();
    for (decl, message) in [
        (
            r#"M := #import "Provider";"#,
            "module alias requires an unannotated constant",
        ),
        (
            r#"M : int : #import "Provider";"#,
            "module alias requires an unannotated constant",
        ),
        ("a, b, c : int = 1, 2;", "one value per target"),
    ] {
        let source = format!("main :: () {{ {decl} }}");
        let file = IrFile::parse(FILE, source.as_bytes().into());
        let (_, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
        let (result, diagnostics) = authored_body(&world, &fragment, ProcSig::default());
        assert!(
            matches!(result, CheckOutcome::Failed(_)),
            "{source}: {result:?}"
        );
        assert!(
            diagnostics.as_slice()[0].message.contains(message),
            "{source}: {:?}",
            diagnostics.as_slice()
        );
    }
    assert_eq!(world.import_reads.load(Ordering::Relaxed), 0);
}

#[test]
fn uninitialized_declaration_group_has_no_scalar_to_broadcast() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        b"main :: () { low, high: s64 = ---; }".as_slice().into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    assert!(body.multi_declarations.is_empty());
    assert_eq!(body.locals.len(), 2);
    assert!(body.locals.iter().all(|l| {
        l.initializer
            .is_some_and(|id| matches!(fragment.expr(id), jai_ir::ExprView::Uninitialized))
    }));
}

#[test]
fn million_element_runtime_initializer_keeps_only_the_authored_position() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        (&b"probe :: (v:s32) -> s32 { a:[1048576]s32 = .{v}; return a[4]; }"[..]).into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::intern("probe"), PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let [(_, selected)] = body.initializers.as_slice() else {
        panic!("expected one array literal")
    };
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].0.as_slice(), &[0]);
}

#[test]
fn interleaved_target_annotations_check_each_initializer_against_its_own_type() {
    let world = World::default();
    let file = IrFile::parse(
        FILE,
        b"main :: () { first: u8, second: float = 11, 12; }"
            .as_slice()
            .into(),
    );
    let (header, fragment) = procedure_parts(&world, &file, SymId::MAIN, PROC);
    let body = checked_procedure(&world, &header, &fragment);
    let locals: Vec<_> = body
        .locals
        .iter()
        .map(|l| (l.name.as_str(), l.ty, l.initializer.is_some()))
        .collect();
    assert_eq!(locals, [
        ("first", TypeId::U8, true),
        ("second", TypeId::F32, true)
    ]);
}
