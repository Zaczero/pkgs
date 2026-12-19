//! Check one standalone corpus file without executing imports, directives or unrelated bodies.
//! Only answers issued by the checker enter the lowering fact table; a missing dependency
//! is a per-declaration exclusion, never a placeholder type, body or initializer.
use std::collections::HashMap;
use std::sync::Arc;

use jai_base::FileId;
use jai_check::*;
use jai_core::DiagSink;
use jai_intern::{ConstId, InternPool, NominalId, TargetLayoutSpec};
use jai_ir::{DeclKind, Fragment, FragmentId, IrFile, LocalDeclId};
use jai_lower_jir::{
    BodyOrder, Callable, Global, GlobalInitializer, LowerFacts, LowerInputs, NativePlan,
    ProcedureExport, ReadyBody,
};
use jai_semantic_model::{
    ExecutableProviderDeclaration, ExecutableSourceIdentity, MetadataOwnerId, TargetSpec,
};

const SCOPE: ScopeId = ScopeId::from_u32(0);
pub(super) struct Source {
    ir: IrFile,
    file: FileId,
    scope: Scope,
    name_starts: HashMap<(jai_base::TextRange, u32), u32>,
    pool: InternPool,
    headers: HashMap<u32, Header>,
    values: HashMap<u32, ConstId>,
    globals: HashMap<u32, Global>,
    bodies: HashMap<u32, (CheckedBody, Fragment)>,
}
impl Source {
    pub fn new(file: FileId, bytes: &[u8]) -> Self {
        let parsed = jai_parse::parse_outline_owned(file, Arc::from(bytes));
        // The reviewed identity starts at the binding name, not a decorating directive.
        let mut name_starts = HashMap::new();
        for (node, view) in parsed.tree.nodes() {
            if let jai_parse::NodeView::Declaration { declaration, .. } = view {
                for (ordinal, target) in parsed.tree.list(declaration.targets).enumerate() {
                    let place = match parsed.tree.node(target) {
                        jai_parse::NodeView::Target { place, .. } => place,
                        _ => target,
                    };
                    name_starts.insert(
                        (parsed.tree.span(node), ordinal as u32),
                        parsed.tree.span(place).start,
                    );
                }
            }
        }
        let ir = IrFile::from_parsed(parsed);
        let mut scope = Scope::new(SCOPE, None, ScopeKind::File);
        for (id, decl) in ir
            .outline()
            .declarations()
            .filter(|(_, decl)| decl.branch.is_none())
        {
            scope
                .declare(decl.name, DefId::from_u32(id.to_u32()))
                .unwrap();
        }
        Self {
            name_starts,
            ir,
            file,
            scope,
            pool: InternPool::new(TargetLayoutSpec::linux_x86_64()),
            headers: HashMap::new(),
            values: HashMap::new(),
            globals: HashMap::new(),
            bodies: HashMap::new(),
        }
    }
    pub fn declarations(&self) -> impl Iterator<Item = (u32, &jai_ir::DeclOutline)> {
        self.ir
            .outline()
            .declarations()
            .filter(|(_, d)| d.kind == DeclKind::Proc)
            .map(|(i, d)| (i.to_u32(), d))
    }
    pub(super) fn name_start(&self, decl: &jai_ir::DeclOutline) -> u32 {
        self.name_starts[&(decl.span, decl.target)]
    }
    fn decl(&self, i: u32) -> &jai_ir::DeclOutline {
        self.ir
            .outline()
            .declaration(LocalDeclId::from_u32(i))
            .unwrap()
    }
    fn order(&self, i: u32) -> BodyOrder {
        BodyOrder {
            file: self.file,
            start: self.decl(i).span.start,
            instance: 0,
        }
    }
    fn check(&mut self, facet: FacetKey, active: &mut Vec<FacetKey>) -> Result<(), String> {
        if active.contains(&facet) {
            return Err(format!("cyclic standalone demand: {facet:?}"));
        }
        active.push(facet);
        let mut diag = DiagSink::default();
        loop {
            let wait = match facet {
                FacetKey::Header(HeaderKey::Decl(def)) | FacetKey::Value(def) => {
                    let i = def.to_u32();
                    let is_header = matches!(facet, FacetKey::Header(_));
                    if (is_header && self.headers.contains_key(&i))
                        || (!is_header
                            && (self.values.contains_key(&i) || self.globals.contains_key(&i)))
                    {
                        break;
                    }
                    if !is_header {
                        self.check(FacetKey::Header(HeaderKey::Decl(def)), active)?;
                    }
                    let decl = self.decl(i);
                    let ir = self
                        .ir
                        .lower_declaration(LocalDeclId::from_u32(i))
                        .ok_or("declaration has no clean IR")?;
                    let input = DeclInput::binding(
                        def,
                        (decl.kind == DeclKind::Proc).then(|| ProcId::from_u32(i)),
                        SCOPE,
                        FragmentId::from_u32(2 * i),
                        &ir,
                        decl.target,
                    )
                    .ok_or("expected declaration binding")?;
                    if is_header {
                        match check_header(self, input, &mut diag, &mut Vec::new()) {
                            CheckOutcome::Ready(h) => {
                                self.headers.insert(i, h);
                                break;
                            },
                            CheckOutcome::Blocked { target, .. } => target,
                            CheckOutcome::Failed(_) => {
                                return Err(format!("header: {:?}", diag.as_slice()));
                            },
                        }
                    } else {
                        let target = match self.headers[&i] {
                            Header::Global { ty, .. } => ValueTarget::Global(ty),
                            Header::Constant { ty, .. } => ValueTarget::Constant(ty),
                            Header::Alias(jai_check::TypeAnnotation { ty, .. }) => {
                                self.values.insert(
                                    i,
                                    self.pool.intern_const(jai_intern::ConstView::Type(ty)),
                                );
                                break;
                            },
                            _ => return Err("no data value".into()),
                        };
                        match check_value(self, input, target, &mut diag, &mut Vec::new()) {
                            CheckOutcome::Ready(CheckedValue::Constant(value)) => {
                                self.values.insert(i, value.value);
                                break;
                            },
                            CheckOutcome::Ready(CheckedValue::Global {
                                ty,
                                alignment,
                                initializer,
                            }) => {
                                let (symbol, initializer) = match initializer {
                                    CheckedInitializer::Constant(value) => (
                                        decl.name.as_str().to_owned(),
                                        GlobalInitializer::Constant(value),
                                    ),
                                    CheckedInitializer::External(linkage) => {
                                        if linkage.library.is_some() {
                                            return Err(
                                                "standalone source cannot select a library".into(),
                                            );
                                        }
                                        (
                                            linkage.symbol.map_or_else(
                                                || decl.name.as_str().into(),
                                                String::from,
                                            ),
                                            GlobalInitializer::External { library: None },
                                        )
                                    },
                                };
                                self.globals.insert(i, Global {
                                    declaration: None,
                                    order: self.order(i),
                                    symbol,
                                    ty,
                                    alignment,
                                    initializer,
                                    no_reset: decl.no_reset,
                                });
                                break;
                            },
                            CheckOutcome::Blocked { target, .. } => target,
                            CheckOutcome::Failed(_) => {
                                return Err(format!("value: {:?}", diag.as_slice()));
                            },
                        }
                    }
                },
                FacetKey::Body(proc, 0) => {
                    let i = proc.to_u32();
                    if self.bodies.contains_key(&i) {
                        break;
                    }
                    self.check(
                        FacetKey::Header(HeaderKey::Decl(DefId::from_u32(i))),
                        active,
                    )?;
                    let Header::Procedure(h) = &self.headers[&i] else {
                        return Err("not a procedure".into());
                    };
                    if h.generic {
                        return Err("generic procedure requires specialization".into());
                    }
                    let ir = self
                        .ir
                        .lower_procedure_body(LocalDeclId::from_u32(i))
                        .ok_or("no authored procedure body")?;
                    let input = BodyInput {
                        proc,
                        revision: 0,
                        fragment_id: FragmentId::from_u32(2 * i + 1),
                        fragment: &ir,
                        scope: SCOPE,
                        signature: h.signature,
                        params: &h.params,
                        results: &h.results,
                    };
                    match BodyKind::Procedure.check(
                        self,
                        input,
                        &mut BodyDraft::default(),
                        &mut diag,
                    ) {
                        CheckOutcome::Ready(body) => {
                            self.bodies.insert(i, (body, ir));
                            break;
                        },
                        CheckOutcome::Blocked { target, .. } => target,
                        CheckOutcome::Failed(_) => {
                            return Err(format!("body: {:?}", diag.as_slice()));
                        },
                    }
                },
                _ => return Err(format!("standalone checking cannot provide {facet:?}")),
            };
            if let WaitTarget::Facet(dep) = wait {
                self.check(dep, active)?
            } else {
                return Err(format!("standalone checking requires {wait:?}"));
            }
        }
        active.pop();
        Ok(())
    }
    pub fn certify(&mut self, roots: &[u32]) -> Result<Arc<jai_jir::CertifiedJirProgram>, String> {
        let plan = NativePlan {
            exports: roots
                .iter()
                .map(|&i| ProcedureExport {
                    body: FacetKey::Body(ProcId::from_u32(i), 0),
                    symbol: format!("__corpus_entry_{i}"),
                })
                .collect(),
            ..Default::default()
        };
        let mut demanded = std::collections::HashSet::new();
        loop {
            match jai_lower_jir::prepare_native(&plan, &LowerInputs {
                pool: &self.pool,
                facts: self,
                target: TargetSpec::linux_x86_64(),
                execution_owner: MetadataOwnerId(u64::from(self.file.0) + 1),
            }) {
                Ok(program) => return Ok(Arc::new(program)),
                Err(jai_lower_jir::LowerError::MissingReadyFacet(key)) if demanded.insert(key) => {
                    self.check(key, &mut Vec::new())?
                },
                Err(e) => return Err(e.to_string()),
            }
        }
    }
}
impl CheckWorld for Source {
    fn pool(&self) -> &InternPool {
        &self.pool
    }
    fn target(&self) -> TargetLayoutSpec {
        self.pool.target()
    }
    fn scope(&self, id: ScopeId) -> &Scope {
        assert_eq!(id, SCOPE);
        &self.scope
    }
    fn using_edge(&self, _: UsingEdgeId) -> &UsingEdge {
        unreachable!("standalone scopes have no using edges")
    }
    fn is_procedure(&self, id: DefId) -> bool {
        self.decl(id.to_u32()).kind == DeclKind::Proc
    }
    fn header(&self, key: HeaderKey) -> Fact<&Header> {
        if let HeaderKey::Decl(d) = key
            && let Some(h) = self.headers.get(&d.to_u32())
        {
            Ok(h)
        } else {
            Err(FacetKey::Header(key).into())
        }
    }
    fn value(&self, d: DefId) -> Fact<ConstId> {
        self.values
            .get(&d.to_u32())
            .copied()
            .or_else(|| match self.globals.get(&d.to_u32())?.initializer {
                GlobalInitializer::Constant(value) => Some(value),
                _ => None,
            })
            .ok_or_else(|| FacetKey::Value(d).into())
    }
    fn procedure_declaration(&self, p: ProcId) -> Option<DefId> {
        Some(DefId::from_u32(p.to_u32()))
    }
}
impl LowerFacts for Source {
    fn body(&self, key: FacetKey) -> Option<ReadyBody<'_>> {
        let FacetKey::Body(p, 0) = key else {
            return None;
        };
        let i = p.to_u32();
        let (body, fragment) = self.bodies.get(&i)?;
        let Header::Procedure(h) = self.headers.get(&i)? else {
            return None;
        };
        let owner = super::test_owner(self.file);
        let source = ExecutableSourceIdentity {
            owner: jai_base::InstanceSourceOwner {
                unit: owner.unit,
                instance: owner.instance_fingerprint,
            }
            .into(),
            revision: jai_base::SourceRevision(1),
        };
        Some(ReadyBody {
            policy: h.policy,
            body,
            fragment,
            signature: h.signature,
            order: self.order(i),
            provider: ExecutableProviderDeclaration {
                source,
                declaration_slot: i,
                declaration_fingerprint: jai_base::UnitFingerprint::physical(
                    &format!("{}/{}", self.file.0, i),
                    "corpus",
                    "test",
                    "user",
                )
                .as_bytes(),
            },
        })
    }
    fn callable(&self, d: DefId) -> Option<Callable> {
        self.is_procedure(d)
            .then(|| Callable::Body(FacetKey::Body(ProcId::from_u32(d.to_u32()), 0)))
    }
    fn global(&self, d: DefId) -> Option<&Global> {
        self.globals.get(&d.to_u32())
    }
    fn aggregate(&self, _: NominalId) -> Option<&AggregateShape> {
        None
    }
}
