//! Capture and insertion identities are owned by the coordinator. Individual
//! insertions re-root the same immutable arena and own their lookup context.

mod signatures;

use std::sync::Arc;

use jai_check::body::CodeArgumentFact;
use jai_check::{
    CodeId, CodeSite, InsertDestination, InsertOperand, InsertRequest, InsertionSource, LookupSite,
};
use jai_codetree::{CodeDescriptorCapture, CodeNodeId};
use jai_intern::ConstView;
use jai_ir::{
    DirectiveInsertOptionKind, DirectivePayload, DirectivePosition, ExprView, FragmentOrigin,
    FragmentRoot, InsertHook, InsertHooks, InsertScope, LocalNode, StmtView, SyntaxContextKind,
};
use jai_lower_jir::LowerError;

use super::*;

pub(super) enum InsertFailure {
    Admission(String),
    Syntax(Diag),
}

impl From<String> for InsertFailure {
    fn from(message: String) -> Self {
        Self::Admission(message)
    }
}

impl From<&str> for InsertFailure {
    fn from(message: &str) -> Self {
        Self::Admission(message.into())
    }
}

#[derive(Default)]
pub(super) struct Insertions {
    pub sites: Map<jai_check::CodeCapture, CodeId>,
    files: Map<FragmentId, ScopeFileId>,
    // Only rendered Code can mix lexical file bases in a single buffer.
    source_bases: Map<(FileId, SourceSite), FileId>,
    codes: IndexVec<CodeId, WorkspaceCode>,
    type_sources: Map<CodeId, FragmentId>,
    returned: Map<jai_codetree::CodeRevisionIdentity, CodeId>,
    pub requests: Map<InsertRequest, FragmentId>,
    contexts: Map<FragmentId, InsertionContext>,
    grafts: Map<jai_intern::SyntaxContextId, CodeAnchor>,
}

/// A statement's Code presentation can include trivia and a terminator
/// outside its IR span. Its directive keyword identifies the occurrence.
/// Nested calls, on the other hand, can begin at the same byte.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum SourceSite {
    Directive(u32),
    Call(TextRange),
}

impl SourceSite {
    fn rendered(
        kind: &jai_codetree::CodeNodeKind,
        fragment: &Fragment,
        span: TextRange,
    ) -> Option<Self> {
        if matches!(kind, jai_codetree::CodeNodeKind::ProcedureCall) {
            return Some(Self::Call(span));
        }
        // Grouping belongs to the Code slot, not to the directive. Use
        // significant tokens so even a comment containing '#' is harmless.
        let token = fragment
            .token_spans(span)
            .find(|&t| fragment.text(t) != b"(")?;
        fragment
            .text(token)
            .starts_with(b"#")
            .then_some(Self::Directive(token.start))
    }
}

#[derive(Clone, Copy)]
struct InsertionSite {
    node: NodeRef,
    file: ScopeFileId,
    span: TextRange,
    position: Option<DirectivePosition>,
    lookup: LookupSite,
    hooks: InsertHooks,
    redirect: InsertScope<CodeAnchor>,
    text_splice: bool,
}

/// Equal lookup scopes need not have equal local bindings.
#[derive(Clone, Copy, PartialEq, Eq)]
struct CodeAnchor {
    code: CodeId,
    lookup: LookupSite,
}

#[derive(Clone, Copy)]
struct InsertionContext {
    scope: ScopeId,
    destination: InsertDestination,
    locals: Option<CodeId>,
    for_owner: Option<FragmentId>,
    hooks: InsertHooks,
}

enum WorkspaceCode {
    Authored(Capture),
    Returned(jai_vm::PinnedCodeValue),
}

type CapturePublication =
    Result<Option<Arc<jai_codetree::CodeGraphImage>>, Arc<jai_codetree::CaptureError>>;

struct Capture {
    occurrence: CodeSite,
    locals: jai_check::body::CodeLocals,
    published: std::sync::OnceLock<CapturePublication>,
    file: ScopeFileId,
    fragment: Fragment,
    site: NodeRef,
    scope: LookupSite,
}

impl Workspace {
    /// Check the operand in its lexical file, then index the emitted source before
    /// releasing this mutator's name barrier. Retrying indexing never replays CTFE.
    pub(super) fn file_insert(&mut self, task: Task, mutation: Mutation) -> Report {
        use jai_check::{ConstExpressionInput, ExpectedType, check_file_insert};
        use jai_ir::ScopeVisibility;
        if let Some(&unit) = self.insertions.files.get(&mutation.fragment) {
            let key = FacetKey::FileIndex(unit);
            return match self.facets.get(key) {
                Some(FacetSlot::Ready(_)) => Outcome::Ready(Value::Unit).into(),
                _ => self.wait(key.into(), task.span),
            };
        }
        // Count only new admissions, not retries. Follow the same immutable
        // parents as the diagnostic renderer and report runaway nesting at
        // the original directive, not hundreds of generated call sites.
        const MAX_DEPTH: usize = 256;
        const MAX_FILES: usize = 65_536;
        let mut origin = self.source(mutation.file).origin.as_deref();
        for depth in 1..=MAX_DEPTH {
            // A build string's parent can belong to another workspace.
            let Some(parent) = origin.filter(|o| o.label == "#insert") else {
                break;
            };
            let jai_base::SourceOriginParent::External(snapshot) = &parent.parent else {
                break;
            };
            if depth == MAX_DEPTH {
                return Outcome::error(diagnostic(
                    snapshot.source.id,
                    parent.call_site,
                    "DEPTH",
                    format!("file #insert nesting exceeds {MAX_DEPTH} levels"),
                ))
                .into();
            }
            origin = snapshot.source.origin.as_ref();
        }
        if self.insertions.files.len() >= MAX_FILES {
            return Outcome::error(diagnostic(
                task.file,
                task.span,
                "DEPTH",
                format!("workspace exceeds the limit of {MAX_FILES} file #insert directives"),
            ))
            .into();
        }
        let Some(fragment) = self.fragment(mutation.fragment, || {
            self.source(mutation.file)
                .outline_ir()
                .lower_mandatory(mutation.root)
        }) else {
            return self.unsupported(task, "missing file insertion source");
        };
        let FragmentRoot::Statement(stmt) = fragment.root() else {
            return self.unsupported(task, "invalid file insertion");
        };
        let StmtView::Directive { directive } = fragment.stmt(stmt) else {
            return self.unsupported(task, "expected file insertion directive");
        };
        let DirectivePayload::Insert { scope, options, .. } =
            &fragment.directive(directive).payload
        else {
            return self.unsupported(task, "file insertion requires a source string expression");
        };
        if !matches!(scope, Ok(InsertScope::Operand)) {
            return self.unsupported(task, "file insertion cannot redirect scope");
        }
        if !options.is_empty() {
            return self.unsupported(
                task,
                "file insertion does not accept statement replacement hooks",
            );
        }
        let mut diagnostics = jai_core::DiagSink::default();
        let mut bypasses = Vec::new();
        let constant = check_file_insert(
            self,
            ConstExpressionInput {
                consumer: task.key,
                scope: self.files[mutation.file].scope,
                fragment_id: mutation.fragment,
                fragment,
                expected: ExpectedType::Concrete(TypeId::STRING),
            },
            directive,
            &mut diagnostics,
            &mut bypasses,
        );
        let mut result = super::tasks::report(constant, &diagnostics, bypasses, |c| {
            Value::Const(c.value, c.ty)
        });
        let id = match result.outcome {
            Outcome::Ready(Value::Const(id, TypeId::STRING)) => id,
            Outcome::Ready(_) => {
                return self.unsupported(task, "file insertion requires a source string");
            },
            _ => return result,
        };
        let prefix: &[u8] = match mutation.root.visibility {
            ScopeVisibility::Export => b"",
            ScopeVisibility::File => b"#scope_file\n",
            ScopeVisibility::Module => b"#scope_module\n",
        };
        let bytes = match self.pool.const_view(id) {
            ConstView::Bytes(bytes) => bytes,
            ConstView::String(sym) => sym.as_str().as_bytes(),
            _ => return self.unsupported(task, "file insertion requires a source string"),
        };
        if prefix
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| u32::try_from(n).is_err())
        {
            return self.unsupported(task, "inserted file exceeds source coordinate limit");
        }
        let bytes = [prefix, bytes].concat();
        let path = self
            .source(mutation.file)
            .path
            .with_file_name(format!("<insert-{}>.jai", self.sources.len()));
        let origin = jai_base::SourceOrigin {
            parent: jai_base::SourceOriginParent::External(Arc::clone(
                self.source_capture(mutation.file),
            )),
            call_site: task.span,
            definition_site: None,
            label: "#insert".into(),
        };
        let directory = self.source(mutation.file).directory().map(Path::to_owned);
        let basis = SourceBasis::Insertion {
            directory,
            issuer: self.load_issuer(mutation.file),
        };
        let file = self.admit_source_with_origin(&path, bytes.into(), Some(origin), basis);
        let parent = self.files[mutation.file];
        let unit = self.admit_file(file, parent.module);
        self.files[unit].scope = parent.scope;
        self.insertions.files.insert(mutation.fragment, unit);
        result.outcome = Outcome::Blocked(FacetKey::FileIndex(unit).into(), task.span);
        result
    }

    pub(super) fn fragment_scope(&self, task: Task, fragment: FragmentId) -> ScopeId {
        let owner = self.owner(fragment);
        self.expansion_scopes
            .get(&fragment)
            .copied()
            .unwrap_or_else(|| match task.key {
                FacetKey::Body(proc, _) | FacetKey::BodyCheck(proc, _) => {
                    self.procedure_scope(self.procs[proc].origin, owner)
                },
                FacetKey::Header(HeaderKey::Decl(def)) | FacetKey::Value(def) => {
                    self.defs[def].scope
                },
                FacetKey::AggregateShape(nominal) => self
                    .ready_aggregate_scope(nominal)
                    .unwrap_or(self.files[owner].scope),
                FacetKey::MemberSelection(site) => self.selector_scope(site),
                FacetKey::FieldType(owner, name) => self.field_input(owner, name).scope,
                FacetKey::AggregateAssert(assertion) => assertion.scope,
                _ => self.files[owner].scope,
            })
    }

    pub(super) fn retained_code_location(
        &self,
        code: CodeId,
    ) -> Option<(&[u8], jai_base::LinePosition)> {
        match self.insertions.codes.get(code)? {
            WorkspaceCode::Authored(capture) => {
                // A quote points at its directive. Implicit captures point at the
                // argument/loop body, not the macro or loop that consumes them.
                let (file, offset) = match capture.occurrence {
                    CodeSite::Quoted(site) => {
                        let parent = self.fragments.get(site.fragment.to_u32())?;
                        (parent.file(), parent.expr_span(site.id).start)
                    },
                    CodeSite::Definition(_) | CodeSite::Argument(_) | CodeSite::ForBody(_) => {
                        (capture.fragment.file(), capture.fragment.span().start)
                    },
                };
                let (path, position) = self.source_location(file, offset)?;
                Some((path.as_os_str().as_encoded_bytes(), position))
            },
            WorkspaceCode::Returned(pin) => {
                let tree = pin.graph().primary().tree();
                let filename = tree.presentation_name(tree.root)?.0?;
                let position = tree.source_coordinates(tree.root).ok()??.start;
                Some((filename, position))
            },
        }
    }

    /// Implicit quotation stores a Code value for lowering. Only the exact
    /// captured argument can testify to the original identifier's type.
    pub(super) fn code_expression_type(
        &self,
        site: jai_ir::ExprRef,
        value: ConstId,
    ) -> Option<TypeId> {
        if let ConstView::Code(id) = self.pool.const_view(value)
            && let Some(WorkspaceCode::Authored(capture)) = self.insertions.codes.get(id)
            && capture.occurrence == CodeSite::Argument(site)
        {
            return match capture.locals.argument {
                Some(CodeArgumentFact::Identifier(ty)) => Some(ty),
                // No lexical value type was established by quotation.
                _ => None,
            };
        }
        // Forwarded Code, explicit quotation, or a definition expression.
        Some(TypeId::CODE)
    }

    fn checked_code_header(&self, def: DefId) -> Result<FacetKey, LowerError> {
        let key = FacetKey::Header(HeaderKey::Decl(def));
        if !matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
            return Err(LowerError::MissingReadyFacet(key));
        }
        Ok(key)
    }

    /// Only an unmodified pin issued by this workspace can request a descriptor.
    /// Do not trust a capture index alone or rerun lookup in the reader's scope.
    pub(crate) fn checked_code_types(
        &mut self,
        pin: &jai_codetree::PublishedCodeTree,
    ) -> Result<Vec<(CodeNodeId, TypeId)>, LowerError> {
        let (id, capture) = self.authored_capture(pin).ok_or(LowerError::InvalidInput(
            "Code root is not a capture of this workspace",
        ))?;
        let mut nodes = Vec::new();
        let ty = match (capture.occurrence, capture.locals.argument) {
            (CodeSite::Definition(def), _) if self.is_procedure(def) => {
                let header = self.checked_code_header(def)?;
                // A template has no checked signature or body to publish.
                let Some(signature) = self.event_signature(header) else {
                    return Ok(nodes);
                };
                // The pin denotes the authored syntax, never a later body edit.
                // Demand it on inspection only. Ordinary checking owns any
                // nested #run, expansion and cycle diagnostics.
                if let Some(proc) = self.defs[def].proc {
                    let key = FacetKey::Body(proc, 0);
                    if !matches!(self.facets.get(key), Some(FacetSlot::Ready(_))) {
                        return Err(LowerError::MissingReadyFacet(key));
                    }
                    self.body_node_types(key, pin, pin.nodes.iter().map(|n| n.id), |node, ty| {
                        nodes.push((node, ty))
                    });
                }
                let baked = self.baked_parameter_types(def, signature)?;
                self.signature_node_types(pin, signature, baked.as_deref(), |node, ty| {
                    nodes.push((node, ty))
                });
                None
            },
            (_, Some(CodeArgumentFact::Declaration(def))) => {
                self.checked_event_type(self.checked_code_header(def)?)
            },
            (_, Some(CodeArgumentFact::Call { .. })) => {
                let key = FacetKey::QuotedCall(id);
                if let Some(FacetSlot::Ready(Value::QuotedCall(ty))) = self.facets.get(key) {
                    *ty
                } else {
                    if !self.facets.is_registered(key) {
                        self.register(
                            capture.file,
                            capture.fragment.span(),
                            key,
                            Lane::Pure,
                            3,
                            id.to_u32(),
                        );
                    }
                    return Err(LowerError::MissingReadyFacet(key));
                }
            },
            (CodeSite::Definition(def), None) => {
                let (nominal, _) = self.defs[def].nominal.ok_or(LowerError::InvalidInput(
                    "Code definition does not denote a nominal type",
                ))?;
                let shape = self.aggregate_shape(nominal).map_err(|_| {
                    LowerError::MissingReadyFacet(FacetKey::AggregateShape(nominal))
                })?;
                Some(shape.ty)
            },
            _ => None,
        };
        if let Some(ty) = ty {
            nodes.push((pin.root, ty));
        }
        if nodes.is_empty() {
            return Ok(nodes);
        }
        if self.checked_type_info_abi().is_none() {
            let nominal = self
                .abi_nominal(AbiType::TypeInfo)
                .ok_or(LowerError::MissingAbiType(AbiType::TypeInfo))?;
            return Err(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                nominal,
            )));
        }
        Ok(nodes)
    }

    pub(super) fn published_code(
        &self,
        id: CodeId,
    ) -> Result<Option<&jai_codetree::CodeGraphImage>, LowerError> {
        let Some(entry) = self.insertions.codes.get(id) else {
            return Ok(None);
        };
        let capture = match entry {
            WorkspaceCode::Authored(capture) => capture,
            WorkspaceCode::Returned(pin) => return Ok(Some(pin.graph())),
        };
        capture
            .published
            .get_or_init(|| {
                let scope = jai_codetree::ScopeRef {
                    source: jai_base::UnitId(capture.file.to_u32()).into(),
                    file: self.files[capture.file].file,
                    scope: capture.scope.scope.to_u32(),
                };
                let context = jai_codetree::CodeSyntaxContextId(capture.scope.syntax.to_u32());
                let tree = match capture.occurrence {
                    CodeSite::Definition(def) if self.defs[def].kind == DeclKind::Struct => {
                        jai_codetree::struct_definition_tree(scope, &capture.fragment, context)
                            .map_err(Arc::new)?
                    },
                    CodeSite::Definition(_) | CodeSite::Quoted(_) | CodeSite::Argument(_) => {
                        jai_codetree::fragment_tree(scope, &capture.fragment, context)
                            .map_err(Arc::new)?
                    },
                    CodeSite::ForBody(_) => return Ok(None),
                };
                let Some(mut tree) = tree else {
                    return Ok(None);
                };
                tree.source_name = Some(
                    self.source(capture.file)
                        .path
                        .as_os_str()
                        .as_encoded_bytes()
                        .to_vec(),
                );
                if let CodeSite::Definition(def) = capture.occurrence
                    && self.is_procedure(def)
                {
                    tree.descriptor_capture = Some(CodeDescriptorCapture::DefinitionProcedure);
                } else if matches!(
                    capture.locals.argument,
                    Some(CodeArgumentFact::Declaration(_) | CodeArgumentFact::Call { .. })
                ) {
                    tree.descriptor_capture = Some(CodeDescriptorCapture::Procedure);
                }
                tree.capture_origin = Some(jai_codetree::CodeCaptureOrigin {
                    owner: jai_codetree::CodeSemanticOwner {
                        source: InstanceSourceOwner {
                            unit: UnitId(capture.file.to_u32()),
                            instance: self.files[capture.file].instance,
                        }
                        .into(),
                        file: scope.file,
                        revision: SourceRevision(0),
                    },
                    capture: jai_codetree::CodeCaptureId(id.to_u32()),
                });
                let scope_range = capture.fragment.span();
                let pin = jai_codetree::CodeTreeStore::new()
                    .publish(tree)
                    .map_err(|error| {
                        Arc::new(
                            jai_codetree::CodeProjectionError::InvalidTree {
                                error: Box::new(error),
                                range: scope_range,
                            }
                            .into(),
                        )
                    })?;
                let graph =
                    jai_codetree::CodeGraphImage::close(pin, |_, _| None).map_err(|error| {
                        Arc::new(jai_codetree::CaptureError::GraphClosure {
                            error: Box::new(error),
                            range: scope_range,
                        })
                    })?;
                Ok(Some(Arc::new(graph)))
            })
            .as_ref()
            .map(Option::as_deref)
            .map_err(|error| LowerError::CodeCapture(Arc::clone(error)))
    }

    /// Match only an exact publication by this workspace. Coincidentally equal
    /// file, scope or capture ordinals from another workspace grant no lookup.
    fn authored_capture(
        &self,
        pin: &jai_codetree::PublishedCodeTree,
    ) -> Option<(CodeId, &Capture)> {
        let id = CodeId::from_u32(pin.capture_origin?.capture.0);
        let WorkspaceCode::Authored(capture) = self.insertions.codes.get(id)? else {
            return None;
        };
        capture
            .published
            .get()?
            .as_ref()
            .ok()?
            .as_ref()?
            .primary()
            .same_revision(pin)
            .then_some((id, capture))
    }

    pub(crate) fn retain_returned_code(&mut self, value: jai_vm::PinnedCodeValue) -> ConstId {
        let pin = value.graph().primary();
        let id = if let Some((id, _)) = self.authored_capture(pin) {
            id
        } else {
            *self
                .insertions
                .returned
                .entry(pin.revision_identity())
                .or_insert_with(|| self.insertions.codes.push(WorkspaceCode::Returned(value)))
        };
        self.pool.intern_const(ConstView::Code(id))
    }

    pub(super) fn admit_code(
        &mut self,
        task: Task,
        key: jai_check::CodeCapture,
        local: jai_check::LocalAdmission,
    ) -> Result<(), String> {
        if self.insertions.sites.contains_key(&key) {
            return Ok(());
        }
        let site = key.site;
        let (source, node) = match site {
            CodeSite::Quoted(site) | CodeSite::Argument(site) => {
                (site.fragment, LocalNode::Expression(site.id))
            },
            CodeSite::ForBody(site) => (site.fragment, LocalNode::Statement(site.id)),
            CodeSite::Definition(def) => {
                let Some(FragmentRoot::Declaration(id)) =
                    self.declaration_fragment(def).map(Fragment::root)
                else {
                    return Err("code_of requires an authored definition".into());
                };
                (self.defs[def].header, LocalNode::Declaration(id))
            },
        };
        let file = self.owner(source);
        let parent = self
            .fragments
            .get(source.to_u32())
            .ok_or("capture source is not published")?;
        // The definition owns forward declarations. The quote, including
        // any returned or grafted occurrences, sees the imports at this site.
        let owner_scope = match site {
            CodeSite::Definition(def) => self.defs[def].scope,
            _ => key
                .default_activation
                .unwrap_or_else(|| self.fragment_scope(task, source)),
        };
        let scope = LookupSite {
            scope: owner_scope,
            syntax: parent.node_context(node),
        };
        let capture = match node {
            LocalNode::Expression(id) if matches!(site, CodeSite::Argument(_)) => {
                let root = match parent.expr(id) {
                    ExprView::BareBrace { body, .. } => FragmentRoot::Statement(body),
                    _ => FragmentRoot::Expression(id),
                };
                parent.subfragment(root)
            },
            LocalNode::Expression(id) => {
                let ExprView::Quoted { syntax } = parent.expr(id) else {
                    return Err("capture site is not quoted code".into());
                };
                parent.lower_quote(syntax)
            },
            LocalNode::Statement(id) => {
                let StmtView::For(row) = parent.stmt(id) else {
                    return Err("capture site is not a for loop".into());
                };
                row.body
                    .and_then(|body| parent.subfragment(FragmentRoot::Statement(body)))
            },
            LocalNode::Declaration(id) => {
                let origin = parent.origin();
                let body = parent
                    .lower_definition(id)
                    .ok_or("capture has no code body")?;
                Some(body.instantiated(origin, scope.syntax))
            },
            LocalNode::Type(_) => unreachable!("Code sites do not capture type nodes"),
        }
        .ok_or("capture has no code body")?;
        for (name, pending) in local.constants {
            let jai_check::body::LocalCapture::Pending { site, owner } = pending else {
                unreachable!("Code retains ready bindings directly")
            };
            self.retain_forward(owner_scope, name, site, owner);
        }
        let id = self.insertions.codes.push(WorkspaceCode::Authored(Capture {
            occurrence: site,
            locals: local.code,
            published: Default::default(),
            file,
            fragment: capture,
            site: NodeRef {
                fragment: source,
                index: match node {
                    LocalNode::Expression(id) => id.to_u32(),
                    LocalNode::Declaration(id) => id.to_u32(),
                    LocalNode::Statement(id) => id.to_u32(),
                    LocalNode::Type(_) => unreachable!(),
                },
            },
            scope,
        }));
        self.insertions.sites.insert(key, id);
        Ok(())
    }

    /// Give a demanded root its own fragment identity. Nested quotation,
    /// expansion and directives must refer to this arena, not the consumer's.
    pub(super) fn admit_code_type(&mut self, code: CodeId) -> Result<(), String> {
        if self.insertions.type_sources.contains_key(&code) {
            return Ok(());
        }
        let Some(WorkspaceCode::Authored(capture)) = self.insertions.codes.get(code) else {
            return Err("`.type` requires Code with a retained lexical expression".into());
        };
        let source = capture
            .fragment
            .subfragment(capture.fragment.root())
            .expect("captured root");
        let file = capture.file;
        let scope = capture.scope.scope;
        let span = source.span();
        let fragment = self.reserve_fragment(file);
        assert!(
            self.fragments
                .insert(fragment.to_u32(), Box::new(source))
                .is_ok()
        );
        self.expansion_scopes.insert(fragment, scope);
        self.insertions.type_sources.insert(code, fragment);
        self.register(
            file,
            span,
            FacetKey::CodeType(code),
            Lane::Pure,
            3,
            code.to_u32(),
        );
        Ok(())
    }

    pub(super) fn check_quoted_call(&self, code: CodeId) -> Report {
        let WorkspaceCode::Authored(capture) = &self.insertions.codes[code] else {
            unreachable!("only authenticated authored captures request call metadata")
        };
        let mut bypasses = Vec::new();
        let result = signatures::inspect(self, code, capture, &mut bypasses);
        let mut report: Report = match result {
            Ok(ty) => Outcome::Ready(Value::QuotedCall(ty)).into(),
            Err(target) => self.wait(target, capture.fragment.span()),
        };
        report.bypasses = bypasses;
        report
    }

    pub(super) fn check_code_type(&self, code: CodeId) -> Report {
        let WorkspaceCode::Authored(capture) = &self.insertions.codes[code] else {
            unreachable!("only authored captures admit type queries")
        };
        let mut diagnostics = jai_core::DiagSink::default();
        let mut draft = jai_check::BodyDraft::default();
        let outcome = jai_check::body::check_code_type(
            self,
            code,
            &capture.fragment,
            self.insertions.type_sources[&code],
            capture.scope.scope,
            &capture.locals,
            &mut draft,
            &mut diagnostics,
        );
        let mut result = super::tasks::report(
            outcome,
            &diagnostics,
            draft.take_bypasses(),
            Value::CodeType,
        );
        if matches!(result.outcome, Outcome::Blocked(_, _)) || draft.has_captured_constants() {
            result.draft = Some(Box::new(draft));
        }
        result
    }

    pub(super) fn admit_insert(&mut self, request: InsertRequest) -> Result<(), InsertFailure> {
        if self.insertions.requests.contains_key(&request) {
            return Ok(());
        }
        let file = self.owner(request.site.fragment);
        let source = self
            .fragments
            .get(request.site.fragment.to_u32())
            .ok_or("insertion source is not published")?;
        let insertion = LookupSite {
            scope: request.insertion_scope,
            syntax: source.context(),
        };
        let directive = source.directive(request.site.id);
        let DirectivePayload::Insert { options, .. } = &directive.payload else {
            return Err("expected an insertion directive".into());
        };
        let redirect = match request.scope {
            InsertScope::Operand => InsertScope::Operand,
            InsertScope::Insertion => InsertScope::Insertion,
            InsertScope::Target(code) => InsertScope::Target(self.target_anchor(code)?),
        };
        let mut hooks = InsertHooks::default();
        for &(kind, _) in options.iter() {
            let body = source
                .insert_hook_body(request.site.id, kind)
                .ok_or("insertion replacement has no statement root")?;
            let hook = InsertHook {
                body: NodeRef {
                    fragment: request.site.fragment,
                    index: body.to_u32(),
                },
                scope: insertion.scope,
                context: source.node_context(LocalNode::Statement(body)),
            };
            let field = match kind {
                DirectiveInsertOptionKind::BreakReplacement => &mut hooks.on_break,
                DirectiveInsertOptionKind::ContinueReplacement => &mut hooks.on_continue,
                DirectiveInsertOptionKind::RemoveReplacement => &mut hooks.on_remove,
            };
            if field.replace(hook).is_some() {
                return Err("duplicate #insert replacement hook".into());
            }
        }
        let site = InsertionSite {
            node: NodeRef {
                fragment: request.site.fragment,
                index: request.site.id.to_u32(),
            },
            file,
            span: directive.span,
            position: directive.position,
            lookup: insertion,
            text_splice: matches!(request.operand, InsertOperand::Text(_)),
            redirect,
            hooks,
        };
        let fragment = match request.operand {
            InsertOperand::Code(code) => {
                match self
                    .insertions
                    .codes
                    .get(code)
                    .ok_or("unknown code capture")?
                {
                    WorkspaceCode::Authored(capture) => {
                        let root = capture
                            .fragment
                            .subfragment(capture.fragment.root())
                            .ok_or("capture root is unavailable")?;
                        let file = capture.file;
                        let scope = Some(CodeAnchor {
                            code,
                            lookup: capture.scope,
                        });
                        let origin = FragmentOrigin::InsertCode {
                            site: site.node,
                            capture: capture.site,
                        };
                        self.publish_insertion(site, root, file, scope, origin, &[])
                    },
                    WorkspaceCode::Returned(pin) => {
                        let pin = pin.graph().primary().clone();
                        self.insert_returned_code(site, &pin)?
                    },
                }
            },
            InsertOperand::Text(constant) => {
                let bytes: Arc<[u8]> = match self.pool.const_view(constant) {
                    ConstView::Bytes(bytes) => Arc::from(bytes),
                    ConstView::String(symbol) => Arc::from(symbol.as_str().as_bytes()),
                    _ => return Err("#insert text constant is not a string".into()),
                };
                self.publish_text(site, bytes)?
            },
        };
        self.retry_insertion(request, fragment);
        self.resume_inline(site.node, fragment, jai_check::body::InlineSource::Insert);
        self.insertions.requests.insert(request, fragment);
        Ok(())
    }

    fn target_anchor(&self, code: CodeId) -> Result<CodeAnchor, String> {
        let anchor = match self.insertions.codes.get(code) {
            Some(WorkspaceCode::Authored(capture)) => CodeAnchor {
                code,
                lookup: capture.scope,
            },
            Some(WorkspaceCode::Returned(pin)) => {
                let root = pin.graph().primary();
                self.lexical_code_site(root, root.root)?
                    .ok_or("#insert scope target has no retained lexical origin")?
            },
            None => return Err("unknown #insert scope target".into()),
        };
        Ok(anchor)
    }

    fn insertion_context(
        &mut self,
        site: InsertionSite,
        fragment_scope: ScopeId,
        destination: InsertDestination,
    ) -> jai_intern::SyntaxContextId {
        self.syntax.append(SyntaxContextKind::Insert {
            insertion_ctx: site.lookup.syntax,
            insertion_scope: site.lookup.scope,
            fragment_local_scope: fragment_scope,
            text_splice: site.text_splice,
            destination,
            hooks: Some(site.hooks),
        })
    }

    fn publish_insertion(
        &mut self,
        site: InsertionSite,
        mut root: Fragment,
        capture_file: ScopeFileId,
        capture: Option<CodeAnchor>,
        origin: FragmentOrigin,
        named: &[(TextRange, Option<CodeAnchor>)],
    ) -> FragmentId {
        let scope = self.new_scope(None, ScopeKind::Block);
        // The operand still owns source locations and syntax; only lookup is
        // redirected. Never use an equal file scope as proof of equal locals.
        let (destination, locals) = match (site.redirect, capture) {
            (InsertScope::Target(target), _) => {
                (InsertDestination::Target(target.lookup), Some(target.code))
            },
            (InsertScope::Operand, Some(anchor)) => {
                // A definition already owns a detached declaration scope. Its
                // header is not a live author frame or a source of local slots.
                let locals =
                    (!matches!(self.donor(anchor.code).occurrence, CodeSite::Definition(_)))
                        .then_some(anchor.code);
                (InsertDestination::Anchored(anchor.lookup), locals)
            },
            _ => (InsertDestination::Insertion, None),
        };
        let context = self.insertion_context(site, scope, destination);
        if !named.is_empty() {
            let mut contexts = Map::default();
            let overrides = named
                .iter()
                .map(|&(range, anchor)| {
                    let key = anchor.map(|a| (a.code, a.lookup.scope, a.lookup.syntax));
                    let syntax = *contexts.entry(key).or_insert_with(|| {
                        let destination = anchor.map_or(InsertDestination::Insertion, |a| {
                            InsertDestination::Anchored(a.lookup)
                        });
                        let syntax = self.insertion_context(site, scope, destination);
                        if let Some(anchor) = anchor {
                            self.insertions.grafts.insert(syntax, anchor);
                        }
                        syntax
                    });
                    (range, syntax)
                })
                .collect();
            root = root.with_identifier_contexts(Arc::new(overrides));
        }
        let fragment = self.reserve_fragment(capture_file);
        assert!(
            self.fragments
                .insert(
                    fragment.to_u32(),
                    Box::new(root.instantiated(origin, context))
                )
                .is_ok()
        );
        self.expansion_scopes.insert(fragment, scope);
        let for_owner = capture.and_then(|anchor| self.donor(anchor.code).locals.for_owner);
        self.insertions.contexts.insert(fragment, InsertionContext {
            scope,
            destination,
            locals,
            for_owner,
            hooks: site.hooks,
        });
        fragment
    }

    fn lexical_code_site(
        &self,
        pin: &jai_codetree::PublishedCodeTree,
        node: jai_codetree::CodeNodeId,
    ) -> Result<Option<CodeAnchor>, String> {
        let Some((source, original)) = pin.lookup_pin(node).map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        let Some((id, capture)) = self.authored_capture(&source) else {
            return Ok(None);
        };
        let syntax = source
            .node(original)
            .map_err(|e| e.to_string())?
            .source
            .syntax_context()
            .map_or(capture.scope.syntax, |ctx| {
                jai_intern::SyntaxContextId::from_u32(ctx.0)
            });
        // A definition can re-publish an earlier graft. Preserve its local
        // donor separately from the namespace path through this capture.
        let code = self.insertions.grafts.get(&syntax).map_or(id, |a| a.code);
        Ok(Some(CodeAnchor {
            code,
            lookup: LookupSite {
                syntax,
                ..capture.scope
            },
        }))
    }

    fn lexical_file(&self, file: FileId, site: SourceSite) -> FileId {
        self.insertions
            .source_bases
            .get(&(file, site))
            .copied()
            .unwrap_or(file)
    }

    pub(super) fn source_directory(&self, file: FileId, site: SourceSite) -> Option<&Path> {
        self.sources[self.lexical_file(file, site).0 as usize].directory()
    }

    fn insert_returned_code(
        &mut self,
        site: InsertionSite,
        pin: &jai_codetree::PublishedCodeTree,
    ) -> Result<FragmentId, InsertFailure> {
        let capture = self.lexical_code_site(pin, pin.root)?;
        // The donor supplies lookup only; diagnostics still point at the
        // actual syntax, including when a fresh node has no authored origin.
        let source = pin
            .lexical_pin(pin.root)
            .map_err(|e| e.to_string())?
            .and_then(|(pin, _)| self.authored_capture(&pin).map(|(_, c)| c.site));
        let origin = source.map_or(FragmentOrigin::InsertText { site: site.node }, |capture| {
            FragmentOrigin::InsertCode {
                site: site.node,
                capture,
            }
        });
        let mut origins = jai_codetree::CodeRenderedOrigins::default();
        let rendered = pin
            .render_generated(pin.root, Some(&mut origins))
            .map_err(|e| e.to_string())?;
        let (root, unit) = self.parse_insertion(site, origin, rendered)?;
        // Authenticate the original syntax, not the scope supplied to
        // compiler_get_code. Flatten earlier insertions at this occurrence.
        for (span, node) in origins.source_sites {
            if let Some((donor, original)) = pin.lexical_pin(node).map_err(|e| e.to_string())?
                && let Some((_, capture)) = self.authored_capture(&donor)
            {
                let from = donor.node(original).map_err(|e| e.to_string())?;
                let to = pin.node(node).map_err(|e| e.to_string())?;
                if let Some(location) = from.source.location()
                    && let Some(source) =
                        SourceSite::rendered(&from.kind, &capture.fragment, location.range)
                    && let Some(target) = SourceSite::rendered(&to.kind, &root, span)
                {
                    let base = self.lexical_file(self.files[capture.file].file, source);
                    self.insertions
                        .source_bases
                        .insert((self.files[unit].file, target), base);
                }
            }
        }
        // The text alone cannot distinguish equally spelled names grafted
        // from different scopes. Use the renderer's occurrence ranges, not
        // the location of their new parent or a lookup by spelling.
        let mut named = Vec::new();
        if matches!(site.redirect, InsertScope::Operand) {
            let mut scopes = Map::default();
            for name in origins.names {
                scopes.insert(name.range, self.lexical_code_site(pin, name.node)?);
            }
            // An opaque syntax slot may not have supplied a rendered name.
            // Preserve its original insertion-site fallback for live IR.
            if capture.is_some() {
                for id in root.expr_ids() {
                    if matches!(root.expr(id), ExprView::Ident { .. }) {
                        scopes.entry(root.expr_span(id)).or_insert(None);
                    }
                }
            }
            named.extend(scopes.into_iter().filter(|&(_, lookup)| lookup != capture));
        }
        Ok(self.publish_insertion(site, root, unit, capture, origin, &named))
    }

    fn publish_text(
        &mut self,
        site: InsertionSite,
        bytes: Arc<[u8]>,
    ) -> Result<FragmentId, InsertFailure> {
        let origin = FragmentOrigin::InsertText { site: site.node };
        let (root, unit) = self.parse_insertion(site, origin, bytes.into())?;
        Ok(self.publish_insertion(site, root, unit, None, origin, &[]))
    }

    // Register the source even on failure, but never publish recovery nodes
    // as an expansion. Return the first error to fail the requesting task.
    fn parse_insertion(
        &mut self,
        site: InsertionSite,
        origin: FragmentOrigin,
        source: jai_parse::GeneratedSource,
    ) -> Result<(Fragment, ScopeFileId), InsertFailure> {
        let (root, unit, mut diagnostics) = self.admit_generated_text(
            site.file,
            site.span,
            site.lookup.scope,
            origin,
            site.position,
            source,
        )?;
        let cause = diagnostics
            .iter()
            .position(|diag| diag.severity == jai_core::DiagSeverity::Error)
            .map(|i| diagnostics.remove(i));
        self.diags.extend(diagnostics);
        if let Some(cause) = cause {
            return Err(InsertFailure::Syntax(cause));
        }
        Ok((root, unit))
    }

    pub(super) fn admit_generated_text(
        &mut self,
        parent: ScopeFileId,
        span: TextRange,
        scope: ScopeId,
        origin: FragmentOrigin,
        position: Option<DirectivePosition>,
        source: jai_parse::GeneratedSource,
    ) -> Result<(Fragment, ScopeFileId, Vec<Diag>), String> {
        use jai_base::{SourceOrigin, SourceOriginParent};
        let bytes = Arc::clone(&source.bytes);
        if u32::try_from(bytes.len()).is_err() {
            return Err("generated insertion exceeds the source byte-coordinate domain".into());
        }
        let file = FileId(u32::try_from(self.sources.len()).map_err(|_| "source ID overflow")?);
        let (fragment, diagnostics) = match position {
            Some(DirectivePosition::Expression) => {
                Fragment::parse_generated_expression(file, source, origin)
            },
            Some(DirectivePosition::Statement | DirectivePosition::Both) => {
                Fragment::parse_generated_statements(file, source, origin)
            },
            None => return Err("#insert has no recorded statement or expression position".into()),
        };
        let (kind, label) = match origin {
            FragmentOrigin::BodyRevision { .. } => ("modified-body", "compiler_modify_procedure"),
            FragmentOrigin::Authored => ("definition", "code_of"),
            _ => ("insert", "#insert"),
        };
        let path = format!("<{kind}>/{}.jai", file.0);
        let instance =
            UnitInstanceFingerprint::standalone(&path, "jai-clean", self.target.name(), kind);
        let parent_origin = SourceOrigin {
            parent: SourceOriginParent::External(Arc::clone(self.source_capture(parent))),
            call_site: span,
            definition_site: None,
            label: label.into(),
        };
        self.sources.push(Source::new(SourceText {
            basis: SourceBasis::Insertion {
                issuer: self.load_issuer(parent),
                directory: self
                    .source_directory(self.files[parent].file, SourceSite::Directive(span.start))
                    .map(Path::to_owned),
            },
            path: path.into(),
            bytes,
            origin: Some(Arc::new(parent_origin)),
            owner: FileOwner::One(instance),
        }));
        let unit = self.files.push(FileUnit {
            file,
            module: self.files[parent].module,
            scope,
            instance,
        });
        Ok((fragment, unit, diagnostics))
    }

    fn donor(&self, code: CodeId) -> &Capture {
        let WorkspaceCode::Authored(source) = &self.insertions.codes[code] else {
            unreachable!("a lexical anchor belongs to authored Code")
        };
        source
    }

    pub(super) fn graft_source(
        &self,
        syntax: jai_intern::SyntaxContextId,
    ) -> Option<(LookupSite, &jai_check::body::CodeLocals)> {
        let anchor = self.insertions.grafts.get(&syntax)?;
        Some((anchor.lookup, &self.donor(anchor.code).locals))
    }

    pub(super) fn ready_insertion(&self, fragment: FragmentId) -> Option<InsertionSource<'_>> {
        let &InsertionContext {
            scope,
            destination,
            locals,
            for_owner,
            hooks,
        } = self.insertions.contexts.get(&fragment)?;
        Some(InsertionSource {
            fragment: self.fragments.get(fragment.to_u32())?.as_ref(),
            scope,
            destination,
            locals: locals.map(|code| {
                let donor = self.donor(code);
                (donor.site.fragment, &donor.locals)
            }),
            for_owner,
            hooks,
        })
    }
}
