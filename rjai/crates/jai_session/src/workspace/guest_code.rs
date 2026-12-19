//! Issue procedure graphs on demand and map only their original body pins back
//! to checked revisions. An edited header or a same-named procedure is not a grant.

use std::sync::Arc;

use jai_check::{CallTarget, ResolvedCall};
use jai_codetree::{
    CodeChildRole, CodeGraphImage, CodeNodeId, CodeNodeKind as Kind,
    CodeNodeReference as Reference, CodeSyntaxSource, CodeTree, CodeTreeOwnerId, CodeTreeStore,
    PublishedCodeTree, ScopeRef,
};
use jai_intern::{ProcSigId, TypeView};
use jai_semantic_model::{CodeReferenceKey, CodeReferenceKind};
use jai_vm::machine::{
    CheckedLoad, CheckedModule, CheckedView, NodeDescriptors, WorkspaceDescriptor,
};

use super::*;

type GraphRoot = (Arc<CodeGraphImage>, CodeNodeId);
/// Header pins carry a signature; default expressions carry only their own load.
type CallProviders = Map<CodeTreeOwnerId, (PublishedCodeTree, ScopeFileId, Option<ProcSigId>)>;

#[derive(Default)]
pub(super) struct GuestCode {
    /// Only during delivery of the direct program's private Check batch.
    pub(super) stock_batch: bool,
    sources: Map<FileId, jai_codetree::CodeSourceText>,
    /// Different optional captures can leave identical types but different formal nodes.
    headers: Map<(DefId, ProcSigId, Option<ProcId>), PublishedCodeTree>,
    revisions: Map<FacetKey, GraphRoot>,
    issued: Map<CodeReferenceKey, FacetKey>,
}

/// Authored formals in physical order. A pack has no fixed capture slot;
/// an unnamed fixed parameter still has one, even when spelled `_`.
fn source_parameters(source: &jai_ir::Procedure) -> impl Iterator<Item = Option<SymId>> {
    source.params.iter().flat_map(|param| {
        (0..param.bindings.len().max(1)).map(move |i| {
            param.spread.is_none().then(|| {
                param
                    .bindings
                    .get(i)
                    .map_or(SymId::EMPTY, |b| b.name.symbol)
            })
        })
    })
}

impl Workspace {
    /// A pruned expression and an unspecialized callable family have no
    /// descriptor. All concrete types still go through descriptor lowering.
    fn has_code_descriptor(&self, ty: TypeId) -> bool {
        ty != TypeId::ERROR && !self.pool.is_procedure_template(ty)
    }

    /// Only the facet that actually checked the declaration can give the
    /// projected root a concrete descriptor. In particular a generic header
    /// is not a procedure specialization, and a body is not its header.
    pub(crate) fn checked_event_type(&self, facet: FacetKey) -> Option<TypeId> {
        match self.facets.get(facet)? {
            FacetSlot::Ready(Value::Shape(shape)) => Some(shape.ty),
            FacetSlot::Ready(Value::Global(plan)) => Some(plan.ty),
            FacetSlot::Ready(Value::Const(_, ty)) => Some(ty.default_literal_type()),
            FacetSlot::Ready(Value::Header(header)) => match header.as_ref() {
                // A #type procedure signature projects as a procedure header,
                // not as a declaration of a value whose type is Type.
                Header::Alias(jai_check::TypeAnnotation { ty, .. })
                    if matches!(self.pool.type_view(*ty), jai_intern::TypeView::Procedure(_)) =>
                {
                    Some(*ty)
                },
                Header::Alias(_) => Some(TypeId::TYPE),
                Header::Procedure(p) if !p.generic => Some(
                    self.pool
                        .intern_type(jai_intern::TypeView::Procedure(p.signature)),
                ),
                _ => None,
            },
            _ => None,
        }
        .filter(|&ty| self.has_code_descriptor(ty))
    }

    /// Only match anchors in the same parser source as the checked facts.
    /// A live guest sees the editable graph, which may mix unrelated sources;
    /// the private observer instead projects the checked, rendered revision.
    fn projected_body(&self, facet: FacetKey) -> Option<(&CheckedBody, &Fragment)> {
        match self.facets.get(facet) {
            Some(FacetSlot::Ready(Value::Body(body)))
                if body.revision == 0 || self.guest_code.stock_batch =>
            {
                self.fragments
                    .get(body.fragment.to_u32())
                    .map(|fragment| (body.as_ref(), fragment.as_ref()))
            },
            _ => None,
        }
    }

    fn checked_locals(&self, facet: FacetKey) -> impl Iterator<Item = (TextRange, TypeId)> {
        self.projected_body(facet)
            .into_iter()
            .flat_map(move |(body, fragment)| {
                body.declarations.iter().filter_map(move |(decl, slots)| {
                    let [slot] = slots.as_ref() else { return None };
                    let decl = fragment.declaration(*decl);
                    if decl.targets.len() != 1 {
                        return None;
                    }
                    let span = fragment.syntax_span(decl.syntax)?;
                    let ty = body.locals[*slot].ty;
                    if !self.has_code_descriptor(ty) {
                        return None;
                    }
                    Some((span, ty.default_literal_type()))
                })
            })
    }

    fn checked_expressions<'a>(
        &'a self,
        body: &'a CheckedBody,
        fragment: &'a Fragment,
    ) -> impl Iterator<Item = (TextRange, TypeId)> + 'a {
        body.expr_types
            .iter_enumerated()
            .filter_map(move |(id, &ty)| {
                let ty = if ty == TypeId::CODE
                    && let Some(&value) = body.values.last_for(id)
                {
                    self.code_expression_type(
                        jai_ir::ExprRef {
                            fragment: body.fragment,
                            id,
                        },
                        value,
                    )?
                } else {
                    ty
                };
                if !self.has_code_descriptor(ty) {
                    return None;
                }
                Some((fragment.expr_span(id), ty.default_literal_type()))
            })
    }

    pub(crate) fn checked_event_types(&self, facet: FacetKey) -> impl Iterator<Item = TypeId> {
        self.checked_event_type(facet)
            .into_iter()
            .chain(self.checked_locals(facet).map(|(_, ty)| ty))
            .chain(
                self.projected_body(facet)
                    .into_iter()
                    .flat_map(|(body, fragment)| {
                        self.checked_expressions(body, fragment)
                            .map(|(_, ty)| ty)
                            .chain(
                                body.calls
                                    .iter()
                                    .flat_map(|(_, call)| self.signature_types(call.signature)),
                            )
                    }),
            )
            .chain(
                self.event_signature(facet)
                    .into_iter()
                    .flat_map(|sig| self.signature_types(sig)),
            )
    }

    fn signature_types(&self, id: ProcSigId) -> impl Iterator<Item = TypeId> {
        let sig = self.pool.proc_sig(id);
        std::iter::once(self.pool.intern_type(TypeView::Procedure(id)))
            .chain(sig.params.iter().chain(&sig.returns).copied())
            .chain(sig.varargs.element())
            .filter(move |&ty| self.has_code_descriptor(ty))
    }

    pub(super) fn event_signature(&self, facet: FacetKey) -> Option<ProcSigId> {
        if let TypeView::Procedure(id) = self.pool.type_view(self.checked_event_type(facet)?) {
            Some(id)
        } else {
            None
        }
    }

    /// Unlike TYPECHECKED provider headers, code_of keeps all authored
    /// arguments. Only a surviving fixed argument advances the reduced ABI.
    pub(super) fn baked_parameter_types(
        &self,
        def: DefId,
        id: ProcSigId,
    ) -> Result<Option<Vec<TypeId>>, jai_lower_jir::LowerError> {
        if !self.bakes.headers.contains_key(&def) {
            return Ok(None);
        }
        let mismatch = || {
            jai_lower_jir::LowerError::InvalidInput(
                "baked signature does not match its source parameters",
            )
        };
        let source = self.authored_procedure_header(def).ok_or_else(mismatch)?;
        let mut capture = self.bakes.fixed_captures(def, None);
        let signature = self.pool.proc_sig(id);
        let mut fixed = signature.params.iter().copied();
        let types = source_parameters(source)
            .map(|name| match name {
                Some(name) => capture(name).or_else(|| fixed.next()),
                None => signature.varargs.element(),
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(mismatch)?;
        if fixed.next().is_some() {
            return Err(mismatch());
        }
        Ok(Some(types))
    }

    pub(super) fn signature_node_types(
        &self,
        tree: &CodeTree,
        id: ProcSigId,
        baked: Option<&[TypeId]>,
        mut issue: impl FnMut(CodeNodeId, TypeId),
    ) {
        let signature = self.pool.proc_sig(id);
        let root = &tree.nodes[tree.root.0 as usize];
        issue(tree.root, self.pool.intern_type(TypeView::Procedure(id)));
        for edge in &root.child_edges {
            let ty = match edge.role {
                CodeChildRole::ProcedureParameter(i) => {
                    let slot = i as usize;
                    if let Some(types) = baked {
                        types.get(slot).copied()
                    } else if signature.pack_index() == Some(slot) {
                        // The declaration names the element. Body reads see the slice.
                        signature.varargs.element()
                    } else {
                        signature
                            .params
                            .get(signature.argument_index(slot))
                            .copied()
                    }
                },
                CodeChildRole::ProcedureReturn(i) => signature.returns.get(i as usize).copied(),
                _ => continue,
            };
            if let Some(ty) = ty.filter(|&ty| self.has_code_descriptor(ty)) {
                let decl = edge.node;
                issue(decl, ty);
                if let Some(inst) =
                    tree.nodes[decl.0 as usize].child(CodeChildRole::DeclarationType)
                {
                    issue(inst, ty);
                }
            }
        }
    }

    /// A declaration and its explicit type slot share a checked type; a
    /// cast's target has the cast result type, not the operand's type.
    pub(super) fn body_node_types(
        &self,
        facet: FacetKey,
        tree: &CodeTree,
        nodes: impl Iterator<Item = CodeNodeId>,
        mut issue: impl FnMut(CodeNodeId, TypeId),
    ) {
        // The syntax view has one slot per range and role. Keep the first
        // checked occurrence in IR order if lowering shares an anchor.
        fn by_range(rows: impl Iterator<Item = (TextRange, TypeId)>) -> Map<TextRange, TypeId> {
            let mut types = Map::default();
            for (range, ty) in rows {
                types.entry(range).or_insert(ty);
            }
            types
        }
        let Some((body, fragment)) = self.projected_body(facet) else {
            return;
        };
        let expressions = by_range(self.checked_expressions(body, fragment));
        let mut locals = by_range(self.checked_locals(facet));
        for id in nodes {
            let node = &tree.nodes[id.0 as usize];
            let CodeSyntaxSource::Authored { location, .. } = &node.source else {
                continue;
            };
            if location.file != fragment.file() {
                continue;
            }
            let (ty, target) = match node.kind {
                Kind::Struct | Kind::Enum | Kind::ProcedureHeader | Kind::TypeInstantiation => {
                    continue;
                },
                Kind::Declaration => (
                    locals.remove(&location.range),
                    node.child(CodeChildRole::DeclarationType),
                ),
                Kind::Cast => (
                    expressions.get(&location.range).copied(),
                    node.child(CodeChildRole::CastTargetType),
                ),
                _ => (expressions.get(&location.range).copied(), None),
            };
            if let Some(ty) = ty {
                issue(id, ty);
                if let Some(target) = target {
                    issue(target, ty);
                }
            }
        }
    }

    /// Common parameter code is authored even though, like bootstrap code,
    /// its scope exists before any particular import is selected.
    pub(super) fn is_bootstrap_module(&self, module: ModuleInstanceId) -> bool {
        let module = self.owning_module(module);
        self.modules[module].exports == PRELOAD || self.runtime == Some(module)
    }

    fn call_provider(&self, call: &ResolvedCall) -> Option<DefId> {
        let def = match call.target {
            CallTarget::Direct(proc) => self.authored_definition(self.procs[proc].origin)?,
            CallTarget::Foreign(def) | CallTarget::Intrinsic(def) => def,
            _ => return None,
        };
        let module = self.files[self.defs[def].file].module;
        if self.is_bootstrap_module(module) {
            return None;
        }
        self.defs[def].authored.map(|_| def)
    }

    /// Match the exact outline notes used by the linked provider header.
    /// Keep a malformed note eligible so projection can report the error.
    pub(super) fn print_like_provider(&self, call: &ResolvedCall) -> bool {
        let Some(def) = self.call_provider(call) else {
            return false;
        };
        let decl = self.defs[def];
        let source = self.source(decl.file);
        let Some(row) = decl
            .authored
            .and_then(|id| source.outline_ir().outline().declaration(id))
        else {
            return true;
        };
        row.notes().iter().any(|note| {
            let spelling = &source.bytes[note.start as usize..note.end as usize];
            jai_parse::decode_note_text(spelling)
                .ok()
                .is_none_or(|text| text == b"PrintLike")
        })
    }

    /// Do not reuse a VM view across descriptor waves. Context fields and
    /// opaque types may have become available since the last observation.
    pub(crate) fn begin_guest_wave(&mut self) {
        self.guest_code.headers.clear();
    }

    /// Like the provider header, an annotation default is an inspection-only
    /// pin in its original load, not a quoted argument in the caller's scope.
    fn annotation_default(&self, expr: jai_ir::ExprRef) -> Option<(CodeTree, ScopeFileId)> {
        let unit = self.owner(expr.fragment);
        let file = self.files[unit];
        if self.is_bootstrap_module(file.module) || self.compiler_file == Some(file.file) {
            return None;
        }
        let fragment = self
            .signature_fragment(expr.fragment)?
            .subfragment(jai_ir::FragmentRoot::Expression(expr.id))?;
        let scope = ScopeRef {
            source: UnitId(unit.to_u32()).into(),
            file: file.file,
            scope: file.scope.to_u32(),
        };
        let context = fragment.node_context(jai_ir::LocalNode::Expression(expr.id));
        let mut tree = jai_codetree::fragment_tree(
            scope,
            &fragment,
            jai_codetree::CodeSyntaxContextId(context.to_u32()),
        )
        .ok()??;
        tree.capture_scope = None;
        tree.source_name = Some(
            self.source(unit)
                .path
                .as_os_str()
                .as_encoded_bytes()
                .to_vec(),
        );
        Some((tree, unit))
    }

    fn link_calls(
        &mut self,
        facet: FacetKey,
        tree: &mut CodeTree,
    ) -> Result<CallProviders, SessionError> {
        let mut providers = Map::default();
        let Some((body, fragment)) = self.projected_body(facet) else {
            return Ok(providers);
        };
        let mut pending = Vec::new();
        for (expr, call) in body.calls.iter() {
            let Some(def) = self.call_provider(call) else {
                continue;
            };
            let projected = match call.target {
                CallTarget::Direct(proc) => {
                    self.projected_provider(proc, call.signature).map(|_| proc)
                },
                _ => None,
            };
            pending.push((
                *expr,
                fragment.expr_span(*expr),
                (def, call.signature, projected),
            ));
        }
        if pending.is_empty() {
            return Ok(providers);
        }
        let mut nodes = Map::default();
        for node in &tree.nodes {
            if node.kind == Kind::ProcedureCall
                && let CodeSyntaxSource::Authored { location, .. } = &node.source
            {
                nodes.insert(location.range, node.id);
            }
        }
        let mut defaults = Map::default();
        'calls: for (expr, span, key @ (def, signature, projected)) in pending {
            let Some(&node) = nodes.get(&span) else {
                continue;
            };
            let provider = if let Some(pin) = self.guest_code.headers.get(&key) {
                pin.clone()
            } else {
                let Ok(Some(header)) = self.project_header(def, Some((signature, projected)))
                else {
                    continue;
                };
                let pin = CodeTreeStore::new()
                    .publish(header)
                    .map_err(|e| SessionError::Entry(e.to_string()))?;
                self.guest_code.headers.insert(key, pin.clone());
                pin
            };
            let owned = |node| Reference::Owned {
                owner: provider.owner(),
                handle: provider.handle(node),
            };
            let sig = self.pool.proc_sig(signature);
            let header = &provider.nodes[provider.root.0 as usize];
            let mut sorted = vec![None; header.procedure_argument_count as usize];
            let (body, fragment) = self.projected_body(facet).expect("authored call");
            let call = body.call(expr).expect("published call");
            let annotation = body.default_annotations.last_for(expr);
            let jai_ir::ExprView::Call { args, .. } = fragment.expr(expr) else {
                continue;
            };
            // Written order includes templates but excludes holes and Context
            // overrides. Use the authored ordinal, not expression text or span.
            let mut written = call.evaluation_order.iter();
            let slots: SmallVec<[_; 4]> = fragment
                .list(args)
                .take_while(|arg| !arg.after_context_separator)
                .map(|arg| {
                    if arg.name.is_none()
                        && matches!(fragment.expr(arg.value), jai_ir::ExprView::Skipped)
                    {
                        return None;
                    }
                    let index = *written.next()? as usize;
                    (index < sig.params.len()).then(|| sig.formal_index(index))
                })
                .collect();
            for edge in &tree.nodes[node.0 as usize].child_edges {
                if let CodeChildRole::CallArgumentExpression(i) = edge.role
                    && let Some(&Some(formal)) = slots.get(i as usize)
                    && let Some(slot) = sorted.get_mut(formal)
                {
                    *slot = Some(Reference::Local(edge.node));
                }
            }
            if slots
                .iter()
                .flatten()
                .any(|&i| !matches!(sorted.get(i), Some(Some(_))))
            {
                continue;
            }
            if let Some(&id) = annotation {
                let site = self.procedure_types.site(id);
                let Some(ir) = self.signature_fragment(site.fragment) else {
                    continue;
                };
                // One linear pass over physical slots, including grouped binders
                // and the pack. Preserve caller directives even without recipes.
                let params = &ir.procedure(site.header).params;
                let expressions = params
                    .iter()
                    .flat_map(|p| std::iter::repeat_n(p.default, p.bindings.len().max(1)));
                for (slot, expression) in sorted.iter_mut().zip(expressions) {
                    if slot.is_some() {
                        continue;
                    }
                    let Some(expression) = expression else {
                        continue;
                    };
                    let expr = jai_ir::ExprRef {
                        fragment: site.fragment,
                        id: expression,
                    };
                    let reference = if let Some(&reference) = defaults.get(&expr) {
                        reference
                    } else {
                        let Some((tree, unit)) = self.annotation_default(expr) else {
                            continue 'calls;
                        };
                        let pin = CodeTreeStore::new()
                            .publish(tree)
                            .map_err(|e| SessionError::Entry(e.to_string()))?;
                        let reference = Reference::Owned {
                            owner: pin.owner(),
                            handle: pin.handle(pin.root),
                        };
                        defaults.insert(expr, reference);
                        providers.insert(pin.owner(), (pin, unit, None));
                        reference
                    };
                    *slot = Some(reference);
                }
            } else if call.args.len() > call.evaluation_order.len() {
                for edge in &header.child_edges {
                    if let CodeChildRole::ProcedureParameter(i) = edge.role
                        && let Some(slot) = sorted.get_mut(i as usize)
                        && slot.is_none()
                    {
                        *slot = provider.nodes[edge.node.0 as usize]
                            .child(CodeChildRole::DeclarationExpression)
                            .map(owned);
                    }
                }
            }
            // Only the pack may be null. If syntax is unavailable, omit the
            // optional link rather than point at an unrelated default.
            if (0..sig.params.len())
                .any(|i| !matches!(sorted.get(sig.formal_index(i)), Some(Some(_))))
            {
                continue;
            }
            tree.nodes[node.0 as usize].procedure_call =
                Some(jai_codetree::CodeProcedureCallMetadata {
                    resolved_procedure_expression: Some(owned(provider.root)),
                    arguments_sorted: sorted,
                    ..Default::default()
                });
            providers.insert(
                provider.owner(),
                (provider, self.defs[def].file, Some(signature)),
            );
        }
        Ok(providers)
    }

    /// Only match parser anchors inside this facet's own freshly projected
    /// syntax. Never resolve a local by spelling, position in the slot array,
    /// or by guest-supplied node fields.
    fn guest_descriptors(
        &self,
        facet: FacetKey,
        graph: &CodeGraphImage,
        payload: &jai_comptime_protocol::CompilerMessagePayload,
        types: &Map<TypeId, WorkspaceDescriptor>,
    ) -> NodeDescriptors {
        let tree = graph.primary().tree();
        let mut descriptors = NodeDescriptors::default();
        let mut issue = |node, ty| {
            if let Some(projection) = types.get(&ty) {
                descriptors.insert(node, projection.clone());
            }
        };
        if let Some(id) = self.event_signature(facet)
            && tree.nodes[tree.root.0 as usize].kind == Kind::ProcedureHeader
        {
            self.signature_node_types(tree, id, None, &mut issue);
        } else if let Some(ty) = self.checked_event_type(facet)
            && matches!(
                tree.nodes[tree.root.0 as usize].kind,
                Kind::ProcedureHeader | Kind::Struct | Kind::Enum | Kind::Declaration
            )
        {
            issue(tree.root, ty);
        }
        self.body_node_types(
            facet,
            tree,
            payload.all.iter().copied().map(CodeNodeId),
            issue,
        );
        descriptors
    }

    /// One physical source can be loaded by both the program and a module.
    /// Derive the import from the checked declaration's scoped admission, not
    /// from a path, the last IMPORT event, or a guest-editable node.
    fn guest_load(&self, unit: ScopeFileId) -> CheckedLoad {
        let source = self.files[unit];
        let owner = self.owning_module(source.module);
        let module = if owner == PROGRAM {
            CheckedModule::Program
        } else if let Some((name, root)) = self.modules[owner].import {
            let name = name.as_str();
            if root == source.file {
                CheckedModule::Imported { name }
            } else {
                CheckedModule::Loaded {
                    name,
                    entry: self.sources[root.0 as usize]
                        .path
                        .as_os_str()
                        .as_encoded_bytes()
                        .to_vec(),
                }
            }
        } else {
            // Includes #loads into the shared scope. Its source file is
            // known, but no one importing instance owns the declaration.
            debug_assert!(!self.is_bootstrap_module(owner));
            CheckedModule::Common
        };
        CheckedLoad {
            unit: UnitId(unit.to_u32()),
            file: source.file,
            from_a_string: self.source(unit).is_generated(),
            module,
        }
    }

    pub(crate) fn issue_guest_code(
        &mut self,
        facet: FacetKey,
        def: DefId,
        mut payload: jai_comptime_protocol::CompilerMessagePayload,
        workspace: i64,
        batch: bool,
        types: &Map<TypeId, WorkspaceDescriptor>,
    ) -> Result<Option<jai_vm::machine::CheckedPart>, SessionError> {
        use jai_codetree::CodeNodeKind as Kind;
        let is_header = !payload.procedure_headers.is_empty();
        let is_body = matches!(facet, FacetKey::Body(..));
        let mut providers = jai_base::HashMap::default();
        let (graph, root, load) = if !self.guest_code.stock_batch
            && let Some((graph, root)) = self.guest_code.revisions.get(&facet)
        {
            // A replacement body can mix unrelated sources and fresh syntax.
            (Arc::clone(graph), *root, None)
        } else {
            // Inspection batches carry representable Code only. A syntax
            // projection failure is not a failure of the checked program.
            let (mut tree, unit) = match self.project_event(facet, def, is_header) {
                Ok(Some(tree)) => tree,
                _ if batch => return Ok(None),
                Ok(None) => return Err(self.projection_error(def)),
                Err(error) => return Err(error),
            };
            let pins = self.link_calls(facet, &mut tree)?;
            for (&owner, (pin, unit, signature)) in &pins {
                let mut descriptors = NodeDescriptors::default();
                if let Some(id) = signature {
                    self.signature_node_types(pin, *id, None, |node, ty| {
                        if let Some(projection) = types.get(&ty) {
                            descriptors.insert(node, projection.clone());
                        }
                    });
                }
                providers.insert(owner, (descriptors, self.guest_load(*unit)));
            }
            let root = if is_body && tree.nodes[tree.root.0 as usize].kind != Kind::ProcedureBody {
                tree.node(tree.root)
                    .ok()
                    .and_then(|n| n.child(CodeChildRole::ProcedureHeaderBody))
                    .ok_or_else(|| {
                        SessionError::Entry(format!(
                            "TYPECHECKED procedure {} lacks its body",
                            self.defs[def].name
                        ))
                    })?
            } else {
                tree.root
            };
            let pin = CodeTreeStore::new()
                .publish(tree)
                .map_err(|e| SessionError::Entry(e.to_string()))?;
            let graph = CodeGraphImage::close(pin, |owner, version| {
                pins.get(&owner)
                    .filter(|(pin, ..)| pin.version() == version)
                    .map(|(pin, ..)| pin.clone())
            })
            .map_err(|e| SessionError::Entry(format!("TYPECHECKED graph: {e:?}")))?;
            (Arc::new(graph), root, Some(self.guest_load(unit)))
        };
        let tree = graph.primary().tree();
        if let FacetKey::Body(proc, _) = facet {
            // An instance projects the template's syntax for inspection,
            // not an independently editable authored declaration.
            if !self.guest_code.stock_batch
                && matches!(self.procs[proc].origin, ProcOrigin::Declaration(_))
            {
                self.guest_code.issued.insert(
                    CodeReferenceKey {
                        graph: graph.revision_identity(),
                        node: root,
                        kind: CodeReferenceKind::Node,
                    },
                    facet,
                );
            }
            payload.procedure_bodies[0].code_root = Some(root.0);
        } else if is_header {
            payload.procedure_headers[0].code_root = Some(root.0);
        } else if let Some(entry) = payload.structs.first_mut() {
            entry.code_root = Some(root.0);
        }
        if let Some(entry) = payload.declarations.first_mut()
            && matches!(
                tree.nodes[root.0 as usize].kind,
                Kind::Declaration | Kind::CompoundDeclaration
            )
        {
            entry.code_root = Some(root.0);
        }
        // Expose the event's checked subtree, not every file's syntax on each event.
        let mut pending = vec![root];
        let mut seen = jai_base::HashSet::default();
        while let Some(node) = pending.pop() {
            if seen.insert(node) {
                payload.all.push(node.0);
                pending.extend(
                    tree.nodes[node.0 as usize]
                        .child_edges
                        .iter()
                        .rev()
                        .map(|edge| edge.node),
                );
            }
        }
        let view = Box::new(CheckedView {
            providers,
            descriptors: self.guest_descriptors(facet, &graph, &payload, types),
            load,
            workspace,
        });
        // The private observer reads only these entries in Check.check_message.
        // Filter after descriptor construction: conditions, operands and call
        // arguments must still be fully typed and retain their original spans.
        if self.guest_code.stock_batch {
            use jai_codetree::JaiCodeNodeKindTag as Tag;
            payload.all.retain(|&id| {
                let node = &tree.nodes[id as usize];
                match node.kind.jai_code_node_kind_tag() {
                    Tag::ProcedureBody | Tag::If | Tag::While | Tag::Declaration => true,
                    Tag::ProcedureCall => node.procedure_call.is_some(),
                    _ => false,
                }
            });
        }
        Ok(Some(jai_vm::machine::CheckedPart {
            payload,
            graph,
            view,
        }))
    }

    fn project_event(
        &mut self,
        facet: FacetKey,
        def: DefId,
        is_header: bool,
    ) -> Result<Option<(CodeTree, ScopeFileId)>, SessionError> {
        if !self.guest_code.stock_batch || !matches!(facet, FacetKey::Body(_, 1..)) {
            let tree = if is_header {
                self.project_header(def, None)?
            } else {
                self.project_authored(def, false)?
            };
            return Ok(tree.map(|tree| (tree, self.defs[def].file)));
        }
        let (body, fragment) = self.projected_body(facet).expect("checked revision");
        let unit = self.owner(body.fragment);
        let scope = ScopeRef {
            source: UnitId(unit.to_u32()).into(),
            file: self.files[unit].file,
            scope: self.files[unit].scope.to_u32(),
        };
        let Some(mut tree) = jai_codetree::revised_body_tree(scope, fragment)
            .map_err(|e| SessionError::Entry(e.to_string()))?
        else {
            return Ok(None);
        };
        tree.source_name = Some(
            self.source(unit)
                .path
                .as_os_str()
                .as_encoded_bytes()
                .to_vec(),
        );
        self.attach_recipient_header(def, &mut tree)?;
        Ok(Some((tree, unit)))
    }

    fn attach_recipient_header(
        &mut self,
        def: DefId,
        successor: &mut CodeTree,
    ) -> Result<(), SessionError> {
        let header = self
            .project_authored(def, true)?
            .ok_or_else(|| self.projection_error(def))?;
        let error = |e: jai_codetree::CodeTreeError| SessionError::Entry(e.to_string());
        let header = CodeTreeStore::new().publish(header).map_err(error)?;
        let root = successor.root;
        let head =
            jai_codetree::append_retained_procedure_header(successor, &header).map_err(error)?;
        successor.nodes[root.0 as usize].metadata = jai_codetree::CodeNodeData::ProcedureBody {
            header: Some(jai_codetree::CodeNodeReference::Local(head)),
        };
        let mut edges = successor.nodes[head.0 as usize].child_edges.clone();
        edges.push(jai_codetree::CodeNodeChild {
            role: CodeChildRole::ProcedureHeaderBody,
            node: root,
            modifier: Default::default(),
        });
        successor.set_child_edges(head, edges).map_err(error)?;
        Ok(())
    }

    /// Keep surviving authored syntax (including defaults, notes and callback types)
    /// on the inspected header. Never rewrite a procedure body or its edit recipient.
    fn project_header(
        &mut self,
        def: DefId,
        provider: Option<(ProcSigId, Option<ProcId>)>,
    ) -> Result<Option<CodeTree>, SessionError> {
        let Some(mut tree) = self.project_authored(def, true)? else {
            return Ok(None);
        };
        let selected = if let Some((_, Some(proc))) = provider {
            let Ok(Some((_, header))) = self.procedure_signature(self.procs[proc].origin) else {
                return Err(self.projection_error(def));
            };
            Some(header)
        } else {
            None
        };
        let params = if let Some(header) = selected {
            header.projected_parameters()
        } else if let Some((header, _)) = self.bakes.headers.get(&def) {
            header.call_parameters()
        } else {
            return Ok(Some(tree));
        };
        let root = tree.root;
        let head = &tree.nodes[root.0 as usize];
        let count = params.fixed.len() + usize::from(params.variadic.is_some());
        if count == head.procedure_argument_count as usize {
            return Ok(Some(tree));
        }
        // Both explicit bakes and value projection remove a subsequence of source
        // bindings. Use the original IR (not guest spelling) in physical pack order.
        let source = self
            .authored_procedure_header(def)
            .ok_or_else(|| self.projection_error(def))?;
        let mut positions = Vec::new();
        let mut capture = self.bakes.fixed_captures(def, selected);
        // Check uses the last string before the pack. Its original type may
        // only be known after specialization or a previous explicit bake.
        let mut before_pack = provider
            .map(|(sig, _)| self.pool.proc_sig(sig))
            .filter(|sig| {
                sig.pack_index().is_some()
                    && head.child(CodeChildRole::ProcedureHeaderNote(0)).is_some()
            });
        let mut first_fixed_captured = None;
        let mut format_captured = false;
        let mut next = 0;
        for name in source_parameters(source) {
            let keep = if let Some(name) = name {
                let captured = capture(name);
                first_fixed_captured.get_or_insert(captured.is_some());
                if let Some(sig) = before_pack
                    && captured.or_else(|| sig.params.get(next as usize).copied())
                        == Some(TypeId::STRING)
                {
                    format_captured = captured.is_some();
                }
                captured.is_none()
            } else {
                before_pack = None;
                format_captured |= params.variadic.is_none();
                params.variadic.is_some()
            };
            positions.push(keep.then_some(next));
            next += u32::from(keep);
        }
        if positions.len() != head.procedure_argument_count as usize || next as usize != count {
            return Err(self.projection_error(def));
        }
        let mut edges = head.child_edges.clone();
        let mut note = 0;
        edges.retain_mut(|edge| {
            if let CodeChildRole::ProcedureParameter(index) = &mut edge.role {
                let Some(slot) = positions[*index as usize] else {
                    return false;
                };
                *index = slot;
            } else if let CodeChildRole::ProcedureHeaderNote(index) = &mut edge.role
                && provider.is_some()
            {
                // A resolved-call header describes the effective provider. Do not
                // transfer a positional note to a different argument. Declaration
                // events still carry every authored note.
                let node = &tree.nodes[edge.node.0 as usize];
                match node.note_text().ok().flatten().as_deref() {
                    Some(b"PrintLike") if format_captured => return false,
                    Some(b"Free") if first_fixed_captured != Some(false) => return false,
                    _ => {},
                }
                *index = note;
                note += 1;
            }
            true
        });
        let error = |e: jai_codetree::CodeTreeError| SessionError::Entry(e.to_string());
        tree.set_child_edges(root, edges).map_err(error)?;
        tree.nodes[root.0 as usize].procedure_argument_count = next;
        tree.extract_subgraph(root).map(Some).map_err(error)
    }

    fn project_authored(
        &mut self,
        def: DefId,
        is_header: bool,
    ) -> Result<Option<CodeTree>, SessionError> {
        let decl = self.defs[def];
        let unit = decl.file;
        let file = self.files[unit].file;
        let source = &self.sources[file.0 as usize];
        let scope = ScopeRef {
            source: UnitId(unit.to_u32()).into(),
            file,
            scope: decl.scope.to_u32(),
        };
        let context = jai_codetree::CodeSyntaxContextId(jai_ir::ROOT_SYNTAX_CONTEXT.to_u32());
        let backing = self
            .guest_code
            .sources
            .entry(file)
            .or_insert_with(|| Arc::clone(&source.bytes).into())
            .clone();
        let Some(mut tree) = jai_codetree::admitted_declaration_tree(
            scope,
            backing,
            source.outline_ir(),
            decl.authored.expect("authored event"),
            context,
            is_header,
        )
        .map_err(|e| SessionError::Entry(e.to_string()))?
        else {
            return Ok(None);
        };
        tree.source_name = Some(source.path.as_os_str().as_encoded_bytes().to_vec());
        Ok(Some(tree))
    }

    fn projection_error(&self, def: DefId) -> SessionError {
        let decl = self.defs[def];
        let source = self.source(decl.file);
        let position = source.lines().position(decl.span.start);
        SessionError::Entry(format!(
            "cannot present `{}` in a TYPECHECKED message (declared at {}:{}:{})",
            decl.name,
            source.path.display(),
            position.line + 1,
            position.column + 1
        ))
    }

    pub(crate) fn apply_guest_edit(
        &mut self,
        edit: jai_vm::machine::ProcedureBodyEdit,
    ) -> Result<(u16, FacetKey), SessionError> {
        let key = self
            .guest_code
            .issued
            .get(&edit.original().value_key())
            .copied()
            .ok_or_else(|| {
                SessionError::Entry("procedure body was not issued by this workspace".into())
            })?;
        let FacetKey::Body(proc, revision) = key else {
            unreachable!("issued body facet")
        };
        if self.proc_facet(proc) != key || revision == u16::MAX {
            return Err(SessionError::Entry(
                "the procedure body cannot be revised again from this revision".into(),
            ));
        }
        let previous = self
            .revision_fragment(proc, revision)
            .expect("issued revision");
        let procedure = self.procs[proc];
        let tree = edit.edited();
        let root = tree.root;
        let block = tree
            .node(root)
            .ok()
            .and_then(|n| n.child(CodeChildRole::ProcedureBodyBlock))
            .ok_or_else(|| SessionError::Entry("edited procedure lacks its body block".into()))?;
        let rendered = tree
            .render_generated(block, None)
            .map_err(|e| SessionError::Entry(e.to_string()))?;
        // Only the block is being submitted. Never publish the editable header
        // pointer as the recipient's identity, parameters, or calling convention.
        let ProcOrigin::Declaration(def) = procedure.origin else {
            unreachable!("issued authored body")
        };
        let mut successor = tree.clone();
        self.attach_recipient_header(def, &mut successor)?;
        let error = |e: jai_codetree::CodeTreeError| SessionError::Entry(e.to_string());
        let successor = successor.extract_subgraph(root).map_err(error)?;
        let root = successor.root;
        let pin = CodeTreeStore::new().publish(successor).map_err(error)?;
        let graph = CodeGraphImage::close(pin, |owner, version| {
            edit.original().graph().tree(owner, version).cloned()
        })
        .map_err(|e| SessionError::Entry(format!("edited procedure graph: {e:?}")))?;
        let (fragment, unit, diagnostics) = self
            .admit_generated_text(
                procedure.file,
                procedure.span,
                self.procedure_scope(procedure.origin, procedure.file),
                jai_ir::FragmentOrigin::BodyRevision {
                    previous,
                    site: NodeRef {
                        fragment: previous,
                        index: 0,
                    },
                },
                Some(jai_ir::DirectivePosition::Statement),
                rendered,
            )
            .map_err(SessionError::Entry)?;
        self.diags.extend(diagnostics);
        let (revision, facet) = self.apply_body_edit(key, unit, fragment)?;
        self.guest_code
            .revisions
            .insert(facet, (Arc::new(graph), root));
        Ok((revision, facet))
    }
}
