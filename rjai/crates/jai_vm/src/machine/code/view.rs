//! The execution world's one editable ordinary-memory view of each pinned revision.
//!
//! Layouts come from admitted canonical Compiler declarations. A closure is
//! allocated before any node edges are encoded, then published as one unit;
//! readers never observe a partly linked view. The private pin and allocation
//! identities, rather than editable metadata, retain each node's provenance.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jai_codetree::{
    CodeNodeId, CodeNodeKind, CodeRevisionIdentity, PublishedCodeTree, code_tree_roles,
    code_tree_schema,
};
use jai_jir::{CodeLiteralValuesPlan, CodeMember};
use jai_memory::Representation;
use jai_semantic_model::{
    AggregateDef, SemanticFingerprint, SemanticInputReceipt, SemanticStoresImage, TargetSpec, Type,
    TypeId,
};

use super::super::memory::StorageReference;
use super::super::{Fault, Image, Machine, OwnedCodeReference, Program};
use super::{Answer, CodeQuery, CodeTreeRuntime, CodeValue, OwnedCodeNode, member_answer};

/// An authenticated physical field, interpreted by the shared schema codec.
#[derive(Clone)]
pub(in crate::machine) struct CodeViewField {
    pub(super) name: String,
    pub(super) ty: TypeId,
    pub(super) offset: usize,
    pub(super) size: usize,
    pub(super) operation: CodeMember,
}

/// Canonical records can include private nominal types (e.g. nested flags).
/// Their identity cannot travel between owners, but the same owner can freeze
/// another executable after appending unrelated records.
#[derive(Clone)]
enum LayoutProof {
    Portable(SemanticFingerprint),
    Local(Arc<LocalLayout>),
}

/// The exact inputs of a non-portable Code record, not its entire source store.
/// The type receipt authenticates the owner and reachable nominal identities;
/// the physical definitions establish each consumed member shape, independent
/// of allocation or initializer changes.
struct LocalLayout {
    root: TypeId,
    target: SemanticFingerprint,
    types: SemanticInputReceipt,
    physical: Vec<Arc<AggregateDef>>,
}

impl LayoutProof {
    fn local(stores: &SemanticStoresImage, root: TypeId, target: &TargetSpec) -> Option<Self> {
        let mut pending = vec![root];
        let mut reached = BTreeSet::new();
        let mut physical = Vec::new();
        while let Some(ty) = pending.pop() {
            if !reached.insert(ty) {
                continue;
            }
            match stores.types().get(ty)? {
                Type::Aggregate { definition, .. } => {
                    let record = stores.aggregates().get(*definition)?;
                    pending.extend(record.source_content_type_dependencies().ok()?);
                    physical.push(Arc::clone(record));
                },
                // The view owns list storage as well as the inline descriptor.
                // Pointer pointees, in contrast, need only nominal identity here;
                // each referenced node's layout is checked at its own pin.
                Type::ArrayView { element }
                | Type::ResizableArray { element }
                | Type::FixedArray { element, .. }
                | Type::Distinct {
                    underlying: element,
                    ..
                } => pending.push(*element),
                _ => {},
            }
        }
        let types = stores
            .image_records()
            .selected_nominal_types(reached)
            .ok()?;
        Some(Self::Local(Arc::new(LocalLayout {
            root,
            target: target.stable_fingerprint(),
            types,
            physical,
        })))
    }

    fn agrees(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Portable(a), Self::Portable(b)) => a == b,
            (Self::Local(a), Self::Local(b)) => {
                a.root == b.root
                    && a.target == b.target
                    && a.types.same_committed_inputs(&b.types)
                    && a.physical.len() == b.physical.len()
                    && a.physical
                        .iter()
                        .zip(&b.physical)
                        .all(|(a, b)| a.same_member_shape(b))
            },
            _ => false,
        }
    }
}

/// One canonical node record's admitted layout in the requesting image.
#[derive(Clone)]
pub(in crate::machine) struct CodeViewRecord {
    proof: LayoutProof,
    pub(super) size: u64,
    pub(super) align: u64,
    pub(super) fields: Vec<CodeViewField>,
}

/// Canonical records available in one image. Semantic IDs are local to that
/// image; stable layout fingerprints authenticate reuse across imported images.
#[derive(Clone)]
pub(in crate::machine) struct CodeViewLayout {
    records: BTreeMap<Option<String>, CodeViewRecord>,
}

/// The enclosing ImageLayouts pins the frozen record selection. Distinct
/// demand manifests over those records can admit different canonical types.
pub(in crate::machine) struct CachedCodeLayout {
    target: TargetSpec,
    types: BTreeSet<TypeId>,
    layout: Arc<CodeViewLayout>,
}

/// Published view custody. All node records and their auxiliary strings/lists
/// live in the same execution-world memory domain as ordinary program memory.
pub(in crate::machine) struct CodeNodeView {
    // Checked provider headers may be reused by many events of one workspace.
    // A view must not keep its own delivery scope alive.
    borrower: Option<std::sync::Weak<super::super::WorkspaceMessages>>,
    pub(in crate::machine) pin: PublishedCodeTree,
    pub(in crate::machine) source: OwnedCodeReference,
    pub(in crate::machine) layout: Arc<CodeViewLayout>,
    pub(in crate::machine) nodes: Vec<StorageReference>,
    pub(in crate::machine) load: Option<StorageReference>,
    /// Original installed capture descriptors, never editable node bytes.
    pub(super) descriptors: Option<Arc<[crate::TypeInfoHandle]>>,
}

impl CodeViewLayout {
    pub(super) fn record(&self, kind: &CodeNodeKind) -> Result<&CodeViewRecord, Fault> {
        let key = kind.schema_kind();
        if let Some(record) = self.records.get(&key) {
            return Ok(record);
        }
        if code_tree_schema::NODE_TYPES
            .iter()
            .any(|node| node.kind == key.as_deref() && !node.base)
        {
            return Err(Fault::new(format!(
                "canonical Compiler record for {kind:?} is absent from the admitted image"
            )));
        }
        self.records
            .get(&None)
            .ok_or_else(|| Fault::new("the admitted image has no canonical Code_Node layout"))
    }

    pub(super) fn base(&self) -> Result<&CodeViewRecord, Fault> {
        self.records
            .get(&None)
            .ok_or_else(|| Fault::new("the admitted image has no canonical Code_Node layout"))
    }

    fn authenticates(&self, existing: &Self, pin: &PublishedCodeTree) -> bool {
        // All nodes of a public kind use one canonical record.
        let mut checked = [false; u8::MAX as usize + 1];
        pin.tree().nodes.iter().all(|node| {
            let tag = node.kind.jai_code_node_kind_value() as usize;
            if std::mem::replace(&mut checked[tag], true) {
                return true;
            }
            match (self.record(&node.kind), existing.record(&node.kind)) {
                (Ok(record), Ok(other)) => record.proof.agrees(&other.proof),
                _ => false,
            }
        })
    }
}

impl Machine {
    /// # Safety
    /// The kind is an initialized leaf in a live canonical Compiler record.
    pub(super) unsafe fn read_code_kind(
        &self,
        layout: &CodeViewLayout,
        pointer: &super::super::exec::ResolvedPlace,
    ) -> Result<(CodeNodeKind, Option<OwnedCodeReference>), Fault> {
        let field = layout
            .base()?
            .fields
            .iter()
            .find(|field| field.operation == CodeMember::NodeKind)
            .ok_or_else(|| Fault::new("canonical Code_Node has no kind field"))?;
        let bytes = pointer
            .clone()
            .offset(field.offset as i128)?
            .read(&self.memory, field.size)?;
        // SAFETY: only the caller-proved kind leaf is read, not record padding.
        let tag = unsafe {
            super::fields::FieldValue {
                ty: field.ty,
                value: bytes,
            }
            .integer()?
        };
        let tag =
            u8::try_from(tag).map_err(|_| Fault::new("Code_Node kind exceeds its tag width"))?;
        let source = self.code_view_reference(pointer.address())?;
        if let Some(issued) = &source {
            let reader = CodeTreeRuntime::from_graph(issued.captured().graph());
            let original = reader
                .node(issued.value())
                .map_err(|error| Fault::new(format!("invalid retained Code node: {error}")))?;
            if original.kind.jai_code_node_kind_value() == tag {
                return Ok((original.kind.clone(), source));
            }
        }
        let kind = jai_codetree::JaiCodeNodeKindTag::from_value(tag)
            .and_then(jai_codetree::JaiCodeNodeKindTag::into_code_node_kind)
            .ok_or_else(|| Fault::new(format!("Code_Node has invalid kind value {tag}")))?;
        Ok((kind, source))
    }
    /// Prepare all node references in one message with one view admission per
    /// revision. The map is reply-local preparation, not another graph store.
    pub(in crate::machine) fn code_reply_views(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        answer: Answer,
    ) -> Result<Answer, Fault> {
        self.code_reply_views_inner(image, program, answer, &mut BTreeMap::new())
    }

    fn code_reply_views_inner(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        answer: Answer,
        admitted: &mut BTreeMap<CodeRevisionIdentity, Arc<CodeNodeView>>,
    ) -> Result<Answer, Fault> {
        Ok(match answer {
            Answer::CodeReference(source) if matches!(source.value(), CodeValue::Node(_)) => {
                let value = source.value();
                let pin = source
                    .captured()
                    .graph()
                    .tree(value.owner().into(), value.node().version)
                    .ok_or_else(|| Fault::new("Code reply lost its selected pin"))?;
                let revision = pin.revision_identity();
                if !admitted.contains_key(&revision) {
                    self.materialize_code_view(image, program, source.clone(), None, None)?;
                    let values = self.code_values();
                    for pin in source.captured().graph().pins() {
                        let view = values
                            .views
                            .get(&pin.revision_identity())
                            .expect("Code admission published the whole closure");
                        admitted.insert(pin.revision_identity(), Arc::clone(view));
                    }
                }
                let view = &admitted[&revision];
                if !view.pin.same_revision(pin) {
                    return Err(Fault::new("Code reply revision changed its exact pin"));
                }
                let pointer = view
                    .nodes
                    .get(value.node().node.0 as usize)
                    .ok_or_else(|| Fault::new("Code reply has no allocated node"))?;
                Answer::Pointer(pointer.clone())
            },
            Answer::List(items) => Answer::List(
                items
                    .into_iter()
                    .map(|item| self.code_reply_views_inner(image, program, item, admitted))
                    .collect::<Result<_, _>>()?,
            ),
            Answer::Record(fields) => Answer::Record(
                fields
                    .into_iter()
                    .map(|(name, value)| {
                        Ok((
                            name,
                            self.code_reply_views_inner(image, program, value, admitted)?,
                        ))
                    })
                    .collect::<Result<_, Fault>>()?,
            ),
            other => other,
        })
    }

    /// Queries whose semantics are the current public record, with no
    /// publication or source-service authority.
    ///
    /// # Safety
    /// Foreign node records and active typed fields remain initialized and
    /// synchronized for this synchronous Compiler ABI operation.
    pub(in crate::machine) unsafe fn encode_code_pointer_query(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        operand: Representation<super::super::ReferenceInterpretation>,
        query: &CodeQuery,
        results: &[TypeId],
    ) -> Result<Vec<Representation<super::super::ReferenceInterpretation>>, Fault> {
        let pointer = super::super::exec::ResolvedPlace::from_pointer(&operand)?;
        let layout = self.code_view_layout(image)?;
        let base = layout
            .records
            .get(&None)
            .expect("admitted Code layouts retain their base");
        // SAFETY: this operation owns the synchronous record custody.
        let (kind, source) = unsafe { self.read_code_kind(&layout, &pointer)? };
        match query {
            CodeQuery::Cast(expected) => {
                if !kind.can_cast_to(expected) {
                    return Err(Fault::new(format!(
                        "invalid node cast: {}",
                        crate::code_tree::kind_mismatch(expected, &kind),
                    )));
                }
                if results.len() != 1 || self.size_of(image, results[0])? != 8 {
                    return Err(Fault::new("a Code_Node cast requires one pointer result"));
                }
                Ok(vec![operand])
            },
            CodeQuery::Location => {
                let field = base
                    .fields
                    .iter()
                    .find(|field| matches!(field.operation, CodeMember::NodeSource(_)))
                    .ok_or_else(|| Fault::new("canonical Code_Node has no location field"))?;
                let location = super::fields::FieldValue {
                    ty: field.ty,
                    value: pointer
                        .clone()
                        .offset(field.offset as i128)?
                        .read(&self.memory, field.size)?,
                };
                let mut coordinate = |name: &str| -> Result<i128, Fault> {
                    let value = location.field(self, image, name)?;
                    // SAFETY: a selected coordinate is an initialized integer leaf.
                    unsafe { value.integer() }.map(i128::from)
                };
                let line = coordinate("l0")?;
                let character = coordinate("c0")?;
                let filename = if let Some(source) = source {
                    CodeTreeRuntime::from_graph(source.captured().graph())
                        .source_filename(source.value(), source.source_name.as_deref())
                        .map_err(|error| {
                            Fault::new(format!("Code source location failed: {error}"))
                        })?
                } else {
                    Vec::new()
                };
                self.encode_code_answers(
                    image,
                    program,
                    vec![super::record([
                        ("fully_pathed_filename", Answer::Text(filename)),
                        ("line_number", Answer::Int(line)),
                        ("character_number", Answer::Int(character)),
                    ])],
                    results,
                )
            },
            CodeQuery::DeclarationNotes => {
                if !matches!(
                    kind,
                    CodeNodeKind::Declaration | CodeNodeKind::CompoundDeclaration
                ) {
                    return Err(Fault::new(
                        "Code declaration notes require a declaration node",
                    ));
                }
                let record = layout.record(&kind)?;
                let field = record
                    .fields
                    .iter()
                    .find(|field| field.operation == CodeMember::DeclarationNotes)
                    .ok_or_else(|| Fault::new("canonical Code declaration has no notes field"))?;
                let encoded = super::fields::FieldValue {
                    ty: field.ty,
                    value: pointer
                        .offset(field.offset as i128)?
                        .read(&self.memory, field.size)?,
                };
                let mut notes = Vec::new();
                // SAFETY: the active notes descriptor and value records obey the caller's ABI.
                for note in unsafe { encoded.elements(self, image)? } {
                    // SAFETY: the canonical compound declaration stores live
                    // pointers; other declaration notes are ordinary values.
                    let indirect = unsafe { note.pointee(self, image)? };
                    let note = indirect.as_ref().unwrap_or(&note);
                    let text = note.field(self, image, "text")?;
                    // SAFETY: text is the note's initialized string descriptor.
                    notes.push(unsafe { text.text(self, image)? });
                }
                self.encode_code_answers(image, program, vec![super::notes(notes)], results)
            },
            CodeQuery::GetNodes | CodeQuery::ToString | CodeQuery::NodeToString => Err(Fault::new(
                "this Code operation requires a snapshot or structured syntax capture",
            )),
        }
    }

    /// Materialize once for a whole compiler reply; each subnode then uses
    /// its existing storage, not another schema/closure walk.
    pub(in crate::machine) fn code_view_answers(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        reference: OwnedCodeReference,
        mut answers: Vec<Answer>,
        checked: Option<&super::super::CheckedView>,
    ) -> Result<Vec<Answer>, Fault> {
        self.materialize_code_view(image, program, reference.clone(), checked, None)?;
        let graph = reference.captured().graph();
        let values = self.code_values();
        let mut pointers = BTreeMap::new();
        for pin in graph.pins() {
            let view = values
                .views
                .get(&pin.revision_identity())
                .expect("materialization published the complete closure");
            pointers.insert(pin.revision_identity(), view.nodes.as_slice());
        }
        for answer in &mut answers {
            view_answer(answer, graph, &pointers)?;
        }
        Ok(answers)
    }

    fn code_literal_view_plan(
        &mut self,
        image: &Image<'_>,
        literal: TypeId,
    ) -> Result<CodeLiteralValuesPlan, Fault> {
        let values_ty = self.code_view_field_type(image, literal, "values")?;
        let info_ty = self.code_view_field_type(image, values_ty, "struct_literal_info")?;
        let array_info_ty = self.code_view_field_type(image, values_ty, "array_literal_info")?;
        let arguments_ty = self.code_view_field_type(image, info_ty, "arguments")?;
        let array_members = self.code_view_field_type(image, array_info_ty, "array_members")?;
        let element = |ty| match super::super::decode::resolved(image, ty) {
            Some(Type::ArrayView { element } | Type::ResizableArray { element }) => Some(*element),
            _ => None,
        };
        let argument_ty = element(arguments_ty)
            .filter(|element_ty| Some(*element_ty) == element(array_members))
            .ok_or_else(|| {
                Fault::new("canonical literal lists have incompatible element layouts")
            })?;
        Ok(CodeLiteralValuesPlan {
            values_ty,
            info_ty,
            array_info_ty,
            argument_ty,
            arguments_ty,
        })
    }

    fn code_view_field_type(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        name: &str,
    ) -> Result<TypeId, Fault> {
        self.named_fields(image, ty)?
            .into_iter()
            .find(|(candidate, ..)| candidate == name)
            .and_then(|(_, _, ty)| ty)
            .ok_or_else(|| Fault::new(format!("canonical Code record has no typed field {name}")))
    }

    fn code_view_record(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        kind: Option<&CodeNodeKind>,
    ) -> Result<CodeViewRecord, Fault> {
        let (size, align, proof) = {
            let mut layouts = self.layouts(image);
            let id = layouts
                .layout_of(image.types, image.aggregates, ty, image.target)
                .map_err(Fault::layout)?;
            let layout = layouts
                .get(id)
                .ok_or_else(|| Fault::new("Code layout disappeared"))?;
            // A physical record can contain a descriptor whose semantic type
            // names other Code records kept only as nominals in this image.
            let proof = match image.semantic {
                Some(semantic) => {
                    layouts.stable_fingerprint_for_image(id, semantic.source_stores())
                },
                None => layouts.stable_fingerprint(id, image.types, image.aggregates),
            }
            .map(LayoutProof::Portable)
            .or_else(|| {
                image
                    .semantic
                    .filter(|semantic| {
                        std::ptr::eq(semantic.types(), image.types)
                            && std::ptr::eq(semantic.aggregates(), image.aggregates)
                    })
                    .and_then(|semantic| {
                        LayoutProof::local(semantic.source_stores(), ty, image.target)
                    })
            })
            .ok_or_else(|| {
                Fault::new(
                    "canonical Code layout needs a stable identity or its original frozen image",
                )
            })?;
            (layout.size, layout.align, proof)
        };
        let schema_kind = kind.and_then(CodeNodeKind::schema_kind);
        let mut fields = Vec::new();
        for (name, offset, field_ty) in self.named_fields(image, ty)? {
            let field_ty = field_ty.ok_or_else(|| Fault::new("Code field has no semantic type"))?;
            if let Some(Type::Aggregate { definition, .. }) =
                super::super::decode::resolved(image, field_ty)
                && image
                    .aggregates
                    .get(*definition)
                    .is_some_and(|record| record.code_node_base)
            {
                let base = self.code_view_record(image, field_ty, None)?;
                fields.extend(base.fields.into_iter().map(|mut field| {
                    field.offset += offset;
                    field
                }));
                continue;
            }
            let field =
                code_tree_schema::field(&name, schema_kind.as_deref()).ok_or_else(|| {
                    Fault::new(format!(
                        "canonical Code field {schema_kind:?}.{name} has no physical codec"
                    ))
                })?;
            let literal = match field.operation {
                code_tree_schema::FieldOperation::LiteralValues
                | code_tree_schema::FieldOperation::LiteralValueFlags => {
                    Some(self.code_literal_view_plan(image, ty)?)
                },
                _ => None,
            };
            let role = schema_kind
                .as_deref()
                .and_then(|kind| code_tree_roles::role(kind, &name));
            let operation = CodeMember::from_schema(field.operation, kind, role, || literal)
                .ok_or_else(|| Fault::new(format!("canonical Code field {name} has no codec")))?;
            fields.push(CodeViewField {
                name,
                ty: field_ty,
                offset,
                size: self.size_of(image, field_ty)? as usize,
                operation,
            });
        }
        Ok(CodeViewRecord {
            proof,
            size,
            align,
            fields,
        })
    }

    /// Only declaration-installed schema flags admit a record. A matching
    /// spelling or a caller-supplied TypeId cannot manufacture that authority.
    pub(super) fn code_view_layout(
        &mut self,
        image: &Image<'_>,
    ) -> Result<Arc<CodeViewLayout>, Fault> {
        if let Some(semantic) = image.semantic
            && let super::super::LayoutLoan::Frozen(owner) = self.layouts(image)
            && let Some(cache) = &owner.code
            && cache.target == *image.target
            && &cache.types == semantic.demand_manifest().code_layout_types()
        {
            return Ok(Arc::clone(&cache.layout));
        }
        // Do not hold the world layout lock across nested field/layout queries.
        let candidates: Vec<_> = if let Some(semantic) = image.semantic {
            semantic
                .demand_manifest()
                .code_layout_types()
                .iter()
                .map(|&ty| {
                    let Some(Type::Aggregate { definition, .. }) = semantic.get_type(ty) else {
                        return Err(Fault::new("the selected Code layout is not an aggregate"));
                    };
                    let record = semantic.get_aggregate(*definition).ok_or_else(|| {
                        Fault::new("the selected Code layout has no concrete aggregate")
                    })?;
                    Ok((ty, record.code_node_kind.clone()))
                })
                .collect::<Result<_, Fault>>()?
        } else {
            // Bare machine fixtures do not have an executable demand manifest.
            image
                .types
                .iter()
                .filter_map(|(ty, value)| {
                    let Type::Aggregate { definition, .. } = value else {
                        return None;
                    };
                    let record = image.aggregates.get(*definition)?;
                    (record.code_node_base || record.code_node_kind.is_some())
                        .then(|| (ty, record.code_node_kind.clone()))
                })
                .collect()
        };
        let mut records: BTreeMap<Option<String>, CodeViewRecord> = BTreeMap::new();
        for (ty, kind) in candidates {
            let record = self.code_view_record(image, ty, kind.as_ref())?;
            let key = kind.as_ref().and_then(CodeNodeKind::schema_kind);
            if let Some(existing) = records.get(&key) {
                if !existing.proof.agrees(&record.proof) {
                    return Err(Fault::new(format!(
                        "the admitted image contains incompatible canonical Code layouts for {key:?}"
                    )));
                }
            } else {
                records.insert(key, record);
            }
        }
        if !records.contains_key(&None) {
            return Err(Fault::new(
                "Code-node materialization requires the canonical Compiler schema",
            ));
        }
        let layout = Arc::new(CodeViewLayout { records });
        if let Some(semantic) = image.semantic
            && let super::super::LayoutLoan::Frozen(mut owner) = self.layouts(image)
        {
            owner.code = Some(CachedCodeLayout {
                target: *image.target,
                types: semantic.demand_manifest().code_layout_types().clone(),
                layout: Arc::clone(&layout),
            });
        }
        Ok(layout)
    }

    /// Build and atomically publish missing revisions of an already pinned
    /// closure. Construction is serialized by the existing world Code owner;
    /// no source-store or execution-service query participates in node reads.
    pub(in crate::machine) fn code_node_view(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        reference: OwnedCodeReference,
    ) -> Result<Arc<CodeNodeView>, Fault> {
        self.materialize_code_view(image, program, reference, None, None)
    }

    pub(in crate::machine) fn materialize_code_view(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        reference: OwnedCodeReference,
        checked: Option<&super::super::CheckedView>,
        // A captured root may have checked descriptors too; only a
        // session delivery borrows its views from the workspace.
        storage: Option<&Arc<super::super::WorkspaceMessages>>,
    ) -> Result<Arc<CodeNodeView>, Fault> {
        let construction = Arc::clone(&self.code_values().view_construction);
        let _construction = construction
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let layout = self.code_view_layout(image)?;
        let graph = reference.captured().graph();
        let selected = graph
            .tree(
                reference.value().owner().into(),
                reference.value().node().version,
            )
            .ok_or_else(|| Fault::new("a pinned Code value lost its selected revision"))?
            .revision_identity();
        let mut existing = Vec::new();
        let mut missing = Vec::new();
        {
            let values = self.code_values();
            for pin in graph.pins() {
                if let Some(view) = values.views.get(&pin.revision_identity()) {
                    if !view.pin.same_revision(pin) || !layout.authenticates(&view.layout, pin) {
                        return Err(Fault::new(
                            "a Code revision was requested with incompatible published pins or canonical layout",
                        ));
                    }
                    if let Some(owner) = &view.borrower
                        && !storage.is_some_and(|scope| owner.ptr_eq(&Arc::downgrade(scope)))
                    {
                        return Err(Fault::new(
                            "checked Code revision crossed its delivery scope",
                        ));
                    }
                    existing.push(Arc::clone(view));
                } else {
                    if pin.descriptor_capture.is_some()
                        && (checked.is_none() || !pin.same_revision(graph.primary()))
                    {
                        return Err(Fault::new(
                            "a captured root must be observed before publishing its view",
                        ));
                    }
                    missing.push(pin.clone());
                }
            }
            if missing.is_empty() {
                return values.views.get(&selected).cloned().ok_or_else(|| {
                    Fault::new("the selected Code revision has no materialized view")
                });
            }
        }

        // Envelope rollback must not own published views. Keep a
        // separate transaction until every record and edge has been encoded.
        let mut installed = Vec::new();
        let mut seen = jai_base::HashSet::default();
        let ((pending, mut loads), allocations) = self.with_allocation_rollback("Code view", |machine| {
            let mut pending = Vec::new();
            for pin in missing {
                let mut nodes = Vec::with_capacity(pin.tree().nodes.len());
                for node in &pin.tree().nodes {
                    let record = layout.record(&node.kind)?;
                    let allocation =
                        machine.allocate_reply_storage(record.size.max(1), record.align)?;
                    nodes.push(allocation.reference);
                }
                pending.push((pin, nodes));
            }
            // Node IDs already index each revision's allocation vector. Retain
            // existing views across encoding, not the registry lock.
            let mut pointers = BTreeMap::new();
            for view in &existing {
                pointers.insert(view.pin.revision_identity(), view.nodes.as_slice());
            }
            for (pin, nodes) in &pending {
                pointers.insert(pin.revision_identity(), nodes.as_slice());
            }
            let runtime = CodeTreeRuntime::from_graph(graph);
            let mut loads = BTreeMap::new();
            for (pin, nodes) in &pending {
                let (descriptors, source) = if pin.same_revision(graph.primary()) {
                    (
                        checked.map(|view| &view.descriptors),
                        checked.and_then(|view| view.load.as_ref()),
                    )
                } else if let Some((descriptors, load)) =
                    checked.and_then(|view| view.providers.get(&pin.owner()))
                {
                    (Some(descriptors), Some(load))
                } else {
                    (None, None)
                };
                let file = if let (Some(source), Some(view)) = (source, checked) {
                    let tree = pin.tree();
                    let filename = tree
                        .source_name
                        .as_deref()
                        .ok_or_else(|| Fault::new("TYPECHECKED source is missing its filename"))?;
                    if !matches!(&tree.nodes[tree.root.0 as usize].source, jai_codetree::CodeSyntaxSource::Authored {location, ..}
                            if location.owner == source.unit.into() && location.file == source.file)
                    {
                        return Err(Fault::new(
                            "TYPECHECKED source does not own the issued graph",
                        ));
                    }
                    Some(&*loads.entry(pin.revision_identity()).or_insert(
                        machine.place_checked_load(image, program, view.workspace, source, filename)?,
                    ))
                } else {
                    None
                };
                for (index, pointer) in nodes.iter().enumerate() {
                    let node = &pin.tree().nodes[index];
                    let record = layout.record(&node.kind)?;
                    let value = CodeValue::Node(OwnedCodeNode {
                        owner: pin.owner().into(),
                        handle: jai_codetree::CodeNodeHandle {
                            version: pin.version(),
                            node: CodeNodeId(index as u32),
                        },
                    });
                    let mut bytes = Representation::zeroed(record.size as usize)
                        .map_err(|error| Fault::new(error.to_string()))?;
                    for field in &record.fields {
                        // The producer's projection retains reflection authority.
                        // Never re-resolve its local ID in the caller's image.
                        // The descriptor of a type definition belongs to .info,
                        // not to the inherited expression-type slot.
                        if matches!(field.operation, CodeMember::NodeType | CodeMember::TypeInstantiationResult)
                            && !(node.kind == CodeNodeKind::Type && field.name == "type")
                            && let Some(ty) = descriptors.and_then(|types| types.get(&node.id))
                        {
                            if pin.descriptor_capture.is_some()
                                && pin.same_revision(graph.primary())
                                && (node.id == pin.root
                                    || pin.descriptor_capture
                                        == Some(jai_codetree::CodeDescriptorCapture::DefinitionProcedure))
                                && let Some(super::super::ReferenceInterpretation::Reflection(record)) =
                                    machine.reference_at(ty.representation(), 0)?
                                && let Some(info) = record.handle().local_record()
                                && seen.insert((info.source.ty.owner(), record.handle().id()))
                            {
                                installed.push(record.handle().clone());
                            }
                            drop(
                                bytes
                                    .replace(
                                        field.offset..field.offset + field.size,
                                        ty.representation(),
                                        0..field.size,
                                    )
                                    .map_err(|error| Fault::new(error.to_string()))?,
                            );
                            continue;
                        }
                        let mut answer = member_answer(&runtime, value, field.operation, file)
                            .map_err(|error| {
                                Fault::new(format!("Code field {}: {error}", field.name))
                            })?;
                        view_answer(&mut answer, graph, &pointers)?;
                        machine.encode_answer_field(
                            image,
                            program,
                            field.ty,
                            answer,
                            super::super::marshal::AnswerSlot::whole(&mut bytes)
                                .field(field.offset, field.size)?,
                        )?;
                    }
                    machine.memory.domain().write_reference(pointer, &bytes)?;
                }
            }
            Ok((pending, loads))
        })?;
        // The construction lock still excludes other publishers. Commit only
        // new pins and their allocation log, not providers found in the cache.
        if let Some(owner) = storage {
            owner.retain(
                &self.world,
                allocations,
                pending.iter().map(|(pin, _)| pin.revision_identity()),
            );
        }
        let mut descriptors = (!installed.is_empty()).then(|| Arc::from(installed));
        let mut values = self.code_values();
        for (pin, nodes) in pending {
            let identity = pin.revision_identity();
            let view = Arc::new(CodeNodeView {
                borrower: storage.map(Arc::downgrade),
                descriptors: if pin.same_revision(graph.primary()) {
                    descriptors.take()
                } else {
                    None
                },
                load: loads.remove(&identity),
                pin,
                source: reference.clone(),
                layout: layout.clone(),
                nodes,
            });
            for (index, pointer) in view.nodes.iter().enumerate() {
                values
                    .node_views
                    .insert(pointer.address(), (identity, CodeNodeId(index as u32)));
            }
            values.views.insert(identity, view);
        }
        values
            .views
            .get(&selected)
            .cloned()
            .ok_or_else(|| Fault::new("the selected Code revision was not published"))
    }
}

impl Machine {
    /// Export a node as real storage, retaining its source independently of
    /// the creator's live Compiler service.
    pub(in crate::machine) fn encode_code_node_reference(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        reference: OwnedCodeReference,
        out: &mut Representation<super::super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let node = reference.value().node().node;
        let view = self.code_node_view(image, program, reference)?;
        let pointer = view
            .nodes
            .get(node.0 as usize)
            .ok_or_else(|| Fault::new("Code view has no selected node"))?;
        let encoded = pointer.pointer_representation();
        drop(
            out.replace(0..8, &encoded, 0..8)
                .map_err(|error| Fault::new(error.to_string()))?,
        );
        Ok(())
    }

    /// The issued node at an exact live view allocation, if present. Reuse of
    /// a freed numerical address cannot recover its old provenance.
    pub(in crate::machine) fn code_view_reference(
        &self,
        address: u64,
    ) -> Result<Option<OwnedCodeReference>, Fault> {
        let values = self.code_values();
        let Some((revision, node)) = values.node_views.get(&address) else {
            return Ok(None);
        };
        let view = values
            .views
            .get(revision)
            .expect("published node addresses retain their owning view");
        let pointer = &view.nodes[node.0 as usize];
        let Some(live) = self.memory.storage_reference(address) else {
            return Err(Fault::new("an exported Code node allocation was retired"));
        };
        if !live.same_allocation(pointer) {
            // A new live allocation at this address carries no issued syntax
            // origin. Its pointer still undergoes ordinary memory validation.
            return Ok(None);
        }
        if live.address() != pointer.address() {
            return Err(Fault::new(
                "a Code node pointer does not name its issued record root",
            ));
        }
        let captured = view
            .source
            .captured()
            .for_node(OwnedCodeNode {
                owner: view.pin.owner().into(),
                handle: view.pin.tree().handle(*node),
            })
            .map_err(|error| Fault::new(format!("Code view lost its pinned source: {error:?}")))?;
        Ok(Some(OwnedCodeReference::from_pin(
            captured,
            view.source.source_name.as_deref(),
        )))
    }
}

/// Replace every graph edge, including nested argument and literal payload
/// edges, with the already allocated ordinary-memory pointer.
fn view_answer(
    answer: &mut Answer,
    graph: &jai_codetree::CodeGraphImage,
    pointers: &BTreeMap<CodeRevisionIdentity, &[StorageReference]>,
) -> Result<(), Fault> {
    match answer {
        Answer::Code(Some(value)) => {
            let handle = value.node();
            let pin = graph
                .tree(value.owner().into(), handle.version)
                .ok_or_else(|| Fault::new("Code field points outside its authenticated closure"))?;
            let pointer = pointers
                .get(&pin.revision_identity())
                .and_then(|nodes| nodes.get(handle.node.0 as usize))
                .ok_or_else(|| Fault::new("Code field has no allocated target"))?;
            *answer = Answer::Pointer(pointer.clone());
        },
        Answer::List(items) => {
            for item in items {
                view_answer(item, graph, pointers)?;
            }
        },
        Answer::Record(fields) => {
            for (_, value) in fields {
                view_answer(value, graph, pointers)?;
            }
        },
        _ => {},
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn private_layout_rejects_another_owner_or_changed_descriptor_element() {
    use jai_semantic_model::{AggregateKey, AggregateKind, PrimitiveType, SemanticStoreOwner};

    let mut stores = SemanticStoreOwner::new().snapshot().builder();
    let id = stores.aggregates.declare(AggregateKey {
        kind: AggregateKind::Enum,
        qualified_name: "Field".into(),
        source_fingerprint: 1,
    });
    let byte = stores.types.intern(Type::Primitive(PrimitiveType::U8));
    let word = stores.types.intern(Type::Primitive(PrimitiveType::U32));
    stores.aggregates.get_mut(id).unwrap().underlying = Some(byte);
    let element = stores.types.intern(Type::Aggregate {
        definition: id,
        arguments: vec![],
    });
    let list = stores.types.intern(Type::ArrayView { element });
    let proof = |image: &SemanticStoresImage| {
        LayoutProof::local(image, list, &TargetSpec::linux_x86_64()).unwrap()
    };
    let initial = stores.snapshot();
    let original = proof(&initial);
    assert!(!original.agrees(&proof(&initial.builder().snapshot())));
    // Re-freeze the same selected shape in a distinct record allocation.
    stores.aggregates.get_mut(id).unwrap().underlying = Some(byte);
    let equivalent = stores.snapshot();
    assert!(!Arc::ptr_eq(
        initial.aggregates().get(id).unwrap(),
        equivalent.aggregates().get(id).unwrap(),
    ));
    assert!(original.agrees(&proof(&equivalent)));
    stores.aggregates.get_mut(id).unwrap().underlying = Some(word);
    assert!(!original.agrees(&proof(&stores.snapshot())));
}
