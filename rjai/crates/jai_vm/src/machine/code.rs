//! Immutable Code snapshots and their world-owned editable node views.
//!
//! Opaque Code words retain authenticated graph pins. Node pointers address
//! ordinary memory; recapture validates that memory before the existing
//! Compiler service publishes a successor.

use std::sync::Arc;

use jai_codetree::{CodeNodeKind, CodeRevisionIdentity};
use jai_jir::{CodeMember, CodeNodeSourceField};
use jai_semantic_model::TypeId;

use super::marshal::{Answer, record};
use super::{Fault, Image, Machine, Program};
use crate::{CodeCells, CodeTreeRuntime, CodeTreeRuntimeError, CodeValue, OwnedCodeNode};

mod capture;
mod fields;
pub(in crate::machine) mod view;

pub(super) type CastSources =
    jai_base::HashMap<jai_semantic_model::SemanticTypeReference, CodeRevisionIdentity>;

/// A view is world-lived, but its type grant belongs only to activations
/// that actually read it. Index child records only on descriptor casts.
#[derive(Default)]
pub(super) struct ObservedTypes {
    roots: jai_base::HashMap<CodeRevisionIdentity, Arc<[crate::TypeInfoHandle]>>,
    pending: Vec<CodeRevisionIdentity>,
    records: jai_base::HashMap<
        (
            jai_semantic_model::SemanticStoreOwnerId,
            jai_semantic_model::TypeInfoId,
        ),
        (CodeRevisionIdentity, usize),
    >,
    pub(super) casts: Option<Box<CastSources>>,
}

impl ObservedTypes {
    fn observe(&mut self, revision: CodeRevisionIdentity, roots: &Arc<[crate::TypeInfoHandle]>) {
        self.roots.entry(revision).or_insert_with(|| {
            self.pending.push(revision);
            Arc::clone(roots)
        });
    }

    fn select(&mut self) {
        for revision in self.pending.drain(..) {
            // Canonical placement can reuse a child of a larger graph. Start
            // only at installed descriptors, never at their graph's siblings.
            let mut work = Vec::new();
            for (index, root) in self.roots[&revision].iter().enumerate() {
                let Some(graph) = root.local_graph() else {
                    continue;
                };
                work.push(root.id());
                while let Some(id) = work.pop() {
                    let Some(info) = graph.get(id) else { continue };
                    self.records
                        .entry((info.source.ty.owner(), id))
                        .or_insert_with(|| {
                            work.extend(info.data.referenced_type_infos());
                            (revision, index)
                        });
                }
            }
        }
    }

    pub(super) fn resolve(
        &mut self,
        image: &Image<'_>,
        authority: &super::memory::TypeValueAuthority,
    ) -> Option<crate::TypeInfoHandle> {
        let source = authority.source();
        let handle = authority.reflection_handle()?;
        self.select();
        let (revision, index) = *self.records.get(&(source.ty.owner(), handle.id()))?;
        let graph = self.roots[&revision][index].local_graph()?;
        if source.target != *image.target
            || !handle.belongs_to(graph)
            || graph.get(handle.id())?.source != source
            || !graph
                .semantic_receipt(handle.id(), image.target)?
                .same_facts(authority.reflection_receipt()?)
        {
            return None;
        }
        self.casts
            .get_or_insert_with(Default::default)
            .insert(source.ty, revision);
        Some(handle)
    }
}

/// A compiler operation over Code or an editable node.
#[derive(Clone, Debug)]
pub(super) enum CodeOp {
    /// Publish the subtree as new code in the job's own store.
    GetCode {
        scope: super::decode::Slot,
    },
    Query(CodeQuery),
}

/// A compiler operation that only reads code trees.
#[derive(Clone, Debug)]
pub(super) enum CodeQuery {
    /// Results: the root node, then owned nodes in identity-deduplicated postorder.
    GetNodes,
    ToString,
    NodeToString,
    Location,
    Cast(CodeNodeKind),
    DeclarationNotes,
}

impl CodeOp {
    fn public_name(&self) -> &'static str {
        match self {
            Self::GetCode { .. } => "compiler_get_code",
            Self::Query(CodeQuery::GetNodes) => "compiler_get_nodes",
            Self::Query(CodeQuery::ToString | CodeQuery::NodeToString) => "code_to_string",
            Self::Query(CodeQuery::Location) => "make_location",
            Self::Query(CodeQuery::Cast(_)) => "Code_Node cast",
            Self::Query(CodeQuery::DeclarationNotes) => "Code_Node declaration notes",
        }
    }

    fn argument_name(&self) -> &'static str {
        match self {
            Self::GetCode { .. } => "code_to_copy_scope_from",
            Self::Query(CodeQuery::GetNodes | CodeQuery::ToString) => "code",
            Self::Query(
                CodeQuery::NodeToString
                | CodeQuery::Location
                | CodeQuery::Cast(_)
                | CodeQuery::DeclarationNotes,
            ) => "node",
        }
    }

    fn argument_type(&self) -> &'static str {
        match self {
            Self::GetCode { .. } | Self::Query(CodeQuery::GetNodes | CodeQuery::ToString) => "Code",
            Self::Query(
                CodeQuery::NodeToString
                | CodeQuery::Location
                | CodeQuery::Cast(_)
                | CodeQuery::DeclarationNotes,
            ) => "*Code_Node",
        }
    }
}

impl Machine {
    /// Recapture the mutable view without publishing it. Both the current
    /// generation of the record and its original node kind must be issued.
    pub(super) fn capture_procedure_edit(
        &mut self,
        image: &Image<'_>,
        operand: &jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<super::ProcedureBodyEdit, Fault> {
        let invalid = || {
            Fault::compiler_input(
                "compiler_modify_procedure requires an issued Code_Procedure_Body",
            )
        };
        let pointer = super::exec::ResolvedPlace::from_pointer(operand)?;
        let super::exec::ResolvedPlace::Storage(reference) = &pointer else {
            return Err(invalid());
        };
        let address = reference.address();
        if !reference.is_allocation_start()
            || self
                .memory
                .storage_reference(address)
                .is_none_or(|live| !live.same_allocation(reference))
        {
            return Err(invalid());
        }
        let original = self.code_view_reference(address)?.ok_or_else(invalid)?;
        let pin = original.captured();
        let handle = pin.value().node();
        let tree = pin
            .graph()
            .tree(pin.value().owner().into(), handle.version)
            .ok_or_else(invalid)?;
        if !tree
            .tree()
            .node(handle.node)
            .is_ok_and(|node| node.kind == CodeNodeKind::ProcedureBody)
        {
            return Err(invalid());
        }
        // SAFETY: this is an issued live root of the canonical Compiler ABI.
        // Edited child pointers are read synchronously under the same ABI
        // validity and synchronization contract as compiler_get_code.
        let edited = unsafe { self.capture_code_pointer(image, pointer, None)? };
        if !edited
            .node(edited.root)
            .is_ok_and(|node| node.kind == CodeNodeKind::ProcedureBody)
        {
            return Err(invalid());
        }
        Ok(super::ProcedureBodyEdit {
            original: pin.clone(),
            edited: std::sync::Arc::new(edited),
        })
    }

    pub(super) fn publish_code_syntax(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        tree: jai_codetree::CodeTree,
        results: &[TypeId],
    ) -> Result<Vec<jai_memory::Representation<super::ReferenceInterpretation>>, Fault> {
        if results.len() != 1 || self.size_of(image, results[0])? != 8 {
            return Err(Fault::new("compiler_get_code requires one Code result"));
        }
        let pin = program.publish_code(tree)?;
        let reference = super::OwnedCodeReference::from_pin(pin, program.source_name());
        let mut out =
            jai_memory::Representation::zeroed(8).map_err(|error| Fault::new(error.to_string()))?;
        self.encode_code_reference(reference, &mut out)?;
        Ok(vec![out])
    }

    /// The exact revision retained by a suspended first read. A string
    /// dependency or a user workspace wait cannot manufacture this request.
    pub fn pending_code_root(&self, run: &super::Run) -> Option<jai_codetree::PublishedCodeTree> {
        let resident = self.resident_run(run).ok()?;
        Some(
            resident
                .core()
                .code_wait
                .as_ref()?
                .captured()
                .graph()
                .primary()
                .clone(),
        )
    }

    /// Complete a suspended Code view with its workspace's node descriptors,
    /// empty for a generic header. Preserve the original execution budget.
    pub fn resume_code_root(
        &mut self,
        mut run: Box<super::Run>,
        descriptors: super::NodeDescriptors,
        budget: Option<&crate::VmExecutionBudget>,
    ) -> Result<super::Outcome, Fault> {
        self.reconcile_roots();
        if self.pending_code_root(&run).is_none() {
            return Err(Fault::new(
                "activation is not waiting for a Code descriptor",
            ));
        }
        let (publication, resident) = self.take_run(&mut run);
        let machine = &mut *publication.machine;
        let outcome = super::exec::resume_code(machine, resident, descriptors, budget)?;
        Ok(machine.retain_outcome(outcome))
    }

    pub(super) fn issued_descriptor_kind(
        &self,
        ty: &super::WorkspaceDescriptor,
    ) -> Result<Option<jai_semantic_model::TypeInfoKind>, Fault> {
        let Some(super::ReferenceInterpretation::Reflection(record)) =
            self.reference_at(ty.representation(), 0)?
        else {
            return Ok(None);
        };
        if !ty.belongs_to(self)
            || record.kind() != super::ReflectionReferenceKind::TypeInfo
            || !ty
                .image()
                .semantic
                .is_some_and(|image| record.handle().authenticates_frozen_record(image))
        {
            return Ok(None);
        }
        Ok(record.handle().local_record().map(|info| info.kind))
    }

    pub(super) fn complete_code_read(
        &mut self,
        product: &super::ExecutableInputProduct,
        registers: &mut super::Registers,
        reference: super::OwnedCodeReference,
        descriptors: super::NodeDescriptors,
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[super::workspace::Operand],
    ) -> Result<(), Fault> {
        use jai_codetree::CodeDescriptorCapture;
        use jai_semantic_model::TypeInfoKind;

        let pin = reference.captured().graph().primary();
        if !descriptors.is_empty() && !descriptors.contains_key(&pin.root) {
            return Err(Fault::new("missing Code root descriptor"));
        }
        for (&node, ty) in &descriptors {
            let kind = self.issued_descriptor_kind(ty)?;
            let matches_node = if node == pin.root {
                let expected = match pin.descriptor_capture {
                    Some(
                        CodeDescriptorCapture::Procedure
                        | CodeDescriptorCapture::DefinitionProcedure,
                    ) => TypeInfoKind::Procedure,
                    Some(CodeDescriptorCapture::Struct) => TypeInfoKind::Struct,
                    None => return Err(Fault::new("Code root requested no descriptor")),
                };
                kind == Some(expected)
            } else {
                let node = pin
                    .tree()
                    .node(node)
                    .map_err(|error| Fault::new(error.to_string()))?;
                pin.descriptor_capture == Some(CodeDescriptorCapture::DefinitionProcedure)
                    && !matches!(
                        node.kind,
                        CodeNodeKind::Struct | CodeNodeKind::Enum | CodeNodeKind::ProcedureHeader
                    )
                    && !matches!(
                        kind,
                        None | Some(TypeInfoKind::Error | TypeInfoKind::PolymorphicVariable)
                    )
            };
            if !matches_node
                || ty.image().owner != product.image().owner
                || ty.image().target != product.image().target
            {
                return Err(Fault::new(
                    "Code node descriptor belongs to another workspace, machine or type",
                ));
            }
        }
        let checked = super::CheckedView {
            providers: Default::default(),
            descriptors,
            load: None,
            workspace: 0,
        };
        let types = results.iter().map(|(_, ty, _)| *ty).collect::<Vec<_>>();
        let revision = pin.revision_identity();
        self.finish_code_query(
            product,
            reference,
            &CodeQuery::GetNodes,
            &types,
            slots,
            results,
            Some(&checked),
        )?;
        self.observe_code_types(registers, revision);
        Ok(())
    }

    fn observe_code_types(&self, registers: &mut super::Registers, revision: CodeRevisionIdentity) {
        if let Some(roots) = &self.code_values().views[&revision].descriptors {
            registers
                .code_types
                .get_or_insert_with(Default::default)
                .observe(revision, roots);
        }
    }

    /// The word a program holds for `value`.
    pub(super) fn code_word(&mut self, reference: super::OwnedCodeReference) -> Result<u64, Fault> {
        let value = reference.value();
        let exact = reference.clone();
        let word = {
            let mut code = self.code_values();
            if let Some(word) = code.ids.get(&value) {
                *word
            } else {
                code.values.push(reference);
                let word = code.values.len() as u64;
                code.ids.insert(value, word);
                word
            }
        };
        self.memory
            .register_issued_reference(word, super::ReferenceInterpretation::Code(exact));
        Ok(word)
    }

    pub(super) fn register_code_value(
        &mut self,
        program: &dyn Program,
        value: CodeValue,
    ) -> Result<jai_memory::Representation<super::ReferenceInterpretation>, Fault> {
        let sources = cells(program)?;
        let reference =
            super::OwnedCodeReference::new(value, sources.clone(), program.source_name()).map_err(
                |error| Fault::new(format!("cannot retain Code source revisions: {error:?}")),
            )?;
        let mut encoded =
            jai_memory::Representation::zeroed(8).map_err(|error| Fault::new(error.to_string()))?;
        self.encode_code_reference(reference, &mut encoded)?;
        Ok(encoded)
    }

    fn code_reference(&self, word: u64) -> Result<super::OwnedCodeReference, Fault> {
        if let Some(reference) = word
            .checked_sub(1)
            .and_then(|index| self.code_values().values.get(index as usize).cloned())
        {
            return Ok(reference);
        }
        if let Some(super::ReferenceInterpretation::Code(reference)) =
            self.memory.issued_reference(word)
        {
            return Ok(reference);
        }
        Err(match word {
            0 => Fault::new("null Code_Node dereference"),
            _ => Fault::new(format!("{word:#x} is not a Code value")),
        })
    }

    fn code_value(&self, word: u64) -> Result<CodeValue, Fault> {
        self.code_reference(word).map(|reference| reference.value())
    }

    /// The code value a program word names, if any.
    pub(super) fn code_value_at(&self, word: u64) -> Option<CodeValue> {
        self.code_value(word).ok()
    }

    /// The bytes of the constant `Code` or `*Code_Node` value.
    pub(super) fn encode_code_constant(
        &mut self,
        value: CodeValue,
        image: &super::Image<'_>,
        program: &dyn Program,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let Some(semantic) = image.semantic else {
            return self.encode_code_in_image(image, value, program, out);
        };
        let handle = value.node();
        let graph = semantic
            .code_graphs()
            .get(&(value.owner(), handle.version))
            .ok_or_else(|| Fault::new("Code constant has no graph in its execution image"))?;
        let pin = crate::PinnedCodeValue::from_shared_graph(value, std::sync::Arc::clone(graph))
            .map_err(|error| Fault::new(format!("invalid Code constant: {error:?}")))?;
        let reference = super::OwnedCodeReference::from_pin(pin, program.source_name());
        if matches!(value, CodeValue::Node(_)) {
            self.encode_code_node_reference(image, program, reference, out)
        } else {
            self.encode_code_reference(reference, out)
        }
    }

    /// Encode an opaque snapshot or a canonical ordinary-memory node view.
    pub(super) fn encode_code_in_image(
        &mut self,
        image: &Image<'_>,
        value: CodeValue,
        program: &dyn Program,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        if matches!(value, CodeValue::Code(_)) {
            return self.encode_code(value, program, out);
        }
        if image.semantic.is_some_and(|semantic| {
            semantic
                .code_graphs()
                .contains_key(&(value.owner(), value.node().version))
        }) {
            return self.encode_code_constant(value, image, program, out);
        }
        let reference =
            super::OwnedCodeReference::new(value, cells(program)?, program.source_name()).map_err(
                |error| Fault::new(format!("cannot retain Code source revisions: {error:?}")),
            )?;
        self.encode_code_node_reference(image, program, reference, out)
    }

    /// Encode a Code value issued by a live Compiler service.
    pub(super) fn encode_code(
        &mut self,
        value: CodeValue,
        program: &dyn Program,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        if let Some(encoded) = program
            .service_product()
            .map(|product| self.query_encoded_code(&product, value))
            .transpose()?
            .flatten()
        {
            *out = encoded;
            return Ok(());
        }
        let sources = cells(program)?;
        let reference =
            super::OwnedCodeReference::new(value, sources.clone(), program.source_name()).map_err(
                |error| Fault::new(format!("cannot retain Code source revisions: {error:?}")),
            )?;
        self.encode_code_reference(reference, out)
    }

    pub(super) fn encode_code_reference(
        &mut self,
        reference: super::OwnedCodeReference,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        let word = self.code_word(reference.clone())?;
        drop(
            out.write_reference(
                0..8,
                &word.to_le_bytes(),
                super::ReferenceInterpretation::Code(reference),
            )
            .map_err(|refused| Fault::new(refused.error.to_string()))?,
        );
        Ok(())
    }

    fn encode_code_query(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        reference: super::OwnedCodeReference,
        query: &CodeQuery,
        results: &[TypeId],
        checked: Option<&super::CheckedView>,
    ) -> Result<Vec<jai_memory::Representation<super::ReferenceInterpretation>>, Fault> {
        let value = reference.value();
        let runtime = CodeTreeRuntime::from_graph(reference.captured().graph());
        let answers = query_answers(&runtime, reference.source_name.as_deref(), query, value)
            .map_err(|error| code_query_fault(query, error))?;
        let answers = if matches!(query, CodeQuery::GetNodes) {
            self.code_view_answers(image, program, reference, answers, checked)?
        } else {
            answers
        };
        self.encode_code_answers(image, program, answers, results)
    }

    fn encode_code_answers(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        answers: Vec<Answer>,
        results: &[TypeId],
    ) -> Result<Vec<jai_memory::Representation<super::ReferenceInterpretation>>, Fault> {
        if answers.len() != results.len() {
            return Err(Fault::new(
                "a Code operation returned the wrong result count",
            ));
        }
        let mut encoded = Vec::with_capacity(results.len());
        for (ty, answer) in results.iter().zip(answers) {
            let size = self.size_of(image, *ty)? as usize;
            let mut out = jai_memory::Representation::zeroed(size)
                .map_err(|error| Fault::new(error.to_string()))?;
            self.encode_answer(image, program, *ty, answer, &mut out)?;
            encoded.push(out);
        }
        Ok(encoded)
    }

    pub(super) fn code_op(
        &mut self,
        product: &std::sync::Arc<super::ExecutableInputProduct>,
        registers: &mut super::Registers,
        op: &CodeOp,
        operand: jai_memory::Representation<super::ReferenceInterpretation>,
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[super::workspace::Operand],
    ) -> Result<Option<Box<super::OwnedCodeReference>>, Fault> {
        use super::execution_services::{ExecutionQuery, ExecutionQueryValue};
        let types = results.iter().map(|(_, ty, _)| *ty).collect::<Vec<_>>();
        let word = u64::from_le_bytes(
            operand
                .initialized_bytes(0..8)
                .map_err(crate::machine::memory::representation_fault)?
                .try_into()
                .expect("Code operand word"),
        );
        if matches!(
            op,
            CodeOp::GetCode { .. } | CodeOp::Query(CodeQuery::NodeToString)
        ) {
            let mut donor = None;
            if let CodeOp::GetCode { scope } = op {
                let word =
                    u64::from_le_bytes(slots.bytes(*scope, 8)?.try_into().expect("Code word"));
                if word != 0 {
                    let reference = self
                        .code_reference(word)
                        .map_err(|_| code_argument_fault(op, word))?;
                    if !matches!(reference.value(), CodeValue::Code(_)) {
                        return Err(code_argument_fault(op, word));
                    }
                    donor = Some(
                        reference
                            .captured()
                            .graph()
                            .primary()
                            .lookup_scope()
                            .map_err(|error| Fault::new(error.to_string()))?
                            .ok_or_else(|| {
                                Fault::compiler_input(
                                    "compiler_get_code scope has no retained lexical origin",
                                )
                            })?,
                    );
                }
            }
            let pointer = super::exec::ResolvedPlace::from_pointer(&operand)?;
            // SAFETY: execution owns the synchronous source/native ABI call;
            // managed pointer tags, generations and initialized leaves are
            // validated by the capture's ordinary memory operations.
            let tree = unsafe { self.capture_code_pointer(&product.image(), pointer, donor)? };
            let encoded = if matches!(op, CodeOp::Query(CodeQuery::NodeToString)) {
                let rendered = tree.render_bytes(tree.root).map_err(|error| match error {
                    jai_codetree::CodeTreeError::CompilerStack => Fault::compiler_stack(),
                    jai_codetree::CodeTreeError::RenderLimit { variable } => {
                        Fault::code_render_limit(variable)
                    },
                    _ => Fault::new(format!("cannot stringify Code node: {error}")),
                })?;
                self.encode_code_answers(
                    &product.image(),
                    product.as_ref(),
                    vec![Answer::Text(rendered)],
                    &types,
                )?
            } else {
                match self.execution_client(product)? {
                    Some(client) => match client
                        .query(ExecutionQuery::PublishCode {
                            tree: Box::new(tree),
                            results: types.clone(),
                        })?
                        .value
                    {
                        ExecutionQueryValue::Representations(encoded) => encoded,
                        _ => {
                            return Err(Fault::new(
                                "Code publication returned an unexpected reply",
                            ));
                        },
                    },
                    None => {
                        let services = self.execution_services(product)?;
                        self.publish_code_syntax(&product.image(), services.as_ref(), tree, &types)?
                    },
                }
            };
            for ((slot, ty, _), out) in results.iter().zip(encoded) {
                slots.put(*slot, self.kind(&product.image(), *ty)?, &out)?;
            }
            return Ok(None);
        }
        // The null Code has no nodes: a null operand reads as (null, []).
        if word == 0 && matches!(op, CodeOp::Query(CodeQuery::GetNodes)) {
            let encoded = self.encode_code_answers(
                &product.image(),
                product.as_ref(),
                vec![Answer::Code(None), codes(Vec::new())],
                &types,
            )?;
            for ((slot, ty, _), out) in results.iter().zip(encoded) {
                slots.put(*slot, self.kind(&product.image(), *ty)?, &out)?;
            }
            return Ok(None);
        }
        if let CodeOp::Query(
            query @ (CodeQuery::Cast(_) | CodeQuery::Location | CodeQuery::DeclarationNotes),
        ) = op
        {
            // SAFETY: execution retains typed record custody for the synchronous query.
            let encoded = unsafe {
                self.encode_code_pointer_query(
                    &product.image(),
                    product.as_ref(),
                    operand,
                    query,
                    &types,
                )?
            };
            for ((slot, ty, _), out) in results.iter().zip(encoded) {
                slots.put(*slot, self.kind(&product.image(), *ty)?, &out)?;
            }
            return Ok(None);
        }
        let reference = self
            .code_reference(word)
            .map_err(|_| code_argument_fault(op, word))?;
        let CodeOp::Query(query) = op else {
            unreachable!("pointer capture returns before snapshot queries")
        };
        let pin = reference.captured().graph().primary();
        if matches!(query, CodeQuery::GetNodes) && pin.descriptor_capture.is_some() {
            let revision = pin.revision_identity();
            if !self.code_values().views.contains_key(&revision) {
                return Ok(Some(Box::new(reference)));
            }
            self.observe_code_types(registers, revision);
        }
        self.finish_code_query(product, reference, query, &types, slots, results, None)?;
        Ok(None)
    }

    fn finish_code_query(
        &mut self,
        product: &super::ExecutableInputProduct,
        reference: super::OwnedCodeReference,
        query: &CodeQuery,
        types: &[TypeId],
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[super::workspace::Operand],
        checked: Option<&super::CheckedView>,
    ) -> Result<(), Fault> {
        let encoded =
            self.encode_code_query(&product.image(), product, reference, query, types, checked)?;
        if encoded.len() != results.len() {
            return Err(Fault::new(
                "a Code operation returned the wrong result count",
            ));
        }
        for ((slot, ty, _), out) in results.iter().zip(encoded) {
            slots.put(*slot, self.kind(&product.image(), *ty)?, &out)?;
        }
        Ok(())
    }
}

fn cells(program: &dyn Program) -> Result<CodeCells, Fault> {
    program
        .code_cells()
        .ok_or_else(|| Fault::new("this compile-time job has no code trees"))
}

fn text(text: String) -> Answer {
    Answer::Text(text.into_bytes())
}

fn codes(values: Vec<CodeValue>) -> Answer {
    Answer::List(
        values
            .into_iter()
            .map(|value| Answer::Code(Some(value)))
            .collect(),
    )
}

fn code_argument_fault(op: &CodeOp, word: u64) -> Fault {
    let reason = if word == 0 {
        "is null"
    } else {
        "does not identify a live Compiler Code value"
    };
    Fault::new(format!(
        "invalid {} argument `{}` for {}: {reason}; expected {} in a Compiler-owned Code tree",
        op.argument_type(),
        op.argument_name(),
        op.public_name(),
        op.argument_type(),
    ))
}

fn optional_codes(values: Vec<Option<CodeValue>>) -> Answer {
    Answer::List(values.into_iter().map(Answer::Code).collect())
}

fn notes(notes: Vec<Vec<u8>>) -> Answer {
    Answer::List(
        notes
            .into_iter()
            .map(|note| record([("text", Answer::Text(note))]))
            .collect(),
    )
}

fn member_answer(
    runtime: &CodeTreeRuntime<'_>,
    value: CodeValue,
    member: CodeMember,
    load: Option<&super::memory::StorageReference>,
) -> Result<Answer, CodeTreeRuntimeError> {
    let owner = value.owner();
    let node = |handle| Answer::Code(Some(CodeValue::Node(OwnedCodeNode { owner, handle })));
    Ok(match member {
        CodeMember::Node => Answer::Code(Some(value)),
        CodeMember::NodeKind => Answer::Int(runtime.kind_value(value)?.into()),
        CodeMember::NodeFlags => Answer::Int(i128::from(runtime.node_flags(value)?.bits())),
        CodeMember::NodeType => Answer::TypeInfo(runtime.type_value(value)?),
        CodeMember::NodeSerial => Answer::Int(i128::from(runtime.node_serial(value)?)),
        CodeMember::OperatorType => Answer::Int(runtime.operator_type(value)?.into()),
        CodeMember::NodeSource(field) => {
            let (l0, c0, l1, c1) = runtime
                .source_span(value)?
                .map_or((0, 0, 0, 0), |(_, l0, c0, l1, c1)| (l0, c0, l1, c1));
            match field {
                CodeNodeSourceField::Location => record([
                    (
                        "enclosing_load",
                        load.cloned().map_or(Answer::Code(None), Answer::Pointer),
                    ),
                    ("l0", Answer::Int(l0.into())),
                    ("c0", Answer::Int(c0.into())),
                    ("l1", Answer::Int(l1.into())),
                    ("c1", Answer::Int(c1.into())),
                ]),
            }
        },
        CodeMember::ProcedureFlags => Answer::Int(runtime.procedure_flags(value)?.bits().into()),
        CodeMember::LiteralString => Answer::Text(runtime.literal_values(value)?.string),
        CodeMember::LiteralValueType => Answer::Int(runtime.literal_value_type(value)?.into()),
        CodeMember::LiteralValues { .. } => {
            let values = runtime.literal_values(value)?;
            let word = values.integer_word();
            record([
                (
                    "struct_literal_info",
                    record([
                        ("arguments", codes(values.arguments)),
                        ("type_expression", Answer::Code(values.type_expression)),
                    ]),
                ),
                (
                    "array_literal_info",
                    record([
                        ("element_type", Answer::Code(values.array_element_type)),
                        ("alignment", Answer::Code(values.array_alignment)),
                        ("array_members", codes(values.array_members)),
                    ]),
                ),
                ("_u64", Answer::Int(word.into())),
                ("_float64", Answer::Int(values.float64.to_bits().into())),
                ("_string", Answer::Text(values.string)),
                ("value_flags", Answer::Int(values.flags.bits().into())),
                // No captured source literal carries a synthesized type definition.
                ("type_info_literal_defn", Answer::Code(None)),
            ])
        },
        CodeMember::LiteralValueFlags { .. } => {
            Answer::Int(runtime.literal_values(value)?.flags.bits().into())
        },
        CodeMember::Child(role) => Answer::Code(runtime.child_by_role(value, role)?),
        CodeMember::ChildList(family) => codes(runtime.child_list(value, family)?),
        CodeMember::NodeDataField(field) | CodeMember::NodeDescriptionField(field) => match runtime
            .node_data_field(value, field)?
        {
            jai_codetree::CodeNodeDataValue::Integer(value) => Answer::Int(i128::from(value)),
            jai_codetree::CodeNodeDataValue::Signed(value) => Answer::Int(i128::from(value)),
            jai_codetree::CodeNodeDataValue::TypeInfo(value) => Answer::TypeInfo(value),
            jai_codetree::CodeNodeDataValue::Bool(value) => Answer::Int(if value { 1 } else { 0 }),
            jai_codetree::CodeNodeDataValue::Text(value) => Answer::Text(value),
            jai_codetree::CodeNodeDataValue::NullPointer => Answer::Code(None),
            jai_codetree::CodeNodeDataValue::EmptyList => Answer::List(Vec::new()),
        },
        CodeMember::NodeReferenceField(field)
        | CodeMember::NodeDescriptionReferenceField(field) => {
            Answer::Code(runtime.node_reference_field(value, field)?)
        },
        CodeMember::IdentName => text(runtime.identifier_name(value)?),
        CodeMember::NodeName => text(runtime.node_name(value)?),
        CodeMember::DeclarationExpression => Answer::Code(runtime.declaration_expression(value)?),
        CodeMember::DeclarationTypeInst => Answer::Code(runtime.declaration_type_inst(value)?),
        CodeMember::DeclarationNotes => notes(runtime.declaration_notes(value)?),
        CodeMember::ProcedureExpression => Answer::Code(runtime.procedure_expression(value)?),
        CodeMember::ResolvedProcedureExpression => {
            Answer::Code(runtime.resolved_procedure_expression(value)?)
        },
        CodeMember::ArgumentsSorted => optional_codes(runtime.arguments_sorted(value)?),
        CodeMember::MacroExpansionBlock => Answer::Code(runtime.macro_expansion_block(value)?),
        CodeMember::NumReturnValuesReceived => {
            Answer::Int(runtime.num_return_values_received(value)?.into())
        },
        CodeMember::ProcedureArguments | CodeMember::ReturnArguments => {
            let arguments = if matches!(member, CodeMember::ProcedureArguments) {
                runtime.procedure_arguments(value)?
            } else {
                runtime.return_arguments(value)?
            };
            Answer::List(
                arguments
                    .into_iter()
                    .map(|(expression, name)| {
                        record([
                            ("expression", node(expression)),
                            ("name", name.map_or(Answer::Code(None), node)),
                        ])
                    })
                    .collect(),
            )
        },
        CodeMember::ProcedureHeaderArguments => Answer::List(
            runtime
                .procedure_header_arguments(value)?
                .into_iter()
                .map(node)
                .collect(),
        ),
        CodeMember::ProcedureHeaderReturns => Answer::List(
            runtime
                .procedure_header_returns(value)?
                .into_iter()
                .map(node)
                .collect(),
        ),
        CodeMember::ProcedureHeaderNotes => notes(runtime.procedure_header_notes(value)?),
        CodeMember::ProcedureHeaderBody => Answer::Code(runtime.procedure_header_body(value)?),
        CodeMember::StructNotes => notes(runtime.struct_notes(value)?),
        CodeMember::EnumNotes => notes(runtime.enum_notes(value)?),
        CodeMember::BlockMembers => codes(runtime.block_members(value)?),
        CodeMember::BlockStatements => codes(runtime.block_statements(value)?),
        CodeMember::CommaSeparatedArguments => Answer::List(
            runtime
                .comma_separated_arguments(value)?
                .into_iter()
                .map(|(node, modifier)| {
                    record([
                        ("node", Answer::Code(Some(node))),
                        ("modifier", Answer::Int(modifier as i128)),
                    ])
                })
                .collect(),
        ),
        CodeMember::TypeInstantiationResult => {
            Answer::TypeInfo(runtime.type_instantiation_result(value)?)
        },
    })
}

fn code_query_fault(query: &CodeQuery, error: CodeTreeRuntimeError) -> Fault {
    match error {
        CodeTreeRuntimeError::CompilerStack => Fault::compiler_stack(),
        CodeTreeRuntimeError::RenderLimit { variable } => Fault::code_render_limit(variable),
        _ => Fault::new(format!("Code query {query:?} failed: {error}")),
    }
}

fn query_answers(
    runtime: &CodeTreeRuntime<'_>,
    source: Option<&str>,
    query: &CodeQuery,
    value: CodeValue,
) -> Result<Vec<Answer>, CodeTreeRuntimeError> {
    Ok(match query {
        CodeQuery::GetNodes => {
            let (root, nodes) = runtime.get_nodes(value)?;
            vec![Answer::Code(Some(root)), codes(nodes)]
        },
        CodeQuery::ToString | CodeQuery::NodeToString => {
            vec![Answer::Text(runtime.stringify_bytes(value)?)]
        },
        CodeQuery::Location => {
            let (line, character) = runtime
                .source_span(value)?
                .map_or((0, 0), |(_, line, character, ..)| (line, character));
            vec![record([
                (
                    "fully_pathed_filename",
                    Answer::Text(runtime.source_filename(value, source)?),
                ),
                ("line_number", Answer::Int(line.into())),
                ("character_number", Answer::Int(character.into())),
            ])]
        },
        CodeQuery::Cast(kind) => vec![Answer::Code(Some(runtime.cast_node(value, kind.clone())?))],
        CodeQuery::DeclarationNotes => vec![notes(runtime.declaration_notes(value)?)],
    })
}

#[cfg(test)]
mod custody_tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::rc::Rc;

    use super::*;

    #[test]
    fn code_memory_identity_does_not_retain_live_coordinator_stores() {
        let source = b"73";
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store
            .publish(crate::code_fixtures::expression(
                jai_base::UnitId(73),
                jai_base::FileId(73),
                source,
            ))
            .unwrap();
        let value = CodeValue::Code(crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        });
        let store = Rc::new(RefCell::new(store));
        let local_owner = Rc::downgrade(&store);
        let cells = CodeCells {
            destination: Some(Rc::clone(&store)),
            stores: Rc::new(BTreeMap::from([(value.owner(), Rc::clone(&store))])),
        };
        let mut machine = Machine::new().unwrap();
        let reference =
            super::super::OwnedCodeReference::new(value, cells.clone(), Some("custody.jai"))
                .unwrap();
        let word = machine.code_word(reference.clone()).unwrap();
        assert_eq!(machine.code_value_at(word), Some(value));
        assert_eq!(
            CodeTreeRuntime::from_graph(reference.captured().graph()).literal_s64(value),
            Ok(73)
        );
        let memory = machine.memory.retained_domain();
        let world = std::sync::Arc::clone(&machine.world);
        drop(cells);
        drop(store);
        drop(machine);
        assert!(
            local_owner.upgrade().is_none(),
            "the retained execution world and memory must not retain mutable source stores"
        );
        std::thread::spawn(move || {
            assert_eq!(reference.value(), value);
            assert_eq!(reference.source_name.as_deref(), Some("custody.jai"));
        })
        .join()
        .expect("a Code reference carries inert identity and source facts");
        assert_eq!(world.code_values().values[word as usize - 1].value(), value);
        drop(world);
        drop(memory);
    }
}

#[test]
fn code_view_selects_conditional_alias_edges() {
    use jai_codetree::{CodeChildRole as Role, CodeNodeKind};
    let source = b"ifx true then 7 else 8";
    let mut store = jai_codetree::CodeTreeStore::new();
    let pin = store
        .publish(crate::code_fixtures::expression(
            jai_base::UnitId(94102),
            jai_base::FileId(94102),
            source,
        ))
        .unwrap();
    let root = store.code_handle(pin.version()).unwrap().root;
    let node = &pin.tree().nodes[root.0 as usize];
    assert_eq!(
        node.kind,
        CodeNodeKind::Directive(jai_parse::DirectiveKind::Ifx)
    );
    assert_eq!(node.kind.schema_kind().as_deref(), Some("If"));
    let pairs = [
        (Role::IfCondition, Role::DirectiveConditionalCondition),
        (Role::IfThenBlock, Role::DirectiveConditionalBody),
        (Role::IfElseBlock, Role::DirectiveConditionalElse),
    ]
    .map(|(field, edge)| (field, node.child(edge).unwrap()));
    let owner = pin.owner().into();
    let version = pin.version();
    let graph = jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap();
    let runtime = CodeTreeRuntime::from_graph(&graph);
    let value = CodeValue::Node(OwnedCodeNode {
        owner,
        handle: jai_codetree::CodeNodeHandle {
            version,
            node: root,
        },
    });
    for (field, child) in pairs {
        let answer = member_answer(&runtime, value, CodeMember::Child(field), None).unwrap();
        assert!(
            matches!(answer, Answer::Code(Some(CodeValue::Node(node))) if node.owner == owner && node.handle.version == version && node.handle.node == child)
        );
    }
    assert!(
        member_answer(
            &runtime,
            value,
            CodeMember::Child(Role::WhileCondition),
            None
        )
        .is_err()
    );
    assert!(matches!(
        member_answer(
            &runtime,
            value,
            CodeMember::NodeDataField(jai_codetree::CodeNodeField::IfFlags),
            None
        )
        .unwrap(),
        Answer::Int(2)
    ));
}
