//! Compiler messages: what an intercepting metaprogram receives.
//!
//! A message crosses as the record its kind names, written by that record's
//! own layout, and the program holds a pointer to it. Each kind below lists
//! the fields its record declares and where the message carries them; a name
//! the record does not declare faults when the record is written.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use jai_comptime_protocol::{
    CompilerCompletionError, CompilerMessageData, CompilerMessageKind, TypecheckedCodeEntryData,
    TypecheckedProcedureHeaderData, TypecheckedProcedureHeaderLocation,
};

use super::marshal::{Answer, record};
use super::{AllocationValue, Fault, Image, Machine, Program};

#[derive(Clone, Copy)]
enum MessageSource<'a> {
    Detached,
    Session(&'a [super::CheckedPart], &'a Arc<super::WorkspaceMessages>),
}

type MessageRecordFields = Vec<(&'static str, Answer)>;

struct PreparedCodeGraph {
    graph: Arc<jai_codetree::CodeGraphImage>,
    source_name: Option<String>,
    view: Option<Arc<super::code::view::CodeNodeView>>,
}

pub(super) struct PreparedCodeTreePublication {
    destination: Rc<RefCell<jai_codetree::CodeTreeStore>>,
    group: jai_codetree::PreparedCodeTreeGroup,
}

impl PreparedCodeTreePublication {
    pub(super) fn publish(self) -> Result<(), Fault> {
        self.destination
            .borrow_mut()
            .commit_group(self.group)
            .map_err(|error| {
                Fault::new(format!(
                    "cannot publish TYPECHECKED CodeTree closure: {error:?}"
                ))
            })?;
        Ok(())
    }
}

pub(super) struct PreparedMessage {
    pub(super) allocation: AllocationValue,
    pub(super) code_trees: Option<PreparedCodeTreePublication>,
    pub(super) objects: Vec<(jai_engine::WorkspaceMessageIdentity, super::Allocation)>,
}

#[derive(Default)]
struct PreparedTypecheckedFields {
    all: Vec<Answer>,
    declarations: Vec<Answer>,
    headers: Vec<Answer>,
    bodies: Vec<Answer>,
    structs: Vec<Answer>,
    code_trees: Option<PreparedCodeTreePublication>,
}

impl PreparedCodeGraph {
    fn node(&self, node: u32) -> Result<Answer, Fault> {
        if let Some(view) = &self.view {
            return view
                .nodes
                .get(node as usize)
                .cloned()
                .map(Answer::Pointer)
                .ok_or_else(|| Fault::new("TYPECHECKED node is outside the issued primary view"));
        }
        Ok(Answer::CodeReference(self.reference(node)?))
    }

    fn reference(&self, node: u32) -> Result<super::OwnedCodeReference, Fault> {
        let primary = self.graph.primary();
        let captured = crate::PinnedCodeValue::from_shared_graph(
            crate::CodeValue::Node(crate::OwnedCodeNode {
                owner: primary.owner().into(),
                handle: jai_codetree::CodeNodeHandle {
                    version: primary.version(),
                    node: jai_codetree::CodeNodeId(node),
                },
            }),
            Arc::clone(&self.graph),
        )
        .map_err(|error| {
            Fault::new(format!(
                "cannot retain TYPECHECKED CodeTree node {node}: {error:?}"
            ))
        })?;
        Ok(super::OwnedCodeReference::from_pin(
            captured,
            self.source_name.as_deref(),
        ))
    }

    fn subexpressions(&self, node: u32) -> Result<Answer, Fault> {
        let node = self
            .graph
            .primary()
            .tree()
            .node(jai_codetree::CodeNodeId(node))
            .map_err(|_| Fault::new(format!("TYPECHECKED CodeTree node {node} is missing")))?;
        node.children()
            .map(|child| self.node(child.0))
            .collect::<Result<Vec<_>, _>>()
            .map(Answer::List)
    }
}

impl Machine {
    /// A target is an issued FILE/IMPORT object, not a record whose
    /// editable fields happen to describe another source.
    pub(super) fn build_string_target(
        &self,
        pointer: &jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<Option<super::IssuedMessage>, Fault> {
        let bytes = pointer
            .initialized_bytes(0..8)
            .map_err(crate::machine::memory::representation_fault)?;
        let reference = self.reference_at(pointer, 0)?;
        if reference.is_none() && bytes == [0; 8] {
            return Ok(None);
        }
        let Some(super::ReferenceInterpretation::Storage(reference)) = reference else {
            return Err(Fault::new(
                "add_build_string target is not an issued compiler message",
            ));
        };
        reference
            .published_message(self.memory.domain(), bytes)
            .map(Some)
    }

    /// Prepare a selected public message in this shared memory world. The
    /// caller prepares its owning reply before the cursor, CodeTrees and object
    /// cache become visible.
    pub fn publish_compiler_message<F, G>(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        cursor: &jai_engine::CompilerMessageCursor,
        observation: &jai_engine::CompilerMessageObservation,
        prepare_reply: F,
    ) -> Result<Option<u64>, Fault>
    where
        F: FnOnce(u64, jai_engine::CompilerMessageCursor) -> Result<G, Fault>,
        G: FnOnce(),
    {
        self.with_reply_allocations(|machine| {
            program
                .workspace_store()
                .ok_or_else(|| Fault::new("compiler-message wait has no workspace service"))?
                .try_borrow()
                .map_err(|_| Fault::new("the compiler-message workspace is busy"))?
                .validate_compiler_message_cursor(cursor)
                .map_err(|error| {
                    Fault::new(format!(
                        "issued compiler-message cursor is stale: {error:?}"
                    ))
                })?;
            let (commit, message) = match observation {
                jai_engine::CompilerMessageObservation::Pending(_) => return Ok(None),
                jai_engine::CompilerMessageObservation::Closed(_) => {
                    prepare_reply(0, cursor.clone())?();
                    return Ok(Some(0));
                },
                jai_engine::CompilerMessageObservation::Selected { commit, message } => {
                    (commit, message)
                },
            };
            program
                .workspace_store()
                .ok_or_else(|| Fault::new("compiler-message service is absent"))?
                .try_borrow()
                .map_err(|_| Fault::new("compiler-message service is busy"))?
                .validate_compiler_message_observation(observation)
                .map_err(|error| {
                    Fault::new(format!("compiler message publication refused: {error:?}"))
                })?;
            if commit.sequence() != message.sequence {
                return Err(Fault::new(
                    "the selected compiler message does not match its commit",
                ));
            }
            if commit.intercept() != cursor.intercept()
                || commit.cursor_revision() != cursor.cursor_revision()
            {
                return Err(Fault::new(
                    "selected compiler message does not belong to its issued cursor",
                ));
            }
            validate_workspace_payload(&message.payload)?;
            let prepared = machine.prepare_message(
                image,
                program,
                message,
                Some(commit),
                MessageSource::Detached,
            )?;
            let mut message_cache = if prepared.objects.is_empty() {
                None
            } else {
                let services = machine.creator_services.as_ref().ok_or_else(|| {
                    Fault::new("selected message allocations have no retained execution owner")
                })?;
                let mut cache = services
                    .published_messages
                    .try_borrow_mut()
                    .map_err(|_| Fault::new("the compiler-message object cache is busy"))?;
                jai_memory::metadata_allocation(cache.try_reserve(prepared.objects.len()));
                Some(cache)
            };
            let mut store = program
                .workspace_store()
                .ok_or_else(|| {
                    Fault::new("the selected compiler message lost its workspace service")
                })?
                .try_borrow_mut()
                .map_err(|_| Fault::new("the compiler-message workspace is busy"))?;
            let admitted = store
                .admit_compiler_message_observation(observation)
                .map_err(|error| {
                    Fault::new(format!("compiler message publication refused: {error:?}"))
                })?;
            let pointer = prepared.allocation.address();
            let next_cursor = admitted
                .as_ref()
                .map(jai_engine::AdmittedMessageDelivery::next_cursor)
                .unwrap_or_else(|| cursor.clone());
            let publish_reply = prepare_reply(pointer, next_cursor)?;
            if let Some(publication) = prepared.code_trees {
                publication.publish()?;
            }
            if let Some(admitted) = admitted {
                admitted.commit();
            }
            if let Some(cache) = message_cache.as_mut() {
                for (identity, message) in prepared.objects {
                    machine.memory.publish_message(
                        &message.value().reference,
                        super::IssuedMessage::Stored(identity.clone()),
                    );
                    cache.insert(identity, message);
                }
            }
            publish_reply();
            Ok(Some(pointer))
        })
    }

    /// Prepare `message` and defer its CodeTree publication until its pointer
    /// slot and continuation edge are ready to commit.
    fn prepare_message(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        message: &CompilerMessageData,
        commit: Option<&jai_engine::PreparedMessageCommit>,
        source: MessageSource<'_>,
    ) -> Result<PreparedMessage, Fault> {
        self.validate_message_kind(image, program)?;
        let identity = commit.map(|commit| commit.message_identity(message.sequence));
        if let Some(identity) = &identity {
            let services = self.creator_services.as_ref().ok_or_else(|| {
                Fault::new("a selected compiler message has no retained execution owner")
            })?;
            if let Some(allocation) = services
                .published_messages
                .try_borrow()
                .map_err(|_| Fault::new("the compiler-message object cache is busy"))?
                .get(identity)
            {
                return Ok(PreparedMessage {
                    allocation: allocation.value(),
                    code_trees: None,
                    objects: Vec::new(),
                });
            }
        }
        let mut wave = Vec::new();
        if let MessageSource::Session(parts, storage) = source {
            for part in parts {
                let graph = &part.graph;
                let checked = &part.view;
                if checked.workspace != message.workspace {
                    return Err(Fault::new("TYPECHECKED source is from another workspace"));
                }
                for pin in graph.pins() {
                    let descriptors = if pin.same_revision(graph.primary()) {
                        &checked.descriptors
                    } else if let Some((types, _)) = checked.providers.get(&pin.owner()) {
                        types
                    } else {
                        continue;
                    };
                    for (&node, ty) in descriptors {
                        use jai_semantic_model::TypeInfoKind;
                        let tree = pin.tree();
                        let kind = &tree
                            .node(node)
                            .map_err(|error| Fault::new(error.to_string()))?
                            .kind;
                        use jai_codetree::CodeNodeKind;
                        if !self
                            .issued_descriptor_kind(ty)?
                            .is_some_and(|info| match kind {
                                CodeNodeKind::Struct if node == tree.root => {
                                    info == TypeInfoKind::Struct
                                },
                                CodeNodeKind::Enum if node == tree.root => {
                                    matches!(info, TypeInfoKind::Enum | TypeInfoKind::EnumFlags)
                                },
                                CodeNodeKind::ProcedureHeader if node == tree.root => {
                                    info == TypeInfoKind::Procedure
                                },
                                CodeNodeKind::Struct
                                | CodeNodeKind::Enum
                                | CodeNodeKind::ProcedureHeader => false,
                                _ => !matches!(
                                    info,
                                    TypeInfoKind::Error | TypeInfoKind::PolymorphicVariable
                                ),
                            })
                        {
                            return Err(Fault::new(
                                "TYPECHECKED descriptor does not match the issued node or memory owner",
                            ));
                        }
                    }
                }
                // Admit the primary view once, including its workspace-owned source
                // objects. Metadata-only declarations share the same load pointer
                // but never acquire a Code pin or a source attachment grant.
                let mut issued = PreparedCodeGraph {
                    graph: Arc::clone(graph),
                    source_name: None,
                    view: None,
                };
                let root = issued.reference(graph.primary().tree().root.0)?;
                issued.view = Some(self.materialize_code_view(
                    image,
                    program,
                    root,
                    Some(checked),
                    Some(storage),
                )?);
                wave.push((part, issued));
            }
        }
        let (name, mut fields, code_trees) = message_record(program, message, wave)?;
        let mut objects = Vec::new();
        jai_memory::metadata_allocation(objects.try_reserve(2));
        if message.kind == CompilerMessageKind::File {
            let enclosing = match &message.payload.enclosing_import {
                Some(parent) => {
                    if parent.kind != CompilerMessageKind::Import
                        || parent.workspace != message.workspace
                        || parent.sequence >= message.sequence
                    {
                        return Err(Fault::new(
                            "FILE enclosing import is not an earlier IMPORT from its workspace",
                        ));
                    }
                    let prepared = self.prepare_message(
                        image,
                        program,
                        parent,
                        commit,
                        MessageSource::Detached,
                    )?;
                    objects.extend(prepared.objects);
                    Answer::Allocation(prepared.allocation)
                },
                None => Answer::Int(0),
            };
            fields.push(("enclosing_import", enclosing));
        }
        let ty = program
            .record_type(name)
            .ok_or_else(|| Fault::new(format!("the Compiler module declares no `{name}`")))?;
        let size = self.size_of(image, ty)?;
        let allocation = self.allocate_reply_storage(size.max(1), 16)?;
        let mut bytes = jai_memory::Representation::zeroed(size as usize)
            .map_err(|error| Fault::new(error.to_string()))?;
        let mut answer = Answer::Record(fields);
        if !matches!(source, MessageSource::Session(..)) {
            answer = self.code_reply_views(image, program, answer)?;
        }
        self.encode_message_answer(image, program, ty, answer, &mut bytes)?;
        self.memory
            .domain()
            .write_reference(&allocation.reference, &bytes)?;
        if let Some(identity) = identity {
            objects.push((identity, allocation.clone().retain(self)));
        }
        Ok(PreparedMessage {
            allocation,
            code_trees,
            objects,
        })
    }

    pub(super) fn write_cursor_free_message(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        selected: Option<&super::MessageDelivery>,
        slots: &mut super::exec::SlotWindow<'_>,
        slot: super::decode::Slot,
        ty: jai_semantic_model::TypeId,
    ) -> Result<(), Fault> {
        let kind = self.kind(image, ty)?;
        if !matches!(kind, super::decode::Kind::Pointer) {
            return Err(Fault::new(
                "compiler_wait_for_message must return a pointer",
            ));
        }
        let Some(delivery) = selected else {
            return slots.write(slot, &0_u64.to_le_bytes());
        };
        let storage = delivery
            .storage
            .upgrade()
            .ok_or_else(|| Fault::new("compiler message producer was destroyed before delivery"))?;
        self.with_reply_allocations(|machine| {
            let message = &delivery.message;
            let source = if message.kind == CompilerMessageKind::Typechecked {
                MessageSource::Session(&delivery.parts, &storage)
            } else if delivery.parts.is_empty() {
                MessageSource::Detached
            } else {
                return Err(Fault::new("issued graph requires a TYPECHECKED message"));
            };
            validate_workspace_payload(&message.payload)?;
            let prepared = machine.prepare_message(image, program, message, None, source)?;
            let reference = prepared.allocation.reference.clone();
            slots.put(slot, kind, &prepared.allocation.into_representation())?;
            if let Some(publication) = prepared.code_trees {
                publication.publish()?;
            }
            machine
                .memory
                .publish_message(&reference, super::IssuedMessage::Session {
                    workspace: message.workspace,
                    sequence: message.sequence,
                });
            // Commit exactly this reply's rollback log. Code views (including their
            // load records) build in a separate transaction and never enter it.
            let allocations = std::mem::take(
                machine
                    .reply_allocations
                    .as_mut()
                    .expect("message transaction"),
            );
            storage.retain(&machine.world, allocations, std::iter::empty());
            Ok(())
        })
    }

    /// Write `message` as its own record and publish its referenced CodeTrees.
    #[cfg(test)]
    pub(super) fn place_message(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        message: &CompilerMessageData,
    ) -> Result<AllocationValue, Fault> {
        self.with_reply_allocations(|machine| {
            let PreparedMessage {
                allocation,
                code_trees,
                objects: _,
            } = machine.prepare_message(image, program, message, None, MessageSource::Detached)?;
            if let Some(publication) = code_trees {
                publication.publish()?;
            }
            Ok(allocation)
        })
    }

    fn validate_message_kind(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
    ) -> Result<(), Fault> {
        let base = program
            .record_type("Message")
            .ok_or_else(|| Fault::new("the Compiler module declares no Message"))?;
        let fields = self.named_fields(image, base)?;
        let kind = fields
            .iter()
            .find(|(name, offset, _)| name == "kind" && *offset == 0)
            .and_then(|(_, _, ty)| *ty)
            .ok_or_else(|| Fault::new("Message.kind has no declared type at offset zero"))?;
        if fields.len() != 2
            || fields
                .iter()
                .find(|(name, ..)| name == "workspace")
                .is_none_or(|(_, offset, ty)| {
                    *offset != 8
                        || ty.and_then(|ty| image.types.get(ty))
                            != Some(&jai_semantic_model::Type::Primitive(
                                jai_semantic_model::PrimitiveType::S64,
                            ))
                })
            || self.size_of(image, base)? != 16
        {
            return Err(Fault::new(
                "Message does not have its canonical two-field layout",
            ));
        }
        let Some(jai_semantic_model::Type::Aggregate { definition, .. }) = image.types.get(kind)
        else {
            return Err(Fault::new("Message.kind is not its field-owned enum"));
        };
        let canonical_kind = image.aggregates.find_canonical(
            jai_semantic_model::AggregateKind::Enum,
            &jai_semantic_model::admitted_nested_aggregate_name(
                "Message",
                Some("kind"),
                jai_semantic_model::AggregateKind::Enum,
                0,
            ),
        );
        if canonical_kind != Some(*definition) {
            return Err(Fault::new(
                "Message.kind belongs to a different semantic owner",
            ));
        }
        let definition = image
            .aggregates
            .get(*definition)
            .ok_or_else(|| Fault::new("Message.kind has no enum definition"))?;
        if !definition.anonymous
            || definition.key.kind != jai_semantic_model::AggregateKind::Enum
            || definition.underlying.and_then(|ty| image.types.get(ty))
                != Some(&jai_semantic_model::Type::Primitive(
                    jai_semantic_model::PrimitiveType::U8,
                ))
        {
            return Err(Fault::new(
                "Message.kind must be the canonical anonymous u8 enum",
            ));
        }
        let actual = super::marshal::enum_members(image, kind)
            .ok_or_else(|| Fault::new("Message.kind enum members are unavailable"))?;
        let expected = CompilerMessageKind::ALL
            .iter()
            .map(|(value, name)| ((*name).to_owned(), i128::from(value.abi_value())))
            .collect::<Vec<_>>();
        if actual != expected {
            return Err(Fault::new(
                "Message.kind does not match the canonical public enum table",
            ));
        }

        for (record, size, members) in [
            (
                "Message_File",
                48,
                &[
                    "m",
                    "fully_pathed_filename",
                    "enclosing_import",
                    "from_a_string",
                ][..],
            ),
            (
                "Message_Import",
                56,
                &["m", "module_type", "module_name", "fully_pathed_filename"][..],
            ),
        ] {
            let Some(ty) = program.record_type(record) else {
                continue;
            };
            let fields = self.named_fields(image, ty)?;
            if fields
                .iter()
                .map(|(name, ..)| name.as_str())
                .collect::<Vec<_>>()
                != members
                || fields.first().and_then(|(_, _, ty)| *ty) != Some(base)
                || self.size_of(image, ty)? != size
            {
                return Err(Fault::new(format!(
                    "{record} does not embed the canonical Message layout",
                )));
            }
            let offsets = fields
                .iter()
                .map(|(_, offset, _)| *offset)
                .collect::<Vec<_>>();
            let is_string = |ty: Option<jai_semantic_model::TypeId>| {
                ty.and_then(|ty| image.types.get(ty))
                    == Some(&jai_semantic_model::Type::Primitive(
                        jai_semantic_model::PrimitiveType::String,
                    ))
            };
            if record == "Message_File" {
                let parent = fields[2].2.and_then(|ty| image.types.get(ty));
                if offsets != [0, 16, 32, 40]
                    || !is_string(fields[1].2)
                    || fields[3].2.and_then(|ty| image.types.get(ty))
                        != Some(&jai_semantic_model::Type::Primitive(
                            jai_semantic_model::PrimitiveType::Bool,
                        ))
                    || !matches!(
                        parent,
                        Some(jai_semantic_model::Type::Pointer { pointee, .. })
                            if Some(*pointee) == program.record_type("Message_Import")
                    )
                {
                    return Err(Fault::new(
                        "Message_File has a noncanonical member type or offset",
                    ));
                }
            } else {
                let module_type = fields[1]
                    .2
                    .ok_or_else(|| Fault::new("Message_Import.module_type has no type"))?;
                let expected_owner = image.aggregates.find_canonical(
                    jai_semantic_model::AggregateKind::Enum,
                    &jai_semantic_model::admitted_nested_aggregate_name(
                        "Message_Import",
                        Some("module_type"),
                        jai_semantic_model::AggregateKind::Enum,
                        0,
                    ),
                );
                let owned = matches!(
                    image.types.get(module_type),
                    Some(jai_semantic_model::Type::Aggregate { definition, .. })
                        if Some(*definition) == expected_owner
                            && image.aggregates.get(*definition).is_some_and(|definition| {
                                definition.anonymous
                                    && definition.underlying.and_then(|ty| image.types.get(ty))
                                        == Some(&jai_semantic_model::Type::Primitive(
                                            jai_semantic_model::PrimitiveType::U8,
                                        ))
                            })
                );
                let actual = super::marshal::enum_members(image, module_type).ok_or_else(|| {
                    Fault::new("Message_Import.module_type enum members are unavailable")
                })?;
                let expected = jai_comptime_protocol::CompilerModuleType::ALL
                    .iter()
                    .map(|(value, name)| ((*name).to_owned(), i128::from(value.abi_value())))
                    .collect::<Vec<_>>();
                if offsets != [0, 16, 24, 40]
                    || !is_string(fields[2].2)
                    || !is_string(fields[3].2)
                    || !owned
                    || actual != expected
                {
                    return Err(Fault::new(
                        "Message_Import has a noncanonical member type, offset or enum owner",
                    ));
                }
            }
        }
        for record in [
            "Message_Failed_Import",
            "Message_Phase",
            "Message_Debug_Dump",
            "Message_Complete",
            "Message_Typechecked",
        ] {
            if let Some(ty) = program.record_type(record)
                && self
                    .named_fields(image, ty)?
                    .iter()
                    .find(|(name, ..)| name == "kind")
                    .and_then(|(_, _, ty)| *ty)
                    != Some(kind)
            {
                return Err(Fault::new(format!(
                    "{record}.kind does not retain Message.kind's enum identity",
                )));
            }
        }
        Ok(())
    }
}

/// Workspace observations carry serialized Code but no authority for Type_Info
/// references. Session deliveries instead use the checked view issued with the graph.
fn validate_workspace_payload(
    payload: &jai_comptime_protocol::CompilerMessagePayload,
) -> Result<(), Fault> {
    if payload
        .declarations
        .iter()
        .chain(&payload.procedure_bodies)
        .chain(&payload.structs)
        .any(|entry| entry.type_info_id.is_some())
        || payload
            .procedure_headers
            .iter()
            .any(|header| header.type_info_id.is_some())
        || payload.code_tree.as_ref().is_some_and(|tree| {
            tree.nodes
                .iter()
                .chain(tree.references.iter().flat_map(|tree| &tree.nodes))
                .any(|node| {
                    node.type_info_id.is_some()
                        || node.metadata.referenced_type_infos().next().is_some()
                })
        })
    {
        return Err(Fault::new(
            "typed compiler message has no issued producer image",
        ));
    }
    Ok(())
}

fn message_base(kind: CompilerMessageKind, workspace: i64) -> MessageRecordFields {
    vec![
        ("kind", Answer::Int(kind.abi_value().into())),
        ("workspace", Answer::Int(workspace.into())),
    ]
}

fn import_fields(
    base: MessageRecordFields,
    kind: jai_comptime_protocol::CompilerModuleType,
    name: &[u8],
    path: &[u8],
) -> MessageRecordFields {
    vec![
        ("m", Answer::Record(base)),
        ("module_name", Answer::Text(name.to_vec())),
        ("module_type", Answer::Int(kind.abi_value().into())),
        ("fully_pathed_filename", Answer::Text(path.to_vec())),
    ]
}

fn file_fields(base: MessageRecordFields, path: &[u8], from_a_string: bool) -> MessageRecordFields {
    vec![
        ("m", Answer::Record(base)),
        ("from_a_string", Answer::Int(from_a_string.into())),
        ("fully_pathed_filename", Answer::Text(path.to_vec())),
    ]
}

impl Machine {
    /// A snapshot uses the same canonical layouts as an intercepted FILE and
    /// IMPORT, but only delivery of an actual event calls `publish_message`.
    pub(super) fn place_checked_load(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        workspace: i64,
        load: &super::CheckedLoad,
        filename: &[u8],
    ) -> Result<super::memory::StorageReference, Fault> {
        use jai_comptime_protocol::CompilerModuleType as Kind;
        let import = |kind, name: &[u8], path: &[u8]| {
            Answer::Record(import_fields(
                message_base(CompilerMessageKind::Import, workspace),
                kind,
                name,
                path,
            ))
        };
        let enclosing = match &load.module {
            super::CheckedModule::Program => import(Kind::MainProgram, &[], &[]),
            super::CheckedModule::Common => Answer::Int(0),
            super::CheckedModule::Imported { name } => {
                import(Kind::File, name.as_bytes(), filename)
            },
            super::CheckedModule::Loaded { name, entry } => {
                import(Kind::File, name.as_bytes(), entry)
            },
        };
        let mut file = file_fields(
            message_base(CompilerMessageKind::File, workspace),
            filename,
            load.from_a_string,
        );
        file.push(("enclosing_import", enclosing));
        let ty = program
            .record_type("Message_File")
            .ok_or_else(|| Fault::new("missing Message_File layout"))?;
        let size = self.size_of(image, ty)?;
        let allocation = self.allocate_reply_storage(size, 16)?;
        let mut bytes = jai_memory::Representation::zeroed(size as usize)
            .map_err(|error| Fault::new(error.to_string()))?;
        self.encode_message_answer(image, program, ty, Answer::Record(file), &mut bytes)?;
        self.memory
            .domain()
            .write_reference(&allocation.reference, &bytes)?;
        Ok(allocation.reference)
    }
}

/// The record a message of its kind is delivered as, and that record's fields.
fn message_record(
    program: &dyn Program,
    message: &CompilerMessageData,
    wave: Vec<(&super::CheckedPart, PreparedCodeGraph)>,
) -> Result<
    (
        &'static str,
        MessageRecordFields,
        Option<PreparedCodeTreePublication>,
    ),
    Fault,
> {
    let payload = &message.payload;
    let text = |bytes: &[u8]| Answer::Text(bytes.to_vec());
    let texts = |list: &[Vec<u8>]| Answer::List(list.iter().map(|bytes| text(bytes)).collect());
    let mut fields = message_base(message.kind, message.workspace);
    let mut code_trees = None;
    let name = message.kind.record_name();
    match message.kind {
        CompilerMessageKind::Import => {
            fields = import_fields(
                fields,
                payload
                    .module_type
                    .ok_or_else(|| Fault::new("IMPORT has no module classification"))?,
                &payload.module_name,
                &payload.fully_pathed_filename,
            );
        },
        CompilerMessageKind::File => {
            fields = file_fields(
                fields,
                &payload.fully_pathed_filename,
                payload.from_a_string,
            );
        },
        CompilerMessageKind::FailedImport => {
            let location = message
                .location
                .as_ref()
                .map_or(Answer::Int(0), |location| {
                    record([
                        (
                            "fully_pathed_filename",
                            text(&location.fully_pathed_filename),
                        ),
                        ("line_number", Answer::Int(location.line_number.into())),
                        (
                            "character_number",
                            Answer::Int(location.character_number.into()),
                        ),
                    ])
                });
            fields.extend([
                ("target_module_name", text(&payload.requested_name)),
                ("diagnostic_code", text(&payload.diagnostic_code)),
                ("location", location),
            ]);
        },
        CompilerMessageKind::Typechecked => {
            let typechecked = if wave.is_empty() {
                typechecked_fields(program, payload, None, None)?
            } else {
                let mut merged = PreparedTypecheckedFields::default();
                for (part, graph) in wave {
                    let mut next =
                        typechecked_fields(program, &part.payload, Some(&part.view), Some(graph))?;
                    merged.all.append(&mut next.all);
                    merged.declarations.append(&mut next.declarations);
                    merged.headers.append(&mut next.headers);
                    merged.bodies.append(&mut next.bodies);
                    merged.structs.append(&mut next.structs);
                }
                merged
            };
            fields.extend([
                ("all", Answer::List(typechecked.all)),
                ("declarations", Answer::List(typechecked.declarations)),
                ("procedure_headers", Answer::List(typechecked.headers)),
                ("procedure_bodies", Answer::List(typechecked.bodies)),
                ("structs", Answer::List(typechecked.structs)),
            ]);
            code_trees = typechecked.code_trees;
        },
        CompilerMessageKind::Phase => {
            fields.extend([
                ("phase", Answer::Int(message.phase.into())),
                ("executable_name", text(&payload.executable_name)),
                (
                    "executable_write_failed",
                    Answer::Int(payload.executable_write_failed.into()),
                ),
                (
                    "linker_exit_code",
                    Answer::Int(payload.linker_exit_code.unwrap_or(0).into()),
                ),
                (
                    "compiler_generated_object_files",
                    texts(&payload.compiler_generated_object_files),
                ),
                ("support_object_files", texts(&payload.support_object_files)),
                ("system_libraries", texts(&payload.system_libraries)),
                ("user_libraries", texts(&payload.user_libraries)),
            ]);
        },
        CompilerMessageKind::DebugDump => {
            fields.push(("dump_text", text(&message.text)));
        },
        CompilerMessageKind::Complete => {
            let error_code = match payload.error_code {
                None => Answer::Int(0),
                Some(CompilerCompletionError::None) => text(b"NONE"),
                Some(CompilerCompletionError::CompilationFailed) => text(b"COMPILATION_FAILED"),
            };
            fields.extend([
                ("executable_name", text(&payload.executable_name)),
                ("error_code", error_code),
            ]);
        },
        CompilerMessageKind::Error => {},
        CompilerMessageKind::Uninitialized | CompilerMessageKind::PerformanceReport => {
            return Err(Fault::new(
                "this Compiler message kind has no event producer",
            ));
        },
    }
    Ok((name, fields, code_trees))
}

fn typechecked_fields(
    program: &dyn Program,
    payload: &jai_comptime_protocol::CompilerMessagePayload,
    checked: Option<&super::CheckedView>,
    session: Option<PreparedCodeGraph>,
) -> Result<PreparedTypecheckedFields, Fault> {
    if let (Some(graph), Some(data)) = (&session, &payload.code_tree) {
        let primary = graph.graph.primary();
        if data.owner != primary.owner().0 || data.version != primary.version().0 {
            return Err(Fault::new(
                "TYPECHECKED payload does not name its issued graph revision",
            ));
        }
    }
    // Detached Code is installed locally. Only a session pin grants body edits.
    let (local, publication) = if session.is_some() {
        (None, None)
    } else {
        prepare_typechecked_graph(program, payload)?
    };
    let graph = session.as_ref().or(local.as_ref());
    // A procedure or aggregate has a separate metadata-only declaration.
    // It describes the same checked root, without granting an editable pin.
    let declaration_type = match (checked, graph) {
        (Some(types), Some(graph)) if payload.declarations.len() == 1 => {
            types.descriptors.get(&graph.graph.primary().tree().root)
        },
        _ => None,
    };
    let declarations = payload
        .declarations
        .iter()
        .map(|entry| typechecked_declaration(entry, graph, declaration_type))
        .collect::<Result<Vec<_>, _>>()?;
    let all = payload
        .all
        .iter()
        .map(|node| {
            let graph = graph.ok_or_else(|| {
                Fault::new("TYPECHECKED all entries reference a missing CodeTree")
            })?;
            Ok(typechecked_node(
                graph.node(*node)?,
                graph.subexpressions(*node)?,
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let headers = payload
        .procedure_headers
        .iter()
        .map(|header| typechecked_header(header, graph))
        .collect::<Result<Vec<_>, _>>()?;
    let bodies = payload
        .procedure_bodies
        .iter()
        .map(|body| typechecked_body(body, session.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let structs = payload
        .structs
        .iter()
        .map(|entry| typechecked_struct(entry, graph))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PreparedTypecheckedFields {
        all,
        declarations,
        headers,
        bodies,
        structs,
        code_trees: publication,
    })
}

fn prepare_typechecked_graph(
    program: &dyn Program,
    payload: &jai_comptime_protocol::CompilerMessagePayload,
) -> Result<
    (
        Option<PreparedCodeGraph>,
        Option<PreparedCodeTreePublication>,
    ),
    Fault,
> {
    let Some(data) = payload.code_tree.as_ref() else {
        if payload
            .procedure_headers
            .iter()
            .any(|header| header.code_root.is_some())
            || payload
                .declarations
                .iter()
                .any(|entry| entry.code_root.is_some())
            || !payload.all.is_empty()
        {
            return Err(Fault::new(
                "TYPECHECKED entries reference a missing CodeTree",
            ));
        }
        return Ok((None, None));
    };
    let primary = (
        jai_codetree::CodeTreeOwnerId(data.owner),
        jai_codetree::CodeTreeVersion(data.version),
    );
    let trees = data
        .clone()
        .into_code_trees()
        .map_err(|error| Fault::new(format!("invalid TYPECHECKED CodeTree closure: {error}")))?;
    let cells = program
        .code_cells()
        .ok_or_else(|| Fault::new("TYPECHECKED CodeTree has no code-tree store"))?;
    let destination = cells
        .destination
        .ok_or_else(|| Fault::new("TYPECHECKED CodeTree has no destination store"))?;
    let owner = jai_semantic_model::MetadataOwnerId::from(destination.borrow().owner());
    let reservation = destination
        .borrow()
        .reserve_versions(trees.len())
        .map_err(|error| {
            Fault::new(format!(
                "cannot reserve TYPECHECKED CodeTree versions: {error:?}"
            ))
        })?;
    let mut remapped_versions = BTreeMap::new();
    for ((source_owner, source_version, _), version) in
        trees.iter().zip(reservation.versions().iter().copied())
    {
        if remapped_versions
            .insert(
                (
                    jai_codetree::CodeTreeOwnerId(*source_owner),
                    *source_version,
                ),
                version,
            )
            .is_some()
        {
            return Err(Fault::new(format!(
                "TYPECHECKED CodeTree closure repeats {}:{}",
                source_owner, source_version.0
            )));
        }
    }
    let version = remapped_versions
        .get(&primary)
        .copied()
        .ok_or_else(|| Fault::new("TYPECHECKED CodeTree closure omits its primary graph"))?;
    let mut drafts = Vec::with_capacity(trees.len());
    for (source_owner, source_version, mut tree) in trees {
        let expected =
            remapped_versions[&(jai_codetree::CodeTreeOwnerId(source_owner), source_version)];
        tree.version = expected;
        remap_code_tree_references(&mut tree, &remapped_versions, owner.into())?;
        tree.validate()
            .map_err(|error| Fault::new(format!("invalid remapped CodeTree: {error:?}")))?;
        drafts.push(tree);
    }
    let group = destination
        .borrow()
        .prepare_group(reservation, drafts)
        .map_err(|error| {
            Fault::new(format!(
                "cannot prepare TYPECHECKED CodeTree closure: {error:?}"
            ))
        })?;
    let primary = group
        .pin(version)
        .ok_or_else(|| Fault::new("TYPECHECKED CodeTree closure omits its primary graph"))?;
    let pinned_graph = jai_codetree::CodeGraphImage::close(primary, |reference_owner, version| {
        (reference_owner == owner.into())
            .then(|| group.pin(version))
            .flatten()
    })
    .map_err(|error| {
        Fault::new(format!(
            "cannot pin TYPECHECKED CodeTree closure: {error:?}"
        ))
    })?;
    let graph = PreparedCodeGraph {
        graph: Arc::new(pinned_graph),
        source_name: program.source_name().map(str::to_owned),
        view: None,
    };
    for header in &payload.procedure_headers {
        let Some(root) = header.code_root else {
            return Err(Fault::new(
                "TYPECHECKED CodeTree header is missing its graph root",
            ));
        };
        if graph
            .graph
            .primary()
            .tree()
            .node(jai_codetree::CodeNodeId(root))
            .is_err()
        {
            return Err(Fault::new(format!(
                "TYPECHECKED CodeTree header root {root} is missing"
            )));
        }
    }
    if let Some(root) = payload.all.iter().find(|root| {
        graph
            .graph
            .primary()
            .tree()
            .node(jai_codetree::CodeNodeId(**root))
            .is_err()
    }) {
        return Err(Fault::new(format!(
            "TYPECHECKED CodeTree all root {root} is missing"
        )));
    }
    Ok((
        Some(graph),
        Some(PreparedCodeTreePublication { destination, group }),
    ))
}

fn remap_code_tree_references(
    tree: &mut jai_codetree::CodeTree,
    versions: &BTreeMap<
        (jai_codetree::CodeTreeOwnerId, jai_codetree::CodeTreeVersion),
        jai_codetree::CodeTreeVersion,
    >,
    owner: jai_codetree::CodeTreeOwnerId,
) -> Result<(), Fault> {
    let remap = |reference: jai_codetree::CodeNodeReference| match reference {
        jai_codetree::CodeNodeReference::Local(node) => {
            Ok(jai_codetree::CodeNodeReference::Local(node))
        },
        jai_codetree::CodeNodeReference::Owned {
            owner: source_owner,
            handle,
        } => {
            let version = versions
                .get(&(source_owner, handle.version))
                .copied()
                .ok_or_else(|| {
                    Fault::new(format!(
                        "TYPECHECKED CodeTree reference {}:{} is absent from its closure",
                        source_owner.0, handle.version.0
                    ))
                })?;
            Ok(jai_codetree::CodeNodeReference::Owned {
                owner,
                handle: jai_codetree::CodeNodeHandle {
                    version,
                    node: handle.node,
                },
            })
        },
    };
    for node in &mut tree.nodes {
        node.enclosing_load = node.enclosing_load.map(remap).transpose()?;
        match &mut node.metadata {
            jai_codetree::CodeNodeData::For {
                macro_expansion_procedure_call,
                ..
            } => {
                *macro_expansion_procedure_call =
                    macro_expansion_procedure_call.map(remap).transpose()?;
            },
            jai_codetree::CodeNodeData::ProcedureBody { header } => {
                *header = header.map(remap).transpose()?;
            },
            _ => {},
        }
        if let Some(call) = node.procedure_call.as_mut() {
            call.resolved_procedure_expression =
                call.resolved_procedure_expression.map(remap).transpose()?;
            for reference in call.arguments_sorted.iter_mut().flatten() {
                *reference = remap(*reference)?;
            }
            call.macro_expansion_block = call.macro_expansion_block.map(remap).transpose()?;
        }
    }
    Ok(())
}

fn typechecked_declaration(
    entry: &TypecheckedCodeEntryData,
    graph: Option<&PreparedCodeGraph>,
    descriptor: Option<&super::WorkspaceDescriptor>,
) -> Result<Answer, Fault> {
    let children = if let Some(root) = entry.code_root {
        let graph = graph
            .ok_or_else(|| Fault::new("TYPECHECKED declaration requires its issued CodeTree"))?;
        let node = graph
            .graph
            .primary()
            .tree()
            .node(jai_codetree::CodeNodeId(root))
            .map_err(|e| Fault::new(e.to_string()))?;
        match node.kind {
            jai_codetree::CodeNodeKind::Declaration => {
                return Ok(typechecked_node(
                    graph.node(root)?,
                    graph.subexpressions(root)?,
                ));
            },
            // A grouped statement belongs in `all`, but its layout is not a
            // Code_Declaration. Keep the children and use the binding's metadata.
            jai_codetree::CodeNodeKind::CompoundDeclaration => graph.subexpressions(root)?,
            _ => {
                return Err(Fault::new(format!(
                    "TYPECHECKED root {root} is not a declaration"
                )));
            },
        }
    } else {
        empty_list()
    };
    Ok(typechecked_node(
        record([
            (
                "node",
                code_node(
                    "DECLARATION",
                    descriptor.map_or(Answer::TypeInfo(entry.type_info_id), |ty| {
                        Answer::IssuedTypeInfo(Box::new(ty.clone()))
                    }),
                    entry.location.as_ref(),
                    graph.and_then(|g| g.view.as_ref()?.load.as_ref()),
                ),
            ),
            ("name", Answer::Text(entry.name.clone())),
            ("notes", code_notes(&entry.notes)?),
        ]),
        children,
    ))
}

fn typechecked_node(expression: Answer, subexpressions: Answer) -> Answer {
    record([
        ("expression", expression),
        ("subexpressions", subexpressions),
    ])
}

fn typechecked_header(
    header: &TypecheckedProcedureHeaderData,
    graph: Option<&PreparedCodeGraph>,
) -> Result<Answer, Fault> {
    let root = header_expression(header, graph)?;
    Ok(record([
        ("expression", root),
        ("subexpressions", header_subexpressions(header, graph)?),
        (
            "foreign_library",
            Answer::Text(header.foreign_library.clone()),
        ),
        (
            "foreign_symbol",
            Answer::Text(header.foreign_symbol.clone()),
        ),
    ]))
}

fn header_expression(
    header: &TypecheckedProcedureHeaderData,
    graph: Option<&PreparedCodeGraph>,
) -> Result<Answer, Fault> {
    match (graph, header.code_root) {
        (Some(graph), Some(root)) => graph.node(root),
        (None, None) => Ok(record([
            (
                "node",
                code_node(
                    "PROCEDURE_HEADER",
                    Answer::TypeInfo(header.type_info_id),
                    header.location.as_ref(),
                    None,
                ),
            ),
            ("name", Answer::Text(header.name.clone())),
            ("notes", code_notes(&header.notes)?),
            (
                "procedure_flags",
                Answer::Int(header.procedure_flags.into()),
            ),
        ])),
        (Some(_), None) => Err(Fault::new(
            "TYPECHECKED header is missing its CodeTree graph root",
        )),
        (None, Some(_)) => Err(Fault::new(
            "TYPECHECKED header references a missing CodeTree",
        )),
    }
}

fn header_subexpressions(
    header: &TypecheckedProcedureHeaderData,
    graph: Option<&PreparedCodeGraph>,
) -> Result<Answer, Fault> {
    match (graph, header.code_root) {
        (Some(graph), Some(root)) => graph.subexpressions(root),
        (None, None) => Ok(empty_list()),
        (Some(_), None) => Err(Fault::new(
            "TYPECHECKED header is missing its CodeTree graph root",
        )),
        (None, Some(_)) => Err(Fault::new(
            "TYPECHECKED header references a missing CodeTree",
        )),
    }
}

fn typechecked_body(
    body: &TypecheckedCodeEntryData,
    issued: Option<&PreparedCodeGraph>,
) -> Result<Answer, Fault> {
    let Some(root) = body.code_root else {
        // Metadata-only events expose no editable node or inferred header identity.
        return Ok(typechecked_node(
            record([("header", Answer::Code(None))]),
            empty_list(),
        ));
    };
    let issued = issued
        .ok_or_else(|| Fault::new("TYPECHECKED body root requires an issued producer graph"))?;
    if !issued
        .graph
        .primary()
        .tree()
        .node(jai_codetree::CodeNodeId(root))
        .is_ok_and(|node| node.kind == jai_codetree::CodeNodeKind::ProcedureBody)
    {
        return Err(Fault::new(format!(
            "TYPECHECKED root {root} is not a procedure body in the issued graph"
        )));
    }
    Ok(typechecked_node(
        issued.node(root)?,
        issued.subexpressions(root)?,
    ))
}

fn typechecked_struct(
    entry: &TypecheckedCodeEntryData,
    graph: Option<&PreparedCodeGraph>,
) -> Result<Answer, Fault> {
    if let Some(root) = entry.code_root {
        let graph =
            graph.ok_or_else(|| Fault::new("TYPECHECKED struct requires its issued CodeTree"))?;
        graph
            .graph
            .primary()
            .node_of_kind(
                jai_codetree::CodeNodeId(root),
                jai_codetree::CodeNodeKind::Struct,
            )
            .map_err(|e| Fault::new(e.to_string()))?;
        return Ok(typechecked_node(
            graph.node(root)?,
            graph.subexpressions(root)?,
        ));
    }
    Ok(typechecked_node(
        typechecked_struct_record(entry)?,
        empty_list(),
    ))
}

fn typechecked_struct_record(entry: &TypecheckedCodeEntryData) -> Result<Answer, Fault> {
    Ok(record([
        (
            "node",
            code_node(
                "STRUCT",
                Answer::TypeInfo(None),
                entry.location.as_ref(),
                None,
            ),
        ),
        ("name", Answer::Text(entry.name.clone())),
        ("defined_type", Answer::TypeInfo(entry.type_info_id)),
        ("notes", code_notes(&entry.notes)?),
    ]))
}

fn code_node(
    kind: &str,
    type_info: Answer,
    location: Option<&TypecheckedProcedureHeaderLocation>,
    load: Option<&super::memory::StorageReference>,
) -> Answer {
    Answer::Record(vec![
        ("kind", Answer::Text(kind.as_bytes().to_vec())),
        ("node_flags", Answer::Int(0)),
        ("type", type_info),
        (
            "location",
            record([
                (
                    "enclosing_load",
                    load.cloned().map_or(Answer::Code(None), Answer::Pointer),
                ),
                (
                    "l0",
                    Answer::Int(location.map_or(0, |value| value.l0).into()),
                ),
                (
                    "c0",
                    Answer::Int(location.map_or(0, |value| value.c0).into()),
                ),
                (
                    "l1",
                    Answer::Int(location.map_or(0, |value| value.l1).into()),
                ),
                (
                    "c1",
                    Answer::Int(location.map_or(0, |value| value.c1).into()),
                ),
            ]),
        ),
        ("serial", Answer::Int(0)),
    ])
}

fn code_notes(notes: &[Vec<u8>]) -> Result<Answer, Fault> {
    Ok(Answer::List(
        notes
            .iter()
            .map(|note| {
                let text = jai_parse::decode_note_text(note)
                    .map_err(|error| Fault::new(format!("invalid note spelling: {error}")))?;
                Ok(record([("text", Answer::Text(text))]))
            })
            .collect::<Result<Vec<_>, Fault>>()?,
    ))
}

fn empty_list() -> Answer {
    Answer::List(Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_observations_refuse_unbacked_type_info_even_inside_code() {
        let tree = crate::code_fixtures::source_file(
            jai_base::UnitId(1),
            jai_base::FileId(1),
            b"a: int;",
            b"message.jai",
        );
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap();
        let mut payload = jai_comptime_protocol::CompilerMessagePayload {
            code_tree: Some(
                jai_comptime_protocol::TypecheckedCodeTreeData::from_graph(&graph).unwrap(),
            ),
            ..Default::default()
        };
        validate_workspace_payload(&payload).unwrap();
        let id = Some(jai_base::TypeInfoId::PublishedImage(7));
        payload.code_tree.as_mut().unwrap().nodes[0].type_info_id = id;
        assert!(validate_workspace_payload(&payload).is_err());
        payload.code_tree = None;
        payload.declarations.push(TypecheckedCodeEntryData {
            type_info_id: id,
            ..Default::default()
        });
        assert!(validate_workspace_payload(&payload).is_err());
    }

    #[test]
    fn a_compound_statement_is_not_a_typed_declaration_pointer() {
        let tree = crate::code_fixtures::source_file(
            jai_base::UnitId(1),
            jai_base::FileId(1),
            b"a, b: int;",
            b"compound.jai",
        );
        let root = tree
            .nodes
            .iter()
            .find(|node| node.kind == jai_codetree::CodeNodeKind::CompoundDeclaration)
            .unwrap()
            .id;
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = PreparedCodeGraph {
            graph: Arc::new(jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap()),
            source_name: None,
            view: None,
        };
        let entry = TypecheckedCodeEntryData {
            name: b"a".to_vec(),
            code_root: Some(root.0),
            ..Default::default()
        };
        let Answer::Record(fields) = typechecked_declaration(&entry, Some(&graph), None).unwrap()
        else {
            panic!("expected a declaration wrapper");
        };
        let [
            ("expression", Answer::Record(decl)),
            ("subexpressions", Answer::List(children)),
        ] = fields.as_slice()
        else {
            panic!("expected a separate declaration with issued children");
        };
        assert!(
            decl.iter().any(|(key, value)| *key == "name"
                && matches!(value, Answer::Text(name) if name == b"a"))
        );
        assert!(!children.is_empty());
        let not_a_decl = TypecheckedCodeEntryData {
            code_root: Some(graph.graph.primary().tree().root.0),
            ..entry
        };
        assert!(typechecked_declaration(&not_a_decl, Some(&graph), None).is_err());
    }

    #[test]
    fn editable_body_uses_the_producer_revision_and_node_not_its_name() {
        let source = b"same :: () { return; }";
        let tree = crate::code_fixtures::source_file(
            jai_base::UnitId(1),
            jai_base::FileId(1),
            source,
            b"body.jai",
        );
        let body = tree
            .nodes
            .iter()
            .find(|node| node.kind == jai_codetree::CodeNodeKind::ProcedureBody)
            .unwrap()
            .id;
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store.publish(tree).unwrap();
        let graph = PreparedCodeGraph {
            graph: Arc::new(jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap()),
            source_name: None,
            view: None,
        };
        let mut entry = TypecheckedCodeEntryData {
            name: b"not the procedure name".to_vec(),
            code_root: Some(body.0),
            ..Default::default()
        };
        assert!(typechecked_body(&entry, None).is_err());
        let Answer::Record(fields) = typechecked_body(&entry, Some(&graph)).unwrap() else {
            panic!("expected entry")
        };
        let [
            ("expression", Answer::CodeReference(reference)),
            ("subexpressions", Answer::List(children)),
        ] = fields.as_slice()
        else {
            panic!("expected an issued expression")
        };
        assert!(reference.captured().graph().primary().same_revision(&pin));
        assert_eq!(reference.value().node().node, body);
        assert!(!children.is_empty());
        entry.code_root = Some(pin.tree().root.0);
        assert!(typechecked_body(&entry, Some(&graph)).is_err());
    }
}
