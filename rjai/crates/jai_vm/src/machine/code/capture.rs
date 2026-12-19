//! Capture the current ordinary-memory syntax graph before publishing a successor.
//!
//! Pointer identity is local to one capture. Syntax traversal distinguishes
//! active nodes from completed shared children; non-owning links reserve their
//! targets and are drained separately. Only issued storage supplies provenance.

use std::collections::{BTreeMap, BTreeSet};

use jai_base::HashMap;
use jai_codetree::{
    CodeChildRole as Role, CodeLiteralValue, CodeNode, CodeNodeChild, CodeNodeDataValue,
    CodeNodeId, CodeNodeKind, CodeNodeReference, CodePresentation, CodeTree,
};
use jai_comptime_protocol::{CodeLiteralValueFlags, LiteralCategory};
use jai_jir::CodeMember;
use jai_semantic_model::{PrimitiveType, Type};

use super::super::exec::ResolvedPlace;
use super::super::{Fault, Image, Machine, OwnedCodeReference};
use super::fields::FieldValue;
use super::view::CodeViewLayout;

enum Visit {
    Reserved {
        pointer: ResolvedPlace,
        kind: CodeNodeKind,
        source: Option<OwnedCodeReference>,
    },
    Active,
    Complete {
        node: usize,
        changed: bool,
        identity_changed: bool,
    },
}

struct Entry {
    visit: Visit,
}

enum EdgeTarget {
    Pointer(ResolvedPlace),
    Introduced(CodeNodeId),
}

#[derive(PartialEq, Eq)]
enum EdgeIdentity {
    Pointer(u64),
    Introduced(CodeNodeId),
}

impl EdgeTarget {
    fn identity(&self) -> EdgeIdentity {
        match self {
            Self::Pointer(pointer) => EdgeIdentity::Pointer(pointer.address()),
            Self::Introduced(node) => EdgeIdentity::Introduced(*node),
        }
    }
}

// A foreign callback can enter on a thread without a compiler stack. Keep
// unfinished parents on the heap until their children have been reconciled.
struct PendingSyntax {
    node: CodeNode,
    source: Option<OwnedCodeReference>,
    edges: std::vec::IntoIter<(Role, EdgeTarget)>,
    expected_edges: BTreeMap<Role, EdgeIdentity>,
    actual_edges: BTreeMap<Role, EdgeIdentity>,
    modifiers: BTreeMap<Role, jai_codetree::CodeArgumentModifier>,
    modifiers_changed: bool,
    syntax_references: Vec<(
        jai_codetree::CodeNodeReferenceField,
        Option<ResolvedPlace>,
        bool,
    )>,
}

struct Capture<'m, 'i> {
    machine: &'m mut Machine,
    image: Image<'i>,
    layout: &'m CodeViewLayout,
    addresses: HashMap<u64, CodeNodeId>,
    entries: Vec<Entry>,
    nodes: Vec<CodeNode>,
}

impl Machine {
    /// Capture a root or interior node into owned syntax, without publication.
    ///
    /// # Safety
    /// Foreign records and their active syntax fields must obey the canonical
    /// Compiler ABI: readable, initialized and synchronized for this synchronous
    /// operation. Managed references are checked by the existing memory owner.
    pub(super) unsafe fn capture_code_pointer(
        &mut self,
        image: &Image<'_>,
        pointer: ResolvedPlace,
        donor: Option<std::sync::Arc<jai_codetree::CodeNodeSource>>,
    ) -> Result<CodeTree, Fault> {
        let layout = self.code_view_layout(image)?;
        let mut capture = Capture {
            machine: self,
            image: *image,
            layout: &layout,
            addresses: HashMap::default(),
            entries: Vec::new(),
            nodes: Vec::new(),
        };
        // SAFETY: the root record is covered by the caller's ABI custody.
        let root = unsafe { capture.reserve(pointer)? };
        // SAFETY: the caller retains the graph's typed ABI custody throughout
        // syntax traversal and the subsequent non-owning-reference drain.
        unsafe { capture.syntax(root)? };
        // Only owned syntax has completed. References drained below are not
        // children and must not silently acquire the caller's lookup scope.
        if let Some(donor) = donor {
            for node in &mut capture.nodes {
                if donor.supplies_scope_of(node) {
                    continue;
                }
                node.lookup_scope = Some(std::sync::Arc::clone(&donor));
                let Visit::Complete {
                    changed,
                    identity_changed,
                    ..
                } = &mut capture.entries[node.id.0 as usize].visit
                else {
                    unreachable!("completed nodes have a reservation");
                };
                *changed = true;
                *identity_changed = true;
            }
        }
        let mut cursor = 0;
        while cursor < capture.entries.len() {
            let id = CodeNodeId(cursor as u32);
            cursor += 1;
            if matches!(capture.entries[id.0 as usize].visit, Visit::Reserved { .. }) {
                // SAFETY: references are drawn from the same retained input graph.
                unsafe { capture.syntax(id)? };
            }
        }
        let mut changed = BTreeSet::new();
        let mut identity_changed = BTreeSet::new();
        for (index, entry) in capture.entries.into_iter().enumerate() {
            let Visit::Complete {
                changed: differs,
                identity_changed: identity,
                ..
            } = entry.visit
            else {
                return Err(Fault::new("Code capture left an unfinished syntax node"));
            };
            let id = CodeNodeId(index as u32);
            if differs {
                changed.insert(id);
            }
            if identity {
                identity_changed.insert(id);
            }
        }
        // Traversal completes nodes out of order. All reservations are now
        // complete, so their IDs form a permutation of this dense storage.
        for index in 0..capture.nodes.len() {
            loop {
                let target = capture.nodes[index].id.0 as usize;
                if target == index {
                    break;
                }
                capture.nodes.swap(index, target);
            }
        }
        let mut tree = CodeTree::from_syntax(root, capture.nodes)
            .map_err(|error| Fault::new(format!("cannot assemble Code syntax: {error}")))?;
        tree.invalidate_captured_changes(&changed, &identity_changed);
        tree.extract_subgraph(root)
            .map_err(|error| Fault::new(format!("invalid Code syntax: {error}")))
    }
}

impl Capture<'_, '_> {
    fn complete(&mut self, node: CodeNode, changed: bool, identity_changed: bool) -> Visit {
        let index = self.nodes.len();
        self.nodes.push(node);
        Visit::Complete {
            node: index,
            changed,
            identity_changed,
        }
    }

    // Both names refer to one authored binder only while both ordinary
    // pointers still select its original type and aggregate. Compare edits
    // before applying a donor scope (which also changes lookup identity).
    fn aggregate_name(
        &mut self,
        node: &mut CodeNode,
        source: &OwnedCodeReference,
        original: &CodeNode,
    ) -> Result<(), Fault> {
        let Some(ty) = node.child(Role::DeclarationType) else {
            return Ok(());
        };
        let Visit::Complete { node: index, .. } = self.entries[ty.0 as usize].visit else {
            unreachable!()
        };
        if self.nodes[index].kind != CodeNodeKind::TypeInstantiation {
            return Ok(());
        }
        let Some(child) = self.nodes[index].child(Role::TypeValuedExpression) else {
            return Ok(());
        };
        let Visit::Complete {
            node: index,
            identity_changed,
            ..
        } = self.entries[child.0 as usize].visit
        else {
            unreachable!()
        };
        let nested = &self.nodes[index];
        if !matches!(nested.kind, CodeNodeKind::Struct | CodeNodeKind::Enum) {
            return Ok(());
        }
        let renamed = node.text != original.text;
        if !renamed && !identity_changed {
            return Ok(());
        }
        let value = source.value();
        let pin = source
            .captured()
            .graph()
            .tree(value.owner().into(), value.node().version)
            .ok_or_else(|| Fault::new("Code capture lost its source pin"))?;
        let Some(aggregate) = pin.declared_aggregate(original.id) else {
            return Ok(());
        };
        let pointer = self.original_pointer(source, CodeNodeReference::Local(aggregate))?;
        if self.addresses.get(&pointer.address()) != Some(&child) {
            return Ok(());
        }
        match (renamed, identity_changed) {
            (true, true) if node.text != nested.text => {
                return Err(Fault::new(
                    "Conflicting Code_Declaration.name and aggregate name edits: set both names alike or edit only one",
                ));
            },
            (false, true) => node.text.clone_from(&nested.text),
            (true, false) => {
                self.nodes[index].text.clone_from(&node.text);
                // invalidate_captured_changes follows all parents, including
                // other occurrences of a shared type, before publication.
                self.entries[child.0 as usize].visit = Visit::Complete {
                    node: index,
                    changed: true,
                    identity_changed: true,
                };
            },
            _ => {},
        }
        Ok(())
    }

    /// Reconcile a directive's named ordinary field with its retained literal
    /// syntax node. A scalar edit introduces a fresh path node, never mutates a
    /// shared captured child. Nonliteral expressions retain their syntax.
    fn directive_path(
        &mut self,
        node: &mut CodeNode,
        original: Option<&CodeNode>,
        edge_identities: &mut BTreeMap<Role, EdgeIdentity>,
    ) -> Result<(), Fault> {
        let Some(name) = node.metadata.directive_path_name() else {
            return Ok(());
        };
        // A quoted `#import,dir;` can be edited before admission. Do not
        // invent an empty literal when its ordinary name is still absent.
        if node.has_omitted_module_path() {
            return Ok(());
        }
        let baseline = original
            .and_then(|node| node.metadata.directive_path_name())
            .unwrap_or_default();
        let role = Role::DirectivePathExpression(0);
        let child = node.child(role);
        let literal = child.and_then(|child| match &self.entries[child.0 as usize].visit {
            Visit::Complete { node, .. } => match &self.nodes[*node].literal {
                Some(CodeLiteralValue::String(text)) => Some(text.clone()),
                _ => None,
            },
            _ => None,
        });
        let selected = if let Some(literal) = &literal {
            reconcile_mirrors(name.to_vec(), literal.clone(), baseline.to_vec())
                .map_err(|_| Fault::new("Code directive has conflicting path/name edits"))?
        } else if child.is_some() && name == baseline {
            node.metadata
                .directive_path_name_mut()
                .expect("path metadata")
                .clear();
            return Ok(());
        } else {
            name.to_vec()
        };
        if literal.as_deref() != Some(selected.as_slice()) {
            let id = CodeNodeId(
                u32::try_from(self.entries.len())
                    .map_err(|_| Fault::new("Code graph exceeds its node identity space"))?,
            );
            let mut path = CodeNode::unbound(id, CodeNodeKind::Literal);
            path.text = Some(jai_parse::quote_string_literal(&selected));
            path.literal = Some(CodeLiteralValue::String(selected.clone()));
            let visit = self.complete(path, true, true);
            self.entries.push(Entry { visit });
            if let Some(edge) = node.child_edges.iter_mut().find(|edge| edge.role == role) {
                edge.node = id;
            } else {
                node.child_edges.push(CodeNodeChild {
                    role,
                    node: id,
                    modifier: Default::default(),
                });
            }
            edge_identities.insert(role, EdgeIdentity::Introduced(id));
        }
        *node
            .metadata
            .directive_path_name_mut()
            .expect("path metadata") = selected;
        Ok(())
    }

    /// # Safety
    /// The active literal category and its initialized payload remain live.
    unsafe fn literal(
        &mut self,
        node: &mut CodeNode,
        edges: &mut Vec<(Role, EdgeTarget)>,
        fields: LiteralFields,
        source: Option<&OwnedCodeReference>,
    ) -> Result<(), Fault> {
        let kind = fields
            .kind
            .ok_or_else(|| Fault::new("Code_Literal has no category"))?;
        let values = fields
            .values
            .ok_or_else(|| Fault::new("Code_Literal has no values"))?;
        // SAFETY: the category is the active literal discriminator.
        let raw_category = unsafe { kind.integer()? };
        let invalid_category =
            || Fault::new(format!("Code literal has invalid category {raw_category}"));
        let category =
            LiteralCategory::from_abi_value(raw_category as i64).ok_or_else(invalid_category)?;
        let original = source
            .map(|source| {
                crate::CodeTreeRuntime::from_graph(source.captured().graph())
                    .literal_values(source.value())
            })
            .transpose()
            .map_err(|error| Fault::new(format!("invalid literal source: {error}")))?;
        let baseline = original.as_ref();
        let literal = match category {
            LiteralCategory::Number | LiteralCategory::Boolean => {
                let word = values.field(self.machine, &self.image, "_u64")?;
                // SAFETY: the active numeric payload initializes this one word.
                let word = unsafe { word.integer()? };
                if category == LiteralCategory::Boolean {
                    CodeLiteralValue::Other(if word != 0 { "true" } else { "false" }.into())
                } else {
                    let floating = values.field(self.machine, &self.image, "_float64")?;
                    let nested_flags = values.field(self.machine, &self.image, "value_flags")?;
                    let flags = fields
                        .flags
                        .ok_or_else(|| Fault::new("Code_Literal has no payload flags"))?;
                    // SAFETY: the active number payload supplies these initialized leaves.
                    let (floating, flags) = unsafe {
                        (
                            floating.integer()?,
                            reconcile_mirrors(
                                CodeLiteralValueFlags::from_bits_retain(flags.integer()?),
                                CodeLiteralValueFlags::from_bits_retain(nested_flags.integer()?),
                                baseline
                                    .map_or_else(CodeLiteralValueFlags::empty, |value| value.flags),
                            )?,
                        )
                    };
                    let float_changed =
                        floating != baseline.map_or(0, |value| value.float64.to_bits());
                    // The two integer names alias. Only the flag distinguishes
                    // a negative edit from an unsigned word with the high bit set.
                    let integer = if flags.contains(CodeLiteralValueFlags::MINUS_SIGN) {
                        CapturedNumber::Signed(word as i64)
                    } else {
                        CapturedNumber::Unsigned(word)
                    };
                    let integer_changed = word != baseline.map_or(0, |value| value.integer_word());
                    let number = if float_changed && integer_changed {
                        if integer.as_float().to_bits() != floating {
                            return Err(Fault::new(
                                "Code literal has conflicting integer and floating edits",
                            ));
                        }
                        if flags.contains(CodeLiteralValueFlags::FLOAT) {
                            CapturedNumber::Float(f64::from_bits(floating))
                        } else {
                            integer
                        }
                    } else if float_changed
                        || (!integer_changed && flags.contains(CodeLiteralValueFlags::FLOAT))
                    {
                        CapturedNumber::Float(f64::from_bits(floating))
                    } else {
                        integer
                    };
                    if !float_changed
                        && !integer_changed
                        && baseline.is_some_and(|before| before.flags == flags)
                        && matches!(node.literal, Some(CodeLiteralValue::Number { .. }))
                    {
                        node.literal.clone().expect("number just selected")
                    } else {
                        number.literal()
                    }
                }
            },
            LiteralCategory::String | LiteralCategory::Character => {
                let primary = fields
                    .string
                    .ok_or_else(|| Fault::new("Code_Literal has no text payload"))?;
                let nested = values.field(self.machine, &self.image, "_string")?;
                // SAFETY: the selected category supplies initialized string descriptors and backing.
                let text = unsafe {
                    reconcile_mirrors(
                        primary.text(self.machine, &self.image)?,
                        nested.text(self.machine, &self.image)?,
                        baseline.map_or_else(Vec::new, |value| value.string.clone()),
                    )?
                };
                if category == LiteralCategory::String {
                    CodeLiteralValue::String(text)
                } else {
                    CodeLiteralValue::Character(text)
                }
            },
            LiteralCategory::Pointer => CodeLiteralValue::Null,

            LiteralCategory::TypeInfo => {
                return Err(Fault::new(
                    "Code_Literal TYPE_INFO cannot be recaptured as source syntax",
                ));
            },
            LiteralCategory::Struct => {
                let info = values.field(self.machine, &self.image, "struct_literal_info")?;
                let arguments = info.field(self.machine, &self.image, "arguments")?;
                let ty = info.field(self.machine, &self.image, "type_expression")?;
                // SAFETY: this category selects the struct-literal syntax payload.
                unsafe {
                    self.list_edges(edges, Role::StructLiteralArgument(0), &arguments)?;
                    set_edge(
                        edges,
                        Role::StructLiteralTypeExpression,
                        ty.pointer(&self.image)?,
                    );
                }
                CodeLiteralValue::StructLiteral
            },
            LiteralCategory::Array => {
                let info = values.field(self.machine, &self.image, "array_literal_info")?;
                let members = info.field(self.machine, &self.image, "array_members")?;
                let element = info.field(self.machine, &self.image, "element_type")?;
                let alignment = info.field(self.machine, &self.image, "alignment")?;
                // SAFETY: this category selects the array-literal syntax payload.
                unsafe {
                    self.list_edges(edges, Role::ArrayLiteralMember(0), &members)?;
                    set_edge(
                        edges,
                        Role::ArrayLiteralElementType,
                        element.pointer(&self.image)?,
                    );
                    set_edge(
                        edges,
                        Role::ArrayLiteralAlignment,
                        alignment.pointer(&self.image)?,
                    );
                }
                CodeLiteralValue::ArrayLiteral
            },
            LiteralCategory::Other if matches!(node.literal, Some(CodeLiteralValue::Other(_))) => {
                node.literal.clone().expect("retained extension literal")
            },
            LiteralCategory::Other | LiteralCategory::Uninitialized => {
                return Err(invalid_category());
            },
        };
        edges.retain(|(role, _)| match role {
            Role::StructLiteralArgument(_) | Role::StructLiteralTypeExpression => {
                category == LiteralCategory::Struct
            },
            Role::ArrayLiteralMember(_)
            | Role::ArrayLiteralElementType
            | Role::ArrayLiteralAlignment => category == LiteralCategory::Array,
            _ => true,
        });
        if node.literal.as_ref() != Some(&literal) {
            node.text = literal.spelling();
        }
        node.literal = Some(literal);
        Ok(())
    }

    /// # Safety
    /// The list and its elements obey the retained typed Compiler ABI.
    unsafe fn list_edges(
        &mut self,
        edges: &mut Vec<(Role, EdgeTarget)>,
        family: Role,
        value: &FieldValue,
    ) -> Result<(), Fault> {
        edges.retain(|(role, _)| !family.same_family(*role));
        // SAFETY: the caller retains this active list and its pointer elements.
        for (index, element) in unsafe { value.elements(self.machine, &self.image)? }
            .iter()
            .enumerate()
        {
            let index = u32::try_from(index)
                .map_err(|_| Fault::new("Code child index exceeds its identity space"))?;
            let role = family
                .with_index(index)
                .ok_or_else(|| Fault::new("Code child list has a scalar role"))?;
            // SAFETY: each element is an active node pointer in the typed list.
            let pointer = unsafe { element.pointer(&self.image)? }
                .ok_or_else(|| Fault::new("Code syntax child list contains a null node"))?;
            edges.push((role, EdgeTarget::Pointer(pointer)));
        }
        Ok(())
    }

    /// # Safety
    /// The argument records and their active pointer fields remain live.
    unsafe fn argument_edges(
        &mut self,
        edges: &mut Vec<(Role, EdgeTarget)>,
        operation: CodeMember,
        value: &FieldValue,
    ) -> Result<(), Fault> {
        let (expressions, names) = if operation == CodeMember::ProcedureArguments {
            (Role::CallArgumentExpression(0), Role::CallArgumentName(0))
        } else {
            (
                Role::ReturnArgumentExpression(0),
                Role::ReturnArgumentName(0),
            )
        };
        edges.retain(|(role, _)| !expressions.same_family(*role) && !names.same_family(*role));
        // SAFETY: the caller supplies initialized argument records.
        for (index, argument) in unsafe { value.elements(self.machine, &self.image)? }
            .iter()
            .enumerate()
        {
            let index = u32::try_from(index)
                .map_err(|_| Fault::new("Code argument index exceeds its identity space"))?;
            let expression = argument.field(self.machine, &self.image, "expression")?;
            let name = argument.field(self.machine, &self.image, "name")?;
            // SAFETY: these are the argument record's active pointer fields.
            let expression = unsafe { expression.pointer(&self.image)? }
                .ok_or_else(|| Fault::new("Code argument has no expression"))?;
            edges.push((
                expressions
                    .with_index(index)
                    .expect("indexed argument family"),
                EdgeTarget::Pointer(expression),
            ));
            // SAFETY: a missing argument name is represented by an initialized null.
            if let Some(pointer) = unsafe { name.pointer(&self.image)? } {
                edges.push((
                    names.with_index(index).expect("indexed name family"),
                    EdgeTarget::Pointer(pointer),
                ));
            }
        }
        Ok(())
    }

    /// # Safety
    /// The note value records and their text descriptors obey the Compiler ABI.
    unsafe fn note_edges(
        &mut self,
        edges: &mut Vec<(Role, EdgeTarget)>,
        operation: CodeMember,
        value: &FieldValue,
        source: Option<&OwnedCodeReference>,
        original: Option<&CodeNode>,
    ) -> Result<(), Fault> {
        let family = match operation {
            CodeMember::DeclarationNotes => Role::DeclarationNote(0),
            CodeMember::ProcedureHeaderNotes => Role::ProcedureHeaderNote(0),
            CodeMember::StructNotes => Role::StructNote(0),
            CodeMember::EnumNotes => Role::EnumNote(0),
            _ => return Err(Fault::new("invalid Code note-list operation")),
        };
        edges.retain(|(role, _)| !family.same_family(*role));
        // SAFETY: the caller retains the value-record list and all text backing.
        for (index, note) in unsafe { value.elements(self.machine, &self.image)? }
            .iter()
            .enumerate()
        {
            // SAFETY: canonical note lists contain either initialized value
            // records or live pointers to those ordinary records.
            let indirect = unsafe { note.pointee(self.machine, &self.image)? };
            let note = indirect.as_ref().unwrap_or(note);
            let index = u32::try_from(index)
                .map_err(|_| Fault::new("Code note index exceeds its identity space"))?;
            let role = family.with_index(index).expect("indexed note family");
            let text = note.field(self.machine, &self.image, "text")?;
            // SAFETY: text is the initialized note descriptor selected above.
            let text = unsafe { text.text(self.machine, &self.image)? };
            let preserved = if let (Some(source), Some(original)) = (source, original) {
                if let Some(child) = original.child(role) {
                    let selected = source.value();
                    let pin = source
                        .captured()
                        .graph()
                        .tree(selected.owner().into(), selected.node().version)
                        .ok_or_else(|| Fault::new("Code notes lost their retained source"))?;
                    let before = pin.tree().node(child).map_err(|error| {
                        Fault::new(format!("Code note source is invalid: {error}"))
                    })?;
                    if before
                        .note_text()
                        .map_err(|error| Fault::new(format!("invalid Code note: {error}")))?
                        .as_deref()
                        == Some(text.as_slice())
                    {
                        Some(self.original_pointer(source, CodeNodeReference::Local(child))?)
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };
            let target = if let Some(pointer) = preserved {
                EdgeTarget::Pointer(pointer)
            } else {
                let id = CodeNodeId(
                    u32::try_from(self.entries.len())
                        .map_err(|_| Fault::new("Code graph exceeds its node identity space"))?,
                );
                let mut node = CodeNode::unbound(id, CodeNodeKind::Note);
                node.text = Some(format!("@{}", jai_parse::quote_string_literal(&text)));
                let visit = self.complete(node, true, true);
                self.entries.push(Entry { visit });
                EdgeTarget::Introduced(id)
            };
            edges.push((role, target));
        }
        Ok(())
    }

    /// # Safety
    /// `pointer` names a live typed Code record in this capture's input.
    unsafe fn reserve(&mut self, pointer: ResolvedPlace) -> Result<CodeNodeId, Fault> {
        let address = pointer.address();
        if address == 0 {
            return Err(Fault::new("compiler_get_code root is null"));
        }
        if let Some(id) = self.addresses.get(&address) {
            return Ok(*id);
        }
        // SAFETY: reservation reads only the initialized kind discriminator.
        let (kind, source) = unsafe { self.machine.read_code_kind(self.layout, &pointer)? };
        let record = self.layout.record(&kind)?;
        if !address.is_multiple_of(record.align) {
            return Err(Fault::new(
                "a Code node does not have its canonical record alignment",
            ));
        }
        let id = CodeNodeId(
            u32::try_from(self.entries.len())
                .map_err(|_| Fault::new("Code graph exceeds its node identity space"))?,
        );
        self.addresses.insert(address, id);
        self.entries.push(Entry {
            visit: Visit::Reserved {
                pointer,
                kind,
                source,
            },
        });
        Ok(id)
    }

    fn original_pointer(
        &self,
        source: &OwnedCodeReference,
        reference: CodeNodeReference,
    ) -> Result<ResolvedPlace, Fault> {
        let selected = source.value();
        let (owner, handle) = match reference {
            CodeNodeReference::Local(node) => (selected.owner(), jai_codetree::CodeNodeHandle {
                version: selected.node().version,
                node,
            }),
            CodeNodeReference::Owned { owner, handle } => (owner.into(), handle),
        };
        let pin = source
            .captured()
            .graph()
            .tree(owner.into(), handle.version)
            .ok_or_else(|| Fault::new("Code provenance reference escaped its retained graph"))?;
        let values = self.machine.code_values();
        let view = values
            .views
            .get(&pin.revision_identity())
            .filter(|view| view.pin.same_revision(pin))
            .ok_or_else(|| Fault::new("Code provenance reference has no admitted memory view"))?;
        let pointer = view
            .nodes
            .get(handle.node.0 as usize)
            .ok_or_else(|| Fault::new("Code provenance reference has no node storage"))?;
        Ok(ResolvedPlace::Storage(pointer.clone()))
    }

    fn reference(
        &mut self,
        source: &OwnedCodeReference,
        reference: CodeNodeReference,
    ) -> Result<CodeNodeReference, Fault> {
        let pointer = self.original_pointer(source, reference)?;
        // SAFETY: this target belongs to an issued, world-retained ordinary view.
        unsafe { self.reserve(pointer) }.map(CodeNodeReference::Local)
    }

    /// # Safety
    /// `id` belongs to the retained live ABI graph supplied to the capture.
    unsafe fn syntax(&mut self, id: CodeNodeId) -> Result<(), Fault> {
        if jai_base::stack_floor_is_configured() && jai_base::stack_exhausted() {
            return Err(Fault::compiler_stack());
        }
        // SAFETY: the root and every selected child remain in the caller's graph.
        let mut pending = vec![unsafe { self.begin_syntax(id)? }];
        while let Some(parent) = pending.last_mut() {
            let Some((role, target)) = parent.edges.next() else {
                // SAFETY: the same retained records supply the non-owning links.
                unsafe { self.finish_syntax(pending.pop().expect("active parent"))? };
                continue;
            };
            let child = match target {
                // SAFETY: syntax fields retain typed pointers under the caller's ABI contract.
                EdgeTarget::Pointer(pointer) => unsafe { self.reserve(pointer)? },
                EdgeTarget::Introduced(node) => node,
            };
            parent.node.child_edges.push(CodeNodeChild {
                modifier: parent.modifiers[&role],
                role,
                node: child,
            });
            match self.entries[child.0 as usize].visit {
                Visit::Active => return Err(Fault::new("Code syntax contains a child cycle")),
                Visit::Complete { .. } => {},
                // SAFETY: this edge belongs to the retained input graph.
                Visit::Reserved { .. } => pending.push(unsafe { self.begin_syntax(child)? }),
            }
        }
        Ok(())
    }

    /// # Safety
    /// The reserved record belongs to the live ABI graph supplied to the capture.
    unsafe fn begin_syntax(&mut self, id: CodeNodeId) -> Result<PendingSyntax, Fault> {
        let Visit::Reserved {
            pointer,
            kind,
            source,
        } = std::mem::replace(&mut self.entries[id.0 as usize].visit, Visit::Active)
        else {
            unreachable!("the reserved state was just selected")
        };
        let record = self.layout.record(&kind)?;
        let bytes = pointer.read(&self.machine.memory, record.size as usize)?;
        let original = source.as_ref().map(original_node).transpose()?;
        let mut node = original
            .cloned()
            .unwrap_or_else(|| CodeNode::unbound(id, kind.clone()));
        node.id = id;
        node.kind = kind.clone();
        node.semantic_declaration_id = None;
        if let Some(source) = &source {
            let value = source.value();
            let pin = source
                .captured()
                .graph()
                .tree(value.owner().into(), value.node().version)
                .ok_or_else(|| Fault::new("Code capture lost its source pin"))?;
            node.source = pin
                .syntax_source(value.node().node)
                .map_err(|error| Fault::new(format!("cannot retain Code source: {error}")))?;
            if matches!(node.presentation, CodePresentation::Parsed) {
                node.presentation = CodePresentation::SourceSlots(
                    pin.presentation_slots(value.node().node).map_err(|error| {
                        Fault::new(format!("cannot retain Code occurrences: {error}"))
                    })?,
                );
            }
        }
        if original.is_some_and(|original| original.kind != kind) {
            node.metadata = jai_codetree::CodeNodeData::for_kind(&kind);
            node.literal = None;
            node.text = None;
        }
        let mut edges = Vec::new();
        if let (Some(source), Some(original)) = (&source, original) {
            for edge in &original.child_edges {
                if edge.role.valid_for(&kind) {
                    edges.push((
                        edge.role,
                        EdgeTarget::Pointer(
                            self.original_pointer(source, CodeNodeReference::Local(edge.node))?,
                        ),
                    ));
                }
            }
        }
        let expected_edges = edges
            .iter()
            .map(|(role, target)| (*role, target.identity()))
            .collect::<BTreeMap<_, _>>();
        let expected_modifiers = original
            .into_iter()
            .flat_map(|node| &node.child_edges)
            .filter(|edge| edge.role.valid_for(&kind))
            .map(|edge| (edge.role, edge.modifier))
            .collect::<BTreeMap<_, _>>();
        let mut modifiers = expected_modifiers.clone();
        let mut literal = LiteralFields::default();
        let mut syntax_references = Vec::new();
        for field in &record.fields {
            let value = FieldValue {
                ty: field.ty,
                value: bytes
                    .project(field.offset..field.offset + field.size)
                    .map_err(|error| Fault::new(error.to_string()))?,
            };
            // SAFETY: the record's admitted layout selects its active syntax
            // fields. Deferred literal members are read only for their tag.
            unsafe {
                match field.operation {
                    CodeMember::NodeFlags => {
                        node.flags =
                            jai_codetree::CodeNodeFlags::from_bits_retain(value.integer()? as u32);
                    },
                    CodeMember::OperatorType => {
                        let value = value.integer()? as u32;
                        node.operator_type =
                            if kind == CodeNodeKind::CompoundDeclaration && value == 0 {
                                None
                            } else {
                                Some(value)
                            };
                    },
                    CodeMember::IdentName | CodeMember::NodeName => {
                        let text = String::from_utf8(value.text(self.machine, &self.image)?)
                            .map_err(|_| Fault::new("Code syntax names must be UTF-8"))?;
                        let before = source
                            .as_ref()
                            .map(|source| {
                                let reader =
                                    crate::CodeTreeRuntime::from_graph(source.captured().graph());
                                if field.operation == CodeMember::IdentName {
                                    reader.identifier_name(source.value())
                                } else {
                                    reader.node_name(source.value())
                                }
                            })
                            .transpose()
                            .map_err(|error| {
                                Fault::new(format!("Code name source failed: {error}"))
                            })?;
                        if before.as_deref() != Some(text.as_str()) {
                            node.text = Some(text);
                        }
                    },
                    CodeMember::LiteralString => literal.string = Some(value),
                    CodeMember::LiteralValueType => literal.kind = Some(value),
                    CodeMember::LiteralValueFlags { .. } => literal.flags = Some(value),
                    CodeMember::LiteralValues { .. } => literal.values = Some(value),
                    CodeMember::Child(role) => set_edge(
                        &mut edges,
                        kind.schema_child_role(role),
                        value.pointer(&self.image)?,
                    ),
                    CodeMember::ChildList(role) => self.list_edges(&mut edges, role, &value)?,
                    CodeMember::DeclarationExpression => {
                        set_edge(
                            &mut edges,
                            Role::DeclarationExpression,
                            value.pointer(&self.image)?,
                        );
                    },
                    CodeMember::DeclarationTypeInst => set_edge(
                        &mut edges,
                        Role::DeclarationType,
                        value.pointer(&self.image)?,
                    ),
                    CodeMember::ProcedureExpression => set_edge(
                        &mut edges,
                        Role::CallProcedureExpression,
                        value.pointer(&self.image)?,
                    ),
                    CodeMember::ProcedureHeaderBody => set_edge(
                        &mut edges,
                        Role::ProcedureHeaderBody,
                        value.pointer(&self.image)?,
                    ),
                    CodeMember::ProcedureHeaderArguments => {
                        self.list_edges(&mut edges, Role::ProcedureParameter(0), &value)?
                    },
                    CodeMember::ProcedureHeaderReturns => {
                        self.list_edges(&mut edges, Role::ProcedureReturn(0), &value)?
                    },
                    CodeMember::BlockMembers => {
                        self.list_edges(&mut edges, Role::BlockMember(0), &value)?
                    },
                    CodeMember::BlockStatements => {
                        self.list_edges(&mut edges, Role::BlockStatement(0), &value)?
                    },
                    CodeMember::ProcedureArguments | CodeMember::ReturnArguments => {
                        self.argument_edges(&mut edges, field.operation, &value)?;
                    },
                    CodeMember::CommaSeparatedArguments => {
                        edges.retain(|(role, _)| !matches!(role, Role::AggregateElement(_)));
                        modifiers.retain(|role, _| !matches!(role, Role::AggregateElement(_)));
                        for (index, argument) in value
                            .elements(self.machine, &self.image)?
                            .iter()
                            .enumerate()
                        {
                            let pointer = argument
                                .field(self.machine, &self.image, "node")?
                                .pointer(&self.image)?
                                .ok_or_else(|| Fault::new("Code comma argument has a null node"))?;
                            let role =
                                Role::AggregateElement(u32::try_from(index).map_err(|_| {
                                    Fault::new("Code argument index exceeds its domain")
                                })?);
                            let modifier = argument
                                .field(self.machine, &self.image, "modifier")?
                                .integer()?;
                            let modifier = jai_codetree::CodeArgumentModifier::try_from(modifier)
                                .map_err(|_| {
                                Fault::new("Code comma argument has an invalid modifier")
                            })?;
                            modifiers.insert(role, modifier);
                            edges.push((role, EdgeTarget::Pointer(pointer)));
                        }
                    },
                    CodeMember::NodeDataField(data) => {
                        let decoded = match super::super::decode::resolved(&self.image, value.ty) {
                            Some(Type::Primitive(PrimitiveType::String)) => {
                                CodeNodeDataValue::Text(value.text(self.machine, &self.image)?)
                            },
                            Some(Type::Primitive(PrimitiveType::Bool)) => {
                                CodeNodeDataValue::Bool(value.integer()? != 0)
                            },
                            _ if matches!(
                                data,
                                jai_codetree::CodeNodeField::DirectiveLoadFlags
                                    | jai_codetree::CodeNodeField::DirectiveWildcardIndex
                            ) =>
                            {
                                CodeNodeDataValue::Signed(i64::from(value.integer()? as u32 as i32))
                            },
                            _ if data == jai_codetree::CodeNodeField::ExtractIndex => {
                                CodeNodeDataValue::Signed(value.integer()? as i64)
                            },
                            _ => CodeNodeDataValue::Integer(value.integer()?),
                        };
                        node.metadata
                            .set_syntax_field(data, decoded)
                            .ok_or_else(|| {
                                Fault::new(format!(
                                    "Code syntax field {} is invalid for its node kind",
                                    field.name
                                ))
                            })?;
                    },
                    CodeMember::NodeReferenceField(field) => {
                        let selected = value.pointer(&self.image)?;
                        let expected = match (
                            source.as_ref(),
                            original.and_then(|node| node.metadata.reference(field)),
                        ) {
                            (Some(source), Some(reference)) => {
                                Some(self.original_pointer(source, reference)?.address())
                            },
                            _ => None,
                        };
                        let changed = selected.as_ref().map(ResolvedPlace::address) != expected;
                        syntax_references.push((field, selected, changed));
                    },
                    CodeMember::DeclarationNotes
                    | CodeMember::ProcedureHeaderNotes
                    | CodeMember::StructNotes
                    | CodeMember::EnumNotes => {
                        self.note_edges(
                            &mut edges,
                            field.operation,
                            &value,
                            source.as_ref(),
                            original,
                        )?;
                    },
                    // These are checked descriptions. Their editable bytes do
                    // not provide type, callee, source or ownership authority.
                    CodeMember::Node
                    | CodeMember::NodeKind
                    | CodeMember::NodeType
                    | CodeMember::NodeSerial
                    | CodeMember::NodeSource(_)
                    | CodeMember::NodeDescriptionField(_)
                    | CodeMember::ProcedureFlags
                    | CodeMember::NodeDescriptionReferenceField(_)
                    | CodeMember::ResolvedProcedureExpression
                    | CodeMember::ArgumentsSorted
                    | CodeMember::MacroExpansionBlock
                    | CodeMember::NumReturnValuesReceived
                    | CodeMember::TypeInstantiationResult => {},
                }
            }
        }
        if kind == CodeNodeKind::Literal {
            // SAFETY: the discriminator selects the initialized literal payload.
            unsafe { self.literal(&mut node, &mut edges, literal, source.as_ref())? };
        }
        node.kind = node
            .metadata
            .syntax_kind(&kind)
            .ok_or_else(|| Fault::new("Code node has an invalid syntax discriminator"))?;
        if matches!(
            node.kind,
            CodeNodeKind::BinaryOperator | CodeNodeKind::Subscript
        ) {
            node.kind =
                if node.operator_type == Some(jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT) {
                    CodeNodeKind::Subscript
                } else {
                    CodeNodeKind::BinaryOperator
                };
        }
        let actual_edges = edges
            .iter()
            .map(|(role, target)| (*role, target.identity()))
            .collect::<BTreeMap<_, _>>();
        let modifiers = edges
            .iter()
            .map(|(role, _)| (*role, modifiers.get(role).copied().unwrap_or_default()))
            .collect::<BTreeMap<_, _>>();
        node.child_edges.clear();
        Ok(PendingSyntax {
            node,
            source,
            edges: edges.into_iter(),
            expected_edges,
            actual_edges,
            modifiers_changed: expected_modifiers != modifiers,
            modifiers,
            syntax_references,
        })
    }

    /// # Safety
    /// The grammatical references still belong to the retained live ABI graph.
    unsafe fn finish_syntax(&mut self, parent: PendingSyntax) -> Result<(), Fault> {
        let PendingSyntax {
            mut node,
            source,
            expected_edges,
            mut actual_edges,
            modifiers_changed,
            syntax_references,
            ..
        } = parent;
        let id = node.id;
        let original = source.as_ref().map(original_node).transpose()?;
        if node.kind == CodeNodeKind::Declaration
            && actual_edges.get(&Role::DeclarationType)
                == expected_edges.get(&Role::DeclarationType)
            && let (Some(source), Some(original)) = (&source, original)
        {
            self.aggregate_name(&mut node, source, original)?;
        }
        self.directive_path(&mut node, original, &mut actual_edges)?;
        for (field, pointer, _) in &syntax_references {
            let reference = pointer
                .as_ref()
                .map(|pointer| {
                    // SAFETY: the header pointer is a live canonical node record;
                    // reservation alone does not follow it as a syntax child.
                    unsafe { self.reserve(pointer.clone()) }.map(CodeNodeReference::Local)
                })
                .transpose()?;
            node.metadata
                .set_syntax_reference(*field, reference)
                .ok_or_else(|| {
                    Fault::new("Code grammatical reference is invalid for its node kind")
                })?;
        }
        let changed = original.is_none_or(|before| {
            before.kind != node.kind
                || before.text != node.text
                || before.literal != node.literal
                || before.flags != node.flags
                || before.operator_type != node.operator_type
                || expected_edges != actual_edges
                || modifiers_changed
                || before.metadata.syntax_differs(&node.metadata)
                || syntax_references.iter().any(|(_, _, changed)| *changed)
        }) || node.child_edges.iter().any(|edge| {
            matches!(self.entries[edge.node.0 as usize].visit, Visit::Complete {
                changed: true,
                ..
            },)
        });
        if changed {
            // Retire derived references before reserving their targets. They
            // cannot leave unreachable obligations in the successor closure.
            node.invalidate_checked_descriptions();
        }
        if let Some(source) = &source {
            node.enclosing_load = node
                .enclosing_load
                .map(|reference| self.reference(source, reference))
                .transpose()?;
            // A captured grammatical reference was already rebound from its
            // ordinary pointer. Only retained semantic links need remapping.
            if syntax_references.is_empty() {
                node.metadata
                    .remap_references(|reference| self.reference(source, reference))?;
            }
            if let Some(call) = &mut node.procedure_call {
                call.resolved_procedure_expression = call
                    .resolved_procedure_expression
                    .map(|reference| self.reference(source, reference))
                    .transpose()?;
                for argument in &mut call.arguments_sorted {
                    *argument = argument
                        .map(|reference| self.reference(source, reference))
                        .transpose()?;
                }
                call.macro_expansion_block = call
                    .macro_expansion_block
                    .map(|reference| self.reference(source, reference))
                    .transpose()?;
            }
        }
        let identity_changed =
            original.is_none_or(|before| before.kind != node.kind || before.text != node.text);
        if changed
            && original.is_none_or(|before| {
                before.kind != node.kind
                    || before.metadata.requires_new_spelling(&node.metadata)
                    || expected_edges.keys().ne(actual_edges.keys())
                    || modifiers_changed
            })
        {
            node.presentation = CodePresentation::Synthesized;
        }
        self.entries[id.0 as usize].visit = self.complete(node, changed, identity_changed);
        Ok(())
    }
}

fn original_node(source: &OwnedCodeReference) -> Result<&CodeNode, Fault> {
    let value = source.value();
    source
        .captured()
        .graph()
        .tree(value.owner().into(), value.node().version)
        .ok_or_else(|| Fault::new("Code capture source revision is absent"))?
        .tree()
        .node(value.node().node)
        .map_err(|error| Fault::new(format!("Code capture source node is absent: {error}")))
}

fn set_edge(edges: &mut Vec<(Role, EdgeTarget)>, role: Role, pointer: Option<ResolvedPlace>) {
    if let Some(index) = edges.iter().position(|(candidate, _)| *candidate == role) {
        if let Some(pointer) = pointer {
            edges[index].1 = EdgeTarget::Pointer(pointer);
        } else {
            edges.remove(index);
        }
    } else if let Some(pointer) = pointer {
        edges.push((role, EdgeTarget::Pointer(pointer)));
    }
}

#[derive(Default)]
struct LiteralFields {
    kind: Option<FieldValue>,
    flags: Option<FieldValue>,
    string: Option<FieldValue>,
    values: Option<FieldValue>,
}

/// One changed ordinary scalar mirror replaces the old spelling;
/// incompatible simultaneous edits do not define one literal value.
fn reconcile_mirrors<T: PartialEq>(primary: T, nested: T, baseline: T) -> Result<T, Fault> {
    if primary == nested || nested == baseline {
        Ok(primary)
    } else if primary == baseline {
        Ok(nested)
    } else {
        Err(Fault::new("Code literal has conflicting payload mirrors"))
    }
}

enum CapturedNumber {
    Signed(i64),
    Unsigned(u64),
    Float(f64),
}

impl CapturedNumber {
    fn as_float(&self) -> f64 {
        match self {
            Self::Signed(value) => *value as f64,
            Self::Unsigned(value) => *value as f64,
            Self::Float(value) => *value,
        }
    }

    fn literal(self) -> CodeLiteralValue {
        let (text, kind, s64) = match self {
            Self::Signed(value) => (
                value.to_string(),
                jai_parse::NumberKind::DecimalInteger,
                Some(value),
            ),
            Self::Unsigned(value) => (
                value.to_string(),
                jai_parse::NumberKind::DecimalInteger,
                i64::try_from(value).ok(),
            ),
            Self::Float(value) => {
                let literal = jai_semantic_model::FloatLiteral::from_bit_pattern(
                    jai_semantic_model::FloatBits::F64(value.to_bits()),
                );
                (literal.lexeme, literal.kind, None)
            },
        };
        CodeLiteralValue::Number { text, kind, s64 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::Program;

    #[test]
    fn ordinary_run_flags_recapture_preserves_host_syntax() {
        crate::machine::placement_tests::with_compiler_records(|image, records| {
            let source = b"#run,host f()";
            let mut store = jai_codetree::CodeTreeStore::new();
            let pin = store
                .publish(crate::code_fixtures::expression(
                    jai_base::UnitId(94_103),
                    jai_base::FileId(94_103),
                    source,
                ))
                .unwrap();
            let value = crate::CodeValue::Code(crate::OwnedCode {
                owner: store.owner().into(),
                handle: store.code_handle(pin.version()).unwrap(),
            });
            let graph = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
            let reference = OwnedCodeReference::from_pin(
                crate::PinnedCodeValue::from_graph(value, graph).unwrap(),
                Some("run-flags.jai"),
            );
            let mut machine = Machine::new().unwrap();
            let view = machine.code_node_view(image, records, reference).unwrap();
            let run = records.record_type("Code_Directive_Run").unwrap();
            let (_, offset, _) = machine
                .named_fields(image, run)
                .unwrap()
                .into_iter()
                .find(|(name, ..)| name == "flags")
                .unwrap();
            let root = &view.nodes[pin.root.0 as usize];
            let flags = root.offset_bytes(offset as i128).unwrap();
            let mode = |tree: &CodeTree| match &tree.nodes[tree.root.0 as usize].metadata {
                jai_codetree::CodeNodeData::DirectiveRun(syntax) => syntax.mode(),
                other => panic!("expected run syntax, got {other:?}"),
            };
            let stallable = jai_codetree::CodeDirectiveRunFlags::STALLABLE.bits();
            for bits in [stallable, 0] {
                let value = jai_memory::Representation::initialized(&bits.to_le_bytes()).unwrap();
                machine
                    .memory
                    .domain()
                    .write_reference(&flags, &value)
                    .unwrap();
                // SAFETY: the root and its graph are materialized canonical
                // records retained by this machine throughout this capture.
                let captured = unsafe {
                    machine.capture_code_pointer(image, ResolvedPlace::Storage(root.clone()), None)
                };
                if bits == stallable {
                    let refusal = captured.expect_err("conflicting run modifiers are invalid");
                    assert!(
                        refusal.message.contains("mutually exclusive"),
                        "{refusal:?}"
                    );
                } else {
                    assert_eq!(mode(&captured.unwrap()), jai_codetree::CodeRunMode::Host);
                }
            }
            assert_eq!(
                mode(pin.tree()),
                jai_codetree::CodeRunMode::Host,
                "editing and recapturing the ordinary view leaves its source snapshot unchanged"
            );
            // Exercise the refusal without depending on the profile's frame size.
            jai_base::initialize_stack_floor_with_size(0);
            // SAFETY: the same valid, retained graph as the last capture above.
            let refused = unsafe {
                machine.capture_code_pointer(image, ResolvedPlace::Storage(root.clone()), None)
            };
            assert_eq!(refused.unwrap_err().kind, Fault::compiler_stack().kind);
        });
    }
}
